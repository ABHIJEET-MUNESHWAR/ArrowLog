//! Query request/response value objects, independent of any query engine.

use serde::{Deserialize, Serialize};

use crate::ids::{ComponentName, EntityPath, TimePoint, Timeline};
use crate::record::TimeRange;

/// A structured range query over the temporal store: "give me every observation
/// of `component` for `entity_path` on `timeline` within `range`".
///
/// This is the typed, engine-agnostic query shape. The infra layer lowers it to
/// a DataFusion logical plan (with predicate pushdown on the time column).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RangeQuery {
    /// Entity to query.
    pub entity_path: EntityPath,
    /// Timeline to query on.
    pub timeline: Timeline,
    /// Optional component filter; `None` returns all components.
    pub component: Option<ComponentName>,
    /// Time window (half-open).
    pub range: TimeRange,
    /// Maximum number of rows to return.
    pub limit: usize,
}

/// A single row returned by a query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResultRow {
    /// Entity path of the row.
    pub entity_path: String,
    /// Timeline of the row.
    pub timeline: String,
    /// Time point of the row.
    pub time_point: i64,
    /// Component name.
    pub component: String,
    /// Value kind discriminant (`scalar` / `text` / `blob`).
    pub value_kind: String,
    /// Scalar value, if the kind is `scalar`.
    pub scalar: Option<f64>,
    /// Text value, if the kind is `text`.
    pub text: Option<String>,
    /// Blob length in bytes, if the kind is `blob` (payload is not inlined).
    pub blob_len: Option<i64>,
}

/// Aggregate statistics for a scalar component over a time window.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ScalarStats {
    /// Number of scalar samples considered.
    pub count: u64,
    /// Minimum value.
    pub min: f64,
    /// Maximum value.
    pub max: f64,
    /// Arithmetic mean.
    pub mean: f64,
}

/// Store-wide statistics (rows, entities, timelines, partitions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StoreStats {
    /// Total number of rows stored.
    pub rows: u64,
    /// Number of distinct entity paths.
    pub entities: u64,
    /// Number of distinct timelines.
    pub timelines: u64,
    /// Number of time partitions currently materialized.
    pub partitions: u64,
}

/// A helper describing a scan bound used by the store's partition pruning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanBounds {
    /// Lowest time point that must be scanned (inclusive).
    pub lower: TimePoint,
    /// Highest time point that must be scanned (exclusive).
    pub upper: TimePoint,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_query_serde_roundtrip() {
        let q = RangeQuery {
            entity_path: EntityPath::parse("/a").unwrap(),
            timeline: Timeline::parse("frame").unwrap(),
            component: Some(ComponentName::parse("x").unwrap()),
            range: TimeRange::new(TimePoint(0), TimePoint(10)),
            limit: 100,
        };
        let s = serde_json::to_string(&q).unwrap();
        let back: RangeQuery = serde_json::from_str(&s).unwrap();
        assert_eq!(q, back);
    }

    #[test]
    fn store_stats_default_is_zero() {
        let s = StoreStats::default();
        assert_eq!(s.rows, 0);
        assert_eq!(s.partitions, 0);
    }
}
