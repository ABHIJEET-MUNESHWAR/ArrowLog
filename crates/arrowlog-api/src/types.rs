//! GraphQL input/output types — the anti-corruption boundary between the API
//! and the domain. Domain types never leak directly into the schema.

use arrowlog_core::{IngestEvent, IngestReceipt};
use arrowlog_types::{
    ComponentName, ComponentValue, EntityPath, LogRecord, ResultRow, ScalarStats, StoreStats,
    TimePoint, Timeline,
};
use async_graphql::{InputObject, SimpleObject};

/// A single record to ingest. Exactly one of `scalar`, `text`, or `blobBytes`
/// must be provided to select the multimodal payload kind.
#[derive(Debug, Clone, InputObject)]
pub struct LogRecordInput {
    /// Entity path, e.g. `/robot/imu`.
    pub entity_path: String,
    /// Timeline name, e.g. `log_time`.
    pub timeline: String,
    /// Point on the timeline.
    pub time_point: i64,
    /// Component (column) name.
    pub component: String,
    /// Scalar payload (mutually exclusive with `text`/`blobBytes`).
    pub scalar: Option<f64>,
    /// Text payload.
    pub text: Option<String>,
    /// Blob payload length (bytes) to synthesize; used for image/tensor demos.
    pub blob_bytes: Option<i64>,
}

impl LogRecordInput {
    /// Validates and converts to a domain [`LogRecord`].
    ///
    /// # Errors
    /// Returns a validation error string if any identifier or value is invalid,
    /// or if zero/multiple payload fields are supplied.
    pub fn into_domain(self) -> Result<LogRecord, String> {
        let entity = EntityPath::parse(self.entity_path).map_err(|e| e.to_string())?;
        let timeline = Timeline::parse(self.timeline).map_err(|e| e.to_string())?;
        let component = ComponentName::parse(self.component).map_err(|e| e.to_string())?;
        let provided = [
            self.scalar.is_some(),
            self.text.is_some(),
            self.blob_bytes.is_some(),
        ]
        .iter()
        .filter(|b| **b)
        .count();
        if provided != 1 {
            return Err("exactly one of scalar, text, or blobBytes must be provided".into());
        }
        let value = if let Some(s) = self.scalar {
            ComponentValue::scalar(s).map_err(|e| e.to_string())?
        } else if let Some(t) = self.text {
            ComponentValue::text(t)
        } else {
            let n = self.blob_bytes.unwrap_or(0).max(0) as usize;
            ComponentValue::blob(vec![0u8; n]).map_err(|e| e.to_string())?
        };
        Ok(LogRecord::new(
            entity,
            timeline,
            TimePoint(self.time_point),
            component,
            value,
        ))
    }
}

/// Parameters for a structured range query.
#[derive(Debug, Clone, InputObject)]
pub struct RangeQueryInput {
    /// Entity path to query.
    pub entity_path: String,
    /// Timeline to query on.
    pub timeline: String,
    /// Optional component filter.
    pub component: Option<String>,
    /// Inclusive lower time bound.
    pub start: i64,
    /// Exclusive upper time bound.
    pub end: i64,
    /// Maximum rows to return.
    #[graphql(default = 1000)]
    pub limit: i32,
}

/// A query result row.
#[derive(Debug, Clone, SimpleObject)]
pub struct ResultRowObject {
    /// Entity path.
    pub entity_path: String,
    /// Timeline.
    pub timeline: String,
    /// Time point.
    pub time_point: i64,
    /// Component.
    pub component: String,
    /// Value kind (`scalar`/`text`/`blob`).
    pub value_kind: String,
    /// Scalar value, if any.
    pub scalar: Option<f64>,
    /// Text value, if any.
    pub text: Option<String>,
    /// Blob length in bytes, if any.
    pub blob_len: Option<i64>,
}

impl From<ResultRow> for ResultRowObject {
    fn from(r: ResultRow) -> Self {
        Self {
            entity_path: r.entity_path,
            timeline: r.timeline,
            time_point: r.time_point,
            component: r.component,
            value_kind: r.value_kind,
            scalar: r.scalar,
            text: r.text,
            blob_len: r.blob_len,
        }
    }
}

/// Aggregate scalar statistics.
#[derive(Debug, Clone, Copy, SimpleObject)]
pub struct ScalarStatsObject {
    /// Sample count.
    pub count: u64,
    /// Minimum.
    pub min: f64,
    /// Maximum.
    pub max: f64,
    /// Mean.
    pub mean: f64,
}

impl From<ScalarStats> for ScalarStatsObject {
    fn from(s: ScalarStats) -> Self {
        Self {
            count: s.count,
            min: s.min,
            max: s.max,
            mean: s.mean,
        }
    }
}

/// Store-wide statistics.
#[derive(Debug, Clone, Copy, SimpleObject)]
pub struct StoreStatsObject {
    /// Total rows.
    pub rows: u64,
    /// Distinct entities.
    pub entities: u64,
    /// Distinct timelines.
    pub timelines: u64,
    /// Physical partitions.
    pub partitions: u64,
}

impl From<StoreStats> for StoreStatsObject {
    fn from(s: StoreStats) -> Self {
        Self {
            rows: s.rows,
            entities: s.entities,
            timelines: s.timelines,
            partitions: s.partitions,
        }
    }
}

/// Receipt returned by a successful ingest.
#[derive(Debug, Clone, Copy, SimpleObject)]
pub struct IngestReceiptObject {
    /// Records appended.
    pub appended: u64,
    /// Newly-discovered entities.
    pub new_entities: u64,
}

impl From<IngestReceipt> for IngestReceiptObject {
    fn from(r: IngestReceipt) -> Self {
        Self {
            appended: r.appended as u64,
            new_entities: r.new_entities as u64,
        }
    }
}

/// A flattened view of a domain [`IngestEvent`] for subscriptions.
#[derive(Debug, Clone, SimpleObject)]
pub struct IngestEventObject {
    /// Event kind discriminant.
    pub kind: String,
    /// Record count (for `batch_appended`).
    pub count: Option<i64>,
    /// Minimum time in the batch.
    pub min_time: Option<i64>,
    /// Maximum time in the batch.
    pub max_time: Option<i64>,
    /// Entity path (for `entity_discovered`).
    pub entity_path: Option<String>,
    /// Rejection reason (for `batch_rejected`).
    pub reason: Option<String>,
    /// RFC3339 timestamp.
    pub at: String,
}

impl From<IngestEvent> for IngestEventObject {
    fn from(e: IngestEvent) -> Self {
        let kind = e.kind().to_owned();
        match e {
            IngestEvent::BatchAppended {
                count,
                min_time,
                max_time,
                at,
            } => Self {
                kind,
                count: Some(count as i64),
                min_time: Some(min_time),
                max_time: Some(max_time),
                entity_path: None,
                reason: None,
                at: at.to_rfc3339(),
            },
            IngestEvent::EntityDiscovered { entity_path, at } => Self {
                kind,
                count: None,
                min_time: None,
                max_time: None,
                entity_path: Some(entity_path),
                reason: None,
                at: at.to_rfc3339(),
            },
            IngestEvent::BatchRejected { reason, at } => Self {
                kind,
                count: None,
                min_time: None,
                max_time: None,
                entity_path: None,
                reason: Some(reason),
                at: at.to_rfc3339(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_requires_exactly_one_payload() {
        let base = LogRecordInput {
            entity_path: "/a".into(),
            timeline: "frame".into(),
            time_point: 1,
            component: "x".into(),
            scalar: None,
            text: None,
            blob_bytes: None,
        };
        assert!(base.clone().into_domain().is_err());
        let mut two = base.clone();
        two.scalar = Some(1.0);
        two.text = Some("y".into());
        assert!(two.into_domain().is_err());
        let mut ok = base;
        ok.scalar = Some(1.0);
        assert!(ok.into_domain().is_ok());
    }

    #[test]
    fn event_object_flattens_variants() {
        let e = IngestEvent::EntityDiscovered {
            entity_path: "/a".into(),
            at: chrono::Utc::now(),
        };
        let o = IngestEventObject::from(e);
        assert_eq!(o.kind, "entity_discovered");
        assert_eq!(o.entity_path.as_deref(), Some("/a"));
    }
}
