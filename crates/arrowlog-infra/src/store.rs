//! An in-memory, time-partitioned Apache Arrow columnar record store.
//!
//! Records are grouped into physical partitions by `time_point / partition_span`
//! (partitioning), so range queries prune to only the overlapping partitions
//! (predicate pushdown at the partition level) before scanning columns.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrowlog_core::{PortError, RecordStore};
use arrowlog_types::{
    ComponentName, EntityPath, LogRecord, RangeQuery, ResultRow, ScalarStats, StoreStats,
    TimeRange, Timeline,
};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use metrics::counter;
use parking_lot::RwLock;

use crate::schema::{col, records_to_batch, row_at};

/// Thread-safe, partitioned Arrow store.
pub struct ArrowRecordStore {
    partition_span: i64,
    /// partition key -> batches in that partition.
    partitions: RwLock<BTreeMap<i64, Vec<RecordBatch>>>,
}

impl ArrowRecordStore {
    /// Creates an empty store with the given partition span (time points per
    /// physical partition).
    #[must_use]
    pub fn new(partition_span: i64) -> Self {
        Self {
            partition_span: partition_span.max(1),
            partitions: RwLock::new(BTreeMap::new()),
        }
    }

    /// Floor-divides a time point into its partition key.
    fn partition_of(&self, time_point: i64) -> i64 {
        time_point.div_euclid(self.partition_span)
    }

    /// Returns a snapshot of every batch across all partitions (used by the
    /// DataFusion SQL adapter to build a `MemTable`).
    #[must_use]
    pub fn snapshot_batches(&self) -> Vec<RecordBatch> {
        self.partitions
            .read()
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect()
    }

    /// Downcast helpers used during the row scan.
    fn scan_matches(
        batch: &RecordBatch,
        i: usize,
        entity: &str,
        timeline: &str,
        component: Option<&str>,
        range: TimeRange,
    ) -> bool {
        let ep = batch
            .column(col::ENTITY_PATH)
            .as_any()
            .downcast_ref::<StringArray>();
        let tl = batch
            .column(col::TIMELINE)
            .as_any()
            .downcast_ref::<StringArray>();
        let tp = batch
            .column(col::TIME_POINT)
            .as_any()
            .downcast_ref::<Int64Array>();
        let cp = batch
            .column(col::COMPONENT)
            .as_any()
            .downcast_ref::<StringArray>();
        let (Some(ep), Some(tl), Some(tp), Some(cp)) = (ep, tl, tp, cp) else {
            return false;
        };
        if ep.value(i) != entity || tl.value(i) != timeline {
            return false;
        }
        if let Some(c) = component {
            if cp.value(i) != c {
                return false;
            }
        }
        let t = arrowlog_types::TimePoint(tp.value(i));
        range.contains(t)
    }
}

#[async_trait]
impl RecordStore for ArrowRecordStore {
    async fn append(&self, records: &[LogRecord]) -> Result<(), PortError> {
        if records.is_empty() {
            return Ok(());
        }
        // Group by partition so each physical batch stays within one partition.
        let mut buckets: BTreeMap<i64, Vec<LogRecord>> = BTreeMap::new();
        for r in records {
            let key = self.partition_of(r.time_point.value());
            buckets.entry(key).or_default().push(r.clone());
        }
        let mut built: Vec<(i64, RecordBatch)> = Vec::with_capacity(buckets.len());
        for (key, recs) in buckets {
            let batch = records_to_batch(&recs)
                .map_err(|e| PortError::Internal(format!("arrow build failed: {e}")))?;
            built.push((key, batch));
        }
        {
            let mut parts = self.partitions.write();
            for (key, batch) in built {
                parts.entry(key).or_default().push(batch);
            }
        }
        counter!("arrowlog_store_appends_total").increment(1);
        Ok(())
    }

    async fn query_range(&self, query: &RangeQuery) -> Result<Vec<ResultRow>, PortError> {
        let lower = self.partition_of(query.range.start.value());
        let upper = self.partition_of(query.range.end.value().saturating_sub(1));
        let entity = query.entity_path.as_str();
        let timeline = query.timeline.as_str();
        let component = query.component.as_ref().map(ComponentName::as_str);

        let mut out = Vec::new();
        let parts = self.partitions.read();
        // Partition pruning: only visit partitions overlapping the range.
        for (_key, batches) in parts.range(lower..=upper) {
            for batch in batches {
                for i in 0..batch.num_rows() {
                    if Self::scan_matches(batch, i, entity, timeline, component, query.range) {
                        out.push(row_at(batch, i));
                        if out.len() >= query.limit {
                            counter!("arrowlog_store_rows_scanned_total")
                                .increment(out.len() as u64);
                            return Ok(out);
                        }
                    }
                }
            }
        }
        counter!("arrowlog_store_rows_scanned_total").increment(out.len() as u64);
        Ok(out)
    }

    async fn scalar_stats(
        &self,
        entity_path: &EntityPath,
        timeline: &Timeline,
        component: &ComponentName,
        range: TimeRange,
    ) -> Result<Option<ScalarStats>, PortError> {
        let lower = self.partition_of(range.start.value());
        let upper = self.partition_of(range.end.value().saturating_sub(1));
        let mut count = 0u64;
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        let mut sum = 0.0f64;

        let parts = self.partitions.read();
        for (_key, batches) in parts.range(lower..=upper) {
            for batch in batches {
                let sc = batch
                    .column(col::SCALAR)
                    .as_any()
                    .downcast_ref::<Float64Array>();
                let Some(sc) = sc else { continue };
                for i in 0..batch.num_rows() {
                    if Self::scan_matches(
                        batch,
                        i,
                        entity_path.as_str(),
                        timeline.as_str(),
                        Some(component.as_str()),
                        range,
                    ) && sc.is_valid(i)
                    {
                        let v = sc.value(i);
                        count += 1;
                        min = min.min(v);
                        max = max.max(v);
                        sum += v;
                    }
                }
            }
        }
        if count == 0 {
            Ok(None)
        } else {
            Ok(Some(ScalarStats {
                count,
                min,
                max,
                mean: sum / count as f64,
            }))
        }
    }

    async fn stats(&self) -> Result<StoreStats, PortError> {
        let parts = self.partitions.read();
        let mut rows = 0u64;
        let mut entities = HashSet::new();
        let mut timelines = HashSet::new();
        for batches in parts.values() {
            for batch in batches {
                rows += batch.num_rows() as u64;
                if let Some(ep) = batch
                    .column(col::ENTITY_PATH)
                    .as_any()
                    .downcast_ref::<StringArray>()
                {
                    for i in 0..batch.num_rows() {
                        entities.insert(ep.value(i).to_owned());
                    }
                }
                if let Some(tl) = batch
                    .column(col::TIMELINE)
                    .as_any()
                    .downcast_ref::<StringArray>()
                {
                    for i in 0..batch.num_rows() {
                        timelines.insert(tl.value(i).to_owned());
                    }
                }
            }
        }
        Ok(StoreStats {
            rows,
            entities: entities.len() as u64,
            timelines: timelines.len() as u64,
            partitions: parts.len() as u64,
        })
    }
}

/// Convenience constructor returning an `Arc`ed store.
#[must_use]
pub fn arc_store(partition_span: i64) -> Arc<ArrowRecordStore> {
    Arc::new(ArrowRecordStore::new(partition_span))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrowlog_types::{ComponentValue, TimePoint};

    fn rec(entity: &str, comp: &str, t: i64, v: f64) -> LogRecord {
        LogRecord::new(
            EntityPath::parse(entity).unwrap(),
            Timeline::parse("frame").unwrap(),
            TimePoint(t),
            ComponentName::parse(comp).unwrap(),
            ComponentValue::scalar(v).unwrap(),
        )
    }

    fn query(entity: &str, comp: Option<&str>, lo: i64, hi: i64) -> RangeQuery {
        RangeQuery {
            entity_path: EntityPath::parse(entity).unwrap(),
            timeline: Timeline::parse("frame").unwrap(),
            component: comp.map(|c| ComponentName::parse(c).unwrap()),
            range: TimeRange::new(TimePoint(lo), TimePoint(hi)),
            limit: 1000,
        }
    }

    #[tokio::test]
    async fn append_and_range_query_with_pruning() {
        let store = ArrowRecordStore::new(10);
        let recs: Vec<_> = (0..30).map(|t| rec("/a", "x", t, t as f64)).collect();
        store.append(&recs).await.unwrap();

        // 3 partitions of span 10 for times 0..30.
        assert_eq!(store.stats().await.unwrap().partitions, 3);

        let rows = store
            .query_range(&query("/a", Some("x"), 5, 12))
            .await
            .unwrap();
        // times 5..12 -> 5,6,7,8,9,10,11 = 7 rows
        assert_eq!(rows.len(), 7);
        assert!(rows.iter().all(|r| r.time_point >= 5 && r.time_point < 12));
    }

    #[tokio::test]
    async fn range_query_respects_limit() {
        let store = ArrowRecordStore::new(100);
        let recs: Vec<_> = (0..50).map(|t| rec("/a", "x", t, 1.0)).collect();
        store.append(&recs).await.unwrap();
        let mut q = query("/a", None, 0, 100);
        q.limit = 10;
        assert_eq!(store.query_range(&q).await.unwrap().len(), 10);
    }

    #[tokio::test]
    async fn filters_by_entity_and_component() {
        let store = ArrowRecordStore::new(100);
        store
            .append(&[
                rec("/a", "x", 1, 1.0),
                rec("/b", "x", 2, 2.0),
                rec("/a", "y", 3, 3.0),
            ])
            .await
            .unwrap();
        let rows = store
            .query_range(&query("/a", Some("x"), 0, 100))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].entity_path, "/a");
        assert_eq!(rows[0].component, "x");
    }

    #[tokio::test]
    async fn scalar_stats_aggregates() {
        let store = ArrowRecordStore::new(100);
        store
            .append(&[
                rec("/a", "x", 1, 2.0),
                rec("/a", "x", 2, 4.0),
                rec("/a", "x", 3, 6.0),
            ])
            .await
            .unwrap();
        let s = store
            .scalar_stats(
                &EntityPath::parse("/a").unwrap(),
                &Timeline::parse("frame").unwrap(),
                &ComponentName::parse("x").unwrap(),
                TimeRange::new(TimePoint(0), TimePoint(100)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(s.count, 3);
        assert_eq!(s.min, 2.0);
        assert_eq!(s.max, 6.0);
        assert_eq!(s.mean, 4.0);
    }

    #[tokio::test]
    async fn scalar_stats_none_when_empty() {
        let store = ArrowRecordStore::new(100);
        let s = store
            .scalar_stats(
                &EntityPath::parse("/nope").unwrap(),
                &Timeline::parse("frame").unwrap(),
                &ComponentName::parse("x").unwrap(),
                TimeRange::new(TimePoint(0), TimePoint(100)),
            )
            .await
            .unwrap();
        assert!(s.is_none());
    }

    #[tokio::test]
    async fn empty_append_is_ok() {
        let store = ArrowRecordStore::new(10);
        store.append(&[]).await.unwrap();
        assert_eq!(store.stats().await.unwrap().rows, 0);
    }

    #[tokio::test]
    async fn handles_negative_time_points() {
        let store = ArrowRecordStore::new(10);
        store
            .append(&[rec("/a", "x", -5, 1.0), rec("/a", "x", -15, 2.0)])
            .await
            .unwrap();
        let rows = store.query_range(&query("/a", None, -20, 0)).await.unwrap();
        assert_eq!(rows.len(), 2);
    }
}
