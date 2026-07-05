//! A DataFusion-backed adapter that executes ad-hoc read-only SQL over the
//! Arrow columnar store, demonstrating a real query-execution engine with
//! filtering and predicate pushdown.

use std::sync::Arc;

use arrowlog_core::{PortError, QueryExecutor};
use arrowlog_types::ResultRow;
use async_trait::async_trait;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use metrics::counter;

use crate::schema::{named_rows, record_schema, TABLE_NAME};
use crate::store::ArrowRecordStore;

/// Executes SQL by snapshotting the store's Arrow batches into an in-memory
/// DataFusion table for each query. Snapshotting keeps reads consistent and
/// isolated from concurrent appends.
pub struct DataFusionQueryExecutor {
    store: Arc<ArrowRecordStore>,
}

impl DataFusionQueryExecutor {
    /// Creates an executor over the given store.
    #[must_use]
    pub fn new(store: Arc<ArrowRecordStore>) -> Self {
        Self { store }
    }

    /// Builds a fresh `SessionContext` with the current store snapshot
    /// registered as [`TABLE_NAME`].
    fn context(&self) -> Result<SessionContext, PortError> {
        let ctx = SessionContext::new();
        let batches = self.store.snapshot_batches();
        let table = MemTable::try_new(record_schema(), vec![batches])
            .map_err(|e| PortError::Internal(format!("memtable build failed: {e}")))?;
        ctx.register_table(TABLE_NAME, Arc::new(table))
            .map_err(|e| PortError::Internal(format!("register failed: {e}")))?;
        Ok(ctx)
    }
}

#[async_trait]
impl QueryExecutor for DataFusionQueryExecutor {
    async fn sql(&self, statement: &str) -> Result<Vec<ResultRow>, PortError> {
        let ctx = self.context()?;
        let df = ctx.sql(statement).await.map_err(|e| classify(&e))?;
        let batches = df.collect().await.map_err(|e| classify(&e))?;
        counter!("arrowlog_datafusion_queries_total").increment(1);
        Ok(named_rows(&batches))
    }
}

/// Maps a DataFusion error to a port error, treating resource-exhaustion as
/// retryable and everything else (plan/parse errors) as terminal.
fn classify(e: &datafusion::error::DataFusionError) -> PortError {
    use datafusion::error::DataFusionError;
    match e {
        DataFusionError::ResourcesExhausted(_) => PortError::Unavailable(e.to_string()),
        _ => PortError::Internal(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrowlog_core::RecordStore;
    use arrowlog_types::{
        ComponentName, ComponentValue, EntityPath, LogRecord, TimePoint, Timeline,
    };

    fn rec(entity: &str, comp: &str, t: i64, v: f64) -> LogRecord {
        LogRecord::new(
            EntityPath::parse(entity).unwrap(),
            Timeline::parse("frame").unwrap(),
            TimePoint(t),
            ComponentName::parse(comp).unwrap(),
            ComponentValue::scalar(v).unwrap(),
        )
    }

    async fn seeded() -> Arc<ArrowRecordStore> {
        let store = Arc::new(ArrowRecordStore::new(100));
        store
            .append(&[
                rec("/a", "x", 1, 10.0),
                rec("/a", "x", 2, 20.0),
                rec("/b", "y", 3, 30.0),
            ])
            .await
            .unwrap();
        store
    }

    #[tokio::test]
    async fn select_all_returns_rows() {
        let exec = DataFusionQueryExecutor::new(seeded().await);
        let rows = exec
            .sql("SELECT * FROM records ORDER BY time_point")
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].time_point, 1);
    }

    #[tokio::test]
    async fn filter_pushdown_where_clause() {
        let exec = DataFusionQueryExecutor::new(seeded().await);
        let rows = exec
            .sql("SELECT * FROM records WHERE entity_path = '/a' AND scalar > 15")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].scalar, Some(20.0));
    }

    #[tokio::test]
    async fn aggregate_query() {
        let exec = DataFusionQueryExecutor::new(seeded().await);
        let rows = exec
            .sql("SELECT count(*) AS n FROM records WHERE entity_path = '/a'")
            .await
            .unwrap();
        // count(*) projects a single non-record column; named_rows tolerates it.
        assert_eq!(rows.len(), 1);
    }

    #[tokio::test]
    async fn empty_store_select_is_ok() {
        let store = Arc::new(ArrowRecordStore::new(100));
        let exec = DataFusionQueryExecutor::new(store);
        let rows = exec.sql("SELECT * FROM records").await.unwrap();
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn invalid_sql_is_internal_error() {
        let exec = DataFusionQueryExecutor::new(seeded().await);
        let err = exec
            .sql("SELECT * FROM nonexistent_table")
            .await
            .unwrap_err();
        assert!(matches!(err, PortError::Internal(_)));
    }
}
