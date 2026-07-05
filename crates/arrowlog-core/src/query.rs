//! The query service: the read path. Wraps the store and SQL executor with
//! timeouts and bounded retries, and enforces read-only SQL.

use std::sync::Arc;

use arrowlog_resilience::{retry_if, with_timeout};
use arrowlog_types::{
    ComponentName, EntityPath, RangeQuery, ResultRow, ScalarStats, TimeRange, Timeline,
};
use metrics::counter;

use crate::config::EngineConfig;
use crate::error::{CoreError, PortError};
use crate::ports::{QueryExecutor, RecordStore};

/// Read-only query facade over the columnar store.
#[derive(Clone)]
pub struct QueryService {
    store: Arc<dyn RecordStore>,
    executor: Arc<dyn QueryExecutor>,
    config: EngineConfig,
}

impl QueryService {
    /// Wires the query service.
    pub fn new(
        store: Arc<dyn RecordStore>,
        executor: Arc<dyn QueryExecutor>,
        config: EngineConfig,
    ) -> Self {
        Self {
            store,
            executor,
            config,
        }
    }

    /// Runs a structured range query with time predicate pushdown.
    ///
    /// # Errors
    /// [`CoreError::Port`] if the store fails after retries or times out.
    pub async fn range_query(&self, query: &RangeQuery) -> Result<Vec<ResultRow>, CoreError> {
        counter!("arrowlog_range_queries_total").increment(1);
        let store = self.store.clone();
        let timeout = self.config.query_timeout;
        let rows = retry_if(self.config.retry, PortError::is_retryable, || {
            let store = store.clone();
            let query = query.clone();
            async move {
                match with_timeout(timeout, store.query_range(&query)).await {
                    Ok(inner) => inner,
                    Err(e) => Err(PortError::Timeout(e.to_string())),
                }
            }
        })
        .await?;
        Ok(rows)
    }

    /// Computes scalar aggregate statistics for a component over a window.
    ///
    /// # Errors
    /// [`CoreError::Port`] if the store fails.
    pub async fn scalar_stats(
        &self,
        entity_path: &EntityPath,
        timeline: &Timeline,
        component: &ComponentName,
        range: TimeRange,
    ) -> Result<Option<ScalarStats>, CoreError> {
        Ok(self
            .store
            .scalar_stats(entity_path, timeline, component, range)
            .await?)
    }

    /// Executes a read-only SQL statement against the columnar data.
    ///
    /// Rejects any statement that is not a `SELECT`/`WITH` to keep the surface
    /// read-only (defense in depth against injected mutations).
    ///
    /// # Errors
    /// - [`CoreError::Port(Internal)`] if the statement is not read-only.
    /// - [`CoreError::Port`] if execution fails after retries.
    pub async fn sql(&self, statement: &str) -> Result<Vec<ResultRow>, CoreError> {
        let trimmed = statement.trim_start();
        let head = trimmed
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        if head != "SELECT" && head != "WITH" {
            return Err(CoreError::Port(PortError::Internal(
                "only read-only SELECT/WITH statements are permitted".into(),
            )));
        }
        counter!("arrowlog_sql_queries_total").increment(1);
        let executor = self.executor.clone();
        let timeout = self.config.query_timeout;
        let rows = retry_if(self.config.retry, PortError::is_retryable, || {
            let executor = executor.clone();
            let stmt = statement.to_owned();
            async move {
                match with_timeout(timeout, executor.sql(&stmt)).await {
                    Ok(inner) => inner,
                    Err(e) => Err(PortError::Timeout(e.to_string())),
                }
            }
        })
        .await?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::{MockQueryExecutor, MockRecordStore};
    use arrowlog_types::TimePoint;

    fn row() -> ResultRow {
        ResultRow {
            entity_path: "/a".into(),
            timeline: "frame".into(),
            time_point: 1,
            component: "x".into(),
            value_kind: "scalar".into(),
            scalar: Some(1.0),
            text: None,
            blob_len: None,
        }
    }

    fn query() -> RangeQuery {
        RangeQuery {
            entity_path: EntityPath::parse("/a").unwrap(),
            timeline: Timeline::parse("frame").unwrap(),
            component: None,
            range: TimeRange::new(TimePoint(0), TimePoint(10)),
            limit: 100,
        }
    }

    fn service(store: MockRecordStore, exec: MockQueryExecutor) -> QueryService {
        QueryService::new(Arc::new(store), Arc::new(exec), EngineConfig::default())
    }

    #[tokio::test]
    async fn range_query_returns_rows() {
        let mut store = MockRecordStore::new();
        store.expect_query_range().returning(|_| Ok(vec![row()]));
        let svc = service(store, MockQueryExecutor::new());
        let rows = svc.range_query(&query()).await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[tokio::test]
    async fn range_query_retries_then_succeeds() {
        let mut store = MockRecordStore::new();
        let mut n = 0;
        store.expect_query_range().returning(move |_| {
            n += 1;
            if n < 2 {
                Err(PortError::Unavailable("cold".into()))
            } else {
                Ok(vec![row()])
            }
        });
        let svc = service(store, MockQueryExecutor::new());
        assert_eq!(svc.range_query(&query()).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn sql_rejects_non_select() {
        let svc = service(MockRecordStore::new(), MockQueryExecutor::new());
        let err = svc.sql("DELETE FROM records").await.unwrap_err();
        assert!(matches!(err, CoreError::Port(PortError::Internal(_))));
    }

    #[tokio::test]
    async fn sql_allows_select_and_with() {
        let mut exec = MockQueryExecutor::new();
        exec.expect_sql().returning(|_| Ok(vec![row()]));
        let svc = service(MockRecordStore::new(), exec);
        assert_eq!(svc.sql("SELECT * FROM records").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn scalar_stats_delegates() {
        let mut store = MockRecordStore::new();
        store.expect_scalar_stats().returning(|_, _, _, _| {
            Ok(Some(ScalarStats {
                count: 3,
                min: 1.0,
                max: 3.0,
                mean: 2.0,
            }))
        });
        let svc = service(store, MockQueryExecutor::new());
        let s = svc
            .scalar_stats(
                &EntityPath::parse("/a").unwrap(),
                &Timeline::parse("frame").unwrap(),
                &ComponentName::parse("x").unwrap(),
                TimeRange::new(TimePoint(0), TimePoint(10)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(s.count, 3);
    }
}
