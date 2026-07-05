//! Outbound ports (hexagonal boundaries). The core depends only on these
//! traits; concrete Arrow/DataFusion adapters live in `arrowlog-infra`.

use arrowlog_types::{ComponentName, EntityPath, LogRecord, Timeline};
use arrowlog_types::{RangeQuery, ResultRow, ScalarStats, StoreStats, TimeRange};
use async_trait::async_trait;
use futures::stream::BoxStream;

use crate::error::PortError;
use crate::event::IngestEvent;

/// A columnar record store: appends validated records and answers structured
/// range queries. Implemented by the Arrow-backed adapter.
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait RecordStore: Send + Sync {
    /// Durably appends a batch of validated records.
    async fn append(&self, records: &[LogRecord]) -> Result<(), PortError>;

    /// Executes a structured range query with time predicate pushdown.
    async fn query_range(&self, query: &RangeQuery) -> Result<Vec<ResultRow>, PortError>;

    /// Computes aggregate scalar statistics for a component over a window.
    async fn scalar_stats(
        &self,
        entity_path: &EntityPath,
        timeline: &Timeline,
        component: &ComponentName,
        range: TimeRange,
    ) -> Result<Option<ScalarStats>, PortError>;

    /// Returns store-wide statistics.
    async fn stats(&self) -> Result<StoreStats, PortError>;
}

/// An engine that executes ad-hoc SQL over the stored columnar data.
/// Implemented by the DataFusion adapter.
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    /// Runs a read-only SQL statement and returns result rows.
    async fn sql(&self, statement: &str) -> Result<Vec<ResultRow>, PortError>;
}

/// A sink for domain events (the write side of CQRS).
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait EventSink: Send + Sync {
    /// Publishes an event to all subscribers.
    async fn publish(&self, event: IngestEvent);
}

/// A source of the live event stream (the read side / subscriptions).
///
/// Not mocked with `automock` because the returned [`BoxStream`] borrows make
/// the generated mock awkward; tests use the concrete broadcast adapter.
pub trait IngestEventStream: Send + Sync {
    /// Subscribes to the live stream of ingest events.
    fn subscribe(&self) -> BoxStream<'static, IngestEvent>;
}
