//! The ingest engine: the transactional write path. It admits, validates,
//! durably appends, and announces batches of records — with rate limiting,
//! bounded retry, and timeouts on the store boundary.

use std::collections::HashSet;
use std::sync::Arc;

use arrowlog_resilience::{retry_if, with_timeout, Clock, RateLimiter, SystemClock};
use arrowlog_types::LogRecord;
use chrono::Utc;
use metrics::counter;
use parking_lot::Mutex;
use tracing::{info, warn};

use crate::config::EngineConfig;
use crate::error::{CoreError, PortError};
use crate::event::IngestEvent;
use crate::ports::{EventSink, RecordStore};

/// Outcome of a successful ingest call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestReceipt {
    /// Number of records appended.
    pub appended: usize,
    /// Number of previously-unseen entities discovered in this batch.
    pub new_entities: usize,
}

/// The ingest engine, generic over a [`Clock`] so admission is deterministically
/// testable.
#[derive(Clone)]
pub struct IngestEngine<C: Clock = SystemClock> {
    store: Arc<dyn RecordStore>,
    events: Arc<dyn EventSink>,
    limiter: RateLimiter<C>,
    config: EngineConfig,
    seen_entities: Arc<Mutex<HashSet<String>>>,
}

impl<C: Clock> IngestEngine<C> {
    /// Wires the engine from its dependencies.
    pub fn new(
        store: Arc<dyn RecordStore>,
        events: Arc<dyn EventSink>,
        limiter: RateLimiter<C>,
        config: EngineConfig,
    ) -> Self {
        Self {
            store,
            events,
            limiter,
            config,
            seen_entities: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    /// Admits and appends a batch of validated records.
    ///
    /// # Errors
    /// - [`CoreError::BatchTooLarge`] if the batch exceeds `max_batch`.
    /// - [`CoreError::Throttled`] if the rate limiter rejects it.
    /// - [`CoreError::Port`] if the store fails after retries.
    pub async fn ingest(&self, records: Vec<LogRecord>) -> Result<IngestReceipt, CoreError> {
        if records.is_empty() {
            return Ok(IngestReceipt {
                appended: 0,
                new_entities: 0,
            });
        }

        if records.len() > self.config.max_batch {
            self.reject("batch_too_large").await;
            return Err(CoreError::BatchTooLarge {
                got: records.len(),
                max: self.config.max_batch,
            });
        }

        if !self.limiter.try_acquire_n(records.len() as f64) {
            self.reject("throttled").await;
            counter!("arrowlog_batches_rejected_total", "reason" => "throttled").increment(1);
            return Err(CoreError::Throttled);
        }

        // Append with timeout + bounded retry on transient failures.
        let policy = self.config.retry;
        let timeout = self.config.query_timeout;
        let store = self.store.clone();
        let recs = records.clone();
        let result = retry_if(policy, PortError::is_retryable, || {
            let store = store.clone();
            let recs = recs.clone();
            async move {
                match with_timeout(timeout, store.append(&recs)).await {
                    Ok(inner) => inner,
                    Err(e) => Err(PortError::Timeout(e.to_string())),
                }
            }
        })
        .await;

        if let Err(e) = result {
            self.reject(e.code()).await;
            counter!("arrowlog_batches_rejected_total", "reason" => e.code()).increment(1);
            return Err(CoreError::Port(e));
        }

        let (min_time, max_time) = records.iter().fold((i64::MAX, i64::MIN), |(lo, hi), r| {
            (lo.min(r.time_point.value()), hi.max(r.time_point.value()))
        });

        let new_entities = self.announce_entities(&records).await;

        counter!("arrowlog_records_ingested_total").increment(records.len() as u64);
        self.events
            .publish(IngestEvent::BatchAppended {
                count: records.len(),
                min_time,
                max_time,
                at: Utc::now(),
            })
            .await;
        info!(count = records.len(), min_time, max_time, "batch appended");

        Ok(IngestReceipt {
            appended: records.len(),
            new_entities,
        })
    }

    /// Publishes `EntityDiscovered` for each first-seen entity and returns the
    /// number of new entities.
    async fn announce_entities(&self, records: &[LogRecord]) -> usize {
        let mut fresh = Vec::new();
        {
            let mut seen = self.seen_entities.lock();
            for r in records {
                let path = r.entity_path.as_str();
                if seen.insert(path.to_owned()) {
                    fresh.push(path.to_owned());
                }
            }
        }
        for path in &fresh {
            self.events
                .publish(IngestEvent::EntityDiscovered {
                    entity_path: path.clone(),
                    at: Utc::now(),
                })
                .await;
        }
        fresh.len()
    }

    async fn reject(&self, reason: &str) {
        warn!(reason, "batch rejected");
        self.events
            .publish(IngestEvent::BatchRejected {
                reason: reason.to_owned(),
                at: Utc::now(),
            })
            .await;
    }

    /// Returns store-wide statistics.
    ///
    /// # Errors
    /// Propagates a [`CoreError::Port`] if the store fails.
    pub async fn stats(&self) -> Result<arrowlog_types::StoreStats, CoreError> {
        Ok(self.store.stats().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::{MockEventSink, MockRecordStore};
    use arrowlog_resilience::ManualClock;
    use arrowlog_types::{
        ComponentName, ComponentValue, EntityPath, StoreStats, TimePoint, Timeline,
    };
    use std::sync::Arc;

    fn record(entity: &str, t: i64) -> LogRecord {
        LogRecord::new(
            EntityPath::parse(entity).unwrap(),
            Timeline::parse("frame").unwrap(),
            TimePoint(t),
            ComponentName::parse("x").unwrap(),
            ComponentValue::scalar(1.0).unwrap(),
        )
    }

    fn engine_with(store: MockRecordStore, capacity: f64) -> IngestEngine<ManualClock> {
        let mut sink = MockEventSink::new();
        sink.expect_publish().returning(|_| ());
        let limiter = RateLimiter::new(capacity, 0.0, Arc::new(ManualClock::new()));
        IngestEngine::new(
            Arc::new(store),
            Arc::new(sink),
            limiter,
            EngineConfig {
                max_batch: 100,
                ..EngineConfig::default()
            },
        )
    }

    #[tokio::test]
    async fn ingests_and_counts_new_entities() {
        let mut store = MockRecordStore::new();
        store.expect_append().returning(|_| Ok(()));
        let engine = engine_with(store, 1000.0);
        let recs = vec![record("/a", 1), record("/a", 2), record("/b", 3)];
        let receipt = engine.ingest(recs).await.unwrap();
        assert_eq!(receipt.appended, 3);
        assert_eq!(receipt.new_entities, 2);
    }

    #[tokio::test]
    async fn empty_batch_is_noop() {
        let store = MockRecordStore::new();
        let engine = engine_with(store, 1000.0);
        let r = engine.ingest(vec![]).await.unwrap();
        assert_eq!(r.appended, 0);
    }

    #[tokio::test]
    async fn rejects_oversized_batch() {
        let store = MockRecordStore::new();
        let engine = engine_with(store, 100_000.0);
        let recs: Vec<_> = (0..101).map(|i| record("/a", i)).collect();
        let err = engine.ingest(recs).await.unwrap_err();
        assert!(matches!(err, CoreError::BatchTooLarge { .. }));
    }

    #[tokio::test]
    async fn throttles_when_bucket_empty() {
        let store = MockRecordStore::new();
        let engine = engine_with(store, 2.0);
        let recs = vec![record("/a", 1), record("/a", 2), record("/a", 3)];
        let err = engine.ingest(recs).await.unwrap_err();
        assert!(matches!(err, CoreError::Throttled));
    }

    #[tokio::test]
    async fn retries_transient_store_failure() {
        let mut store = MockRecordStore::new();
        let mut n = 0;
        store.expect_append().returning(move |_| {
            n += 1;
            if n < 2 {
                Err(PortError::Unavailable("cold".into()))
            } else {
                Ok(())
            }
        });
        let engine = engine_with(store, 1000.0);
        let r = engine.ingest(vec![record("/a", 1)]).await.unwrap();
        assert_eq!(r.appended, 1);
    }

    #[tokio::test]
    async fn surfaces_non_retryable_store_failure() {
        let mut store = MockRecordStore::new();
        store
            .expect_append()
            .returning(|_| Err(PortError::Internal("bad schema".into())));
        let engine = engine_with(store, 1000.0);
        let err = engine.ingest(vec![record("/a", 1)]).await.unwrap_err();
        assert!(matches!(err, CoreError::Port(PortError::Internal(_))));
    }

    #[tokio::test]
    async fn stats_delegates_to_store() {
        let mut store = MockRecordStore::new();
        store.expect_stats().returning(|| {
            Ok(StoreStats {
                rows: 5,
                entities: 2,
                timelines: 1,
                partitions: 1,
            })
        });
        let engine = engine_with(store, 1.0);
        assert_eq!(engine.stats().await.unwrap().rows, 5);
    }
}
