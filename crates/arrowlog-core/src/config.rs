//! Engine configuration.

use std::time::Duration;

use arrowlog_resilience::RetryPolicy;

/// Tunable parameters for the ingest engine and query service.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Maximum records accepted in a single ingest batch.
    pub max_batch: usize,
    /// Token-bucket capacity for ingest admission (records).
    pub ingest_capacity: f64,
    /// Token-bucket refill rate for ingest admission (records/sec).
    pub ingest_refill_per_sec: f64,
    /// Deadline applied to a single query execution.
    pub query_timeout: Duration,
    /// Retry policy for transient store/query failures.
    pub retry: RetryPolicy,
    /// Number of time points grouped into one physical partition.
    pub partition_span: i64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_batch: 10_000,
            ingest_capacity: 100_000.0,
            ingest_refill_per_sec: 100_000.0,
            query_timeout: Duration::from_secs(5),
            retry: RetryPolicy::default(),
            partition_span: 1_000_000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_sane() {
        let c = EngineConfig::default();
        assert!(c.max_batch > 0);
        assert!(c.ingest_capacity > 0.0);
        assert!(c.partition_span > 0);
    }
}
