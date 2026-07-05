//! Domain events emitted by the ingest engine (the write side of CQRS).

use arrowlog_types::{ComponentName, EntityPath, TimePoint, Timeline};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// An event published whenever the store's state changes. Consumers (GraphQL
/// subscriptions, downstream indexers) react to these without polling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum IngestEvent {
    /// A batch of records was durably appended.
    BatchAppended {
        /// How many records were appended.
        count: usize,
        /// Lowest time point in the batch.
        min_time: i64,
        /// Highest time point in the batch.
        max_time: i64,
        /// When the append committed.
        at: DateTime<Utc>,
    },
    /// A new entity path was observed for the first time.
    EntityDiscovered {
        /// The newly-seen entity path.
        entity_path: String,
        /// When it was discovered.
        at: DateTime<Utc>,
    },
    /// A batch was rejected (throttled, too large, or invalid).
    BatchRejected {
        /// Machine-readable reason code.
        reason: String,
        /// When it was rejected.
        at: DateTime<Utc>,
    },
}

impl IngestEvent {
    /// Stable discriminant string.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::BatchAppended { .. } => "batch_appended",
            Self::EntityDiscovered { .. } => "entity_discovered",
            Self::BatchRejected { .. } => "batch_rejected",
        }
    }
}

/// A lightweight descriptor of an appended record used for event summaries.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordRef {
    /// Entity path.
    pub entity_path: EntityPath,
    /// Timeline.
    pub timeline: Timeline,
    /// Time point.
    pub time_point: TimePoint,
    /// Component.
    pub component: ComponentName,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_kinds() {
        let e = IngestEvent::BatchAppended {
            count: 1,
            min_time: 0,
            max_time: 1,
            at: Utc::now(),
        };
        assert_eq!(e.kind(), "batch_appended");
        assert_eq!(
            IngestEvent::EntityDiscovered {
                entity_path: "/a".into(),
                at: Utc::now()
            }
            .kind(),
            "entity_discovered"
        );
        assert_eq!(
            IngestEvent::BatchRejected {
                reason: "throttled".into(),
                at: Utc::now()
            }
            .kind(),
            "batch_rejected"
        );
    }
}
