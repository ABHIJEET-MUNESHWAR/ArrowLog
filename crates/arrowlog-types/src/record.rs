//! The temporal log record: ArrowLog's fundamental unit of ingestion.

use serde::{Deserialize, Serialize};

use crate::error::{InvalidRecord, MAX_BLOB_LEN};
use crate::ids::{ComponentName, EntityPath, TimePoint, Timeline};

/// A typed component payload. ArrowLog is multimodal: a component may be a
/// numeric scalar, a UTF-8 text value, or an opaque binary blob (e.g. an
/// encoded image or tensor).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum ComponentValue {
    /// A finite floating-point scalar (temperature, position, etc.).
    Scalar(f64),
    /// A UTF-8 text value (label, class name, etc.).
    Text(String),
    /// An opaque binary payload (image frame, serialized tensor, etc.).
    Blob(Vec<u8>),
}

impl ComponentValue {
    /// Constructs a validated scalar value.
    ///
    /// # Errors
    /// Returns [`InvalidRecord::NonFiniteScalar`] if `v` is NaN or infinite.
    pub fn scalar(v: f64) -> Result<Self, InvalidRecord> {
        if v.is_finite() {
            Ok(Self::Scalar(v))
        } else {
            Err(InvalidRecord::NonFiniteScalar(v))
        }
    }

    /// Constructs a text value.
    #[must_use]
    pub fn text(v: impl Into<String>) -> Self {
        Self::Text(v.into())
    }

    /// Constructs a validated blob value.
    ///
    /// # Errors
    /// Returns [`InvalidRecord::BlobTooLarge`] if the payload exceeds
    /// [`MAX_BLOB_LEN`].
    pub fn blob(bytes: Vec<u8>) -> Result<Self, InvalidRecord> {
        if bytes.len() > MAX_BLOB_LEN {
            return Err(InvalidRecord::BlobTooLarge(bytes.len()));
        }
        Ok(Self::Blob(bytes))
    }

    /// Returns a stable discriminant string for the value kind.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Scalar(_) => "scalar",
            Self::Text(_) => "text",
            Self::Blob(_) => "blob",
        }
    }
}

/// A single temporal observation: a component value logged for an entity at a
/// point on a timeline.
///
/// This is the anti-corruption boundary between the outside world and the Arrow
/// columnar store; it is always valid once constructed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogRecord {
    /// The entity this observation belongs to.
    pub entity_path: EntityPath,
    /// The timeline the observation is placed on.
    pub timeline: Timeline,
    /// The point on the timeline.
    pub time_point: TimePoint,
    /// The component (column) name.
    pub component: ComponentName,
    /// The typed payload.
    pub value: ComponentValue,
}

impl LogRecord {
    /// Assembles a record from already-validated parts.
    #[must_use]
    pub fn new(
        entity_path: EntityPath,
        timeline: Timeline,
        time_point: TimePoint,
        component: ComponentName,
        value: ComponentValue,
    ) -> Self {
        Self {
            entity_path,
            timeline,
            time_point,
            component,
            value,
        }
    }
}

/// A half-open time range `[start, end)` on a single timeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRange {
    /// Inclusive lower bound.
    pub start: TimePoint,
    /// Exclusive upper bound.
    pub end: TimePoint,
}

impl TimeRange {
    /// Constructs a range, normalizing so that `start <= end`.
    #[must_use]
    pub fn new(start: TimePoint, end: TimePoint) -> Self {
        if start.value() <= end.value() {
            Self { start, end }
        } else {
            Self {
                start: end,
                end: start,
            }
        }
    }

    /// Returns `true` if `t` falls within `[start, end)`.
    #[must_use]
    pub fn contains(&self, t: TimePoint) -> bool {
        t.value() >= self.start.value() && t.value() < self.end.value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec() -> LogRecord {
        LogRecord::new(
            EntityPath::parse("/robot/imu").unwrap(),
            Timeline::parse("log_time").unwrap(),
            TimePoint(100),
            ComponentName::parse("accel_x").unwrap(),
            ComponentValue::scalar(9.81).unwrap(),
        )
    }

    #[test]
    fn scalar_rejects_non_finite() {
        assert!(ComponentValue::scalar(f64::NAN).is_err());
        assert!(ComponentValue::scalar(f64::INFINITY).is_err());
        assert!(ComponentValue::scalar(1.0).is_ok());
    }

    #[test]
    fn blob_size_guard() {
        assert!(ComponentValue::blob(vec![0u8; 10]).is_ok());
        assert!(matches!(
            ComponentValue::blob(vec![0u8; MAX_BLOB_LEN + 1]),
            Err(InvalidRecord::BlobTooLarge(_))
        ));
    }

    #[test]
    fn value_kind_strings() {
        assert_eq!(ComponentValue::Scalar(1.0).kind(), "scalar");
        assert_eq!(ComponentValue::text("a").kind(), "text");
        assert_eq!(ComponentValue::Blob(vec![]).kind(), "blob");
    }

    #[test]
    fn record_roundtrips_through_json() {
        let r = rec();
        let json = serde_json::to_string(&r).unwrap();
        let back: LogRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(r, back);
    }

    #[test]
    fn time_range_normalizes_and_contains() {
        let r = TimeRange::new(TimePoint(10), TimePoint(0));
        assert_eq!(r.start, TimePoint(0));
        assert_eq!(r.end, TimePoint(10));
        assert!(r.contains(TimePoint(0)));
        assert!(r.contains(TimePoint(9)));
        assert!(!r.contains(TimePoint(10)));
    }
}
