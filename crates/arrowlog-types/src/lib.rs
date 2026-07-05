//! # arrowlog-types
//!
//! Pure, dependency-light domain types for ArrowLog — a columnar temporal
//! query engine for multimodal log data. This crate deliberately has **no**
//! dependency on Apache Arrow, DataFusion, Tokio, or any I/O framework:
//! dependencies point inward (hexagonal architecture), so the domain stays
//! testable and reusable.
//!
//! ## Model
//! ArrowLog mirrors Rerun's data model:
//! - [`EntityPath`] — a `/`-rooted address for a logged object.
//! - [`Timeline`] — a named time axis (sequence or nanoseconds).
//! - [`ComponentName`] — a column of typed data on an entity.
//! - [`ComponentValue`] — a multimodal payload (scalar / text / blob).
//! - [`LogRecord`] — one observation `(entity, timeline, time, component, value)`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod error;
pub mod ids;
pub mod query;
pub mod record;

pub use error::{InvalidRecord, MAX_BLOB_LEN, MAX_NAME_LEN};
pub use ids::{ComponentName, EntityPath, TimePoint, Timeline};
pub use query::{RangeQuery, ResultRow, ScalarStats, ScanBounds, StoreStats};
pub use record::{ComponentValue, LogRecord, TimeRange};
