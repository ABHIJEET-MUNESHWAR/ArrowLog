//! # arrowlog-core
//!
//! The hexagonal core of ArrowLog. Defines the outbound [`ports`] (record
//! store, SQL executor, event sink/stream), the CQRS write path
//! ([`IngestEngine`]), and the read path ([`QueryService`]).
//!
//! This crate contains **no** Arrow, DataFusion, HTTP, or database code — only
//! domain logic and trait boundaries — so it is fully unit-testable with mocks.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod engine;
pub mod error;
pub mod event;
pub mod ports;
pub mod query;

pub use config::EngineConfig;
pub use engine::{IngestEngine, IngestReceipt};
pub use error::{CoreError, PortError};
pub use event::{IngestEvent, RecordRef};
pub use ports::{EventSink, IngestEventStream, QueryExecutor, RecordStore};
pub use query::QueryService;
