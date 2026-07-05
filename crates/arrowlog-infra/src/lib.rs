//! # arrowlog-infra
//!
//! Concrete adapters implementing the `arrowlog-core` ports:
//! - [`ArrowRecordStore`] — an in-memory, time-partitioned Apache Arrow store.
//! - [`DataFusionQueryExecutor`] — ad-hoc read-only SQL via Apache DataFusion.
//! - [`BroadcastEventBus`] — a CQRS event sink + subscription stream.
//! - [`generate`] — a deterministic multimodal synthetic data generator.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod bus;
pub mod generator;
pub mod query_exec;
pub mod schema;
pub mod store;

pub use bus::BroadcastEventBus;
pub use generator::{generate, GeneratorPlan};
pub use query_exec::DataFusionQueryExecutor;
pub use schema::{named_rows, record_schema, row_at, TABLE_NAME};
pub use store::{arc_store, ArrowRecordStore};
