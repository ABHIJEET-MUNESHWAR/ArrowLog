//! # arrowlog-api
//!
//! The GraphQL API surface for ArrowLog, built with `async-graphql`. Exposes
//! a batch ingest mutation, structured range / scalar-stats / ad-hoc SQL
//! queries, and a live ingest-event subscription (CQRS read side).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod schema;
pub mod types;

pub use schema::{
    build_schema, ApiContext, ArrowLogSchema, MutationRoot, QueryRoot, ReadOnlySchema,
    SubscriptionRoot,
};
pub use types::{
    IngestEventObject, IngestReceiptObject, LogRecordInput, RangeQueryInput, ResultRowObject,
    ScalarStatsObject, StoreStatsObject,
};
