//! The GraphQL schema: `QueryRoot`, `MutationRoot`, `SubscriptionRoot`, and the
//! shared [`ApiContext`] that carries the engine, query service, and event
//! stream into resolvers.

use std::fmt::Display;
use std::sync::Arc;

use arrowlog_core::{IngestEngine, IngestEventStream, QueryService};
use arrowlog_types::{ComponentName, EntityPath, RangeQuery, TimePoint, TimeRange, Timeline};
use async_graphql::{Context, EmptyMutation, Object, Schema, Subscription};
use futures::{Stream, StreamExt};

use crate::types::{
    IngestEventObject, IngestReceiptObject, LogRecordInput, RangeQueryInput, ResultRowObject,
    ScalarStatsObject, StoreStatsObject,
};

/// Shared context injected into every resolver.
#[derive(Clone)]
pub struct ApiContext {
    /// Write path.
    pub ingest: IngestEngine,
    /// Read path.
    pub query: QueryService,
    /// Live event stream (subscriptions).
    pub events: Arc<dyn IngestEventStream>,
}

/// Fully-typed schema alias.
pub type ArrowLogSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;

fn to_err<E: Display>(e: E) -> async_graphql::Error {
    async_graphql::Error::new(e.to_string())
}

/// Read-only queries.
pub struct QueryRoot;

#[Object]
impl QueryRoot {
    /// The API version string.
    async fn api_version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// Store-wide statistics (rows, entities, timelines, partitions).
    async fn store_stats(&self, ctx: &Context<'_>) -> async_graphql::Result<StoreStatsObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        Ok(c.ingest.stats().await.map_err(to_err)?.into())
    }

    /// A structured range query with partition pruning and time filtering.
    async fn range_query(
        &self,
        ctx: &Context<'_>,
        input: RangeQueryInput,
    ) -> async_graphql::Result<Vec<ResultRowObject>> {
        let c = ctx.data_unchecked::<ApiContext>();
        let component = match input.component {
            Some(s) => Some(ComponentName::parse(s).map_err(to_err)?),
            None => None,
        };
        let query = RangeQuery {
            entity_path: EntityPath::parse(input.entity_path).map_err(to_err)?,
            timeline: Timeline::parse(input.timeline).map_err(to_err)?,
            component,
            range: TimeRange::new(TimePoint(input.start), TimePoint(input.end)),
            limit: input.limit.max(0) as usize,
        };
        let rows = c.query.range_query(&query).await.map_err(to_err)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Aggregate scalar statistics for a component over a window.
    async fn scalar_stats(
        &self,
        ctx: &Context<'_>,
        entity_path: String,
        timeline: String,
        component: String,
        start: i64,
        end: i64,
    ) -> async_graphql::Result<Option<ScalarStatsObject>> {
        let c = ctx.data_unchecked::<ApiContext>();
        let stats = c
            .query
            .scalar_stats(
                &EntityPath::parse(entity_path).map_err(to_err)?,
                &Timeline::parse(timeline).map_err(to_err)?,
                &ComponentName::parse(component).map_err(to_err)?,
                TimeRange::new(TimePoint(start), TimePoint(end)),
            )
            .await
            .map_err(to_err)?;
        Ok(stats.map(Into::into))
    }

    /// Executes a read-only SQL statement against the columnar data via
    /// DataFusion. Non-`SELECT`/`WITH` statements are rejected.
    async fn sql(
        &self,
        ctx: &Context<'_>,
        statement: String,
    ) -> async_graphql::Result<Vec<ResultRowObject>> {
        let c = ctx.data_unchecked::<ApiContext>();
        let rows = c.query.sql(&statement).await.map_err(to_err)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }
}

/// Write mutations.
pub struct MutationRoot;

#[Object]
impl MutationRoot {
    /// Ingests a batch of multimodal records.
    async fn ingest(
        &self,
        ctx: &Context<'_>,
        records: Vec<LogRecordInput>,
    ) -> async_graphql::Result<IngestReceiptObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        let mut domain = Vec::with_capacity(records.len());
        for r in records {
            domain.push(r.into_domain().map_err(to_err)?);
        }
        let receipt = c.ingest.ingest(domain).await.map_err(to_err)?;
        Ok(receipt.into())
    }
}

/// Live subscriptions (the CQRS read side).
pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    /// Streams ingest events (batch appended / entity discovered / rejected).
    async fn ingest_events(&self, ctx: &Context<'_>) -> impl Stream<Item = IngestEventObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        c.events.subscribe().map(IngestEventObject::from)
    }
}

/// Builds the schema with depth/complexity limits and the shared context.
#[must_use]
pub fn build_schema(ctx: ApiContext) -> ArrowLogSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .limit_depth(12)
        .limit_complexity(512)
        .data(ctx)
        .finish()
}

/// A schema with no mutations, used where only reads are exposed.
pub type ReadOnlySchema = Schema<QueryRoot, EmptyMutation, SubscriptionRoot>;

#[cfg(test)]
mod tests {
    use super::*;
    use arrowlog_core::EngineConfig;
    use arrowlog_infra::{ArrowRecordStore, BroadcastEventBus, DataFusionQueryExecutor};
    use arrowlog_resilience::{RateLimiter, SystemClock};

    fn ctx() -> ApiContext {
        let store = Arc::new(ArrowRecordStore::new(1000));
        let bus = Arc::new(BroadcastEventBus::new(64));
        let limiter = RateLimiter::new(1e9, 1e9, Arc::new(SystemClock::new()));
        let engine =
            IngestEngine::new(store.clone(), bus.clone(), limiter, EngineConfig::default());
        let executor = Arc::new(DataFusionQueryExecutor::new(store.clone()));
        let query = QueryService::new(store, executor, EngineConfig::default());
        ApiContext {
            ingest: engine,
            query,
            events: bus,
        }
    }

    #[tokio::test]
    async fn ingest_then_query_roundtrip() {
        let schema = build_schema(ctx());
        let m = r#"mutation { ingest(records: [
            { entityPath: "/a", timeline: "frame", timePoint: 1, component: "x", scalar: 2.5 }
        ]) { appended newEntities } }"#;
        let res = schema.execute(m).await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);

        let q = r#"{ rangeQuery(input: { entityPath: "/a", timeline: "frame", start: 0, end: 10 }) { timePoint scalar } }"#;
        let res = schema.execute(q).await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
        let data = res.data.to_string();
        assert!(data.contains("2.5"));
    }

    #[tokio::test]
    async fn sql_query_via_datafusion() {
        let schema = build_schema(ctx());
        let m = r#"mutation { ingest(records: [
            { entityPath: "/a", timeline: "frame", timePoint: 1, component: "x", scalar: 9.0 }
        ]) { appended } }"#;
        schema.execute(m).await;
        let q = r#"{ sql(statement: "SELECT * FROM records WHERE scalar > 5") { scalar } }"#;
        let res = schema.execute(q).await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
        assert!(res.data.to_string().contains("9"));
    }

    #[tokio::test]
    async fn sql_rejects_mutation_statement() {
        let schema = build_schema(ctx());
        let q = r#"{ sql(statement: "DROP TABLE records") { scalar } }"#;
        let res = schema.execute(q).await;
        assert!(!res.errors.is_empty());
    }

    #[tokio::test]
    async fn api_version_resolves() {
        let schema = build_schema(ctx());
        let res = schema.execute("{ apiVersion }").await;
        assert!(res.errors.is_empty());
    }

    #[tokio::test]
    async fn store_stats_query() {
        let schema = build_schema(ctx());
        let res = schema.execute("{ storeStats { rows partitions } }").await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
    }
}
