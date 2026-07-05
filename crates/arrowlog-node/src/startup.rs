//! Composition root: wires adapters into the engine and builds the HTTP app.

use std::sync::Arc;

use anyhow::Context as _;
use arrowlog_api::{build_schema, ApiContext, ArrowLogSchema};
use arrowlog_core::{EngineConfig, IngestEngine, QueryService};
use arrowlog_infra::{ArrowRecordStore, BroadcastEventBus, DataFusionQueryExecutor};
use arrowlog_resilience::{RateLimiter, SystemClock};
use async_graphql::http::{playground_source, GraphQLPlaygroundConfig};
use async_graphql_axum::{GraphQLRequest, GraphQLResponse, GraphQLSubscription};
use axum::{
    extract::State,
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use metrics_exporter_prometheus::PrometheusHandle;
use tower_http::trace::TraceLayer;

use crate::config::ServeArgs;

/// State shared across HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    /// The GraphQL schema.
    pub schema: ArrowLogSchema,
    /// The Prometheus render handle for the `/metrics` endpoint.
    pub metrics: PrometheusHandle,
}

/// Builds a fully-wired [`ApiContext`] from serve arguments.
///
/// A single [`BroadcastEventBus`] is shared as both the write-side `EventSink`
/// and the read-side `IngestEventStream` (CQRS).
#[must_use]
pub fn build_context(args: &ServeArgs) -> ApiContext {
    let cfg = EngineConfig {
        partition_span: args.partition_span,
        ..EngineConfig::default()
    };
    let store = Arc::new(ArrowRecordStore::new(args.partition_span));
    let bus = Arc::new(BroadcastEventBus::new(args.event_capacity));
    let limiter = RateLimiter::new(
        cfg.ingest_capacity,
        cfg.ingest_refill_per_sec,
        Arc::new(SystemClock::new()),
    );
    let engine = IngestEngine::new(store.clone(), bus.clone(), limiter, cfg.clone());
    let executor = Arc::new(DataFusionQueryExecutor::new(store.clone()));
    let query = QueryService::new(store, executor, cfg);
    ApiContext {
        ingest: engine,
        query,
        events: bus,
    }
}

/// Builds the axum application router.
pub fn build_app(ctx: ApiContext, metrics: PrometheusHandle) -> Router {
    let schema = build_schema(ctx);
    let state = AppState {
        schema: schema.clone(),
        metrics,
    };
    Router::new()
        .route("/graphql", get(graphql_playground).post(graphql_handler))
        .route_service("/graphql/ws", GraphQLSubscription::new(schema))
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        .route("/metrics", get(metrics_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn graphql_handler(State(state): State<AppState>, req: GraphQLRequest) -> GraphQLResponse {
    state.schema.execute(req.into_inner()).await.into()
}

async fn graphql_playground() -> impl IntoResponse {
    Html(playground_source(
        GraphQLPlaygroundConfig::new("/graphql").subscription_endpoint("/graphql/ws"),
    ))
}

async fn health_live() -> impl IntoResponse {
    "OK"
}

async fn health_ready() -> impl IntoResponse {
    "READY"
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    state.metrics.render()
}

/// Binds the listener and serves the app until a shutdown signal is received.
pub async fn run_server(args: &ServeArgs, app: Router) -> anyhow::Result<()> {
    let addr = format!("{}:{}", args.host, args.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;
    let bound = listener.local_addr().context("no local addr")?;
    tracing::info!(%bound, "arrowlog listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;
    Ok(())
}

/// Resolves when the process receives Ctrl-C or SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::build_recorder;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn app() -> Router {
        let ctx = build_context(&ServeArgs::default());
        build_app(ctx, build_recorder())
    }

    #[tokio::test]
    async fn health_endpoints_ok() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/health/live")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    #[tokio::test]
    async fn metrics_endpoint_renders() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = resp.into_body().collect().await.unwrap();
    }

    #[tokio::test]
    async fn graphql_post_executes() {
        let body = serde_json::json!({ "query": "{ apiVersion }" }).to_string();
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/graphql")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("apiVersion"));
    }

    #[tokio::test]
    async fn playground_served_on_get() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/graphql")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }
}
