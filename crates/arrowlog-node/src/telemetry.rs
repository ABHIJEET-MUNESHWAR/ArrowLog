//! Telemetry: structured `tracing` logging and a Prometheus metrics recorder.

use std::sync::atomic::{AtomicBool, Ordering};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

static TRACING_STARTED: AtomicBool = AtomicBool::new(false);

/// Initializes the global tracing subscriber exactly once.
///
/// Idempotent: repeated calls (e.g. in tests) are no-ops.
pub fn init_tracing(json: bool) {
    if TRACING_STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,arrowlog=debug"));

    let registry = tracing_subscriber::registry().with(filter);
    if json {
        let _ = registry
            .with(fmt::layer().json().flatten_event(true))
            .try_init();
    } else {
        let _ = registry.with(fmt::layer().compact()).try_init();
    }
}

/// Builds a Prometheus recorder handle without installing it globally.
///
/// Useful in tests and for building the `/metrics` endpoint.
#[must_use]
pub fn build_recorder() -> PrometheusHandle {
    PrometheusBuilder::new().build_recorder().handle()
}

/// Installs a global Prometheus recorder and returns its render handle.
///
/// Falls back to a non-installed handle if a recorder is already present
/// (so repeated installs in a process do not panic).
#[must_use]
pub fn install_recorder() -> PrometheusHandle {
    let builder = PrometheusBuilder::new();
    let recorder = builder.build_recorder();
    let handle = recorder.handle();
    if metrics::set_global_recorder(recorder).is_err() {
        // A recorder is already installed; return a fresh (unattached) handle.
        return build_recorder();
    }
    handle
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorder_renders() {
        let handle = build_recorder();
        // Rendering an empty recorder yields a string (possibly empty).
        let _ = handle.render();
    }

    #[test]
    fn init_tracing_is_idempotent() {
        init_tracing(false);
        init_tracing(true);
    }
}
