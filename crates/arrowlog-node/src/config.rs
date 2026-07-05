//! Command-line configuration for the ArrowLog node.

use clap::{Args, Parser, Subcommand};

/// ArrowLog: an Apache Arrow + DataFusion columnar temporal query engine.
#[derive(Debug, Parser)]
#[command(name = "arrowlog-node", version, about)]
pub struct Cli {
    /// Emit logs as structured JSON (otherwise human-readable).
    #[arg(long, env = "ARROWLOG_LOG_JSON", global = true)]
    pub log_json: bool,

    /// The subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Top-level subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the HTTP + GraphQL server.
    Serve(ServeArgs),
    /// Run a self-contained ingest/query demo and print a report.
    Demo(DemoArgs),
}

/// Arguments for the `serve` subcommand.
#[derive(Debug, Clone, Args)]
pub struct ServeArgs {
    /// The host/interface to bind.
    #[arg(long, env = "ARROWLOG_HOST", default_value = "127.0.0.1")]
    pub host: String,

    /// The TCP port to bind.
    #[arg(long, env = "ARROWLOG_PORT", default_value_t = 8080)]
    pub port: u16,

    /// Time span (in time-point units) covered by each storage partition.
    #[arg(long, env = "ARROWLOG_PARTITION_SPAN", default_value_t = 1_000_000)]
    pub partition_span: i64,

    /// Capacity of the ingest-event broadcast channel.
    #[arg(long, env = "ARROWLOG_EVENT_CAPACITY", default_value_t = 1024)]
    pub event_capacity: usize,
}

impl Default for ServeArgs {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8080,
            partition_span: 1_000_000,
            event_capacity: 1024,
        }
    }
}

/// Arguments for the `demo` subcommand.
#[derive(Debug, Clone, Copy, Args)]
pub struct DemoArgs {
    /// Number of timeline steps (frames) to synthesize.
    #[arg(long, default_value_t = 2_000)]
    pub steps: usize,

    /// Size in bytes of each synthetic camera-image blob.
    #[arg(long, default_value_t = 512)]
    pub image_bytes: usize,
}

impl Default for DemoArgs {
    fn default() -> Self {
        Self {
            steps: 2_000,
            image_bytes: 512,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_verifies() {
        Cli::command().debug_assert();
    }

    #[test]
    fn defaults_are_sane() {
        let s = ServeArgs::default();
        assert_eq!(s.port, 8080);
        assert!(s.partition_span > 0);
        let d = DemoArgs::default();
        assert!(d.steps > 0);
    }

    #[test]
    fn parses_serve_with_overrides() {
        let cli = Cli::try_parse_from(["arrowlog-node", "serve", "--port", "9090"]).unwrap();
        match cli.command {
            Command::Serve(a) => assert_eq!(a.port, 9090),
            _ => panic!("expected serve"),
        }
    }

    #[test]
    fn parses_demo() {
        let cli = Cli::try_parse_from(["arrowlog-node", "demo", "--steps", "10"]).unwrap();
        match cli.command {
            Command::Demo(a) => assert_eq!(a.steps, 10),
            _ => panic!("expected demo"),
        }
    }
}
