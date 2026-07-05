//! # arrowlog-node
//!
//! The ArrowLog composition root: CLI parsing, telemetry, the HTTP/GraphQL
//! server, and a self-contained demo.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod demo;
pub mod startup;
pub mod telemetry;

use config::{Cli, Command};

/// Runs the node according to the parsed CLI.
pub async fn run(cli: Cli) -> anyhow::Result<()> {
    telemetry::init_tracing(cli.log_json);
    match cli.command {
        Command::Serve(args) => {
            let metrics = telemetry::install_recorder();
            let ctx = startup::build_context(&args);
            let app = startup::build_app(ctx, metrics);
            startup::run_server(&args, app).await
        }
        Command::Demo(args) => {
            let report = demo::run_demo(args).await?;
            println!("{report}");
            Ok(())
        }
    }
}
