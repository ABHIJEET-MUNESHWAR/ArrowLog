//! ArrowLog node binary entry point.

use clap::Parser;

use arrowlog_node::{config::Cli, run};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let cli = Cli::parse();
    run(cli).await
}
