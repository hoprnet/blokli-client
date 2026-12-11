//! `blokli-mcp` command-line entry point.

use blokli_mcp::{BlokliMcp, MAX_PAGE_SIZE, MAX_SNAPSHOT_EVENTS, MAX_SNAPSHOT_WAIT_SECONDS, McpConfig};
use clap::Parser;
use rmcp::{ServiceExt, transport::stdio};
use tracing_subscriber::{EnvFilter, fmt};

#[derive(Parser)]
#[command(version, about = "A native Model Context Protocol server for Blokli", long_about = None)]
struct Cli {
    /// URL of the Blokli instance to connect to (for example, https://blokli.example.org).
    #[arg(short, long, env = "BLOKLI_URL", value_parser = clap::value_parser!(url::Url))]
    url: url::Url,
    /// Maximum rows returned by a list tool; larger results include a cursor.
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=i64::from(MAX_PAGE_SIZE)))]
    page_size: u32,
    /// Write tools to register. Empty by default; currently only `submit_transaction` is supported.
    #[arg(long, value_delimiter = ',')]
    allow_write_tools: Vec<String>,
    /// Maximum events a subscription snapshot may collect.
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=i64::from(MAX_SNAPSHOT_EVENTS)))]
    max_events: u32,
    /// Maximum seconds a snapshot or transaction tracking call may wait.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=MAX_SNAPSHOT_WAIT_SECONDS))]
    max_wait_seconds: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // stdout carries the MCP protocol, so every log line must go to stderr.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("blokli_mcp=info"));
    fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .with_level(true)
        .compact()
        .init();

    let cli = Cli::parse();
    let config = McpConfig::new(
        cli.url,
        cli.page_size,
        cli.max_events,
        cli.max_wait_seconds,
        cli.allow_write_tools,
    )?;
    let server = BlokliMcp::new(config)?;
    let running = server.serve(stdio()).await?;
    running.waiting().await?;

    Ok(())
}
