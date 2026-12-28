use std::io::stderr;

use anyhow::{Context, Result, anyhow};
use blokli_client::{BlokliClient, BlokliClientConfig};
use blokli_mcp::{Cli, LogLevel, McpServer, validate_url};
use clap::Parser;
use rmcp::{ServiceExt, transport::stdio};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    validate_url(&cli.url)?;
    init_logging(cli.log_level)?;

    let client =
        BlokliClient::try_new(cli.url, BlokliClientConfig::default()).context("failed to create the Blokli client")?;
    let server = McpServer::new(client, cli.page_size, cli.allow_writes)?;

    let service = server.serve(stdio()).await.context("failed to start the MCP server")?;
    service.waiting().await.context("MCP server stopped")?;

    Ok(())
}

fn init_logging(level: LogLevel) -> Result<()> {
    // stdout carries the MCP protocol, so logs go to stderr. Only this crate's targets are enabled; client, transport,
    // and HTTP logs can contain request URLs, GraphQL documents, and response bodies.
    let filter = EnvFilter::new(format!("off,blokli_mcp={}", level.as_str()));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(stderr)
        .with_target(false)
        .try_init()
        .map_err(|error| anyhow!("failed to initialize logging: {error}"))
}
