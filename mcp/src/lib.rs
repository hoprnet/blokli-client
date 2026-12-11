//! Native Model Context Protocol server for Blokli.
//!
//! The server exposes read-only tools over Blokli's GraphQL queries and subscriptions, plus an opt-in write tool for
//! submitting signed transactions. It speaks MCP over stdio and writes logs to stderr so stdout stays a clean protocol
//! stream.
//!
//! Tool inputs are JSON schemas generated with `schemars`. Tool failures are structured MCP tool errors with stable
//! codes; they never include the configured endpoint or its credentials.

use std::sync::Arc;

use blokli_client::{BlokliClient, BlokliClientConfig};
use rmcp::handler::server::router::tool::ToolRouter;
use url::Url;

pub mod error;
mod format;
pub mod tools;
pub mod views;

/// Largest page a tool may return in one call.
pub const MAX_PAGE_SIZE: u32 = 200;
/// Largest number of events a snapshot may collect.
pub const MAX_SNAPSHOT_EVENTS: u32 = 10_000;
/// Longest a snapshot or transaction tracking call may wait.
pub const MAX_SNAPSHOT_WAIT_SECONDS: u64 = 300;
/// Write tools that `--allow-write-tools` may name.
pub const WRITE_TOOLS: &[&str] = &["submit_transaction"];

/// Server configuration shared by every tool call.
#[derive(Clone)]
pub struct McpConfig {
    /// Blokli base URL.
    url: Url,
    /// Default and maximum number of list rows returned by one call.
    page_size: u32,
    /// Default and maximum number of events a snapshot collects.
    max_events: u32,
    /// Default and maximum seconds a snapshot or transaction tracking call waits.
    max_wait_seconds: u64,
    /// Write tools explicitly allowed by the operator.
    allow_write_tools: Vec<String>,
}

impl std::fmt::Debug for McpConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpConfig")
            .field("url", &"<redacted>")
            .field("page_size", &self.page_size)
            .field("max_events", &self.max_events)
            .field("max_wait_seconds", &self.max_wait_seconds)
            .field("allow_write_tools", &self.allow_write_tools)
            .finish()
    }
}

impl McpConfig {
    /// Validates and builds a server configuration.
    ///
    /// `page_size` must be between 1 and [`MAX_PAGE_SIZE`], `max_events` between 1 and [`MAX_SNAPSHOT_EVENTS`], and
    /// `max_wait_seconds` between 1 and [`MAX_SNAPSHOT_WAIT_SECONDS`]. Every name in `allow_write_tools` must be a
    /// known write tool.
    pub fn new(
        url: Url,
        page_size: u32,
        max_events: u32,
        max_wait_seconds: u64,
        allow_write_tools: Vec<String>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(matches!(url.scheme(), "http" | "https"), "--url must use http or https");
        anyhow::ensure!(url.host_str().is_some(), "--url must include a host");
        anyhow::ensure!(
            (1..=MAX_PAGE_SIZE).contains(&page_size),
            "--page-size must be between 1 and {MAX_PAGE_SIZE}"
        );
        anyhow::ensure!(
            (1..=MAX_SNAPSHOT_EVENTS).contains(&max_events),
            "--max-events must be between 1 and {MAX_SNAPSHOT_EVENTS}"
        );
        anyhow::ensure!(
            (1..=MAX_SNAPSHOT_WAIT_SECONDS).contains(&max_wait_seconds),
            "--max-wait-seconds must be between 1 and {MAX_SNAPSHOT_WAIT_SECONDS}"
        );

        for name in &allow_write_tools {
            anyhow::ensure!(
                WRITE_TOOLS.contains(&name.as_str()),
                "unknown write tool in --allow-write-tools: {name}; known write tools are {WRITE_TOOLS:?}"
            );
        }

        Ok(Self {
            url,
            page_size,
            max_events,
            max_wait_seconds,
            allow_write_tools,
        })
    }

    /// Returns whether the operator allowed the named write tool.
    pub fn allows_write_tool(&self, name: &str) -> bool {
        self.allow_write_tools.iter().any(|allowed| allowed == name)
    }
}

/// MCP server backed by one [`BlokliClient`].
#[derive(Clone)]
pub struct BlokliMcp {
    client: BlokliClient,
    config: Arc<McpConfig>,
    endpoint: Url,
    tool_router: ToolRouter<Self>,
}

impl std::fmt::Debug for BlokliMcp {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BlokliMcp")
            .field("config", &self.config)
            .field("endpoint", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl BlokliMcp {
    /// Builds the server and registers only the write tools the configuration allows.
    pub fn new(config: McpConfig) -> anyhow::Result<Self> {
        let client = BlokliClient::new(config.url.clone(), BlokliClientConfig::default());
        let endpoint = config.url.clone();
        let mut tool_router = Self::tool_router();

        for &name in WRITE_TOOLS {
            if !config.allows_write_tool(name) {
                tool_router.remove_route(name);
            }
        }

        Ok(Self {
            client,
            config: Arc::new(config),
            endpoint,
            tool_router,
        })
    }

    /// Returns the names of the tools this server currently exposes, sorted.
    pub fn tool_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .tool_router
            .list_all()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect();
        names.sort();
        names
    }
}
