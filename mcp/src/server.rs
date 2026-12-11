use std::{future::Future, sync::Arc, time::Instant};

use anyhow::{Result, bail};
use blokli_client::{BlokliQueryClient, BlokliSubscriptionClient, BlokliTransactionClient};
use rmcp::{
    ServerHandler,
    handler::server::router::tool::ToolRouter,
    model::{CallToolResult, Implementation, ServerCapabilities, ServerConfig},
    tool_handler,
};
use serde_json::Value;

use crate::{error::ToolError, tools::WRITE_TOOL};

/// MCP server backed by any Blokli client implementation.
///
/// The binary uses [`blokli_client::BlokliClient`]. Tests use the in-memory `BlokliTestClient` from the client's
/// `testing` feature.
pub struct McpServer<C> {
    client: Arc<C>,
    page_size: u16,
    allow_writes: bool,
    tool_router: ToolRouter<Self>,
}

impl<C> McpServer<C>
where
    C: BlokliQueryClient + BlokliSubscriptionClient + BlokliTransactionClient + Send + Sync + 'static,
{
    /// Creates a server with the given page-size cap and write setting.
    ///
    /// `page_size` must be between 1 and 200. The `submit_transaction` tool is removed from the router unless
    /// `allow_writes` is true.
    pub fn new(client: C, page_size: u16, allow_writes: bool) -> Result<Self> {
        if !(1..=200).contains(&page_size) {
            bail!("page size must be between 1 and 200");
        }

        let mut tool_router = Self::tool_router();
        if !allow_writes {
            tool_router.remove_route(WRITE_TOOL);
        }

        Ok(Self {
            client: Arc::new(client),
            page_size,
            allow_writes,
            tool_router,
        })
    }

    /// The wrapped Blokli client.
    pub fn client(&self) -> &C {
        &self.client
    }

    /// The configured maximum page size.
    pub fn page_size(&self) -> usize {
        usize::from(self.page_size)
    }

    /// Whether transaction submission is enabled.
    pub fn allow_writes(&self) -> bool {
        self.allow_writes
    }

    /// Resolves the requested page size against the server cap.
    pub(crate) fn resolve_page_size(&self, requested: Option<u16>) -> usize {
        requested
            .map(|size| usize::from(size.max(1).min(self.page_size)))
            .unwrap_or_else(|| self.page_size())
    }

    /// Runs one tool body, logs its name, duration, and outcome, and converts the result for MCP.
    ///
    /// The future's arguments are never logged.
    pub(crate) async fn execute<F>(&self, tool: &'static str, future: F) -> CallToolResult
    where
        F: Future<Output = Result<Value, ToolError>>,
    {
        let started = Instant::now();
        match future.await {
            Ok(value) => {
                tracing::info!(
                    tool,
                    duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    outcome = "ok",
                    "tool call"
                );
                CallToolResult::structured(value)
            }
            Err(error) => {
                tracing::warn!(
                    tool,
                    duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    error_code = error.code_str(),
                    "tool call failed"
                );
                error.into_result()
            }
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl<C> ServerHandler for McpServer<C>
where
    C: BlokliQueryClient + BlokliSubscriptionClient + BlokliTransactionClient + Send + Sync + 'static,
{
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("blokli-mcp", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Read Blokli's indexed HOPR state with typed tools. Amounts carry both raw base units and token \
                 units; timestamps are RFC 3339 UTC. Paged tools return items, total, and next_cursor. Transaction \
                 submission is available only when the server was started with --allow-writes.",
            )
    }
}
