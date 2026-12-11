//! A stdio Model Context Protocol server for Blokli.
//!
//! The server exposes Blokli's indexed state as typed MCP tools. All read-only tools are available by default.
//! [`submit_transaction`](server::McpServer) is registered only when the server is started with
//! `--allow-writes`.
//!
//! The crate is split into a library and a binary so tests can drive the same server over an in-process MCP
//! transport.

mod cli;
mod cursor;
mod error;
mod format;
pub mod schema;
mod server;
pub mod tools;

pub use cli::{Cli, LogLevel, validate_url};
pub use error::{ToolError, ToolErrorCode};
pub use server::McpServer;
