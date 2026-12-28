use anyhow::{Result, bail};
use clap::{Parser, ValueEnum};
use url::Url;

/// Command-line options for the Blokli MCP server.
///
/// The server speaks MCP over stdio, so stdout carries protocol messages only. Logs are written to stderr.
#[derive(Debug, Parser)]
#[command(version, about = "Model Context Protocol server for Blokli")]
pub struct Cli {
    /// Base URL of the Blokli instance, for example `https://blokli.example.org`.
    #[arg(short, long, env = "BLOKLI_URL", value_parser = clap::value_parser!(Url))]
    pub url: Url,

    /// Maximum number of items a paged tool returns in one response (1-200).
    #[arg(long, env = "BLOKLI_PAGE_SIZE", default_value_t = 50)]
    pub page_size: u16,

    /// Register the `submit_transaction` tool.
    ///
    /// The tool stays hidden from `tools/list` and cannot be called unless this flag is set.
    #[arg(long, env = "BLOKLI_ALLOW_WRITES")]
    pub allow_writes: bool,

    /// Log level for `blokli-mcp` messages. All other targets stay off.
    #[arg(long, env = "BLOKLI_LOG_LEVEL", value_enum, default_value = "info")]
    pub log_level: LogLevel,
}

/// Log levels accepted by `--log-level`.
#[derive(Clone, Copy, Debug, Default, ValueEnum)]
pub enum LogLevel {
    /// Log every event.
    Trace,
    /// Log debug events and above.
    Debug,
    /// Log informational events and above.
    #[default]
    Info,
    /// Log warnings and errors.
    Warn,
    /// Log errors only.
    Error,
    /// Disable logging.
    Off,
}

impl LogLevel {
    /// Returns the level name used in a `tracing` filter.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
            Self::Off => "off",
        }
    }
}

/// Checks that the Blokli URL uses HTTP or HTTPS and names a host.
pub fn validate_url(url: &Url) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https") {
        bail!("--url must use http or https");
    }
    if url.host_str().is_none_or(str::is_empty) {
        bail!("--url must include a host");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_url_accepts_http_and_https() {
        for value in ["http://blokli.example.org", "https://blokli.example.org/graphql"] {
            let url = Url::parse(value).expect("test URL parses");
            assert!(validate_url(&url).is_ok(), "{value} must be accepted");
        }
    }

    #[test]
    fn validate_url_rejects_other_schemes() {
        let url = Url::parse("ftp://blokli.example.org").expect("test URL parses");
        let error = validate_url(&url).expect_err("FTP must be rejected");
        assert_eq!(error.to_string(), "--url must use http or https");
    }

    #[test]
    fn url_parser_rejects_a_missing_host() {
        assert!(
            Url::parse("http://").is_err(),
            "an HTTP URL without a host must be rejected"
        );
    }
}
