//! Stable tool error codes and conversions from client errors.

use std::error::Error as StdError;

use blokli_client::{BlokliClientError, ErrorKind, TrackingErrorKind};
use rmcp::{
    ErrorData,
    handler::server::tool::IntoCallToolResult,
    model::{CallToolResponse, CallToolResult},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;

/// A malformed or missing tool argument.
pub const INVALID_ARGUMENT: &str = "INVALID_ARGUMENT";
/// The requested record does not exist.
pub const NOT_FOUND: &str = "NOT_FOUND";
/// Blokli or the network failed while serving the request.
pub const UPSTREAM_ERROR: &str = "UPSTREAM_ERROR";
/// The operation did not finish before its deadline.
pub const TIMEOUT: &str = "TIMEOUT";
/// The tool is registered but not allowed by the server configuration.
pub const FORBIDDEN: &str = "FORBIDDEN";

/// Stable error codes returned by every tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    /// A malformed or missing tool argument.
    InvalidArgument,
    /// The requested record does not exist.
    NotFound,
    /// Blokli or the network failed while serving the request.
    UpstreamError,
    /// The operation did not finish before its deadline.
    Timeout,
    /// The tool is registered but not allowed by the server configuration.
    Forbidden,
}

impl ErrorCode {
    /// Returns the stable string code sent to the agent.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => INVALID_ARGUMENT,
            Self::NotFound => NOT_FOUND,
            Self::UpstreamError => UPSTREAM_ERROR,
            Self::Timeout => TIMEOUT,
            Self::Forbidden => FORBIDDEN,
        }
    }
}

/// A tool error that is returned as a structured MCP tool result, not a protocol error.
#[derive(Debug, Clone)]
pub struct ToolError {
    /// Stable error code.
    pub code: ErrorCode,
    /// Human-readable message with endpoint credentials removed.
    pub message: String,
    /// Optional machine-readable details, such as a transaction id.
    pub details: Option<Value>,
}

impl ToolError {
    /// Creates a tool error with a stable code and a message.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    /// Creates an `INVALID_ARGUMENT` error.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidArgument, message)
    }

    /// Creates a `NOT_FOUND` error.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// Creates an `UPSTREAM_ERROR` error.
    pub fn upstream(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::UpstreamError, message)
    }

    /// Creates a `TIMEOUT` error.
    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Timeout, message)
    }

    /// Creates a `FORBIDDEN` error.
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    /// Adds machine-readable details to the error.
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    /// Renders the error as the structured content of an MCP tool error.
    pub fn to_value(&self) -> Value {
        let mut error = Map::new();
        error.insert("code".to_owned(), Value::String(self.code.as_str().to_owned()));
        error.insert("message".to_owned(), Value::String(self.message.clone()));
        if let Some(details) = &self.details {
            error.insert("details".to_owned(), details.clone());
        }
        Value::Object(error)
    }

    /// Returns the public error view.
    pub fn view(&self) -> ToolErrorView {
        ToolErrorView {
            code: self.code.as_str().to_owned(),
            message: self.message.clone(),
            details: self.details.clone(),
        }
    }
}

impl IntoCallToolResult for ToolError {
    fn into_call_tool_result(self) -> Result<CallToolResponse, ErrorData> {
        Ok(CallToolResult::structured_error(self.to_value()).into())
    }
}

impl std::fmt::Display for ToolError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for ToolError {}

/// Serializable form of a tool error used inside snapshot sections.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ToolErrorView {
    /// Stable error code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
    /// Optional machine-readable details.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// Converts a client error into a tool error, removing endpoint credentials from the message.
pub fn from_client(error: &BlokliClientError, endpoint: &Url) -> ToolError {
    if matches!(error.kind(), ErrorKind::TrackingError(TrackingErrorKind::Timeout)) {
        return ToolError::timeout("transaction tracking timed out");
    }
    if is_timeout(error) {
        return ToolError::timeout("the Blokli request timed out");
    }

    let message = error_message(error, endpoint);

    match error.kind() {
        ErrorKind::InvalidInput(_) => ToolError::invalid(message),
        ErrorKind::BlokliError { kind, code, .. } => {
            if kind.contains("invalid transaction id") {
                ToolError::invalid(message)
            } else if code.eq_ignore_ascii_case(NOT_FOUND) || kind.contains("not found") {
                ToolError::not_found(message)
            } else if kind.contains("invalid address") || kind.contains("missing filter") {
                ToolError::invalid(message)
            } else {
                ToolError::upstream(message)
            }
        }
        ErrorKind::NoData => ToolError::not_found("Blokli returned no data for this request"),
        ErrorKind::TrackingError(_) => ToolError::upstream(message),
        _ => ToolError::upstream(message),
    }
}

/// Formats a client error without the endpoint URL.
fn error_message(error: &BlokliClientError, endpoint: &Url) -> String {
    match error.kind() {
        ErrorKind::Reqwest(reqwest_error) => {
            // `BlokliClientError` exposes the reqwest error by reference, so remove its URL before formatting.
            let mut message = reqwest_error.to_string();
            if let Some(url) = reqwest_error.url() {
                message = message.replace(url.as_str(), "<blokli-endpoint>");
            }
            sanitize(&message, endpoint)
        }
        _ => sanitize(&error.to_string(), endpoint),
    }
}

/// Returns whether the error is a client, HTTP, or SSE timeout.
fn is_timeout(error: &BlokliClientError) -> bool {
    match error.kind() {
        ErrorKind::Timeout => true,
        ErrorKind::TrackingError(TrackingErrorKind::Timeout) => true,
        ErrorKind::Reqwest(reqwest_error) => reqwest_error.is_timeout(),
        ErrorKind::Cynic(cynic_error) => source_is_timeout(cynic_error),
        ErrorKind::Subscription(sse_error) => {
            matches!(**sse_error, eventsource_client::Error::TimedOut) || source_is_timeout(sse_error.as_ref())
        }
        _ => false,
    }
}

/// Walks an error's source chain and returns whether a reqwest or IO timeout caused it.
fn source_is_timeout(error: &(dyn StdError + 'static)) -> bool {
    let mut source = error.source();

    while let Some(cause) = source {
        if let Some(reqwest_error) = cause.downcast_ref::<reqwest::Error>()
            && reqwest_error.is_timeout()
        {
            return true;
        }
        if let Some(io_error) = cause.downcast_ref::<std::io::Error>()
            && io_error.kind() == std::io::ErrorKind::TimedOut
        {
            return true;
        }
        source = cause.source();
    }

    false
}

/// Removes the configured endpoint and URL userinfo from a message.
///
/// The endpoint is normalized before it is compared, so a trailing slash, a path prefix, or a query string in the
/// configured URL cannot hide the endpoint. Query strings and fragments are removed from every URL in the message.
pub fn sanitize(message: &str, endpoint: &Url) -> String {
    let mut redacted = sanitize_urls(message);

    for variant in endpoint_variants(endpoint) {
        redacted = redacted.replace(&variant, "<blokli-endpoint>");
    }

    redacted
}

/// Returns the endpoint spellings that must be redacted, longest first.
fn endpoint_variants(endpoint: &Url) -> Vec<String> {
    let mut variants = Vec::new();

    let mut clean = endpoint.clone();
    clean.set_query(None);
    clean.set_fragment(None);

    let mut without_userinfo = clean.clone();
    let _ = without_userinfo.set_username("");
    let _ = without_userinfo.set_password(None);

    let mut urls = vec![endpoint.clone(), clean, without_userinfo];
    if let Some(graphql) = derive_graphql_url(&urls[1]) {
        urls.push(graphql);
    }
    if let Some(graphql) = derive_graphql_url(&urls[2]) {
        urls.push(graphql);
    }

    for url in urls {
        push_with_slash_variants(&mut variants, url.as_str());
        push_with_slash_variants(&mut variants, &sanitize_urls(url.as_str()));
    }

    variants.sort_by_key(|variant| std::cmp::Reverse(variant.len()));
    variants.dedup();
    variants
}

/// Adds a URL spelling with and without a trailing slash.
fn push_with_slash_variants(variants: &mut Vec<String>, text: &str) {
    variants.push(text.to_owned());
    if text.ends_with('/') {
        variants.push(text.trim_end_matches('/').to_owned());
    } else {
        variants.push(format!("{text}/"));
    }
}

/// Derives the GraphQL URL the same way `BlokliClient` does.
fn derive_graphql_url(base: &Url) -> Option<Url> {
    let mut base = base.clone();
    if !base.path().ends_with('/') {
        base.set_path(&format!("{}/", base.path()));
    }
    base.join("graphql").ok()
}

/// Redacts URL userinfo and removes query strings and fragments from URLs.
fn sanitize_urls(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    let mut index = 0;

    while let Some(scheme_offset) = message[index..].find("://") {
        let scheme_end = index + scheme_offset;
        output.push_str(&message[index..scheme_end + 3]);

        let after_scheme = scheme_end + 3;
        let authority_end = find_url_end(
            message,
            after_scheme,
            &['/', '?', '#', ')', '"', '\'', ' ', '\n', '\r', '\t'],
        );
        let authority = &message[after_scheme..authority_end];

        if let Some(userinfo_end) = authority.rfind('@') {
            output.push_str("<redacted>");
            output.push_str(&authority[userinfo_end..]);
        } else {
            output.push_str(authority);
        }

        let mut cursor = authority_end;
        if message[cursor..].starts_with('/') {
            let path_end = find_url_end(message, cursor, &['?', '#', ')', '"', '\'', ' ', '\n', '\r', '\t']);
            output.push_str(&message[cursor..path_end]);
            cursor = path_end;
        }

        if message[cursor..].starts_with('?') || message[cursor..].starts_with('#') {
            cursor = skip_url_query_or_fragment(message, cursor);
        }

        index = cursor;
    }

    output.push_str(&message[index..]);
    output
}

/// Finds the first delimiter for a URL component.
fn find_url_end(message: &str, start: usize, terminators: &[char]) -> usize {
    message[start..]
        .find(|character: char| terminators.contains(&character))
        .map(|offset| start + offset)
        .unwrap_or(message.len())
}

/// Skips a URL query string or fragment, including its delimiter.
fn skip_url_query_or_fragment(message: &str, start: usize) -> usize {
    message[start..]
        .find(|character: char| character.is_whitespace() || matches!(character, ')' | '"' | '\''))
        .map(|offset| start + offset)
        .unwrap_or(message.len())
}

#[cfg(test)]
mod tests {
    use blokli_client::{BlokliClientError, ErrorKind, TrackingErrorKind};
    use url::Url;

    use super::{ErrorCode, from_client, sanitize, sanitize_urls};

    fn endpoint() -> Url {
        "https://blokli.example.org"
            .parse()
            .expect("the test endpoint should parse")
    }

    #[test]
    fn sanitize_removes_the_endpoint() {
        assert_eq!(
            sanitize("request to https://blokli.example.org/graphql failed", &endpoint()),
            "request to <blokli-endpoint> failed"
        );
    }

    #[test]
    fn sanitize_handles_normalized_endpoints_and_url_secrets() {
        let endpoint: Url = "https://blokli.example.org/prefix/?api_key=secret"
            .parse()
            .expect("the test endpoint should parse");
        let message = "GET https://blokli.example.org/prefix/?api_key=secret failed; \
                       retry https://blokli.example.org/prefix/graphql?token=secret#frag; \
                       see https://other.example/path?token=secret#frag and \
                       https://user:pass@other.example/path?token=secret";

        let sanitized = sanitize(message, &endpoint);

        assert!(!sanitized.contains("secret"), "{sanitized}");
        assert!(!sanitized.contains("api_key"), "{sanitized}");
        assert!(!sanitized.contains("blokli.example.org"), "{sanitized}");
        assert!(sanitized.contains("https://other.example/path"), "{sanitized}");
        assert!(
            sanitized.contains("https://<redacted>@other.example/path"),
            "{sanitized}"
        );
    }

    #[test]
    fn sanitize_removes_endpoint_credentials() {
        let endpoint: Url = "https://user:pass@blokli.example.org/prefix?api_key=secret"
            .parse()
            .expect("the test endpoint should parse");
        let sanitized = sanitize(
            "GET https://user:pass@blokli.example.org/prefix/graphql?token=secret failed",
            &endpoint,
        );

        assert_eq!(sanitized, "GET <blokli-endpoint> failed");
        assert!(!sanitized.contains("pass"), "{sanitized}");
        assert!(!sanitized.contains("secret"), "{sanitized}");
        assert!(!sanitized.contains("blokli.example.org"), "{sanitized}");
    }

    #[test]
    fn sanitize_redacts_url_userinfo() {
        assert_eq!(
            sanitize_urls("failed at https://user:secret@example.org/graphql"),
            "failed at https://<redacted>@example.org/graphql"
        );
    }

    #[test]
    fn invalid_transaction_id_is_invalid_argument() {
        let error: BlokliClientError = ErrorKind::BlokliError {
            kind: "invalid transaction id",
            code: "INVALID_TRANSACTION_ID".to_owned(),
            message: "bad id".to_owned(),
        }
        .into();

        let tool_error = from_client(&error, &endpoint());
        assert_eq!(tool_error.code, ErrorCode::InvalidArgument);
    }

    #[test]
    fn no_data_is_not_found() {
        let error: BlokliClientError = ErrorKind::NoData.into();
        let tool_error = from_client(&error, &endpoint());
        assert_eq!(tool_error.code, ErrorCode::NotFound);
    }

    #[test]
    fn timeout_is_timeout() {
        let error: BlokliClientError = ErrorKind::Timeout.into();
        let tool_error = from_client(&error, &endpoint());
        assert_eq!(tool_error.code, ErrorCode::Timeout);

        let tracking: BlokliClientError = ErrorKind::TrackingError(TrackingErrorKind::Timeout).into();
        let tool_error = from_client(&tracking, &endpoint());
        assert_eq!(tool_error.code, ErrorCode::Timeout);
        assert_eq!(tool_error.message, "transaction tracking timed out");
    }
}
