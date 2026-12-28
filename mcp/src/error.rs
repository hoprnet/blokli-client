use blokli_client::{BlokliClientError, ErrorKind};
use cynic::http::CynicReqwestError;
use rmcp::model::CallToolResult;
use serde_json::json;

/// Stable error codes returned by the MCP tools.
///
/// Agents can match on these strings without parsing the human-readable message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolErrorCode {
    /// The tool input is missing, malformed, or contradictory.
    InvalidArgument,
    /// The requested record does not exist in Blokli's indexed state.
    NotFound,
    /// A paging cursor does not belong to the supplied query arguments.
    InvalidCursor,
    /// Blokli could not be reached.
    UpstreamUnavailable,
    /// Blokli returned an error or data this server could not use.
    UpstreamError,
    /// A client-side deadline elapsed.
    Timeout,
    /// The tool needs `--allow-writes`, which is off.
    WritesDisabled,
}

impl ToolErrorCode {
    /// The stable string sent to MCP clients.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "invalid_argument",
            Self::NotFound => "not_found",
            Self::InvalidCursor => "invalid_cursor",
            Self::UpstreamUnavailable => "upstream_unavailable",
            Self::UpstreamError => "upstream_error",
            Self::Timeout => "timeout",
            Self::WritesDisabled => "writes_disabled",
        }
    }
}

/// A tool-level error with a stable code and a human-readable message.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct ToolError {
    code: ToolErrorCode,
    message: String,
}

impl ToolError {
    /// Creates an error with the given code and message.
    pub fn new(code: ToolErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Creates an `invalid_argument` error.
    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(ToolErrorCode::InvalidArgument, message)
    }

    /// Creates a `not_found` error.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ToolErrorCode::NotFound, message)
    }

    /// Creates an `invalid_cursor` error.
    pub fn invalid_cursor(message: impl Into<String>) -> Self {
        Self::new(ToolErrorCode::InvalidCursor, message)
    }

    /// Creates a `writes_disabled` error.
    pub fn writes_disabled() -> Self {
        Self::new(
            ToolErrorCode::WritesDisabled,
            "transaction submission is disabled; start the server with --allow-writes",
        )
    }

    /// The stable error code.
    pub fn code(&self) -> ToolErrorCode {
        self.code
    }

    /// The stable error code as a string.
    pub fn code_str(&self) -> &'static str {
        self.code.as_str()
    }

    /// Converts this error into an MCP tool error result.
    ///
    /// The structured content carries the stable code so an agent does not have to parse the text block.
    pub fn into_result(self) -> CallToolResult {
        CallToolResult::structured_error(json!({
            "code": self.code.as_str(),
            "message": self.message,
        }))
    }
}

impl From<BlokliClientError> for ToolError {
    fn from(error: BlokliClientError) -> Self {
        let code = client_error_code(&error);
        Self::new(code, client_error_message(&error))
    }
}

/// Keeps transport errors out of responses: reqwest and cynic can name the request URL, which may carry credentials.
fn client_error_message(error: &BlokliClientError) -> String {
    match error.kind() {
        ErrorKind::Reqwest(_) | ErrorKind::Cynic(_) => "Blokli request failed".to_owned(),
        ErrorKind::UrlParse(_) => "the Blokli URL is invalid".to_owned(),
        ErrorKind::Subscription(_) => "the Blokli subscription failed".to_owned(),
        _ => error.to_string(),
    }
}

fn client_error_code(error: &BlokliClientError) -> ToolErrorCode {
    // `MockClientError` exists only when `blokli-client/testing` is enabled, which this crate's test builds do.
    // The wildcard keeps the production build exhaustive without pulling the testing feature into the binary.
    #[allow(unreachable_patterns)]
    match error.kind() {
        ErrorKind::InvalidInput(_) => ToolErrorCode::InvalidArgument,
        ErrorKind::NoData => ToolErrorCode::NotFound,
        ErrorKind::BlokliError { kind, .. } => match *kind {
            "invalid address" | "invalid transaction id" | "missing filter" => ToolErrorCode::InvalidArgument,
            "timeout" => ToolErrorCode::Timeout,
            _ => ToolErrorCode::UpstreamError,
        },
        ErrorKind::HoprActionRejected { .. } | ErrorKind::HoprActionThrottled { .. } => ToolErrorCode::UpstreamError,
        ErrorKind::TrackingError(_) => ToolErrorCode::UpstreamError,
        ErrorKind::ParseError => ToolErrorCode::UpstreamError,
        ErrorKind::Reqwest(error) if error.is_timeout() => ToolErrorCode::Timeout,
        ErrorKind::Cynic(CynicReqwestError::ReqwestError(error)) if error.is_timeout() => ToolErrorCode::Timeout,
        ErrorKind::Timeout => ToolErrorCode::Timeout,
        ErrorKind::Subscription(_) | ErrorKind::UrlParse(_) | ErrorKind::Reqwest(_) | ErrorKind::Cynic(_) => {
            ToolErrorCode::UpstreamUnavailable
        }
        ErrorKind::Serialization(_) | ErrorKind::GraphQLError(_) => ToolErrorCode::UpstreamError,
        _ => ToolErrorCode::UpstreamError,
    }
}
