use std::{mem::size_of, str::FromStr};

use blokli_client::{
    ChainAddress, ChannelId, PacketKey, ServiceTypeId,
    types::{ChannelStatus, DateTime as GraphQlDateTime, ReadinessState, TokenValueString, TransactionStatus, Uint64},
};
use chrono::{DateTime, SecondsFormat, Utc};
use hex::{decode, encode};
use hopr_types::primitive::prelude::{Address, HoprBalance, XDaiBalance};
use serde::Serialize;

use crate::error::{ToolError, ToolErrorCode};

/// A token amount in both raw base units and decimal token units.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Amount {
    /// Amount in the token's smallest unit, as a decimal string.
    pub wei: String,
    /// Amount in token units, as a decimal string.
    pub value: String,
    /// Token symbol used by the Blokli API.
    pub unit: &'static str,
}

impl Amount {
    /// Parses a wxHOPR amount reported by Blokli.
    pub fn hopr_balance(value: &TokenValueString) -> Result<HoprBalance, ToolError> {
        let normalized = normalize_hopr_unit(&value.0);
        HoprBalance::from_str(&normalized).map_err(|_| unparseable_amount(&value.0))
    }

    /// Converts a wxHOPR amount reported by Blokli.
    pub fn hopr(value: &TokenValueString) -> Result<Self, ToolError> {
        Ok(Self::from_hopr_balance(Self::hopr_balance(value)?))
    }

    /// Converts a parsed wxHOPR balance.
    pub fn from_hopr_balance(balance: HoprBalance) -> Self {
        Self {
            wei: balance.amount().to_string(),
            value: balance.amount_in_base_units(),
            unit: "HOPR",
        }
    }

    /// Converts an xDAI amount reported by Blokli.
    pub fn native(value: &TokenValueString) -> Result<Self, ToolError> {
        let balance = XDaiBalance::from_str(&value.0).map_err(|_| unparseable_amount(&value.0))?;
        Ok(Self {
            wei: balance.amount().to_string(),
            value: balance.amount_in_base_units(),
            unit: "xDAI",
        })
    }
}

/// The GraphQL `HOPR` symbol names wxHOPR, while balance strings from the API may use either spelling.
fn normalize_hopr_unit(value: &str) -> String {
    let trimmed = value.trim();
    let Some((amount, unit)) = trimmed.rsplit_once(' ') else {
        return trimmed.to_owned();
    };

    if unit.eq_ignore_ascii_case("HOPR") || unit.eq_ignore_ascii_case("wxHOPR") {
        format!("{amount} wxHOPR")
    } else {
        trimmed.to_owned()
    }
}

fn unparseable_amount(value: &str) -> ToolError {
    ToolError::new(
        ToolErrorCode::UpstreamError,
        format!("blokli returned an unparseable amount: {value}"),
    )
}

/// Formats a GraphQL timestamp as RFC 3339 in UTC.
pub fn timestamp(value: &GraphQlDateTime) -> Result<String, ToolError> {
    let parsed = DateTime::parse_from_rfc3339(&value.0).map_err(|_| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("blokli returned an invalid timestamp: {}", value.0),
        )
    })?;
    Ok(parsed.with_timezone(&Utc).to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// Formats a Unix timestamp in seconds as RFC 3339 in UTC.
pub fn unix_timestamp(value: &Uint64) -> Result<String, ToolError> {
    let seconds = parse_u64(value)?;
    let seconds = i64::try_from(seconds).map_err(|_| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("blokli returned an out-of-range timestamp: {seconds}"),
        )
    })?;
    let timestamp = DateTime::<Utc>::from_timestamp(seconds, 0).ok_or_else(|| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("blokli returned an out-of-range timestamp: {seconds}"),
        )
    })?;
    Ok(timestamp.to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// Parses a GraphQL `UInt64` string.
pub fn parse_u64(value: &Uint64) -> Result<u64, ToolError> {
    value.0.parse().map_err(|_| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("blokli returned an invalid unsigned integer: {}", value.0),
        )
    })
}

/// Formats a byte string as a lowercase `0x`-prefixed hexadecimal string.
pub fn hex_bytes(value: &[u8]) -> String {
    format!("0x{}", encode(value))
}

/// Formats a byte address as a lowercase `0x`-prefixed string.
pub fn address(value: &[u8]) -> String {
    hex_bytes(value)
}

/// Normalizes an address or hash string to lowercase with a `0x` prefix.
pub fn hex_string(value: &str) -> String {
    let value = strip_hex_prefix(value);
    format!("0x{}", value.to_lowercase())
}

/// Parses a 20-byte chain address from user input.
pub fn parse_address(value: &str) -> Result<ChainAddress, ToolError> {
    let address = Address::from_str(value)
        .map_err(|_| ToolError::invalid_argument("address must be a 20-byte hexadecimal string"))?;
    Ok(address.into())
}

/// Parses a 20-byte chain address returned by Blokli.
pub fn parse_response_address(value: &str) -> Result<ChainAddress, ToolError> {
    let address = Address::from_str(value).map_err(|_| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("blokli returned an invalid address: {value}"),
        )
    })?;
    Ok(address.into())
}

/// Parses a 32-byte channel id.
pub fn parse_channel_id(value: &str) -> Result<ChannelId, ToolError> {
    let bytes = decode_hex(value, "channel id")?;
    bytes
        .try_into()
        .map_err(|_| ToolError::invalid_argument("channel id must be 32 bytes"))
}

/// Parses a 32-byte packet key.
pub fn parse_packet_key(value: &str) -> Result<PacketKey, ToolError> {
    let bytes = decode_hex(value, "packet key")?;
    bytes
        .try_into()
        .map_err(|_| ToolError::invalid_argument("packet key must be 32 bytes"))
}

/// Parses a service type from its ASCII name or a `0x`- or `0X`-prefixed 32-byte id.
pub fn parse_service_type(value: &str) -> Result<ServiceTypeId, ToolError> {
    let id = match value.strip_prefix("0x").or_else(|| value.strip_prefix("0X")) {
        Some(digits) => {
            let bytes =
                decode(digits).map_err(|_| ToolError::invalid_argument("service type id must be hexadecimal"))?;
            bytes
                .try_into()
                .map_err(|_| ToolError::invalid_argument("a 0x-prefixed service type id must be 32 bytes"))?
        }
        None => {
            let bytes = value.as_bytes();
            if bytes.is_empty() || bytes.len() > size_of::<ServiceTypeId>() {
                return Err(ToolError::invalid_argument(
                    "service type name must be 1 to 32 bytes long",
                ));
            }
            if !bytes.iter().all(|byte| byte.is_ascii_graphic()) {
                return Err(ToolError::invalid_argument(
                    "service type name must be printable non-space ASCII",
                ));
            }

            let mut id = ServiceTypeId::default();
            id.get_mut(..bytes.len())
                .ok_or_else(|| ToolError::invalid_argument("service type name is too long"))?
                .copy_from_slice(bytes);
            id
        }
    };

    if id == ServiceTypeId::default() {
        return Err(ToolError::invalid_argument(
            "the zero service type id is never registered",
        ));
    }

    Ok(id)
}

/// Parses a signed transaction from hexadecimal.
pub fn parse_signed_transaction(value: &str) -> Result<Vec<u8>, ToolError> {
    let bytes = decode_hex(value, "signed transaction")?;
    if bytes.is_empty() {
        return Err(ToolError::invalid_argument("signed transaction must not be empty"));
    }
    Ok(bytes)
}

fn strip_hex_prefix(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

fn decode_hex(value: &str, what: &str) -> Result<Vec<u8>, ToolError> {
    decode(strip_hex_prefix(value)).map_err(|_| ToolError::invalid_argument(format!("{what} must be hexadecimal")))
}

/// Maps a channel status to a stable lowercase string.
pub fn channel_status(value: ChannelStatus) -> &'static str {
    match value {
        ChannelStatus::Open => "open",
        ChannelStatus::PendingToClose => "pending_to_close",
        ChannelStatus::Closed => "closed",
        _ => "unknown",
    }
}

/// Maps a transaction status to a stable lowercase string.
pub fn transaction_status(value: TransactionStatus) -> &'static str {
    match value {
        TransactionStatus::Confirmed => "confirmed",
        TransactionStatus::Pending => "pending",
        TransactionStatus::Reverted => "reverted",
        TransactionStatus::SubmissionFailed => "submission_failed",
        TransactionStatus::Submitted => "submitted",
        TransactionStatus::Timeout => "timeout",
        TransactionStatus::ValidationFailed => "validation_failed",
        _ => "unknown",
    }
}

/// Maps a readiness state to a stable lowercase string.
pub fn readiness_state(value: ReadinessState) -> &'static str {
    match value {
        ReadinessState::Ready => "ready",
        ReadinessState::NotReady => "not_ready",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_string_strips_exactly_one_prefix() {
        assert_eq!(hex_string("AB"), "0xab");
        assert_eq!(hex_string("0xAB"), "0xab");
        assert_eq!(hex_string("0XAB"), "0xab");
        assert_eq!(hex_string("0x0xAB"), "0x0xab");
    }

    #[test]
    fn decode_hex_strips_exactly_one_prefix() {
        assert_eq!(decode_hex("0x12", "test").expect("hex decodes"), vec![0x12]);
        assert_eq!(decode_hex("0X12", "test").expect("hex decodes"), vec![0x12]);
        assert!(
            decode_hex("0x0x12", "test").is_err(),
            "a second prefix must be rejected"
        );
    }

    #[test]
    fn service_type_accepts_either_hex_prefix() {
        let value = "0X6776706e3a657869740000000000000000000000000000000000000000000000";
        assert!(parse_service_type(value).is_ok(), "uppercase prefix must be accepted");
    }
}
