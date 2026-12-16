//! Shared formatting for amounts, timestamps, addresses, and cursors.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use blokli_client::api::{
    ChainAddress,
    types::{ChannelStatus, ReadinessState, TransactionStatus},
};
use chrono::{DateTime, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use hopr_types::{
    crypto::prelude::{OffchainPublicKey, PeerId},
    primitive::prelude::{Address, Balance, Currency, ToHex, U256, WxHOPR, XDai, XHOPR},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::ToolError;

/// A token amount with both the raw base unit and a human-readable value.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub struct Amount {
    /// Raw amount in the smallest unit (wei) as a decimal string.
    pub wei: String,
    /// Amount in token units, with trailing zeros removed.
    pub units: String,
    /// Token symbol, such as `wxHOPR`, `xHOPR`, or `xDai`.
    pub token: String,
}

/// Parses a Blokli token string into wei and token units.
///
/// Blokli returns plain decimal strings for base-unit balances (wei) and unit-suffixed strings such as `"5 wxHOPR"`
/// for balances and channel or Safe aggregates. A string without a unit is treated as wei in `default_token`.
pub fn parse_amount(raw: &str, default_token: &str) -> Result<Amount, ToolError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(ToolError::upstream("Blokli returned an empty amount"));
    }

    let mut parts = raw.split_whitespace();
    let number = parts
        .next()
        .ok_or_else(|| ToolError::upstream("Blokli returned an empty amount"))?;
    let mut unit = parts.next();
    let mut is_wei = unit.is_none();

    if unit == Some("wei") {
        is_wei = true;
        unit = parts.next();
    }

    if parts.next().is_some() {
        return Err(ToolError::upstream(format!(
            "Blokli returned an amount with unexpected units: {raw}"
        )));
    }

    let token = unit.unwrap_or(default_token);

    match token {
        "wxHOPR" => amount_in_currency::<WxHOPR>(number, is_wei),
        "xHOPR" => amount_in_currency::<XHOPR>(number, is_wei),
        "xDAI" | "xDai" => amount_in_currency::<XDai>(number, is_wei),
        other => Err(ToolError::upstream(format!(
            "Blokli returned an unsupported token unit: {other}"
        ))),
    }
}

/// Converts a decimal token amount or a base-unit amount into [`Amount`].
fn amount_in_currency<C: Currency>(number: &str, is_wei: bool) -> Result<Amount, ToolError> {
    let balance: Balance<C> = if is_wei {
        let wei = U256::from_dec_str(number)
            .map_err(|_| ToolError::upstream(format!("Blokli returned an invalid base-unit amount: {number}")))?;
        Balance::from(wei)
    } else {
        let with_unit = format!("{number} {}", C::NAME);
        with_unit
            .parse::<Balance<C>>()
            .map_err(|_| ToolError::upstream(format!("Blokli returned an invalid {} amount: {number}", C::NAME)))?
    };

    Ok(Amount {
        wei: balance.amount().to_string(),
        units: balance.amount_in_base_units(),
        token: C::NAME.to_owned(),
    })
}

/// Parses a decimal `UInt64` string from the schema.
pub fn parse_uint64(raw: &str) -> Result<u64, ToolError> {
    raw.parse::<u64>()
        .map_err(|_| ToolError::upstream(format!("Blokli returned an invalid UInt64: {raw}")))
}

/// Converts a GraphQL `Int` key id into its unsigned form.
pub fn parse_key_id(raw: i32) -> Result<u32, ToolError> {
    u32::try_from(raw).map_err(|_| ToolError::upstream(format!("Blokli returned a negative key id: {raw}")))
}

/// Parses a chain address from a hexadecimal string with or without a `0x` prefix.
pub fn parse_address(raw: &str) -> Result<ChainAddress, ToolError> {
    let address = raw
        .trim()
        .parse::<Address>()
        .map_err(|_| ToolError::invalid(format!("invalid chain address: {raw}")))?;
    Ok(address.into())
}

/// Parses a packet key from hexadecimal or from a libp2p Peer ID.
pub fn parse_packet_key(raw: &str) -> Result<[u8; 32], ToolError> {
    if let Ok(key) = OffchainPublicKey::from_hex(raw.trim()) {
        return Ok(key.into());
    }

    let peer_id = raw
        .trim()
        .parse::<PeerId>()
        .map_err(|_| ToolError::invalid(format!("invalid packet key or Peer ID: {raw}")))?;
    let key = OffchainPublicKey::from_peerid(&peer_id)
        .map_err(|_| ToolError::invalid(format!("invalid Peer ID packet key: {raw}")))?;
    Ok(key.into())
}

/// Returns the Peer ID for a hexadecimal packet key, when it is a valid key.
pub fn peer_id_of(packet_key: &str) -> Option<String> {
    OffchainPublicKey::from_hex(packet_key)
        .ok()
        .map(|key| key.to_peerid_str())
}

/// Normalizes a schema `DateTime` to UTC RFC3339 with a `Z` suffix.
pub fn normalize_timestamp(raw: &str) -> Result<String, ToolError> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(raw) {
        return Ok(timestamp.with_timezone(&Utc).to_rfc3339_opts(SecondsFormat::Secs, true));
    }

    if let Ok(timestamp) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(Utc
            .from_utc_datetime(&timestamp)
            .to_rfc3339_opts(SecondsFormat::Secs, true));
    }

    Err(ToolError::upstream(format!(
        "Blokli returned a timestamp that is not RFC3339: {raw}"
    )))
}

/// Returns the schema spelling of a channel status.
pub fn channel_status_name(status: ChannelStatus) -> &'static str {
    match status {
        ChannelStatus::Open => "OPEN",
        ChannelStatus::PendingToClose => "PENDINGTOCLOSE",
        ChannelStatus::Closed => "CLOSED",
        _ => "UNKNOWN",
    }
}

/// Returns the schema spelling of a transaction status.
pub fn transaction_status_name(status: TransactionStatus) -> &'static str {
    match status {
        TransactionStatus::Confirmed => "CONFIRMED",
        TransactionStatus::Pending => "PENDING",
        TransactionStatus::Reverted => "REVERTED",
        TransactionStatus::SubmissionFailed => "SUBMISSION_FAILED",
        TransactionStatus::Submitted => "SUBMITTED",
        TransactionStatus::Timeout => "TIMEOUT",
        TransactionStatus::ValidationFailed => "VALIDATION_FAILED",
        _ => "UNKNOWN",
    }
}

/// Returns the schema spelling of a readiness state.
pub fn readiness_name(state: ReadinessState) -> &'static str {
    match state {
        ReadinessState::Ready => "READY",
        ReadinessState::NotReady => "NOT_READY",
        _ => "UNKNOWN",
    }
}

#[derive(Deserialize, Serialize)]
struct CursorPayload {
    version: u8,
    tool: String,
    filters: String,
    offset: u64,
}

/// Encodes an opaque continuation cursor for a tool and its canonical filters.
pub fn encode_cursor(tool: &str, filters: &str, offset: usize) -> Result<String, ToolError> {
    let payload = CursorPayload {
        version: 1,
        tool: tool.to_owned(),
        filters: filters.to_owned(),
        offset: u64::try_from(offset).map_err(|_| ToolError::upstream("the result is too large to encode a cursor"))?,
    };
    let bytes =
        serde_json::to_vec(&payload).map_err(|_| ToolError::upstream("failed to encode the continuation cursor"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// Decodes an opaque continuation cursor, rejecting a cursor from another tool or filter set.
pub fn decode_cursor(tool: &str, filters: &str, cursor: &str) -> Result<usize, ToolError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ToolError::invalid("next_cursor is not a valid cursor"))?;
    let payload: CursorPayload =
        serde_json::from_slice(&bytes).map_err(|_| ToolError::invalid("next_cursor is not a valid cursor"))?;

    if payload.version != 1 || payload.tool != tool {
        return Err(ToolError::invalid(
            "next_cursor does not belong to this tool; start again without a cursor",
        ));
    }
    if payload.filters != filters {
        return Err(ToolError::invalid(
            "next_cursor belongs to a different set of filters; start again without a cursor",
        ));
    }

    usize::try_from(payload.offset).map_err(|_| ToolError::invalid("next_cursor offset is not valid"))
}

#[cfg(test)]
mod tests {
    use super::{decode_cursor, encode_cursor, normalize_timestamp, parse_amount};

    #[test]
    fn unit_amounts_become_wei_and_units() -> anyhow::Result<()> {
        let amount = parse_amount("1.5 wxHOPR", "wxHOPR")?;
        assert_eq!(amount.wei, "1500000000000000000");
        assert_eq!(amount.units, "1.5");
        assert_eq!(amount.token, "wxHOPR");

        let whole = parse_amount("5 wxHOPR", "wxHOPR")?;
        assert_eq!(whole.wei, "5000000000000000000");
        assert_eq!(whole.units, "5");
        assert_eq!(whole.token, "wxHOPR");
        Ok(())
    }

    #[test]
    fn plain_amounts_are_wei() -> anyhow::Result<()> {
        let amount = parse_amount("1234567890", "xDAI")?;
        assert_eq!(amount.wei, "1234567890");
        assert_eq!(amount.units, "0.00000000123456789");
        assert_eq!(amount.token, "xDai");
        Ok(())
    }

    #[test]
    fn cursors_round_trip_and_reject_other_tools_or_filters() -> anyhow::Result<()> {
        let cursor = encode_cursor("query_channels", "source=1", 2)?;
        assert_eq!(decode_cursor("query_channels", "source=1", &cursor)?, 2);
        assert!(decode_cursor("lookup_safes", "source=1", &cursor).is_err());
        assert!(decode_cursor("query_channels", "source=2", &cursor).is_err());
        Ok(())
    }

    #[test]
    fn timestamps_are_normalized_to_utc() -> anyhow::Result<()> {
        assert_eq!(
            normalize_timestamp("2026-01-02T03:04:05+02:00")?,
            "2026-01-02T01:04:05Z"
        );
        assert_eq!(
            normalize_timestamp("2026-01-02T03:04:05.123456")?,
            "2026-01-02T03:04:05Z"
        );
        Ok(())
    }
}
