//! Typed tool outputs and conversions from schema-facing client models.

use blokli_client::api::types::{
    Account, ChainInfo, Channel, Compatibility, RedeemedStats, Safe, TicketParameters, Transaction,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use crate::format::Amount;
use crate::{
    error::{ToolError, ToolErrorView},
    format::{
        channel_status_name, normalize_timestamp, parse_amount, parse_key_id, parse_uint64, peer_id_of,
        transaction_status_name,
    },
};

/// Chain configuration and indexed head reported by Blokli.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ChainInfoView {
    /// Numeric chain id.
    pub chain_id: u64,
    /// Human-readable network name.
    pub network: String,
    /// Latest block indexed or observed by Blokli.
    pub head_block: u64,
    /// Finality depth in blocks.
    pub finality: u64,
    /// Expected block time in seconds.
    pub expected_block_time_seconds: u64,
    /// Current ticket price.
    pub ticket_price: Amount,
    /// Fee required for key binding.
    pub key_binding_fee: Amount,
    /// Minimum ticket winning probability.
    pub min_ticket_winning_probability: f64,
    /// Legacy gas price in wei, when supplied by the chain.
    pub gas_price_wei: Option<String>,
    /// EIP-1559 max fee per gas in wei, when supplied by the chain.
    pub max_fee_per_gas_wei: Option<String>,
    /// EIP-1559 max priority fee per gas in wei, when supplied by the chain.
    pub max_priority_fee_per_gas_wei: Option<String>,
    /// Known contract addresses, decoded from Blokli's serialized map when possible.
    pub contract_addresses: Value,
}

impl ChainInfoView {
    /// Converts a schema `ChainInfo` into a tool view.
    pub fn from_chain_info(info: &ChainInfo) -> Result<Self, ToolError> {
        let chain_id = u64::try_from(info.chain_id)
            .map_err(|_| ToolError::upstream(format!("Blokli returned a negative chain id: {}", info.chain_id)))?;
        let head_block = u64::try_from(info.block_number).map_err(|_| {
            ToolError::upstream(format!(
                "Blokli returned a negative block number: {}",
                info.block_number
            ))
        })?;
        let contract_addresses = serde_json::from_str::<Value>(&info.contract_addresses.0)
            .unwrap_or_else(|_| Value::String(info.contract_addresses.0.clone()));

        Ok(Self {
            chain_id,
            network: info.network.clone(),
            head_block,
            finality: parse_uint64(&info.finality.0)?,
            expected_block_time_seconds: parse_uint64(&info.expected_block_time.0)?,
            ticket_price: parse_amount(&info.ticket_price.0, "wxHOPR")?,
            key_binding_fee: parse_amount(&info.key_binding_fee.0, "wxHOPR")?,
            min_ticket_winning_probability: info.min_ticket_winning_probability,
            gas_price_wei: info.gas_price.clone(),
            max_fee_per_gas_wei: info.max_fee_per_gas.clone(),
            max_priority_fee_per_gas_wei: info.max_priority_fee_per_gas.clone(),
            contract_addresses,
        })
    }
}

/// API compatibility information reported by Blokli.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct CompatibilityView {
    /// API version reported by the server.
    pub api_version: String,
    /// Client version range accepted by the server.
    pub supported_client_versions: String,
    /// Feature flags or capability names reported by the server.
    pub features: Vec<String>,
}

impl From<Compatibility> for CompatibilityView {
    fn from(value: Compatibility) -> Self {
        Self {
            api_version: value.api_version,
            supported_client_versions: value.supported_client_versions,
            features: value.features,
        }
    }
}

/// Blokli status, freshness, health, version, and compatibility.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct StatusOutput {
    /// Chain configuration and indexed head.
    pub chain: ChainInfoView,
    /// Latest block indexed or observed by Blokli.
    pub head_block: u64,
    /// Lag between the chain head and Blokli's head, when the schema can provide it.
    pub head_block_lag: Option<u64>,
    /// Why the lag is unavailable, or how it was computed.
    pub head_block_lag_reason: String,
    /// Health string returned by Blokli's legacy health query.
    pub health: String,
    /// How to obtain live readiness.
    pub readiness_note: String,
    /// Blokli server version.
    pub version: String,
    /// API compatibility information.
    pub compatibility: CompatibilityView,
}

/// An account indexed by Blokli.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct AccountView {
    /// Numeric Blokli key id.
    pub key_id: u32,
    /// On-chain address as a hexadecimal string.
    pub chain_key: String,
    /// Packet key as a hexadecimal string.
    pub packet_key: String,
    /// Peer ID derived from the packet key, when it is valid.
    pub peer_id: Option<String>,
    /// Safe contract address associated with this account, when known.
    pub safe_address: Option<String>,
    /// Advertised libp2p multiaddresses.
    pub multi_addresses: Vec<String>,
}

impl AccountView {
    /// Converts a schema `Account` into a tool view.
    pub fn from_account(account: &Account) -> Result<Self, ToolError> {
        Ok(Self {
            key_id: parse_key_id(account.keyid)?,
            chain_key: account.chain_key.clone(),
            packet_key: account.packet_key.clone(),
            peer_id: peer_id_of(&account.packet_key),
            safe_address: account.safe_address.clone(),
            multi_addresses: account.multi_addresses.clone(),
        })
    }
}

/// Current state of one payment channel.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ChannelView {
    /// Concrete channel id as a lowercase hexadecimal string.
    pub channel_id: String,
    /// Source account key id.
    pub source_key_id: u32,
    /// Destination account key id.
    pub destination_key_id: u32,
    /// Channel lifecycle state, using the schema spelling.
    pub status: String,
    /// Current channel balance.
    pub balance: Amount,
    /// Current channel epoch.
    pub epoch: u32,
    /// Latest ticket index used in the channel.
    pub ticket_index: u64,
    /// Time at which the channel may close, in UTC RFC3339, when closure started.
    pub closure_time: Option<String>,
}

impl ChannelView {
    /// Converts a schema `Channel` into a tool view.
    pub fn from_channel(channel: &Channel) -> Result<Self, ToolError> {
        Ok(Self {
            channel_id: channel.concrete_channel_id.to_lowercase(),
            source_key_id: parse_key_id(channel.source)?,
            destination_key_id: parse_key_id(channel.destination)?,
            status: channel_status_name(channel.status).to_owned(),
            balance: parse_amount(&channel.balance.0, "wxHOPR")?,
            epoch: u32::try_from(channel.epoch)
                .map_err(|_| ToolError::upstream(format!("Blokli returned a negative epoch: {}", channel.epoch)))?,
            ticket_index: parse_uint64(&channel.ticket_index.0)?,
            closure_time: channel
                .closure_time
                .as_ref()
                .map(|timestamp| normalize_timestamp(&timestamp.0))
                .transpose()?,
        })
    }
}

/// A Safe contract indexed by Blokli.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SafeView {
    /// Safe contract address.
    pub address: String,
    /// Chain key associated with the Safe.
    pub chain_key: String,
    /// Current owner addresses.
    pub owners: Vec<String>,
    /// Safe module contract address.
    pub module_address: String,
    /// Registered node addresses.
    pub registered_nodes: Vec<String>,
    /// Safe signature threshold, when reported.
    pub threshold: Option<String>,
}

impl SafeView {
    /// Converts a schema `Safe` into a tool view.
    pub fn from_safe(safe: &Safe) -> Self {
        Self {
            address: safe.address.clone(),
            chain_key: safe.chain_key.clone(),
            owners: safe.owners.clone(),
            module_address: safe.module_address.clone(),
            registered_nodes: safe.registered_nodes.clone(),
            threshold: safe.threshold.clone(),
        }
    }
}

/// Safe execution details for a tracked transaction.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Eq, Serialize)]
pub struct SafeExecutionView {
    /// Whether the Safe module execution succeeded.
    pub success: bool,
    /// Safe transaction hash, when available.
    pub safe_tx_hash: Option<String>,
    /// Revert reason reported by the Safe execution, when available.
    pub revert_reason: Option<String>,
}

/// A transaction tracked by Blokli.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Eq, Serialize)]
pub struct TransactionView {
    /// Blokli tracking id.
    pub id: String,
    /// Current transaction status, using the schema spelling.
    pub status: String,
    /// Time at which Blokli accepted or observed the submission, in UTC RFC3339.
    pub submitted_at: String,
    /// On-chain transaction hash.
    pub transaction_hash: String,
    /// Safe execution details, when available.
    pub safe_execution: Option<SafeExecutionView>,
}

impl TransactionView {
    /// Converts a schema `Transaction` into a tool view.
    pub fn from_transaction(transaction: &Transaction) -> Result<Self, ToolError> {
        Ok(Self {
            id: transaction.id.inner().to_owned(),
            status: transaction_status_name(transaction.status).to_owned(),
            submitted_at: normalize_timestamp(&transaction.submitted_at.0)?,
            transaction_hash: transaction.transaction_hash.0.clone(),
            safe_execution: transaction.safe_execution.as_ref().map(|execution| SafeExecutionView {
                success: execution.success,
                safe_tx_hash: execution.safe_tx_hash.as_ref().map(|hash| hash.0.clone()),
                revert_reason: execution.revert_reason.clone(),
            }),
        })
    }
}

/// Ticket redemption aggregates.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Eq, Serialize)]
pub struct RedeemedStatsView {
    /// Sum of accepted redemption amounts.
    pub redeemed_amount: Amount,
    /// Count of accepted redemptions.
    pub redemption_count: u64,
    /// Sum of rejected redemption amounts.
    pub rejected_amount: Amount,
    /// Count of rejected redemptions.
    pub rejection_count: u64,
}

impl RedeemedStatsView {
    /// Converts schema `RedeemedStats` into a tool view.
    pub fn from_stats(stats: &RedeemedStats) -> Result<Self, ToolError> {
        Ok(Self {
            redeemed_amount: parse_amount(&stats.redeemed_amount.0, "wxHOPR")?,
            redemption_count: parse_uint64(&stats.redemption_count.0)?,
            rejected_amount: parse_amount(&stats.rejected_amount.0, "wxHOPR")?,
            rejection_count: parse_uint64(&stats.rejection_count.0)?,
        })
    }
}

/// Ticket price and winning-probability parameters.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct TicketParametersView {
    /// Current ticket price.
    pub ticket_price: Amount,
    /// Minimum winning probability accepted for tickets.
    pub min_ticket_winning_probability: f64,
}

impl TicketParametersView {
    /// Converts schema `TicketParameters` into a tool view.
    pub fn from_ticket_parameters(parameters: &TicketParameters) -> Result<Self, ToolError> {
        Ok(Self {
            ticket_price: parse_amount(&parameters.ticket_price.0, "wxHOPR")?,
            min_ticket_winning_probability: parameters.min_ticket_winning_probability,
        })
    }
}

/// A subscription that a snapshot can collect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotKind {
    /// Channel updates.
    Channels,
    /// Account updates.
    Accounts,
    /// Readiness updates.
    Health,
    /// Ticket parameter updates.
    TicketParameters,
    /// Safe deployment updates.
    SafeDeployments,
}

/// One event collected by a subscription snapshot.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SnapshotEvent {
    /// A channel update.
    Channel {
        /// Updated channel.
        channel: ChannelView,
    },
    /// An account update.
    Account {
        /// Updated account.
        account: AccountView,
    },
    /// A readiness update.
    Health {
        /// Readiness state.
        state: String,
    },
    /// A ticket parameter update.
    TicketParameters {
        /// Updated parameters.
        parameters: TicketParametersView,
    },
    /// A Safe deployment.
    SafeDeployed {
        /// Deployed Safe.
        safe: SafeView,
    },
}

/// Events and errors collected for one requested subscription.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SnapshotSection {
    /// Subscription kind.
    pub kind: SnapshotKind,
    /// Number of events collected.
    pub count: usize,
    /// Whether the subscription produced no events before the snapshot stopped.
    pub silent: bool,
    /// Events in arrival order.
    pub events: Vec<SnapshotEvent>,
    /// Setup or stream error for this subscription, when one occurred.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ToolErrorView>,
}

/// A bounded subscription snapshot.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SnapshotOutput {
    /// Start time in UTC RFC3339.
    pub started_at: String,
    /// End time in UTC RFC3339.
    pub ended_at: String,
    /// Duration in milliseconds.
    pub duration_ms: u64,
    /// Maximum number of events allowed by the server.
    pub max_events: u32,
    /// Maximum wait allowed by the server.
    pub max_wait_seconds: u64,
    /// Why the snapshot stopped: `max_events`, `timeout`, or `streams_ended`.
    pub stopped_because: String,
    /// Subscriptions that produced no events.
    pub silent: Vec<SnapshotKind>,
    /// Per-subscription results.
    pub sections: Vec<SnapshotSection>,
}

/// Account lookup result.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct AccountsOutput {
    /// Number of accounts matching the selector.
    pub total_matches: usize,
    /// Accounts on this page.
    pub accounts: Vec<AccountView>,
    /// Opaque cursor for the next page, when more accounts match.
    pub next_cursor: Option<String>,
}

/// Address balances and confirmed nonce.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct BalancesOutput {
    /// Address that was queried.
    pub address: String,
    /// Native chain balance.
    pub native: Amount,
    /// HOPR token balance.
    pub hopr: Amount,
    /// wxHOPR allowance granted to the channels contract by this Safe.
    pub safe_hopr_allowance: Amount,
    /// Confirmed transaction count, used as the confirmed nonce.
    pub confirmed_nonce: u64,
    /// Limits of the underlying schema for this query.
    pub notes: Vec<String>,
}

/// Channel query result.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct ChannelsOutput {
    /// Number of channels matching the selector.
    pub total_matches: u32,
    /// Total balance across all matching channels, not only this page.
    pub total_balance: Amount,
    /// Channels on this page, ordered by channel id.
    pub channels: Vec<ChannelView>,
    /// Opaque cursor for the next page, when more channels match.
    pub next_cursor: Option<String>,
}

/// Safe lookup result.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SafesOutput {
    /// Number of Safes matching the selector.
    pub total_matches: usize,
    /// Safes on this page, ordered by address.
    pub safes: Vec<SafeView>,
    /// Opaque cursor for the next page, when more Safes match.
    pub next_cursor: Option<String>,
}

/// Aggregate wxHOPR balance across indexed Safes.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SafesBalanceOutput {
    /// Owner address used to filter the aggregate, when one was supplied.
    pub owner_address: Option<String>,
    /// Number of Safes included in the aggregate.
    pub count: u32,
    /// Total wxHOPR balance across the included Safes.
    pub balance: Amount,
}

/// Ticket redemption aggregate result.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct RedeemedStatsOutput {
    /// Safe address filter, when one was supplied.
    pub safe_address: Option<String>,
    /// Node address filter, when one was supplied.
    pub node_address: Option<String>,
    /// Redemption aggregates.
    pub stats: RedeemedStatsView,
}

/// Result of submitting and tracking a signed transaction.
#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct SubmitTransactionOutput {
    /// Blokli tracking id.
    pub tx_id: String,
    /// On-chain transaction hash, when Blokli reported one.
    pub transaction_hash: Option<String>,
    /// Tool outcome: `confirmed`, `timed_out`, `reverted`, `submission_failed`, or `validation_failed`.
    pub status: String,
    /// Status reported by Blokli when the transaction could be queried.
    pub blokli_status: Option<String>,
    /// Full transaction state when Blokli returned it.
    pub transaction: Option<TransactionView>,
    /// Blokli's explanation when the transaction timed out unmined, when the server provides one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unmined_diagnosis: Option<Value>,
    /// Tracking or terminal error when the submission could not be followed to a clean outcome.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ToolErrorView>,
    /// What the caller should do next.
    pub note: String,
}
