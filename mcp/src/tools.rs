use std::{collections::HashSet, time::Duration};

use blokli_client::{
    AccountSelector, BlokliClientError, BlokliQueryClient, BlokliSubscriptionClient, BlokliTransactionClient,
    ChainAddress, ChannelFilter, ChannelSelector, ErrorKind, RedeemedStatsSelector, SafeSelector, ServiceSelector,
    TrackingErrorKind, TransactionTrackingOutcome, TxId,
    health::{SubscriptionHealthHandle, SubscriptionProblem, SubscriptionStatus},
    types::{
        Account, Channel, ChannelStats, ChannelStatus, ReadinessState, Safe, ServiceEntry, TicketParameters, Token,
        Transaction, TransactionDiagnosis, TransactionFees,
    },
};
use futures::{Stream, StreamExt};
use hopr_types::primitive::prelude::HoprBalance;
use rmcp::{handler::server::wrapper::Parameters, model::CallToolResult, tool, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, to_string};
use tokio::{pin, select, time::sleep};

use crate::{
    cursor,
    error::{ToolError, ToolErrorCode},
    format::{self, Amount},
    server::McpServer,
};

/// Name of the write tool. The router removes it unless writes are allowed.
pub(crate) const WRITE_TOOL: &str = "submit_transaction";

const DEFAULT_SAMPLE_SECONDS: u64 = 0;
const MAX_SAMPLE_SECONDS: u64 = 30;
const DEFAULT_SUBSCRIPTION_SECONDS: u64 = 5;
const MAX_SUBSCRIPTION_SECONDS: u64 = 30;
const DEFAULT_TRANSACTION_TIMEOUT_SECONDS: u64 = 60;
const MAX_TRANSACTION_TIMEOUT_SECONDS: u64 = 300;

/// Channel direction relative to a node.
#[derive(Clone, Copy, Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Channels the node funds.
    #[default]
    Outgoing,
    /// Channels the node receives from.
    Incoming,
    /// Both directions.
    Both,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Outgoing => "outgoing",
            Self::Incoming => "incoming",
            Self::Both => "both",
        }
    }
}

/// Channel status filter accepted by the tools.
#[derive(Clone, Copy, Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChannelStatusArg {
    /// Open and able to carry traffic.
    Open,
    /// Close initiated, grace period not elapsed.
    PendingToClose,
    /// Closed.
    Closed,
}

impl ChannelStatusArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::PendingToClose => "pending_to_close",
            Self::Closed => "closed",
        }
    }
}

impl From<ChannelStatusArg> for ChannelStatus {
    fn from(value: ChannelStatusArg) -> Self {
        match value {
            ChannelStatusArg::Open => Self::Open,
            ChannelStatusArg::PendingToClose => Self::PendingToClose,
            ChannelStatusArg::Closed => Self::Closed,
        }
    }
}

/// Subscription names accepted by `subscription_snapshot`.
#[derive(Clone, Copy, Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionKind {
    /// Channel updates, including the current channels.
    Channels,
    /// Account updates, including the current accounts.
    Accounts,
    /// Blokli readiness updates.
    Health,
    /// Ticket price and winning-probability updates.
    TicketParams,
    /// Safe deployment updates, including the current safes.
    SafeDeployments,
}

impl SubscriptionKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Channels => "channels",
            Self::Accounts => "accounts",
            Self::Health => "health",
            Self::TicketParams => "ticket_params",
            Self::SafeDeployments => "safe_deployments",
        }
    }
}

/// Arguments for `get_indexer_status`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetIndexerStatusArgs {
    /// Seconds to wait before reading the head block again. 0 disables the sample. Maximum 30.
    #[serde(default)]
    pub sample_seconds: Option<u64>,
}

/// Arguments for `get_account`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetAccountArgs {
    /// Blokli key id.
    #[serde(default)]
    pub key_id: Option<u32>,
    /// 20-byte chain address, with or without `0x`.
    #[serde(default)]
    pub address: Option<String>,
    /// 32-byte packet key, with or without `0x`.
    #[serde(default)]
    pub packet_key: Option<String>,
}

/// Arguments for `get_balances`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetBalancesArgs {
    /// 20-byte address, with or without `0x`.
    pub address: String,
}

/// Arguments for `get_safe`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetSafeArgs {
    /// Safe contract address.
    #[serde(default)]
    pub address: Option<String>,
    /// Current Safe owner address.
    #[serde(default)]
    pub owner: Option<String>,
    /// Node address registered with the Safe.
    #[serde(default)]
    pub registered_node: Option<String>,
    /// Requested page size, capped by the server's `--page-size`.
    #[serde(default)]
    pub page_size: Option<u16>,
    /// Cursor returned by a previous call with the same arguments.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Arguments for `list_channels`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListChannelsArgs {
    /// Node address whose channels are listed.
    pub address: String,
    /// Direction relative to the node. Defaults to outgoing.
    #[serde(default)]
    pub direction: Option<Direction>,
    /// Optional channel status filter.
    #[serde(default)]
    pub status: Option<ChannelStatusArg>,
    /// Requested page size, capped by the server's `--page-size`.
    #[serde(default)]
    pub page_size: Option<u16>,
    /// Cursor returned by a previous call with the same arguments.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Arguments for `get_channel_stats`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetChannelStatsArgs {
    /// Node address whose channels are aggregated.
    #[serde(default)]
    pub address: Option<String>,
    /// Direction relative to the node. Defaults to both when `address` is set.
    #[serde(default)]
    pub direction: Option<Direction>,
    /// Concrete channel id. Mutually exclusive with `address`.
    #[serde(default)]
    pub channel_id: Option<String>,
    /// Optional channel status filter.
    #[serde(default)]
    pub status: Option<ChannelStatusArg>,
    /// Optional Safe contract address filter.
    #[serde(default)]
    pub safe_address: Option<String>,
}

/// Arguments for `get_transaction`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetTransactionArgs {
    /// Blokli transaction tracking id, not the on-chain transaction hash.
    pub tx_id: String,
}

/// Arguments for `get_redeemed_stats`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetRedeemedStatsArgs {
    /// Safe contract address. At least one of `safe_address` or `node_address` is required.
    #[serde(default)]
    pub safe_address: Option<String>,
    /// Node address. At least one of `safe_address` or `node_address` is required.
    #[serde(default)]
    pub node_address: Option<String>,
}

/// Arguments for `list_services`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListServicesArgs {
    /// Service type name such as `gvpn:exit`, or a 0x-prefixed 32-byte id.
    #[serde(default)]
    pub service_type: Option<String>,
    /// Node address offering the service.
    #[serde(default)]
    pub node: Option<String>,
    /// Requested page size, capped by the server's `--page-size`.
    #[serde(default)]
    pub page_size: Option<u16>,
    /// Cursor returned by a previous call with the same arguments.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Arguments for `subscription_snapshot`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct SubscriptionSnapshotArgs {
    /// Which subscription to sample.
    pub subscription: SubscriptionKind,
    /// Maximum number of items to collect. Capped by the server's `--page-size`.
    #[serde(default)]
    pub max_items: Option<u16>,
    /// Maximum seconds to wait. Maximum 30.
    #[serde(default)]
    pub max_seconds: Option<u64>,
}

/// Arguments for `submit_transaction`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct SubmitTransactionArgs {
    /// Hex-encoded signed transaction bytes, with or without `0x`.
    pub signed_transaction: String,
    /// Seconds to wait for a terminal status. Defaults to 60. Maximum 300.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
}

fn fingerprint<T: Serialize>(value: &T) -> Result<String, ToolError> {
    to_string(value).map_err(|error| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            format!("could not fingerprint the query arguments: {error}"),
        )
    })
}

#[derive(Serialize)]
struct SafeFingerprint<'a> {
    address: Option<&'a str>,
    owner: Option<&'a str>,
    registered_node: Option<&'a str>,
    page_size: usize,
}

#[derive(Serialize)]
struct ChannelsFingerprint<'a> {
    address: &'a str,
    direction: &'static str,
    status: Option<&'static str>,
    page_size: usize,
}

#[derive(Serialize)]
struct ServicesFingerprint<'a> {
    service_type: Option<&'a str>,
    node: Option<&'a str>,
    page_size: usize,
}

fn account_json(account: &Account) -> Value {
    json!({
        "key_id": account.keyid,
        "address": format::hex_string(&account.chain_key),
        "packet_key": format::hex_string(&account.packet_key),
        "safe_address": account.safe_address.as_deref().map(format::hex_string),
        "multi_addresses": account.multi_addresses,
    })
}

fn channel_json(channel: &Channel) -> Result<Value, ToolError> {
    Ok(json!({
        "channel_id": format::hex_string(&channel.concrete_channel_id),
        "source_key_id": channel.source,
        "destination_key_id": channel.destination,
        "status": format::channel_status(channel.status),
        "balance": Amount::hopr(&channel.balance)?,
        "epoch": channel.epoch,
        "ticket_index": channel.ticket_index.0,
        "closure_time": channel.closure_time.as_ref().map(format::timestamp).transpose()?,
    }))
}

fn safe_json(safe: &Safe, hopr_balance: Option<Amount>) -> Value {
    json!({
        "address": format::hex_string(&safe.address),
        "chain_key": format::hex_string(&safe.chain_key),
        "owners": safe.owners.iter().map(|owner| format::hex_string(owner)).collect::<Vec<_>>(),
        "module_address": format::hex_string(&safe.module_address),
        "registered_nodes": safe.registered_nodes.iter().map(|node| format::hex_string(node)).collect::<Vec<_>>(),
        "threshold": safe.threshold,
        "hopr_balance": hopr_balance,
    })
}

fn transaction_json(transaction: &Transaction) -> Result<Value, ToolError> {
    Ok(json!({
        "tx_id": transaction.id.inner(),
        "status": format::transaction_status(transaction.status),
        "submitted_at": format::timestamp(&transaction.submitted_at)?,
        "transaction_hash": format::hex_string(&transaction.transaction_hash.0),
        "safe_execution": transaction.safe_execution.as_ref().map(|execution| json!({
            "success": execution.success,
            "safe_tx_hash": execution.safe_tx_hash.as_ref().map(|hash| format::hex_string(&hash.0)),
            "revert_reason": execution.revert_reason,
        })),
    }))
}

fn service_json(service: &ServiceEntry) -> Result<Value, ToolError> {
    Ok(json!({
        "service_type": service.service_type,
        "node": format::hex_string(&service.node),
        "safe": format::hex_string(&service.safe),
        "metadata": service.metadata,
        "registered_at": format::unix_timestamp(&service.registered_at)?,
        "updated_at": format::unix_timestamp(&service.updated_at)?,
    }))
}

fn fees_json(fees: &TransactionFees) -> Value {
    json!({
        "max_fee_per_gas": fees.max_fee_per_gas.to_string(),
        "max_priority_fee_per_gas": fees.max_priority_fee_per_gas.to_string(),
    })
}

fn ticket_params_json(params: &TicketParameters) -> Result<Value, ToolError> {
    Ok(json!({
        "ticket_price": Amount::hopr(&params.ticket_price)?,
        "min_ticket_winning_probability": params.min_ticket_winning_probability,
    }))
}

fn diagnosis_json(diagnosis: &TransactionDiagnosis) -> Value {
    json!({
        "reason": diagnosis.reason.as_str(),
        "retry_after_seconds": diagnosis.retry_after_seconds,
        "signed_fees": diagnosis.signed_fees.as_ref().map(fees_json),
        "recommended_fees": diagnosis.recommended_fees.as_ref().map(fees_json),
        "min_replacement_fees": diagnosis.min_replacement_fees.as_ref().map(fees_json),
    })
}

fn subscription_status_name(status: &SubscriptionStatus) -> &'static str {
    match status {
        SubscriptionStatus::Connecting => "connecting",
        SubscriptionStatus::Healthy => "healthy",
        SubscriptionStatus::Degraded => "degraded",
        SubscriptionStatus::Stalled => "stalled",
        SubscriptionStatus::Rejected => "rejected",
        SubscriptionStatus::Recovered { .. } => "recovered",
        SubscriptionStatus::Ended(_) => "ended",
        SubscriptionStatus::Untracked => "untracked",
        _ => "unknown",
    }
}

fn subscription_problem_name(problem: SubscriptionProblem) -> String {
    match problem {
        SubscriptionProblem::Transport => "transport".into(),
        SubscriptionProblem::Timeout => "timeout".into(),
        SubscriptionProblem::HttpStatus(status) => format!("http_status:{status}"),
        SubscriptionProblem::Closed => "closed".into(),
        SubscriptionProblem::MalformedEvent => "malformed_event".into(),
        SubscriptionProblem::GraphQl => "graphql".into(),
        SubscriptionProblem::Lagged => "lagged".into(),
        _ => "unknown".into(),
    }
}

fn subscription_health_json(handle: &SubscriptionHealthHandle) -> Value {
    let health = handle.get();
    json!({
        "status": subscription_status_name(&health.status),
        "healthy": health.is_healthy(),
        "failures": health.failures,
        "last_problem": health.last_problem.map(subscription_problem_name),
        "connections": health.connections,
    })
}

async fn sample_subscription<T, S>(
    stream: S,
    health: &SubscriptionHealthHandle,
    max_items: usize,
    max_seconds: u64,
) -> Result<(Vec<T>, &'static str, Value), ToolError>
where
    S: Stream<Item = Result<T, BlokliClientError>>,
{
    let mut stream = Box::pin(stream);
    let mut items = Vec::new();
    let deadline = sleep(Duration::from_secs(max_seconds));
    pin!(deadline);

    let reason = loop {
        if items.len() >= max_items {
            break "max_items";
        }

        select! {
            _ = &mut deadline => break "max_seconds",
            item = stream.next() => match item {
                Some(Ok(item)) => items.push(item),
                Some(Err(error)) => return Err(error.into()),
                None => break "stream_ended",
            },
        }
    };

    // Read health before dropping the stream, because dropping it marks the subscription as cancelled.
    let health = subscription_health_json(health);
    drop(stream);
    Ok((items, reason, health))
}

fn channel_selector(
    filter: Option<ChannelFilter>,
    status: Option<ChannelStatus>,
    safe_address: Option<ChainAddress>,
) -> ChannelSelector {
    ChannelSelector {
        filter,
        status,
        safe_address,
    }
}

fn channel_count(stats: &ChannelStats) -> Result<u64, ToolError> {
    u64::try_from(stats.count)
        .map_err(|_| ToolError::new(ToolErrorCode::UpstreamError, "blokli returned a negative channel count"))
}

fn key_id_from_account(account: &Account) -> Result<u32, ToolError> {
    u32::try_from(account.keyid).map_err(|_| {
        ToolError::new(
            ToolErrorCode::UpstreamError,
            "blokli returned a negative account key id",
        )
    })
}

#[tool_router(vis = "pub(crate)")]
impl<C> McpServer<C>
where
    C: BlokliQueryClient + BlokliSubscriptionClient + BlokliTransactionClient + Send + Sync + 'static,
{
    /// Reports chain, version, health, compatibility, and head progress.
    #[tool(
        description = "Report Blokli's chain, version, health, compatibility, and whether the indexed head advanced \
                       during an optional sample window. Use sample_seconds to check freshness; 0 skips the sample."
    )]
    pub async fn get_indexer_status(&self, Parameters(args): Parameters<GetIndexerStatusArgs>) -> CallToolResult {
        self.execute("get_indexer_status", async move {
            self.get_indexer_status_value(args).await
        })
        .await
    }

    /// Finds one account by key id, chain address, or packet key.
    #[tool(
        description = "Find one Blokli account by key id, chain address, or packet key. Returns the account's safe \
                       address and advertised multiaddresses."
    )]
    pub async fn get_account(&self, Parameters(args): Parameters<GetAccountArgs>) -> CallToolResult {
        self.execute("get_account", async move { self.get_account_value(args).await })
            .await
    }

    /// Returns native and HOPR balances, Safe allowance, and transaction count.
    #[tool(
        description = "Return native xDAI, wxHOPR, Safe allowance, and total indexed transaction count for an \
                       address. Amounts include raw base units and token units. Historical balances and a \
                       pending/confirmed nonce split are not available."
    )]
    pub async fn get_balances(&self, Parameters(args): Parameters<GetBalancesArgs>) -> CallToolResult {
        self.execute("get_balances", async move { self.get_balances_value(args).await })
            .await
    }

    /// Lists Safes and their HOPR balances.
    #[tool(
        description = "List Safes matching a contract address, owner, or registered node, with each Safe's wxHOPR \
                       balance. Returns items, total, and the next cursor."
    )]
    pub async fn get_safe(&self, Parameters(args): Parameters<GetSafeArgs>) -> CallToolResult {
        self.execute("get_safe", async move { self.get_safe_value(args).await })
            .await
    }

    /// Lists a node's channels with total count and balance.
    #[tool(
        description = "List a node's channels in one or both directions, with status filter, total count, total \
                       wxHOPR balance, and cursor paging. The node is resolved by chain address."
    )]
    pub async fn list_channels(&self, Parameters(args): Parameters<ListChannelsArgs>) -> CallToolResult {
        self.execute("list_channels", async move { self.list_channels_value(args).await })
            .await
    }

    /// Returns aggregate channel count and balance for a selector.
    #[tool(
        description = "Aggregate channel count and wxHOPR balance for a channel id, a node's direction, a Safe, or \
                       all channels. direction requires address."
    )]
    pub async fn get_channel_stats(&self, Parameters(args): Parameters<GetChannelStatsArgs>) -> CallToolResult {
        self.execute(
            "get_channel_stats",
            async move { self.get_channel_stats_value(args).await },
        )
        .await
    }

    /// Returns a tracked transaction's current state.
    #[tool(
        description = "Return the current state of a Blokli-tracked transaction by its tracking id. This is not the \
                       on-chain transaction hash."
    )]
    pub async fn get_transaction(&self, Parameters(args): Parameters<GetTransactionArgs>) -> CallToolResult {
        self.execute("get_transaction", async move { self.get_transaction_value(args).await })
            .await
    }

    /// Returns redeemed ticket aggregates.
    #[tool(description = "Return redeemed and rejected ticket counts and wxHOPR amounts for a Safe, a node, or both.")]
    pub async fn get_redeemed_stats(&self, Parameters(args): Parameters<GetRedeemedStatsArgs>) -> CallToolResult {
        self.execute("get_redeemed_stats", async move {
            self.get_redeemed_stats_value(args).await
        })
        .await
    }

    /// Lists service registry entries.
    #[tool(
        description = "List service registry entries for a service type, a node, or both, with cursor paging. Blokli \
                       does not enumerate the whole registry, so at least one filter is required."
    )]
    pub async fn list_services(&self, Parameters(args): Parameters<ListServicesArgs>) -> CallToolResult {
        self.execute("list_services", async move { self.list_services_value(args).await })
            .await
    }

    /// Samples one subscription and reports its health.
    #[tool(
        description = "Collect a bounded sample from one Blokli subscription and return its health. Stops at \
                       max_items (capped by --page-size) or max_seconds (maximum 30), then drops the stream."
    )]
    pub async fn subscription_snapshot(
        &self,
        Parameters(args): Parameters<SubscriptionSnapshotArgs>,
    ) -> CallToolResult {
        self.execute("subscription_snapshot", async move {
            self.subscription_snapshot_value(args).await
        })
        .await
    }

    /// Submits a signed transaction and waits for a terminal status.
    #[tool(
        description = "Submit a hex-encoded signed transaction and wait up to timeout_seconds for a terminal status. \
                       A reverted, submission-failed, or validation-failed tracking outcome returns that status with \
                       the tracking id. A timeout or other tracking failure returns status_unknown with the tracking \
                       id; resume with get_transaction instead of resubmitting. Requires --allow-writes."
    )]
    pub async fn submit_transaction(&self, Parameters(args): Parameters<SubmitTransactionArgs>) -> CallToolResult {
        self.execute("submit_transaction", async move {
            self.submit_transaction_value(args).await
        })
        .await
    }
}

impl<C> McpServer<C>
where
    C: BlokliQueryClient + BlokliSubscriptionClient + BlokliTransactionClient + Send + Sync + 'static,
{
    async fn get_indexer_status_value(&self, args: GetIndexerStatusArgs) -> Result<Value, ToolError> {
        let sample_seconds = args.sample_seconds.unwrap_or(DEFAULT_SAMPLE_SECONDS);
        if sample_seconds > MAX_SAMPLE_SECONDS {
            return Err(ToolError::invalid_argument(format!(
                "sample_seconds must be between 0 and {MAX_SAMPLE_SECONDS}"
            )));
        }

        let chain = self.client().query_chain_info().await?;
        let version = self.client().query_version().await?;
        let health = self.client().query_health().await?;
        let compatibility = self.client().query_compatibility().await?;
        let head_before = chain.block_number;

        let (head_after, head_advanced) = if sample_seconds == 0 {
            (None, None)
        } else {
            sleep(Duration::from_secs(sample_seconds)).await;
            let head_after = self.client().query_chain_info().await?.block_number;
            (Some(head_after), Some(head_after > head_before))
        };

        Ok(json!({
            "chain": {
                "chain_id": chain.chain_id,
                "network": chain.network,
                "head_block": chain.block_number,
                "finality": format::parse_u64(&chain.finality)?,
                "expected_block_time": format::parse_u64(&chain.expected_block_time)?,
            },
            "version": version,
            "health": health,
            "compatibility": {
                "api_version": compatibility.api_version,
                "supported_client_versions": compatibility.supported_client_versions,
                "features": compatibility.features,
            },
            "sample": {
                "seconds": sample_seconds,
                "head_before": head_before,
                "head_after": head_after,
                "head_advanced": head_advanced,
            },
        }))
    }

    async fn get_account_value(&self, args: GetAccountArgs) -> Result<Value, ToolError> {
        let selector = match (args.key_id, args.address, args.packet_key) {
            (Some(key_id), None, None) => AccountSelector::KeyId(key_id),
            (None, Some(address), None) => AccountSelector::Address(format::parse_address(&address)?),
            (None, None, Some(packet_key)) => AccountSelector::PacketKey(format::parse_packet_key(&packet_key)?),
            _ => {
                return Err(ToolError::invalid_argument(
                    "provide exactly one of key_id, address, or packet_key",
                ));
            }
        };

        let accounts = self.client().query_accounts(selector).await?;
        let account = accounts
            .first()
            .ok_or_else(|| ToolError::not_found("no account matches the given selector"))?;

        Ok(account_json(account))
    }

    async fn get_balances_value(&self, args: GetBalancesArgs) -> Result<Value, ToolError> {
        let address = format::parse_address(&args.address)?;
        let native = self.client().query_native_balance(&address).await?;
        let hopr = self.client().query_token_balance(&address, Token::WxHOPR).await?;
        let allowance = self.client().query_safe_allowance(&address).await?;
        let transaction_count = self.client().query_transaction_count(&address).await?;

        Ok(json!({
            "address": format::address(&address),
            "native": Amount::native(&native.balance)?,
            "hopr": Amount::hopr(&hopr.balance)?,
            "safe_allowance": Amount::hopr(&allowance.allowance)?,
            "transaction_count": transaction_count,
        }))
    }

    async fn get_safe_value(&self, args: GetSafeArgs) -> Result<Value, ToolError> {
        let address = args.address.as_deref().map(format::parse_address).transpose()?;
        let owner = args.owner.as_deref().map(format::parse_address).transpose()?;
        let registered_node = args.registered_node.as_deref().map(format::parse_address).transpose()?;

        let selector = match (address, owner, registered_node) {
            (Some(address), None, None) => SafeSelector::SafeAddress(address),
            (None, Some(owner), None) => SafeSelector::Owner(owner),
            (None, None, Some(registered_node)) => SafeSelector::RegisteredNode(registered_node),
            _ => {
                return Err(ToolError::invalid_argument(
                    "provide exactly one of address, owner, or registered_node",
                ));
            }
        };

        let mut safes = self.client().query_safe(selector).await?;
        if safes.is_empty() {
            return Err(ToolError::not_found("no Safe matches the given selector"));
        }
        safes.sort_by(|left, right| left.address.cmp(&right.address));

        let page_size = self.resolve_page_size(args.page_size);
        let address_string = address.map(|address| format::address(&address));
        let owner_string = owner.map(|owner| format::address(&owner));
        let registered_node_string = registered_node.map(|node| format::address(&node));
        let args_fingerprint = fingerprint(&SafeFingerprint {
            address: address_string.as_deref(),
            owner: owner_string.as_deref(),
            registered_node: registered_node_string.as_deref(),
            page_size,
        })?;
        let offset = cursor::resolve_offset(args.cursor.as_deref(), &args_fingerprint)?;
        let page = cursor::paginate(safes, offset, page_size, &args_fingerprint)?;

        let mut items = Vec::with_capacity(page.items.len());
        for safe in &page.items {
            let safe_address = format::parse_response_address(&safe.address)?;
            let hopr_balance = match self.client().query_token_balance(&safe_address, Token::WxHOPR).await {
                Ok(balance) => Some(Amount::hopr(&balance.balance)?),
                Err(error) if matches!(error.kind(), ErrorKind::NoData) => None,
                Err(error) => return Err(error.into()),
            };
            items.push(safe_json(safe, hopr_balance));
        }

        Ok(json!({
            "items": items,
            "total": page.total,
            "next_cursor": page.next_cursor,
        }))
    }

    async fn resolve_key_id(&self, address: ChainAddress) -> Result<u32, ToolError> {
        let accounts = self.client().query_accounts(AccountSelector::Address(address)).await?;
        let account = accounts
            .first()
            .ok_or_else(|| ToolError::not_found("no account matches the given address"))?;
        key_id_from_account(account)
    }

    async fn list_channels_value(&self, args: ListChannelsArgs) -> Result<Value, ToolError> {
        let address = format::parse_address(&args.address)?;
        let key_id = self.resolve_key_id(address).await?;
        let direction = args.direction.unwrap_or_default();
        let status = args.status.map(ChannelStatus::from);

        let channels = match direction {
            Direction::Outgoing => {
                self.client()
                    .query_channels(channel_selector(Some(ChannelFilter::SourceKeyId(key_id)), status, None))
                    .await?
                    .channels
            }
            Direction::Incoming => {
                self.client()
                    .query_channels(channel_selector(
                        Some(ChannelFilter::DestinationKeyId(key_id)),
                        status,
                        None,
                    ))
                    .await?
                    .channels
            }
            Direction::Both => {
                let mut channels = self
                    .client()
                    .query_channels(channel_selector(Some(ChannelFilter::SourceKeyId(key_id)), status, None))
                    .await?
                    .channels;
                channels.extend(
                    self.client()
                        .query_channels(channel_selector(
                            Some(ChannelFilter::DestinationKeyId(key_id)),
                            status,
                            None,
                        ))
                        .await?
                        .channels,
                );

                let mut seen = HashSet::new();
                channels.retain(|channel| seen.insert(channel.concrete_channel_id.clone()));
                channels
            }
        };

        let mut channels = channels;
        channels.sort_by(|left, right| left.concrete_channel_id.cmp(&right.concrete_channel_id));
        let total_balance = Amount::from_hopr_balance(sum_channel_balances(&channels)?);

        let page_size = self.resolve_page_size(args.page_size);
        let address_string = format::address(&address);
        let args_fingerprint = fingerprint(&ChannelsFingerprint {
            address: &address_string,
            direction: direction.as_str(),
            status: args.status.map(ChannelStatusArg::as_str),
            page_size,
        })?;
        let offset = cursor::resolve_offset(args.cursor.as_deref(), &args_fingerprint)?;
        let page = cursor::paginate(channels, offset, page_size, &args_fingerprint)?;
        let items = page.items.iter().map(channel_json).collect::<Result<Vec<_>, _>>()?;

        Ok(json!({
            "items": items,
            "total": page.total,
            "next_cursor": page.next_cursor,
            "total_balance": total_balance,
        }))
    }

    async fn get_channel_stats_value(&self, args: GetChannelStatsArgs) -> Result<Value, ToolError> {
        if args.direction.is_some() && args.address.is_none() {
            return Err(ToolError::invalid_argument("direction requires address"));
        }

        let channel_id = args.channel_id.as_deref().map(format::parse_channel_id).transpose()?;
        let address = args.address.as_deref().map(format::parse_address).transpose()?;
        if channel_id.is_some() && address.is_some() {
            return Err(ToolError::invalid_argument(
                "provide either channel_id or address, not both",
            ));
        }

        let status = args.status.map(ChannelStatus::from);
        let safe_address = args.safe_address.as_deref().map(format::parse_address).transpose()?;

        let (count, balance) = if let Some(channel_id) = channel_id {
            let stats = self
                .client()
                .query_channel_stats(channel_selector(
                    Some(ChannelFilter::ChannelId(channel_id)),
                    status,
                    safe_address,
                ))
                .await?;
            (channel_count(&stats)?, Amount::hopr(&stats.balance)?)
        } else if let Some(address) = address {
            let key_id = self.resolve_key_id(address).await?;
            match args.direction.unwrap_or(Direction::Both) {
                Direction::Outgoing => {
                    let stats = self
                        .client()
                        .query_channel_stats(channel_selector(
                            Some(ChannelFilter::SourceKeyId(key_id)),
                            status,
                            safe_address,
                        ))
                        .await?;
                    (channel_count(&stats)?, Amount::hopr(&stats.balance)?)
                }
                Direction::Incoming => {
                    let stats = self
                        .client()
                        .query_channel_stats(channel_selector(
                            Some(ChannelFilter::DestinationKeyId(key_id)),
                            status,
                            safe_address,
                        ))
                        .await?;
                    (channel_count(&stats)?, Amount::hopr(&stats.balance)?)
                }
                Direction::Both => {
                    let outgoing = self
                        .client()
                        .query_channel_stats(channel_selector(
                            Some(ChannelFilter::SourceKeyId(key_id)),
                            status,
                            safe_address,
                        ))
                        .await?;
                    let incoming = self
                        .client()
                        .query_channel_stats(channel_selector(
                            Some(ChannelFilter::DestinationKeyId(key_id)),
                            status,
                            safe_address,
                        ))
                        .await?;
                    let self_channels = self
                        .client()
                        .query_channel_stats(channel_selector(
                            Some(ChannelFilter::SourceAndDestinationKeyIds(key_id, key_id)),
                            status,
                            safe_address,
                        ))
                        .await?;

                    let count = channel_count(&outgoing)?
                        .saturating_add(channel_count(&incoming)?)
                        .saturating_sub(channel_count(&self_channels)?);
                    let mut total = Amount::hopr_balance(&outgoing.balance)?;
                    total += Amount::hopr_balance(&incoming.balance)?;
                    total -= Amount::hopr_balance(&self_channels.balance)?;
                    (count, Amount::from_hopr_balance(total))
                }
            }
        } else {
            let stats = self
                .client()
                .query_channel_stats(channel_selector(None, status, safe_address))
                .await?;
            (channel_count(&stats)?, Amount::hopr(&stats.balance)?)
        };

        Ok(json!({
            "count": count,
            "balance": balance,
        }))
    }

    async fn get_transaction_value(&self, args: GetTransactionArgs) -> Result<Value, ToolError> {
        if args.tx_id.trim().is_empty() {
            return Err(ToolError::invalid_argument("tx_id must not be empty"));
        }

        let transaction = self.client().query_transaction_status(args.tx_id).await?;
        transaction_json(&transaction)
    }

    async fn get_redeemed_stats_value(&self, args: GetRedeemedStatsArgs) -> Result<Value, ToolError> {
        let selector = match (args.safe_address, args.node_address) {
            (Some(safe_address), None) => RedeemedStatsSelector::SafeAddress(format::parse_address(&safe_address)?),
            (None, Some(node_address)) => RedeemedStatsSelector::NodeAddress(format::parse_address(&node_address)?),
            (Some(safe_address), Some(node_address)) => RedeemedStatsSelector::SafeAndNodeAddress {
                safe_address: format::parse_address(&safe_address)?,
                node_address: format::parse_address(&node_address)?,
            },
            (None, None) => {
                return Err(ToolError::invalid_argument(
                    "provide safe_address, node_address, or both",
                ));
            }
        };

        let stats = self.client().query_redeemed_stats(selector).await?;

        Ok(json!({
            "redeemed": Amount::hopr(&stats.redeemed_amount)?,
            "redemption_count": format::parse_u64(&stats.redemption_count)?,
            "rejected": Amount::hopr(&stats.rejected_amount)?,
            "rejection_count": format::parse_u64(&stats.rejection_count)?,
        }))
    }

    async fn list_services_value(&self, args: ListServicesArgs) -> Result<Value, ToolError> {
        let service_type = args
            .service_type
            .as_deref()
            .map(format::parse_service_type)
            .transpose()?;
        let node = args.node.as_deref().map(format::parse_address).transpose()?;
        let service_type_string = service_type.map(|value| format::hex_bytes(&value));
        let node_string = node.map(|value| format::address(&value));

        let selector = match (service_type, node) {
            (Some(service_type), None) => ServiceSelector::ServiceType(service_type),
            (None, Some(node)) => ServiceSelector::Node(node),
            (Some(service_type), Some(node)) => ServiceSelector::ServiceTypeAndNode { service_type, node },
            (None, None) => {
                return Err(ToolError::invalid_argument(
                    "provide service_type, node, or both; Blokli does not enumerate the whole registry",
                ));
            }
        };

        let mut services = self.client().query_services(selector).await?;
        services.sort_by(|left, right| {
            left.service_type
                .cmp(&right.service_type)
                .then_with(|| left.node.cmp(&right.node))
        });

        let page_size = self.resolve_page_size(args.page_size);
        let args_fingerprint = fingerprint(&ServicesFingerprint {
            service_type: service_type_string.as_deref(),
            node: node_string.as_deref(),
            page_size,
        })?;
        let offset = cursor::resolve_offset(args.cursor.as_deref(), &args_fingerprint)?;
        let page = cursor::paginate(services, offset, page_size, &args_fingerprint)?;
        let items = page.items.iter().map(service_json).collect::<Result<Vec<_>, _>>()?;

        Ok(json!({
            "items": items,
            "total": page.total,
            "next_cursor": page.next_cursor,
        }))
    }

    async fn subscription_snapshot_value(&self, args: SubscriptionSnapshotArgs) -> Result<Value, ToolError> {
        let max_items = self.resolve_page_size(args.max_items);
        let max_seconds = args.max_seconds.unwrap_or(DEFAULT_SUBSCRIPTION_SECONDS);
        if !(1..=MAX_SUBSCRIPTION_SECONDS).contains(&max_seconds) {
            return Err(ToolError::invalid_argument(format!(
                "max_seconds must be between 1 and {MAX_SUBSCRIPTION_SECONDS}"
            )));
        }

        let kind = args.subscription;
        let (items, stopped_reason, health) = match kind {
            SubscriptionKind::Channels => {
                let (stream, health) = self
                    .client()
                    .subscribe_channels_with_health(ChannelSelector::default())?;
                let (items, stopped_reason, health) =
                    sample_subscription::<Channel, _>(stream, &health, max_items, max_seconds).await?;
                let items = items.iter().map(channel_json).collect::<Result<Vec<_>, _>>()?;
                (items, stopped_reason, health)
            }
            SubscriptionKind::Accounts => {
                let (stream, health) = self.client().subscribe_accounts_with_health(AccountSelector::Any)?;
                let (items, stopped_reason, health) =
                    sample_subscription::<Account, _>(stream, &health, max_items, max_seconds).await?;
                let items = items.iter().map(account_json).collect::<Vec<_>>();
                (items, stopped_reason, health)
            }
            SubscriptionKind::Health => {
                let (stream, health) = self.client().subscribe_health_with_health()?;
                let (items, stopped_reason, health) =
                    sample_subscription::<ReadinessState, _>(stream, &health, max_items, max_seconds).await?;
                let items = items
                    .into_iter()
                    .map(|state| json!({ "state": format::readiness_state(state) }))
                    .collect::<Vec<_>>();
                (items, stopped_reason, health)
            }
            SubscriptionKind::TicketParams => {
                let (stream, health) = self.client().subscribe_ticket_params_with_health()?;
                let (items, stopped_reason, health) =
                    sample_subscription::<TicketParameters, _>(stream, &health, max_items, max_seconds).await?;
                let items = items.iter().map(ticket_params_json).collect::<Result<Vec<_>, _>>()?;
                (items, stopped_reason, health)
            }
            SubscriptionKind::SafeDeployments => {
                let (stream, health) = self.client().subscribe_safe_deployments_with_health()?;
                let (items, stopped_reason, health) =
                    sample_subscription::<Safe, _>(stream, &health, max_items, max_seconds).await?;
                let items = items.iter().map(|safe| safe_json(safe, None)).collect::<Vec<_>>();
                (items, stopped_reason, health)
            }
        };

        Ok(json!({
            "subscription": kind.as_str(),
            "health": health,
            "items": items,
            "stopped_reason": stopped_reason,
        }))
    }

    async fn submit_transaction_value(&self, args: SubmitTransactionArgs) -> Result<Value, ToolError> {
        if !self.allow_writes() {
            return Err(ToolError::writes_disabled());
        }

        let timeout_seconds = args.timeout_seconds.unwrap_or(DEFAULT_TRANSACTION_TIMEOUT_SECONDS);
        if !(1..=MAX_TRANSACTION_TIMEOUT_SECONDS).contains(&timeout_seconds) {
            return Err(ToolError::invalid_argument(format!(
                "timeout_seconds must be between 1 and {MAX_TRANSACTION_TIMEOUT_SECONDS}"
            )));
        }

        let signed_transaction = format::parse_signed_transaction(&args.signed_transaction)?;
        let tx_id: TxId = self.client().submit_and_track_transaction(&signed_transaction).await?;

        let outcome = self
            .client()
            .track_transaction(tx_id.clone(), Duration::from_secs(timeout_seconds))
            .await;

        match outcome {
            Ok(TransactionTrackingOutcome::Confirmed(transaction)) => transaction_json(&transaction),
            Ok(TransactionTrackingOutcome::StatusUnknown { tx_id }) => {
                Ok(json!({ "tx_id": tx_id, "status": "status_unknown" }))
            }
            Err(error) => match error.kind() {
                ErrorKind::TrackingError(TrackingErrorKind::Timeout) => {
                    let diagnosis = error.unmined_diagnosis().map(diagnosis_json);
                    Ok(json!({
                        "tx_id": tx_id,
                        "status": "status_unknown",
                        "diagnosis": diagnosis,
                    }))
                }
                ErrorKind::TrackingError(kind) => {
                    let status = match kind {
                        TrackingErrorKind::Reverted => "reverted",
                        TrackingErrorKind::SubmissionFailed => "submission_failed",
                        TrackingErrorKind::ValidationFailed => "validation_failed",
                        TrackingErrorKind::Timeout => "status_unknown",
                    };
                    Ok(json!({ "tx_id": tx_id, "status": status }))
                }
                _ => {
                    let tracking_error = ToolError::from(error).code_str();
                    Ok(json!({
                        "tx_id": tx_id,
                        "status": "status_unknown",
                        "tracking_error": tracking_error,
                    }))
                }
            },
        }
    }
}

fn sum_channel_balances(channels: &[Channel]) -> Result<HoprBalance, ToolError> {
    let mut total = HoprBalance::zero();
    for channel in channels {
        total += Amount::hopr_balance(&channel.balance)?;
    }
    Ok(total)
}
