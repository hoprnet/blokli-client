//! MCP tool definitions and their Blokli-backed implementations.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    time::{Duration, Instant},
};

use blokli_client::{
    BlokliClientError, ErrorKind, TrackingErrorKind,
    api::{
        AccountSelector, BlokliQueryClient, BlokliSubscriptionClient, BlokliTransactionClient, ChainAddress,
        ChannelFilter, ChannelSelector, RedeemedStatsSelector, SafeSelector, TransactionTrackingOutcome, TxId,
        types::{ChannelStatus, Token, TransactionDiagnosis},
    },
};
use chrono::{SecondsFormat, Utc};
use futures::{Stream, StreamExt, stream};
use rmcp::{
    ServerHandler,
    handler::server::wrapper::{Json, Parameters},
    tool, tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use crate::{
    BlokliMcp,
    error::{self, ToolError},
    format::{Amount, decode_cursor, encode_cursor, parse_address, parse_amount, parse_packet_key, readiness_name},
    views::{
        AccountView, AccountsOutput, BalancesOutput, ChainInfoView, ChannelView, ChannelsOutput, CompatibilityView,
        RedeemedStatsOutput, RedeemedStatsView, SafeView, SafesBalanceOutput, SafesOutput, SnapshotEvent, SnapshotKind,
        SnapshotOutput, SnapshotSection, StatusOutput, SubmitTransactionOutput, TicketParametersView, TransactionView,
    },
};

/// Token to query for an address balance.
#[derive(Clone, Copy, Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BalanceToken {
    /// Wrapped HOPR, the token used by channels.
    #[default]
    WxHopr,
    /// Native HOPR token.
    XHopr,
}

impl BalanceToken {
    fn to_token(self) -> (Token, &'static str) {
        match self {
            Self::WxHopr => (Token::WxHOPR, "wxHOPR"),
            Self::XHopr => (Token::XHOPR, "xHOPR"),
        }
    }
}

/// Account selector arguments.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountsParams {
    /// Chain address, with or without a `0x` prefix.
    pub address: Option<String>,
    /// Numeric Blokli key id.
    pub key_id: Option<u32>,
    /// 32-byte packet key in hex, or a libp2p Peer ID.
    pub packet_key: Option<String>,
    /// Opaque `next_cursor` from a previous response.
    pub next_cursor: Option<String>,
}

/// Balance arguments.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BalancesParams {
    /// Chain address, with or without a `0x` prefix.
    pub address: String,
    /// HOPR token to query; defaults to wxHOPR.
    pub token: Option<BalanceToken>,
}

/// Channel status filter.
#[derive(Clone, Copy, Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChannelStatusArg {
    /// Open channel.
    Open,
    /// Channel with a pending closure.
    PendingToClose,
    /// Closed channel.
    Closed,
}

impl ChannelStatusArg {
    fn to_status(self) -> ChannelStatus {
        match self {
            Self::Open => ChannelStatus::Open,
            Self::PendingToClose => ChannelStatus::PendingToClose,
            Self::Closed => ChannelStatus::Closed,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::PendingToClose => "pending_to_close",
            Self::Closed => "closed",
        }
    }
}

/// Channel selector arguments.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ChannelsParams {
    /// Source account key id.
    pub source_key_id: Option<u32>,
    /// Destination account key id.
    pub destination_key_id: Option<u32>,
    /// Channel status filter.
    pub status: Option<ChannelStatusArg>,
    /// Restrict to channels whose source belongs to this Safe address.
    pub safe_address: Option<String>,
    /// Opaque `next_cursor` from a previous response.
    pub next_cursor: Option<String>,
}

/// How to interpret the `address` argument when looking up Safes.
#[derive(Clone, Copy, Debug, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SafeSelectorArg {
    /// Match the Safe contract address.
    #[default]
    Address,
    /// Match a current Safe owner.
    Owner,
    /// Match the owner's chain key legacy alias.
    ChainKey,
    /// Match a registered node address.
    RegisteredNode,
}

impl SafeSelectorArg {
    fn to_selector(self, address: ChainAddress) -> SafeSelector {
        match self {
            Self::Address => SafeSelector::SafeAddress(address),
            Self::Owner => SafeSelector::Owner(address),
            Self::ChainKey => SafeSelector::ChainKey(address),
            Self::RegisteredNode => SafeSelector::RegisteredNode(address),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Address => "address",
            Self::Owner => "owner",
            Self::ChainKey => "chain_key",
            Self::RegisteredNode => "registered_node",
        }
    }
}

/// Safe lookup arguments.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SafesParams {
    /// Address to match, interpreted by `selector`.
    pub address: String,
    /// Selector kind; defaults to the Safe contract address.
    #[serde(default)]
    pub selector: SafeSelectorArg,
    /// Opaque `next_cursor` from a previous response.
    pub next_cursor: Option<String>,
}

/// Aggregate Safe balance arguments.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SafesBalanceParams {
    /// Owner address used to filter the aggregate.
    pub owner_address: Option<String>,
}

/// Transaction status arguments.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TransactionStatusParams {
    /// Blokli tracking id, not the on-chain transaction hash.
    pub tx_id: String,
}

/// Ticket redemption aggregate arguments.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RedeemedStatsParams {
    /// Safe address filter.
    pub safe_address: Option<String>,
    /// Node address filter.
    pub node_address: Option<String>,
}

/// Bounded subscription snapshot arguments.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SnapshotParams {
    /// Subscriptions to collect; an empty list means all of them.
    pub subscriptions: Vec<SnapshotKind>,
    /// Channel source key id filter.
    pub source_key_id: Option<u32>,
    /// Channel destination key id filter.
    pub destination_key_id: Option<u32>,
    /// Channel status filter.
    pub status: Option<ChannelStatusArg>,
    /// Account chain address filter.
    pub account_address: Option<String>,
    /// Account key id filter.
    pub account_key_id: Option<u32>,
    /// Account packet key or Peer ID filter.
    pub account_packet_key: Option<String>,
    /// Maximum events to collect; capped by the server's `--max-events`.
    pub max_events: Option<u32>,
    /// Maximum seconds to wait; capped by the server's `--max-wait-seconds`.
    pub max_wait_seconds: Option<u64>,
}

/// Signed transaction submission arguments.
#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitTransactionParams {
    /// Hex-encoded signed raw transaction, with or without a `0x` prefix.
    pub signed_transaction_hex: String,
    /// Seconds to track the transaction; capped by the server's `--max-wait-seconds`.
    pub tracking_timeout_seconds: Option<u64>,
}

type SnapshotStream<'a> = Pin<Box<dyn Stream<Item = (SnapshotKind, Result<SnapshotEvent, ToolError>)> + Send + 'a>>;

/// Ends a subscription stream after it yields its first error, so one failing stream cannot spin.
fn first_error_ends<'a>(
    stream: impl Stream<Item = (SnapshotKind, Result<SnapshotEvent, ToolError>)> + Send + 'a,
) -> SnapshotStream<'a> {
    Box::pin(stream::unfold(
        (Box::pin(stream), false),
        |(mut stream, finished)| async move {
            if finished {
                return None;
            }
            let item = stream.next().await?;
            let finished = item.1.is_err();
            Some((item, (stream, finished)))
        },
    ))
}

#[tool_router(vis = "pub(crate)")]
impl BlokliMcp {
    /// Report Blokli's chain configuration, indexed head block, health, version, and API compatibility.
    ///
    /// Use this first when an answer depends on whether the indexer is current. The schema exposes only Blokli's
    /// indexed or observed head block, not a separate chain head or block timestamps, so this tool reports
    /// `head_block_lag: null` and explains why instead of inventing a lag. It also reports the legacy health string;
    /// live readiness is only available from the health subscription, which `snapshot_subscriptions` can sample.
    #[tool(name = "blokli_status")]
    pub async fn blokli_status(&self) -> Result<Json<StatusOutput>, ToolError> {
        self.run_tool("blokli_status", self.status_impl()).await.map(Json)
    }

    /// Look up one account by chain address, Blokli key id, or packet key/Peer ID.
    ///
    /// The schema requires a filter for account queries and does not offer an unfiltered account listing, so provide
    /// exactly one of `address`, `key_id`, or `packet_key`. The result is the current indexed account; the schema has
    /// no historical account state. If several accounts match (which a filter normally prevents), results are ordered
    /// by key id and a `next_cursor` is returned when the page is full.
    #[tool(name = "lookup_accounts")]
    pub async fn lookup_accounts(
        &self,
        Parameters(params): Parameters<AccountsParams>,
    ) -> Result<Json<AccountsOutput>, ToolError> {
        self.run_tool("lookup_accounts", self.accounts_impl(params))
            .await
            .map(Json)
    }

    /// Read an address's native and HOPR balances, wxHOPR Safe allowance, and confirmed nonce.
    ///
    /// Amounts are returned both in wei and in token units. For an EOA, `confirmed_nonce` is the transaction count from
    /// `eth_getTransactionCount`; for a Safe, it is `Safe.nonce()`, and for another contract it is whichever call
    /// succeeds. The schema has no pending nonce, so a pending nonce cannot be answered. The schema also returns only
    /// current balances, so historical balances at a past block or time are unavailable.
    #[tool(name = "get_balances")]
    pub async fn get_balances(
        &self,
        Parameters(params): Parameters<BalancesParams>,
    ) -> Result<Json<BalancesOutput>, ToolError> {
        self.run_tool("get_balances", self.balances_impl(params))
            .await
            .map(Json)
    }

    /// List channels by source and/or destination key id, Safe address, and status, with the total balance over all
    /// matches.
    ///
    /// Provide at least one of `source_key_id`, `destination_key_id`, or `safe_address`; the schema has no unfiltered
    /// channel query. The total balance covers every matching channel, not only the returned page. Channels are ordered
    /// by channel id, and a result larger than the page size includes an opaque `next_cursor`; pass it back with the
    /// same filters. The schema exposes only the current channel state, not channel history.
    #[tool(name = "query_channels")]
    pub async fn query_channels(
        &self,
        Parameters(params): Parameters<ChannelsParams>,
    ) -> Result<Json<ChannelsOutput>, ToolError> {
        self.run_tool("query_channels", self.channels_impl(params))
            .await
            .map(Json)
    }

    /// Look up Safes by contract address, owner, chain key alias, or registered node.
    ///
    /// Results are ordered by Safe address and paginated with an opaque `next_cursor`. The schema indexes current
    /// Safe deployments only; it cannot answer when a Safe was deployed or what its owners were in the past.
    #[tool(name = "lookup_safes")]
    pub async fn lookup_safes(
        &self,
        Parameters(params): Parameters<SafesParams>,
    ) -> Result<Json<SafesOutput>, ToolError> {
        self.run_tool("lookup_safes", self.safes_impl(params)).await.map(Json)
    }

    /// Report the total wxHOPR held by indexed Safes, optionally filtered by owner.
    ///
    /// This aggregates the Safes the schema indexes. It cannot report a Safe's native balance, and it cannot report
    /// a historical balance; use `get_balances` for one address's current native and HOPR balances.
    #[tool(name = "get_safes_balance")]
    pub async fn get_safes_balance(
        &self,
        Parameters(params): Parameters<SafesBalanceParams>,
    ) -> Result<Json<SafesBalanceOutput>, ToolError> {
        self.run_tool("get_safes_balance", self.safes_balance_impl(params))
            .await
            .map(Json)
    }

    /// Look up a tracked transaction by its Blokli tracking id.
    ///
    /// The id is the one returned by `submit_transaction` or Blokli's asynchronous submission, not the on-chain
    /// transaction hash; the schema has no lookup by hash. The tool reports the current status, submission time, hash,
    /// and Safe execution result. It does not report Blokli's unmined diagnosis because the client's transaction query
    /// does not select that field.
    #[tool(name = "get_transaction_status")]
    pub async fn get_transaction_status(
        &self,
        Parameters(params): Parameters<TransactionStatusParams>,
    ) -> Result<Json<TransactionView>, ToolError> {
        self.run_tool("get_transaction_status", self.transaction_status_impl(params))
            .await
            .map(Json)
    }

    /// Report ticket redemption aggregates for a Safe, a node, or both.
    ///
    /// The schema provides aggregate accepted and rejected amounts and counts. It cannot list individual
    /// redemptions, per-block history, or tickets that were never redeemed.
    #[tool(name = "get_redeemed_stats")]
    pub async fn get_redeemed_stats(
        &self,
        Parameters(params): Parameters<RedeemedStatsParams>,
    ) -> Result<Json<RedeemedStatsOutput>, ToolError> {
        self.run_tool("get_redeemed_stats", self.redeemed_stats_impl(params))
            .await
            .map(Json)
    }

    /// Collect a bounded snapshot of Blokli subscription events.
    ///
    /// Select channel, account, health, ticket-parameter, and Safe-deployment subscriptions. The call never leaves a
    /// stream open: it stops after `max_events` or `max_wait_seconds`, closes every stream, and reports subscriptions
    /// that stayed silent until the timeout or until all streams ended. A stream that fails yields one error and then
    /// ends. Use it to answer "is anything moving" or "is the view fresh"; it cannot provide a long-lived stream, which
    /// needs a dedicated subscriber.
    #[tool(name = "snapshot_subscriptions")]
    pub async fn snapshot_subscriptions(
        &self,
        Parameters(params): Parameters<SnapshotParams>,
    ) -> Result<Json<SnapshotOutput>, ToolError> {
        self.run_tool("snapshot_subscriptions", self.snapshot_impl(params))
            .await
            .map(Json)
    }

    /// Submit a signed raw transaction through Blokli and track it until confirmation or the timeout.
    ///
    /// This tool is registered only when the server starts with `--allow-write-tools submit_transaction`. It does not
    /// sign transactions and does not replace them. On a tracking timeout it returns the Blokli tracking id, and the
    /// on-chain hash when Blokli already knows it, with `status: "timed_out"` instead of an error.
    #[tool(name = "submit_transaction")]
    pub async fn submit_transaction(
        &self,
        Parameters(params): Parameters<SubmitTransactionParams>,
    ) -> Result<Json<SubmitTransactionOutput>, ToolError> {
        self.run_tool("submit_transaction", self.submit_transaction_impl(params))
            .await
            .map(Json)
    }
}

#[tool_handler(
    router = self.tool_router,
    name = "blokli-mcp",
    instructions = "Use blokli_status to check freshness and compatibility, query_channels for channel state and \
                    total balances, get_balances for balances and the confirmed nonce, lookup_safes for Safe \
                    ownership, get_transaction_status for tracked transactions, and snapshot_subscriptions for a \
                    bounded look at live updates. submit_transaction exists only when the operator allows it. \
                    Results larger than the page size include an opaque next_cursor; pass it back with the same \
                    filters."
)]
impl ServerHandler for BlokliMcp {}

impl BlokliMcp {
    async fn run_tool<T>(
        &self,
        name: &'static str,
        future: impl Future<Output = Result<T, ToolError>>,
    ) -> Result<T, ToolError> {
        let started = Instant::now();
        let result = future.await;
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        match &result {
            Ok(_) => tracing::info!(tool = name, duration_ms, outcome = "ok", "tool call"),
            Err(error) => tracing::warn!(tool = name, duration_ms, outcome = error.code.as_str(), "tool call"),
        }

        result
    }

    fn client_error(&self, error: &BlokliClientError) -> ToolError {
        error::from_client(error, &self.endpoint)
    }

    fn page_size(&self) -> Result<usize, ToolError> {
        usize::try_from(self.config.page_size).map_err(|_| ToolError::upstream("page size is too large"))
    }

    fn cursor_offset(&self, tool: &str, filters: &str, cursor: &Option<String>) -> Result<usize, ToolError> {
        cursor
            .as_deref()
            .map(|cursor| decode_cursor(tool, filters, cursor))
            .transpose()
            .map(|offset| offset.unwrap_or(0))
    }

    async fn status_impl(&self) -> Result<StatusOutput, ToolError> {
        let (chain, health, version, compatibility) = tokio::try_join!(
            self.client.query_chain_info(),
            self.client.query_health(),
            self.client.query_version(),
            self.client.query_compatibility(),
        )
        .map_err(|error| self.client_error(&error))?;

        let chain = ChainInfoView::from_chain_info(&chain)?;

        Ok(StatusOutput {
            head_block: chain.head_block,
            chain,
            head_block_lag: None,
            head_block_lag_reason: "the schema exposes Blokli's indexed or observed head block only; it does not \
                                    expose a separate chain head or block timestamps, so lag cannot be computed"
                .to_owned(),
            health,
            readiness_note: "live readiness is available from the health subscription; use snapshot_subscriptions \
                             with the health kind"
                .to_owned(),
            version,
            compatibility: CompatibilityView::from(compatibility),
        })
    }

    async fn accounts_impl(&self, params: AccountsParams) -> Result<AccountsOutput, ToolError> {
        let selected = [
            params.address.is_some(),
            params.key_id.is_some(),
            params.packet_key.is_some(),
        ];
        if selected.iter().filter(|selected| **selected).count() != 1 {
            return Err(ToolError::invalid(
                "provide exactly one of address, key_id, or packet_key",
            ));
        }

        let filters = accounts_cursor_filters(&params)?;
        let selector = if let Some(address) = params.address {
            AccountSelector::Address(parse_address(&address)?)
        } else if let Some(key_id) = params.key_id {
            AccountSelector::KeyId(key_id)
        } else if let Some(packet_key) = params.packet_key {
            AccountSelector::PacketKey(parse_packet_key(&packet_key)?)
        } else {
            return Err(ToolError::invalid(
                "provide exactly one of address, key_id, or packet_key",
            ));
        };

        let accounts = self
            .client
            .query_accounts(selector)
            .await
            .map_err(|error| self.client_error(&error))?;
        let mut accounts: Vec<AccountView> = accounts
            .iter()
            .map(AccountView::from_account)
            .collect::<Result<_, _>>()?;
        accounts.sort_by(|left, right| {
            left.key_id
                .cmp(&right.key_id)
                .then_with(|| left.chain_key.cmp(&right.chain_key))
        });

        let total_matches = accounts.len();
        let offset = self.cursor_offset("lookup_accounts", &filters, &params.next_cursor)?;
        let (accounts, next_cursor) = paginate(accounts, offset, self.page_size()?, "lookup_accounts", &filters)?;

        Ok(AccountsOutput {
            total_matches,
            accounts,
            next_cursor,
        })
    }

    async fn balances_impl(&self, params: BalancesParams) -> Result<BalancesOutput, ToolError> {
        let address = parse_address(&params.address)?;
        let (token, token_symbol) = params.token.unwrap_or_default().to_token();

        let (native, hopr, allowance, nonce) = tokio::join!(
            self.client.query_native_balance(&address),
            self.client.query_token_balance(&address, token),
            self.client.query_safe_allowance(&address),
            self.client.query_transaction_count(&address),
        );
        let native = native.map_err(|error| self.client_error(&error))?;
        let hopr = hopr.map_err(|error| self.client_error(&error))?;
        let nonce = nonce.map_err(|error| self.client_error(&error))?;
        let (allowance, allowance_missing) = match allowance {
            Ok(allowance) => (parse_amount(&allowance.allowance.0, "wxHOPR")?, false),
            Err(error) if is_missing_safe_allowance(&error) => (
                Amount {
                    wei: "0".to_owned(),
                    units: "0".to_owned(),
                    token: "wxHOPR".to_owned(),
                },
                true,
            ),
            Err(error) => return Err(self.client_error(&error)),
        };

        let mut notes = vec![
            "confirmed_nonce is the transaction count; the schema has no pending nonce".to_owned(),
            "the schema returns current balances only; historical balances are not available".to_owned(),
        ];
        if allowance_missing {
            notes.push(
                "the Safe allowance query returned no allowance for this address; it may not be a Safe, so the \
                 allowance is reported as zero"
                    .to_owned(),
            );
        }

        Ok(BalancesOutput {
            address: params.address,
            native: parse_amount(&native.balance.0, "xDai")?,
            hopr: parse_amount(&hopr.balance.0, token_symbol)?,
            safe_hopr_allowance: allowance,
            confirmed_nonce: nonce,
            notes,
        })
    }
}

fn is_missing_safe_allowance(error: &BlokliClientError) -> bool {
    match error.kind() {
        ErrorKind::NoData => true,
        ErrorKind::BlokliError { kind, code, .. } => {
            code.eq_ignore_ascii_case("NOT_FOUND") || kind.contains("not found")
        }
        _ => false,
    }
}

impl BlokliMcp {
    async fn channels_impl(&self, params: ChannelsParams) -> Result<ChannelsOutput, ToolError> {
        if params.source_key_id.is_none() && params.destination_key_id.is_none() && params.safe_address.is_none() {
            return Err(ToolError::invalid(
                "provide at least one of source_key_id, destination_key_id, or safe_address",
            ));
        }

        let filters = channels_cursor_filters(&params)?;
        let selector = channel_selector(&params)?;

        let (channels, stats) = tokio::try_join!(
            self.client.query_channels(selector.clone()),
            self.client.query_channel_stats(selector),
        )
        .map_err(|error| self.client_error(&error))?;

        let mut channels: Vec<ChannelView> = channels
            .channels
            .iter()
            .map(ChannelView::from_channel)
            .collect::<Result<_, _>>()?;
        channels.sort_by(|left, right| {
            left.channel_id
                .cmp(&right.channel_id)
                .then_with(|| left.source_key_id.cmp(&right.source_key_id))
                .then_with(|| left.destination_key_id.cmp(&right.destination_key_id))
        });

        let total_matches = u32::try_from(stats.count)
            .map_err(|_| ToolError::upstream(format!("Blokli returned a negative channel count: {}", stats.count)))?;
        let total_balance = parse_amount(&stats.balance.0, "wxHOPR")?;

        let offset = self.cursor_offset("query_channels", &filters, &params.next_cursor)?;
        let (channels, next_cursor) = paginate(channels, offset, self.page_size()?, "query_channels", &filters)?;

        Ok(ChannelsOutput {
            total_matches,
            total_balance,
            channels,
            next_cursor,
        })
    }

    async fn safes_impl(&self, params: SafesParams) -> Result<SafesOutput, ToolError> {
        let address = parse_address(&params.address)?;
        let filters = safes_cursor_filters(address, params.selector);
        let safes = self
            .client
            .query_safe(params.selector.to_selector(address))
            .await
            .map_err(|error| self.client_error(&error))?;

        let mut safes: Vec<SafeView> = safes.iter().map(SafeView::from_safe).collect();
        safes.sort_by(|left, right| left.address.cmp(&right.address));

        let total_matches = safes.len();
        let offset = self.cursor_offset("lookup_safes", &filters, &params.next_cursor)?;
        let (safes, next_cursor) = paginate(safes, offset, self.page_size()?, "lookup_safes", &filters)?;

        Ok(SafesOutput {
            total_matches,
            safes,
            next_cursor,
        })
    }

    async fn safes_balance_impl(&self, params: SafesBalanceParams) -> Result<SafesBalanceOutput, ToolError> {
        let owner_address = params.owner_address.as_deref().map(parse_address).transpose()?;
        let balance = self
            .client
            .query_safes_balance(owner_address)
            .await
            .map_err(|error| self.client_error(&error))?;

        Ok(SafesBalanceOutput {
            owner_address: params.owner_address,
            count: u32::try_from(balance.count).map_err(|_| {
                ToolError::upstream(format!("Blokli returned a negative Safe count: {}", balance.count))
            })?,
            balance: parse_amount(&balance.balance.0, "wxHOPR")?,
        })
    }

    async fn transaction_status_impl(&self, params: TransactionStatusParams) -> Result<TransactionView, ToolError> {
        if params.tx_id.trim().is_empty() {
            return Err(ToolError::invalid("tx_id must not be empty"));
        }

        let transaction = self
            .client
            .query_transaction_status(params.tx_id)
            .await
            .map_err(|error| self.client_error(&error))?;
        TransactionView::from_transaction(&transaction)
    }

    async fn redeemed_stats_impl(&self, params: RedeemedStatsParams) -> Result<RedeemedStatsOutput, ToolError> {
        let selector = match (&params.safe_address, &params.node_address) {
            (Some(safe_address), None) => RedeemedStatsSelector::SafeAddress(parse_address(safe_address)?),
            (None, Some(node_address)) => RedeemedStatsSelector::NodeAddress(parse_address(node_address)?),
            (Some(safe_address), Some(node_address)) => RedeemedStatsSelector::SafeAndNodeAddress {
                safe_address: parse_address(safe_address)?,
                node_address: parse_address(node_address)?,
            },
            (None, None) => {
                return Err(ToolError::invalid("provide safe_address, node_address, or both"));
            }
        };

        let stats = self
            .client
            .query_redeemed_stats(selector)
            .await
            .map_err(|error| self.client_error(&error))?;

        Ok(RedeemedStatsOutput {
            safe_address: params.safe_address,
            node_address: params.node_address,
            stats: RedeemedStatsView::from_stats(&stats)?,
        })
    }

    async fn snapshot_impl(&self, params: SnapshotParams) -> Result<SnapshotOutput, ToolError> {
        let kinds = snapshot_kinds(&params.subscriptions);
        let max_events = snapshot_max_events(self.config.max_events, params.max_events)?;
        let max_wait_seconds = snapshot_max_wait(self.config.max_wait_seconds, params.max_wait_seconds)?;

        let channel_selector = channel_selector(&ChannelsParams {
            source_key_id: params.source_key_id,
            destination_key_id: params.destination_key_id,
            status: params.status,
            safe_address: None,
            next_cursor: None,
        })?;
        let account_selector = account_selector(&params)?;

        let mut streams: Vec<SnapshotStream<'_>> = Vec::new();
        let mut setup_errors: BTreeMap<SnapshotKind, ToolError> = BTreeMap::new();

        for kind in &kinds {
            match kind {
                SnapshotKind::Channels => match self.client.subscribe_channels(channel_selector.clone()) {
                    Ok(stream) => streams.push(first_error_ends(stream.map(move |item| match item {
                        Ok(channel) => match ChannelView::from_channel(&channel) {
                            Ok(channel) => (SnapshotKind::Channels, Ok(SnapshotEvent::Channel { channel })),
                            Err(error) => (SnapshotKind::Channels, Err(error)),
                        },
                        Err(error) => (SnapshotKind::Channels, Err(self.client_error(&error))),
                    }))),
                    Err(error) => {
                        setup_errors.insert(*kind, self.client_error(&error));
                    }
                },
                SnapshotKind::Accounts => match self.client.subscribe_accounts(account_selector.clone()) {
                    Ok(stream) => streams.push(first_error_ends(stream.map(move |item| match item {
                        Ok(account) => match AccountView::from_account(&account) {
                            Ok(account) => (SnapshotKind::Accounts, Ok(SnapshotEvent::Account { account })),
                            Err(error) => (SnapshotKind::Accounts, Err(error)),
                        },
                        Err(error) => (SnapshotKind::Accounts, Err(self.client_error(&error))),
                    }))),
                    Err(error) => {
                        setup_errors.insert(*kind, self.client_error(&error));
                    }
                },
                SnapshotKind::Health => match self.client.subscribe_health() {
                    Ok(stream) => streams.push(first_error_ends(stream.map(|item| match item {
                        Ok(state) => (
                            SnapshotKind::Health,
                            Ok(SnapshotEvent::Health {
                                state: readiness_name(state).to_owned(),
                            }),
                        ),
                        Err(error) => (SnapshotKind::Health, Err(self.client_error(&error))),
                    }))),
                    Err(error) => {
                        setup_errors.insert(*kind, self.client_error(&error));
                    }
                },
                SnapshotKind::TicketParameters => match self.client.subscribe_ticket_params() {
                    Ok(stream) => streams.push(first_error_ends(stream.map(|item| match item {
                        Ok(parameters) => match TicketParametersView::from_ticket_parameters(&parameters) {
                            Ok(parameters) => (
                                SnapshotKind::TicketParameters,
                                Ok(SnapshotEvent::TicketParameters { parameters }),
                            ),
                            Err(error) => (SnapshotKind::TicketParameters, Err(error)),
                        },
                        Err(error) => (SnapshotKind::TicketParameters, Err(self.client_error(&error))),
                    }))),
                    Err(error) => {
                        setup_errors.insert(*kind, self.client_error(&error));
                    }
                },
                SnapshotKind::SafeDeployments => match self.client.subscribe_safe_deployments() {
                    Ok(stream) => streams.push(first_error_ends(stream.map(|item| match item {
                        Ok(safe) => (
                            SnapshotKind::SafeDeployments,
                            Ok(SnapshotEvent::SafeDeployed {
                                safe: SafeView::from_safe(&safe),
                            }),
                        ),
                        Err(error) => (SnapshotKind::SafeDeployments, Err(self.client_error(&error))),
                    }))),
                    Err(error) => {
                        setup_errors.insert(*kind, self.client_error(&error));
                    }
                },
            }
        }

        if streams.is_empty() {
            if let Some((kind, error)) = setup_errors.into_iter().next() {
                return Err(error.with_details(json!({ "subscription": kind })));
            }
            return Err(ToolError::invalid("select at least one subscription"));
        }

        let mut sections: BTreeMap<SnapshotKind, SnapshotSection> = kinds
            .iter()
            .map(|kind| {
                (
                    *kind,
                    SnapshotSection {
                        kind: *kind,
                        count: 0,
                        silent: false,
                        events: Vec::new(),
                        error: None,
                    },
                )
            })
            .collect();
        for (kind, error) in setup_errors {
            if let Some(section) = sections.get_mut(&kind) {
                section.error = Some(error.view());
            }
        }

        let started_at = Utc::now();
        let started = Instant::now();
        let deadline = started + Duration::from_secs(max_wait_seconds);
        let mut events = stream::select_all(streams);
        let mut collected: u32 = 0;
        let mut stopped_because = "streams_ended";

        loop {
            if collected >= max_events {
                stopped_because = "max_events";
                break;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                stopped_because = "timeout";
                break;
            }

            match tokio::time::timeout(remaining, events.next()).await {
                Err(_) => {
                    stopped_because = "timeout";
                    break;
                }
                Ok(None) => {
                    break;
                }
                Ok(Some((kind, Ok(event)))) => {
                    collected = collected.saturating_add(1);
                    if let Some(section) = sections.get_mut(&kind) {
                        section.count = section.count.saturating_add(1);
                        section.events.push(event);
                    }
                }
                Ok(Some((kind, Err(error)))) => {
                    if let Some(section) = sections.get_mut(&kind) {
                        section.error = Some(error.view());
                    }
                }
            }
        }

        // Dropping the combined stream closes every underlying subscription before the tool returns.
        drop(events);

        let ended_at = Utc::now();
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut sections: Vec<SnapshotSection> = sections.into_values().collect();
        let can_be_silent = stopped_because != "max_events";
        for section in &mut sections {
            section.silent = can_be_silent && section.count == 0 && section.error.is_none();
        }
        let silent = sections
            .iter()
            .filter(|section| section.silent)
            .map(|section| section.kind)
            .collect();

        Ok(SnapshotOutput {
            started_at: started_at.to_rfc3339_opts(SecondsFormat::Secs, true),
            ended_at: ended_at.to_rfc3339_opts(SecondsFormat::Secs, true),
            duration_ms,
            max_events,
            max_wait_seconds,
            stopped_because: stopped_because.to_owned(),
            silent,
            sections,
        })
    }

    async fn submit_transaction_impl(
        &self,
        params: SubmitTransactionParams,
    ) -> Result<SubmitTransactionOutput, ToolError> {
        if !self.config.allows_write_tool("submit_transaction") {
            return Err(ToolError::forbidden(
                "submit_transaction is not enabled; start blokli-mcp with --allow-write-tools submit_transaction",
            ));
        }

        let signed_transaction = decode_signed_transaction(&params.signed_transaction_hex)?;
        let tracking_timeout = params
            .tracking_timeout_seconds
            .unwrap_or(self.config.max_wait_seconds)
            .min(self.config.max_wait_seconds);
        if tracking_timeout == 0 {
            return Err(ToolError::invalid("tracking_timeout_seconds must be at least 1"));
        }

        let submit_timeout = Duration::from_secs(self.config.max_wait_seconds);
        let (submission, submission_diagnosis) = tokio::time::timeout(
            submit_timeout,
            self.client.submit_and_track_transaction_detailed(&signed_transaction),
        )
        .await
        .map_err(|_| ToolError::timeout("Blokli did not accept the transaction before the timeout"))?
        .map_err(|error| self.client_error(&error))?;

        let tx_id = submission.tx_id().to_owned();
        let submission_note = if submission.is_deduplicated() {
            "Blokli joined an existing tracked action for this transaction"
        } else {
            "Blokli accepted the transaction"
        };

        let outcome = tokio::time::timeout(
            Duration::from_secs(tracking_timeout.saturating_add(1)),
            self.client
                .track_transaction(tx_id.clone(), Duration::from_secs(tracking_timeout)),
        )
        .await;

        match outcome {
            Ok(Ok(TransactionTrackingOutcome::Confirmed(transaction))) => {
                let transaction = TransactionView::from_transaction(&transaction)?;
                Ok(SubmitTransactionOutput {
                    tx_id,
                    transaction_hash: Some(transaction.transaction_hash.clone()),
                    status: "confirmed".to_owned(),
                    blokli_status: Some(transaction.status.clone()),
                    transaction: Some(transaction),
                    unmined_diagnosis: None,
                    error: None,
                    note: format!("{submission_note}; Blokli confirmed the transaction"),
                })
            }
            Ok(Ok(TransactionTrackingOutcome::StatusUnknown { tx_id })) => {
                self.timed_out_result(tx_id, submission_diagnosis).await
            }
            Ok(Err(error)) => {
                let diagnosis = error.unmined_diagnosis().cloned().or(submission_diagnosis);

                if matches!(error.kind(), ErrorKind::TrackingError(TrackingErrorKind::Timeout)) {
                    self.timed_out_result(tx_id, diagnosis).await
                } else {
                    let status = match error.kind() {
                        ErrorKind::TrackingError(kind) => tracking_status(*kind),
                        _ => "tracking_error",
                    };
                    self.terminal_result(tx_id, status, Some(self.client_error(&error).view()), diagnosis)
                        .await
                }
            }
            Err(_) => self.timed_out_result(tx_id, submission_diagnosis).await,
        }
    }

    async fn timed_out_result(
        &self,
        tx_id: TxId,
        diagnosis: Option<TransactionDiagnosis>,
    ) -> Result<SubmitTransactionOutput, ToolError> {
        let transaction = self.query_transaction_for_result(&tx_id).await;
        let transaction_hash = transaction
            .as_ref()
            .map(|transaction| transaction.transaction_hash.clone());
        let blokli_status = transaction.as_ref().map(|transaction| transaction.status.clone());

        Ok(SubmitTransactionOutput {
            tx_id,
            transaction_hash,
            status: "timed_out".to_owned(),
            blokli_status,
            transaction,
            unmined_diagnosis: diagnosis_value(diagnosis)?,
            error: None,
            note: "tracking timed out before a terminal status; the transaction may still confirm. Query it later \
                   with get_transaction_status and do not submit a replacement."
                .to_owned(),
        })
    }

    async fn terminal_result(
        &self,
        tx_id: TxId,
        status: &'static str,
        error: Option<error::ToolErrorView>,
        diagnosis: Option<TransactionDiagnosis>,
    ) -> Result<SubmitTransactionOutput, ToolError> {
        let transaction = self.query_transaction_for_result(&tx_id).await;
        let transaction_hash = transaction
            .as_ref()
            .map(|transaction| transaction.transaction_hash.clone());
        let blokli_status = transaction.as_ref().map(|transaction| transaction.status.clone());

        Ok(SubmitTransactionOutput {
            tx_id,
            transaction_hash,
            status: status.to_owned(),
            blokli_status,
            transaction,
            unmined_diagnosis: diagnosis_value(diagnosis)?,
            error,
            note: if status == "tracking_error" {
                "tracking failed before a terminal status; the transaction may still confirm. Query it later with \
                 get_transaction_status and do not submit a replacement."
                    .to_owned()
            } else {
                format!("Blokli reported a terminal transaction state: {status}")
            },
        })
    }

    async fn query_transaction_for_result(&self, tx_id: &str) -> Option<TransactionView> {
        tokio::time::timeout(
            Duration::from_secs(2),
            self.client.query_transaction_status(tx_id.to_owned()),
        )
        .await
        .ok()
        .and_then(|result| result.ok())
        .and_then(|transaction| TransactionView::from_transaction(&transaction).ok())
    }
}

fn channel_selector(params: &ChannelsParams) -> Result<ChannelSelector, ToolError> {
    let filter = match (params.source_key_id, params.destination_key_id) {
        (Some(source), Some(destination)) => Some(ChannelFilter::SourceAndDestinationKeyIds(source, destination)),
        (Some(source), None) => Some(ChannelFilter::SourceKeyId(source)),
        (None, Some(destination)) => Some(ChannelFilter::DestinationKeyId(destination)),
        (None, None) => None,
    };

    Ok(ChannelSelector {
        filter,
        status: params.status.map(ChannelStatusArg::to_status),
        safe_address: params.safe_address.as_deref().map(parse_address).transpose()?,
    })
}

/// Returns a canonical fingerprint of the account filters that a cursor belongs to.
fn accounts_cursor_filters(params: &AccountsParams) -> Result<String, ToolError> {
    if let Some(address) = &params.address {
        Ok(format!("address={}", hex::encode(parse_address(address)?)))
    } else if let Some(key_id) = params.key_id {
        Ok(format!("key_id={key_id}"))
    } else if let Some(packet_key) = &params.packet_key {
        Ok(format!("packet_key={}", hex::encode(parse_packet_key(packet_key)?)))
    } else {
        Err(ToolError::invalid(
            "provide exactly one of address, key_id, or packet_key",
        ))
    }
}

/// Returns a canonical fingerprint of the channel filters that a cursor belongs to.
fn channels_cursor_filters(params: &ChannelsParams) -> Result<String, ToolError> {
    let safe = params
        .safe_address
        .as_deref()
        .map(parse_address)
        .transpose()?
        .map(hex::encode)
        .unwrap_or_else(|| "any".to_owned());

    Ok(format!(
        "source={};destination={};status={};safe={safe}",
        optional_key_id(params.source_key_id),
        optional_key_id(params.destination_key_id),
        params.status.map(ChannelStatusArg::as_str).unwrap_or("any"),
    ))
}

/// Returns a canonical fingerprint of the Safe filters that a cursor belongs to.
fn safes_cursor_filters(address: ChainAddress, selector: SafeSelectorArg) -> String {
    format!("address={};selector={}", hex::encode(address), selector.as_str())
}

fn optional_key_id(value: Option<u32>) -> String {
    value.map(|value| value.to_string()).unwrap_or_else(|| "any".to_owned())
}

fn account_selector(params: &SnapshotParams) -> Result<AccountSelector, ToolError> {
    let selected = [
        params.account_address.is_some(),
        params.account_key_id.is_some(),
        params.account_packet_key.is_some(),
    ];
    if selected.iter().filter(|selected| **selected).count() > 1 {
        return Err(ToolError::invalid(
            "provide at most one of account_address, account_key_id, or account_packet_key",
        ));
    }

    if let Some(address) = &params.account_address {
        Ok(AccountSelector::Address(parse_address(address)?))
    } else if let Some(key_id) = params.account_key_id {
        Ok(AccountSelector::KeyId(key_id))
    } else if let Some(packet_key) = &params.account_packet_key {
        Ok(AccountSelector::PacketKey(parse_packet_key(packet_key)?))
    } else {
        Ok(AccountSelector::Any)
    }
}

fn snapshot_kinds(requested: &[SnapshotKind]) -> Vec<SnapshotKind> {
    const ALL: [SnapshotKind; 5] = [
        SnapshotKind::Channels,
        SnapshotKind::Accounts,
        SnapshotKind::Health,
        SnapshotKind::TicketParameters,
        SnapshotKind::SafeDeployments,
    ];

    if requested.is_empty() {
        return ALL.to_vec();
    }

    let mut kinds = Vec::with_capacity(requested.len());
    for kind in requested {
        if !kinds.contains(kind) {
            kinds.push(*kind);
        }
    }
    kinds
}

fn snapshot_max_events(configured: u32, requested: Option<u32>) -> Result<u32, ToolError> {
    let max_events = requested.unwrap_or(configured);
    if max_events == 0 {
        return Err(ToolError::invalid("max_events must be at least 1"));
    }
    Ok(max_events.min(configured))
}

fn snapshot_max_wait(configured: u64, requested: Option<u64>) -> Result<u64, ToolError> {
    let max_wait = requested.unwrap_or(configured);
    if max_wait == 0 {
        return Err(ToolError::invalid("max_wait_seconds must be at least 1"));
    }
    Ok(max_wait.min(configured))
}

fn decode_signed_transaction(value: &str) -> Result<Vec<u8>, ToolError> {
    let trimmed = value.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    let bytes = hex::decode(hex).map_err(|_| ToolError::invalid("signed_transaction_hex must be hexadecimal"))?;
    if bytes.is_empty() {
        return Err(ToolError::invalid("signed_transaction_hex must not be empty"));
    }
    Ok(bytes)
}

fn tracking_status(kind: TrackingErrorKind) -> &'static str {
    match kind {
        TrackingErrorKind::Reverted => "reverted",
        TrackingErrorKind::Timeout => "timed_out",
        TrackingErrorKind::SubmissionFailed => "submission_failed",
        TrackingErrorKind::ValidationFailed => "validation_failed",
    }
}

fn diagnosis_value(diagnosis: Option<TransactionDiagnosis>) -> Result<Option<serde_json::Value>, ToolError> {
    diagnosis
        .map(|diagnosis| {
            serde_json::to_value(diagnosis)
                .map_err(|_| ToolError::upstream("failed to encode Blokli's unmined diagnosis"))
        })
        .transpose()
}

fn paginate<T>(
    items: Vec<T>,
    offset: usize,
    page_size: usize,
    tool: &str,
    filters: &str,
) -> Result<(Vec<T>, Option<String>), ToolError> {
    let total = items.len();
    if offset > 0 && offset >= total {
        return Err(ToolError::invalid(
            "next_cursor points past the end of the result; start again without a cursor",
        ));
    }

    let end = offset.saturating_add(page_size).min(total);
    let page: Vec<T> = items.into_iter().skip(offset).take(page_size).collect();
    let next_cursor = if end < total {
        Some(encode_cursor(tool, filters, end)?)
    } else {
        None
    };

    Ok((page, next_cursor))
}
