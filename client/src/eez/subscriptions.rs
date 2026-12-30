//! Subscriptions: a proven snapshot, then on each new block the logs say what to prove again.

use std::{
    collections::{BTreeSet, VecDeque},
    future::Future,
};

use alloy_primitives::{Address, B256};
use alloy_sol_types::SolEvent;
use eez_hopr_rpc::types::AccountQuery;
use eez_native::{
    ANNOUNCEMENTS_ADDRESS, CHANNELS_ADDRESS,
    announcements::IAnnouncements::{AddressAnnouncement, KeyBinding, RevokeAnnouncement},
    channels::IChannels::{
        ChannelBalanceDecreased, ChannelBalanceIncreased, ChannelClosed, ChannelOpened,
        OutgoingChannelClosureInitiated, TicketRedeemed,
    },
};
use futures::{Stream, StreamExt, stream};
use serde_json::json;

use super::{
    EezClient,
    queries::check_safe_filter,
    reads::{At, Resolved, to_account},
    rpc::Log,
    unsupported,
};
use crate::{
    api::{Result, types::*, *},
    errors::ErrorKind,
};

/// Widest block range whose logs are fetched. A bigger gap is bridged with a new snapshot.
const MAX_LOG_RANGE: u64 = 1_000;

/// What the logs of a block range point at.
#[derive(Debug, Default)]
struct Touched {
    channels: BTreeSet<B256>,
    accounts: BTreeSet<Address>,
}

impl Touched {
    fn add(&mut self, log: &Log) {
        let Some(topic) = log.topics.first() else { return };
        if log.address == CHANNELS_ADDRESS {
            let channel_events = [
                ChannelOpened::SIGNATURE_HASH,
                ChannelBalanceIncreased::SIGNATURE_HASH,
                ChannelBalanceDecreased::SIGNATURE_HASH,
                OutgoingChannelClosureInitiated::SIGNATURE_HASH,
                ChannelClosed::SIGNATURE_HASH,
                TicketRedeemed::SIGNATURE_HASH,
            ];
            if channel_events.contains(topic) {
                self.channels.extend(log.topics.get(1));
            }
        } else if log.address == ANNOUNCEMENTS_ADDRESS {
            let node = if *topic == KeyBinding::SIGNATURE_HASH {
                KeyBinding::abi_decode_data(&log.data).map(|data| data.3)
            } else if *topic == AddressAnnouncement::SIGNATURE_HASH {
                AddressAnnouncement::abi_decode_data(&log.data).map(|data| data.0)
            } else if *topic == RevokeAnnouncement::SIGNATURE_HASH {
                RevokeAnnouncement::abi_decode_data(&log.data).map(|data| data.0)
            } else {
                return;
            };
            match node {
                Ok(node) => {
                    self.accounts.insert(node);
                }
                Err(error) => tracing::warn!(%error, "ignoring an announcement log that does not decode"),
            }
        }
    }
}

/// What a subscription emits.
trait Feed: Send + 'static {
    type Item: Send;

    fn snapshot(&self, at: &At<'_>) -> impl Future<Output = Result<Vec<Self::Item>>> + Send;

    fn changes(&self, at: &At<'_>, touched: Touched) -> impl Future<Output = Result<Vec<Self::Item>>> + Send;
}

impl At<'_> {
    async fn touched_channels(&self, ids: BTreeSet<B256>) -> Result<Vec<Resolved>> {
        let mut edges = Vec::with_capacity(ids.len());
        for id in ids {
            edges.extend(self.channel(id).await?);
        }
        self.resolve(edges, false).await
    }
}

struct Channels(ChannelSelector);

impl Feed for Channels {
    type Item = Channel;

    async fn snapshot(&self, at: &At<'_>) -> Result<Vec<Channel>> {
        Ok(at
            .select_channels(&self.0)
            .await?
            .into_iter()
            .map(|r| r.channel)
            .collect())
    }

    async fn changes(&self, at: &At<'_>, touched: Touched) -> Result<Vec<Channel>> {
        let matches = |resolved: &Resolved| {
            let channel = &resolved.channel;
            let is_key = |key_id: u32, value: i32| u32::try_from(value) == Ok(key_id);
            let filtered = match &self.0.filter {
                None => true,
                Some(ChannelFilter::ChannelId(id)) => channel.concrete_channel_id == hex::encode(id),
                Some(ChannelFilter::SourceKeyId(source)) => is_key(*source, channel.source),
                Some(ChannelFilter::DestinationKeyId(destination)) => is_key(*destination, channel.destination),
                Some(ChannelFilter::SourceAndDestinationKeyIds(source, destination)) => {
                    is_key(*source, channel.source) && is_key(*destination, channel.destination)
                }
            };
            filtered && self.0.status.is_none_or(|status| status == channel.status)
        };
        Ok(at
            .touched_channels(touched.channels)
            .await?
            .into_iter()
            .filter(matches)
            .map(|r| r.channel)
            .collect())
    }
}

struct Accounts(AccountSelector);

impl Feed for Accounts {
    type Item = Account;

    async fn snapshot(&self, at: &At<'_>) -> Result<Vec<Account>> {
        at.select_accounts(&self.0).await
    }

    async fn changes(&self, at: &At<'_>, touched: Touched) -> Result<Vec<Account>> {
        let mut accounts = Vec::new();
        for node in touched.accounts {
            let Some(account) = at.account(AccountQuery::ChainKey(node)).await? else {
                continue;
            };
            let matches = match &self.0 {
                AccountSelector::Any => true,
                AccountSelector::KeyId(key_id) => account.key_id == *key_id,
                AccountSelector::Address(address) => account.chain_key == Address::from(*address),
                AccountSelector::PacketKey(packet_key) => account.packet_key == B256::from(*packet_key),
            };
            if matches {
                accounts.push(to_account(account)?);
            }
        }
        Ok(accounts)
    }
}

struct Graph;

fn graph_entry(resolved: Resolved) -> Result<OpenedChannelsGraphEntry> {
    Ok(OpenedChannelsGraphEntry {
        channel: resolved.channel,
        source: to_account(resolved.source)?,
        destination: to_account(resolved.destination)?,
        cursor: None,
    })
}

impl Feed for Graph {
    type Item = OpenedChannelsGraphEntry;

    async fn snapshot(&self, at: &At<'_>) -> Result<Vec<OpenedChannelsGraphEntry>> {
        let mut edges = at.all_channels().await?;
        edges.retain(|edge| edge.data.status != eez_hopr_rpc::types::ChannelStatus::Closed);
        at.resolve(edges, true).await?.into_iter().map(graph_entry).collect()
    }

    async fn changes(&self, at: &At<'_>, touched: Touched) -> Result<Vec<OpenedChannelsGraphEntry>> {
        at.touched_channels(touched.channels)
            .await?
            .into_iter()
            .map(graph_entry)
            .collect()
    }
}

struct State<F: Feed> {
    client: EezClient,
    feed: F,
    /// The last block whose state was emitted.
    seen: Option<u64>,
    queue: VecDeque<F::Item>,
}

impl<F: Feed> State<F> {
    /// Fills the queue with what happened since the last call. `seen` only moves on success.
    async fn poll(&mut self) -> Result<()> {
        let head = self.client.head(self.client.cfg.block_tag).await?;
        let number: u64 = head.number.to();
        let items = match self.seen {
            Some(seen) if number <= seen => return Ok(()),
            Some(seen) if number - seen <= MAX_LOG_RANGE => {
                let filter = json!([{
                    "fromBlock": format!("{:#x}", seen + 1),
                    "toBlock": format!("{number:#x}"),
                    "address": [CHANNELS_ADDRESS, ANNOUNCEMENTS_ADDRESS],
                }]);
                let logs: Vec<Log> = self.client.rpc.call("eth_getLogs", filter).await?;
                let mut touched = Touched::default();
                logs.iter().for_each(|log| touched.add(log));
                if touched.channels.is_empty() && touched.accounts.is_empty() {
                    Vec::new()
                } else {
                    let at = self.client.pin_block(head).await?;
                    self.feed.changes(&at, touched).await?
                }
            }
            _ => {
                let at = self.client.pin_block(head).await?;
                self.feed.snapshot(&at).await?
            }
        };
        self.queue.extend(items);
        self.seen = Some(number);
        Ok(())
    }
}

/// Transport failures are retried silently. Everything else, a failed verification above all, is also yielded.
fn is_transient(kind: &ErrorKind) -> bool {
    matches!(kind, ErrorKind::Reqwest(_) | ErrorKind::NoData)
}

impl EezClient {
    fn follow<F: Feed + Sync>(&self, feed: F) -> impl Stream<Item = Result<F::Item>> + Send + 'static
    where
        F::Item: 'static,
    {
        let state = State {
            client: self.clone(),
            feed,
            seen: None,
            queue: VecDeque::new(),
        };
        stream::unfold((state, false), |(mut state, mut wait)| async move {
            loop {
                if let Some(item) = state.queue.pop_front() {
                    return Some((Ok(item), (state, wait)));
                }
                if wait {
                    tokio::time::sleep(state.client.cfg.poll_interval).await;
                }
                wait = true;
                if let Err(error) = state.poll().await {
                    if is_transient(error.kind()) {
                        tracing::warn!(%error, "subscription poll failed, retrying");
                    } else {
                        return Some((Err(error), (state, wait)));
                    }
                }
            }
        })
        .boxed()
    }
}

type Nothing<T> = stream::Empty<Result<T>>;

/// A stream that never yields: used where EEZ has no such registry, so callers that keep a
/// subscription open (hopr-chain-connector does for services) keep running.
type Never<T> = stream::Pending<Result<T>>;

impl BlokliSubscriptionClient for EezClient {
    fn subscribe_channels(&self, selector: ChannelSelector) -> Result<impl Stream<Item = Result<Channel>> + Send> {
        check_safe_filter(&selector)?;
        Ok(self.follow(Channels(selector)))
    }

    fn subscribe_accounts(&self, selector: AccountSelector) -> Result<impl Stream<Item = Result<Account>> + Send> {
        Ok(self.follow(Accounts(selector)))
    }

    fn subscribe_graph(&self) -> Result<impl Stream<Item = Result<OpenedChannelsGraphEntry>> + Send> {
        Ok(self.follow(Graph))
    }

    /// The parameters are constants of the configuration: they are emitted once.
    fn subscribe_ticket_params(&self) -> Result<impl Stream<Item = Result<TicketParameters>> + Send> {
        let client = self.clone();
        Ok(stream::once(async move { Ok(client.ticket_params().await) }).chain(stream::pending()))
    }

    /// Ready while the pinned block and its chain info can be read and verified. Emits on changes.
    fn subscribe_health(&self) -> Result<impl Stream<Item = Result<ReadinessState>> + Send> {
        let client = self.clone();
        Ok(stream::unfold(
            (client, None::<ReadinessState>),
            |(client, last)| async move {
                loop {
                    if last.is_some() {
                        tokio::time::sleep(client.cfg.poll_interval).await;
                    }
                    let healthy = client.query_health().await;
                    let state = match healthy {
                        Ok(_) => ReadinessState::Ready,
                        Err(error) => {
                            tracing::debug!(%error, "the node is not ready");
                            ReadinessState::NotReady
                        }
                    };
                    if last != Some(state) {
                        return Some((Ok(state), (client, Some(state))));
                    }
                }
            },
        ))
    }

    fn subscribe_safe_deployments(&self) -> Result<impl Stream<Item = Result<Safe>> + Send> {
        Err::<Nothing<Safe>, _>(unsupported("safe deployments"))
    }

    fn subscribe_services(&self, _: ServiceSelector) -> Result<impl Stream<Item = Result<ServiceUpdate>> + Send> {
        Ok::<Never<ServiceUpdate>, _>(stream::pending())
    }

    fn subscribe_service_types(
        &self,
        _: Option<ServiceTypeId>,
    ) -> Result<impl Stream<Item = Result<ServiceTypeUpdate>> + Send> {
        Ok::<Never<ServiceTypeUpdate>, _>(stream::pending())
    }

    fn subscribe_service_registry_config(
        &self,
    ) -> Result<impl Stream<Item = Result<ServiceRegistryConfig>> + Send + 'static> {
        Ok::<Never<ServiceRegistryConfig>, _>(stream::pending())
    }

    fn subscribe_safe_hopr_approval(
        &self,
        _: ChainAddress,
    ) -> Result<impl Stream<Item = Result<SafeHoprApproval>> + Send + 'static> {
        Err::<Nothing<SafeHoprApproval>, _>(unsupported("safe allowance"))
    }

    fn subscribe_track_transaction(&self, _: TxId) -> Result<impl Stream<Item = Result<Transaction>> + Send> {
        Err::<Nothing<Transaction>, _>(unsupported("transaction subscription, use track_transaction"))
    }

    fn subscribe_ticket_redeemed(
        &self,
        _: TicketSelector,
    ) -> Result<impl Stream<Item = Result<RedeemTicketDetails>> + Send> {
        Err::<Nothing<RedeemTicketDetails>, _>(unsupported("ticket redemption events"))
    }

    #[cfg(feature = "curvy")]
    fn subscribe_curvy_pending_notes(
        &self,
        _: Option<u64>,
    ) -> Result<impl Stream<Item = Result<CurvyPendingNote>> + Send> {
        Err::<Nothing<CurvyPendingNote>, _>(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    fn subscribe_curvy_committed_notes(
        &self,
        _: Option<u64>,
    ) -> Result<impl Stream<Item = Result<CurvyCommittedNote>> + Send> {
        Err::<Nothing<CurvyCommittedNote>, _>(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    fn subscribe_curvy_committed_nullifiers(
        &self,
        _: Option<u64>,
    ) -> Result<impl Stream<Item = Result<CurvyCommittedNullifier>> + Send> {
        Err::<Nothing<CurvyCommittedNullifier>, _>(unsupported("curvy"))
    }
}
