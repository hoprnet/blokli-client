//! `hopr_*` reads at one block, verified against its trusted hash and mapped to the client types.

use std::collections::{HashMap, hash_map::Entry};

use alloy_primitives::{Address, B256, U256};
use eez_hopr_rpc::{
    types::{self, AccountQuery, AccountResponse, ChannelData, ChannelItem, ChannelStatus, Direction, List, Proofs},
    verify::{
        Trusted, verify_account, verify_account_list, verify_all_channels, verify_balance, verify_chain_info,
        verify_channel_between, verify_channel_list, verify_slots,
    },
};
use eez_native::{ANNOUNCEMENTS_ADDRESS, CHANNELS_ADDRESS, announcements, channels};
use hopr_types::primitive::prelude::{HoprBalance, IntoEndian};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::{BlockTag, EezClient, rpc::Block};
use crate::{
    api::{Result, types::*},
    errors::ErrorKind,
};

/// Entries asked for per list request, the most the node serves.
const PAGE: u64 = 100;

/// A wei amount in the string form Blokli uses.
pub(super) fn hopr_amount(wei: U256) -> TokenValueString {
    TokenValueString(HoprBalance::from_be_bytes(wei.to_be_bytes::<32>()).to_string())
}

pub(super) fn date_time(unix_seconds: u64) -> Result<DateTime> {
    let formatted = i64::try_from(unix_seconds)
        .ok()
        .and_then(|seconds| OffsetDateTime::from_unix_timestamp(seconds).ok())
        .and_then(|time| time.format(&Rfc3339).ok())
        .ok_or(ErrorKind::ParseError)?;
    Ok(DateTime(formatted))
}

fn int(value: u32) -> Result<i32> {
    i32::try_from(value).map_err(|_| ErrorKind::ParseError.into())
}

pub(super) fn to_account(account: types::Account) -> Result<Account> {
    Ok(Account {
        chain_key: format!("0x{}", hex::encode(account.chain_key)),
        keyid: int(account.key_id)?,
        multi_addresses: account.multiaddr.into_iter().collect(),
        packet_key: hex::encode(account.packet_key),
        safe_address: None,
    })
}

/// A channel with its parties, before the parties are resolved to key ids.
#[derive(Clone, Copy, Debug)]
pub(super) struct Edge {
    pub id: B256,
    pub source: Address,
    pub destination: Address,
    pub data: ChannelData,
}

impl From<ChannelItem> for Edge {
    fn from(item: ChannelItem) -> Self {
        Self {
            id: item.channel_id,
            source: item.source,
            destination: item.destination,
            data: item.data,
        }
    }
}

fn to_channel(edge: &Edge, source: &types::Account, destination: &types::Account) -> Result<Channel> {
    let status = match edge.data.status {
        ChannelStatus::Closed => crate::api::types::ChannelStatus::Closed,
        ChannelStatus::Open => crate::api::types::ChannelStatus::Open,
        ChannelStatus::PendingToClose => crate::api::types::ChannelStatus::PendingToClose,
    };
    Ok(Channel {
        balance: hopr_amount(edge.data.balance),
        closure_time: (edge.data.closure_time != 0)
            .then(|| date_time(edge.data.closure_time.into()))
            .transpose()?,
        concrete_channel_id: hex::encode(edge.id),
        destination: int(destination.key_id)?,
        epoch: int(edge.data.epoch)?,
        source: int(source.key_id)?,
        status,
        ticket_index: Uint64(edge.data.ticket_index.to_string()),
    })
}

/// A channel together with the accounts of its parties.
pub(super) struct Resolved {
    pub channel: Channel,
    pub source: types::Account,
    pub destination: types::Account,
}

/// The state of one block.
pub(super) struct At<'a> {
    client: &'a EezClient,
    pub block: Block,
    trusted: B256,
}

impl EezClient {
    pub(super) async fn head(&self, tag: BlockTag) -> Result<Block> {
        self.rpc.block(tag.as_str()).await
    }

    /// Pins the block that the configured tag points at now.
    pub(super) async fn pin(&self) -> Result<At<'_>> {
        let block = self.head(self.cfg.block_tag).await?;
        self.pin_block(block).await
    }

    pub(super) async fn pin_block(&self, block: Block) -> Result<At<'_>> {
        let trusted = B256::from(self.heads.trusted_hash(block.number.to()).await?);
        Ok(At {
            client: self,
            block,
            trusted,
        })
    }
}

impl At<'_> {
    fn trusted(&self) -> Trusted<'_> {
        Trusted::Hash(self.trusted)
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, mut params: Vec<Value>) -> Result<T> {
        params.push(json!(format!("{:#x}", self.block.number)));
        self.client.rpc.call(method, Value::Array(params)).await
    }

    pub async fn chain_info(&self) -> Result<types::ChainInfo> {
        let info: types::ChainInfo = self.call("hopr_chainInfo", vec![]).await?;
        verify_chain_info(&info, self.trusted(), self.client.cfg.chain_id).map_err(ErrorKind::from)?;
        Ok(info)
    }

    pub async fn balance(&self, address: Address) -> Result<U256> {
        let balance: types::Balance = self.call("hopr_getBalance", vec![json!(address)]).await?;
        verify_balance(&balance, self.trusted(), address).map_err(ErrorKind::from)?;
        Ok(balance.balance)
    }

    async fn slots(&self, address: Address, slots: &[B256]) -> Result<Vec<U256>> {
        let proofs: Proofs = self.call("hopr_getProofs", vec![json!(address), json!(slots)]).await?;
        Ok(verify_slots(&proofs, self.trusted(), address, slots).map_err(ErrorKind::from)?)
    }

    pub async fn account(&self, query: AccountQuery) -> Result<Option<types::Account>> {
        let param = match query {
            AccountQuery::ChainKey(chain_key) => json!(chain_key),
            AccountQuery::KeyId(key_id) => json!(key_id),
        };
        let response: AccountResponse = self.call("hopr_getAccount", vec![param]).await?;
        verify_account(&response, self.trusted(), query).map_err(ErrorKind::from)?;
        Ok(response.account)
    }

    /// The account bound to a packet key. The key id is read from a proven slot first.
    pub async fn account_by_packet_key(&self, packet_key: B256) -> Result<Option<types::Account>> {
        let slot = B256::from(announcements::offchain_key_id_slot(packet_key));
        // Stored plus one, so that zero means unbound.
        let next = self.slots(ANNOUNCEMENTS_ADDRESS, &[slot]).await?;
        match next.first() {
            Some(next) if !next.is_zero() => {
                let key_id = u32::try_from(*next - U256::from(1)).map_err(|_| ErrorKind::ParseError)?;
                self.account(AccountQuery::KeyId(key_id)).await
            }
            _ => Ok(None),
        }
    }

    pub async fn account_count(&self) -> Result<u64> {
        let list: List<types::Account> = self.call("hopr_listAccounts", vec![json!(0), json!(0)]).await?;
        verify_account_list(&list, self.trusted(), 0, 0).map_err(ErrorKind::from)?;
        Ok(list.total)
    }

    pub async fn accounts(&self) -> Result<Vec<types::Account>> {
        let mut all = Vec::new();
        let mut from = 0;
        loop {
            let list: List<types::Account> = self.call("hopr_listAccounts", vec![json!(from), json!(PAGE)]).await?;
            verify_account_list(&list, self.trusted(), from, PAGE).map_err(ErrorKind::from)?;
            all.extend(list.items);
            from += PAGE;
            if from >= list.total {
                return Ok(all);
            }
        }
    }

    pub async fn all_channels(&self) -> Result<Vec<Edge>> {
        let mut all = Vec::new();
        let mut from = 0;
        loop {
            let list: List<ChannelItem> = self
                .call("hopr_listAllChannels", vec![json!(from), json!(PAGE)])
                .await?;
            verify_all_channels(&list, self.trusted(), from, PAGE).map_err(ErrorKind::from)?;
            all.extend(list.items.into_iter().map(Edge::from));
            from += PAGE;
            if from >= list.total {
                return Ok(all);
            }
        }
    }

    pub async fn node_channels(&self, node: Address, direction: Direction) -> Result<Vec<Edge>> {
        let mut all = Vec::new();
        let mut from = 0;
        loop {
            let params = vec![json!(node), json!(direction), json!(from), json!(PAGE)];
            let list: List<ChannelItem> = self.call("hopr_listChannels", params).await?;
            verify_channel_list(&list, self.trusted(), node, direction, from, PAGE).map_err(ErrorKind::from)?;
            all.extend(list.items.into_iter().map(Edge::from));
            from += PAGE;
            if from >= list.total {
                return Ok(all);
            }
        }
    }

    pub async fn channel_between(&self, source: Address, destination: Address) -> Result<Option<Edge>> {
        let channel: types::Channel = self
            .call("hopr_getChannelBetween", vec![json!(source), json!(destination)])
            .await?;
        verify_channel_between(&channel, self.trusted(), source, destination).map_err(ErrorKind::from)?;
        // A channel that was never opened has epoch zero.
        Ok((channel.data.epoch != 0).then_some(Edge {
            id: channel.channel_id,
            source,
            destination,
            data: channel.data,
        }))
    }

    /// A channel by id. `hopr_getChannel` does not name the parties, so their slots are proven instead.
    pub async fn channel(&self, id: B256) -> Result<Option<Edge>> {
        let slots = [
            B256::from(channels::channel_source_slot(id)),
            B256::from(channels::channel_destination_slot(id)),
            B256::from(channels::channel_slot(id)),
        ];
        let [source, destination, word] = self
            .slots(CHANNELS_ADDRESS, &slots)
            .await?
            .try_into()
            .map_err(|_| ErrorKind::ParseError)?;
        Ok((!source.is_zero()).then(|| Edge {
            id,
            source: Address::from_word(source.into()),
            destination: Address::from_word(destination.into()),
            data: ChannelData::unpack(word),
        }))
    }

    /// Resolves the parties of `edges`. With `bulk`, all accounts are listed once instead of asked one by one.
    pub async fn resolve(&self, edges: Vec<Edge>, bulk: bool) -> Result<Vec<Resolved>> {
        let mut accounts: HashMap<Address, Option<types::Account>> = HashMap::new();
        if bulk && !edges.is_empty() {
            // Listed by ascending key id, so the latest binding of a chain key wins.
            for account in self.accounts().await? {
                accounts.insert(account.chain_key, Some(account));
            }
        }

        let mut resolved = Vec::with_capacity(edges.len());
        for edge in edges {
            for party in [edge.source, edge.destination] {
                if let Entry::Vacant(entry) = accounts.entry(party) {
                    entry.insert(self.account(AccountQuery::ChainKey(party)).await?);
                }
            }
            let (Some(Some(source)), Some(Some(destination))) =
                (accounts.get(&edge.source), accounts.get(&edge.destination))
            else {
                tracing::warn!(
                    channel_id = %edge.id,
                    "leaving out a channel of a party without a key binding"
                );
                continue;
            };
            resolved.push(Resolved {
                channel: to_channel(&edge, source, destination)?,
                source: source.clone(),
                destination: destination.clone(),
            });
        }
        Ok(resolved)
    }
}
