//! Backend for the `hopr_*` JSON-RPC API of an EEZ node.
//!
//! [`EezClient`] implements [`BlokliQueryClient`](crate::BlokliQueryClient),
//! [`BlokliSubscriptionClient`](crate::BlokliSubscriptionClient) and
//! [`BlokliTransactionClient`](crate::BlokliTransactionClient) against an L2 node on which HOPR channels, the HOPR
//! token and announcements are native state. There is no indexer. Operations without an equivalent return
//! [`ErrorKind::Unsupported`].
//!
//! # What is verified
//!
//! Every `hopr_*` answer carries EIP-1186 storage proofs, which are checked against the block hash that
//! [`TrustedHeads`] returns. An answer that fails the check is an [`ErrorKind::Verification`] error.
//!
//! Not proven, and therefore trusted from the node:
//!
//! - which block the configured [`BlockTag`] points at, so a node can serve old state;
//! - logs, which only tell subscriptions what to re-read, so a node can withhold updates;
//! - native balances, nonces, fee estimates and receipts.
//!
//! # Trust anchor
//!
//! The default [`TrustedHeads`] asks the same node for the block hash. **This is not trustless**: it only checks that
//! the answers are consistent with the header the node serves. Set
//! [`EezClient::with_trusted_heads`] to an independent source, such as a light client of the L1 that the L2 settles
//! on, to get a trustless client.
//!
//! # Differences from Blokli
//!
//! - Ticket price and minimum winning probability are constants of [`EezClientConfig`]: the oracles are not native yet.
//! - There are no Safes: safe addresses are `None`, the safe registry and other missing contracts are zero.
//! - Channels of a party without a key binding are left out, as [`Channel`](crate::types::Channel) identifies parties
//!   by key id.
//! - A [`TxId`](crate::TxId) is the transaction hash.
//! - Subscriptions poll, and the graph subscription sets no resume cursor.

mod queries;
mod reads;
mod rpc;
mod subscriptions;
mod transactions;

#[cfg(test)]
mod tests;

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;

use self::rpc::Rpc;
use crate::{
    api::Result,
    errors::{BlokliClientError, ErrorKind},
};

/// Block that state is read at.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BlockTag {
    /// The head of the node.
    Latest,
    /// On EEZ, the latest block settled on L1.
    #[default]
    Safe,
    /// The latest block finalized on L1.
    Finalized,
}

impl BlockTag {
    fn as_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::Safe => "safe",
            Self::Finalized => "finalized",
        }
    }
}

/// Source of the block hashes that proofs are verified against.
#[async_trait]
pub trait TrustedHeads: Send + Sync + std::fmt::Debug {
    /// Returns the trusted hash of the L2 block `number`.
    async fn trusted_hash(&self, number: u64) -> Result<[u8; 32]>;
}

/// Trusts the header that the node itself serves. **Not trustless**, see the [module documentation](self).
#[derive(Debug)]
struct NodeHeads(Rpc);

#[async_trait]
impl TrustedHeads for NodeHeads {
    async fn trusted_hash(&self, number: u64) -> Result<[u8; 32]> {
        Ok(self.0.block(&format!("{number:#x}")).await?.hash.0)
    }
}

/// Configuration of an [`EezClient`].
#[derive(Clone, Debug)]
pub struct EezClientConfig {
    /// HTTP JSON-RPC endpoint of the L2 node.
    pub rpc_url: url::Url,
    /// Expected chain id. It is not part of the state, so it cannot be proven.
    pub chain_id: u64,
    /// Network name reported in the chain info.
    pub network: String,
    /// Block that queries and subscriptions read.
    pub block_tag: BlockTag,
    /// Block tag that has to reach a transaction's block for it to be confirmed.
    pub confirmation_tag: BlockTag,
    /// Ticket price in wei, reported as is.
    pub ticket_price: u128,
    /// Minimum ticket winning probability, reported as is.
    pub min_ticket_winning_probability: f64,
    /// Expected L2 block time, reported in the chain info.
    pub expected_block_time: Duration,
    /// Finality depth reported in the chain info.
    pub finality: u32,
    /// How often subscriptions and transaction tracking ask for news.
    pub poll_interval: Duration,
    /// How long `submit_and_confirm_transaction` waits.
    pub confirmation_timeout: Duration,
    /// Timeout of one RPC request.
    pub request_timeout: Duration,
}

impl EezClientConfig {
    /// Configuration with default values for the node at `rpc_url` of the chain `chain_id`.
    pub fn new(rpc_url: url::Url, chain_id: u64) -> Self {
        Self {
            rpc_url,
            chain_id,
            network: "eez".to_owned(),
            block_tag: BlockTag::Safe,
            confirmation_tag: BlockTag::Safe,
            ticket_price: 10_u128.pow(16),
            min_ticket_winning_probability: 1.0,
            expected_block_time: Duration::from_secs(5),
            finality: 1,
            poll_interval: Duration::from_secs(1),
            confirmation_timeout: Duration::from_secs(120),
            request_timeout: Duration::from_secs(30),
        }
    }
}

/// Client of the `hopr_*` API of an EEZ node. Clones share the connection pool.
#[derive(Clone, Debug)]
pub struct EezClient {
    cfg: Arc<EezClientConfig>,
    rpc: Rpc,
    heads: Arc<dyn TrustedHeads>,
}

impl EezClient {
    /// Creates a client that trusts the headers of the node, which is **not trustless**.
    pub fn new(cfg: EezClientConfig) -> Result<Self> {
        let rpc = Rpc::new(cfg.rpc_url.clone(), cfg.request_timeout)?;
        Ok(Self {
            heads: Arc::new(NodeHeads(rpc.clone())),
            cfg: Arc::new(cfg),
            rpc,
        })
    }

    /// Replaces the source of trusted block hashes.
    #[must_use]
    pub fn with_trusted_heads(mut self, heads: Arc<dyn TrustedHeads>) -> Self {
        self.heads = heads;
        self
    }

    /// Returns the configuration.
    pub fn config(&self) -> &EezClientConfig {
        &self.cfg
    }
}

fn unsupported(operation: &'static str) -> BlokliClientError {
    ErrorKind::Unsupported(operation).into()
}
