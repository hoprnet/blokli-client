//! Rust client for the Blokli GraphQL API and transaction endpoints.
//!
//! `blokli-client` provides a typed, async interface to a Blokli service. It wraps Blokli's GraphQL API with
//! ergonomic Rust traits for:
//!
//! - querying accounts, balances, channels, safes, ticket statistics, chain metadata, and transaction state;
//! - subscribing to server-sent event streams for accounts, channels, health, graph changes, safe deployments, ticket
//!   redemptions, and tracked transactions;
//! - submitting signed transactions and optionally waiting for tracking or confirmation.
//!
//! The main entry point is [`BlokliClient`]. Most operations are trait methods, so bring the trait for the operation
//! family into scope:
//!
//! - [`BlokliQueryClient`] for one-shot GraphQL queries;
//! - [`BlokliSubscriptionClient`] for streaming subscriptions;
//! - [`BlokliTransactionClient`] for signed transaction submission and tracking.
//!
//! # API concepts
//!
//! A [`BlokliClient`] is configured with the Blokli service base URL, not the GraphQL endpoint itself. For example,
//! `https://blokli.example.org` becomes `https://blokli.example.org/graphql` for GraphQL requests and SSE
//! subscriptions.
//!
//! Queries and subscriptions use typed selectors instead of generic filter maps. Address-like values such as
//! [`ChainAddress`], [`ChannelId`], [`PacketKey`], and [`TxReceipt`] are byte arrays at the public boundary and are
//! encoded as hex strings for GraphQL. Blokli-specific identifiers such as [`KeyId`] and [`TxId`] are kept distinct:
//! a [`TxId`] is a Blokli tracking id, while a [`TxReceipt`] is the on-chain transaction hash returned by submission
//! endpoints.
//!
//! Subscriptions use GraphQL over server-sent events. They reconnect automatically and can report their health
//! separately from their data. Transaction helpers operate on already-signed raw transaction
//! bytes; this crate does not sign transactions.
//!
//! # Quick start
//!
//! Create a client with a Blokli base URL. The client derives the GraphQL endpoint by appending `/graphql` to that
//! base URL.
//!
//! ```no_run
//! use blokli_client::{BlokliClient, BlokliClientConfig, BlokliQueryClient};
//!
//! async fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = BlokliClient::new("https://blokli.example.org".parse()?, BlokliClientConfig::default());
//!
//!     let version = client.query_version().await?;
//!     let chain = client.query_chain_info().await?;
//!
//!     println!("Blokli {version} indexes chain {}", chain.chain_id);
//!     Ok(())
//! }
//! ```
//!
//! # Querying
//!
//! Selectors are strongly typed. For example, channel queries use [`ChannelSelector`] plus an optional
//! [`ChannelFilter`] and status.
//!
//! ```no_run
//! use blokli_client::{BlokliClient, BlokliClientConfig, BlokliQueryClient, ChannelFilter, ChannelSelector};
//!
//! async fn example(source: u32) -> Result<(), Box<dyn std::error::Error>> {
//!     let client = BlokliClient::new("https://blokli.example.org".parse()?, BlokliClientConfig::default());
//!     let selector = ChannelSelector {
//!         filter: Some(ChannelFilter::SourceKeyId(source)),
//!         ..Default::default()
//!     };
//!
//!     let channels = client.query_channels(selector).await?;
//!     println!("{} channels found", channels.channels.len());
//!     Ok(())
//! }
//! ```
//!
//! # Subscriptions
//!
//! Subscription methods return [`futures::Stream`] values using Blokli's SSE endpoint.
//!
//! - **Retries:** the client retries lost connections, timeouts, and invalid events with no limit. The stream does not
//!   return these errors.
//! - **Rejections:** if Blokli returns HTTP 4xx or GraphQL errors without data, the stream returns the error once. The
//!   client keeps retrying at the slower interval set by
//!   [`stream_reconnect_timeout`](BlokliClientConfig::stream_reconnect_timeout).
//! - **Repeated items:** Blokli sends no event IDs and sends its current snapshot after each reconnect. The stream can
//!   return the same items again. Handle them safely, for example by updating existing records by key.
//!
//! The long-running subscriptions of one client share a single SSE connection. The client combines them into one
//! GraphQL document with an aliased root field per subscription and routes every incoming payload back to the stream
//! that requested it. [`subscribe_health`](BlokliSubscriptionClient::subscribe_health) and transaction tracking each
//! open a connection of their own instead. Consequences worth knowing:
//!
//! - Subscriptions require a Tokio runtime: the client reads the shared connection in a Tokio task.
//! - A subscription registers when its stream is first polled. Subscriptions that are polled together, for example with
//!   [`futures::join!`](futures::join) or by separate tasks started at the same time, share one connection. A
//!   subscription created later joins the existing connection by reconnecting with the extended document, which replays
//!   the initial state of subscriptions that emit one and can miss events while the connection is re-established.
//! - Dropping the last subscription closes the connection. Dropping one of several subscriptions keeps the others on
//!   the same connection.
//! - A subscription that Blokli rejects moves to a connection of its own and retries there, so the others are not
//!   reconnected each time it retries.
//! - A stream that is not read fast enough loses updates instead of stalling the other streams. Its health reports
//!   [`Lagged`](SubscriptionProblem::Lagged), and once the stream has caught up it moves to a connection of its own,
//!   which replays its current state without reconnecting the other subscriptions.
//! - A connection of its own waits for its stream to be read instead of dropping updates, so a replay larger than the
//!   stream's buffer still arrives in full. Subscriptions that moved to a connection of their own stay there. A stream
//!   that is kept but no longer read therefore holds its connection open without reading it; drop the stream to close
//!   the connection.
//!
//! ```no_run
//! use blokli_client::{AccountSelector, BlokliClient, BlokliClientConfig, BlokliSubscriptionClient};
//! use futures::TryStreamExt;
//!
//! async fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = BlokliClient::new("https://blokli.example.org".parse()?, BlokliClientConfig::default());
//!     let mut accounts = Box::pin(client.subscribe_accounts(AccountSelector::Any)?);
//!
//!     while let Some(account) = accounts.try_next().await? {
//!         println!("account key id: {}", account.keyid);
//!     }
//!
//!     Ok(())
//! }
//! ```
//!
//! # Subscription health
//!
//! Each `subscribe_*` method has a `subscribe_*_with_health` version that also returns a [`SubscriptionHealthHandle`].
//! The handle reports that subscription's status. See [`health`] for details.
//!
//! ```no_run
//! use blokli_client::{
//!     AccountSelector, BlokliClient, BlokliClientConfig, BlokliSubscriptionClient, SubscriptionStatus,
//! };
//! use futures::TryStreamExt;
//!
//! async fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = BlokliClient::new("https://blokli.example.org".parse()?, BlokliClientConfig::default());
//!     let (accounts, health) = client.subscribe_accounts_with_health(AccountSelector::Any)?;
//!     let mut accounts = Box::pin(accounts);
//!
//!     while let Some(account) = accounts.try_next().await? {
//!         println!("account key id: {}", account.keyid);
//!
//!         // You can also check health from a separate task, such as a timer.
//!         if let SubscriptionStatus::Recovered { outage } = health.get().status {
//!             println!("{} recovered after {outage:?}", health.subscription());
//!         }
//!     }
//!
//!     Ok(())
//! }
//! ```
//!
//! # Transactions
//!
//! Transaction methods expect already-signed raw transactions. `submit_transaction` returns immediately after
//! submission, `submit_and_track_transaction` returns a Blokli tracking id, and `submit_and_confirm_transaction`
//! waits for the requested number of confirmations.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use blokli_client::{BlokliClient, BlokliClientConfig, BlokliTransactionClient, TransactionTrackingOutcome};
//!
//! async fn example(signed_transaction: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
//!     let client = BlokliClient::new("https://blokli.example.org".parse()?, BlokliClientConfig::default());
//!
//!     let tx_id = client.submit_and_track_transaction(signed_transaction).await?;
//!     match client.track_transaction(tx_id, Duration::from_secs(120)).await? {
//!         TransactionTrackingOutcome::Confirmed(transaction) => {
//!             println!("transaction status: {:?}", transaction.status);
//!         }
//!         TransactionTrackingOutcome::StatusUnknown { tx_id } => {
//!             println!("transaction outcome is not known yet; resume tracking {tx_id}");
//!         }
//!     }
//!     Ok(())
//! }
//! ```
//!
//! # Public API layout
//!
//! Common selectors, traits, and address aliases are re-exported at the crate root. The versioned API remains available
//! under [`api::v1`], and GraphQL response models are grouped under [`types`].
//!
//! # EEZ backend
//!
//! With the `eez` feature, `eez::EezClient` implements the same traits against an EEZ node instead of a Blokli server.
//!
//! # Errors
//!
//! Fallible operations return [`BlokliClientError`]. Use [`BlokliClientError::kind`] when matching on stable client
//! error categories such as invalid input, GraphQL errors, timeouts, or transaction tracking failures.
//!
//! # DNS override
//!
//! By default, [`BlokliClient`] uses the system DNS resolver through `reqwest`. Callers that need to keep Blokli
//! communication working while DNS is unreliable can configure [`BlokliClientConfig::dns_override`] to pin the Blokli
//! URL hostname to a fixed IP address.
//!
//! The request hostname is not rewritten. For example, a client configured with `https://blokli.example.org` and a DNS
//! override still sends requests for `blokli.example.org`, preserving TLS SNI and certificate validation while
//! bypassing system DNS for that hostname. When [`BlokliDnsOverride::port`] is set, it becomes the request port;
//! otherwise the original URL port or scheme default is used.
//!
//! ```no_run
//! use std::net::IpAddr;
//!
//! use blokli_client::{BlokliClient, BlokliClientConfig, BlokliDnsOverride};
//!
//! let client = BlokliClient::new(
//!     "https://blokli.example.org".parse()?,
//!     BlokliClientConfig {
//!         dns_override: Some(BlokliDnsOverride {
//!             ip: IpAddr::from([203, 0, 113, 10]),
//!             port: None,
//!         }),
//!         ..Default::default()
//!     },
//! );
//! # let _ = client;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Leave `dns_override` as `None` to use normal system DNS resolution.
/// Current Blokli client API.
pub mod api;
mod client;
/// Backend for the `hopr_*` JSON-RPC API of an EEZ node.
#[cfg(feature = "eez")]
pub mod eez;
/// Errors returned by the Blokli client.
pub mod errors;
pub mod health;

/// Version of the `blokli-client` crate.
pub const CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");

pub use api::{
    AccountSelector, BlokliQueryClient, BlokliSubscriptionClient, BlokliTransactionClient, ChainAddress, ChannelFilter,
    ChannelId, ChannelSelector, KeyId, ModulePredictionInput, PacketKey, RedeemedStatsSelector, SafeSelector,
    ServiceSelector, ServiceTypeId, TicketSelector, TransactionTrackingOutcome, TxId, TxReceipt, types,
};
pub use client::{BlokliClient, BlokliClientConfig, BlokliDnsOverride, ReqwestTransport};
#[cfg(feature = "testing")]
pub use client::{
    BlokliTestClient, BlokliTestState, BlokliTestStateMutator, BlokliTestStateSnapshot, GraphQlQueries,
    NopStateMutator, SimulatedPolicyOutcome,
};
pub use errors::{BlokliClientError, ErrorKind, HoprRefusalReason, RefusalCode, TrackingErrorKind};
pub use health::{
    SubscriptionEnd, SubscriptionHealth, SubscriptionHealthHandle, SubscriptionId, SubscriptionProblem,
    SubscriptionStatus,
};

#[cfg(feature = "testing")]
pub mod internal {
    pub use super::api::internal::*;
}

#[doc(hidden)]
pub mod exports {
    pub use url::Url;
    #[cfg(feature = "testing")]
    pub use {
        cynic::{Operation, StreamingOperation},
        indexmap::{IndexMap, map::Entry},
    };
}
