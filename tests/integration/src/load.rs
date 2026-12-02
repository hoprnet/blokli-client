//! Load harness: simulated nodes drive real transactions against a Blokli stack while observer clients hold
//! subscriptions, and the delay between each transaction and the matching subscription event is recorded.
//!
//! Subscription payloads (`Channel`, `Account`, `Safe`) carry neither the transaction hash nor a block number, so an
//! event is matched to its transaction by event identity:
//! - safe deployment: the owner chain key,
//! - account announcement: the account chain key,
//! - channel update: the concrete channel id together with the channel status.
//!
//! The latency of an event is the time between just before the transaction is handed to Blokli and the moment the
//! observer receives the matching event. It therefore includes signing, block inclusion, indexing and delivery.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    fmt::Display,
    path::{Path, PathBuf},
    pin::pin,
    process::Command,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use blokli_client::{
    BlokliClient, BlokliClientConfig, SubscriptionHealthHandle,
    api::{
        AccountSelector, BlokliQueryClient, BlokliSubscriptionClient, ChannelSelector, SafeSelector,
        types::ChannelStatus,
    },
};
use futures::{Stream, StreamExt};
use hex::ToHex;
use hopr_types::{crypto::types::Hash, internal::channels::generate_channel_id};
use rand::RngExt;
use serde::Serialize;
use tokio::{sync::watch, task::JoinHandle};
use tracing::{info, warn};

use crate::{anvil::AnvilAccount, constants::parsed_safe_balance, fixtures::IntegrationFixture};

const ENV_NODES: &str = "LOAD_NODES";
const ENV_OBSERVERS: &str = "LOAD_OBSERVERS";
const ENV_SUBS_PER_CLIENT: &str = "LOAD_SUBS_PER_CLIENT";
const ENV_SPREAD_SECS: &str = "LOAD_SPREAD_SECS";
const ENV_STEP_DELAY_SECS: &str = "LOAD_STEP_DELAY_SECS";
const ENV_DRAIN_SECS: &str = "LOAD_DRAIN_SECS";
const ENV_READY_TIMEOUT_SECS: &str = "LOAD_READY_TIMEOUT_SECS";
const ENV_READY_GRACE_SECS: &str = "LOAD_READY_GRACE_SECS";
const ENV_PEER_WAIT_MARGIN_SECS: &str = "LOAD_PEER_WAIT_MARGIN_SECS";
const ENV_RESULT_PATH: &str = "LOAD_RESULT_PATH";
const ENV_CLIENT_COMMIT: &str = "LOAD_CLIENT_COMMIT";

const DEFAULT_RESULT_PATH: &str = "load-result.json";
/// How long finalizing a closure is retried while the notice period has not elapsed.
const FINALIZE_TIMEOUT: Duration = Duration::from_secs(60);
const FINALIZE_RETRY_INTERVAL: Duration = Duration::from_millis(500);
/// Upper bound of one finalize attempt, so a hung confirmation does not stall the node.
const FINALIZE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default peer wait margin: a fixed part plus a part that grows with the number of nodes, because a large run
/// queues more transactions per block.
const PEER_WAIT_BASE_SECS: u64 = 60;
const PEER_WAIT_PER_NODE_SECS: u64 = 3;
const READY_POLL_INTERVAL: Duration = Duration::from_millis(200);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Kinds of subscription an observer can hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionKind {
    Channels,
    Accounts,
    SafeDeployments,
}

impl SubscriptionKind {
    pub const ALL: [SubscriptionKind; 3] = [Self::Channels, Self::Accounts, Self::SafeDeployments];
}

/// Parameters of one load run.
#[derive(Clone, Debug, Serialize)]
pub struct LoadParams {
    /// Simulated nodes, each running the full lifecycle once.
    pub nodes: usize,
    /// Observer clients, each one a separate `BlokliClient` (one merged SSE connection).
    pub observers: usize,
    /// Subscriptions merged on each observer client (at most the number of [`SubscriptionKind`]s).
    pub subs_per_client: usize,
    /// Nodes start at a random offset within this window, in seconds.
    pub spread_secs: u64,
    /// Upper bound of the random pause between two actions of one node, in seconds.
    pub step_delay_secs: u64,
    /// How long to wait for missing events after the last node finished, in seconds.
    pub drain_secs: u64,
    /// How long to wait for every observer subscription to connect before the nodes start, in seconds.
    pub ready_timeout_secs: u64,
    /// Extra wait after every subscription reports a connection, in seconds (see [`Observer::is_ready`]).
    pub ready_grace_secs: u64,
    /// Slack on top of the schedule when a node waits for its peer to announce, in seconds.
    pub peer_wait_margin_secs: u64,
}

impl LoadParams {
    pub fn from_env() -> Result<Self> {
        let nodes: usize = env_or(ENV_NODES, 50)?;
        let params = Self {
            nodes,
            observers: env_or(ENV_OBSERVERS, 5)?,
            subs_per_client: env_or(ENV_SUBS_PER_CLIENT, 2)?,
            spread_secs: env_or(ENV_SPREAD_SECS, 30)?,
            step_delay_secs: env_or(ENV_STEP_DELAY_SECS, 5)?,
            drain_secs: env_or(ENV_DRAIN_SECS, 60)?,
            ready_timeout_secs: env_or(ENV_READY_TIMEOUT_SECS, 30)?,
            ready_grace_secs: env_or(ENV_READY_GRACE_SECS, 3)?,
            peer_wait_margin_secs: env_or(ENV_PEER_WAIT_MARGIN_SECS, default_peer_wait_margin_secs(nodes))?,
        };
        params.validate()?;
        Ok(params)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.nodes >= 2,
            "{ENV_NODES} must be at least 2 so that nodes can open channels"
        );
        ensure!(self.observers >= 1, "{ENV_OBSERVERS} must be at least 1");
        ensure!(
            (1..=SubscriptionKind::ALL.len()).contains(&self.subs_per_client),
            "{ENV_SUBS_PER_CLIENT} must be between 1 and {}",
            SubscriptionKind::ALL.len()
        );
        Ok(())
    }
}

/// Default margin of the peer wait for a run with `nodes` nodes.
pub fn default_peer_wait_margin_secs(nodes: usize) -> u64 {
    PEER_WAIT_BASE_SECS.saturating_add(PEER_WAIT_PER_NODE_SECS.saturating_mul(nodes as u64))
}

fn env_or<T: FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(value) => value
            .parse()
            .with_context(|| format!("{name} has an invalid value: {value:?}")),
        Err(_) => Ok(default),
    }
}

/// Subscription kinds held by observer `index`: consecutive kinds starting at an offset that rotates with the index so
/// that every kind is covered when there are several observers.
pub fn observer_kinds(index: usize, subs_per_client: usize) -> Vec<SubscriptionKind> {
    (0..subs_per_client.min(SubscriptionKind::ALL.len()))
        .map(|slot| SubscriptionKind::ALL[(index + slot) % SubscriptionKind::ALL.len()])
        .collect()
}

fn normalize(value: &str) -> String {
    value.trim_start_matches("0x").to_lowercase()
}

/// Event identity of a safe deployment.
pub fn safe_key(chain_key: &str) -> String {
    format!("safe:{}", normalize(chain_key))
}

/// Event identity of an account announcement.
pub fn account_key(chain_key: &str) -> String {
    format!("account:{}", normalize(chain_key))
}

/// Event identity of a channel update, or `None` for a status this client does not know.
pub fn channel_key(channel_id: &str, status: &ChannelStatus) -> Option<String> {
    let status = match status {
        ChannelStatus::Open => "open",
        ChannelStatus::PendingToClose => "pending_to_close",
        ChannelStatus::Closed => "closed",
        _ => return None,
    };
    Some(format!("channel:{}:{status}", normalize(channel_id)))
}

/// An event a node caused and observers are expected to receive.
#[derive(Clone, Debug)]
pub struct ExpectedEvent {
    pub key: String,
    pub kind: SubscriptionKind,
    /// Hash of the transaction, when the helper that sent it returned one.
    pub tx_hash: Option<String>,
    /// Taken just before the transaction was submitted.
    pub sent_at: Instant,
}

/// Arrival times per event key as seen by one observer.
pub type Arrivals = HashMap<String, Vec<Instant>>;

/// Latency of an event: time from submission to the first arrival that is not earlier than the submission. Arrivals
/// before the submission belong to an earlier state of the same entity (for example a replayed update).
pub fn match_latency(sent_at: Instant, arrivals: &[Instant]) -> Option<Duration> {
    arrivals
        .iter()
        .filter(|arrival| **arrival >= sent_at)
        .min()
        .map(|arrival| arrival.duration_since(sent_at))
}

/// Nearest-rank percentile of an ascending-sorted slice. `percentile` is in `0.0..=100.0`.
pub fn percentile(sorted: &[Duration], percentile: f64) -> Option<Duration> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((percentile / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted.get(rank.clamp(1, sorted.len()) - 1).copied()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct LatencyStats {
    pub count: usize,
    pub min_ms: Option<f64>,
    pub mean_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub p99_ms: Option<f64>,
    pub max_ms: Option<f64>,
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

impl LatencyStats {
    pub fn from_samples(mut samples: Vec<Duration>) -> Self {
        samples.sort();
        let count = samples.len();
        let mean_ms = (count > 0).then(|| samples.iter().map(|d| millis(*d)).sum::<f64>() / count as f64);
        Self {
            count,
            min_ms: samples.first().copied().map(millis),
            mean_ms,
            p50_ms: percentile(&samples, 50.0).map(millis),
            p95_ms: percentile(&samples, 95.0).map(millis),
            p99_ms: percentile(&samples, 99.0).map(millis),
            max_ms: samples.last().copied().map(millis),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct EventCounts {
    pub expected: usize,
    pub received: usize,
    pub missing: usize,
}

/// Result of matching every expected event against what each observer received.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct EventReport {
    pub totals: EventCounts,
    pub per_kind: BTreeMap<SubscriptionKind, EventCounts>,
    pub latency: LatencyStats,
}

/// Matches `expected` events against the arrivals of each observer. An observer only owes the events of the kinds it
/// subscribed to.
pub fn build_event_report(expected: &[ExpectedEvent], observers: &[(Vec<SubscriptionKind>, Arrivals)]) -> EventReport {
    let mut report = EventReport::default();
    let mut samples = Vec::new();

    for (kinds, arrivals) in observers {
        for event in expected.iter().filter(|event| kinds.contains(&event.kind)) {
            let counts = report.per_kind.entry(event.kind).or_default();
            counts.expected += 1;
            report.totals.expected += 1;

            match arrivals
                .get(&event.key)
                .and_then(|times| match_latency(event.sent_at, times))
            {
                Some(latency) => {
                    counts.received += 1;
                    report.totals.received += 1;
                    samples.push(latency);
                }
                None => {
                    counts.missing += 1;
                    report.totals.missing += 1;
                }
            }
        }
    }

    report.latency = LatencyStats::from_samples(samples);
    report
}

#[derive(Clone, Debug, Serialize)]
pub struct RunEnvironment {
    pub blokli_image: String,
    pub client_commit: String,
    /// Accounts the stack really has (deployer included).
    pub anvil_accounts: usize,
    /// Block time requested through `ANVIL_BLOCK_TIME`; `None` when the stack was not started from this
    /// configuration (external stack or explicit URLs), so the real value is unknown.
    pub anvil_block_time_secs: Option<String>,
}

/// Health of one observer client over the run.
#[derive(Clone, Debug, Serialize)]
pub struct ObserverReport {
    pub kinds: Vec<SubscriptionKind>,
    /// Errors yielded by the subscription streams.
    pub stream_errors: u64,
    /// Streams that ended. They are not re-opened by the harness.
    pub stream_ends: u64,
    /// Subscriptions that could not be created.
    pub open_failures: u64,
    /// Connections the server accepted across this observer's subscriptions (one each when nothing reconnected).
    pub connections: u64,
    /// Sum of the failure counters of the subscriptions at the end of the run.
    pub health_failures: u64,
}

impl ObserverReport {
    /// The observer lost a subscription for good: a stream ended or could not be opened. Reconnects (visible in
    /// `connections` and `health_failures`) are not counted here.
    pub fn lost_subscription(&self) -> bool {
        self.stream_ends > 0 || self.open_failures > 0
    }
}

/// The JSON document written at the end of a run.
#[derive(Clone, Debug, Serialize)]
pub struct LoadReport {
    pub params: LoadParams,
    pub environment: RunEnvironment,
    pub started_at: String,
    pub duration_secs: f64,
    /// Nodes whose lifecycle stopped early because an action failed or timed out.
    pub node_failures: usize,
    pub observers: Vec<ObserverReport>,
    pub events: EventReport,
    /// Known limits of how events are matched.
    pub notes: Vec<String>,
}

impl LoadReport {
    /// Number of observers that lost a subscription during the run.
    pub fn observers_lost_subscription(&self) -> usize {
        self.observers
            .iter()
            .filter(|observer| observer.lost_subscription())
            .count()
    }
}

const REPORT_NOTES: [&str; 3] = [
    "Latency starts just before the transaction is submitted and includes block inclusion.",
    "Safe deployment latency also includes the fixture's confirmation wait and indexer poll; safes that already \
     existed produce no expectation.",
    "Account events are matched by chain key and a non-empty multiaddress list; any later update of an announced \
     account matches too.",
];

fn git_commit(project_root: &Path) -> String {
    if let Ok(commit) = env::var(ENV_CLIENT_COMMIT) {
        return commit;
    }
    Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(project_root)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|commit| commit.trim().to_owned())
        .unwrap_or_else(|| "unknown".to_owned())
}

type Ledger = Arc<Mutex<Vec<ExpectedEvent>>>;

fn record_expected(ledger: &Ledger, event: ExpectedEvent) {
    if let Ok(mut events) = ledger.lock() {
        events.push(event);
    }
}

fn record_channel_event(ledger: &Ledger, channel_id: &str, status: &ChannelStatus, tx: [u8; 32], sent_at: Instant) {
    if let Some(key) = channel_key(channel_id, status) {
        record_expected(
            ledger,
            ExpectedEvent {
                key,
                kind: SubscriptionKind::Channels,
                tx_hash: Some(hex::encode(tx)),
                sent_at,
            },
        );
    }
}

/// State shared between an observer and its subscription tasks.
#[derive(Default)]
struct ObserverShared {
    arrivals: Mutex<Arrivals>,
    health: Mutex<Vec<SubscriptionHealthHandle>>,
    stream_errors: AtomicU64,
    stream_ends: AtomicU64,
    open_failures: AtomicU64,
}

impl ObserverShared {
    fn record_arrival(&self, key: String) {
        let now = Instant::now();
        if let Ok(mut arrivals) = self.arrivals.lock() {
            arrivals.entry(key).or_default().push(now);
        }
    }

    fn add_health(&self, handle: SubscriptionHealthHandle) {
        if let Ok(mut handles) = self.health.lock() {
            handles.push(handle);
        }
    }

    fn health(&self) -> Vec<SubscriptionHealthHandle> {
        self.health.lock().map(|handles| handles.clone()).unwrap_or_default()
    }
}

/// Reads a subscription stream until it ends, recording arrivals, errors and the end itself.
async fn pump<T, E, S>(stream: S, shared: &ObserverShared, key_of: impl Fn(&T) -> Option<String>)
where
    S: Stream<Item = Result<T, E>>,
    E: Display,
{
    let mut stream = pin!(stream);
    while let Some(item) = stream.next().await {
        match item {
            Ok(value) => {
                if let Some(key) = key_of(&value) {
                    shared.record_arrival(key);
                }
            }
            Err(error) => {
                shared.stream_errors.fetch_add(1, Ordering::Relaxed);
                warn!(%error, "subscription stream error");
            }
        }
    }
    shared.stream_ends.fetch_add(1, Ordering::Relaxed);
    warn!("subscription stream ended");
}

/// An observer: one `BlokliClient` holding several subscriptions merged on one connection.
struct Observer {
    kinds: Vec<SubscriptionKind>,
    shared: Arc<ObserverShared>,
    tasks: Vec<JoinHandle<()>>,
}

impl Observer {
    fn start(url: url::Url, kinds: Vec<SubscriptionKind>) -> Self {
        let client = BlokliClient::new(url, BlokliClientConfig::default());
        let shared = Arc::<ObserverShared>::default();
        let tasks = kinds
            .iter()
            .map(|kind| spawn_subscription(client.clone(), *kind, shared.clone()))
            .collect();
        Self { kinds, shared, tasks }
    }

    fn snapshot(&self) -> Arrivals {
        self.shared
            .arrivals
            .lock()
            .map(|arrivals| arrivals.clone())
            .unwrap_or_default()
    }

    /// Every subscription exists and the server accepted its connection at least once.
    ///
    /// `connections` is incremented when the HTTP response headers arrive (`SSE::Connected` in the subscription hub),
    /// which is before the server is known to have registered the subscription. The run therefore adds a grace
    /// period (`LOAD_READY_GRACE_SECS`) after this check.
    fn is_ready(&self) -> bool {
        let handles = self.shared.health();
        handles.len() == self.kinds.len() && handles.iter().all(|handle| handle.get().connections >= 1)
    }

    fn report(&self) -> ObserverReport {
        let health: Vec<_> = self.shared.health().iter().map(SubscriptionHealthHandle::get).collect();
        ObserverReport {
            kinds: self.kinds.clone(),
            stream_errors: self.shared.stream_errors.load(Ordering::Relaxed),
            stream_ends: self.shared.stream_ends.load(Ordering::Relaxed),
            open_failures: self.shared.open_failures.load(Ordering::Relaxed),
            connections: health.iter().map(|h| h.connections).sum(),
            health_failures: health.iter().map(|h| u64::from(h.failures)).sum(),
        }
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

fn spawn_subscription(client: BlokliClient, kind: SubscriptionKind, shared: Arc<ObserverShared>) -> JoinHandle<()> {
    tokio::spawn(async move {
        match kind {
            SubscriptionKind::Channels => match client.subscribe_channels_with_health(ChannelSelector::default()) {
                Ok((stream, handle)) => {
                    shared.add_health(handle);
                    pump(stream, &shared, |channel| {
                        channel_key(&channel.concrete_channel_id, &channel.status)
                    })
                    .await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::Accounts => match client.subscribe_accounts_with_health(AccountSelector::Any) {
                Ok((stream, handle)) => {
                    shared.add_health(handle);
                    // Only an account with advertised multiaddresses was announced.
                    pump(stream, &shared, |account| {
                        (!account.multi_addresses.is_empty()).then(|| account_key(&account.chain_key))
                    })
                    .await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::SafeDeployments => match client.subscribe_safe_deployments_with_health() {
                Ok((stream, handle)) => {
                    shared.add_health(handle);
                    pump(stream, &shared, |safe| Some(safe_key(&safe.chain_key))).await;
                }
                Err(error) => open_failed(&shared, &error),
            },
        }
    })
}

fn open_failed(shared: &ObserverShared, error: &dyn Display) {
    shared.open_failures.fetch_add(1, Ordering::Relaxed);
    warn!(%error, "failed to open subscription");
}

/// Waits until every observer subscription is connected. Fails instead of starting the nodes without observers.
async fn wait_for_observers(observers: &[Observer], timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if observers.iter().all(Observer::is_ready) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let not_ready: Vec<_> = observers
                .iter()
                .enumerate()
                .filter(|(_, observer)| !observer.is_ready())
                .map(|(index, _)| index)
                .collect();
            bail!("observers {not_ready:?} had no connected subscriptions within {timeout:?}");
        }
        tokio::time::sleep(READY_POLL_INTERVAL).await;
    }
}

async fn random_pause(max_secs: u64) {
    if max_secs == 0 {
        return;
    }
    let millis = rand::rng().random_range(0..=max_secs * 1000);
    tokio::time::sleep(Duration::from_millis(millis)).await;
}

/// Progress of a node that others may wait for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeState {
    Pending,
    Announced,
    /// The node stopped before announcing.
    Failed,
}

/// Lifecycle of one simulated node. A node that fails before announcing publishes [`NodeState::Failed`] so that its
/// ring predecessor does not wait for it.
async fn run_node(
    fixture: IntegrationFixture,
    ledger: Ledger,
    params: LoadParams,
    owner: AnvilAccount,
    peer: AnvilAccount,
    state: watch::Sender<NodeState>,
    peer_state: watch::Receiver<NodeState>,
) -> Result<()> {
    let result = run_node_lifecycle(&fixture, &ledger, &params, &owner, &peer, &state, peer_state).await;
    if result.is_err() {
        state.send_if_modified(|current| {
            let pending = *current == NodeState::Pending;
            if pending {
                *current = NodeState::Failed;
            }
            pending
        });
    }
    result
}

/// Deploy safe, announce, approve, open a channel to the ring neighbour, then close it.
async fn run_node_lifecycle(
    fixture: &IntegrationFixture,
    ledger: &Ledger,
    params: &LoadParams,
    owner: &AnvilAccount,
    peer: &AnvilAccount,
    state: &watch::Sender<NodeState>,
    mut peer_state: watch::Receiver<NodeState>,
) -> Result<()> {
    random_pause(params.spread_secs).await;

    let safe_existed = !fixture
        .client()
        .query_safe(SafeSelector::ChainKey(owner.to_alloy_address().into()))
        .await?
        .is_empty();
    let sent_at = Instant::now();
    let safe = fixture.deploy_or_get_safe(owner, parsed_safe_balance()).await?;
    if !safe_existed {
        record_expected(
            ledger,
            ExpectedEvent {
                key: safe_key(&owner.address.to_string()),
                kind: SubscriptionKind::SafeDeployments,
                tx_hash: None,
                sent_at,
            },
        );
    }

    random_pause(params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture.announce_account(owner, &safe.module_address).await?;
    record_expected(
        ledger,
        ExpectedEvent {
            key: account_key(&owner.address.to_string()),
            kind: SubscriptionKind::Accounts,
            tx_hash: Some(hex::encode(tx)),
            sent_at,
        },
    );
    state.send_replace(NodeState::Announced);

    random_pause(params.step_delay_secs).await;
    fixture
        .approve(owner, parsed_safe_balance(), &safe.module_address)
        .await?;

    // The destination must be announced before a channel to it can be opened.
    let wait = Duration::from_secs(params.spread_secs + 4 * params.step_delay_secs + params.peer_wait_margin_secs);
    let peer_announced = {
        let peer_state = tokio::time::timeout(wait, peer_state.wait_for(|state| *state != NodeState::Pending))
            .await
            .context("timed out waiting for the peer node to announce")?
            .context("peer node stopped without publishing a state")?;
        *peer_state == NodeState::Announced
    };
    ensure!(peer_announced, "peer node failed before announcing");

    let channel_id = Hash::from(generate_channel_id(&owner.address, &peer.address)).encode_hex::<String>();

    random_pause(params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture
        .open_channel(owner, peer, parsed_safe_balance(), &safe.module_address, None)
        .await?;
    record_channel_event(ledger, &channel_id, &ChannelStatus::Open, tx, sent_at);

    random_pause(params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture
        .initiate_outgoing_channel_closure(owner, peer, &safe.module_address)
        .await?;
    record_channel_event(ledger, &channel_id, &ChannelStatus::PendingToClose, tx, sent_at);

    // Finalizing is rejected until the notice period has elapsed; retry instead of assuming its length.
    random_pause(params.step_delay_secs).await;
    let deadline = Instant::now() + FINALIZE_TIMEOUT;
    let (tx, sent_at) = loop {
        let sent_at = Instant::now();
        // Errors cannot be told apart reliably, so every error is retried; each attempt is bounded.
        let attempt = tokio::time::timeout(
            FINALIZE_ATTEMPT_TIMEOUT,
            fixture.finalize_outgoing_channel_closure(owner, peer, &safe.module_address),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow!("finalize attempt timed out after {FINALIZE_ATTEMPT_TIMEOUT:?}")));
        match attempt {
            Ok(tx) => break (tx, sent_at),
            Err(error) if Instant::now() < deadline => {
                warn!(error = ?error, "closure not finalizable yet, retrying");
                tokio::time::sleep(FINALIZE_RETRY_INTERVAL).await;
            }
            Err(error) => return Err(error.context("closure could not be finalized within the timeout")),
        }
    };
    record_channel_event(ledger, &channel_id, &ChannelStatus::Closed, tx, sent_at);

    Ok(())
}

fn missing_events(expected: &[ExpectedEvent], observers: &[Observer]) -> usize {
    let snapshot: Vec<_> = observers
        .iter()
        .map(|observer| (observer.kinds.clone(), observer.snapshot()))
        .collect();
    build_event_report(expected, &snapshot).totals.missing
}

/// Runs the load scenario against the fixture's stack and returns the report.
pub async fn run_scenario(fixture: &IntegrationFixture, params: LoadParams) -> Result<LoadReport> {
    params.validate()?;
    let accounts = fixture.accounts();
    // accounts[0] is the deployer and is not used as a node.
    if accounts.len() < params.nodes + 1 {
        bail!(
            "{} nodes need {} anvil accounts but the stack has {}; set ANVIL_ACCOUNTS",
            params.nodes,
            params.nodes + 1,
            accounts.len()
        );
    }
    let nodes: Vec<AnvilAccount> = accounts[1..=params.nodes].to_vec();

    let started_at = chrono::Utc::now();
    let started = Instant::now();

    let observers: Vec<Observer> = (0..params.observers)
        .map(|index| {
            Observer::start(
                fixture.config().bloklid_url().clone(),
                observer_kinds(index, params.subs_per_client),
            )
        })
        .collect();
    wait_for_observers(&observers, Duration::from_secs(params.ready_timeout_secs)).await?;
    tokio::time::sleep(Duration::from_secs(params.ready_grace_secs)).await;
    info!(observers = observers.len(), "observer subscriptions connected");

    let ledger: Ledger = Arc::default();
    let node_states: Vec<watch::Sender<NodeState>> =
        nodes.iter().map(|_| watch::channel(NodeState::Pending).0).collect();
    let handles: Vec<JoinHandle<Result<()>>> = nodes
        .iter()
        .enumerate()
        .map(|(index, owner)| {
            let peer_index = (index + 1) % nodes.len();
            tokio::spawn(run_node(
                fixture.clone(),
                ledger.clone(),
                params.clone(),
                owner.clone(),
                nodes[peer_index].clone(),
                node_states[index].clone(),
                node_states[peer_index].subscribe(),
            ))
        })
        .collect();

    let mut node_failures = 0;
    for (index, handle) in handles.into_iter().enumerate() {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                node_failures += 1;
                warn!(node = index, error = ?error, "node lifecycle failed");
            }
            Err(error) => {
                node_failures += 1;
                warn!(node = index, %error, "node task panicked");
            }
        }
    }

    let expected = ledger.lock().map(|events| events.clone()).unwrap_or_default();
    let deadline = Instant::now() + Duration::from_secs(params.drain_secs);
    while missing_events(&expected, &observers) > 0 && Instant::now() < deadline {
        tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
    }

    let snapshot: Vec<_> = observers
        .iter()
        .map(|observer| (observer.kinds.clone(), observer.snapshot()))
        .collect();
    let events = build_event_report(&expected, &snapshot);

    let config = fixture.config();
    Ok(LoadReport {
        environment: RunEnvironment {
            blokli_image: config
                .remote_image
                .clone()
                .unwrap_or_else(|| config.bloklid_image.clone()),
            client_commit: git_commit(&config.project_root),
            anvil_accounts: accounts.len(),
            anvil_block_time_secs: config.anvil_settings_applied.then(|| config.anvil_block_time.clone()),
        },
        params,
        started_at: started_at.to_rfc3339(),
        duration_secs: started.elapsed().as_secs_f64(),
        node_failures,
        observers: observers.iter().map(Observer::report).collect(),
        events,
        notes: REPORT_NOTES.iter().map(ToString::to_string).collect(),
    })
}

/// Path the result is written to: `LOAD_RESULT_PATH`, or `load-result.json` in the current directory.
pub fn result_path() -> PathBuf {
    env::var_os(ENV_RESULT_PATH)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_RESULT_PATH))
}

pub async fn write_report(report: &LoadReport, path: &Path) -> Result<()> {
    let json = serde_json::to_string_pretty(report)?;
    tokio::fs::write(path, json)
        .await
        .with_context(|| format!("failed to write load result to {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(value: u64) -> Duration {
        Duration::from_millis(value)
    }

    #[test]
    fn percentile_uses_nearest_rank() {
        let sorted: Vec<Duration> = (1..=100).map(ms).collect();

        assert_eq!(percentile(&sorted, 50.0), Some(ms(50)));
        assert_eq!(percentile(&sorted, 95.0), Some(ms(95)));
        assert_eq!(percentile(&sorted, 99.0), Some(ms(99)));
        assert_eq!(percentile(&sorted, 100.0), Some(ms(100)));
        assert_eq!(percentile(&[ms(7)], 99.0), Some(ms(7)));
        assert_eq!(percentile(&[], 50.0), None);
    }

    #[test]
    fn latency_stats_handle_empty_and_unsorted_input() {
        assert_eq!(LatencyStats::from_samples(vec![]), LatencyStats::default());

        let stats = LatencyStats::from_samples(vec![ms(30), ms(10), ms(20)]);
        assert_eq!(stats.count, 3);
        assert_eq!(stats.min_ms, Some(10.0));
        assert_eq!(stats.p50_ms, Some(20.0));
        assert_eq!(stats.max_ms, Some(30.0));
        assert_eq!(stats.mean_ms, Some(20.0));
    }

    #[test]
    fn match_latency_ignores_arrivals_before_submission() {
        let base = Instant::now();
        let sent_at = base + ms(100);

        assert_eq!(
            match_latency(sent_at, &[base, base + ms(250), base + ms(400)]),
            Some(ms(150))
        );
        assert_eq!(match_latency(sent_at, &[base]), None);
        assert_eq!(match_latency(sent_at, &[]), None);
    }

    #[test]
    fn event_keys_are_normalized() {
        assert_eq!(safe_key("0xABCdef"), "safe:abcdef");
        assert_eq!(account_key("abcDEF"), "account:abcdef");
        assert_eq!(
            channel_key("0xAB", &ChannelStatus::PendingToClose).as_deref(),
            Some("channel:ab:pending_to_close")
        );
        assert_eq!(
            channel_key("ab", &ChannelStatus::Open).as_deref(),
            Some("channel:ab:open")
        );
    }

    #[test]
    fn observers_rotate_through_kinds() {
        assert_eq!(
            observer_kinds(0, 2),
            vec![SubscriptionKind::Channels, SubscriptionKind::Accounts]
        );
        assert_eq!(
            observer_kinds(2, 2),
            vec![SubscriptionKind::SafeDeployments, SubscriptionKind::Channels]
        );
        assert_eq!(observer_kinds(0, 9).len(), SubscriptionKind::ALL.len());
    }

    #[test]
    fn event_report_counts_expected_received_and_missing_per_observer() {
        let base = Instant::now();
        let expected = vec![
            ExpectedEvent {
                key: safe_key("0xa"),
                kind: SubscriptionKind::SafeDeployments,
                tx_hash: None,
                sent_at: base,
            },
            ExpectedEvent {
                key: account_key("0xa"),
                kind: SubscriptionKind::Accounts,
                tx_hash: Some("aa".into()),
                sent_at: base,
            },
        ];

        // Observer one holds both kinds and received only the safe event; observer two holds only accounts and
        // received it; observer three holds only channels and owes nothing.
        let one = Arrivals::from([(safe_key("0xa"), vec![base + ms(100)])]);
        let two = Arrivals::from([(account_key("0xa"), vec![base + ms(300)])]);
        let observers = vec![
            (vec![SubscriptionKind::SafeDeployments, SubscriptionKind::Accounts], one),
            (vec![SubscriptionKind::Accounts], two),
            (vec![SubscriptionKind::Channels], Arrivals::new()),
        ];

        let report = build_event_report(&expected, &observers);

        assert_eq!(
            report.totals,
            EventCounts {
                expected: 3,
                received: 2,
                missing: 1
            }
        );
        assert_eq!(
            report.per_kind[&SubscriptionKind::Accounts],
            EventCounts {
                expected: 2,
                received: 1,
                missing: 1
            }
        );
        assert_eq!(report.latency.count, 2);
        assert_eq!(report.latency.p50_ms, Some(100.0));
        assert_eq!(report.latency.max_ms, Some(300.0));
    }

    #[test]
    fn peer_wait_margin_scales_with_nodes() {
        assert_eq!(default_peer_wait_margin_secs(50), 210);
        assert!(default_peer_wait_margin_secs(2000) > default_peer_wait_margin_secs(50));
    }

    #[test]
    fn lost_subscription_ignores_reconnects() {
        let observer = ObserverReport {
            kinds: vec![SubscriptionKind::Channels],
            stream_errors: 3,
            stream_ends: 0,
            open_failures: 0,
            connections: 4,
            health_failures: 2,
        };
        assert!(!observer.lost_subscription());
        assert!(
            ObserverReport {
                stream_ends: 1,
                ..observer.clone()
            }
            .lost_subscription()
        );
        assert!(
            ObserverReport {
                open_failures: 1,
                ..observer
            }
            .lost_subscription()
        );
    }

    #[test]
    fn params_reject_unusable_values() {
        let valid = LoadParams {
            nodes: 50,
            observers: 5,
            subs_per_client: 2,
            spread_secs: 30,
            step_delay_secs: 5,
            drain_secs: 60,
            ready_timeout_secs: 30,
            ready_grace_secs: 3,
            peer_wait_margin_secs: 210,
        };
        assert!(valid.validate().is_ok());
        assert!(
            LoadParams {
                nodes: 1,
                ..valid.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            LoadParams {
                observers: 0,
                ..valid.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            LoadParams {
                subs_per_client: 0,
                ..valid.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            LoadParams {
                subs_per_client: 4,
                ..valid
            }
            .validate()
            .is_err()
        );
    }
}
