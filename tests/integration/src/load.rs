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
    BlokliClient, BlokliClientConfig, SubscriptionHealthHandle, SubscriptionProblem,
    api::{
        AccountSelector, BlokliQueryClient, BlokliSubscriptionClient, ChannelSelector, SafeSelector, ServiceSelector,
        types::ChannelStatus,
    },
};
use futures::{Stream, StreamExt};
use hex::ToHex;
use hopr_types::{crypto::types::Hash, internal::channels::generate_channel_id, primitive::prelude::HoprBalance};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use serde::Serialize;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
};
use tracing::{info, warn};

use crate::{
    anvil::AnvilAccount,
    constants::parsed_safe_balance,
    fixtures::IntegrationFixture,
    metrics::{MetricsReport, MetricsScraper},
};

const ENV_NODES: &str = "LOAD_NODES";
const ENV_OBSERVERS: &str = "LOAD_OBSERVERS";
const ENV_SUBS_PER_CLIENT: &str = "LOAD_SUBS_PER_CLIENT";
const ENV_SPREAD_SECS: &str = "LOAD_SPREAD_SECS";
const ENV_STEP_DELAY_SECS: &str = "LOAD_STEP_DELAY_SECS";
const ENV_SEED: &str = "LOAD_SEED";
const ENV_DRAIN_SECS: &str = "LOAD_DRAIN_SECS";
const ENV_READY_TIMEOUT_SECS: &str = "LOAD_READY_TIMEOUT_SECS";
const ENV_READY_GRACE_SECS: &str = "LOAD_READY_GRACE_SECS";
const ENV_PEER_WAIT_MARGIN_SECS: &str = "LOAD_PEER_WAIT_MARGIN_SECS";
const ENV_SESSION_MIN_SECS: &str = "LOAD_OBSERVER_SESSION_MIN_SECS";
const ENV_SESSION_MAX_SECS: &str = "LOAD_OBSERVER_SESSION_MAX_SECS";
const ENV_CONCURRENCY_PCT: &str = "LOAD_OBSERVER_CONCURRENCY_PCT";
const ENV_NODE_SUBSCRIBERS: &str = "LOAD_NODE_SUBSCRIBERS";
const ENV_NODE_SAMPLE_PCT: &str = "LOAD_NODE_SUBSCRIBER_SAMPLE_PCT";
const ENV_UNMERGED: &str = "LOAD_UNMERGED";
const ENV_RESULT_PATH: &str = "LOAD_RESULT_PATH";
const ENV_METRICS_URL: &str = "LOAD_METRICS_URL";
const ENV_SLOW_PCT: &str = "LOAD_SLOW_CONSUMER_PCT";
const ENV_SLOW_PAUSE_SECS: &str = "LOAD_SLOW_CONSUMER_PAUSE_SECS";
const ENV_CLIENT_COMMIT: &str = "LOAD_CLIENT_COMMIT";

const DEFAULT_RESULT_PATH: &str = "load-result.json";
/// Depth of the per-subscription queue of the client's subscription hub (`SLOT_CHANNEL_CAPACITY` in
/// `client/src/client/subscription_hub.rs`). A subscription whose consumer falls this far behind on the shared
/// connection loses events, and the hub moves it to a connection of its own.
const HUB_SLOT_QUEUE_CAPACITY: u64 = 16_384;
/// Items per node that the graph subscription receives over a run, per node of the run: every node announces and
/// opens, updates and closes one channel, and every node sees every other node's events.
const GRAPH_ITEMS_PER_NODE: u64 = 4;
/// How often the health of a slow subscription is polled.
const SLOW_POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Longest pause between two actions of a node, as a multiple of the mean.
const PAUSE_CAP_FACTOR: f64 = 6.0;

/// How long finalizing a closure is retried while the notice period has not elapsed.
const FINALIZE_TIMEOUT: Duration = Duration::from_secs(60);
const FINALIZE_RETRY_INTERVAL: Duration = Duration::from_millis(500);
/// Upper bound of one finalize attempt, so a hung confirmation does not stall the node.
const FINALIZE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default peer wait margin: a fixed part plus a part that grows with the number of nodes, because a large run
/// queues more transactions per block.
const PEER_WAIT_BASE_SECS: u64 = 60;
const PEER_WAIT_PER_NODE_SECS: u64 = 3;
/// Amount a node puts into its channel. It must stay well below the safe balance: the safe is funded with
/// `parsed_safe_balance()` and pays the announcement binding fee, so funding the whole balance makes the safe's
/// channel funding call fail inside the Safe transaction, which still counts as a mined transaction.
const CHANNEL_FUNDING: &str = "0.1 wxHOPR";
const READY_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Items of a subscription that arrive with gaps below this are treated as the initial state replay.
const REPLAY_GAP: Duration = Duration::from_millis(500);
/// A session only owes events submitted at least this long before it disconnects.
const SESSION_GRACE: Duration = Duration::from_secs(15);
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Kinds of subscription an observer can hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionKind {
    Channels,
    Accounts,
    SafeDeployments,
    /// The channel graph subscription a node holds.
    Graph,
    TicketParams,
    Services,
    ServiceTypes,
    ServiceRegistryConfig,
}

impl SubscriptionKind {
    /// Kinds an external observer can hold.
    pub const ALL: [SubscriptionKind; 3] = [Self::Channels, Self::Accounts, Self::SafeDeployments];
    /// The six subscriptions a hoprd node holds on one client (see the connector's `connect`).
    pub const NODE: [SubscriptionKind; 6] = [
        Self::Accounts,
        Self::Graph,
        Self::TicketParams,
        Self::Services,
        Self::ServiceTypes,
        Self::ServiceRegistryConfig,
    ];

    /// The kind of expected event this subscription delivers, if it delivers any that the harness tracks.
    pub fn owed_kind(self) -> Option<SubscriptionKind> {
        match self {
            Self::Channels | Self::Graph => Some(Self::Channels),
            Self::Accounts => Some(Self::Accounts),
            Self::SafeDeployments => Some(Self::SafeDeployments),
            Self::TicketParams | Self::Services | Self::ServiceTypes | Self::ServiceRegistryConfig => None,
        }
    }
}

/// Request timeout the hoprd connector uses (`DEFAULT_REQUEST_TIMEOUT`).
const PRODUCTION_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// SSE reconnect timeout the hoprd connector sets in `create_blokli_client`.
const PRODUCTION_RECONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// A client configured like the one the hoprd connector creates: 3 s request timeout, 30 s reconnect timeout, all
/// other settings at their defaults.
fn production_client(url: url::Url) -> BlokliClient {
    BlokliClient::new(
        url,
        BlokliClientConfig {
            timeout: PRODUCTION_REQUEST_TIMEOUT,
            stream_reconnect_timeout: PRODUCTION_RECONNECT_TIMEOUT,
            ..Default::default()
        },
    )
}

/// Parameters of one load run.
#[derive(Clone, Debug, Serialize)]
pub struct LoadParams {
    /// Simulated nodes, each running the full lifecycle once.
    pub nodes: usize,
    /// Continuous observer clients, each one a separate `BlokliClient` (one merged SSE connection). When 0, observers
    /// are short sessions arriving over time instead (see `observer_concurrency_pct`).
    pub observers: usize,
    /// Shortest observer session, in seconds (churn mode).
    pub observer_session_min_secs: u64,
    /// Longest observer session, in seconds (churn mode).
    pub observer_session_max_secs: u64,
    /// Average number of simultaneously connected sessions as a percentage of `nodes`, at least one session (churn
    /// mode). It sets the arrival rate: concurrency divided by the mean session length.
    pub observer_concurrency_pct: f64,
    /// Every node holds its own six subscriptions like a hoprd node, from before its first transaction.
    pub node_subscribers: bool,
    /// Percentage of the nodes (at least one) whose subscriptions are matched against every event; the other nodes
    /// only count items and problems.
    pub node_subscriber_sample_pct: f64,
    /// Subscriptions merged on each observer client (at most the number of [`SubscriptionKind`]s).
    pub subs_per_client: usize,
    /// Nodes start as a Poisson process whose mean rate is `nodes` per this many seconds (so the arrival window is
    /// about this long).
    pub spread_secs: u64,
    /// Mean of the exponentially distributed pause between two actions of one node, in seconds (each pause is capped
    /// at six times the mean).
    pub step_delay_secs: u64,
    /// Seed of the random generators (node start offsets, gaps, session arrivals and holds); recorded so that a run
    /// can be repeated with the same schedule.
    pub seed: u64,
    /// How long to wait for missing events after the last node finished, in seconds.
    pub drain_secs: u64,
    /// How long to wait for every observer subscription to connect before the nodes start, in seconds.
    pub ready_timeout_secs: u64,
    /// Give every subscription its own `BlokliClient`, and so its own SSE connection, instead of merging the
    /// subscriptions of an observer on one connection.
    pub unmerged: bool,
    /// Extra wait after every subscription reports a connection, in seconds (see [`Observer::is_ready`]).
    pub ready_grace_secs: u64,
    /// Slack on top of the schedule when a node waits for its peer to announce, in seconds.
    pub peer_wait_margin_secs: u64,
    /// Prometheus endpoint of bloklid (for example `http://localhost:8081/metrics`) scraped during the run; unset
    /// disables the scrape.
    pub metrics_url: Option<String>,
    /// Percentage of the sampled node subscribers (at least one when above 0) whose graph subscription consumer pauses
    /// once, at a random time, and then resumes (see [`slow_consumer_schedule`]). 0 turns it off.
    pub slow_consumer_pct: f64,
    /// How long a slow consumer pauses, in seconds; unset uses [`default_slow_pause_secs`].
    pub slow_consumer_pause_secs: Option<u64>,
}

impl LoadParams {
    pub fn from_env() -> Result<Self> {
        let nodes: usize = env_or(ENV_NODES, 50)?;
        let params = Self {
            nodes,
            observers: env_or(ENV_OBSERVERS, 0)?,
            observer_session_min_secs: env_or(ENV_SESSION_MIN_SECS, 30)?,
            observer_session_max_secs: env_or(ENV_SESSION_MAX_SECS, 45)?,
            observer_concurrency_pct: env_or(ENV_CONCURRENCY_PCT, 1.0)?,
            node_subscribers: env_or::<u8>(ENV_NODE_SUBSCRIBERS, 1)? != 0,
            node_subscriber_sample_pct: env_or(ENV_NODE_SAMPLE_PCT, 10.0)?,
            subs_per_client: env_or(ENV_SUBS_PER_CLIENT, 2)?,
            spread_secs: env_or(ENV_SPREAD_SECS, 30)?,
            step_delay_secs: env_or(ENV_STEP_DELAY_SECS, 5)?,
            seed: env_or(ENV_SEED, default_seed())?,
            drain_secs: env_or(ENV_DRAIN_SECS, 60)?,
            ready_timeout_secs: env_or(ENV_READY_TIMEOUT_SECS, 30)?,
            unmerged: env_or::<u8>(ENV_UNMERGED, 0)? != 0,
            ready_grace_secs: env_or(ENV_READY_GRACE_SECS, 3)?,
            peer_wait_margin_secs: env_or(ENV_PEER_WAIT_MARGIN_SECS, default_peer_wait_margin_secs(nodes))?,
            metrics_url: env::var(ENV_METRICS_URL).ok().filter(|url| !url.is_empty()),
            slow_consumer_pct: env_or(ENV_SLOW_PCT, 0.0)?,
            slow_consumer_pause_secs: match env::var(ENV_SLOW_PAUSE_SECS) {
                Ok(value) => Some(
                    value
                        .parse()
                        .with_context(|| format!("{ENV_SLOW_PAUSE_SECS} has an invalid value: {value:?}"))?,
                ),
                Err(_) => None,
            },
        };
        params.validate()?;
        Ok(params)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            (0.0..=100.0).contains(&self.slow_consumer_pct),
            "{ENV_SLOW_PCT} must be between 0 and 100"
        );
        ensure!(
            self.nodes >= 2,
            "{ENV_NODES} must be at least 2 so that nodes can open channels"
        );
        ensure!(
            self.observer_session_min_secs >= 1 && self.observer_session_min_secs <= self.observer_session_max_secs,
            "{ENV_SESSION_MIN_SECS} must be at least 1 and not above {ENV_SESSION_MAX_SECS}"
        );
        ensure!(
            self.observers > 0 || self.observer_concurrency_pct > 0.0,
            "{ENV_CONCURRENCY_PCT} must be positive when {ENV_OBSERVERS} is not set"
        );
        ensure!(
            (1..=SubscriptionKind::ALL.len()).contains(&self.subs_per_client),
            "{ENV_SUBS_PER_CLIENT} must be between 1 and {}",
            SubscriptionKind::ALL.len()
        );
        Ok(())
    }
}

impl LoadParams {
    /// Whether observers are short sessions that arrive over time (`LOAD_OBSERVERS` not set).
    pub fn churn_mode(&self) -> bool {
        self.observers == 0
    }

    /// Average number of simultaneously connected sessions, at least one.
    pub fn session_concurrency(&self) -> f64 {
        (self.nodes as f64 * self.observer_concurrency_pct / 100.0).max(1.0)
    }

    /// Number of nodes whose subscriptions are matched against every event.
    pub fn sampled_nodes(&self) -> usize {
        (((self.nodes as f64) * self.node_subscriber_sample_pct / 100.0).ceil() as usize).clamp(1, self.nodes)
    }

    /// Mean time between two session arrivals, in seconds: mean session length divided by the concurrency.
    pub fn mean_arrival_interval_secs(&self) -> f64 {
        let mean_session = (self.observer_session_min_secs + self.observer_session_max_secs) as f64 / 2.0;
        mean_session / self.session_concurrency()
    }
}

/// Default margin of the peer wait for a run with `nodes` nodes.
pub fn default_peer_wait_margin_secs(nodes: usize) -> u64 {
    PEER_WAIT_BASE_SECS.saturating_add(PEER_WAIT_PER_NODE_SECS.saturating_mul(nodes as u64))
}

/// Seed used when `LOAD_SEED` is not set: the current time, so that runs differ but the value is on record.
fn default_seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(1)
}

/// Random generator of one actor (node or session), derived from the run seed so the schedule is reproducible
/// regardless of the order in which tasks run.
fn actor_rng(seed: u64, stream: u64) -> StdRng {
    StdRng::seed_from_u64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ stream.wrapping_add(1))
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

impl EventReport {
    /// Kinds that had expected events but received none. That points at a harness or server problem, not at load.
    pub fn silent_kinds(&self) -> Vec<SubscriptionKind> {
        self.per_kind
            .iter()
            .filter(|(_, counts)| counts.expected > 0 && counts.received == 0)
            .map(|(kind, _)| *kind)
            .collect()
    }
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
/// An observer view: its kinds, its arrivals and, for a session, the window of submission times it owes events for.
pub type ObserverView = (Vec<SubscriptionKind>, Arrivals, Option<(Instant, Instant)>);

/// The submission window a session owes events for: from `ready_grace` after it was ready until `SESSION_GRACE` before
/// it disconnected, so events in flight at the end are not counted missing. `None` when the session was too short.
pub fn owed_window(ready_at: Instant, ended_at: Instant, ready_grace: Duration) -> Option<(Instant, Instant)> {
    let start = ready_at + ready_grace;
    let end = ended_at.checked_sub(SESSION_GRACE)?;
    (start <= end).then_some((start, end))
}

/// Number of leading items that arrive back to back (each gap below `gap`), and the time of the last of them. This is
/// how the initial state replay of a session is told apart; a live burst that follows it immediately would be counted
/// into it.
pub fn leading_burst(times: &[Instant], gap: Duration) -> (usize, Option<Instant>) {
    let mut sorted = times.to_vec();
    sorted.sort();
    let Some(first) = sorted.first().copied() else {
        return (0, None);
    };
    let mut last = first;
    let mut count = 1;
    for time in sorted.iter().skip(1) {
        if time.duration_since(last) >= gap {
            break;
        }
        last = *time;
        count += 1;
    }
    (count, Some(last))
}

pub fn build_event_report(expected: &[ExpectedEvent], observers: &[ObserverView]) -> EventReport {
    let mut report = EventReport::default();
    let mut samples = Vec::new();

    for (kinds, arrivals, window) in observers {
        let owed = |event: &&ExpectedEvent| {
            kinds.contains(&event.kind)
                && window.is_none_or(|(start, end)| event.sent_at >= start && event.sent_at <= end)
        };
        for event in expected.iter().filter(owed) {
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
    /// Events matched against the continuous observers (and node subscribers); empty in churn mode.
    pub events: EventReport,
    /// The nodes' own subscriptions; only when `node_subscribers` is on.
    pub node_subscribers: Option<NodeSubscriberReport>,
    /// Observer sessions; only in churn mode.
    pub sessions: Option<SessionReport>,
    /// Slow consumers among the node subscribers; only when `LOAD_SLOW_CONSUMER_PCT` is above 0.
    pub slow_consumers: Option<SlowConsumerReport>,
    /// bloklid's own subscription metrics; only when `LOAD_METRICS_URL` is set and answers.
    pub metrics: Option<MetricsReport>,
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
struct ObserverShared {
    arrivals: Mutex<Arrivals>,
    /// Arrival time of every item per subscription kind, replay included.
    items: Mutex<BTreeMap<SubscriptionKind, Vec<Instant>>>,
    health: Mutex<Vec<(SubscriptionKind, SubscriptionHealthHandle)>>,
    /// The kind whose consumer is paused right now, if any.
    gate: watch::Sender<Option<SubscriptionKind>>,
    stream_errors: AtomicU64,
    stream_ends: AtomicU64,
    open_failures: AtomicU64,
}

impl Default for ObserverShared {
    fn default() -> Self {
        Self {
            arrivals: Mutex::default(),
            items: Mutex::default(),
            health: Mutex::default(),
            gate: watch::channel(None).0,
            stream_errors: AtomicU64::default(),
            stream_ends: AtomicU64::default(),
            open_failures: AtomicU64::default(),
        }
    }
}

impl ObserverShared {
    fn record_arrival(&self, key: String) {
        let now = Instant::now();
        if let Ok(mut arrivals) = self.arrivals.lock() {
            arrivals.entry(key).or_default().push(now);
        }
    }

    fn record_item(&self, kind: SubscriptionKind) {
        let now = Instant::now();
        if let Ok(mut items) = self.items.lock() {
            items.entry(kind).or_default().push(now);
        }
    }

    fn add_health(&self, kind: SubscriptionKind, handle: SubscriptionHealthHandle) {
        if let Ok(mut handles) = self.health.lock() {
            handles.push((kind, handle));
        }
    }

    fn health(&self) -> Vec<SubscriptionHealthHandle> {
        self.health
            .lock()
            .map(|handles| handles.iter().map(|(_, handle)| handle.clone()).collect())
            .unwrap_or_default()
    }

    fn health_of(&self, kind: SubscriptionKind) -> Option<SubscriptionHealthHandle> {
        self.health
            .lock()
            .ok()?
            .iter()
            .find(|(candidate, _)| *candidate == kind)
            .map(|(_, handle)| handle.clone())
    }
}

/// Reads a subscription stream until it ends, recording arrivals, errors and the end itself.
async fn pump<T, E, S>(
    stream: S,
    shared: &ObserverShared,
    kind: SubscriptionKind,
    key_of: impl Fn(&T) -> Option<String>,
) where
    S: Stream<Item = Result<T, E>>,
    E: Display,
{
    let mut stream = pin!(stream);
    let mut gate = shared.gate.subscribe();
    loop {
        // A paused consumer does not read, so the hub's queue for this subscription fills up.
        while *gate.borrow_and_update() == Some(kind) {
            if gate.changed().await.is_err() {
                break;
            }
        }
        let Some(item) = stream.next().await else { break };
        match item {
            Ok(value) => {
                shared.record_item(kind);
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
    connect_at: Instant,
    /// A kind whose events this observer does not owe, because its consumer is paused on purpose.
    ignored_owed: Option<SubscriptionKind>,
}

impl Observer {
    fn start(url: url::Url, kinds: Vec<SubscriptionKind>, unmerged: bool) -> Self {
        let connect_at = Instant::now();
        let client = production_client(url.clone());
        let shared = Arc::<ObserverShared>::default();
        let tasks = kinds
            .iter()
            .map(|kind| {
                // Clones share the connection; a fresh client has a connection of its own.
                let client = if unmerged {
                    production_client(url.clone())
                } else {
                    client.clone()
                };
                spawn_subscription(client, *kind, shared.clone())
            })
            .collect();
        Self {
            kinds,
            shared,
            tasks,
            connect_at,
            ignored_owed: None,
        }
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

    /// The kinds of expected events this observer owes: the kinds its subscriptions deliver.
    fn owed_kinds(&self) -> Vec<SubscriptionKind> {
        let mut kinds: Vec<_> = self
            .kinds
            .iter()
            .filter(|kind| Some(**kind) != self.ignored_owed)
            .filter_map(|kind| kind.owed_kind())
            .collect();
        kinds.dedup();
        kinds
    }

    /// First item and initial replay of every subscription, measured from when the observer connected.
    fn kind_samples(&self) -> BTreeMap<SubscriptionKind, KindSample> {
        let items = self.shared.items.lock().map(|items| items.clone()).unwrap_or_default();
        self.kinds
            .iter()
            .map(|kind| {
                let times = items.get(kind).cloned().unwrap_or_default();
                let (replay_items, replay_end) = leading_burst(&times, REPLAY_GAP);
                let first = times.iter().min().copied();
                (
                    *kind,
                    KindSample {
                        items: times.len(),
                        first_item_ms: first.map(|first| millis(first.duration_since(self.connect_at))),
                        replay_items,
                        replay_ms: replay_end.map(|end| millis(end.duration_since(self.connect_at))),
                    },
                )
            })
            .collect()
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
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::Channels, |channel| {
                        channel_key(&channel.concrete_channel_id, &channel.status)
                    })
                    .await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::Accounts => match client.subscribe_accounts_with_health(AccountSelector::Any) {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    // Only an account with advertised multiaddresses was announced.
                    pump(stream, &shared, SubscriptionKind::Accounts, |account| {
                        (!account.multi_addresses.is_empty()).then(|| account_key(&account.chain_key))
                    })
                    .await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::Graph => match client.subscribe_graph_with_health() {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::Graph, |entry| {
                        channel_key(&entry.channel.concrete_channel_id, &entry.channel.status)
                    })
                    .await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::TicketParams => match client.subscribe_ticket_params_with_health() {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::TicketParams, |_| None).await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::Services => match client.subscribe_services_with_health(ServiceSelector::Any) {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::Services, |_| None).await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::ServiceTypes => match client.subscribe_service_types_with_health(None) {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::ServiceTypes, |_| None).await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::ServiceRegistryConfig => match client.subscribe_service_registry_config_with_health() {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::ServiceRegistryConfig, |_| None).await;
                }
                Err(error) => open_failed(&shared, &error),
            },
            SubscriptionKind::SafeDeployments => match client.subscribe_safe_deployments_with_health() {
                Ok((stream, handle)) => {
                    shared.add_health(kind, handle);
                    pump(stream, &shared, SubscriptionKind::SafeDeployments, |safe| {
                        Some(safe_key(&safe.chain_key))
                    })
                    .await;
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
async fn wait_for_observers(observers: &[&Observer], timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if observers.iter().all(|observer| observer.is_ready()) {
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

/// Draws from an exponential distribution with the given mean, in seconds.
fn exponential_secs(rng: &mut StdRng, mean_secs: f64) -> f64 {
    let uniform: f64 = rng.random_range(f64::EPSILON..1.0);
    -uniform.ln() * mean_secs
}

/// Pause between two actions of one node: exponential with the given mean, capped at six times the mean.
async fn random_pause(rng: &mut StdRng, mean_secs: u64) {
    if mean_secs == 0 {
        return;
    }
    let mean = mean_secs as f64;
    let secs = exponential_secs(rng, mean).min(PAUSE_CAP_FACTOR * mean);
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
}

/// Start offsets of the nodes: a Poisson process with the mean rate `nodes / spread_secs`, drawn from the run seed.
pub fn node_start_offsets(seed: u64, nodes: usize, spread_secs: u64) -> Vec<Duration> {
    let mut rng = actor_rng(seed, u64::MAX - 1);
    let mean = spread_secs as f64 / nodes.max(1) as f64;
    let mut elapsed = 0.0;
    (0..nodes)
        .map(|_| {
            elapsed += exponential_secs(&mut rng, mean);
            Duration::from_secs_f64(elapsed)
        })
        .collect()
}

/// When and in what order a node acts.
#[derive(Clone, Copy, Debug)]
struct NodeSchedule {
    index: usize,
    start_after: Duration,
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
#[allow(clippy::too_many_arguments)]
async fn run_node(
    schedule: NodeSchedule,
    fixture: IntegrationFixture,
    ledger: Ledger,
    params: LoadParams,
    owner: AnvilAccount,
    peer: AnvilAccount,
    state: watch::Sender<NodeState>,
    peer_state: watch::Receiver<NodeState>,
) -> Result<()> {
    let result = run_node_lifecycle(schedule, &fixture, &ledger, &params, &owner, &peer, &state, peer_state).await;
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
#[allow(clippy::too_many_arguments)]
async fn run_node_lifecycle(
    schedule: NodeSchedule,
    fixture: &IntegrationFixture,
    ledger: &Ledger,
    params: &LoadParams,
    owner: &AnvilAccount,
    peer: &AnvilAccount,
    state: &watch::Sender<NodeState>,
    mut peer_state: watch::Receiver<NodeState>,
) -> Result<()> {
    let mut rng = actor_rng(params.seed, schedule.index as u64);
    tokio::time::sleep(schedule.start_after).await;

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

    random_pause(&mut rng, params.step_delay_secs).await;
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

    random_pause(&mut rng, params.step_delay_secs).await;
    fixture.approve(owner, channel_funding()?, &safe.module_address).await?;

    // The destination must be announced before a channel to it can be opened.
    let wait = Duration::from_secs(params.spread_secs + 8 * params.step_delay_secs + params.peer_wait_margin_secs);
    let peer_announced = {
        let peer_state = tokio::time::timeout(wait, peer_state.wait_for(|state| *state != NodeState::Pending))
            .await
            .context("timed out waiting for the peer node to announce")?
            .context("peer node stopped without publishing a state")?;
        *peer_state == NodeState::Announced
    };
    ensure!(peer_announced, "peer node failed before announcing");

    let channel_id = Hash::from(generate_channel_id(&owner.address, &peer.address)).encode_hex::<String>();

    random_pause(&mut rng, params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture
        .open_channel(owner, peer, channel_funding()?, &safe.module_address, None)
        .await?;
    record_channel_event(ledger, &channel_id, &ChannelStatus::Open, tx, sent_at);

    random_pause(&mut rng, params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture
        .initiate_outgoing_channel_closure(owner, peer, &safe.module_address)
        .await?;
    record_channel_event(ledger, &channel_id, &ChannelStatus::PendingToClose, tx, sent_at);

    // Finalizing is rejected until the notice period has elapsed; retry instead of assuming its length.
    random_pause(&mut rng, params.step_delay_secs).await;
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

fn channel_funding() -> Result<HoprBalance> {
    CHANNEL_FUNDING
        .parse()
        .map_err(|error| anyhow!("failed to parse the channel funding amount {CHANNEL_FUNDING:?}: {error}"))
}

fn missing_events(expected: &[ExpectedEvent], observers: &[&Observer]) -> usize {
    let snapshot: Vec<_> = observers
        .iter()
        .map(|observer| (observer.owed_kinds(), observer.snapshot(), None))
        .collect();
    build_event_report(expected, &snapshot).totals.missing
}

/// Summary statistics of a list of numbers.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct NumberStats {
    pub count: usize,
    pub p50: Option<f64>,
    pub p95: Option<f64>,
    pub max: Option<f64>,
}

impl NumberStats {
    pub fn from_values(mut values: Vec<f64>) -> Self {
        values.sort_by(f64::total_cmp);
        let at = |percentile: f64| -> Option<f64> {
            if values.is_empty() {
                return None;
            }
            let rank = ((percentile / 100.0) * values.len() as f64).ceil() as usize;
            values.get(rank.clamp(1, values.len()) - 1).copied()
        };
        Self {
            count: values.len(),
            p50: at(50.0),
            p95: at(95.0),
            max: values.last().copied(),
        }
    }
}

/// What one subscription of one session saw.
#[derive(Clone, Debug, Serialize)]
pub struct KindSample {
    /// Items received over the whole session.
    pub items: usize,
    /// Time from connecting to the first item; `None` when nothing arrived.
    pub first_item_ms: Option<f64>,
    /// Items of the initial replay (the leading burst of back-to-back items).
    pub replay_items: usize,
    /// Time from connecting to the last item of the initial replay.
    pub replay_ms: Option<f64>,
}

/// One observer session.
#[derive(Clone, Debug, Serialize)]
pub struct SessionSample {
    pub index: usize,
    pub kinds: Vec<SubscriptionKind>,
    /// Accounts announced by nodes when the session connected: a measure of the chain state the replay carries.
    pub nodes_announced_at_start: usize,
    pub hold_secs: f64,
    /// Time from connecting until every subscription reported a connection; `None` if that never happened.
    pub ready_ms: Option<f64>,
    pub open_failed: bool,
    pub stream_errors: u64,
    pub stream_ends: u64,
    pub per_kind: BTreeMap<SubscriptionKind, KindSample>,
}

struct SessionRecord {
    sample: SessionSample,
    view: ObserverView,
}

/// Cost of a new session per subscription kind.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct KindCost {
    pub first_item_ms: NumberStats,
    pub replay_items: NumberStats,
    pub replay_ms: NumberStats,
}

/// Results of the observer sessions of a churn run.
#[derive(Clone, Debug, Serialize)]
pub struct SessionReport {
    pub started: usize,
    /// Sessions that never became ready.
    pub open_failures: usize,
    /// Sessions whose subscription stream ended or errored out for good.
    pub lost_subscriptions: usize,
    /// Average number of simultaneous sessions aimed for.
    pub concurrency: f64,
    pub mean_arrival_interval_secs: f64,
    pub per_kind: BTreeMap<SubscriptionKind, KindCost>,
    /// Live events matched against the sessions that were connected when they were submitted. The initial replay is
    /// not part of the latency samples.
    pub events: EventReport,
    pub samples: Vec<SessionSample>,
}

type CostSamples = (Vec<f64>, Vec<f64>, Vec<f64>);

fn build_session_report(records: &[SessionRecord], expected: &[ExpectedEvent], params: &LoadParams) -> SessionReport {
    let views: Vec<ObserverView> = records.iter().map(|record| record.view.clone()).collect();
    let mut per_kind: BTreeMap<SubscriptionKind, CostSamples> = BTreeMap::new();
    for record in records {
        for (kind, sample) in &record.sample.per_kind {
            let entry = per_kind.entry(*kind).or_default();
            entry.0.extend(sample.first_item_ms);
            entry.1.push(sample.replay_items as f64);
            entry.2.extend(sample.replay_ms);
        }
    }
    SessionReport {
        started: records.len(),
        open_failures: records.iter().filter(|record| record.sample.open_failed).count(),
        lost_subscriptions: records.iter().filter(|record| record.sample.stream_ends > 0).count(),
        concurrency: params.session_concurrency(),
        mean_arrival_interval_secs: params.mean_arrival_interval_secs(),
        per_kind: per_kind
            .into_iter()
            .map(|(kind, (first, items, replay))| {
                (
                    kind,
                    KindCost {
                        first_item_ms: NumberStats::from_values(first),
                        replay_items: NumberStats::from_values(items),
                        replay_ms: NumberStats::from_values(replay),
                    },
                )
            })
            .collect(),
        events: build_event_report(expected, &views),
        samples: records.iter().map(|record| record.sample.clone()).collect(),
    }
}

/// One short observer session: connect, subscribe, hold for a random time, disconnect.
async fn run_session(index: usize, url: url::Url, params: LoadParams, ledger: Ledger) -> SessionRecord {
    let mut rng = actor_rng(params.seed, (1 << 32) + index as u64);
    let connect_at = Instant::now();
    let nodes_announced_at_start = ledger
        .lock()
        .map(|events| events.iter().filter(|e| e.kind == SubscriptionKind::Accounts).count())
        .unwrap_or_default();
    let kinds = observer_kinds(index, params.subs_per_client);
    let observer = Observer::start(url, kinds.clone(), params.unmerged);

    let deadline = connect_at + Duration::from_secs(params.ready_timeout_secs);
    let mut ready_at = None;
    while Instant::now() < deadline {
        if observer.is_ready() {
            ready_at = Some(Instant::now());
            break;
        }
        tokio::time::sleep(READY_POLL_INTERVAL).await;
    }

    let hold_secs = {
        let (min, max) = (
            params.observer_session_min_secs as f64,
            params.observer_session_max_secs as f64,
        );
        rng.random_range(min..=max)
    };
    let mut window = None;
    if let Some(ready) = ready_at {
        tokio::time::sleep(Duration::from_secs_f64(hold_secs)).await;
        window = owed_window(ready, Instant::now(), Duration::from_secs(params.ready_grace_secs));
    } else {
        warn!(session = index, "session never became ready");
    }

    let report = observer.report();
    let per_kind = observer.kind_samples();
    let arrivals = observer.snapshot();
    drop(observer);

    SessionRecord {
        sample: SessionSample {
            index,
            kinds: kinds.clone(),
            nodes_announced_at_start,
            hold_secs,
            ready_ms: ready_at.map(|ready| millis(ready.duration_since(connect_at))),
            open_failed: ready_at.is_none(),
            stream_errors: report.stream_errors,
            stream_ends: report.stream_ends,
            per_kind,
        },
        view: (kinds, arrivals, window),
    }
}

/// Starts sessions at random (exponential) intervals until `done` fires, then waits for the running ones to end.
async fn run_sessions(
    url: url::Url,
    params: LoadParams,
    ledger: Ledger,
    mut done: tokio::sync::oneshot::Receiver<()>,
) -> Vec<SessionRecord> {
    let mean = params.mean_arrival_interval_secs();
    let mut sessions = JoinSet::new();
    let mut arrivals = actor_rng(params.seed, u64::MAX);
    let mut index = 0;
    loop {
        let wait = Duration::from_secs_f64(exponential_secs(&mut arrivals, mean));
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = &mut done => break,
        }
        sessions.spawn(run_session(index, url.clone(), params.clone(), ledger.clone()));
        index += 1;
    }
    let mut records = Vec::new();
    while let Some(joined) = sessions.join_next().await {
        match joined {
            Ok(record) => records.push(record),
            Err(error) => warn!(%error, "session task failed"),
        }
    }
    records.sort_by_key(|record| record.sample.index);
    records
}

/// One node whose graph subscription consumer pauses once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SlowConsumer {
    /// Index among the node subscribers (always one of the sampled nodes, so its other subscriptions are matched).
    pub node: usize,
    /// Pause start, measured from when the nodes are released.
    pub pause_after: Duration,
    pub pause: Duration,
}

/// Pause long enough to fill the hub queue of the graph subscription at the expected event rate: the queue depth
/// divided by the rate, where the rate is `GRAPH_ITEMS_PER_NODE x nodes` items spread over the node arrival window.
/// It is capped at half the arrival window, so that the consumer resumes while the run is still going.
pub fn default_slow_pause_secs(nodes: usize, spread_secs: u64) -> u64 {
    let items_per_second = (GRAPH_ITEMS_PER_NODE * nodes as u64) as f64 / spread_secs.max(1) as f64;
    let to_fill = (HUB_SLOT_QUEUE_CAPACITY as f64 / items_per_second).ceil() as u64;
    to_fill.min((spread_secs / 2).max(1))
}

/// Whether the graph subscription can receive enough items over the whole run to fill the hub queue at all.
pub fn overflow_reachable(nodes: usize) -> bool {
    GRAPH_ITEMS_PER_NODE * nodes as u64 > HUB_SLOT_QUEUE_CAPACITY
}

/// Which node subscribers pause and when: `pct` percent of the sampled nodes (at least one when `pct` is above 0),
/// picked and timed from the run seed, so the schedule repeats with the same seed. Pause starts are uniform over the
/// node arrival window minus the pause, so every pause ends within the window.
pub fn slow_consumer_schedule(
    seed: u64,
    sampled_nodes: usize,
    nodes: usize,
    pct: f64,
    spread_secs: u64,
    pause: Duration,
) -> Vec<SlowConsumer> {
    if pct <= 0.0 || sampled_nodes == 0 {
        return Vec::new();
    }
    let count = (((nodes as f64) * pct / 100.0).ceil() as usize).clamp(1, sampled_nodes);
    let mut rng = actor_rng(seed, u64::MAX - 2);
    let mut candidates: Vec<usize> = (0..sampled_nodes).collect();
    let mut picked = Vec::with_capacity(count);
    for _ in 0..count {
        let at = rng.random_range(0..candidates.len());
        picked.push(candidates.swap_remove(at));
    }
    picked.sort_unstable();
    picked
        .into_iter()
        .map(|node| SlowConsumer {
            node,
            pause_after: Duration::from_secs_f64(
                rng.random_range(0.0..=(spread_secs as f64 - pause.as_secs_f64()).max(0.0)),
            ),
            pause,
        })
        .collect()
}

/// What happened to one slow node.
#[derive(Clone, Debug, Serialize)]
pub struct SlowNodeReport {
    pub node: usize,
    pub pause_after_secs: f64,
    pub pause_secs: f64,
    /// Items of the slow subscription received before the pause started and when it ended.
    pub items_before_pause: usize,
    pub items_at_resume: usize,
    /// The client reported the subscription as lagging (its queue overflowed and events were dropped).
    pub split_detected: bool,
    /// Seconds from the resume until the lag was first seen; `None` without a split.
    pub lagged_after_resume_secs: Option<f64>,
    /// Seconds from the resume until the subscription recovered on its own connection; `None` without a split.
    pub recovered_after_resume_secs: Option<f64>,
    /// Connections the server accepted for the slow subscription before the pause and at the end of the run.
    pub connections_before: u64,
    pub connections_after: u64,
    /// Items of the slow subscription in the burst that follows the resume: the drained queue and, after a split,
    /// the replay on the new connection.
    pub burst_items_after_resume: usize,
    /// Items the node's other subscriptions received while the consumer was paused, per kind. They share the
    /// connection, so they must keep arriving.
    pub sibling_items_during_pause: BTreeMap<SubscriptionKind, usize>,
}

/// Slow consumers of a run.
#[derive(Clone, Debug, Serialize)]
pub struct SlowConsumerReport {
    pub slow_kind: SubscriptionKind,
    pub queue_capacity: u64,
    pub pause_secs: u64,
    /// Whether the run delivers enough items on the slow subscription to fill the queue at all. When false no
    /// overflow, and so no split, can be provoked by pausing at this size.
    pub overflow_reachable: bool,
    pub nodes: Vec<SlowNodeReport>,
    /// Slow nodes whose client reported the lag, that is, whose subscription moved to a connection of its own.
    pub split_count_client: usize,
}

/// Pauses the graph consumer of one node and watches the health of its subscription until `stop` fires.
async fn run_slow_consumer(
    slow: SlowConsumer,
    shared: Arc<ObserverShared>,
    released_at: Instant,
    mut stop: watch::Receiver<bool>,
) -> SlowNodeReport {
    let kind = SubscriptionKind::Graph;
    let handle = shared.health_of(kind);
    let count_items = |kinds: &BTreeMap<SubscriptionKind, Vec<Instant>>, which: SubscriptionKind| {
        kinds.get(&which).map(Vec::len).unwrap_or_default()
    };
    let connections = |handle: &Option<SubscriptionHealthHandle>| handle.as_ref().map(|h| h.get().connections);

    // Every wait also watches the stop signal, so a run that ends early does not sit out the pause schedule.
    let mut interrupted = tokio::select! {
        _ = tokio::time::sleep_until((released_at + slow.pause_after).into()) => false,
        _ = stop.changed() => true,
    };
    let connections_before = connections(&handle).unwrap_or_default();
    let paused_at = Instant::now();
    let items_before_pause = shared.items.lock().map(|i| count_items(&i, kind)).unwrap_or_default();
    if !interrupted {
        shared.gate.send_replace(Some(kind));
        interrupted = tokio::select! {
            _ = tokio::time::sleep(slow.pause) => false,
            _ = stop.changed() => true,
        };
    }
    let resumed_at = Instant::now();
    shared.gate.send_replace(None);
    let items_at_resume = shared.items.lock().map(|i| count_items(&i, kind)).unwrap_or_default();

    let mut lagged_at = None;
    let mut recovered_at = None;
    while !interrupted {
        if let Some(health) = handle.as_ref().map(SubscriptionHealthHandle::get) {
            let lagged = health.last_problem == Some(SubscriptionProblem::Lagged);
            if lagged && lagged_at.is_none() {
                lagged_at = Some(Instant::now());
            }
            if lagged_at.is_some() && recovered_at.is_none() && health.is_healthy() {
                recovered_at = Some(Instant::now());
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(SLOW_POLL_INTERVAL) => {}
            _ = stop.changed() => interrupted = true,
        }
    }

    let items = shared.items.lock().map(|i| i.clone()).unwrap_or_default();
    let after_resume: Vec<Instant> = items
        .get(&kind)
        .map(|times| times.iter().filter(|time| **time >= resumed_at).copied().collect())
        .unwrap_or_default();
    let (burst_items_after_resume, _) = leading_burst(&after_resume, REPLAY_GAP);
    let sibling_items_during_pause = items
        .iter()
        .filter(|(other, _)| **other != kind)
        .map(|(other, times)| {
            (
                *other,
                times
                    .iter()
                    .filter(|time| **time >= paused_at && **time < resumed_at)
                    .count(),
            )
        })
        .collect();
    let since_resume = |at: Option<Instant>| at.map(|at| at.saturating_duration_since(resumed_at).as_secs_f64());
    SlowNodeReport {
        node: slow.node,
        pause_after_secs: slow.pause_after.as_secs_f64(),
        pause_secs: slow.pause.as_secs_f64(),
        items_before_pause,
        items_at_resume,
        split_detected: lagged_at.is_some(),
        lagged_after_resume_secs: since_resume(lagged_at),
        recovered_after_resume_secs: since_resume(recovered_at),
        connections_before,
        connections_after: connections(&handle).unwrap_or_default(),
        burst_items_after_resume,
        sibling_items_during_pause,
    }
}

/// What the nodes' own subscriptions saw.
#[derive(Clone, Debug, Serialize)]
pub struct NodeSubscriberReport {
    pub nodes: usize,
    /// Nodes whose events were matched; the others only count items and problems.
    pub sampled: usize,
    /// Events matched against the sampled nodes.
    pub events: EventReport,
    /// First item and initial replay each node saw at startup, over all nodes.
    pub per_kind: BTreeMap<SubscriptionKind, KindCost>,
    /// Items received per node and subscription kind over the run, over all nodes.
    pub items_per_node: BTreeMap<SubscriptionKind, NumberStats>,
    pub stream_errors: u64,
    pub stream_ends: u64,
    pub open_failures: u64,
    pub health_failures: u64,
    /// Nodes with more connections than subscriptions, so at least one subscription reconnected.
    pub nodes_with_reconnects: usize,
}

fn build_node_report(nodes: &[Observer], sampled: usize, events: EventReport) -> NodeSubscriberReport {
    let mut costs: BTreeMap<SubscriptionKind, CostSamples> = BTreeMap::new();
    let mut items: BTreeMap<SubscriptionKind, Vec<f64>> = BTreeMap::new();
    let mut report = NodeSubscriberReport {
        nodes: nodes.len(),
        sampled,
        events,
        per_kind: BTreeMap::new(),
        items_per_node: BTreeMap::new(),
        stream_errors: 0,
        stream_ends: 0,
        open_failures: 0,
        health_failures: 0,
        nodes_with_reconnects: 0,
    };
    for node in nodes {
        let observer = node.report();
        report.stream_errors += observer.stream_errors;
        report.stream_ends += observer.stream_ends;
        report.open_failures += observer.open_failures;
        report.health_failures += observer.health_failures;
        if observer.connections > node.kinds.len() as u64 {
            report.nodes_with_reconnects += 1;
        }
        for (kind, sample) in node.kind_samples() {
            let entry = costs.entry(kind).or_default();
            entry.0.extend(sample.first_item_ms);
            entry.1.push(sample.replay_items as f64);
            entry.2.extend(sample.replay_ms);
            items.entry(kind).or_default().push(sample.items as f64);
        }
    }
    report.per_kind = costs
        .into_iter()
        .map(|(kind, (first, replay_items, replay))| {
            (
                kind,
                KindCost {
                    first_item_ms: NumberStats::from_values(first),
                    replay_items: NumberStats::from_values(replay_items),
                    replay_ms: NumberStats::from_values(replay),
                },
            )
        })
        .collect();
    report.items_per_node = items
        .into_iter()
        .map(|(kind, values)| (kind, NumberStats::from_values(values)))
        .collect();
    report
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

    let started_at = OffsetDateTime::now_utc();
    let started = Instant::now();
    let metrics_scraper = match &params.metrics_url {
        Some(metrics_url) => {
            // `auto` follows the stack, whose published port is only known at run time.
            let target = if metrics_url == "auto" {
                format!(
                    "{}/metrics",
                    fixture.config().bloklid_url().as_str().trim_end_matches('/')
                )
            } else {
                metrics_url.clone()
            };
            Some(MetricsScraper::start(target).await)
        }
        None => None,
    };

    let url = fixture.config().bloklid_url().clone();
    let observers: Vec<Observer> = (0..params.observers)
        .map(|index| {
            Observer::start(
                url.clone(),
                observer_kinds(index, params.subs_per_client),
                params.unmerged,
            )
        })
        .collect();
    // Like a hoprd node, each node holds its six subscriptions on one client before its first transaction.
    let mut node_observers: Vec<Observer> = if params.node_subscribers {
        (0..params.nodes)
            .map(|_| Observer::start(url.clone(), SubscriptionKind::NODE.to_vec(), false))
            .collect()
    } else {
        Vec::new()
    };
    let sampled_nodes = if params.node_subscribers {
        params.sampled_nodes()
    } else {
        0
    };
    let slow_pause = Duration::from_secs(
        params
            .slow_consumer_pause_secs
            .unwrap_or_else(|| default_slow_pause_secs(params.nodes, params.spread_secs)),
    );
    let slow_schedule = slow_consumer_schedule(
        params.seed,
        sampled_nodes,
        params.nodes,
        params.slow_consumer_pct,
        params.spread_secs,
        slow_pause,
    );
    for slow in &slow_schedule {
        node_observers[slow.node].ignored_owed = Some(SubscriptionKind::Graph);
    }
    if !slow_schedule.is_empty() && !overflow_reachable(params.nodes) {
        warn!(
            nodes = params.nodes,
            queue = HUB_SLOT_QUEUE_CAPACITY,
            "the graph subscription cannot receive enough items at this size to fill the hub queue; no split is \
             expected"
        );
    }
    let waiting: Vec<&Observer> = observers.iter().chain(node_observers.iter()).collect();
    if !waiting.is_empty() {
        wait_for_observers(&waiting, Duration::from_secs(params.ready_timeout_secs)).await?;
        tokio::time::sleep(Duration::from_secs(params.ready_grace_secs)).await;
    }
    info!(
        observers = observers.len(),
        node_subscribers = node_observers.len(),
        churn = params.churn_mode(),
        "continuous subscriptions connected"
    );
    // Observers whose events are matched: the continuous ones and the sampled node subscribers.
    let tracked: Vec<&Observer> = observers
        .iter()
        .chain(node_observers.iter().take(sampled_nodes))
        .collect();

    let released_at = Instant::now();
    let (slow_stop, slow_stop_rx) = watch::channel(false);
    let slow_tasks: Vec<JoinHandle<SlowNodeReport>> = slow_schedule
        .iter()
        .map(|slow| {
            tokio::spawn(run_slow_consumer(
                *slow,
                node_observers[slow.node].shared.clone(),
                released_at,
                slow_stop_rx.clone(),
            ))
        })
        .collect();

    let ledger: Ledger = Arc::default();
    let node_states: Vec<watch::Sender<NodeState>> =
        nodes.iter().map(|_| watch::channel(NodeState::Pending).0).collect();
    let start_offsets = node_start_offsets(params.seed, nodes.len(), params.spread_secs);
    let handles: Vec<JoinHandle<Result<()>>> = nodes
        .iter()
        .enumerate()
        .map(|(index, owner)| {
            let peer_index = (index + 1) % nodes.len();
            tokio::spawn(run_node(
                NodeSchedule {
                    index,
                    start_after: start_offsets[index],
                },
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

    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let sessions_task = params
        .churn_mode()
        .then(|| tokio::spawn(run_sessions(url.clone(), params.clone(), ledger.clone(), done_rx)));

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

    // Stop new sessions; the running ones finish their hold and are then collected.
    let _ = done_tx.send(());
    let session_records = match sessions_task {
        Some(task) => task.await.context("session task failed")?,
        None => Vec::new(),
    };

    let expected = ledger.lock().map(|events| events.clone()).unwrap_or_default();
    if !tracked.is_empty() {
        let deadline = Instant::now() + Duration::from_secs(params.drain_secs);
        while missing_events(&expected, &tracked) > 0 && Instant::now() < deadline {
            tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
        }
    }

    let _ = slow_stop.send(true);
    let mut slow_reports = Vec::new();
    for task in slow_tasks {
        match task.await {
            Ok(report) => slow_reports.push(report),
            Err(error) => warn!(%error, "slow consumer task failed"),
        }
    }
    let slow_consumers = (!slow_schedule.is_empty()).then(|| SlowConsumerReport {
        slow_kind: SubscriptionKind::Graph,
        queue_capacity: HUB_SLOT_QUEUE_CAPACITY,
        pause_secs: slow_pause.as_secs(),
        overflow_reachable: overflow_reachable(params.nodes),
        split_count_client: slow_reports.iter().filter(|report| report.split_detected).count(),
        nodes: slow_reports,
    });

    // Let the server notice the disconnected sessions before the steady-state connection count is taken.
    let metrics = match metrics_scraper {
        Some(scraper) => {
            tokio::time::sleep(Duration::from_secs(5)).await;
            scraper.finish().await
        }
        None => None,
    };

    let view = |observer: &Observer| -> ObserverView { (observer.owed_kinds(), observer.snapshot(), None) };
    let snapshot: Vec<ObserverView> = observers.iter().map(view).collect();
    let events = build_event_report(&expected, &snapshot);
    let node_subscribers = params.node_subscribers.then(|| {
        let node_views: Vec<ObserverView> = node_observers.iter().take(sampled_nodes).map(view).collect();
        build_node_report(
            &node_observers,
            sampled_nodes,
            build_event_report(&expected, &node_views),
        )
    });
    let sessions = params
        .churn_mode()
        .then(|| build_session_report(&session_records, &expected, &params));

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
        started_at: started_at
            .format(&Rfc3339)
            .context("failed to format load run start time")?,
        duration_secs: started.elapsed().as_secs_f64(),
        node_failures,
        observers: observers.iter().map(Observer::report).collect(),
        events,
        node_subscribers,
        sessions,
        slow_consumers,
        metrics,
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
            (
                vec![SubscriptionKind::SafeDeployments, SubscriptionKind::Accounts],
                one,
                None,
            ),
            (vec![SubscriptionKind::Accounts], two, None),
            (vec![SubscriptionKind::Channels], Arrivals::new(), None),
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
    fn silent_kinds_lists_kinds_without_any_received_event() {
        let mut report = EventReport::default();
        report.per_kind.insert(
            SubscriptionKind::Channels,
            EventCounts {
                expected: 3,
                received: 0,
                missing: 3,
            },
        );
        report.per_kind.insert(
            SubscriptionKind::Accounts,
            EventCounts {
                expected: 3,
                received: 2,
                missing: 1,
            },
        );
        report
            .per_kind
            .insert(SubscriptionKind::SafeDeployments, EventCounts::default());

        assert_eq!(report.silent_kinds(), vec![SubscriptionKind::Channels]);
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
    fn session_arrival_rate_follows_concurrency_and_session_length() {
        let params = LoadParams {
            nodes: 200,
            observers: 0,
            observer_session_min_secs: 30,
            observer_session_max_secs: 40,
            observer_concurrency_pct: 10.0,
            node_subscribers: false,
            node_subscriber_sample_pct: 10.0,
            subs_per_client: 2,
            spread_secs: 30,
            step_delay_secs: 5,
            seed: 1,
            drain_secs: 60,
            ready_timeout_secs: 30,
            unmerged: false,
            ready_grace_secs: 3,
            peer_wait_margin_secs: 210,
            metrics_url: None,
            slow_consumer_pct: 0.0,
            slow_consumer_pause_secs: None,
        };
        assert!(params.churn_mode());
        assert_eq!(params.session_concurrency(), 20.0);
        assert_eq!(params.mean_arrival_interval_secs(), 1.75);
        let tiny = LoadParams {
            nodes: 10,
            observer_concurrency_pct: 1.0,
            ..params
        };
        assert_eq!(tiny.session_concurrency(), 1.0);
    }

    #[test]
    fn slow_consumer_schedule_is_reproducible_and_stays_among_the_sampled_nodes() {
        let pause = Duration::from_secs(60);
        let first = slow_consumer_schedule(9, 25, 250, 5.0, 300, pause);

        assert_eq!(first, slow_consumer_schedule(9, 25, 250, 5.0, 300, pause));
        assert_ne!(first, slow_consumer_schedule(10, 25, 250, 5.0, 300, pause));
        // 5% of 250 nodes is 13, drawn without repetition from the 25 sampled nodes.
        assert_eq!(first.len(), 13);
        assert!(first.windows(2).all(|pair| pair[0].node < pair[1].node));
        assert!(
            first
                .iter()
                .all(|slow| slow.node < 25 && slow.pause_after <= Duration::from_secs(240))
        );
        assert!(slow_consumer_schedule(9, 25, 250, 0.0, 300, pause).is_empty());
        assert_eq!(slow_consumer_schedule(9, 5, 250, 100.0, 300, pause).len(), 5);
    }

    #[test]
    fn the_queue_only_fills_at_large_sizes() {
        assert!(!overflow_reachable(1000));
        assert!(overflow_reachable(5000));
        assert_eq!(default_slow_pause_secs(1000, 1200), 600);
    }

    #[test]
    fn node_start_offsets_are_reproducible_and_poisson_like() {
        let first = node_start_offsets(7, 1000, 1200);
        assert_eq!(first, node_start_offsets(7, 1000, 1200));
        assert_ne!(first, node_start_offsets(8, 1000, 1200));
        assert!(first.windows(2).all(|pair| pair[0] <= pair[1]));
        let last = first.last().expect("offsets").as_secs_f64();
        assert!((1000.0..1400.0).contains(&last), "last start at {last}");
    }

    #[test]
    fn owed_window_leaves_out_setup_and_the_in_flight_tail() {
        let base = Instant::now();
        let (start, end) = owed_window(base, base + Duration::from_secs(40), Duration::from_secs(3)).unwrap();
        assert_eq!(start, base + Duration::from_secs(3));
        assert_eq!(end, base + Duration::from_secs(25));
        assert!(owed_window(base, base + Duration::from_secs(16), Duration::from_secs(3)).is_none());
    }

    #[test]
    fn leading_burst_stops_at_the_first_gap() {
        let base = Instant::now();
        let times = [base + ms(30), base, base + ms(100), base + ms(2000), base + ms(2050)];
        assert_eq!(leading_burst(&times, ms(500)), (3, Some(base + ms(100))));
        assert_eq!(leading_burst(&[], ms(500)), (0, None));
    }

    #[test]
    fn session_only_owes_events_inside_its_window() {
        let base = Instant::now();
        let event = |key: &str, at: u64| ExpectedEvent {
            key: key.into(),
            kind: SubscriptionKind::Accounts,
            tx_hash: None,
            sent_at: base + ms(at),
        };
        let expected = vec![event("before", 100), event("inside", 5_000), event("late", 30_000)];
        let arrivals = Arrivals::from([("inside".to_string(), vec![base + ms(9_000)])]);
        let window = Some((base + ms(3_000), base + ms(20_000)));

        let report = build_event_report(&expected, &[(vec![SubscriptionKind::Accounts], arrivals, window)]);

        assert_eq!(
            report.totals,
            EventCounts {
                expected: 1,
                received: 1,
                missing: 0
            }
        );
        assert_eq!(report.latency.p50_ms, Some(4_000.0));
    }

    #[test]
    fn number_stats_use_nearest_rank() {
        let stats = NumberStats::from_values(vec![3.0, 1.0, 2.0, 10.0]);
        assert_eq!(
            (stats.count, stats.p50, stats.p95, stats.max),
            (4, Some(2.0), Some(10.0), Some(10.0))
        );
        assert_eq!(NumberStats::from_values(vec![]), NumberStats::default());
    }

    #[test]
    fn params_reject_unusable_values() {
        let valid = LoadParams {
            nodes: 50,
            observers: 5,
            observer_session_min_secs: 30,
            observer_session_max_secs: 45,
            observer_concurrency_pct: 1.0,
            node_subscribers: false,
            node_subscriber_sample_pct: 10.0,
            subs_per_client: 2,
            spread_secs: 30,
            step_delay_secs: 5,
            seed: 1,
            drain_secs: 60,
            ready_timeout_secs: 30,
            unmerged: false,
            ready_grace_secs: 3,
            peer_wait_margin_secs: 210,
            metrics_url: None,
            slow_consumer_pct: 0.0,
            slow_consumer_pause_secs: None,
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
                observer_concurrency_pct: 0.0,
                ..valid.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            LoadParams {
                observer_session_min_secs: 50,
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
