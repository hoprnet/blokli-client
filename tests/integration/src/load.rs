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
    path::{Path, PathBuf},
    process::Command,
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use blokli_client::{
    BlokliClient, BlokliClientConfig,
    api::{AccountSelector, BlokliSubscriptionClient, ChannelSelector, types::ChannelStatus},
};
use futures::StreamExt;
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
const ENV_SETTLE_SECS: &str = "LOAD_SETTLE_SECS";
const ENV_RESULT_PATH: &str = "LOAD_RESULT_PATH";
const ENV_CLIENT_COMMIT: &str = "LOAD_CLIENT_COMMIT";

const DEFAULT_RESULT_PATH: &str = "load-result.json";
/// Time given to the channel notice period before closure is finalized.
const CLOSURE_NOTICE_WAIT: Duration = Duration::from_millis(1500);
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
    /// Pause after opening the subscriptions and before the first transaction, in seconds.
    pub settle_secs: u64,
}

impl LoadParams {
    pub fn from_env() -> Result<Self> {
        let params = Self {
            nodes: env_or(ENV_NODES, 50)?,
            observers: env_or(ENV_OBSERVERS, 5)?,
            subs_per_client: env_or(ENV_SUBS_PER_CLIENT, 2)?,
            spread_secs: env_or(ENV_SPREAD_SECS, 30)?,
            step_delay_secs: env_or(ENV_STEP_DELAY_SECS, 5)?,
            drain_secs: env_or(ENV_DRAIN_SECS, 60)?,
            settle_secs: env_or(ENV_SETTLE_SECS, 5)?,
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
    pub anvil_accounts: u32,
    pub anvil_block_time_secs: String,
}

/// The JSON document written at the end of a run.
#[derive(Clone, Debug, Serialize)]
pub struct LoadReport {
    pub params: LoadParams,
    pub environment: RunEnvironment,
    pub started_at: String,
    pub duration_secs: f64,
    /// Nodes whose lifecycle stopped early because an action failed.
    pub node_failures: usize,
    pub events: EventReport,
}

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
type ArrivalSink = Arc<Mutex<Arrivals>>;

fn record_arrival(sink: &ArrivalSink, key: String) {
    let now = Instant::now();
    if let Ok(mut arrivals) = sink.lock() {
        arrivals.entry(key).or_default().push(now);
    }
}

fn record_expected(ledger: &Ledger, event: ExpectedEvent) {
    if let Ok(mut events) = ledger.lock() {
        events.push(event);
    }
}

/// An observer: one `BlokliClient` holding several subscriptions merged on one connection.
struct Observer {
    kinds: Vec<SubscriptionKind>,
    arrivals: ArrivalSink,
    tasks: Vec<JoinHandle<()>>,
}

impl Observer {
    fn start(url: url::Url, kinds: Vec<SubscriptionKind>) -> Self {
        let client = BlokliClient::new(url, BlokliClientConfig::default());
        let arrivals: ArrivalSink = Arc::default();
        let tasks = kinds
            .iter()
            .map(|kind| spawn_subscription(client.clone(), *kind, arrivals.clone()))
            .collect();
        Self { kinds, arrivals, tasks }
    }

    fn snapshot(&self) -> Arrivals {
        self.arrivals
            .lock()
            .map(|arrivals| arrivals.clone())
            .unwrap_or_default()
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

fn spawn_subscription(client: BlokliClient, kind: SubscriptionKind, sink: ArrivalSink) -> JoinHandle<()> {
    tokio::spawn(async move {
        match kind {
            SubscriptionKind::Channels => match client.subscribe_channels(ChannelSelector::default()) {
                Ok(mut stream) => {
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(channel) => {
                                if let Some(key) = channel_key(&channel.concrete_channel_id, &channel.status) {
                                    record_arrival(&sink, key);
                                }
                            }
                            Err(error) => warn!(%error, "channel subscription error"),
                        }
                    }
                }
                Err(error) => warn!(%error, "failed to open channel subscription"),
            },
            SubscriptionKind::Accounts => match client.subscribe_accounts(AccountSelector::Any) {
                Ok(mut stream) => {
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(account) => record_arrival(&sink, account_key(&account.chain_key)),
                            Err(error) => warn!(%error, "account subscription error"),
                        }
                    }
                }
                Err(error) => warn!(%error, "failed to open account subscription"),
            },
            SubscriptionKind::SafeDeployments => match client.subscribe_safe_deployments() {
                Ok(mut stream) => {
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(safe) => record_arrival(&sink, safe_key(&safe.chain_key)),
                            Err(error) => warn!(%error, "safe subscription error"),
                        }
                    }
                }
                Err(error) => warn!(%error, "failed to open safe deployment subscription"),
            },
        }
    })
}

async fn random_pause(max_secs: u64) {
    if max_secs == 0 {
        return;
    }
    let millis = rand::rng().random_range(0..=max_secs * 1000);
    tokio::time::sleep(Duration::from_millis(millis)).await;
}

/// Lifecycle of one simulated node: deploy safe, announce, approve, open a channel to its ring neighbour, then close it.
async fn run_node(
    fixture: IntegrationFixture,
    ledger: Ledger,
    params: LoadParams,
    owner: AnvilAccount,
    peer: AnvilAccount,
    announced: watch::Sender<bool>,
    mut peer_announced: watch::Receiver<bool>,
) -> Result<()> {
    random_pause(params.spread_secs).await;

    let sent_at = Instant::now();
    let safe = fixture.deploy_or_get_safe(&owner, parsed_safe_balance()).await?;
    record_expected(
        &ledger,
        ExpectedEvent {
            key: safe_key(&owner.address.to_string()),
            kind: SubscriptionKind::SafeDeployments,
            tx_hash: None,
            sent_at,
        },
    );

    random_pause(params.step_delay_secs).await;
    let sent_at = Instant::now();
    let tx = fixture.announce_account(&owner, &safe.module_address).await?;
    record_expected(
        &ledger,
        ExpectedEvent {
            key: account_key(&owner.address.to_string()),
            kind: SubscriptionKind::Accounts,
            tx_hash: Some(hex::encode(tx)),
            sent_at,
        },
    );
    announced.send_replace(true);

    random_pause(params.step_delay_secs).await;
    fixture
        .approve(&owner, parsed_safe_balance(), &safe.module_address)
        .await?;

    // The destination must be announced before a channel to it can be opened.
    peer_announced
        .wait_for(|ready| *ready)
        .await
        .context("peer node stopped before announcing")?;

    let channel_id = Hash::from(generate_channel_id(&owner.address, &peer.address)).encode_hex::<String>();
    let steps: [(ChannelStatus, bool); 3] = [
        (ChannelStatus::Open, false),
        (ChannelStatus::PendingToClose, false),
        (ChannelStatus::Closed, true),
    ];
    for (status, wait_for_notice) in steps {
        random_pause(params.step_delay_secs).await;
        if wait_for_notice {
            tokio::time::sleep(CLOSURE_NOTICE_WAIT).await;
        }
        let sent_at = Instant::now();
        let tx = match status {
            ChannelStatus::Open => {
                fixture
                    .open_channel(&owner, &peer, parsed_safe_balance(), &safe.module_address, None)
                    .await?
            }
            ChannelStatus::PendingToClose => {
                fixture
                    .initiate_outgoing_channel_closure(&owner, &peer, &safe.module_address)
                    .await?
            }
            _ => {
                fixture
                    .finalize_outgoing_channel_closure(&owner, &peer, &safe.module_address)
                    .await?
            }
        };
        if let Some(key) = channel_key(&channel_id, &status) {
            record_expected(
                &ledger,
                ExpectedEvent {
                    key,
                    kind: SubscriptionKind::Channels,
                    tx_hash: Some(hex::encode(tx)),
                    sent_at,
                },
            );
        }
    }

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
    info!(
        observers = observers.len(),
        settle_secs = params.settle_secs,
        "observer subscriptions opened"
    );
    tokio::time::sleep(Duration::from_secs(params.settle_secs)).await;

    let ledger: Ledger = Arc::default();
    let announce_flags: Vec<watch::Sender<bool>> = nodes.iter().map(|_| watch::channel(false).0).collect();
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
                announce_flags[index].clone(),
                announce_flags[peer_index].subscribe(),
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
            anvil_accounts: config.anvil_accounts,
            anvil_block_time_secs: config.anvil_block_time.clone(),
        },
        params,
        started_at: started_at.to_rfc3339(),
        duration_secs: started.elapsed().as_secs_f64(),
        node_failures,
        events,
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
    fn params_reject_unusable_values() {
        let valid = LoadParams {
            nodes: 50,
            observers: 5,
            subs_per_client: 2,
            spread_secs: 30,
            step_delay_secs: 5,
            drain_secs: 60,
            settle_secs: 5,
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
