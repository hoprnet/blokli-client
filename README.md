# Blokli Client

[![codecov](https://codecov.io/gh/hoprnet/blokli-client/branch/main/graph/badge.svg)](https://codecov.io/gh/hoprnet/blokli-client)

This repository contains the Rust client library for Blokli's GraphQL API and transaction endpoints.

## Using the Client

The main entry point is `BlokliClient`. Query, subscription, and transaction methods are provided by traits, so import the trait for the API
family you want to use:

```rust
use blokli_client::{BlokliClient, BlokliClientConfig, BlokliQueryClient};

async fn query_version() -> Result<String, Box<dyn std::error::Error>> {
    let client = BlokliClient::new(
        "https://blokli.example.org".parse()?,
        BlokliClientConfig::default(),
    );

    Ok(client.query_version().await?)
}
```

Common public items are re-exported at the crate root:

- `BlokliQueryClient`: one-shot GraphQL queries
- `BlokliSubscriptionClient`: SSE-backed subscriptions; long-running ones share one SSE connection per client
- `BlokliTransactionClient`: signed transaction submission and tracking
- selector types such as `AccountSelector`, `ChannelSelector`, `SafeSelector`, `ServiceSelector`, and `TicketSelector`
- response models under `blokli_client::types`

Full API documentation, including advanced configuration such as timeouts, subscriptions, transactions, and DNS overrides, is available on
[docs.rs](https://docs.rs/blokli-client).

### Subscriptions

Subscriptions reconnect automatically with no retry limit. Use a `subscribe_*_with_health` method to also get a `SubscriptionHealthHandle`
that reports the subscription's status. Keepalive messages keep a quiet subscription healthy.

When using subscriptions:

- Blokli sends its current snapshot after each reconnect. Handle repeated items safely, for example by updating existing records by key.
- To reduce log noise and avoid logging event data, set `eventsource_client=error` in your log filter. The client's health logs use
  `blokli_client`.

See the `health` module on [docs.rs](https://docs.rs/blokli-client) for status details and stall settings.

## EEZ Backend (prototype)

The `eez` feature (off by default) adds `blokli_client::eez::EezClient`, which implements the client traits against the `hopr_*` JSON-RPC
API of an EEZ node and verifies the storage proofs of every answer. The module documentation lists what is not proven and how it differs
from Blokli. By default the client trusts the headers of the node it talks to, which is not trustless.

The feature path-depends on the `eez-hopr-rpc` and `eez-native` crates of a sibling `eez-rollup0` worktree
(`../../eez/repos/eez-rollup0.worktrees/hopr-rpc`). Cargo reads those manifests even with the feature off, so the workspace does not build
without that checkout, and Nix builds, CI and publishing do not work with it.

`EezClient::verification_stats()` tells how much was verified (block, hash, state root, tier, values and proofs checked, time taken and the
last rejection), and `EezClient::at_block()` makes several queries read the same block.

The `demo` feature (off by default, implies `eez`) adds `EezClient::set_tamper()`, which corrupts one storage proof value of every answer to
show that the client rejects it. It is for demonstrations only and must not be enabled in a real client.

```bash
cargo test -p blokli-client --features eez
cargo test -p blokli-client --features demo
```

## Components

- `client/`: `blokli-client` library, Cynic GraphQL types, query helpers, subscriptions, transactions, and test utilities
- `inspector/`: CLI helper for inspecting a running Blokli instance through the client
- `tests/integration/`: client integration tests against a running Blokli-compatible environment

## Development

This project uses [just](https://github.com/casey/just) as a command runner and
[Nix Flakes](https://nix.dev/manual/nix/2.30/command-ref/new-cli/nix3-flake.html#description) for the development environment.

Enter the Nix development environment:

```bash
nix develop
```

Build the workspace:

```bash
just build
```

Run unit tests:

```bash
just test
```

Format, lint, and check compilation:

```bash
just quick
```

Run the inspector:

```bash
just run-inspector --help
```

## Test Utilities

The `testing` feature exposes an in-memory test client:

```toml
blokli-client = { version = "...", features = ["testing"] }
```

`BlokliTestClient` implements the same query, subscription, and transaction traits as `BlokliClient`, backed by a `BlokliTestState`. Tests
can provide a `BlokliTestStateMutator` to model the effects of submitted signed transactions without running a Blokli service.

## GraphQL Schema

The client code generation schema lives at `client/target-api-schema.graphql`.

When the upstream Blokli API schema changes, update this file and regenerate/check the client by running:

```bash
just quick
```

## Testing

Run all non-integration tests:

```bash
just test
```

Run a specific package:

```bash
just test-package blokli-client
just test-package blokli-inspector
```

Run integration tests:

```bash
BLOKLI_TEST_REMOTE_IMAGE='europe-west3-docker.pkg.dev/hoprassociation/docker-images/bloklid-anvil:latest' \
  nix run .#test-integration
```

The command builds a cacheable Nextest archive, pulls the self-contained `bloklid-anvil` image, and runs one isolated container per test
binary. The image embeds Anvil, deployed HOPR contracts, and Blokli. Replace `<digest>` with the immutable digest to test; explicitly
setting `BLOKLI_TEST_REMOTE_IMAGE` overrides the pinned default image.

### Load test

`tests/integration/tests/blokli_load.rs` holds an `#[ignore]`d load scenario that the integration job never runs. Simulated nodes (EOA +
Safe, real Anvil transactions) run the safe, announce, approve, open channel, initiate and finalize closure lifecycle on a randomized
schedule. Every node holds the six subscriptions a hoprd node holds, and external observers are short sessions that connect, subscribe, hold
for 30 to 45 s and disconnect, arriving over the run. The run writes one JSON file with the parameters, the p50/p95/p99 delay between each
transaction and the matching subscription event, the expected, received and missing event counts, the per-observer stream errors, stream
ends and connection counts, the image and the client commit.

```bash
BLOKLI_TEST_REMOTE_IMAGE='europe-west3-docker.pkg.dev/hoprassociation/docker-images/bloklid-anvil:latest' \
  LOAD_NODES=50 LOAD_RESULT_PATH=load-result.json \
  just load-test
```

The recipe sets `ANVIL_ACCOUNTS` to `LOAD_NODES + 1` and `ANVIL_BLOCK_TIME` to `2.5` unless they are already set. It also sets
`BLOKLI_DEPLOY_CURVY=false` (the load scenario does not use Curvy, and this skips the Curvy contract deployment) and
`BLOKLI_TEST_READINESS_TIMEOUT_SECS=600` (default 120). Image startup deploys the contracts with about forty sequential transactions, each
waiting for a block, so it takes roughly 40 times the block time: about 100 s at 2.5 s, several minutes under amd64 emulation. Raise
`BLOKLI_TEST_READINESS_TIMEOUT_SECS` for slower blocks or hosts. Use `BLOKLI_TEST_IMAGE` (default `bloklid-anvil:integration-test`) to run
an image that is already tagged locally; it is passed to `docker compose` as `BLOKLID_IMAGE`. Parameters (environment variables):
`LOAD_NODES` (50), `LOAD_OBSERVERS` (unset: churn sessions; when set, that many continuous observers instead, as in earlier versions),
`LOAD_SUBS_PER_CLIENT` (2, at most 3: channels, accounts, safe deployments), `LOAD_SPREAD_SECS` (30, nodes start as a Poisson process at
`LOAD_NODES` per this many seconds; 1.2 s per node gives about 0.8 starts per second), `LOAD_STEP_DELAY_SECS` (5, mean of the exponential
pause between actions, capped at six times the mean), `LOAD_SEED` (random; recorded in the report, repeat a schedule by setting it),
`LOAD_DRAIN_SECS` (60, wait for late events), `LOAD_READY_TIMEOUT_SECS` (30, wait for every observer subscription to connect before the
nodes start), `LOAD_READY_GRACE_SECS` (3, extra wait after that, because a connection is counted when the response headers arrive, before
the server is known to have registered the subscription), `LOAD_PEER_WAIT_MARGIN_SECS` (60 + 3 per node, slack when a node waits for its
peer to announce), `LOAD_RESULT_PATH` (`load-result.json`). The Anvil settings can also be changed for other runs through `ANVIL_ACCOUNTS`,
`ANVIL_BALANCE` and `ANVIL_BLOCK_TIME`.

Observer sessions (churn mode, used when `LOAD_OBSERVERS` is not set): sessions arrive as a Poisson process over the node-activity window.
`LOAD_OBSERVER_CONCURRENCY_PCT` (1) is the average number of simultaneously connected sessions as a percentage of `LOAD_NODES` (at least
one); the arrival rate is that concurrency divided by the mean session length, which is drawn from `LOAD_OBSERVER_SESSION_MIN_SECS` (30) to
`LOAD_OBSERVER_SESSION_MAX_SECS` (45). Each session creates its own `BlokliClient`, subscribes (`LOAD_SUBS_PER_CLIENT` kinds), waits for its
connections, holds, and drops the client. A session only owes events submitted after it was ready (plus `LOAD_READY_GRACE_SECS`) and at
least 15 s before it disconnected (event latency tails reach about 11 s), so events in flight at the end are not counted missing. The
initial replay is not a latency sample. `sessions` in the JSON holds, per subscription kind, the time from connecting to the first item, the
number of items of the initial replay (the leading burst of items with gaps below 500 ms, so a live burst right behind it is counted into
it) and the time until it ended, as p50/p95/max, plus one sample per session including the number of nodes announced when it connected, so
the replay size can be read against the chain state.

Node subscribers (default on, `LOAD_NODE_SUBSCRIBERS=0` switches them off): each node opens one client with the six subscriptions of the
hoprd connector (accounts, channel graph, ticket parameters, services, service types, service registry config) before its first transaction
and waits for the connections. Every node receives every account and channel event, so deliveries grow with nodes times events.
`LOAD_NODE_SUBSCRIBER_SAMPLE_PCT` (10, at least one node) of the nodes are matched against every account and channel event; the others only
count items and problems. `node_subscribers` in the JSON has the matched events and latency, the first item and replay every node saw at
startup (nodes subscribe on an empty chain, so for accounts and channels the first item is the first live event), items per node, stream
errors, stream ends, open failures, health failures and the number of nodes with reconnects. Not mirrored from the connector: the registry
read before subscribing, the initial chain value queries, the connection sync wait, the health and channel reconciliation timers, the
transaction sequencer's nonce and gas queries, and safe deployment subscriptions.

Clients and timeouts. Observers and node subscribers use the connector's production settings: 3 s request timeout and 30 s SSE reconnect
timeout. Nodes submit transactions like the connector, with a submit request that returns a tracking id and the tracking subscription
(`BLOKLI_TEST_TRACK_SUBMISSIONS`, set by `just load-test`), so the confirmation wait does not count against the request timeout. The fixture
client that nodes use for submissions and queries gets its timeout from `BLOKLI_TEST_CLIENT_TIMEOUT_SECS` (default 10 s for the other
integration tests, 3 s in `just load-test`). Stack startup timeouts are not production values. The compose file's 15 s unmined transaction
timeout (a test override of the 45 s production value) makes Blokli report `Timeout` for transactions that wait longer than that for a
block, which tracked submissions hit at a few hundred nodes; `just load-test` sets `BLOKLI_API_TRANSACTIONS_UNMINED_TIMEOUT` to the
production 45 s.

Images and block time. `BLOKLI_TEST_USE_LOCAL_IMAGE=1` uses the image tag `BLOKLI_TEST_IMAGE` that already exists locally, without loading
`result` or pulling. `BLOKLI_EXPECTED_BLOCK_TIME_MS` is handed to bloklid only when set; an image that supports the override then assumes
the same block time as anvil. With `BLOKLI_IMAGE_HAS_BLOCK_TIME_OVERRIDE=1`, `just load-test` sets it to `ANVIL_BLOCK_TIME` times 1000. The
stock image ignores it and keeps assuming a 1 s block time.

Metrics. When `LOAD_METRICS_URL` points at bloklid's Prometheus endpoint (`auto` uses the stack's own `/metrics`), the harness scrapes it at
the start, every 5 s and at the end, and adds a `metrics` object to the report: peaks of `blokli_subscription_connections`,
`blokli_subscriptions_active` and `blokli_event_bus_fill_ratio`, deltas of `blokli_subscription_events_delivered_total` and
`blokli_subscription_events_lost_total`, and the `blokli_subscription_event_latency_seconds` count, sum and p50/p95/p99 estimated from its
buckets. Metrics the image does not expose are left out; a failing first scrape disables the feature for the run.

Slow consumers. `LOAD_SLOW_CONSUMER_PCT` (default 0) makes that percentage of the node subscribers (at least one, at most the sampled nodes,
so their other subscriptions stay matched) pause the consumer of their graph subscription once, at a random time, and then read again at
normal speed; `LOAD_SLOW_CONSUMER_PAUSE_SECS` sets the pause. Which nodes pause and when comes from `LOAD_SEED` and is in the report under
`slow_consumers`. The client's subscription hub queues 16,384 items per subscription on the shared connection (in
`client/src/client/subscription_hub.rs`); a subscription that falls that far behind loses events and moves to a connection of its own, where
the server replays its state. The default pause is the queue depth divided by the expected graph item rate (about four items per node over
the arrival window), capped at half the arrival window so the consumer resumes during the run. Because a graph subscription receives only
about four items per node over a whole run, the queue can only fill at roughly 4,100 nodes or more; the report says so in
`overflow_reachable`, and below that size no split happens (the run then shows that nothing changes). The client signals a split through the
subscription health: `last_problem` becomes `Lagged` and the status recovers on the new connection, which the harness polls every 250 ms
(`split_detected`, `lagged_after_resume_secs`, `recovered_after_resume_secs`, `connections_before`/`connections_after`). The report also has
the items the node's other subscriptions received during the pause (`sibling_items_during_pause`), the burst of items of the slow
subscription after the resume (drained queue plus replay), and `split_count_client`. With `LOAD_METRICS_URL` set, the `metrics` object has
`connections_final`, the server's `blokli_subscription_connections` after all sessions are gone (steady state, one connection per node when
nothing split) and `connections_series`, the gauge every 5 s. The graph events of slow nodes are not owed to the event matching, so their
latency is not distorted by the pause; the accounts events of those nodes are, and must all arrive.

Each node funds its channel with a fixed 0.1 wxHOPR, which must stay well below the safe balance because the announcement fee is paid from
it; funding the whole balance makes the channel funding call fail inside the Safe transaction without any visible error. `LOAD_UNMERGED=1`
gives every subscription its own `BlokliClient` and so its own SSE connection instead of merging the subscriptions of an observer.

How to read the result:

- The test writes the report first and then fails only when a node lifecycle failed, no event was received, a kind with expected events
  received none, or an observer, session or node subscription was lost. Missing events and latency are informational in this version; a
  regression gate on them comes later.
- `events.totals.expected` is events times the observers holding that subscription kind, not the number of transactions. `events.per_kind`
  holds counts only; the percentiles are computed over all received events together.
- `observers[]` lists stream errors, stream ends and connections per observer. The harness never re-opens a subscription itself, so a stream
  end or a subscription that could not be opened fails the test. The client does reconnect on its own; reconnects are visible only through
  `connections` (above one per subscription) and `health_failures`. Events published during a reconnect gap are reported as missing.
- `environment.anvil_block_time_secs` is `null` when the stack was not started from this configuration (external stack or explicit URLs),
  because the real value is unknown there. `anvil_accounts` is the number of accounts the stack really has.

Matching limits. Subscription payloads carry no transaction hash or block number, so events are matched by identity: owner chain key for
safe deployments, chain key plus a non-empty multiaddress list for announcements, and channel id plus status for channel updates. An account
subscription also emits for other reasons, so any later update of an announced account would match as well; the first arrival after
submission wins. The latency starts just before the transaction is submitted and therefore includes block inclusion. For safe deployments it
also includes the fixture's confirmation wait and indexer poll, and safes that already existed produce no expectation. Closure is finalized
by retrying until the notice period has elapsed, so the finalize latency starts at the successful attempt. If an attempt is mined but
returns an error (for example a confirmation timeout), the next attempt fails as "already closed" and the node is reported as failed
although the Closed event arrived. Each finalize attempt is bounded by 30 s.

Running it in CI. The `Load test` workflow (`.github/workflows/load-test.yaml`) runs the scenario on the self-hosted `hetzner` machine. It
only starts when triggered by hand (Actions, Load test, Run workflow) and only runs from `main`, because the machine is shared; there is no
schedule. Inputs: the `bloklid-anvil` image (default `latest` from the registry), the node count (50 to 2000), the anvil block time (2.5 s
or 5 s), the mean pause between a node's actions, the seed, and two switches for images that are new enough: `image_has_block_time_override`
(the image understands `BLOKLI_EXPECTED_BLOCK_TIME_MS`; without it bloklid assumes a 1 s block time on anvil whatever the block time input
says) and `scrape_metrics` (the image serves the subscription metrics; they are read from `/metrics` on the API port, and when that endpoint
cannot be read the run goes on and the summary says the metrics were not scraped). The node start window is 1.2 s times the node count.
Production values are used for the client timeouts and the unmined transaction timeout. The job summary shows the headline numbers and the
full result JSON is attached to the run as an artifact. Runs do not overlap: a second run waits for the first. The workflow pulls the
registry image instead of using the image of this repository's nix build, so it tests what is published.

## Repository Layout

- `client/src/api/`: schema-facing GraphQL modules
- `client/src/client/`: public client implementation
- `client/src/errors.rs`: client error types
- `client/tests/`: client unit and mock-server tests
- `inspector/src/`: inspector CLI implementation
- `tests/integration/`: integration test fixtures and test cases

## Useful Commands

```bash
just                 # list available commands
just fmt             # format
just clippy          # lint
just check           # cargo check
just nextest         # run unit tests with nextest
nix build .          # build default Nix package
nix build .#checks.$(nix eval --impure --raw --expr builtins.currentSystem).clippy
```
