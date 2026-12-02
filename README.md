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

`tests/integration/tests/blokli_load.rs` holds an `#[ignore]`d load scenario that the integration job never runs. Simulated nodes
(EOA + Safe, real Anvil transactions) run the safe, announce, approve, open channel, initiate and finalize closure lifecycle on a
randomized schedule while observer `BlokliClient`s hold merged subscriptions. The run writes one JSON file with the parameters, the
p50/p95/p99 delay between each transaction and the matching subscription event, the expected, received and missing event counts, the
per-observer stream errors, stream ends and connection counts, the image and the client commit.

```bash
BLOKLI_TEST_REMOTE_IMAGE='europe-west3-docker.pkg.dev/hoprassociation/docker-images/bloklid-anvil:latest' \
  LOAD_NODES=50 LOAD_OBSERVERS=5 LOAD_RESULT_PATH=load-result.json \
  just load-test
```

The recipe sets `ANVIL_ACCOUNTS` to `LOAD_NODES + 1` and `ANVIL_BLOCK_TIME` to `2.5` unless they are already set. It also sets `BLOKLI_DEPLOY_CURVY=false` (the load scenario does not use Curvy, and this skips the Curvy contract deployment) and
`BLOKLI_TEST_READINESS_TIMEOUT_SECS=600` (default 120). Image startup deploys the contracts with about forty sequential transactions,
each waiting for a block, so it takes roughly 40 times the block time: about 100 s at 2.5 s, several minutes under amd64 emulation.
Raise `BLOKLI_TEST_READINESS_TIMEOUT_SECS` for slower blocks or hosts. Use
`BLOKLI_TEST_IMAGE` (default `bloklid-anvil:integration-test`) to run an image that is already tagged locally; it is passed to
`docker compose` as `BLOKLID_IMAGE`. Parameters (environment variables): `LOAD_NODES` (50), `LOAD_OBSERVERS` (5),
`LOAD_SUBS_PER_CLIENT` (2, at most 3: channels, accounts, safe deployments), `LOAD_SPREAD_SECS` (30, window over which nodes start),
`LOAD_STEP_DELAY_SECS` (5, upper bound of the random pause between actions), `LOAD_DRAIN_SECS` (60, wait for late events),
`LOAD_READY_TIMEOUT_SECS` (30, wait for every observer subscription to connect before the nodes start), `LOAD_READY_GRACE_SECS`
(3, extra wait after that, because a connection is counted when the response headers arrive, before the server is known to have
registered the subscription), `LOAD_PEER_WAIT_MARGIN_SECS` (60 + 3 per node, slack when a node waits for its peer to announce),
`LOAD_RESULT_PATH` (`load-result.json`). The Anvil settings can also be changed for other runs through `ANVIL_ACCOUNTS`, `ANVIL_BALANCE` and
`ANVIL_BLOCK_TIME`.

How to read the result:

- The test writes the report first and then fails only when a node lifecycle failed, no event was received, or an observer lost a
  subscription. Missing events and
  latency are informational in this version; a regression gate on them comes later.
- `events.totals.expected` is events times the observers holding that subscription kind, not the number of transactions.
  `events.per_kind` holds counts only; the percentiles are computed over all received events together.
- `observers[]` lists stream errors, stream ends and connections per observer. The harness never re-opens a subscription itself,
  so a stream end or a subscription that could not be opened fails the test. The client does reconnect on its own; reconnects are
  visible only through `connections` (above one per subscription) and `health_failures`. Events published during a reconnect gap
  are reported as missing.
- `environment.anvil_block_time_secs` is `null` when the stack was not started from this configuration (external stack or explicit
  URLs), because the real value is unknown there. `anvil_accounts` is the number of accounts the stack really has.

Matching limits. Subscription payloads carry no transaction hash or block number, so events are matched by identity: owner chain
key for safe deployments, chain key plus a non-empty multiaddress list for announcements, and channel id plus status for channel
updates. An account subscription also emits for other reasons, so any later update of an announced account would match as well; the
first arrival after submission wins. The latency starts just before the transaction is submitted and therefore includes block
inclusion. For safe deployments it also includes the fixture's confirmation wait and indexer poll, and safes that already existed
produce no expectation. Closure is finalized by retrying until the notice period has elapsed, so the finalize latency starts at the
successful attempt. If an attempt is mined but returns an error (for example a confirmation timeout), the next attempt fails as
"already closed" and the node is reported as failed although the Closed event arrived. Each finalize attempt is bounded by 30 s.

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
