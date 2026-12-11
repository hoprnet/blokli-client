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
- `mcp/`: native Model Context Protocol server for Blokli, built on the client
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

Run the MCP server:

```bash
just run-mcp --help
```

The server reads Blokli through `--url` or `BLOKLI_URL` and speaks MCP over stdio. See `mcp/README.md` for the tool list, client
configuration, and example agent prompts.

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
just test-package blokli-mcp
```

Run integration tests:

```bash
BLOKLI_TEST_REMOTE_IMAGE='europe-west3-docker.pkg.dev/hoprassociation/docker-images/bloklid-anvil:latest' \
  nix run .#test-integration
```

The command builds a cacheable Nextest archive, pulls the self-contained `bloklid-anvil` image, and runs one isolated container per test
binary. The image embeds Anvil, deployed HOPR contracts, and Blokli. Replace `<digest>` with the immutable digest to test; explicitly
setting `BLOKLI_TEST_REMOTE_IMAGE` overrides the pinned default image.

## Repository Layout

- `client/src/api/`: schema-facing GraphQL modules
- `client/src/client/`: public client implementation
- `client/src/errors.rs`: client error types
- `client/tests/`: client unit and mock-server tests
- `inspector/src/`: inspector CLI implementation
- `mcp/src/`: MCP server implementation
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
