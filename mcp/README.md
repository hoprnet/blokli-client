# Blokli MCP

`blokli-mcp` is a native Model Context Protocol (MCP) server for Blokli. It runs over stdio and uses the
[`blokli-client`](https://crates.io/crates/blokli-client) library. An agent can ask for channel state, balances, Safe ownership, transaction
status, redemption statistics, and a bounded look at live subscriptions.

The server is read-only by default. It exposes `submit_transaction` only when you name it in `--allow-write-tools`.

## Run

Install the binary from crates.io:

```bash
cargo install blokli-mcp
```

Or run it from this workspace:

```bash
just run-mcp --url https://blokli.example.org
```

The URL can come from `--url` or the `BLOKLI_URL` environment variable.

```bash
blokli-mcp --url https://blokli.example.org --page-size 50
```

stdout carries the MCP protocol. The server writes every log line to stderr.

### Flags

| Flag                  | Default  | Meaning                                                                                   |
| --------------------- | -------- | ----------------------------------------------------------------------------------------- |
| `--url`, `BLOKLI_URL` | required | Blokli base URL.                                                                          |
| `--page-size`         | 50       | Maximum rows returned by a list tool. The maximum is 200.                                 |
| `--allow-write-tools` | empty    | Comma-separated write tools to register. The only supported name is `submit_transaction`. |
| `--max-events`        | 50       | Maximum events a subscription snapshot can collect. The maximum is 10000.                 |
| `--max-wait-seconds`  | 10       | Maximum seconds a snapshot or transaction tracking call can wait. The maximum is 300.     |

## Tools

| Tool                     | Answers                                                                                                                                                                                                                                                                                                                                   | Cannot answer                                                                                                                                                                                                                                                |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `blokli_status`          | Chain configuration, indexed head block, health string, server version, and API compatibility.                                                                                                                                                                                                                                            | The lag to the chain head. The schema exposes only Blokli's indexed or observed head block, and it has no separate chain head or block timestamps. Live readiness is only available from the health subscription, which `snapshot_subscriptions` can sample. |
| `lookup_accounts`        | One account by chain address, key id, or packet key/Peer ID.                                                                                                                                                                                                                                                                              | An unfiltered account list, because the schema requires a filter. Historical account state.                                                                                                                                                                  |
| `get_balances`           | Native and HOPR balances in wei and token units, the Safe wxHOPR allowance, and the confirmed nonce. For an EOA, the nonce is the transaction count from `eth_getTransactionCount`. For a Safe, it is `Safe.nonce()`.                                                                                                                     | The pending nonce, because the schema has none. A balance at a past block or time, because the schema returns current state only.                                                                                                                            |
| `query_channels`         | Channels by source key id, destination key id, Safe address, and status. The total balance over all matches. Provide at least one of `source_key_id`, `destination_key_id`, or `safe_address`; the schema has no unfiltered channel query.                                                                                                | Channel history. The schema returns current channel state only.                                                                                                                                                                                              |
| `lookup_safes`           | Safes by contract address, owner, chain key alias, or registered node.                                                                                                                                                                                                                                                                    | Safe deployment history or past owner sets.                                                                                                                                                                                                                  |
| `get_safes_balance`      | Total wxHOPR held by indexed Safes, optionally filtered by owner.                                                                                                                                                                                                                                                                         | A Safe's native balance or a historical balance. Use `get_balances` for one address.                                                                                                                                                                         |
| `get_transaction_status` | Status, submission time, hash, and Safe execution result for a Blokli tracking id.                                                                                                                                                                                                                                                        | Lookup by on-chain transaction hash. The unmined diagnosis, because the client query does not select that field.                                                                                                                                             |
| `get_redeemed_stats`     | Accepted and rejected ticket redemption amounts and counts for a Safe, a node, or both.                                                                                                                                                                                                                                                   | Individual redemptions, per-block history, or tickets that were never redeemed.                                                                                                                                                                              |
| `snapshot_subscriptions` | A bounded snapshot of channel, account, health, ticket-parameter, and Safe-deployment subscriptions. It stops at the event limit or the timeout, closes every stream, and reports a subscription as silent only when it produced no event before the timeout or before all streams ended. A failed stream yields one error and then ends. | A long-lived stream. Use a dedicated subscriber for that.                                                                                                                                                                                                    |
| `submit_transaction`     | Submits a signed raw transaction through Blokli and tracks it. It is registered only when allowed. On a tracking timeout it returns the tracking id, the hash when known, and the unmined diagnosis when Blokli provides one.                                                                                                             | Signing or replacement. It cannot promise a terminal status at the timeout.                                                                                                                                                                                  |

Curvy queries are out of scope for this server.

### Results

List results are ordered deterministically. A result larger than the page size includes an opaque `next_cursor`. Pass the cursor back with
the same filters to read the next page. The last page has no cursor.

Amounts are returned in wei and in token units. Timestamps are UTC RFC3339. Tool errors use the stable codes `INVALID_ARGUMENT`,
`NOT_FOUND`, `UPSTREAM_ERROR`, `TIMEOUT`, and `FORBIDDEN`. Error messages do not include the configured endpoint or its credentials.

## MCP client configuration

Add the server to the MCP client configuration. This example uses the stdio command and a page size of 50:

```json
{
  "mcpServers": {
    "blokli": {
      "command": "blokli-mcp",
      "args": ["--url", "https://blokli.example.org", "--page-size", "50"]
    }
  }
}
```

To allow the write tool, add the opt-in flag:

```json
{
  "mcpServers": {
    "blokli": {
      "command": "blokli-mcp",
      "args": [
        "--url",
        "https://blokli.example.org",
        "--allow-write-tools",
        "submit_transaction"
      ]
    }
  }
}
```

## Example agent prompts

- "Which channels does the node at `0x...` have, and what is their total balance? Look up the node first, then use its key id."
- "List the channels for node key id 7, include closed channels, and give the total balance across all matches."
- "Is Blokli's view fresh? Give the indexed head block, health, version, and compatibility. Say when lag cannot be computed."
- "What happened to transaction `<tracking id>`? Give its status, submission time, and hash."
- "What is the wxHOPR balance, Safe allowance, and confirmed nonce for `0x...`?"
- "Snapshot channels and health for 5 seconds and tell me whether any subscription was silent."
- "Submit this signed transaction and report the result. Do not resubmit if tracking times out."

## Release

The release workflow publishes `blokli-mcp` with trusted publishing. The first release needs a crates.io trusted publisher entry for the
crate. Set it up outside the workflow before the first release.

## Tests

Run the crate tests with:

```bash
cargo test -p blokli-mcp
```

The tests cover every tool against a stub Blokli server, the write-tool allow-list, cursor paging, schema drift against
`client/target-api-schema.graphql`, and a scripted MCP client over stdio. The scripted agent answers three fixed questions and fails when a
question needs more than two tool calls. One question uses two calls: it looks up a node by address and then lists the channels by key id.

A live LLM run against a test deployment is a follow-up.

## Follow-ups

- Streamable HTTP transport.
- Per-key authentication and rate limits.
- Historical balances.
- Pending nonce.
- Curvy queries.
- GraphQL schema changes, such as a chain-head field, block timestamps, or a selected unmined diagnosis.
- A live-LLM agent test against a test deployment.

## License

GPL-3.0-only
