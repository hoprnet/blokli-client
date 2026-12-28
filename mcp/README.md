# blokli-mcp

`blokli-mcp` is a stdio Model Context Protocol server for Blokli. It gives an agent typed answers about indexed HOPR accounts, Safes,
channels, tickets, services, and tracked transactions through the `blokli-client` crate.

All read-only tools are available by default. The single write tool, `submit_transaction`, is registered only when the server starts with
`--allow-writes`.

## Build and run

With Nix:

```bash
nix build .#blokli-mcp
./result/bin/blokli-mcp --url https://blokli.example.org
```

From the workspace:

```bash
cargo run -p blokli-mcp -- --url https://blokli.example.org
```

The process speaks MCP on stdout. It writes logs to stderr, so keep stdout for the protocol.

## Options

| Option           | Environment variable  | Default  | Meaning                                                                            |
| ---------------- | --------------------- | -------- | ---------------------------------------------------------------------------------- |
| `--url`          | `BLOKLI_URL`          | required | Base URL of the Blokli instance. The client appends `/graphql`.                    |
| `--page-size`    | `BLOKLI_PAGE_SIZE`    | `50`     | Maximum items in one paged response, from 1 to 200.                                |
| `--allow-writes` | `BLOKLI_ALLOW_WRITES` | off      | Register `submit_transaction`.                                                     |
| `--log-level`    | `BLOKLI_LOG_LEVEL`    | `info`   | One of `trace`, `debug`, `info`, `warn`, `error`, or `off`. Only this server logs. |

## Configure an MCP client

Most MCP clients read a JSON configuration with a command and arguments. Use an absolute path to the binary for desktop clients that do not
inherit your shell `PATH`.

```json
{
  "mcpServers": {
    "blokli": {
      "command": "/absolute/path/to/blokli-mcp",
      "env": {
        "BLOKLI_URL": "https://blokli.example.org"
      }
    }
  }
}
```

To enable transaction submission for one client:

```json
{
  "mcpServers": {
    "blokli": {
      "command": "/absolute/path/to/blokli-mcp",
      "args": ["--allow-writes", "--page-size", "25"],
      "env": {
        "BLOKLI_URL": "https://blokli.example.org"
      }
    }
  }
}
```

## Tools

| Tool                    | Write | Arguments                                                                           | Returns                                                                                                                                               |
| ----------------------- | ----- | ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `get_indexer_status`    | no    | `sample_seconds` (0 to 30, default 0)                                               | Chain id, network, head block, finality, expected block time, version, health, compatibility, and whether the head advanced during the sample window. |
| `get_account`           | no    | exactly one of `key_id`, `address`, `packet_key`                                    | Account key id, chain address, packet key, Safe address, and multiaddresses.                                                                          |
| `get_balances`          | no    | `address`                                                                           | Native xDAI, wxHOPR, Safe allowance, and transaction count.                                                                                           |
| `get_safe`              | no    | exactly one of `address`, `owner`, `registered_node`, plus `page_size` and `cursor` | Matching Safes, total count, each Safe's owners, module address, registered nodes, threshold, and wxHOPR balance, and the next cursor.                |
| `list_channels`         | no    | `address`, optional `direction`, `status`, `page_size`, `cursor`                    | The node's channels, total count, total wxHOPR balance, and the next cursor.                                                                          |
| `get_channel_stats`     | no    | optional `address`, `direction`, `channel_id`, `status`, `safe_address`             | Channel count and total wxHOPR balance for the selector.                                                                                              |
| `get_transaction`       | no    | `tx_id`                                                                             | Status, submission time, on-chain hash, and Safe execution details for a Blokli tracking id.                                                          |
| `get_redeemed_stats`    | no    | `safe_address`, `node_address`, or both                                             | Redeemed and rejected ticket counts and wxHOPR amounts.                                                                                               |
| `list_services`         | no    | `service_type`, `node`, or both, plus `page_size` and `cursor`                      | Service registry entries and the next cursor.                                                                                                         |
| `subscription_snapshot` | no    | `subscription`, `max_items`, `max_seconds`                                          | A bounded sample of `channels`, `accounts`, `health`, `ticket_params`, or `safe_deployments`, with subscription health.                               |
| `submit_transaction`    | yes   | `signed_transaction` hex, optional `timeout_seconds` (1 to 300)                     | Tracking id and terminal status, or `status_unknown` when tracking stops early.                                                                       |

`list_services` needs a filter because Blokli does not enumerate the whole permissionless registry. `get_safe`, `list_channels`, and
`list_services` are paged.

## Response rules

- Paged tools return `items`, `total`, and `next_cursor`. `next_cursor` is `null` on the last page. A cursor belongs to the arguments that
  produced it; reusing it with other arguments returns `invalid_cursor`.
- Amounts appear twice: `wei` is the raw base-unit string and `value` is the decimal token-unit string. `unit` is `HOPR` for wxHOPR and
  `xDAI` for the native token.
- Timestamps are RFC 3339 in UTC.
- Errors are MCP tool results with `isError: true` and structured content `{ "code", "message" }`. Codes are `invalid_argument`,
  `not_found`, `invalid_cursor`, `upstream_unavailable`, `upstream_error`, `timeout`, and `writes_disabled`.
- Responses and log lines do not contain the Blokli URL's credentials, request headers, or raw transaction bytes.

## Write tool

`submit_transaction` accepts already-signed transaction bytes. It calls `submit_and_track_transaction`, then `track_transaction` with the
requested timeout.

- Without `--allow-writes`, the tool is absent from `tools/list` and a direct call returns the unknown-tool error.
- A tracking timeout returns `{ "tx_id": ..., "status": "status_unknown", "diagnosis": ... }`, not an error. `diagnosis` is `null` when
  Blokli has no explanation. Resume with `get_transaction`; do not resubmit the same intent.
- A reverted, submission-failed, or validation-failed tracking outcome returns the tracking id and `reverted`, `submission_failed`, or
  `validation_failed` with no `tracking_error`.
- Any other tracking failure after submission returns `status_unknown` with the tracking id and a stable `tracking_error` code.
- Blokli's server-side transaction allow-set still applies. This server does not add a contract allow-list of its own; a client-side
  contract allow-list is a follow-up.

## Example prompts

1. "Is the Blokli view fresh? Show the head block, chain id, and whether the head advanced in the last 10 seconds."
2. "Find the account for `0x1111111111111111111111111111111111111111`, then show its Safe, balances, and outgoing open channels."
3. "List the incoming channels for node `0x1111111111111111111111111111111111111111`, page through all of them, and report the total wxHOPR
   balance."
4. "What happened to Blokli transaction `tx-abc123`? If it is not final, tell me which tool to call next instead of resubmitting it."
5. "Show the service registry entries offered by node `0x1111111111111111111111111111111111111111` and when each was registered."

With `--allow-writes`, an agent can also answer: "Submit this signed transaction, wait up to 90 seconds, and report the tracking id and
final status. If the status is unknown, do not resubmit it."

## Limits

- Historical balances are not available. The client exposes current indexed state only.
- `transaction_count` is the total indexed transaction count for an address, not a split between pending and confirmed nonces.
- The server uses stdio only. There are no API keys, per-key limits, or Streamable HTTP transport. A stdio server runs with the operator's
  own access.
- `subscription_snapshot` is a bounded sample, not a long-lived stream. Use the Blokli client directly for continuous subscriptions.
- The test suite uses the in-memory `BlokliTestClient`. A live LLM run against a deployed Blokli instance is a follow-up.
