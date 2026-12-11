//! Shared stub Blokli server and fixtures for the `blokli-mcp` tests.

#![allow(dead_code)]

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use blokli_mcp::{BlokliMcp, McpConfig};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use url::Url;

/// One scripted SSE event. `fields` are root field names such as `channelUpdated`; the stub maps each to the alias
/// the client generated for it.
#[derive(Clone, Debug)]
pub struct SseEvent {
    /// Root field name and payload.
    pub fields: Vec<(&'static str, Value)>,
    /// GraphQL error payload, when this event should fail the subscription.
    pub error: Option<Value>,
    /// Delay after sending this event.
    pub delay: Duration,
}

impl SseEvent {
    /// Creates an event with a short delay.
    pub fn new(fields: Vec<(&'static str, Value)>) -> Self {
        Self {
            fields,
            error: None,
            delay: Duration::from_millis(10),
        }
    }

    /// Turns this event into a GraphQL error frame.
    pub fn with_error(mut self, error: Value) -> Self {
        self.error = Some(error);
        self
    }
}

struct StubState {
    responses: Vec<(&'static str, Value)>,
    sse: Vec<SseEvent>,
    requests: Mutex<Vec<String>>,
    open_sse: AtomicUsize,
    shutdown: AtomicBool,
}

/// A local HTTP server that answers Blokli GraphQL queries and scripted SSE subscriptions.
pub struct StubBlokli {
    url: Url,
    state: Arc<StubState>,
    accept_task: JoinHandle<()>,
}

impl StubBlokli {
    /// Starts the stub on an ephemeral loopback port.
    pub async fn start(responses: Vec<(&'static str, Value)>, sse: Vec<SseEvent>) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let url: Url = format!("http://{address}").parse()?;
        let state = Arc::new(StubState {
            responses,
            sse,
            requests: Mutex::new(Vec::new()),
            open_sse: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
        });
        let accept_state = state.clone();
        let accept_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let connection_state = accept_state.clone();
                tokio::spawn(async move {
                    let _ = serve_connection(stream, connection_state).await;
                });
            }
        });

        Ok(Self {
            url,
            state,
            accept_task,
        })
    }

    /// Base URL to pass to `BlokliMcp`.
    pub fn url(&self) -> Url {
        self.url.clone()
    }

    /// Request bodies received so far, in arrival order.
    pub fn requests(&self) -> Vec<String> {
        self.state
            .requests
            .lock()
            .map(|requests| requests.clone())
            .unwrap_or_default()
    }

    /// Number of SSE connections the stub still has open.
    pub fn open_sse_connections(&self) -> usize {
        self.state.open_sse.load(Ordering::SeqCst)
    }

    /// Waits until every SSE connection is closed.
    pub async fn wait_for_sse_closed(&self) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while self.open_sse_connections() > 0 {
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "{} SSE connections stayed open",
                self.open_sse_connections()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

impl Drop for StubBlokli {
    fn drop(&mut self) {
        self.state.shutdown.store(true, Ordering::SeqCst);
        self.accept_task.abort();
    }
}

struct HttpRequest {
    method: String,
    body: Vec<u8>,
}

async fn read_request(stream: &mut TcpStream) -> anyhow::Result<Option<HttpRequest>> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 4096];

    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);

        let Some(header_end) = find_header_end(&buffer) else {
            continue;
        };
        let header = String::from_utf8_lossy(&buffer[..header_end]).to_string();
        let mut content_length = 0_usize;
        for line in header.lines().skip(1) {
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }

        let body_start = header_end + 4;
        while buffer.len() < body_start + content_length {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }

        let body_end = (body_start + content_length).min(buffer.len());
        let request_line = header.lines().next().unwrap_or_default();
        let method = request_line.split_whitespace().next().unwrap_or_default().to_owned();

        return Ok(Some(HttpRequest {
            method,
            body: buffer[body_start..body_end].to_vec(),
        }));
    }
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn serve_connection(mut stream: TcpStream, state: Arc<StubState>) -> anyhow::Result<()> {
    let Some(request) = read_request(&mut stream).await? else {
        return Ok(());
    };
    if request.method != "POST" {
        write_json(&mut stream, &json!({"errors": [{"message": "stub only accepts POST"}]})).await?;
        return Ok(());
    }

    let body: Value = serde_json::from_slice(&request.body).context("request body is not JSON")?;
    let query = body.get("query").and_then(Value::as_str).unwrap_or_default().to_owned();
    if let Ok(mut requests) = state.requests.lock() {
        requests.push(query.clone());
    }

    if query.contains("subscription") {
        serve_sse(stream, state, &query).await
    } else {
        let response = state
            .responses
            .iter()
            .find(|(operation, _)| query.contains(operation))
            .map(|(_, response)| response.clone())
            .unwrap_or_else(|| json!({"errors": [{"message": "stub has no response for this operation"}]}));
        write_json(&mut stream, &response).await
    }
}

async fn write_json(stream: &mut TcpStream, value: &Value) -> anyhow::Result<()> {
    let body = serde_json::to_vec(value)?;
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn serve_sse(mut stream: TcpStream, state: Arc<StubState>, query: &str) -> anyhow::Result<()> {
    state.open_sse.fetch_add(1, Ordering::SeqCst);
    let _open_connection = OpenSseGuard(&state.open_sse);
    let aliases = parse_aliases(query);
    stream
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n",
        )
        .await?;

    for event in &state.sse {
        if let Some(error) = &event.error {
            let frame = format!("data: {}\n\n", json!({ "errors": [error] }));
            if stream.write_all(frame.as_bytes()).await.is_err() {
                return Ok(());
            }
            tokio::time::sleep(event.delay).await;
            continue;
        }

        let mut data = serde_json::Map::new();
        for (field, value) in &event.fields {
            for (alias, alias_field) in &aliases {
                if alias_field == field {
                    data.insert(alias.clone(), value.clone());
                }
            }
        }

        let frame = if data.is_empty() {
            ": keep-alive\n\n".to_owned()
        } else {
            format!("data: {}\n\n", json!({ "data": data }))
        };
        if stream.write_all(frame.as_bytes()).await.is_err() {
            return Ok(());
        }
        tokio::time::sleep(event.delay).await;
    }

    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        if state.shutdown.load(Ordering::SeqCst) {
            break;
        }
        if stream.write_all(b": keep-alive\n\n").await.is_err() {
            break;
        }
    }

    Ok(())
}

struct OpenSseGuard<'a>(&'a AtomicUsize);

impl Drop for OpenSseGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Maps the aliases the client's subscription hub generated to their root field names.
fn parse_aliases(query: &str) -> Vec<(String, String)> {
    let bytes = query.as_bytes();
    let mut aliases = Vec::new();
    let mut index = 0;

    while index < bytes.len() {
        if bytes[index] == b':' {
            let mut alias_start = index;
            while alias_start > 0 && (bytes[alias_start - 1].is_ascii_alphanumeric() || bytes[alias_start - 1] == b'_')
            {
                alias_start -= 1;
            }
            let alias = &query[alias_start..index];

            let mut field_start = index + 1;
            while field_start < bytes.len() && bytes[field_start].is_ascii_whitespace() {
                field_start += 1;
            }
            let mut field_end = field_start;
            while field_end < bytes.len() && (bytes[field_end].is_ascii_alphanumeric() || bytes[field_end] == b'_') {
                field_end += 1;
            }
            let field = &query[field_start..field_end];

            let is_slot_alias =
                alias.len() > 1 && alias.starts_with('s') && alias[1..].bytes().all(|byte| byte.is_ascii_digit());
            if is_slot_alias && !field.is_empty() {
                aliases.push((alias.to_owned(), field.to_owned()));
            }

            index = field_end;
        } else {
            index += 1;
        }
    }

    aliases
}

/// Builds a server against the stub with a fixed page size and snapshot limits.
pub fn test_server(
    stub: &StubBlokli,
    page_size: u32,
    allow_write: bool,
    max_events: u32,
    max_wait_seconds: u64,
) -> anyhow::Result<BlokliMcp> {
    let allow_write_tools = if allow_write {
        vec!["submit_transaction".to_owned()]
    } else {
        Vec::new()
    };
    let config = McpConfig::new(stub.url(), page_size, max_events, max_wait_seconds, allow_write_tools)?;
    BlokliMcp::new(config)
}

/// Wraps a data object in a GraphQL success response.
pub fn ok(data: Value) -> Value {
    json!({ "data": data })
}

/// Builds a channel JSON value.
pub fn channel(id: u64, source: u32, destination: u32, status: &str, balance: &str) -> Value {
    json!({
        "balance": balance,
        "closureTime": null,
        "concreteChannelId": format!("{id:064x}"),
        "destination": destination,
        "epoch": 1,
        "source": source,
        "status": status,
        "ticketIndex": "0",
    })
}

/// Builds a `QueryChannels` response.
pub fn channels_response(channels: Vec<Value>) -> (&'static str, Value) {
    (
        "QueryChannels",
        ok(json!({
            "channels": {
                "__typename": "ChannelsList",
                "channels": channels,
            }
        })),
    )
}

/// Builds a `QueryChannelStats` response.
pub fn channel_stats_response(count: u32, balance: &str) -> (&'static str, Value) {
    (
        "QueryChannelStats",
        ok(json!({
            "channelStats": {
                "__typename": "ChannelStats",
                "count": count,
                "balance": balance,
            }
        })),
    )
}

/// Builds an account JSON value.
pub fn account(key_id: u32, chain_key: &str, packet_key: &str) -> Value {
    json!({
        "chainKey": chain_key,
        "keyid": key_id,
        "multiAddresses": ["/ip4/127.0.0.1/tcp/9091"],
        "packetKey": packet_key,
        "safeAddress": "0x2222222222222222222222222222222222222222",
    })
}

/// Builds a `QueryAccounts` response.
pub fn accounts_response(accounts: Vec<Value>) -> (&'static str, Value) {
    (
        "QueryAccounts",
        ok(json!({
            "accounts": {
                "__typename": "AccountsList",
                "accounts": accounts,
            }
        })),
    )
}

/// Builds a `QueryNativeBalance` response.
pub fn native_balance_response(balance: &str) -> (&'static str, Value) {
    (
        "QueryNativeBalance",
        ok(json!({
            "nativeBalance": {
                "__typename": "NativeBalance",
                "balance": balance,
            }
        })),
    )
}

/// Builds a `QueryHoprBalance` response.
pub fn hopr_balance_response(balance: &str) -> (&'static str, Value) {
    (
        "QueryHoprBalance",
        ok(json!({
            "hoprBalance": {
                "__typename": "HoprBalance",
                "balance": balance,
            }
        })),
    )
}

/// Builds a `QuerySafeAllowance` response.
pub fn safe_allowance_response(allowance: &str) -> (&'static str, Value) {
    (
        "QuerySafeAllowance",
        ok(json!({
            "safeHoprAllowance": {
                "__typename": "SafeHoprAllowance",
                "allowance": allowance,
            }
        })),
    )
}

/// Builds a `QueryTxCount` response.
pub fn tx_count_response(count: u64) -> (&'static str, Value) {
    (
        "QueryTxCount",
        ok(json!({
            "transactionCount": {
                "__typename": "TransactionCount",
                "count": count.to_string(),
            }
        })),
    )
}

/// Builds a `QueryChainInfo` response.
pub fn chain_info_response() -> (&'static str, Value) {
    (
        "QueryChainInfo",
        ok(json!({
            "chainInfo": {
                "__typename": "ChainInfo",
                "blockNumber": 1234,
                "chainId": 100,
                "channelClosureGracePeriod": "300",
                "channelDst": null,
                "contractAddresses": "{\"channels\":\"0x77C9414043d27fdC98A6A2d73fc77b9b383092a7\"}",
                "expectedBlockTime": "5",
                "finality": "3",
                "gasPrice": "1000000000",
                "keyBindingFee": "0.01 wxHOPR",
                "ledgerDst": null,
                "maxFeePerGas": "3000000000",
                "maxPriorityFeePerGas": "100000000",
                "minTicketWinningProbability": 0.000125,
                "network": "rotsee",
                "safeRegistryDst": null,
                "ticketPrice": "0.0000000000000001 wxHOPR",
            }
        })),
    )
}

/// Builds a `QueryHealth` response.
pub fn health_response(health: &str) -> (&'static str, Value) {
    ("QueryHealth", ok(json!({ "health": health })))
}

/// Builds a `QueryVersion` response.
pub fn version_response(version: &str) -> (&'static str, Value) {
    ("QueryVersion", ok(json!({ "version": version })))
}

/// Builds a `QueryCompatibility` response.
pub fn compatibility_response() -> (&'static str, Value) {
    (
        "QueryCompatibility",
        ok(json!({
            "compatibility": {
                "apiVersion": "1",
                "supportedClientVersions": "*",
                "features": ["subscriptions"],
            }
        })),
    )
}

/// Builds a Safe JSON value.
pub fn safe(address: &str, owner: &str) -> Value {
    json!({
        "address": address,
        "chainKey": "0x3333333333333333333333333333333333333333",
        "owners": [owner],
        "moduleAddress": "0x4444444444444444444444444444444444444444",
        "registeredNodes": ["0x5555555555555555555555555555555555555555"],
        "threshold": "2",
    })
}

/// Builds a `QuerySafeBy` response.
pub fn safes_response(safes: Vec<Value>) -> (&'static str, Value) {
    (
        "QuerySafeBy",
        ok(json!({
            "safeBy": {
                "__typename": "SafesList",
                "safes": safes,
            }
        })),
    )
}

/// Builds a `QuerySafesBalance` response.
pub fn safes_balance_response(count: u32, balance: &str) -> (&'static str, Value) {
    (
        "QuerySafesBalance",
        ok(json!({
            "safesBalance": {
                "__typename": "SafesBalance",
                "balance": balance,
                "count": count,
            }
        })),
    )
}

/// Builds a transaction JSON value.
pub fn transaction(id: &str, status: &str, submitted_at: &str, hash: &str) -> Value {
    json!({
        "__typename": "Transaction",
        "id": id,
        "status": status,
        "submittedAt": submitted_at,
        "transactionHash": hash,
        "safeExecution": null,
    })
}

/// Builds a `QueryTransaction` response.
pub fn transaction_response(transaction: Value) -> (&'static str, Value) {
    (
        "QueryTransaction",
        ok(json!({
            "transaction": transaction,
        })),
    )
}

/// Builds a `MutateTrackTransaction` response for a new submission.
pub fn send_transaction_async_response(id: &str, status: &str, hash: &str) -> (&'static str, Value) {
    (
        "MutateTrackTransaction",
        ok(json!({
            "sendTransactionAsync": {
                "__typename": "Transaction",
                "id": id,
                "status": status,
                "submittedAt": "2026-01-02T03:04:05Z",
                "transactionHash": hash,
                "safeExecution": null,
            }
        })),
    )
}

/// Builds a `MutateTrackTransaction` response for a deduplicated submission.
pub fn deduplicated_transaction_response(id: &str, status: &str, hash: &str) -> (&'static str, Value) {
    (
        "MutateTrackTransaction",
        ok(json!({
            "sendTransactionAsync": {
                "__typename": "DeduplicatedTransaction",
                "operation": "finalize_channel_closure",
                "transaction": transaction(id, status, "2026-01-02T03:04:05Z", hash),
            }
        })),
    )
}

/// Builds a `QueryUnminedDiagnosis` response.
pub fn unmined_diagnosis_response() -> (&'static str, Value) {
    (
        "QueryUnminedDiagnosis",
        ok(json!({
            "transaction": {
                "__typename": "Transaction",
                "diagnosis": {
                    "reason": "UNDERPRICED",
                    "signedFees": {
                        "maxFeePerGas": "1000000000",
                        "maxPriorityFeePerGas": "100000000",
                    },
                    "recommendedFees": {
                        "maxFeePerGas": "2000000000",
                        "maxPriorityFeePerGas": "200000000",
                    },
                    "minReplacementFees": {
                        "maxFeePerGas": "2200000000",
                        "maxPriorityFeePerGas": "220000000",
                    },
                    "retryAfterSeconds": 30,
                },
            }
        })),
    )
}

/// Builds a `QueryRedeemedStats` response.
pub fn redeemed_stats_response() -> (&'static str, Value) {
    (
        "QueryRedeemedStats",
        ok(json!({
            "ticketRedemptionStats": {
                "__typename": "RedeemedStats",
                "redeemedAmount": "1.5 wxHOPR",
                "redemptionCount": "3",
                "rejectedAmount": "0.5 wxHOPR",
                "rejectionCount": "1",
            }
        })),
    )
}
