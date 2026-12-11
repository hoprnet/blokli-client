use std::time::Duration;

use anyhow::Result;
use blokli_client::{
    BlokliTestClient, BlokliTestState, NopStateMutator,
    types::{
        Account, Channel, ChannelStatus, DateTime, Hex32, HoprBalance, NativeBalance, RedeemedStats, Safe,
        SafeHoprAllowance, ServiceEntry, TokenValueString, Transaction, TransactionStatus, Uint64,
    },
};
use blokli_mcp::McpServer;
use hex::encode;
use rmcp::{
    ClientHandler, RoleClient, ServiceExt,
    model::{CallToolRequestParams, CallToolResult, ClientConfig},
    service::RunningService,
};
use serde_json::{Map, Value};
use tokio::{io::duplex, spawn, task::JoinHandle};

pub const NODE_1: [u8; 20] = [0x11; 20];
pub const NODE_2: [u8; 20] = [0x22; 20];
pub const NODE_3: [u8; 20] = [0x33; 20];
pub const SAFE_1: [u8; 20] = [0xaa; 20];
pub const SAFE_2: [u8; 20] = [0xbb; 20];
pub const SAFE_3: [u8; 20] = [0xcc; 20];
pub const PACKET_1: [u8; 32] = [0x21; 32];
pub const TX_ID: &str = "tx-pending";

pub type TestClient = BlokliTestClient<NopStateMutator>;
pub type TestServer = McpServer<TestClient>;

pub fn hex(bytes: &[u8]) -> String {
    encode(bytes)
}

pub fn address(bytes: &[u8; 20]) -> String {
    format!("0x{}", hex(bytes))
}

pub fn service_type_hex(name: &str) -> String {
    let mut id = [0u8; 32];
    id[..name.len()].copy_from_slice(name.as_bytes());
    hex(&id)
}

pub fn test_state() -> BlokliTestState {
    let mut state = BlokliTestState::default();

    state.chain_info.block_number = 42;
    state.chain_info.chain_id = 100;
    state.chain_info.network = "jura".into();
    state.chain_info.finality = Uint64("3".into());
    state.chain_info.expected_block_time = Uint64("5".into());
    state.chain_info.ticket_price = TokenValueString("1 wxHOPR".into());
    state.version = "1.2.3".into();
    state.health = "ok".into();

    state.accounts.insert(
        1,
        Account {
            chain_key: hex(&NODE_1),
            keyid: 1,
            multi_addresses: vec!["/ip4/127.0.0.1/tcp/9091".into()],
            packet_key: hex(&PACKET_1),
            safe_address: Some(hex(&SAFE_1)),
        },
    );
    state.accounts.insert(
        2,
        Account {
            chain_key: hex(&NODE_2),
            keyid: 2,
            multi_addresses: vec!["/ip4/127.0.0.1/tcp/9092".into()],
            packet_key: hex(&[0x22; 32]),
            safe_address: Some(hex(&SAFE_2)),
        },
    );
    state.accounts.insert(
        3,
        Account {
            chain_key: hex(&NODE_3),
            keyid: 3,
            multi_addresses: vec![],
            packet_key: hex(&[0x33; 32]),
            safe_address: None,
        },
    );

    state.native_balances.insert(
        hex(&NODE_1),
        NativeBalance {
            __typename: "NativeBalance".into(),
            balance: TokenValueString("1.5 xDai".into()),
        },
    );
    state.token_balances.insert(
        hex(&NODE_1),
        HoprBalance {
            __typename: "HoprBalance".into(),
            balance: TokenValueString("10 wxHOPR".into()),
        },
    );
    state.safe_allowances.insert(
        hex(&NODE_1),
        SafeHoprAllowance {
            __typename: "SafeHoprAllowance".into(),
            allowance: TokenValueString("100 wxHOPR".into()),
        },
    );
    state.tx_counts.insert(hex(&NODE_1), 7);

    state.deployed_safes.insert(
        hex(&SAFE_1),
        Safe {
            address: hex(&SAFE_1),
            chain_key: hex(&NODE_1),
            owners: vec![hex(&NODE_1)],
            module_address: hex(&[0x99; 20]),
            registered_nodes: vec![hex(&NODE_1)],
            threshold: Some("1".into()),
        },
    );
    state.deployed_safes.insert(
        hex(&SAFE_2),
        Safe {
            address: hex(&SAFE_2),
            chain_key: hex(&NODE_2),
            owners: vec![hex(&NODE_2)],
            module_address: hex(&[0x98; 20]),
            registered_nodes: vec![hex(&NODE_2)],
            threshold: Some("1".into()),
        },
    );
    state.token_balances.insert(
        hex(&SAFE_1),
        HoprBalance {
            __typename: "HoprBalance".into(),
            balance: TokenValueString("42 wxHOPR".into()),
        },
    );
    state.token_balances.insert(
        hex(&SAFE_2),
        HoprBalance {
            __typename: "HoprBalance".into(),
            balance: TokenValueString("0.5 wxHOPR".into()),
        },
    );

    state.safe_redeem_stats.insert(
        hex(&SAFE_1),
        RedeemedStats {
            __typename: "RedeemedStats".into(),
            redeemed_amount: TokenValueString("3.25 wxHOPR".into()),
            redemption_count: Uint64("4".into()),
            rejected_amount: TokenValueString("0.75 wxHOPR".into()),
            rejection_count: Uint64("2".into()),
        },
    );

    state.channels.insert(
        hex(&[0x01; 32]),
        channel([0x01; 32], 1, 2, ChannelStatus::Open, "1 wxHOPR", None),
    );
    state.channels.insert(
        hex(&[0x02; 32]),
        channel([0x02; 32], 1, 3, ChannelStatus::Open, "2.5 wxHOPR", None),
    );
    state.channels.insert(
        hex(&[0x03; 32]),
        channel(
            [0x03; 32],
            2,
            1,
            ChannelStatus::PendingToClose,
            "0.5 wxHOPR",
            Some("2026-01-03T00:00:00Z"),
        ),
    );
    state.channels.insert(
        hex(&[0x04; 32]),
        channel([0x04; 32], 1, 2, ChannelStatus::Closed, "3 wxHOPR", None),
    );
    state.channels.insert(
        hex(&[0x05; 32]),
        channel([0x05; 32], 3, 1, ChannelStatus::Open, "0.25 wxHOPR", None),
    );

    for (service_type, node, safe, metadata, registered_at, updated_at) in [
        ("gvpn:exit", NODE_1, SAFE_1, "0xdead", 1_700_000_000, 1_700_000_100),
        ("gvpn:entry", NODE_1, SAFE_1, "0xbeef", 1_700_000_200, 1_700_000_300),
        ("gvpn:relay", NODE_1, SAFE_1, "0xcafe", 1_700_000_400, 1_700_000_500),
        ("gvpn:exit", NODE_2, SAFE_2, "0xf00d", 1_700_000_600, 1_700_000_700),
    ] {
        state.services.insert(
            BlokliTestState::service_entry_key(service_type, &node),
            ServiceEntry {
                service_type: service_type.into(),
                node: hex(&node),
                safe: hex(&safe),
                metadata: metadata.into(),
                registered_at: Uint64(registered_at.to_string()),
                updated_at: Uint64(updated_at.to_string()),
            },
        );
    }

    state.active_txs.insert(
        TX_ID.into(),
        Transaction {
            id: TX_ID.into(),
            status: TransactionStatus::Pending,
            submitted_at: DateTime("2026-01-02T03:04:05Z".into()),
            transaction_hash: Hex32(format!("0x{}", hex(&[0xab; 32]))),
            safe_execution: None,
        },
    );

    state
}

fn channel(
    id: [u8; 32],
    source: i32,
    destination: i32,
    status: ChannelStatus,
    balance: &str,
    closure_time: Option<&str>,
) -> Channel {
    Channel {
        balance: TokenValueString(balance.into()),
        closure_time: closure_time.map(|value| DateTime(value.into())),
        concrete_channel_id: hex(&id),
        destination,
        epoch: 1,
        source,
        status,
        ticket_index: Uint64("0".into()),
    }
}

pub fn state_with_self_channel() -> BlokliTestState {
    let mut state = test_state();
    state.channels.insert(
        hex(&[0x06; 32]),
        channel([0x06; 32], 1, 1, ChannelStatus::Open, "0.5 wxHOPR", None),
    );
    state
}

pub fn state_with_multiple_safes() -> BlokliTestState {
    let mut state = test_state();
    state.deployed_safes.insert(
        hex(&SAFE_3),
        Safe {
            address: hex(&SAFE_3),
            chain_key: hex(&NODE_1),
            owners: vec![hex(&NODE_1)],
            module_address: hex(&[0x97; 20]),
            registered_nodes: vec![hex(&NODE_1)],
            threshold: Some("1".into()),
        },
    );
    state.token_balances.insert(
        hex(&SAFE_3),
        HoprBalance {
            __typename: "HoprBalance".into(),
            balance: TokenValueString("0.25 wxHOPR".into()),
        },
    );
    state
}

pub fn state_with_malformed_safe() -> BlokliTestState {
    let mut state = test_state();
    state.deployed_safes.insert(
        "malformed".into(),
        Safe {
            address: "not-an-address".into(),
            chain_key: hex(&NODE_1),
            owners: vec![hex(&NODE_1)],
            module_address: hex(&[0x96; 20]),
            registered_nodes: vec![],
            threshold: Some("1".into()),
        },
    );
    state
}

pub fn test_client() -> TestClient {
    BlokliTestClient::new(test_state(), NopStateMutator).with_tx_simulation_delay(Duration::ZERO)
}

pub fn test_server(allow_writes: bool, page_size: u16) -> TestServer {
    McpServer::new(test_client(), page_size, allow_writes).expect("server configuration")
}

#[derive(Clone, Default)]
pub struct TestClientHandler;

impl ClientHandler for TestClientHandler {
    fn get_info(&self) -> ClientConfig {
        ClientConfig::default()
    }
}

pub type TestClientService = RunningService<RoleClient, TestClientHandler>;

pub async fn connect(server: TestServer) -> (TestClientService, JoinHandle<Result<()>>) {
    let (server_transport, client_transport) = duplex(64 * 1024);
    let server_task = spawn(async move {
        let service = server.serve(server_transport).await?;
        service.waiting().await?;
        Ok(())
    });
    let client = TestClientHandler
        .serve(client_transport)
        .await
        .expect("MCP client handshake");
    (client, server_task)
}

pub async fn shutdown(client: TestClientService, server_task: JoinHandle<Result<()>>) {
    client.cancel().await.expect("client cancels");
    server_task.await.expect("server task joins").expect("server stops");
}

pub async fn call_tool(client: &TestClientService, name: &str, arguments: Value) -> CallToolResult {
    let arguments: Map<String, Value> = arguments.as_object().cloned().unwrap_or_default();
    client
        .call_tool(CallToolRequestParams::new(name.to_owned()).with_arguments(arguments))
        .await
        .expect("tool call")
}

pub fn structured(result: &CallToolResult) -> &Value {
    result.structured_content.as_ref().expect("structured tool result")
}

/// Sorts JSON object keys recursively so snapshots do not depend on `serde_json/preserve_order`.
pub fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries = map.iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut sorted = Map::new();
            for (key, value) in entries {
                sorted.insert(key.clone(), canonical(value));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

pub fn assert_tool_error(result: &CallToolResult, code: &str) {
    assert_eq!(result.is_error, Some(true), "result should be an error: {result:?}");
    assert_eq!(
        structured(result).get("code").and_then(Value::as_str),
        Some(code),
        "unexpected error result: {result:?}"
    );
}
