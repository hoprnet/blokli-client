#[allow(dead_code)]
mod common;

use std::time::Duration;

use blokli_client::{
    BlokliTestClient, NopStateMutator,
    types::{TransactionDiagnosis, TransactionStatus, UnminedReason},
};
use blokli_mcp::{
    McpServer,
    tools::{
        ChannelStatusArg, Direction, GetAccountArgs, GetBalancesArgs, GetChannelStatsArgs, GetIndexerStatusArgs,
        GetRedeemedStatsArgs, GetSafeArgs, GetTransactionArgs, ListChannelsArgs, ListServicesArgs,
        SubmitTransactionArgs, SubscriptionKind, SubscriptionSnapshotArgs,
    },
};
use common::{
    NODE_1, SAFE_1, SAFE_3, TX_ID, TestClient, address, assert_tool_error, canonical, state_with_malformed_safe,
    state_with_multiple_safes, state_with_self_channel, structured, test_client, test_server, test_state,
};
use rmcp::handler::server::wrapper::Parameters;
use serde_json::{Value, json};
use tokio::{
    spawn,
    task::JoinHandle,
    time::{sleep, timeout},
};

#[tokio::test]
async fn get_indexer_status_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_indexer_status(Parameters(GetIndexerStatusArgs { sample_seconds: None }))
        .await;

    insta::assert_yaml_snapshot!("get_indexer_status", canonical(structured(&result)));
}

#[tokio::test]
async fn get_indexer_status_detects_head_advancement() {
    let client = BlokliTestClient::new(test_state(), NopStateMutator);
    let observer = client.clone();
    let server = McpServer::new(client, 50, false).expect("server configuration");

    spawn(async move {
        sleep(Duration::from_millis(100)).await;
        observer.hidden_state_update(|state| state.chain_info.block_number = 43);
    });

    let result = server
        .get_indexer_status(Parameters(GetIndexerStatusArgs {
            sample_seconds: Some(1),
        }))
        .await;
    let value = structured(&result);
    assert_eq!(value["sample"]["head_before"], 42);
    assert_eq!(value["sample"]["head_after"], 43);
    assert_eq!(value["sample"]["head_advanced"], true);
}

#[tokio::test]
async fn get_account_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_account(Parameters(GetAccountArgs {
            key_id: Some(1),
            address: None,
            packet_key: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("get_account", canonical(structured(&result)));
}

#[tokio::test]
async fn get_balances_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_balances(Parameters(GetBalancesArgs {
            address: address(&NODE_1),
        }))
        .await;

    insta::assert_yaml_snapshot!("get_balances", canonical(structured(&result)));
}

#[tokio::test]
async fn get_safe_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_safe(Parameters(GetSafeArgs {
            address: Some(address(&SAFE_1)),
            owner: None,
            registered_node: None,
            page_size: None,
            cursor: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("get_safe", canonical(structured(&result)));
}

#[tokio::test]
async fn get_safe_returns_every_match_with_balances() {
    let client = BlokliTestClient::new(state_with_multiple_safes(), NopStateMutator);
    let server = McpServer::new(client, 50, false).expect("server configuration");
    let result = server
        .get_safe(Parameters(GetSafeArgs {
            address: None,
            owner: Some(address(&NODE_1)),
            registered_node: None,
            page_size: None,
            cursor: None,
        }))
        .await;

    let value = structured(&result);
    assert_eq!(value["total"], 2);
    let items = value["items"].as_array().expect("items");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["address"], address(&SAFE_1));
    assert_eq!(items[0]["hopr_balance"]["value"], "42");
    assert_eq!(items[1]["address"], address(&SAFE_3));
    assert_eq!(items[1]["hopr_balance"]["value"], "0.25");
}

#[tokio::test]
async fn get_safe_pages_every_match() {
    let client = BlokliTestClient::new(state_with_multiple_safes(), NopStateMutator);
    let server = McpServer::new(client, 50, false).expect("server configuration");
    let first = server
        .get_safe(Parameters(GetSafeArgs {
            address: None,
            owner: Some(address(&NODE_1)),
            registered_node: None,
            page_size: Some(1),
            cursor: None,
        }))
        .await;
    let first = structured(&first);
    assert_eq!(first["total"], 2);
    assert_eq!(first["items"].as_array().expect("items").len(), 1);
    let cursor = first["next_cursor"].as_str().expect("next cursor").to_owned();

    let second = server
        .get_safe(Parameters(GetSafeArgs {
            address: None,
            owner: Some(address(&NODE_1)),
            registered_node: None,
            page_size: Some(1),
            cursor: Some(cursor),
        }))
        .await;
    let second = structured(&second);
    assert_eq!(second["total"], 2);
    let items = second["items"].as_array().expect("items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["address"], address(&SAFE_3));
    assert_eq!(second["next_cursor"], Value::Null);
}

#[tokio::test]
async fn get_safe_reports_an_unparseable_safe_address_as_upstream_error() {
    let client = BlokliTestClient::new(state_with_malformed_safe(), NopStateMutator);
    let server = McpServer::new(client, 50, false).expect("server configuration");
    let result = server
        .get_safe(Parameters(GetSafeArgs {
            address: None,
            owner: Some(address(&NODE_1)),
            registered_node: None,
            page_size: None,
            cursor: None,
        }))
        .await;

    assert_tool_error(&result, "upstream_error");
}

#[tokio::test]
async fn list_channels_snapshot() {
    let server = test_server(false, 2);
    let result = server
        .list_channels(Parameters(ListChannelsArgs {
            address: address(&NODE_1),
            direction: Some(Direction::Outgoing),
            status: Some(ChannelStatusArg::Open),
            page_size: Some(2),
            cursor: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("list_channels", canonical(structured(&result)));
}

#[tokio::test]
async fn get_channel_stats_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_channel_stats(Parameters(GetChannelStatsArgs {
            address: Some(address(&NODE_1)),
            direction: Some(Direction::Both),
            channel_id: None,
            status: None,
            safe_address: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("get_channel_stats", canonical(structured(&result)));
}

#[tokio::test]
async fn get_channel_stats_counts_a_self_channel_once() {
    let client = BlokliTestClient::new(state_with_self_channel(), NopStateMutator);
    let server = McpServer::new(client, 50, false).expect("server configuration");
    let result = server
        .get_channel_stats(Parameters(GetChannelStatsArgs {
            address: Some(address(&NODE_1)),
            direction: Some(Direction::Both),
            channel_id: None,
            status: None,
            safe_address: None,
        }))
        .await;

    let value = structured(&result);
    assert_eq!(value["count"], 6);
    assert_eq!(value["balance"]["value"], "7.75");
    assert_eq!(value["balance"]["unit"], "HOPR");
}

#[tokio::test]
async fn get_channel_stats_rejects_direction_without_address() {
    let server = test_server(false, 50);
    let result = server
        .get_channel_stats(Parameters(GetChannelStatsArgs {
            address: None,
            direction: Some(Direction::Outgoing),
            channel_id: None,
            status: None,
            safe_address: None,
        }))
        .await;

    assert_tool_error(&result, "invalid_argument");
}

#[tokio::test]
async fn get_transaction_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_transaction(Parameters(GetTransactionArgs { tx_id: TX_ID.into() }))
        .await;

    insta::assert_yaml_snapshot!("get_transaction", canonical(structured(&result)));
}

#[tokio::test]
async fn get_redeemed_stats_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .get_redeemed_stats(Parameters(GetRedeemedStatsArgs {
            safe_address: Some(address(&SAFE_1)),
            node_address: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("get_redeemed_stats", canonical(structured(&result)));
}

#[tokio::test]
async fn list_services_snapshot() {
    let server = test_server(false, 2);
    let result = server
        .list_services(Parameters(ListServicesArgs {
            service_type: None,
            node: Some(address(&NODE_1)),
            page_size: Some(2),
            cursor: None,
        }))
        .await;

    insta::assert_yaml_snapshot!("list_services", canonical(structured(&result)));
}

#[tokio::test]
async fn subscription_snapshot_snapshot() {
    let server = test_server(false, 50);
    let result = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::Health,
            max_items: Some(1),
            max_seconds: Some(1),
        }))
        .await;

    insta::assert_yaml_snapshot!("subscription_snapshot", canonical(structured(&result)));
}

#[tokio::test]
async fn submit_transaction_snapshot() {
    let server = test_server(true, 50);
    let result = server
        .submit_transaction(Parameters(SubmitTransactionArgs {
            signed_transaction: "0x02".into(),
            timeout_seconds: Some(5),
        }))
        .await;

    let mut value = structured(&result).clone();
    value["tx_id"] = json!("<tx-id>");
    value["transaction_hash"] = json!("<transaction-hash>");
    value["submitted_at"] = json!("<submitted-at>");
    insta::assert_yaml_snapshot!("submit_transaction", canonical(&value));
}

#[tokio::test]
async fn submit_transaction_is_refused_without_writes() {
    let server = test_server(false, 50);
    let result = server
        .submit_transaction(Parameters(SubmitTransactionArgs {
            signed_transaction: "0x02".into(),
            timeout_seconds: Some(5),
        }))
        .await;

    assert_tool_error(&result, "writes_disabled");
}

#[tokio::test]
async fn submit_transaction_reports_a_timeout_without_diagnosis() {
    let client = test_client().with_tx_simulation_delay(Duration::from_millis(300));
    let server = McpServer::new(client.clone(), 50, true).expect("server configuration");
    let watcher = set_tracking_status(client, TransactionStatus::Timeout, None);
    let result = server
        .submit_transaction(Parameters(SubmitTransactionArgs {
            signed_transaction: "0x02".into(),
            timeout_seconds: Some(5),
        }))
        .await;

    let tx_id = timeout(Duration::from_secs(2), watcher)
        .await
        .expect("status watcher finishes")
        .expect("status watcher joins");
    let value = structured(&result);
    assert_eq!(value["tx_id"], tx_id);
    assert_eq!(value["status"], "status_unknown");
    assert_eq!(value["diagnosis"], Value::Null);
}

#[tokio::test]
async fn submit_transaction_reports_a_timeout_with_diagnosis() {
    let diagnosis = TransactionDiagnosis {
        reason: UnminedReason::Underpriced,
        signed_fees: None,
        recommended_fees: None,
        min_replacement_fees: None,
        retry_after_seconds: 30,
    };
    let client = test_client().with_tx_simulation_delay(Duration::from_millis(300));
    let server = McpServer::new(client.clone(), 50, true).expect("server configuration");
    let watcher = set_tracking_status(client, TransactionStatus::Timeout, Some(diagnosis));
    let result = server
        .submit_transaction(Parameters(SubmitTransactionArgs {
            signed_transaction: "0x02".into(),
            timeout_seconds: Some(5),
        }))
        .await;

    let tx_id = timeout(Duration::from_secs(2), watcher)
        .await
        .expect("status watcher finishes")
        .expect("status watcher joins");
    let value = structured(&result);
    assert_eq!(value["tx_id"], tx_id);
    assert_eq!(value["status"], "status_unknown");
    assert_eq!(value["diagnosis"]["reason"], "UNDERPRICED");
    assert_eq!(value["diagnosis"]["retry_after_seconds"], 30);
}

#[tokio::test]
async fn submit_transaction_reports_terminal_tracking_statuses() {
    for (status, expected) in [
        (TransactionStatus::Reverted, "reverted"),
        (TransactionStatus::SubmissionFailed, "submission_failed"),
        (TransactionStatus::ValidationFailed, "validation_failed"),
        (TransactionStatus::Pending, "status_unknown"),
    ] {
        let client = test_client().with_tx_simulation_delay(Duration::from_millis(300));
        let server = McpServer::new(client.clone(), 50, true).expect("server configuration");
        let watcher = set_tracking_status(client, status, None);
        let result = server
            .submit_transaction(Parameters(SubmitTransactionArgs {
                signed_transaction: "0x02".into(),
                timeout_seconds: Some(5),
            }))
            .await;

        let tx_id = timeout(Duration::from_secs(2), watcher)
            .await
            .expect("status watcher finishes")
            .expect("status watcher joins");
        let value = structured(&result);
        assert_eq!(value["tx_id"], tx_id);
        assert_eq!(value["status"], expected, "unexpected status for {status:?}");
    }
}

#[tokio::test]
async fn submit_transaction_keeps_the_tx_id_when_tracking_fails() {
    let client = test_client().with_tx_simulation_delay(Duration::from_millis(300));
    let server = McpServer::new(client.clone(), 50, true).expect("server configuration");
    let watcher = remove_new_transaction(client);
    let result = server
        .submit_transaction(Parameters(SubmitTransactionArgs {
            signed_transaction: "0x02".into(),
            timeout_seconds: Some(5),
        }))
        .await;

    let tx_id = timeout(Duration::from_secs(2), watcher)
        .await
        .expect("status watcher finishes")
        .expect("status watcher joins");
    let value = structured(&result);
    assert_eq!(value["tx_id"], tx_id);
    assert_eq!(value["status"], "status_unknown");
    assert_eq!(value["tracking_error"], "not_found");
}

#[tokio::test]
async fn invalid_arguments_are_reported_with_a_stable_code() {
    let server = test_server(false, 50);
    let result = server
        .get_account(Parameters(GetAccountArgs {
            key_id: None,
            address: None,
            packet_key: None,
        }))
        .await;

    assert_tool_error(&result, "invalid_argument");
}

#[tokio::test]
async fn unknown_records_are_reported_as_not_found() {
    let server = test_server(false, 50);
    let result = server
        .get_transaction(Parameters(GetTransactionArgs {
            tx_id: "does-not-exist".into(),
        }))
        .await;

    assert_tool_error(&result, "not_found");
}

fn set_tracking_status(
    client: TestClient,
    status: TransactionStatus,
    diagnosis: Option<TransactionDiagnosis>,
) -> JoinHandle<String> {
    spawn(async move {
        loop {
            sleep(Duration::from_millis(10)).await;
            let tx_id = {
                let snapshot = client.snapshot();
                snapshot.active_txs.keys().find(|id| id.as_str() != TX_ID).cloned()
            };
            let Some(tx_id) = tx_id else {
                continue;
            };

            client.hidden_state_update(|state| {
                if let Some(transaction) = state.active_txs.get_mut(&tx_id) {
                    transaction.status = status;
                }
            });
            if let Some(diagnosis) = diagnosis.clone() {
                drop(client.clone().with_unmined_diagnosis(tx_id.clone(), diagnosis));
            }
            return tx_id;
        }
    })
}

fn remove_new_transaction(client: TestClient) -> JoinHandle<String> {
    spawn(async move {
        loop {
            sleep(Duration::from_millis(10)).await;
            let tx_id = {
                let snapshot = client.snapshot();
                snapshot.active_txs.keys().find(|id| id.as_str() != TX_ID).cloned()
            };
            let Some(tx_id) = tx_id else {
                continue;
            };

            client.hidden_state_update(|state| {
                state.active_txs.shift_remove(&tx_id);
            });
            return tx_id;
        }
    })
}
