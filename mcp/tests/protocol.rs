#[allow(dead_code)]
mod common;

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::read_to_string,
    time::Duration,
};

use blokli_mcp::{
    McpServer,
    schema::TOOL_GRAPHQL_FIELDS,
    tools::{
        Direction, GetIndexerStatusArgs, GetTransactionArgs, ListChannelsArgs, ListServicesArgs, SubscriptionKind,
        SubscriptionSnapshotArgs,
    },
};
use common::{
    NODE_1, TX_ID, TestClientService, address, assert_tool_error, call_tool, canonical, connect, hex, service_type_hex,
    shutdown, structured, test_client, test_server,
};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolRequestParams, CallToolResult},
    service::ServiceError,
};
use serde_json::{Value, json};
use tokio::{spawn, time::sleep};

async fn tool_names(client: &TestClientService) -> BTreeSet<String> {
    client
        .list_tools(None)
        .await
        .expect("tools/list")
        .tools
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect()
}

async fn call_tool_counted(
    client: &TestClientService,
    name: &str,
    arguments: Value,
    calls: &mut usize,
) -> CallToolResult {
    *calls += 1;
    call_tool(client, name, arguments).await
}

#[tokio::test]
async fn tools_list_snapshot() {
    let server = test_server(true, 50);
    let (client, server_task) = connect(server).await;
    let mut tools = client
        .list_tools(None)
        .await
        .expect("tools/list")
        .tools
        .into_iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "input_schema": tool.input_schema,
            })
        })
        .collect::<Vec<_>>();
    tools.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));

    insta::assert_yaml_snapshot!("tools_list", tools.iter().map(canonical).collect::<Vec<_>>());

    shutdown(client, server_task).await;
}

#[tokio::test]
async fn write_tool_is_hidden_and_refused_without_allow_writes() {
    let server = test_server(false, 50);
    let (client, server_task) = connect(server).await;

    let names = tool_names(&client).await;
    assert!(!names.contains("submit_transaction"));
    assert!(names.contains("get_indexer_status"));

    let arguments = json!({
        "signed_transaction": "0x02",
        "timeout_seconds": 5,
    })
    .as_object()
    .cloned()
    .unwrap_or_default();
    let error = client
        .call_tool(CallToolRequestParams::new("submit_transaction").with_arguments(arguments))
        .await
        .expect_err("disabled tool must be rejected");
    assert!(
        matches!(error, ServiceError::McpError(_)),
        "disabled tool should return an MCP error: {error:?}"
    );
    assert!(
        error.to_string().contains("tool not found"),
        "unexpected disabled-tool error: {error}"
    );

    shutdown(client, server_task).await;
}

#[tokio::test]
async fn write_tool_is_listed_with_allow_writes() {
    let server = test_server(true, 50);
    let (client, server_task) = connect(server).await;

    let names = tool_names(&client).await;
    assert!(names.contains("submit_transaction"));

    shutdown(client, server_task).await;
}

#[tokio::test]
async fn cursor_walks_every_channel_once_and_rejects_reused_arguments() {
    let server = test_server(false, 2);

    let mut cursor = None;
    let mut first_cursor = None;
    let mut ids = Vec::new();
    loop {
        let result = server
            .list_channels(Parameters(ListChannelsArgs {
                address: address(&NODE_1),
                direction: Some(Direction::Both),
                status: None,
                page_size: Some(2),
                cursor,
            }))
            .await;
        let value = structured(&result);
        assert_eq!(value["total"], 5);
        for item in value["items"].as_array().expect("items array") {
            ids.push(item["channel_id"].as_str().expect("channel id").to_owned());
        }
        cursor = value["next_cursor"].as_str().map(str::to_owned);
        if first_cursor.is_none() {
            first_cursor = cursor.clone();
        }
        if cursor.is_none() {
            break;
        }
    }

    assert_eq!(ids.len(), 5, "paging returned the wrong number of channels");
    assert_eq!(
        ids.iter().collect::<HashSet<_>>().len(),
        5,
        "paging returned duplicate channels"
    );
    let expected = (1..=5u8)
        .map(|index| format!("0x{}", hex(&[index; 32])))
        .collect::<HashSet<_>>();
    assert_eq!(
        ids.iter().cloned().collect::<HashSet<_>>(),
        expected,
        "paging returned a different set of channels"
    );

    let reused = server
        .list_channels(Parameters(ListChannelsArgs {
            address: address(&NODE_1),
            direction: Some(Direction::Outgoing),
            status: None,
            page_size: Some(2),
            cursor: first_cursor,
        }))
        .await;
    assert_tool_error(&reused, "invalid_cursor");
}

#[tokio::test]
async fn cursor_walks_every_service_once() {
    let server = test_server(false, 2);
    let mut cursor = None;
    let mut keys = Vec::new();

    loop {
        let result = server
            .list_services(Parameters(ListServicesArgs {
                service_type: None,
                node: Some(address(&NODE_1)),
                page_size: Some(2),
                cursor,
            }))
            .await;
        let value = structured(&result);
        assert_eq!(value["total"], 3);
        for item in value["items"].as_array().expect("items array") {
            keys.push((
                item["service_type"].as_str().expect("service type").to_owned(),
                item["node"].as_str().expect("node").to_owned(),
            ));
        }
        cursor = value["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }

    assert_eq!(keys.len(), 3);
    assert_eq!(keys.iter().collect::<HashSet<_>>().len(), 3);
}

#[tokio::test]
async fn service_cursor_fingerprint_normalizes_the_service_type() {
    let server = test_server(false, 2);
    let first = server
        .list_services(Parameters(ListServicesArgs {
            service_type: Some("gvpn:exit".into()),
            node: None,
            page_size: Some(1),
            cursor: None,
        }))
        .await;
    let value = structured(&first);
    assert_eq!(value["total"], 2);
    let cursor = value["next_cursor"].as_str().expect("next cursor").to_owned();

    let second = server
        .list_services(Parameters(ListServicesArgs {
            service_type: Some(format!("0x{}", service_type_hex("gvpn:exit"))),
            node: None,
            page_size: Some(1),
            cursor: Some(cursor),
        }))
        .await;
    assert!(
        !second.is_error.unwrap_or(false),
        "a cursor must accept the same service type written as hex: {second:?}"
    );
    let value = structured(&second);
    assert_eq!(value["total"], 2);
    assert_eq!(value["items"].as_array().expect("items").len(), 1);
}

#[tokio::test]
async fn scripted_agent_answers_each_question_in_at_most_two_calls() {
    let blokli = test_client();
    let observer = blokli.clone();
    let server = McpServer::new(blokli, 50, false).expect("server configuration");
    let (client, server_task) = connect(server).await;
    let mut calls = 0;

    let before = calls;
    let channels = call_tool_counted(
        &client,
        "list_channels",
        json!({
            "address": address(&NODE_1),
            "direction": "both",
            "page_size": 50,
        }),
        &mut calls,
    )
    .await;
    let channels = structured(&channels);
    assert_eq!(channels["total"], 5);
    assert_eq!(channels["total_balance"]["value"], "7.25");
    assert_eq!(channels["total_balance"]["unit"], "HOPR");
    assert_eq!(channels["items"].as_array().expect("items").len(), 5);
    assert!(
        calls - before <= 2,
        "listing channels took {} tool calls",
        calls - before
    );

    let before = calls;
    let transaction = call_tool_counted(&client, "get_transaction", json!({ "tx_id": TX_ID }), &mut calls).await;
    let transaction = structured(&transaction);
    assert_eq!(transaction["tx_id"], TX_ID);
    assert_eq!(transaction["status"], "pending");
    assert_eq!(transaction["submitted_at"], "2026-01-02T03:04:05Z");
    assert!(
        calls - before <= 2,
        "reading a transaction took {} tool calls",
        calls - before
    );

    let before = calls;
    let mover = spawn(async move {
        sleep(Duration::from_millis(100)).await;
        observer.hidden_state_update(|state| state.chain_info.block_number = 43);
    });
    let status = call_tool_counted(
        &client,
        "get_indexer_status",
        json!({ "sample_seconds": 1 }),
        &mut calls,
    )
    .await;
    mover.await.expect("head mover joins");
    let status = structured(&status);
    assert_eq!(status["chain"]["head_block"], 42);
    assert_eq!(status["chain"]["chain_id"], 100);
    assert_eq!(status["version"], "1.2.3");
    assert_eq!(status["health"], "ok");
    assert_eq!(status["sample"]["head_before"], 42);
    assert_eq!(status["sample"]["head_after"], 43);
    assert_eq!(status["sample"]["head_advanced"], true);
    assert!(
        calls - before <= 2,
        "checking freshness took {} tool calls",
        calls - before
    );

    shutdown(client, server_task).await;
}

#[tokio::test]
async fn subscription_snapshot_reports_a_bounded_sample() {
    let server = test_server(false, 2);
    let result = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::Channels,
            max_items: Some(10),
            max_seconds: Some(1),
        }))
        .await;
    let value = structured(&result);
    assert_eq!(value["stopped_reason"], "max_items");
    assert_eq!(
        value["items"].as_array().expect("items").len(),
        2,
        "max_items must be capped by --page-size"
    );
    assert_eq!(value["health"]["status"], "untracked");
}

#[tokio::test]
async fn subscription_snapshot_stops_at_max_seconds() {
    let server = test_server(false, 50);
    let result = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::Channels,
            max_items: Some(50),
            max_seconds: Some(1),
        }))
        .await;
    let value = structured(&result);
    assert_eq!(value["stopped_reason"], "max_seconds");
    assert_eq!(
        value["items"].as_array().expect("items").len(),
        5,
        "the initial channel snapshot must be read before the deadline"
    );
}

#[tokio::test]
async fn subscription_snapshot_supports_every_subscription() {
    let server = test_server(false, 50);

    for (kind, name, max_items, expected_items) in [
        (SubscriptionKind::Channels, "channels", 2, 2),
        (SubscriptionKind::Accounts, "accounts", 2, 2),
        (SubscriptionKind::Health, "health", 1, 1),
        (SubscriptionKind::TicketParams, "ticket_params", 1, 1),
        (SubscriptionKind::SafeDeployments, "safe_deployments", 2, 2),
    ] {
        let result = server
            .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
                subscription: kind,
                max_items: Some(max_items),
                max_seconds: Some(1),
            }))
            .await;
        let value = structured(&result);
        assert_eq!(value["subscription"], name);
        assert_eq!(
            value["items"].as_array().expect("items").len(),
            expected_items,
            "{name} returned the wrong number of items"
        );
        assert_eq!(value["health"]["status"], "untracked");
        assert_eq!(value["stopped_reason"], "max_items");
    }

    let channels = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::Channels,
            max_items: Some(1),
            max_seconds: Some(1),
        }))
        .await;
    let channels = structured(&channels);
    assert_eq!(channels["items"][0]["balance"]["unit"], "HOPR");

    let ticket_params = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::TicketParams,
            max_items: Some(1),
            max_seconds: Some(1),
        }))
        .await;
    let ticket_params = structured(&ticket_params);
    assert_eq!(ticket_params["items"][0]["ticket_price"]["value"], "1");

    let safes = server
        .subscription_snapshot(Parameters(SubscriptionSnapshotArgs {
            subscription: SubscriptionKind::SafeDeployments,
            max_items: Some(1),
            max_seconds: Some(1),
        }))
        .await;
    let safes = structured(&safes);
    assert!(
        safes["items"][0]["address"]
            .as_str()
            .is_some_and(|address| address.starts_with("0x"))
    );
}

#[tokio::test]
async fn declared_graphql_fields_exist_in_the_checked_in_schema() {
    let schema_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../client/target-api-schema.graphql");
    let schema = read_to_string(schema_path).expect("checked-in GraphQL schema");
    let roots = root_fields(&schema);

    for tool in TOOL_GRAPHQL_FIELDS {
        for field in tool.fields {
            let (root, name) = field.split_once('.').expect("Root.field");
            assert!(
                roots.get(root).is_some_and(|fields| fields.contains(name)),
                "tool `{}` depends on `{field}`, which is missing from the schema",
                tool.tool
            );
        }
    }

    let server = test_server(true, 50);
    let (client, server_task) = connect(server).await;
    let registered = tool_names(&client).await;
    let declared = TOOL_GRAPHQL_FIELDS
        .iter()
        .map(|tool| tool.tool.to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        registered, declared,
        "the MCP tool list and the schema dependency list must name the same tools"
    );
    shutdown(client, server_task).await;
}

#[tokio::test]
async fn indexer_status_rejects_a_sample_window_over_30_seconds() {
    let server = test_server(false, 50);
    let result = server
        .get_indexer_status(Parameters(GetIndexerStatusArgs {
            sample_seconds: Some(31),
        }))
        .await;
    assert_tool_error(&result, "invalid_argument");
}

#[tokio::test]
async fn transaction_arguments_are_validated() {
    let server = test_server(false, 50);
    for tx_id in [String::new(), "   ".into()] {
        let result = server.get_transaction(Parameters(GetTransactionArgs { tx_id })).await;
        assert_tool_error(&result, "invalid_argument");
    }
}

fn root_fields(schema: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut roots = BTreeMap::new();
    let mut current: Option<String> = None;
    let mut in_doc = false;

    for line in schema.lines() {
        let trimmed = line.trim_start();
        let doc_markers = trimmed.matches("\"\"\"").count();

        if in_doc {
            if doc_markers % 2 == 1 {
                in_doc = false;
            }
            continue;
        }
        if trimmed.starts_with("\"\"\"") {
            if doc_markers % 2 == 1 {
                in_doc = true;
            }
            continue;
        }

        if let Some(root) = current.as_mut() {
            if trimmed.starts_with('}') {
                current = None;
                continue;
            }
            if line.starts_with('\t')
                && !line.starts_with("\t\t")
                && let Some(field) = field_name(trimmed)
            {
                roots.entry(root.clone()).or_insert_with(BTreeSet::new).insert(field);
            }
            continue;
        }

        if let Some(rest) = trimmed.strip_prefix("type ") {
            let name = rest
                .split(|character: char| character.is_whitespace() || character == '{')
                .next()
                .unwrap_or_default();
            if !name.is_empty() && trimmed.contains('{') {
                current = Some(name.to_owned());
            }
        }
    }

    roots
}

fn field_name(line: &str) -> Option<String> {
    let name = line
        .chars()
        .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
        .collect::<String>();
    if name.is_empty() {
        return None;
    }
    let rest = line[name.len()..].trim_start();
    (rest.starts_with('(') || rest.starts_with(':')).then_some(name)
}
