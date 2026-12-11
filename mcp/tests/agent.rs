//! A scripted agent run over the real stdio server and a stub Blokli.

mod common;

use anyhow::Context;
use common::{
    StubBlokli, account, accounts_response, chain_info_response, channel, channel_stats_response, channels_response,
    compatibility_response, health_response, transaction, transaction_response, version_response,
};
use rmcp::{
    RoleClient, ServiceExt,
    model::{CallToolRequestParams, JsonObject},
    service::RunningService,
    transport::TokioChildProcess,
};
use serde_json::{Value, json};

const ADDRESS: &str = "0x1111111111111111111111111111111111111111";
const PACKET_KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const HASH: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct QuestionBudget {
    calls: usize,
}

impl QuestionBudget {
    fn new() -> Self {
        Self { calls: 0 }
    }

    fn spend(&mut self) -> anyhow::Result<()> {
        self.calls += 1;
        anyhow::ensure!(
            self.calls <= 2,
            "the question needed more than 2 tool calls ({})",
            self.calls
        );
        Ok(())
    }
}

/// An agent with a per-question call budget. Every tool call spends from the same budget.
struct BudgetedAgent<'a> {
    client: &'a RunningService<RoleClient, ()>,
    budget: QuestionBudget,
}

impl<'a> BudgetedAgent<'a> {
    fn new(client: &'a RunningService<RoleClient, ()>) -> Self {
        Self {
            client,
            budget: QuestionBudget::new(),
        }
    }

    async fn call(&mut self, name: &'static str, arguments: Value) -> anyhow::Result<Value> {
        self.budget.spend()?;
        call(self.client, name, arguments).await
    }

    fn calls(&self) -> usize {
        self.budget.calls
    }
}

#[tokio::test]
async fn scripted_agent_answers_three_questions_within_two_calls_each() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            accounts_response(vec![account(1, ADDRESS, PACKET_KEY)]),
            channels_response(vec![
                channel(1, 1, 2, "OPEN", "1.5 wxHOPR"),
                channel(2, 1, 3, "OPEN", "2 wxHOPR"),
                channel(3, 1, 4, "CLOSED", "0.5 wxHOPR"),
            ]),
            channel_stats_response(3, "4 wxHOPR"),
            transaction_response(transaction("tx-1", "CONFIRMED", "2026-01-02T03:04:05Z", HASH)),
            chain_info_response(),
            health_response("OK"),
            version_response("0.38.3"),
            compatibility_response(),
        ],
        Vec::new(),
    )
    .await?;

    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_blokli-mcp"));
    command
        .arg("--url")
        .arg(stub.url().as_str())
        .arg("--page-size")
        .arg("50")
        .env("RUST_LOG", "warn");

    let transport = TokioChildProcess::new(command)?;
    let client = ().serve(transport).await?;

    let tools = client.list_all_tools().await?;
    let names: Vec<String> = tools.iter().map(|tool| tool.name.to_string()).collect();
    assert!(names.contains(&"query_channels".to_owned()));
    assert!(names.contains(&"get_transaction_status".to_owned()));
    assert!(names.contains(&"blokli_status".to_owned()));
    assert!(!names.contains(&"submit_transaction".to_owned()));

    // Question 1: find the node by address, then list its channels and total balance by key id.
    let mut channels_agent = BudgetedAgent::new(&client);
    let account = channels_agent
        .call("lookup_accounts", json!({ "address": ADDRESS }))
        .await?;
    let key_id = account["accounts"]
        .as_array()
        .and_then(|accounts| accounts.first())
        .and_then(|account| account["key_id"].as_u64())
        .context("the account lookup should return one account with a key id")?;
    let channels = channels_agent
        .call("query_channels", json!({ "source_key_id": key_id }))
        .await?;
    assert_eq!(channels_agent.calls(), 2);
    assert_eq!(channels["total_matches"], 3);
    assert_eq!(channels["total_balance"]["wei"], "4000000000000000000");
    assert_eq!(
        channels["channels"]
            .as_array()
            .context("channels should be an array")?
            .len(),
        3
    );

    // Question 2: what happened to this transaction?
    let mut transaction_agent = BudgetedAgent::new(&client);
    let transaction = transaction_agent
        .call("get_transaction_status", json!({ "tx_id": "tx-1" }))
        .await?;
    assert_eq!(transaction_agent.calls(), 1);
    assert_eq!(transaction["status"], "CONFIRMED");
    assert_eq!(transaction["transaction_hash"], HASH);

    // Question 3: is the view fresh?
    let mut freshness_agent = BudgetedAgent::new(&client);
    let freshness = freshness_agent.call("blokli_status", json!({})).await?;
    assert_eq!(freshness_agent.calls(), 1);
    assert_eq!(freshness["head_block"], 1234);
    assert!(freshness["head_block_lag"].is_null());
    assert!(
        freshness["head_block_lag_reason"]
            .as_str()
            .context("lag reason should be a string")?
            .contains("lag cannot be computed")
    );

    client.cancel().await?;
    Ok(())
}

#[tokio::test]
async fn a_question_that_exceeds_two_calls_fails() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            chain_info_response(),
            health_response("OK"),
            version_response("0.38.3"),
            compatibility_response(),
        ],
        Vec::new(),
    )
    .await?;

    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_blokli-mcp"));
    command.arg("--url").arg(stub.url().as_str()).env("RUST_LOG", "warn");

    let transport = TokioChildProcess::new(command)?;
    let client = ().serve(transport).await?;
    let mut agent = BudgetedAgent::new(&client);

    agent.call("blokli_status", json!({})).await?;
    agent.call("blokli_status", json!({})).await?;
    let error = agent
        .call("blokli_status", json!({}))
        .await
        .expect_err("the third tool call must exceed the budget");
    assert!(error.to_string().contains("more than 2 tool calls"));

    client.cancel().await?;
    Ok(())
}

async fn call(client: &RunningService<RoleClient, ()>, name: &'static str, arguments: Value) -> anyhow::Result<Value> {
    let arguments: JsonObject = arguments
        .as_object()
        .cloned()
        .context("tool arguments should be an object")?;
    let result = client
        .call_tool(CallToolRequestParams::new(name).with_arguments(arguments))
        .await?;

    anyhow::ensure!(
        !result.is_error.unwrap_or(false),
        "tool {name} returned an error: {:?}",
        result.structured_content
    );

    result
        .structured_content
        .context("the tool should return structured content")
}
