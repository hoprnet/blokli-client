mod common;

use blokli_mcp::{McpConfig, error::ErrorCode, tools::SubmitTransactionParams, views::SnapshotKind};
use common::{StubBlokli, test_server};
use rmcp::handler::server::wrapper::Parameters;

const READ_TOOLS: &[&str] = &[
    "blokli_status",
    "get_balances",
    "get_redeemed_stats",
    "get_safes_balance",
    "get_transaction_status",
    "lookup_accounts",
    "lookup_safes",
    "query_channels",
    "snapshot_subscriptions",
];

#[tokio::test]
async fn the_write_tool_is_hidden_until_it_is_allowed() -> anyhow::Result<()> {
    let stub = StubBlokli::start(Vec::new(), Vec::new()).await?;

    let read_only = test_server(&stub, 50, false, 50, 10)?;
    let names = read_only.tool_names();
    assert!(!names.contains(&"submit_transaction".to_owned()));
    for tool in READ_TOOLS {
        assert!(names.contains(&(*tool).to_owned()), "missing read tool {tool}");
    }

    let with_write = test_server(&stub, 50, true, 50, 10)?;
    assert!(with_write.tool_names().contains(&"submit_transaction".to_owned()));

    Ok(())
}

#[tokio::test]
async fn calling_a_disabled_write_tool_is_forbidden() -> anyhow::Result<()> {
    let stub = StubBlokli::start(Vec::new(), Vec::new()).await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let error = match server
        .submit_transaction(Parameters(SubmitTransactionParams {
            signed_transaction_hex: "0xdeadbeef".to_owned(),
            tracking_timeout_seconds: None,
        }))
        .await
    {
        Ok(_) => panic!("a disabled write tool must be forbidden"),
        Err(error) => error,
    };

    assert_eq!(error.code, ErrorCode::Forbidden);
    Ok(())
}

#[test]
fn an_unknown_write_tool_is_rejected() {
    let url = "http://127.0.0.1:1".parse().expect("valid URL");
    let error = McpConfig::new(url, 50, 50, 10, vec!["drop_all".to_owned()])
        .expect_err("an unknown write tool must be rejected");
    assert!(error.to_string().contains("unknown write tool"));
}

#[test]
fn config_debug_redacts_the_endpoint() {
    let url = "https://user:secret@blokli.example.org/prefix?api_key=secret"
        .parse()
        .expect("valid URL");
    let config = McpConfig::new(url, 50, 50, 10, Vec::new()).expect("valid server configuration");
    let debug = format!("{config:?}");
    assert!(!debug.contains("secret"), "{debug}");
    assert!(!debug.contains("blokli.example.org"), "{debug}");
}

#[tokio::test]
async fn snapshot_kinds_are_stable_and_serializable() -> anyhow::Result<()> {
    for (kind, name) in [
        (SnapshotKind::Channels, "channels"),
        (SnapshotKind::Accounts, "accounts"),
        (SnapshotKind::Health, "health"),
        (SnapshotKind::TicketParameters, "ticket_parameters"),
        (SnapshotKind::SafeDeployments, "safe_deployments"),
    ] {
        assert_eq!(serde_json::to_string(&kind)?, format!("\"{name}\""));
    }
    Ok(())
}
