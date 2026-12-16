mod common;

use blokli_mcp::{
    tools::{
        AccountsParams, BalanceToken, BalancesParams, ChannelsParams, RedeemedStatsParams, SafeSelectorArg,
        SafesBalanceParams, SafesParams, SnapshotParams, SubmitTransactionParams, TransactionStatusParams,
    },
    views::{SnapshotKind, SnapshotSection},
};
use common::{
    SseEvent, StubBlokli, account, accounts_response, chain_info_response, channel, channel_stats_response,
    channels_response, compatibility_response, deduplicated_transaction_response, health_response,
    hopr_balance_response, native_balance_response, ok, redeemed_stats_response, safe, safe_allowance_response,
    safes_balance_response, safes_response, send_transaction_async_response, test_server, transaction,
    transaction_response, tx_count_response, unmined_diagnosis_response, version_response,
};
use rmcp::handler::server::wrapper::Parameters;
use serde_json::json;

const ADDRESS: &str = "0x1111111111111111111111111111111111111111";
const PACKET_KEY: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const HASH: &str = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[tokio::test]
async fn status_tool_reports_chain_health_version_and_lag_limit() -> anyhow::Result<()> {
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
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server.blokli_status().await?.0;

    assert_eq!(output.head_block, 1234);
    assert_eq!(output.chain.chain_id, 100);
    assert_eq!(output.chain.network, "rotsee");
    assert_eq!(output.health, "OK");
    assert_eq!(output.version, "0.38.3");
    assert!(output.head_block_lag.is_none());
    assert!(output.head_block_lag_reason.contains("lag cannot be computed"));
    assert_eq!(output.chain.ticket_price.wei, "100");
    assert_eq!(output.chain.ticket_price.units, "0.0000000000000001");
    assert_eq!(
        output.chain.contract_addresses["channels"],
        json!("0x77C9414043d27fdC98A6A2d73fc77b9b383092a7")
    );

    insta::assert_yaml_snapshot!(output);
    Ok(())
}

#[tokio::test]
async fn accounts_tool_returns_a_matching_account() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![accounts_response(vec![account(1, ADDRESS, PACKET_KEY)])],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .lookup_accounts(Parameters(AccountsParams {
            address: Some(ADDRESS.to_owned()),
            key_id: None,
            packet_key: None,
            next_cursor: None,
        }))
        .await?
        .0;

    assert_eq!(output.total_matches, 1);
    assert_eq!(output.accounts[0].key_id, 1);
    assert_eq!(output.accounts[0].chain_key, ADDRESS);
    assert_eq!(output.accounts[0].packet_key, PACKET_KEY);
    assert!(output.accounts[0].peer_id.is_some());
    assert_eq!(
        output.accounts[0].safe_address.as_deref(),
        Some("0x2222222222222222222222222222222222222222")
    );
    Ok(())
}

#[tokio::test]
async fn balances_tool_reports_wei_units_and_confirmed_nonce() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            native_balance_response("1234567890000000000"),
            hopr_balance_response("5000000000000000000"),
            safe_allowance_response("1000000000000000000"),
            tx_count_response(7),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .get_balances(Parameters(BalancesParams {
            address: ADDRESS.to_owned(),
            token: Some(BalanceToken::WxHopr),
        }))
        .await?
        .0;

    assert_eq!(output.native.wei, "1234567890000000000");
    assert_eq!(output.native.units, "1.23456789");
    assert_eq!(output.native.token, "xDai");
    assert_eq!(output.hopr.wei, "5000000000000000000");
    assert_eq!(output.hopr.units, "5");
    assert_eq!(output.hopr.token, "wxHOPR");
    assert_eq!(output.safe_hopr_allowance.wei, "1000000000000000000");
    assert_eq!(output.confirmed_nonce, 7);
    assert!(output.notes.iter().any(|note| note.contains("pending nonce")));
    Ok(())
}

#[tokio::test]
async fn balances_tool_reports_zero_allowance_when_the_address_is_not_a_safe() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            native_balance_response("1"),
            hopr_balance_response("2"),
            (
                "QuerySafeAllowance",
                ok(json!({
                    "safeHoprAllowance": {
                        "__typename": "QueryFailedError",
                        "code": "NOT_FOUND",
                        "message": "safe not found",
                    }
                })),
            ),
            tx_count_response(0),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .get_balances(Parameters(BalancesParams {
            address: ADDRESS.to_owned(),
            token: Some(BalanceToken::WxHopr),
        }))
        .await?
        .0;

    assert_eq!(output.safe_hopr_allowance.wei, "0");
    assert_eq!(output.safe_hopr_allowance.units, "0");
    assert!(output.notes.iter().any(|note| note.contains("may not be a Safe")));
    Ok(())
}

#[tokio::test]
async fn channels_tool_reports_total_balance_and_a_cursor() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            channels_response(vec![
                channel(1, 1, 2, "OPEN", "1.5 wxHOPR"),
                channel(2, 1, 3, "PENDINGTOCLOSE", "2 wxHOPR"),
                channel(3, 1, 4, "CLOSED", "0.5 wxHOPR"),
            ]),
            channel_stats_response(3, "4 wxHOPR"),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 2, false, 50, 10)?;

    let output = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(output.total_matches, 3);
    assert_eq!(output.total_balance.wei, "4000000000000000000");
    assert_eq!(output.total_balance.units, "4");
    assert_eq!(output.channels.len(), 2);
    assert!(output.next_cursor.is_some());
    assert_eq!(output.channels[0].channel_id, format!("{:064x}", 1));
    assert_eq!(output.channels[0].status, "OPEN");
    assert_eq!(output.channels[0].balance.wei, "1500000000000000000");

    insta::assert_yaml_snapshot!(output);
    Ok(())
}

#[tokio::test]
async fn safes_tool_returns_matching_safes() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![safes_response(vec![
            safe("0x1111111111111111111111111111111111111111", ADDRESS),
            safe("0x2222222222222222222222222222222222222222", ADDRESS),
        ])],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 1, false, 50, 10)?;

    let output = server
        .lookup_safes(Parameters(SafesParams {
            address: ADDRESS.to_owned(),
            selector: SafeSelectorArg::Owner,
            next_cursor: None,
        }))
        .await?
        .0;

    assert_eq!(output.total_matches, 2);
    assert_eq!(output.safes.len(), 1);
    assert!(output.next_cursor.is_some());
    assert_eq!(output.safes[0].address, "0x1111111111111111111111111111111111111111");
    assert_eq!(output.safes[0].threshold.as_deref(), Some("2"));
    Ok(())
}

#[tokio::test]
async fn safes_balance_tool_reports_the_aggregate() -> anyhow::Result<()> {
    let stub = StubBlokli::start(vec![safes_balance_response(2, "42.5 wxHOPR")], Vec::new()).await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .get_safes_balance(Parameters(SafesBalanceParams {
            owner_address: Some(ADDRESS.to_owned()),
        }))
        .await?
        .0;

    assert_eq!(output.count, 2);
    assert_eq!(output.balance.wei, "42500000000000000000");
    assert_eq!(output.balance.units, "42.5");
    assert_eq!(output.owner_address.as_deref(), Some(ADDRESS));
    Ok(())
}

#[tokio::test]
async fn transaction_tool_reports_status_and_normalizes_the_timestamp() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![transaction_response(transaction(
            "tx-1",
            "CONFIRMED",
            "2026-01-02T03:04:05+02:00",
            HASH,
        ))],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .get_transaction_status(Parameters(TransactionStatusParams {
            tx_id: "tx-1".to_owned(),
        }))
        .await?
        .0;

    assert_eq!(output.id, "tx-1");
    assert_eq!(output.status, "CONFIRMED");
    assert_eq!(output.submitted_at, "2026-01-02T01:04:05Z");
    assert_eq!(output.transaction_hash, HASH);
    Ok(())
}

#[tokio::test]
async fn redeemed_stats_tool_reports_aggregates() -> anyhow::Result<()> {
    let stub = StubBlokli::start(vec![redeemed_stats_response()], Vec::new()).await?;
    let server = test_server(&stub, 50, false, 50, 10)?;

    let output = server
        .get_redeemed_stats(Parameters(RedeemedStatsParams {
            safe_address: Some(ADDRESS.to_owned()),
            node_address: None,
        }))
        .await?
        .0;

    assert_eq!(output.stats.redeemed_amount.wei, "1500000000000000000");
    assert_eq!(output.stats.redemption_count, 3);
    assert_eq!(output.stats.rejected_amount.wei, "500000000000000000");
    assert_eq!(output.stats.rejection_count, 1);
    Ok(())
}

#[tokio::test]
async fn snapshot_tool_collects_events_and_reports_silent_subscriptions() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        Vec::new(),
        vec![
            SseEvent::new(vec![("channelUpdated", channel(1, 1, 2, "OPEN", "1 wxHOPR"))]),
            SseEvent::new(vec![("channelUpdated", channel(2, 1, 3, "OPEN", "2 wxHOPR"))]),
        ],
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 2)?;

    let collected = server
        .snapshot_subscriptions(Parameters(SnapshotParams {
            subscriptions: vec![SnapshotKind::Channels],
            max_events: Some(2),
            max_wait_seconds: Some(2),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(collected.stopped_because, "max_events");
    assert!(collected.silent.is_empty());
    let channels = section(&collected.sections, SnapshotKind::Channels);
    assert_eq!(channels.count, 2);
    assert!(channels.error.is_none());
    stub.wait_for_sse_closed().await?;

    let silent = server
        .snapshot_subscriptions(Parameters(SnapshotParams {
            subscriptions: vec![SnapshotKind::Accounts],
            max_events: Some(2),
            max_wait_seconds: Some(1),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(silent.stopped_because, "timeout");
    assert_eq!(silent.silent, vec![SnapshotKind::Accounts]);
    let accounts = section(&silent.sections, SnapshotKind::Accounts);
    assert_eq!(accounts.count, 0);
    assert!(accounts.silent);
    stub.wait_for_sse_closed().await?;

    Ok(())
}

#[tokio::test]
async fn a_max_events_snapshot_does_not_mark_unseen_subscriptions_silent() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        Vec::new(),
        vec![SseEvent::new(vec![(
            "channelUpdated",
            channel(1, 1, 2, "OPEN", "1 wxHOPR"),
        )])],
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 2)?;

    let output = server
        .snapshot_subscriptions(Parameters(SnapshotParams {
            subscriptions: vec![SnapshotKind::Channels, SnapshotKind::Accounts],
            max_events: Some(1),
            max_wait_seconds: Some(2),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(output.stopped_because, "max_events");
    assert!(output.silent.is_empty());
    let accounts = section(&output.sections, SnapshotKind::Accounts);
    assert_eq!(accounts.count, 0);
    assert!(!accounts.silent);
    stub.wait_for_sse_closed().await?;
    Ok(())
}

#[tokio::test]
async fn a_subscription_error_ends_the_stream_instead_of_spinning() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        Vec::new(),
        vec![SseEvent::new(Vec::new()).with_error(json!({ "message": "subscription failed" }))],
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 1)?;

    let output = server
        .snapshot_subscriptions(Parameters(SnapshotParams {
            subscriptions: vec![SnapshotKind::Channels],
            max_events: Some(5),
            max_wait_seconds: Some(1),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(output.stopped_because, "streams_ended");
    let channels = section(&output.sections, SnapshotKind::Channels);
    assert_eq!(channels.count, 0);
    assert!(!channels.silent);
    assert_eq!(
        channels
            .error
            .as_ref()
            .expect("the stream error should be reported")
            .code,
        "UPSTREAM_ERROR"
    );
    stub.wait_for_sse_closed().await?;
    Ok(())
}

#[tokio::test]
async fn snapshot_tool_collects_every_subscription_kind() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        Vec::new(),
        vec![
            SseEvent::new(vec![("channelUpdated", channel(1, 1, 2, "OPEN", "1 wxHOPR"))]),
            SseEvent::new(vec![("accountUpdated", account(1, ADDRESS, PACKET_KEY))]),
            SseEvent::new(vec![("health", json!("READY"))]),
            SseEvent::new(vec![(
                "ticketParametersUpdated",
                json!({
                    "minTicketWinningProbability": 0.5,
                    "ticketPrice": "0.001 wxHOPR",
                }),
            )]),
            SseEvent::new(vec![(
                "safeDeployed",
                safe("0x1111111111111111111111111111111111111111", ADDRESS),
            )]),
        ],
    )
    .await?;
    let server = test_server(&stub, 50, false, 50, 2)?;

    let output = server
        .snapshot_subscriptions(Parameters(SnapshotParams {
            subscriptions: vec![
                SnapshotKind::Channels,
                SnapshotKind::Accounts,
                SnapshotKind::Health,
                SnapshotKind::TicketParameters,
                SnapshotKind::SafeDeployments,
            ],
            max_events: Some(5),
            max_wait_seconds: Some(2),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(output.stopped_because, "max_events");
    assert!(output.silent.is_empty());
    for kind in [
        SnapshotKind::Channels,
        SnapshotKind::Accounts,
        SnapshotKind::Health,
        SnapshotKind::TicketParameters,
        SnapshotKind::SafeDeployments,
    ] {
        let section = section(&output.sections, kind);
        assert_eq!(section.count, 1, "subscription {kind:?} should yield one event");
        assert!(!section.silent);
    }
    assert_eq!(output.sections.len(), 5);

    Ok(())
}

#[tokio::test]
async fn submit_transaction_tool_returns_a_timed_out_result_instead_of_an_error() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            send_transaction_async_response("tx-1", "SUBMITTED", HASH),
            transaction_response(transaction("tx-1", "PENDING", "2026-01-02T03:04:05Z", HASH)),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, true, 50, 1)?;

    let output = server
        .submit_transaction(Parameters(SubmitTransactionParams {
            signed_transaction_hex: "0xdeadbeef".to_owned(),
            tracking_timeout_seconds: Some(1),
        }))
        .await?
        .0;

    assert_eq!(output.tx_id, "tx-1");
    assert_eq!(output.status, "timed_out");
    assert_eq!(output.transaction_hash.as_deref(), Some(HASH));
    assert_eq!(output.blokli_status.as_deref(), Some("PENDING"));
    assert!(output.transaction.is_some());
    assert!(output.unmined_diagnosis.is_none());
    assert!(output.error.is_none());
    assert!(output.note.contains("do not submit a replacement"));
    stub.wait_for_sse_closed().await?;
    Ok(())
}

#[tokio::test]
async fn submit_transaction_tool_reports_the_unmined_diagnosis() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            deduplicated_transaction_response("tx-1", "TIMEOUT", HASH),
            unmined_diagnosis_response(),
            transaction_response(transaction("tx-1", "TIMEOUT", "2026-01-02T03:04:05Z", HASH)),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 50, true, 50, 1)?;

    let output = server
        .submit_transaction(Parameters(SubmitTransactionParams {
            signed_transaction_hex: "0xdeadbeef".to_owned(),
            tracking_timeout_seconds: Some(1),
        }))
        .await?
        .0;

    assert_eq!(output.tx_id, "tx-1");
    assert_eq!(output.status, "timed_out");
    assert_eq!(output.transaction_hash.as_deref(), Some(HASH));
    let diagnosis = output
        .unmined_diagnosis
        .as_ref()
        .expect("the deduplicated timeout should carry a diagnosis");
    assert_eq!(diagnosis["reason"], "Underpriced");
    assert_eq!(diagnosis["retry_after_seconds"], 30);
    Ok(())
}

#[tokio::test]
async fn submit_transaction_tool_keeps_the_tx_id_and_hash_when_tracking_fails() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            send_transaction_async_response("tx-1", "SUBMITTED", HASH),
            transaction_response(transaction("tx-1", "REVERTED", "2026-01-02T03:04:05Z", HASH)),
        ],
        vec![SseEvent::new(vec![(
            "transactionUpdated",
            transaction("tx-1", "REVERTED", "2026-01-02T03:04:05Z", HASH),
        )])],
    )
    .await?;
    let server = test_server(&stub, 50, true, 50, 1)?;

    let output = server
        .submit_transaction(Parameters(SubmitTransactionParams {
            signed_transaction_hex: "0xdeadbeef".to_owned(),
            tracking_timeout_seconds: Some(1),
        }))
        .await?
        .0;

    assert_eq!(output.tx_id, "tx-1");
    assert_eq!(output.status, "reverted");
    assert_eq!(output.transaction_hash.as_deref(), Some(HASH));
    assert!(output.transaction.is_some());
    let error = output.error.as_ref().expect("the tracking failure should be reported");
    assert_eq!(error.code, "UPSTREAM_ERROR");
    stub.wait_for_sse_closed().await?;
    Ok(())
}

#[tokio::test]
async fn submit_transaction_tool_marks_a_tracking_stream_error_as_non_terminal() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            send_transaction_async_response("tx-1", "SUBMITTED", HASH),
            transaction_response(transaction("tx-1", "PENDING", "2026-01-02T03:04:05Z", HASH)),
        ],
        vec![SseEvent::new(Vec::new()).with_error(json!({ "message": "tracking stream failed" }))],
    )
    .await?;
    let server = test_server(&stub, 50, true, 50, 1)?;

    let output = server
        .submit_transaction(Parameters(SubmitTransactionParams {
            signed_transaction_hex: "0xdeadbeef".to_owned(),
            tracking_timeout_seconds: Some(1),
        }))
        .await?
        .0;

    assert_eq!(output.tx_id, "tx-1");
    assert_eq!(output.status, "tracking_error");
    assert_eq!(output.transaction_hash.as_deref(), Some(HASH));
    assert!(output.transaction.is_some());
    assert!(output.note.contains("may still confirm"));
    assert!(output.note.contains("get_transaction_status"));
    assert!(output.note.contains("do not submit a replacement"));
    assert!(!output.note.contains("Blokli reported a terminal transaction state"));
    let error = output.error.as_ref().expect("the tracking failure should be reported");
    assert_eq!(error.code, "UPSTREAM_ERROR");
    stub.wait_for_sse_closed().await?;
    Ok(())
}

fn section(sections: &[SnapshotSection], kind: SnapshotKind) -> &SnapshotSection {
    sections
        .iter()
        .find(|section| section.kind == kind)
        .expect("the requested snapshot section should exist")
}
