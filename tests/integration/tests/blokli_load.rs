use std::{collections::HashMap, ops::Mul, sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use blokli_client::api::{BlokliQueryClient, SafeSelector};
use blokli_integration_tests::{
    constants::parsed_safe_balance,
    fixtures::{IntegrationFixture, integration_fixture as fixture, poll_until},
    load,
};
use rstest::*;
use serial_test::serial;
use tokio::sync::Mutex;

#[rstest]
#[test_log::test(tokio::test)]
#[serial]
/// Deploy a safe for each account and announce it simultaneously, and then open a channel between each pair of safes
/// simultaneously. This test verifies that the system can handle multiple concurrent deployments and channel openings
/// without issues.
async fn open_multiple_channels_simultaneously(#[future(awt)] fixture: IntegrationFixture) -> Result<()> {
    let accounts = fixture.accounts();

    // deploy a safe for each account and announce it, all simultaneously
    let deploy_and_announce_futs = accounts
        .iter()
        .map(|account| fixture.deploy_safe_and_announce(account, parsed_safe_balance()));
    let _ = futures::future::join_all(deploy_and_announce_futs)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

    // Wait for all safes to be indexed rather than sleeping a fixed duration
    let safe_poll_futs = accounts.iter().map(|account| {
        let client = fixture.client().clone();
        let selector = SafeSelector::ChainKey(account.to_alloy_address().into());
        async move {
            poll_until(
                "safe module indexing",
                Duration::from_secs(30),
                Duration::from_millis(500),
                || {
                    let client = client.clone();
                    let selector = selector.clone();
                    async move { Ok(client.query_safe(selector).await?.into_iter().next()) }
                },
            )
            .await
        }
    });
    let _ = futures::future::try_join_all(safe_poll_futs).await?;

    // Collect module addresses for all safes
    let safes_futures = accounts.iter().map(|account| {
        fixture
            .client()
            .query_safe(SafeSelector::ChainKey(account.to_alloy_address().into()))
    });

    let modules_by_chain_key = futures::future::try_join_all(safes_futures)
        .await?
        .iter()
        .flat_map(|safes| safes.iter())
        .map(|safe| (safe.chain_key.clone(), safe.module_address.clone()))
        .collect::<HashMap<String, String>>();

    // Create all possible source/destination pairs (excluding self)
    let pairs = accounts.iter().flat_map(|src| {
        accounts
            .iter()
            .filter(move |dst| dst.address != src.address)
            .map(move |dst| (src, dst))
    });

    let fixture_ref = &fixture;

    let approve_futs = accounts.iter().map(|account| {
        let src_chain_key: String = account.address.to_string();
        let module_address = modules_by_chain_key
            .get(&src_chain_key)
            .cloned()
            .unwrap_or_else(|| panic!("Missing safe for source chain key {src_chain_key}"));

        async move {
            fixture_ref
                .approve(
                    account,
                    parsed_safe_balance().mul(accounts.len() - 1),
                    module_address.as_str(),
                )
                .await
        }
    });

    let _ = futures::future::try_join_all(approve_futs).await?;

    // Get the tx counts for each accounts and store them as hashmap of chain_key to tx_count
    let nonce_futures = accounts.iter().map(|account| async move {
        let nonce = fixture_ref.rpc().transaction_count(&account.address).await?;
        Ok::<(String, u64), anyhow::Error>((account.address.to_string(), nonce))
    });
    let nonces = futures::future::try_join_all(nonce_futures)
        .await?
        .into_iter()
        .collect::<HashMap<String, u64>>();

    let nonces_ref = Arc::new(Mutex::new(nonces));
    let open_channel_futs = pairs.map(|(src, dst)| {
        let nonces_ref = Arc::clone(&nonces_ref);
        let src_chain_key = src.address.to_string();
        let module_address = modules_by_chain_key
            .get(&src_chain_key)
            .cloned()
            .ok_or_else(|| anyhow!("Missing safe for source chain key {src_chain_key}"));

        async move {
            let module_address = module_address?;
            let nonce = {
                let mut nonces_guard = nonces_ref.lock().await;
                nonces_guard.get_mut(&src_chain_key).map(|value| {
                    let nonce_value = *value;
                    *value = nonce_value + 1;
                    nonce_value
                })
            };
            fixture_ref
                .open_channel(src, dst, parsed_safe_balance(), module_address.as_str(), nonce)
                .await
        }
    });

    let _ = futures::future::try_join_all(open_channel_futs).await?;

    Ok(())
}

#[rstest]
#[test_log::test(tokio::test)]
#[serial]
#[ignore = "load scenario; run with `just load-test`"]
/// Runs the load scenario configured through `LOAD_*` environment variables and writes the JSON result to
/// `LOAD_RESULT_PATH`. Needs `ANVIL_ACCOUNTS` of at least `LOAD_NODES + 1`. The report is written first; the test then
/// fails on node failures, when no event was received, or when an observer, session or node subscription was lost.
/// Missing events and latency are informational only.
async fn load_scenario(#[future(awt)] fixture: IntegrationFixture) -> Result<()> {
    let params = load::LoadParams::from_env()?;
    let report = load::run_scenario(&fixture, params).await?;
    let path = load::result_path();
    load::write_report(&report, &path).await?;

    tracing::info!(path = %path.display(), missing = report.events.totals.missing, "load result written");
    assert_eq!(
        report.node_failures, 0,
        "{} node lifecycles failed",
        report.node_failures
    );
    let sessions = report.sessions.as_ref();
    let node_subscribers = report.node_subscribers.as_ref();
    let expected = report.events.totals.expected
        + sessions.map_or(0, |sessions| sessions.events.totals.expected)
        + node_subscribers.map_or(0, |nodes| nodes.events.totals.expected);
    let received = report.events.totals.received
        + sessions.map_or(0, |sessions| sessions.events.totals.received)
        + node_subscribers.map_or(0, |nodes| nodes.events.totals.received);
    assert!(expected > 0, "the scenario produced no expected events");
    assert!(received > 0, "observers received no events");
    let mut silent = report.events.silent_kinds();
    if let Some(sessions) = sessions {
        silent.extend(sessions.events.silent_kinds());
        assert_eq!(sessions.open_failures, 0, "observer sessions failed to open");
        assert_eq!(sessions.lost_subscriptions, 0, "observer sessions lost a subscription");
    }
    if let Some(nodes) = node_subscribers {
        silent.extend(nodes.events.silent_kinds());
        assert_eq!(
            nodes.open_failures + nodes.stream_ends,
            0,
            "node subscriptions were lost"
        );
    }
    assert!(
        silent.is_empty(),
        "no event received for kinds {silent:?}; this points at the harness or the server, not at load"
    );
    assert_eq!(
        report.observers_lost_subscription(),
        0,
        "observers lost a subscription (stream ended or could not be opened)"
    );
    Ok(())
}
