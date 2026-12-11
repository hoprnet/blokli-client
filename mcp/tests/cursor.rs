mod common;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use blokli_mcp::{
    error::ErrorCode,
    tools::{ChannelsParams, SafeSelectorArg, SafesParams},
};
use common::{StubBlokli, channel, channel_stats_response, channels_response, safe, safes_response, test_server};
use rmcp::handler::server::wrapper::Parameters;
use serde_json::{Value, json};

const ADDRESS: &str = "0x1111111111111111111111111111111111111111";

#[tokio::test]
async fn a_large_result_returns_a_cursor_that_reaches_the_rest() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            channels_response(vec![
                channel(3, 1, 4, "OPEN", "3 wxHOPR"),
                channel(1, 1, 2, "OPEN", "1 wxHOPR"),
                channel(2, 1, 3, "OPEN", "2 wxHOPR"),
            ]),
            channel_stats_response(3, "6 wxHOPR"),
            safes_response(vec![safe(ADDRESS, ADDRESS)]),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 2, false, 50, 10)?;

    let first = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            ..Default::default()
        }))
        .await?
        .0;
    assert_eq!(first.channels.len(), 2);
    let cursor = first.next_cursor.clone().expect("the first page needs a cursor");
    let first_ids: Vec<String> = first
        .channels
        .iter()
        .map(|channel| channel.channel_id.clone())
        .collect();
    assert_eq!(first_ids, vec![format!("{:064x}", 1), format!("{:064x}", 2)]);

    let second = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            next_cursor: Some(cursor.clone()),
            ..Default::default()
        }))
        .await?
        .0;
    assert_eq!(second.channels.len(), 1);
    assert!(second.next_cursor.is_none());
    assert_eq!(second.channels[0].channel_id, format!("{:064x}", 3));

    let wrong_tool = server
        .lookup_safes(Parameters(SafesParams {
            address: ADDRESS.to_owned(),
            selector: SafeSelectorArg::Owner,
            next_cursor: Some(cursor.clone()),
        }))
        .await
        .err()
        .expect("a cursor from another tool must be rejected");
    assert_eq!(wrong_tool.code, ErrorCode::InvalidArgument);

    let changed_filters = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(2),
            next_cursor: Some(cursor.clone()),
            ..Default::default()
        }))
        .await
        .err()
        .expect("a cursor from another filter set must be rejected");
    assert_eq!(changed_filters.code, ErrorCode::InvalidArgument);

    let malformed = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            next_cursor: Some("not-a-cursor".to_owned()),
            ..Default::default()
        }))
        .await
        .err()
        .expect("a malformed cursor must be rejected");
    assert_eq!(malformed.code, ErrorCode::InvalidArgument);

    let past_the_end = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            next_cursor: Some(cursor_past_the_end(&cursor)?),
            ..Default::default()
        }))
        .await
        .err()
        .expect("a cursor at the end of the result must be rejected");
    assert_eq!(past_the_end.code, ErrorCode::InvalidArgument);

    Ok(())
}

#[tokio::test]
async fn a_last_page_of_exactly_the_page_size_has_no_cursor() -> anyhow::Result<()> {
    let stub = StubBlokli::start(
        vec![
            channels_response(vec![
                channel(1, 1, 2, "OPEN", "1 wxHOPR"),
                channel(2, 1, 3, "OPEN", "2 wxHOPR"),
                channel(3, 1, 4, "OPEN", "3 wxHOPR"),
                channel(4, 1, 5, "OPEN", "4 wxHOPR"),
            ]),
            channel_stats_response(4, "10 wxHOPR"),
        ],
        Vec::new(),
    )
    .await?;
    let server = test_server(&stub, 2, false, 50, 10)?;

    let first = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            ..Default::default()
        }))
        .await?
        .0;
    let cursor = first.next_cursor.expect("the first page needs a cursor");

    let last = server
        .query_channels(Parameters(ChannelsParams {
            source_key_id: Some(1),
            next_cursor: Some(cursor),
            ..Default::default()
        }))
        .await?
        .0;

    assert_eq!(last.channels.len(), 2);
    assert!(last.next_cursor.is_none());
    Ok(())
}

/// Decodes a real cursor and moves its offset past the end while keeping its filter fingerprint.
fn cursor_past_the_end(cursor: &str) -> anyhow::Result<String> {
    let bytes = URL_SAFE_NO_PAD.decode(cursor)?;
    let mut payload: Value = serde_json::from_slice(&bytes)?;
    payload["offset"] = json!(3);
    Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload)?))
}
