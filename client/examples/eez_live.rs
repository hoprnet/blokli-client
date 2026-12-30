//! Reads native HOPR state from a running EEZ node through the `hopr_*` API. Every answer is
//! verified against its storage proofs before it is printed.
//!
//! Usage: `cargo run -p blokli-client --features eez --example eez_live -- <l2-rpc-url> <chain-id> [latest|safe]`

use std::str::FromStr;

use blokli_client::{
    AccountSelector, BlokliQueryClient, ChannelFilter, ChannelSelector, ServiceSelector,
    eez::{BlockTag, EezClient, EezClientConfig},
    exports::Url,
    types::Token,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    anyhow::ensure!(args.len() >= 3, "usage: eez_live <l2-rpc-url> <chain-id> [latest|safe]");
    let mut cfg = EezClientConfig::new(Url::from_str(&args[1])?, args[2].parse()?);
    if args.get(3).map(String::as_str) == Some("latest") {
        cfg.block_tag = BlockTag::Latest;
    }
    let client = EezClient::new(cfg)?;

    let info = client.query_chain_info().await?;
    println!("chain info: {info:#?}");

    let count = client.count_accounts(AccountSelector::Any).await?;
    let mut accounts = Vec::new();
    for key_id in 0..count {
        accounts.extend(client.query_accounts(AccountSelector::KeyId(key_id)).await?);
    }
    println!("accounts ({}):", accounts.len());
    for account in &accounts {
        println!("  {account:?}");
    }

    println!(
        "channels: {:?}",
        client.query_channel_stats(ChannelSelector::default()).await?
    );
    for account in &accounts {
        let selector = ChannelSelector {
            filter: Some(ChannelFilter::SourceKeyId(account.keyid as u32)),
            ..Default::default()
        };
        for channel in client.query_channels(selector).await?.channels {
            println!("  outgoing from key id {}: {channel:?}", account.keyid);
        }
    }

    for account in &accounts {
        let address: [u8; 20] = hex::decode(account.chain_key.trim_start_matches("0x"))?
            .try_into()
            .map_err(|_| anyhow::anyhow!("bad chain key"))?;
        let balance = client.query_token_balance(&address, Token::WxHOPR).await?;
        println!("  balance {}: {balance:?}", account.chain_key);
    }

    println!("services: {}", client.count_services(ServiceSelector::Any).await?);
    Ok(())
}
