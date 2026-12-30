//! Minimal JSON-RPC over HTTP.

use std::time::Duration;

use alloy_primitives::{Address, B256, U64, U256};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{api::Result, errors::ErrorKind};

/// Fields of a block that are read from `eth_getBlockByNumber`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Block {
    pub number: U64,
    pub hash: B256,
    pub timestamp: U64,
    pub base_fee_per_gas: Option<U256>,
}

/// Fields of a transaction receipt that decide its status.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Receipt {
    pub status: U64,
    pub block_number: U64,
    pub block_hash: B256,
}

/// Fields of a log that hint at what changed.
#[derive(Debug, Deserialize)]
pub(super) struct Log {
    pub address: Address,
    pub topics: Vec<B256>,
    pub data: alloy_primitives::Bytes,
}

#[derive(Deserialize)]
struct Response {
    #[serde(default)]
    result: Value,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

/// The refusal code Blokli would report for an error message of the node.
fn refusal_code(message: &str) -> Option<&'static str> {
    let message = message.to_lowercase();
    [
        ("already known", "ALREADY_KNOWN"),
        ("replacement transaction underpriced", "REPLACEMENT_UNDERPRICED"),
        ("nonce too low", "NONCE_TOO_LOW"),
        ("nonce too high", "NONCE_TOO_HIGH"),
        ("underpriced", "FEE_TOO_LOW"),
        ("less than block base fee", "FEE_TOO_LOW"),
        ("insufficient funds", "INSUFFICIENT_FUNDS"),
    ]
    .into_iter()
    .find_map(|(needle, code)| message.contains(needle).then_some(code))
}

#[derive(Clone, Debug)]
pub(super) struct Rpc {
    client: reqwest::Client,
    url: url::Url,
}

impl Rpc {
    pub fn new(url: url::Url, timeout: Duration) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(ErrorKind::from)?;
        Ok(Self { client, url })
    }

    pub async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
        let response: Response = self
            .client
            .post(self.url.clone())
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(ErrorKind::from)?
            .json()
            .await
            .map_err(ErrorKind::from)?;

        if let Some(error) = response.error {
            let code = refusal_code(&error.message).map_or_else(|| error.code.to_string(), str::to_owned);
            return Err(ErrorKind::BlokliError {
                kind: "rpc error",
                code,
                message: error.message,
            }
            .into());
        }

        Ok(serde_json::from_value(response.result).map_err(ErrorKind::from)?)
    }

    /// The header of a block given by tag or hex number.
    pub async fn block(&self, selector: &str) -> Result<Block> {
        self.call::<Option<Block>>("eth_getBlockByNumber", json!([selector, false]))
            .await?
            .ok_or_else(|| ErrorKind::NoData.into())
    }
}
