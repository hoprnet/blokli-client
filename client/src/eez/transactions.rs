use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy_primitives::{B256, Bytes, keccak256};
use async_trait::async_trait;
use futures_time::{future::FutureExt, time::Duration as FuturesTimeDuration};
use serde_json::{Value, json};

use super::{EezClient, reads::date_time, rpc::Receipt};
use crate::{
    api::{Result, types::*, *},
    errors::{ErrorKind, TrackingErrorKind},
};

impl EezClient {
    /// Status of a submitted transaction, from its receipt and the confirmation tag.
    ///
    /// Receipts are not proven. A receipt only counts if its block is the trusted one at that height.
    pub(super) async fn transaction(&self, tx_id: &str) -> Result<Transaction> {
        let hash: B256 = tx_id
            .parse()
            .map_err(|_| ErrorKind::InvalidInput("a transaction id is a transaction hash"))?;
        let receipt: Option<Receipt> = self.rpc.call("eth_getTransactionReceipt", json!([hash])).await?;

        let (status, submitted_at) = match receipt {
            Some(receipt) => {
                let block = self.rpc.block(&format!("{:#x}", receipt.block_number)).await?;
                let head = self.head(self.cfg.confirmation_tag).await?;
                let confirmed = head.number >= receipt.block_number
                    && self.heads.trusted_hash(receipt.block_number.to()).await? == receipt.block_hash.0;
                let status = match (confirmed, receipt.status.is_zero()) {
                    (false, _) => TransactionStatus::Submitted,
                    (true, true) => TransactionStatus::Reverted,
                    (true, false) => TransactionStatus::Confirmed,
                };
                (status, block.timestamp.to::<u64>())
            }
            None => {
                let pending: Value = self.rpc.call("eth_getTransactionByHash", json!([hash])).await?;
                if pending.is_null() {
                    return Err(ErrorKind::BlokliError {
                        kind: "invalid transaction id",
                        code: "NOT_FOUND".to_owned(),
                        message: format!("the node does not know the transaction {hash}"),
                    }
                    .into());
                }
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                (TransactionStatus::Submitted, now.as_secs())
            }
        };

        Ok(Transaction {
            id: cynic::Id::new(hash.to_string()),
            status,
            submitted_at: date_time(submitted_at)?,
            transaction_hash: Hex32(hash.to_string()),
            safe_execution: None,
        })
    }

    /// Polls until the transaction is confirmed or reverted. Failed polls are retried.
    async fn wait_for(&self, tx_id: &str) -> Result<Transaction> {
        loop {
            match self.transaction(tx_id).await {
                Ok(tx) if tx.status == TransactionStatus::Confirmed => return Ok(tx),
                Ok(tx) if tx.status == TransactionStatus::Reverted => {
                    return Err(ErrorKind::TrackingError(TrackingErrorKind::Reverted).into());
                }
                Ok(_) => {}
                Err(error) if matches!(error.kind(), ErrorKind::InvalidInput(_)) => return Err(error),
                Err(error) => tracing::warn!(%error, tx_id, "could not read the transaction status, retrying"),
            }
            tokio::time::sleep(self.cfg.poll_interval).await;
        }
    }
}

#[async_trait]
impl BlokliTransactionClient for EezClient {
    async fn submit_transaction(&self, signed_tx: &[u8]) -> Result<TxReceipt> {
        let expected = keccak256(signed_tx);
        let params = json!([Bytes::copy_from_slice(signed_tx)]);
        let hash: B256 = self.rpc.call("eth_sendRawTransaction", params).await?;
        if hash != expected {
            return Err(ErrorKind::ParseError.into());
        }
        Ok(hash.0)
    }

    async fn submit_and_track_transaction(&self, signed_tx: &[u8]) -> Result<TxId> {
        Ok(B256::from(self.submit_transaction(signed_tx).await?).to_string())
    }

    /// Waits for the confirmation tag to reach the transaction. The number of confirmations is not used.
    async fn submit_and_confirm_transaction(&self, signed_tx: &[u8], _: usize) -> Result<TxReceipt> {
        let hash = self.submit_transaction(signed_tx).await?;
        self.wait_for(&B256::from(hash).to_string())
            .timeout(FuturesTimeDuration::from(self.cfg.confirmation_timeout))
            .await
            .map_err(|_| ErrorKind::TrackingError(TrackingErrorKind::Timeout))??;
        Ok(hash)
    }

    async fn track_transaction(&self, tx_id: TxId, client_timeout: Duration) -> Result<TransactionTrackingOutcome> {
        match self
            .wait_for(&tx_id)
            .timeout(FuturesTimeDuration::from(client_timeout))
            .await
        {
            Ok(transaction) => Ok(TransactionTrackingOutcome::Confirmed(transaction?)),
            Err(_) => Ok(TransactionTrackingOutcome::StatusUnknown { tx_id }),
        }
    }
}
