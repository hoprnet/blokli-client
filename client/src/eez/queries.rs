use alloy_primitives::{Address, B256, U64, U256};
use async_trait::async_trait;
use eez_hopr_rpc::types::{AccountQuery, Direction};
use eez_native::{ANNOUNCEMENTS_ADDRESS, CHANNELS_ADDRESS, TOKEN_ADDRESS, announcements};
use hopr_types::primitive::prelude::{HoprBalance as HoprAmount, IntoEndian, XDaiBalance};
use serde_json::json;

use super::{
    EezClient,
    reads::{At, Resolved, hopr_amount, to_account},
    unsupported,
};
use crate::{
    CLIENT_VERSION,
    api::{Result, types::*, *},
    errors::ErrorKind,
};

pub(super) fn check_safe_filter(selector: &ChannelSelector) -> Result<()> {
    match selector.safe_address {
        Some(_) => Err(unsupported("channels of a safe")),
        None => Ok(()),
    }
}

impl At<'_> {
    pub(super) async fn select_accounts(&self, selector: &AccountSelector) -> Result<Vec<Account>> {
        let accounts = match selector {
            AccountSelector::KeyId(key_id) => self.account(AccountQuery::KeyId(*key_id)).await?.into_iter().collect(),
            AccountSelector::Address(address) => self
                .account(AccountQuery::ChainKey(Address::from(*address)))
                .await?
                .into_iter()
                .collect(),
            AccountSelector::PacketKey(packet_key) => self
                .account_by_packet_key(B256::from(*packet_key))
                .await?
                .into_iter()
                .collect(),
            AccountSelector::Any => self.accounts().await?,
        };
        accounts.into_iter().map(to_account).collect()
    }

    async fn chain_key_of(&self, key_id: KeyId) -> Result<Option<Address>> {
        Ok(self
            .account(AccountQuery::KeyId(key_id))
            .await?
            .map(|account| account.chain_key))
    }

    pub(super) async fn select_channels(&self, selector: &ChannelSelector) -> Result<Vec<Resolved>> {
        check_safe_filter(selector)?;
        let mut bulk = false;
        let edges = match &selector.filter {
            Some(ChannelFilter::ChannelId(id)) => self.channel(B256::from(*id)).await?.into_iter().collect(),
            Some(ChannelFilter::SourceKeyId(key_id)) => match self.chain_key_of(*key_id).await? {
                Some(node) => self.node_channels(node, Direction::Outgoing).await?,
                None => vec![],
            },
            Some(ChannelFilter::DestinationKeyId(key_id)) => match self.chain_key_of(*key_id).await? {
                Some(node) => self.node_channels(node, Direction::Incoming).await?,
                None => vec![],
            },
            Some(ChannelFilter::SourceAndDestinationKeyIds(source, destination)) => {
                match (
                    self.chain_key_of(*source).await?,
                    self.chain_key_of(*destination).await?,
                ) {
                    (Some(source), Some(destination)) => {
                        self.channel_between(source, destination).await?.into_iter().collect()
                    }
                    _ => vec![],
                }
            }
            None => {
                bulk = true;
                self.all_channels().await?
            }
        };
        let mut resolved = self.resolve(edges, bulk).await?;
        if let Some(status) = selector.status {
            resolved.retain(|r| r.channel.status == status);
        }
        Ok(resolved)
    }
}

impl EezClient {
    pub(super) async fn ticket_params(&self) -> TicketParameters {
        TicketParameters {
            min_ticket_winning_probability: self.cfg.min_ticket_winning_probability,
            ticket_price: hopr_amount(U256::from(self.cfg.ticket_price)),
        }
    }
}

#[async_trait]
impl BlokliQueryClient for EezClient {
    async fn count_accounts(&self, selector: AccountSelector) -> Result<u32> {
        let at = self.pin().await?;
        let count = match selector {
            AccountSelector::Any => at.account_count().await?,
            selector => at.select_accounts(&selector).await?.len() as u64,
        };
        Ok(u32::try_from(count).map_err(|_| ErrorKind::ParseError)?)
    }

    async fn query_accounts(&self, selector: AccountSelector) -> Result<Vec<Account>> {
        if matches!(selector, AccountSelector::Any) {
            return Err(ErrorKind::InvalidInput("querying accounts needs a filter").into());
        }
        self.pin().await?.select_accounts(&selector).await
    }

    async fn query_native_balance(&self, address: &ChainAddress) -> Result<NativeBalance> {
        let params = json!([Address::from(*address), self.cfg.block_tag.as_str()]);
        let wei: U256 = self.rpc.call("eth_getBalance", params).await?;
        Ok(NativeBalance {
            __typename: "NativeBalance".to_owned(),
            balance: TokenValueString(XDaiBalance::from_be_bytes(wei.to_be_bytes::<32>()).to_string()),
        })
    }

    async fn query_token_balance(&self, address: &ChainAddress, token: Token) -> Result<HoprBalance> {
        if token != Token::WxHOPR {
            return Err(unsupported("balances of tokens other than wxHOPR"));
        }
        let wei = self.pin().await?.balance(Address::from(*address)).await?;
        Ok(HoprBalance {
            __typename: "HoprBalance".to_owned(),
            balance: hopr_amount(wei),
        })
    }

    async fn query_transaction_count(&self, address: &ChainAddress) -> Result<u64> {
        // The next nonce, so the head is asked and not the configured tag.
        let params = json!([Address::from(*address), "pending"]);
        let count: U64 = self.rpc.call("eth_getTransactionCount", params).await?;
        Ok(count.to())
    }

    async fn query_safe_allowance(&self, _: &ChainAddress) -> Result<SafeHoprAllowance> {
        Err(unsupported("safe allowance"))
    }

    async fn query_redeemed_stats(&self, _: RedeemedStatsSelector) -> Result<RedeemedStats> {
        Err(unsupported("redemption statistics"))
    }

    async fn query_safe(&self, _: SafeSelector) -> Result<Vec<Safe>> {
        Err(unsupported("safes"))
    }

    async fn query_module_address_prediction(&self, _: ModulePredictionInput) -> Result<ChainAddress> {
        Err(unsupported("module address prediction"))
    }

    async fn count_channels(&self, selector: ChannelSelector) -> Result<u32> {
        let count = self.pin().await?.select_channels(&selector).await?.len();
        Ok(u32::try_from(count).map_err(|_| ErrorKind::ParseError)?)
    }

    async fn query_channel_stats(&self, selector: ChannelSelector) -> Result<ChannelStats> {
        let channels = self.pin().await?.select_channels(&selector).await?;
        let mut total = HoprAmount::zero();
        for resolved in &channels {
            total += resolved
                .channel
                .balance
                .0
                .parse::<HoprAmount>()
                .map_err(|_| ErrorKind::ParseError)?;
        }
        Ok(ChannelStats {
            count: i32::try_from(channels.len()).map_err(|_| ErrorKind::ParseError)?,
            balance: TokenValueString(total.to_string()),
        })
    }

    async fn query_channels(&self, selector: ChannelSelector) -> Result<ChannelsList> {
        if selector.filter.is_none() && selector.safe_address.is_none() {
            return Err(ErrorKind::InvalidInput("querying channels needs a filter").into());
        }
        let channels = self.pin().await?.select_channels(&selector).await?;
        Ok(ChannelsList {
            __typename: "ChannelsList".to_owned(),
            channels: channels.into_iter().map(|r| r.channel).collect(),
        })
    }

    async fn query_safes_balance(&self, _: Option<ChainAddress>) -> Result<SafesBalance> {
        Err(unsupported("safe balances"))
    }

    async fn count_services(&self, _: ServiceSelector) -> Result<u32> {
        // No service registry exists on EEZ: the truthful answer is an empty set.
        Ok(0)
    }

    async fn query_services(&self, _: ServiceSelector) -> Result<Vec<ServiceEntry>> {
        // No service registry exists on EEZ: the truthful answer is an empty set.
        Ok(Vec::new())
    }

    async fn query_live_services(&self, _: ServiceSelector) -> Result<Vec<ServiceEntry>> {
        // No service registry exists on EEZ: the truthful answer is an empty set.
        Ok(Vec::new())
    }

    async fn query_service_types(&self, _: Option<ServiceTypeId>) -> Result<Vec<ServiceTypeInfo>> {
        // No service registry exists on EEZ: the truthful answer is an empty set.
        Ok(Vec::new())
    }

    async fn query_service_registry_config(&self) -> Result<ServiceRegistryConfig> {
        Err(unsupported("services"))
    }

    async fn query_transaction_status(&self, tx_id: TxId) -> Result<Transaction> {
        self.transaction(&tx_id).await
    }

    async fn query_chain_info(&self) -> Result<ChainInfo> {
        let at = self.pin().await?;
        let info = at.chain_info().await?;
        let gas_price: U256 = self.rpc.call("eth_gasPrice", json!([])).await?;
        let priority_fee: U256 = self.rpc.call("eth_maxPriorityFeePerGas", json!([])).await?;
        let max_fee = at
            .block
            .base_fee_per_gas
            .map(|base| base.saturating_mul(U256::from(2)).saturating_add(priority_fee));

        let zero_address = format!("0x{}", hex::encode(Address::ZERO));
        let contract_addresses = json!({
            "announcements": ANNOUNCEMENTS_ADDRESS.to_string(),
            "channels": CHANNELS_ADDRESS.to_string(),
            "token": TOKEN_ADDRESS.to_string(),
            "module_implementation": zero_address,
            "node_safe_migration": zero_address,
            "node_safe_registry": zero_address,
            "node_stake_factory": zero_address,
            "service_registry": zero_address,
            "ticket_price_oracle": zero_address,
            "winning_probability_oracle": zero_address,
            "xhopr_token": zero_address,
        });
        let ticket_params = self.ticket_params().await;

        Ok(ChainInfo {
            channel_closure_grace_period: Uint64(info.notice_period_channel_closure.to_string()),
            channel_dst: Some(hex::encode(info.domain_separator)),
            block_number: i32::try_from(at.block.number.to::<u64>()).map_err(|_| ErrorKind::ParseError)?,
            chain_id: i32::try_from(info.chain_id).map_err(|_| ErrorKind::ParseError)?,
            gas_price: Some(gas_price.to_string()),
            ledger_dst: Some(hex::encode(info.ledger_domain_separator)),
            max_fee_per_gas: max_fee.map(|fee| fee.to_string()),
            max_priority_fee_per_gas: Some(priority_fee.to_string()),
            min_ticket_winning_probability: ticket_params.min_ticket_winning_probability,
            key_binding_fee: hopr_amount(U256::from(announcements::KEY_BINDING_FEE)),
            safe_registry_dst: Some(hex::encode(B256::ZERO)),
            ticket_price: ticket_params.ticket_price,
            network: self.cfg.network.clone(),
            contract_addresses: ContractAddressMap(contract_addresses.to_string()),
            expected_block_time: Uint64(self.cfg.expected_block_time.as_secs().to_string()),
            finality: Uint64(self.cfg.finality.to_string()),
        })
    }

    async fn query_version(&self) -> Result<String> {
        Ok(CLIENT_VERSION.to_owned())
    }

    async fn query_health(&self) -> Result<String> {
        self.pin().await?.chain_info().await?;
        Ok("ok".to_owned())
    }

    async fn query_compatibility(&self) -> Result<Compatibility> {
        Ok(Compatibility {
            api_version: CLIENT_VERSION.to_owned(),
            supported_client_versions: "*".to_owned(),
            features: vec![],
        })
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_pending_notes(
        &self,
        _: Option<u64>,
        _: Option<CurvyEventCursor>,
        _: u32,
    ) -> Result<CurvyPendingNotes> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_committed_notes(
        &self,
        _: Option<u64>,
        _: Option<CurvyEventCursor>,
        _: u32,
    ) -> Result<CurvyCommittedNotes> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_committed_nullifiers(
        &self,
        _: Option<u64>,
        _: Option<CurvyEventCursor>,
        _: u32,
    ) -> Result<CurvyCommittedNullifiers> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_sync_checkpoint(&self, _: Option<String>) -> Result<CurvySyncCheckpoint> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_sync_notes(&self, _: String, _: Option<u64>, _: u32) -> Result<CurvySyncNotePage> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_sync_nullifiers(&self, _: String, _: Option<u64>, _: u32) -> Result<CurvySyncNullifierPage> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_shard_roots(&self, _: String, _: Option<u64>, _: u32) -> Result<CurvyShardRootPage> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_aggregator_state(&self) -> Result<CurvyAggregatorState> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_note_status(&self, _: String) -> Result<CurvyNoteStatus> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_valid_notes_root(&self, _: String) -> Result<bool> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_nullifier_spent(&self, _: String) -> Result<bool> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_vault_fees(&self) -> Result<CurvyVaultFees> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_aggregator_fees(&self) -> Result<CurvyAggregatorFees> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_vault_token_count(&self) -> Result<CurvyVaultTokenCount> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_vault_token(&self, _: String) -> Result<CurvyVaultToken> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_entry_portal_address(&self, _: String, _: String) -> Result<String> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_exit_portal_address(&self, _: String, _: String, _: String) -> Result<String> {
        Err(unsupported("curvy"))
    }

    #[cfg(feature = "curvy")]
    async fn query_curvy_portal_registered(&self, _: String) -> Result<bool> {
        Err(unsupported("curvy"))
    }
}
