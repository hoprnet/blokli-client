//! The backend against a mock node that runs the native contracts and proves its state.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use alloy_consensus::Header;
use alloy_primitives::{Address, B256, Bytes, U256, Uint, keccak256, utils::format_ether};
use alloy_rpc_types_eth::{EIP1186AccountProofResponse, EIP1186StorageProof};
use alloy_sol_types::{SolCall, SolEvent};
use alloy_trie::{EMPTY_ROOT_HASH, HashBuilder, KECCAK_EMPTY, Nibbles, TrieAccount, proof::ProofRetainer};
use anyhow::Context;
use async_trait::async_trait;
use eez_native::{
    ANNOUNCEMENTS_ADDRESS, CHANNELS_ADDRESS, NATIVE_ADDRESSES, NativeCall, NativeHost, TOKEN_ADDRESS,
    announcements::{self, IAnnouncements},
    channels::{self, IChannels},
    execute, token,
};
use futures::{Stream, StreamExt};
use mockito::{Matcher, Mock, ServerGuard};
use serde_json::{Value, json};

use super::{BlockTag, EezClient, EezClientConfig, TrustedHeads, VerificationStats};
use crate::{
    api::{Result, types::*, *},
    errors::{ErrorKind, RefusalCode, TrackingErrorKind},
};

const CHAIN_ID: u64 = 6290;
const ALICE: Address = Address::repeat_byte(0xa1);
const BOB: Address = Address::repeat_byte(0xb0);
const CAROL: Address = Address::repeat_byte(0xca);
const STAKE: u64 = 1_000_000_000_000_000_000;
const MULTIADDR: &str = "/dns4/a-rather-long-host-name.example.org/tcp/9091";
const RAW_TX: &[u8] = &[2, 1, 2, 3];

type Storage = BTreeMap<(Address, U256), U256>;
type Tamper = (&'static str, fn(&mut Value));

#[derive(Default)]
struct Host {
    storage: Storage,
    logs: Vec<(Address, Vec<B256>, Bytes)>,
}

impl NativeHost for Host {
    fn sload(&mut self, address: Address, key: U256) -> std::result::Result<U256, String> {
        Ok(self.storage.get(&(address, key)).copied().unwrap_or_default())
    }

    fn sstore(&mut self, address: Address, key: U256, value: U256) -> std::result::Result<(), String> {
        self.storage.insert((address, key), value);
        Ok(())
    }

    fn log(&mut self, address: Address, topics: Vec<B256>, data: Bytes) {
        self.logs.push((address, topics, data));
    }
}

struct Block {
    header: Header,
    storage: Storage,
    logs: Vec<(Address, Vec<B256>, Bytes)>,
}

#[derive(Default)]
struct Chain {
    host: Host,
    blocks: Vec<Block>,
    safe: usize,
    tamper: Option<Tamper>,
    /// Block and success of mined transactions; unmined ones are pending.
    transactions: HashMap<B256, Option<(usize, bool)>>,
    send_error: Option<&'static str>,
}

fn trie(mut leaves: Vec<(B256, Vec<u8>)>, targets: &[B256]) -> (B256, Vec<Vec<Bytes>>) {
    let targets: Vec<Nibbles> = targets.iter().map(Nibbles::unpack).collect();
    let mut builder = HashBuilder::default().with_proof_retainer(ProofRetainer::from_iter(targets.clone()));
    leaves.sort();
    for (key, value) in &leaves {
        builder.add_leaf(Nibbles::unpack(key), value);
    }
    let root = if leaves.is_empty() {
        EMPTY_ROOT_HASH
    } else {
        builder.root()
    };
    let nodes = builder.take_proof_nodes();
    let proofs = targets
        .iter()
        .map(|target| {
            if leaves.is_empty() {
                return vec![];
            }
            nodes
                .matching_nodes_sorted(target)
                .into_iter()
                .map(|(_, node)| node)
                .collect()
        })
        .collect();
    (root, proofs)
}

fn storage_leaves(storage: &Storage, address: Address) -> Vec<(B256, Vec<u8>)> {
    storage
        .iter()
        .filter(|((owner, _), value)| *owner == address && !value.is_zero())
        .map(|((_, slot), value)| (keccak256(B256::from(*slot)), alloy_rlp::encode(value)))
        .collect()
}

/// State root and account proof of `target`.
fn account_trie(storage: &Storage, target: Address) -> (B256, Vec<Bytes>) {
    let leaves = NATIVE_ADDRESSES
        .iter()
        .map(|address| {
            let account = TrieAccount {
                nonce: 1,
                balance: U256::ZERO,
                storage_root: trie(storage_leaves(storage, *address), &[]).0,
                code_hash: KECCAK_EMPTY,
            };
            (keccak256(address), alloy_rlp::encode(account))
        })
        .collect();
    let (root, mut proofs) = trie(leaves, &[keccak256(target)]);
    (root, proofs.remove(0))
}

fn prove(storage: &Storage, address: Address, slots: &[U256]) -> EIP1186AccountProofResponse {
    let keys: Vec<B256> = slots.iter().map(|slot| keccak256(B256::from(*slot))).collect();
    let (storage_hash, proofs) = trie(storage_leaves(storage, address), &keys);
    EIP1186AccountProofResponse {
        address,
        balance: U256::ZERO,
        code_hash: KECCAK_EMPTY,
        nonce: 1,
        storage_hash,
        account_proof: account_trie(storage, address).1,
        storage_proof: slots
            .iter()
            .zip(proofs)
            .map(|(slot, proof)| EIP1186StorageProof {
                key: B256::from(*slot).into(),
                value: storage.get(&(address, *slot)).copied().unwrap_or_default(),
                proof,
            })
            .collect(),
    }
}

/// Records the slots read, to prove all of them.
struct Reads<'a> {
    storage: &'a Storage,
    address: Address,
    slots: Vec<U256>,
}

impl Reads<'_> {
    fn read(&mut self, slot: U256) -> U256 {
        if !self.slots.contains(&slot) {
            self.slots.push(slot);
        }
        self.storage.get(&(self.address, slot)).copied().unwrap_or_default()
    }

    fn account(&mut self, key_id: u32) -> Value {
        let binding = announcements::key_binding_slot(key_id);
        let packet_key = self.read(binding + U256::from(2));
        let chain_key = Address::from_word(self.read(binding + U256::from(3)).into());
        let head = self.read(announcements::multiaddr_slot(chain_key));
        let words: Vec<U256> = announcements::multiaddr_slots(chain_key, head)
            .into_iter()
            .map(|slot| self.read(slot))
            .collect();
        let multiaddr = announcements::decode_multiaddr(&words);
        json!({
            "keyId": format!("{key_id:#x}"),
            "chainKey": chain_key,
            "packetKey": B256::from(packet_key),
            "multiaddr": (!multiaddr.is_empty()).then(|| String::from_utf8_lossy(&multiaddr).into_owned()),
        })
    }

    fn channel(&mut self, source: Address, destination: Address) -> Value {
        let id = channels::channel_id(source, destination);
        let word = self.read(channels::channel_slot(id));
        let mut channel = channel_json(word);
        channel["channelId"] = json!(id);
        channel["source"] = json!(source);
        channel["destination"] = json!(destination);
        channel
    }

    fn proof(&self) -> Vec<EIP1186AccountProofResponse> {
        vec![prove(self.storage, self.address, &self.slots)]
    }
}

fn channel_json(word: U256) -> Value {
    let data = eez_hopr_rpc::types::ChannelData::unpack(word);
    serde_json::to_value(data).unwrap_or_default()
}

fn quantity(value: impl std::fmt::LowerHex) -> String {
    format!("{value:#x}")
}

fn parse_number(value: &Value) -> Option<usize> {
    usize::from_str_radix(value.as_str()?.strip_prefix("0x")?, 16).ok()
}

impl Chain {
    fn call(&mut self, caller: Address, contract: Address, input: Vec<u8>) -> anyhow::Result<()> {
        let call = NativeCall {
            caller,
            input: &input,
            value: U256::ZERO,
            is_static: false,
            gas_limit: 1_000_000,
            chain_id: CHAIN_ID,
            timestamp: 1_000,
        };
        execute(contract, &mut self.host, &call)
            .context("no native contract")?
            .map_err(|error| anyhow::anyhow!("native call failed: {error:?}"))?;
        Ok(())
    }

    fn set(&mut self, address: Address, slot: U256, value: U256) {
        self.host.storage.insert((address, slot), value);
    }

    /// Writes a key binding as the token hook would, then announces the multiaddress.
    fn announce(&mut self, key_id: u32, node: Address, multiaddr: Option<&str>) -> anyhow::Result<()> {
        let base = announcements::key_binding_slot(key_id);
        let packet_key = B256::repeat_byte(node[0]);
        self.set(ANNOUNCEMENTS_ADDRESS, base + U256::from(2), packet_key.into());
        self.set(ANNOUNCEMENTS_ADDRESS, base + U256::from(3), node.into_word().into());
        let next = U256::from(key_id + 1);
        self.set(
            ANNOUNCEMENTS_ADDRESS,
            announcements::offchain_key_id_slot(packet_key),
            next,
        );
        self.set(ANNOUNCEMENTS_ADDRESS, announcements::chain_key_id_slot(node), next);
        self.set(ANNOUNCEMENTS_ADDRESS, announcements::key_binding_count_slot(), next);
        let event = IAnnouncements::KeyBinding {
            ed25519_sig_0: B256::ZERO,
            ed25519_sig_1: B256::ZERO,
            ed25519_pub_key: packet_key,
            chain_key: node,
            key_id: U256::from(key_id),
        }
        .encode_log_data();
        self.host
            .logs
            .push((ANNOUNCEMENTS_ADDRESS, event.topics().to_vec(), event.data));
        if let Some(multiaddr) = multiaddr {
            let call = IAnnouncements::announceCall {
                baseMultiaddr: multiaddr.to_owned(),
            };
            self.call(node, ANNOUNCEMENTS_ADDRESS, call.abi_encode())?;
        }
        Ok(())
    }

    fn fund(&mut self, source: Address, destination: Address) -> anyhow::Result<()> {
        let call = IChannels::fundChannelCall {
            account: destination,
            amount: Uint::from(STAKE),
        };
        self.call(source, CHANNELS_ADDRESS, call.abi_encode())
    }

    fn mine(&mut self) {
        let header = Header {
            number: self.blocks.len() as u64,
            parent_hash: self
                .blocks
                .last()
                .map(|block| block.header.hash_slow())
                .unwrap_or_default(),
            state_root: account_trie(&self.host.storage, TOKEN_ADDRESS).0,
            base_fee_per_gas: Some(7),
            timestamp: 1_000 + self.blocks.len() as u64,
            ..Default::default()
        };
        self.blocks.push(Block {
            header,
            storage: self.host.storage.clone(),
            logs: std::mem::take(&mut self.host.logs),
        });
    }

    fn mine_safe(&mut self) {
        self.mine();
        self.safe = self.blocks.len() - 1;
    }

    fn block(&self, selector: &Value) -> Option<&Block> {
        let index = match selector.as_str()? {
            "latest" => self.blocks.len().checked_sub(1)?,
            "safe" | "finalized" => self.safe,
            _ => parse_number(selector)?,
        };
        self.blocks.get(index)
    }

    fn answer(&mut self, method: &str, params: &[Value]) -> std::result::Result<Value, String> {
        match method {
            "eth_sendRawTransaction" => {
                if let Some(error) = self.send_error {
                    return Err(error.to_owned());
                }
                let raw: Bytes = serde_json::from_value(params[0].clone()).map_err(|e| e.to_string())?;
                let hash = keccak256(&raw);
                self.transactions.entry(hash).or_insert(None);
                Ok(json!(hash))
            }
            "eth_getTransactionReceipt" => {
                let hash: B256 = serde_json::from_value(params[0].clone()).map_err(|e| e.to_string())?;
                Ok(match self.transactions.get(&hash) {
                    Some(Some((number, success))) => json!({
                        "status": quantity(u8::from(*success)),
                        "blockNumber": quantity(*number),
                        "blockHash": self.blocks[*number].header.hash_slow(),
                    }),
                    _ => Value::Null,
                })
            }
            "eth_getTransactionByHash" => {
                let hash: B256 = serde_json::from_value(params[0].clone()).map_err(|e| e.to_string())?;
                Ok(self
                    .transactions
                    .get(&hash)
                    .map_or(Value::Null, |_| json!({ "hash": hash })))
            }
            "eth_getBlockByNumber" => Ok(self.block(&params[0]).map_or(Value::Null, |block| {
                json!({
                    "number": quantity(block.header.number),
                    "hash": block.header.hash_slow(),
                    "timestamp": quantity(block.header.timestamp),
                    "baseFeePerGas": "0x7",
                })
            })),
            "eth_getLogs" => {
                let from = parse_number(&params[0]["fromBlock"]).ok_or("fromBlock")?;
                let to = parse_number(&params[0]["toBlock"]).ok_or("toBlock")?;
                Ok(self.blocks[from..=to]
                    .iter()
                    .flat_map(|block| &block.logs)
                    .map(|(address, topics, data)| json!({ "address": address, "topics": topics, "data": data }))
                    .collect())
            }
            "eth_getBalance" => Ok(json!("0xde0b6b3a7640000")),
            "eth_getTransactionCount" => Ok(json!("0x3")),
            "eth_gasPrice" => Ok(json!("0xa")),
            "eth_maxPriorityFeePerGas" => Ok(json!("0x2")),
            _ => self.answer_hopr(method, params),
        }
    }

    fn answer_hopr(&self, method: &str, params: &[Value]) -> std::result::Result<Value, String> {
        let (selector, params) = params.split_last().ok_or("no block")?;
        let block = self.block(selector).ok_or("block not available")?;
        let storage = &block.storage;
        let address = |i: usize| serde_json::from_value::<Address>(params[i].clone()).map_err(|e| e.to_string());
        let number = |i: usize| params[i].as_u64().ok_or("not a number");
        let reads = |address| Reads {
            storage,
            address,
            slots: vec![],
        };
        let page = |from: u64, count: u64, total: u64| from.min(total)..(from.min(total) + count).min(total);

        let mut result = match method {
            "hopr_chainInfo" => {
                let slots = [
                    channels::domain_separator_slot(),
                    channels::ledger_domain_separator_slot(),
                ];
                let channels_proof = prove(storage, CHANNELS_ADDRESS, &slots);
                let token_proof = prove(storage, TOKEN_ADDRESS, &[token::total_supply_slot()]);
                json!({
                    "chainId": quantity(CHAIN_ID),
                    "domainSeparator": B256::from(channels_proof.storage_proof[0].value),
                    "ledgerDomainSeparator": B256::from(channels_proof.storage_proof[1].value),
                    "totalSupply": token_proof.storage_proof[0].value,
                    "noticePeriodChannelClosure": quantity(channels::NOTICE_PERIOD_CHANNEL_CLOSURE),
                    "channelsAddress": CHANNELS_ADDRESS,
                    "tokenAddress": TOKEN_ADDRESS,
                    "announcementsAddress": ANNOUNCEMENTS_ADDRESS,
                    "proof": [channels_proof, token_proof],
                })
            }
            "hopr_getBalance" => {
                let holder = address(0)?;
                let proof = prove(storage, TOKEN_ADDRESS, &[token::balance_slot(holder)]);
                let balance = proof.storage_proof[0].value;
                json!({
                    "address": holder,
                    "balance": balance,
                    "balanceHopr": format_ether(balance),
                    "proof": [proof],
                })
            }
            "hopr_getChannelBetween" => {
                let mut reads = reads(CHANNELS_ADDRESS);
                let mut channel = reads.channel(address(0)?, address(1)?);
                channel["proof"] = json!(reads.proof());
                channel
            }
            "hopr_getProofs" => {
                let slots: Vec<U256> = serde_json::from_value(params[1].clone()).map_err(|e| e.to_string())?;
                json!({ "proof": [prove(storage, address(0)?, &slots)] })
            }
            "hopr_getAccount" => {
                let mut reads = reads(ANNOUNCEMENTS_ADDRESS);
                let key_id = if params[0].is_number() {
                    let key_id = number(0)?;
                    (U256::from(key_id) < reads.read(announcements::key_binding_count_slot())).then_some(key_id)
                } else {
                    let next = reads.read(announcements::chain_key_id_slot(address(0)?));
                    (!next.is_zero()).then(|| next.to::<u64>() - 1)
                };
                let account = match key_id {
                    Some(key_id) => reads.account(u32::try_from(key_id).map_err(|e| e.to_string())?),
                    None => Value::Null,
                };
                json!({ "account": account, "proof": reads.proof() })
            }
            "hopr_listAccounts" => {
                let mut reads = reads(ANNOUNCEMENTS_ADDRESS);
                let total = reads.read(announcements::key_binding_count_slot()).to::<u64>();
                let items: Vec<Value> = page(number(0)?, number(1)?, total)
                    .map(|key_id| reads.account(key_id as u32))
                    .collect();
                json!({ "items": items, "total": quantity(total), "proof": reads.proof() })
            }
            "hopr_listChannels" => {
                let node = address(0)?;
                let outgoing = params[1] == "outgoing";
                let mut reads = reads(CHANNELS_ADDRESS);
                let total = reads
                    .read(if outgoing {
                        channels::outgoing_len_slot(node)
                    } else {
                        channels::incoming_len_slot(node)
                    })
                    .to::<u64>();
                let items: Vec<Value> = page(number(2)?, number(3)?, total)
                    .map(|i| {
                        if outgoing {
                            let peer = reads.read(channels::outgoing_item_slot(node, i));
                            reads.channel(node, Address::from_word(peer.into()))
                        } else {
                            let peer = reads.read(channels::incoming_item_slot(node, i));
                            reads.channel(Address::from_word(peer.into()), node)
                        }
                    })
                    .collect();
                json!({ "items": items, "total": quantity(total), "proof": reads.proof() })
            }
            "hopr_listAllChannels" => {
                let mut reads = reads(CHANNELS_ADDRESS);
                let total = reads.read(channels::all_channels_len_slot()).to::<u64>();
                let items: Vec<Value> = page(number(0)?, number(1)?, total)
                    .map(|i| {
                        let id = B256::from(reads.read(channels::all_channels_item_slot(i)));
                        let source = reads.read(channels::channel_source_slot(id));
                        let destination = reads.read(channels::channel_destination_slot(id));
                        reads.channel(
                            Address::from_word(source.into()),
                            Address::from_word(destination.into()),
                        )
                    })
                    .collect();
                json!({ "items": items, "total": quantity(total), "proof": reads.proof() })
            }
            other => return Err(format!("unknown method {other}")),
        };
        result["block"] = json!({
            "number": quantity(block.header.number),
            "hash": block.header.hash_slow(),
            "stateRoot": block.header.state_root,
            "parentHash": block.header.parent_hash,
            "header": Bytes::from(alloy_rlp::encode(&block.header)),
        });
        Ok(result)
    }
}

struct Node {
    server: ServerGuard,
    chain: Arc<Mutex<Chain>>,
    _mock: Mock,
}

fn lock(chain: &Mutex<Chain>) -> MutexGuard<'_, Chain> {
    chain.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Node {
    /// `ALICE` (key id 0, with a multiaddress) has a channel to `BOB` (key id 1).
    async fn start() -> anyhow::Result<Self> {
        let mut chain = Chain::default();
        chain.set(TOKEN_ADDRESS, token::total_supply_slot(), U256::from(10 * STAKE));
        for node in [ALICE, BOB] {
            chain.set(TOKEN_ADDRESS, token::balance_slot(node), U256::from(3 * STAKE));
        }
        chain.call(
            ALICE,
            CHANNELS_ADDRESS,
            IChannels::updateDomainSeparatorCall {}.abi_encode(),
        )?;
        chain.announce(0, ALICE, Some(MULTIADDR))?;
        chain.announce(1, BOB, None)?;
        chain.fund(ALICE, BOB)?;
        chain.mine_safe();

        let chain = Arc::new(Mutex::new(chain));
        let mut server = mockito::Server::new_async().await;
        let handler = chain.clone();
        let mock = server
            .mock("POST", "/")
            .match_body(Matcher::Any)
            .with_header("content-type", "application/json")
            .with_body_from_request(move |request| {
                let request: Value = request
                    .body()
                    .ok()
                    .and_then(|body| serde_json::from_slice(body).ok())
                    .unwrap_or_default();
                let method = request["method"].as_str().unwrap_or_default();
                let params = request["params"].as_array().cloned().unwrap_or_default();
                let mut chain = lock(&handler);
                let response = match chain.answer(method, &params) {
                    Ok(mut result) => {
                        if let Some((target, tamper)) = chain.tamper
                            && target == method
                        {
                            tamper(&mut result);
                        }
                        json!({ "jsonrpc": "2.0", "id": 1, "result": result })
                    }
                    Err(message) => {
                        json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": -32000, "message": message } })
                    }
                };
                response.to_string().into_bytes()
            })
            .create_async()
            .await;

        Ok(Self {
            server,
            chain,
            _mock: mock,
        })
    }

    fn chain(&self) -> MutexGuard<'_, Chain> {
        lock(&self.chain)
    }

    fn config(&self) -> anyhow::Result<EezClientConfig> {
        let mut config = EezClientConfig::new(self.server.url().parse()?, CHAIN_ID);
        config.poll_interval = Duration::from_millis(10);
        Ok(config)
    }

    fn client(&self) -> anyhow::Result<EezClient> {
        Ok(EezClient::new(self.config()?)?)
    }
}

async fn next<T>(stream: &mut (impl Stream<Item = Result<T>> + Unpin)) -> anyhow::Result<T> {
    Ok(tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await?
        .context("the stream ended")??)
}

fn alice_account() -> Account {
    Account {
        chain_key: format!("0x{}", hex::encode(ALICE)),
        keyid: 0,
        multi_addresses: vec![MULTIADDR.to_owned()],
        packet_key: hex::encode([ALICE[0]; 32]),
        safe_address: None,
    }
}

fn channel(source: Address, destination: Address, source_id: i32, destination_id: i32) -> Channel {
    Channel {
        balance: TokenValueString("1 wxHOPR".to_owned()),
        closure_time: None,
        concrete_channel_id: hex::encode(channels::channel_id(source, destination)),
        destination: destination_id,
        epoch: 1,
        source: source_id,
        status: ChannelStatus::Open,
        ticket_index: Uint64("0".to_owned()),
    }
}

fn by_source(key_id: u32) -> ChannelSelector {
    ChannelSelector {
        filter: Some(ChannelFilter::SourceKeyId(key_id)),
        ..Default::default()
    }
}

#[tokio::test]
async fn verified_accounts_are_mapped() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;

    for selector in [
        AccountSelector::KeyId(0),
        AccountSelector::Address(ALICE.0.0),
        AccountSelector::PacketKey([ALICE[0]; 32]),
    ] {
        assert_eq!(client.query_accounts(selector).await?, vec![alice_account()]);
    }
    for selector in [
        AccountSelector::KeyId(9),
        AccountSelector::Address(CAROL.0.0),
        AccountSelector::PacketKey([9; 32]),
    ] {
        assert!(client.query_accounts(selector).await?.is_empty());
    }
    assert_eq!(client.count_accounts(AccountSelector::Any).await?, 2);
    assert!(client.query_accounts(AccountSelector::Any).await.is_err());
    Ok(())
}

#[tokio::test]
async fn verified_channels_are_mapped() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    let expected = channel(ALICE, BOB, 0, 1);
    let id = channels::channel_id(ALICE, BOB);

    for filter in [
        ChannelFilter::ChannelId(id.0),
        ChannelFilter::SourceKeyId(0),
        ChannelFilter::DestinationKeyId(1),
        ChannelFilter::SourceAndDestinationKeyIds(0, 1),
    ] {
        let selector = ChannelSelector {
            filter: Some(filter),
            ..Default::default()
        };
        assert_eq!(client.query_channels(selector).await?.channels, vec![expected.clone()]);
    }
    assert!(client.query_channels(by_source(1)).await?.channels.is_empty());
    assert!(
        client
            .query_channels(ChannelSelector {
                filter: Some(ChannelFilter::SourceAndDestinationKeyIds(1, 0)),
                ..Default::default()
            })
            .await?
            .channels
            .is_empty()
    );

    let stats = client.query_channel_stats(ChannelSelector::default()).await?;
    assert_eq!(
        (stats.count, stats.balance),
        (1, TokenValueString("1 wxHOPR".to_owned()))
    );

    node.chain().call(
        ALICE,
        CHANNELS_ADDRESS,
        IChannels::initiateOutgoingChannelClosureCall { destination: BOB }.abi_encode(),
    )?;
    node.chain().mine_safe();
    let closing = client.query_channels(by_source(0)).await?.channels.remove(0);
    assert_eq!(closing.status, ChannelStatus::PendingToClose);
    assert_eq!(closing.closure_time, Some(DateTime("1970-01-01T00:21:40Z".to_owned())));
    Ok(())
}

#[tokio::test]
async fn balances_and_chain_info_are_mapped() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;

    let balance = client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await?;
    assert_eq!(balance.balance, TokenValueString("2 wxHOPR".to_owned()));
    let native = client.query_native_balance(&ALICE.0.0).await?;
    assert_eq!(native.balance, TokenValueString("1 xDai".to_owned()));
    assert_eq!(client.query_transaction_count(&ALICE.0.0).await?, 3);

    let info = client.query_chain_info().await?;
    assert_eq!(info.chain_id, 6290);
    assert_eq!(
        info.channel_dst,
        Some(hex::encode(channels::compute_domain_separator(CHAIN_ID)))
    );
    assert_eq!(info.channel_closure_grace_period, Uint64("300".to_owned()));
    assert_eq!(info.key_binding_fee, TokenValueString("0.01 wxHOPR".to_owned()));
    assert_eq!(info.max_fee_per_gas, Some("16".to_owned()));
    let contracts: Value = serde_json::from_str(&info.contract_addresses.0)?;
    assert_eq!(contracts["channels"], json!(CHANNELS_ADDRESS.to_string()));
    Ok(())
}

#[derive(Debug)]
struct WrongHeads;

#[async_trait]
impl TrustedHeads for WrongHeads {
    async fn trusted_hash(&self, _: u64) -> Result<[u8; 32]> {
        Ok([1; 32])
    }
}

fn is_rejected<T>(result: Result<T>) -> bool {
    matches!(result, Err(error) if matches!(error.kind(), ErrorKind::Verification(_)))
}

#[tokio::test]
async fn tampered_answers_are_rejected() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;

    node.chain().tamper = Some(("hopr_getBalance", |result| result["balance"] = json!("0x1")));
    assert!(is_rejected(client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await));

    node.chain().tamper = Some(("hopr_listChannels", |result| {
        result["items"][0]["balance"] = json!("0x1")
    }));
    assert!(is_rejected(client.query_channels(by_source(0)).await));

    node.chain().tamper = Some(("hopr_listChannels", |result| {
        result["items"] = json!([]);
        result["total"] = json!("0x0");
    }));
    assert!(is_rejected(client.query_channels(by_source(0)).await));

    node.chain().tamper = Some(("hopr_getAccount", |result| result["account"] = Value::Null));
    assert!(is_rejected(client.query_accounts(AccountSelector::KeyId(0)).await));

    node.chain().tamper = Some(("hopr_getProofs", |result| {
        result["proof"][0]["storageProof"][2]["value"] = json!("0x1")
    }));
    let by_id = ChannelSelector {
        filter: Some(ChannelFilter::ChannelId(channels::channel_id(ALICE, BOB).0)),
        ..Default::default()
    };
    assert!(is_rejected(client.query_channels(by_id).await));

    node.chain().tamper = None;
    assert!(is_rejected(
        client
            .with_trusted_heads(Arc::new(WrongHeads))
            .query_token_balance(&ALICE.0.0, Token::WxHOPR)
            .await
    ));
    Ok(())
}

#[tokio::test]
async fn verified_reads_are_counted() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    assert_eq!(client.verification_stats(), VerificationStats::default());

    client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await?;
    client.clone().query_token_balance(&BOB.0.0, Token::WxHOPR).await?;

    let stats = client.verification_stats();
    let last = stats.last_read.context("no read recorded")?;
    let head = node.chain().blocks[0].header.clone();
    assert_eq!(
        (stats.reads, stats.values, stats.storage_proofs, stats.account_proofs),
        (2, 2, 2, 2)
    );
    assert_eq!((stats.rejected, stats.last_error), (0, None));
    assert_eq!(last.block_number, head.number);
    assert_eq!(last.block_hash, head.hash_slow().0);
    assert_eq!(last.state_root, head.state_root.0);
    assert_eq!(last.tier, BlockTag::Safe);
    Ok(())
}

#[tokio::test]
async fn a_rejected_read_is_recorded() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    node.chain().tamper = Some(("hopr_getBalance", |result| result["balance"] = json!("0x1")));

    assert!(is_rejected(client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await));

    let stats = client.verification_stats();
    assert_eq!((stats.reads, stats.rejected), (0, 1));
    assert_eq!(stats.last_read, None);
    assert!(stats.last_error.is_some());
    Ok(())
}

#[tokio::test]
async fn a_pinned_client_keeps_reading_its_block() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    let pinned = client.at_block(0);
    node.chain()
        .set(TOKEN_ADDRESS, token::balance_slot(ALICE), U256::from(1));
    node.chain().mine_safe();

    let now = client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await?;
    let before = pinned.query_token_balance(&ALICE.0.0, Token::WxHOPR).await?;

    assert_ne!(now, before);
    assert_eq!(pinned.query_chain_info().await?.block_number, 0);
    Ok(())
}

#[cfg(feature = "demo")]
#[tokio::test]
async fn the_demo_tamper_makes_reads_fail() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;

    client.clone().set_tamper(true);
    assert!(is_rejected(client.query_token_balance(&ALICE.0.0, Token::WxHOPR).await));
    assert!(is_rejected(client.query_chain_info().await));
    assert!(is_rejected(client.query_channels(by_source(0)).await));
    assert_eq!(client.verification_stats().rejected, 3);

    client.set_tamper(false);
    client.query_channels(by_source(0)).await?;
    Ok(())
}

#[tokio::test]
async fn the_configured_tag_decides_the_block() -> anyhow::Result<()> {
    let node = Node::start().await?;
    node.chain().announce(2, CAROL, None)?;
    node.chain().mine();

    assert_eq!(node.client()?.count_accounts(AccountSelector::Any).await?, 2);
    let mut config = node.config()?;
    config.block_tag = BlockTag::Latest;
    assert_eq!(EezClient::new(config)?.count_accounts(AccountSelector::Any).await?, 3);
    Ok(())
}

#[tokio::test]
async fn unsupported_operations_fail() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    let unsupported = |error: Option<crate::errors::BlokliClientError>| {
        matches!(error.as_ref().map(|e| e.kind()), Some(ErrorKind::Unsupported(_)))
    };

    assert!(unsupported(
        client.query_safe(SafeSelector::Owner(ALICE.0.0)).await.err()
    ));
    assert!(unsupported(client.query_safe_allowance(&ALICE.0.0).await.err()));
    assert!(unsupported(client.query_service_registry_config().await.err()));
    // No service registry on EEZ: empty answers and an open stream, so the connector keeps running.
    assert_eq!(client.count_services(ServiceSelector::Any).await?, 0);
    assert!(client.query_services(ServiceSelector::Any).await?.is_empty());
    assert!(client.subscribe_services(ServiceSelector::Any).is_ok());
    assert!(client.subscribe_service_registry_config().is_ok());
    assert!(unsupported(
        client.query_token_balance(&ALICE.0.0, Token::XHOPR).await.err()
    ));
    assert!(unsupported(
        client
            .query_channel_stats(ChannelSelector {
                safe_address: Some(ALICE.0.0),
                ..Default::default()
            })
            .await
            .err()
    ));
    assert!(unsupported(client.subscribe_safe_deployments().err()));
    assert!(unsupported(client.subscribe_ticket_redeemed(TicketSelector::Any).err()));
    Ok(())
}

#[tokio::test]
async fn transactions_are_submitted_and_confirmed() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    let hash = keccak256(RAW_TX);

    assert_eq!(client.submit_transaction(RAW_TX).await?, hash.0);
    let tx_id = client.submit_and_track_transaction(RAW_TX).await?;
    assert_eq!(
        client.query_transaction_status(tx_id.clone()).await?.status,
        TransactionStatus::Submitted
    );
    assert_eq!(
        client
            .track_transaction(tx_id.clone(), Duration::from_millis(100))
            .await?,
        TransactionTrackingOutcome::StatusUnknown { tx_id: tx_id.clone() }
    );

    // Mined but not safe yet.
    node.chain().mine();
    node.chain().transactions.insert(hash, Some((1, true)));
    assert_eq!(
        client.query_transaction_status(tx_id.clone()).await?.status,
        TransactionStatus::Submitted
    );

    let chain = node.chain.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        lock(&chain).safe = 1;
    });
    assert_eq!(client.submit_and_confirm_transaction(RAW_TX, 1).await?, hash.0);
    let outcome = client.track_transaction(tx_id.clone(), Duration::from_secs(5)).await?;
    assert!(matches!(
        outcome,
        TransactionTrackingOutcome::Confirmed(tx) if tx.status == TransactionStatus::Confirmed
    ));

    node.chain().transactions.insert(hash, Some((1, false)));
    let error = client.track_transaction(tx_id, Duration::from_secs(5)).await.err();
    assert!(matches!(
        error.as_ref().map(|e| e.kind()),
        Some(ErrorKind::TrackingError(TrackingErrorKind::Reverted))
    ));

    node.chain().send_error = Some("nonce too low: next nonce 4, tx nonce 3");
    let error = client.submit_transaction(RAW_TX).await.err();
    assert_eq!(error.and_then(|e| e.refusal_code()), Some(RefusalCode::NonceTooLow));
    Ok(())
}

#[tokio::test]
async fn subscriptions_emit_proven_snapshots_and_updates() -> anyhow::Result<()> {
    let node = Node::start().await?;
    let client = node.client()?;
    let mut accounts = client.subscribe_accounts(AccountSelector::Any)?.boxed();
    let mut channels = client.subscribe_channels(ChannelSelector::default())?.boxed();
    let mut graph = client.subscribe_graph()?.boxed();
    let mut health = client.subscribe_health()?.boxed();

    assert_eq!(next(&mut accounts).await?, alice_account());
    assert_eq!(next(&mut accounts).await?.keyid, 1);
    assert_eq!(next(&mut channels).await?, channel(ALICE, BOB, 0, 1));
    let entry = next(&mut graph).await?;
    assert_eq!(
        (entry.channel, entry.source),
        (channel(ALICE, BOB, 0, 1), alice_account())
    );
    assert_eq!(next(&mut health).await?, ReadinessState::Ready);

    node.chain().announce(2, CAROL, None)?;
    node.chain().fund(BOB, ALICE)?;
    node.chain().mine_safe();

    assert_eq!(next(&mut accounts).await?.keyid, 2);
    assert_eq!(next(&mut channels).await?, channel(BOB, ALICE, 1, 0));
    assert_eq!(next(&mut graph).await?.channel, channel(BOB, ALICE, 1, 0));
    Ok(())
}

#[tokio::test]
async fn a_subscription_reports_a_tampered_answer_and_recovers() -> anyhow::Result<()> {
    let node = Node::start().await?;
    node.chain().tamper = Some(("hopr_listAllChannels", |result| {
        result["items"][0]["balance"] = json!("0x1")
    }));
    let client = node.client()?;
    let mut channels = client.subscribe_channels(ChannelSelector::default())?.boxed();

    assert!(is_rejected(channels.next().await.context("the stream ended")?));
    node.chain().tamper = None;
    // Rejected answers already in flight may still arrive.
    loop {
        match channels.next().await.context("the stream ended")? {
            Ok(received) => {
                assert_eq!(received, channel(ALICE, BOB, 0, 1));
                return Ok(());
            }
            error => assert!(is_rejected(error)),
        }
    }
}
