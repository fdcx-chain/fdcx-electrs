use crate::bitcoin::{
    consensus::{deserialize, encode::serialize_hex},
    hashes::hex::FromHex,
    hex::DisplayHex,
    BlockHash, Transaction, Txid,
};
use anyhow::{bail, Context, Result};
use bindex::ScriptHash;
use rayon::prelude::*;
use serde_derive::Deserialize;
use serde_json::{self, json, Value};

use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::fmt;
use std::iter::FromIterator;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
};

use crate::{
    config::{Config, ELECTRS_VERSION},
    daemon::{extract_bitcoind_error, Daemon},
    merkle::Proof,
    metrics::{self, Histogram, Metrics},
    note,
    signals::Signal,
    status::ScriptHashStatus,
    tracker::Tracker,
};

const PROTOCOL_VERSION: &str = "1.4";
const UNKNOWN_FEE: isize = -1; // (allowed by Electrum protocol)

/// Subscribed addresses per connection (the explorer keeps at most 5000 on its one connection)
const MAX_SUBSCRIPTIONS: usize = 10_000;

/// Subscriptions of all connections together: each address counts its transactions plus one (about 300 bytes each in
/// memory, synced on every new block and mempool change). Past it a new subscription is refused; the calls without one
/// still work (the explorer then asks that way).
const SUBSCRIBED_MAX: usize = 2_000_000;

/// Calls in one batch request (the same number as Fulcrum's default, so wallets already keep to it)
const MAX_BATCH: usize = 345;

/// One batch answer at most this long: the calls past it answer an error instead of being run. A single call is never
/// cut (the history of a big address can be longer).
const MAX_ANSWER: usize = 16 << 20;

const UNSUBSCRIBED_QUERY_MESSAGE: &str = "your wallet uses less efficient method of querying electrs, consider contacting the developer of your wallet. Reason:";

/// An address asked without a subscription is kept for later calls when it has at least this many transactions
/// (a smaller one is looked up again quickly)
const KEPT_MIN_TXS: usize = 100;

/// Transactions of all kept addresses together (about 300 bytes each in memory); above it the longest unasked
/// address is dropped
const KEPT_MAX_TXS: usize = 200_000;

/// Addresses asked without a subscription, kept between calls. A later call reads only the blocks and mempool
/// since its last call.
#[derive(Default)]
struct Kept {
    entries: HashMap<ScriptHash, KeptEntry>,
    txs: usize, // transactions of all entries together
    turn: u64,  // counts the keep calls, for the longest unasked entry
}

struct KeptEntry {
    status: ScriptHashStatus,
    txs: usize,
    turn: u64,
}

impl Kept {
    fn take(&mut self, scripthash: &ScriptHash) -> Option<ScriptHashStatus> {
        let entry = self.entries.remove(scripthash)?;
        self.txs -= entry.txs;
        Some(entry.status)
    }

    fn keep(&mut self, scripthash: ScriptHash, status: ScriptHashStatus) {
        let txs = status.tx_count();
        if txs < KEPT_MIN_TXS {
            return;
        }
        if txs > KEPT_MAX_TXS {
            if note::due("kept_big") {
                info!(
                    "an address with {} transactions is not kept, more than the {} kept addresses may hold",
                    txs, KEPT_MAX_TXS
                );
            }
            return;
        }
        self.turn += 1;
        let entry = KeptEntry {
            status,
            txs,
            turn: self.turn,
        };
        if let Some(old) = self.entries.insert(scripthash, entry) {
            self.txs -= old.txs;
        }
        self.txs += txs;
        let mut dropped = 0;
        // the new entry has the highest turn and fits alone, so it is never the one dropped
        while self.txs > KEPT_MAX_TXS {
            let oldest = match self.entries.iter().min_by_key(|(_, e)| e.turn) {
                Some((scripthash, _)) => *scripthash,
                None => break,
            };
            if let Some(old) = self.entries.remove(&oldest) {
                self.txs -= old.txs;
            }
            dropped += 1;
        }
        if dropped > 0 && note::due("kept_full") {
            info!(
                "kept addresses reached {} transactions, {} longest unasked dropped ({} kept)",
                KEPT_MAX_TXS,
                dropped,
                self.entries.len()
            );
        }
    }
}

/// Per-client Electrum protocol state
pub struct Client {
    tip: Option<BlockHash>,
    scripthashes: HashMap<ScriptHash, ScriptHashStatus>,
    counted: usize,               // this client's part of `subscribed`
    subscribed: Arc<AtomicUsize>, // subscriptions of all clients, counted as SUBSCRIBED_MAX counts them
}

impl Drop for Client {
    fn drop(&mut self) {
        self.subscribed.fetch_sub(self.counted, Ordering::AcqRel);
    }
}

/// What one subscribed address counts toward SUBSCRIBED_MAX
fn subscribed_weight(status: &ScriptHashStatus) -> usize {
    status.get_history().len() + 1
}

/// Counts a new subscription of `weight` toward SUBSCRIBED_MAX, false when it does not fit
fn count_subscription(subscribed: &AtomicUsize, weight: usize) -> bool {
    let mut all = subscribed.load(Ordering::Acquire);
    loop {
        if all + weight > SUBSCRIBED_MAX {
            return false;
        }
        match subscribed.compare_exchange_weak(all, all + weight, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(now) => all = now, // another connection counted meanwhile, try again with its sum
        }
    }
}

#[derive(Deserialize)]
struct Request {
    id: Value,
    method: String,

    #[serde(default)]
    params: Value,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Requests {
    Single(Request),
    Batch(Vec<Request>),
}

#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
enum VersionRequest {
    Single(String),
    MinMax(String, String),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxGetArgs {
    Txid((Txid,)),
    TxidVerbose(Txid, bool),
}

impl From<&TxGetArgs> for (Txid, bool) {
    fn from(args: &TxGetArgs) -> Self {
        match args {
            TxGetArgs::Txid((txid,)) => (*txid, false),
            TxGetArgs::TxidVerbose(txid, verbose) => (*txid, *verbose),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TxFromPosArgs {
    HeightPos((usize, usize)),
    HeightPosMerkle((usize, usize, bool)),
}

impl From<&TxFromPosArgs> for (usize, usize, bool) {
    fn from(args: &TxFromPosArgs) -> Self {
        match args {
            TxFromPosArgs::HeightPos((height, tx_pos)) => (*height, *tx_pos, false),
            TxFromPosArgs::HeightPosMerkle(args) => *args,
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum BroadcastArgs {
    Package((Vec<String>,)),
    PackageVerbose((Vec<String>, bool)),
}

impl BroadcastArgs {
    fn txs(&self) -> &[String] {
        match self {
            BroadcastArgs::Package((txs,)) => txs,
            BroadcastArgs::PackageVerbose((txs, _)) => txs,
        }
    }

    fn verbose(&self) -> bool {
        match self {
            BroadcastArgs::Package(_) => false,
            BroadcastArgs::PackageVerbose((_, verbose)) => *verbose,
        }
    }
}

enum StandardError {
    ParseError,
    InvalidRequest,
    MethodNotFound,
    InvalidParams,
}

enum RpcError {
    // JSON-RPC spec errors
    Standard(StandardError),
    // Electrum-specific errors
    BadRequest(anyhow::Error),
    DaemonError(jsonrpc::error::RpcError),
    UnavailableIndex,
}

impl RpcError {
    fn to_value(&self) -> Value {
        match self {
            RpcError::Standard(err) => match err {
                StandardError::ParseError => json!({"code": -32700, "message": "parse error"}),
                StandardError::InvalidRequest => {
                    json!({"code": -32600, "message": "invalid request"})
                }
                StandardError::MethodNotFound => {
                    json!({"code": -32601, "message": "method not found"})
                }
                StandardError::InvalidParams => {
                    json!({"code": -32602, "message": "invalid params"})
                }
            },
            RpcError::BadRequest(err) => json!({"code": 1, "message": err.to_string()}),
            RpcError::DaemonError(err) => json!({"code": 2, "message": err.message}),
            RpcError::UnavailableIndex => {
                // Internal JSON-RPC error (https://www.jsonrpc.org/specification#error_object)
                json!({"code": -32603, "message": "unavailable index"})
            }
        }
    }
}

/// Electrum RPC handler
pub struct Rpc {
    tracker: Tracker,
    rpc_duration: Histogram,
    daemon: Daemon,
    signal: Signal,
    banner: String,
    addr: SocketAddr,
    kept: Mutex<Kept>,
    subscribed: Arc<AtomicUsize>, // subscriptions of all clients, counted as SUBSCRIBED_MAX counts them
}

impl Rpc {
    /// Perform initial index sync (may take a while on first run).
    pub fn new(config: &Config, metrics: Metrics) -> Result<Self> {
        let rpc_duration = metrics.histogram_vec(
            "rpc_duration",
            "RPC duration (in seconds)",
            "method",
            metrics::default_duration_buckets(),
        );

        let tracker = Tracker::new(config, metrics)?;
        let signal = Signal::new();
        let daemon = Daemon::connect(config, signal.exit_flag())?;
        info!(
            "addresses asked without subscription are kept when they have at least {} transactions, at most {} transactions in all",
            KEPT_MIN_TXS, KEPT_MAX_TXS
        );
        info!(
            "at most {} batch answer bytes, {} subscriptions per connection, {} transactions + addresses subscribed in all",
            MAX_ANSWER, MAX_SUBSCRIPTIONS, SUBSCRIBED_MAX
        );
        Ok(Self {
            tracker,
            rpc_duration,
            daemon,
            signal,
            banner: config.server_banner.clone(),
            addr: config.electrum_rpc_addr,
            kept: Mutex::new(Kept::default()),
            subscribed: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// State of a new connection
    pub fn new_client(&self) -> Client {
        Client {
            tip: None,
            scripthashes: HashMap::new(),
            counted: 0,
            subscribed: Arc::clone(&self.subscribed),
        }
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn signal(&self) -> &Signal {
        &self.signal
    }

    pub fn sync(&mut self) -> Result<bool> {
        self.tracker.sync(&self.daemon, self.signal.exit_flag())
    }

    pub fn update_client(&self, client: &mut Client) -> Result<Vec<String>> {
        let headers = self.tracker.headers();
        let notifications = client
            .scripthashes
            .par_iter_mut()
            .filter_map(|(scripthash, status)| -> Option<Result<Value>> {
                match self.tracker.update_scripthash_status(status) {
                    Ok(true) => Some(Ok(notification(
                        "blockchain.scripthash.subscribe",
                        &[json!(scripthash), json!(status.statushash())],
                    ))),
                    Ok(false) => None, // statushash is the same
                    Err(e) => Some(Err(e)),
                }
            })
            .collect::<Result<Vec<Value>>>();
        // new transactions of subscribed addresses count too (they are not refused, only new subscriptions are)
        let counted: usize = client.scripthashes.values().map(subscribed_weight).sum();
        if counted >= client.counted {
            self.subscribed.fetch_add(counted - client.counted, Ordering::AcqRel);
        } else {
            self.subscribed.fetch_sub(client.counted - counted, Ordering::AcqRel);
        }
        client.counted = counted;
        let mut notifications = notifications.context("failed to update status")?;

        if let Some(old_tip) = client.tip {
            let new_tip = headers.tip().unwrap();
            if old_tip != new_tip.hash() {
                client.tip = Some(new_tip.hash());
                let height = headers.tip_height().unwrap();
                let header = new_tip.header();
                notifications.push(notification(
                    "blockchain.headers.subscribe",
                    &[json!({"hex": serialize_hex(&header), "height": height})],
                ));
            }
        }
        Ok(notifications.into_iter().map(|v| v.to_string()).collect())
    }

    fn headers_subscribe(&self, client: &mut Client) -> Result<Value> {
        let headers = self.tracker.headers();
        let height = headers.tip_height().unwrap();
        let header = headers.tip().unwrap();
        client.tip = Some(header.hash());
        Ok(json!({"hex": serialize_hex(header.header()), "height": height}))
    }

    fn block_header(&self, (height,): (usize,)) -> Result<Value> {
        let header = match self.tracker.headers().iter_headers().nth(height) {
            None => bail!("no header at {}", height),
            Some(header) => header,
        };
        Ok(json!(serialize_hex(header.header())))
    }

    fn block_headers(&self, (start_height, count): (usize, usize)) -> Result<Value> {
        let headers = self.tracker.headers();
        let max_count = 2016usize;
        // return only the available block headers
        let end_height = std::cmp::min(
            headers.tip_height().map_or(0, |h| h + 1),
            start_height + std::cmp::min(count, max_count),
        );
        let heights = start_height..end_height;
        let count = heights.len();
        let hex_headers = headers
            .iter_headers()
            .skip(start_height)
            .take(count)
            .map(|h| serialize_hex(h.header()));

        Ok(json!({"count": count, "hex": String::from_iter(hex_headers), "max": max_count}))
    }

    fn estimate_fee(&self, (nblocks,): (u16,)) -> Result<Value> {
        Ok(self
            .daemon
            .estimate_fee(nblocks)?
            .map(|fee_rate| json!(fee_rate.to_btc()))
            .unwrap_or_else(|| json!(UNKNOWN_FEE)))
    }

    fn relayfee(&self) -> Result<Value> {
        Ok(json!(self.daemon.get_relay_fee()?.to_btc())) // [BTC/kB]
    }

    fn scripthash_get_balance(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let balance = match client.scripthashes.get(scripthash) {
            Some(status) => self.tracker.get_balance(status),
            None => {
                if note::due("unsubscribed") {
                    info!(
                        "{} blockchain.scripthash.get_balance called for unsubscribed scripthash",
                        UNSUBSCRIBED_QUERY_MESSAGE
                    );
                }
                let status = self.fresh_status(*scripthash)?;
                let balance = self.tracker.get_balance(&status);
                self.kept().keep(*scripthash, status);
                balance
            }
        };
        Ok(json!(balance))
    }

    fn scripthash_get_history(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let history_entries = match client.scripthashes.get(scripthash) {
            Some(status) => json!(status.get_history()),
            None => {
                if note::due("unsubscribed") {
                    info!(
                        "{} blockchain.scripthash.get_history called for unsubscribed scripthash",
                        UNSUBSCRIBED_QUERY_MESSAGE
                    );
                }
                let status = self.fresh_status(*scripthash)?;
                let history = json!(status.get_history());
                self.kept().keep(*scripthash, status);
                history
            }
        };
        Ok(history_entries)
    }

    fn scripthash_list_unspent(
        &self,
        client: &Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let unspent_entries = match client.scripthashes.get(scripthash) {
            Some(status) => self.tracker.get_unspent(status),
            None => {
                if note::due("unsubscribed") {
                    info!(
                        "{} blockchain.scripthash.listunspent called for unsubscribed scripthash",
                        UNSUBSCRIBED_QUERY_MESSAGE
                    );
                }
                let status = self.fresh_status(*scripthash)?;
                let unspent = self.tracker.get_unspent(&status);
                self.kept().keep(*scripthash, status);
                unspent
            }
        };
        Ok(json!(unspent_entries))
    }

    fn scripthash_subscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        self.scripthashes_subscribe(client, &[*scripthash])
            .next()
            .unwrap()
    }

    fn scripthash_unsubscribe(
        &self,
        client: &mut Client,
        (scripthash,): &(ScriptHash,),
    ) -> Result<Value> {
        let removed = match client.scripthashes.remove(scripthash) {
            Some(status) => {
                let weight = subscribed_weight(&status).min(client.counted);
                client.counted -= weight;
                self.subscribed.fetch_sub(weight, Ordering::AcqRel);
                true
            }
            None => false,
        };
        Ok(json!(removed))
    }

    fn scripthashes_subscribe<'a>(
        &self,
        client: &'a mut Client,
        scripthashes: &'a [ScriptHash],
    ) -> impl Iterator<Item = Result<Value>> + 'a {
        // each new address once, and only as many as still fit into MAX_SUBSCRIPTIONS
        let room = MAX_SUBSCRIPTIONS.saturating_sub(client.scripthashes.len());
        let mut seen = HashSet::new();
        let new_scripthashes: Vec<ScriptHash> = scripthashes
            .iter()
            .copied()
            .filter(|scripthash| !client.scripthashes.contains_key(scripthash) && seen.insert(*scripthash))
            .take(room)
            .collect();
        let looked_up: HashSet<ScriptHash> = new_scripthashes.iter().copied().collect();

        let mut results: HashMap<ScriptHash, Result<ScriptHashStatus>> = new_scripthashes
            .into_par_iter()
            .map(|scripthash| (scripthash, self.fresh_status(scripthash)))
            .collect();

        scripthashes.iter().map(move |scripthash| {
            let statushash = match client.scripthashes.entry(*scripthash) {
                Entry::Occupied(e) => e.get().statushash(),
                Entry::Vacant(e) => {
                    let status = match results.remove(scripthash) {
                        Some(result) => result?, // return an error for failed subscriptions
                        // the same address twice in one batch, its lookup failed above
                        None if looked_up.contains(scripthash) => bail!("subscription failed"),
                        None => {
                            if note::due("subscriptions") {
                                warn!("a connection reached {} subscriptions, more are refused", MAX_SUBSCRIPTIONS);
                            }
                            bail!("at most {} subscriptions per connection", MAX_SUBSCRIPTIONS)
                        }
                    };
                    let weight = subscribed_weight(&status);
                    if !count_subscription(&client.subscribed, weight) {
                        if note::due("subscribed") {
                            warn!(
                                "subscriptions of all connections reached {} transactions + addresses, more are refused",
                                SUBSCRIBED_MAX
                            );
                        }
                        bail!("server is busy, ask without subscribing");
                    }
                    client.counted += weight;
                    e.insert(status).statushash()
                }
            };
            Ok(json!(statushash))
        })
    }

    /// Status of an address not subscribed on this connection: a kept one is brought up to date with the blocks
    /// and mempool since its last call, any other is looked up in full. A subscription takes the kept one over.
    fn fresh_status(&self, scripthash: ScriptHash) -> Result<ScriptHashStatus> {
        let kept = self.kept().take(&scripthash); // note: the lock ends here, the lookup runs without it
        let mut status = kept.unwrap_or_else(|| ScriptHashStatus::new(scripthash));
        self.tracker.update_scripthash_status(&mut status)?;
        Ok(status)
    }

    fn transaction_broadcast(&self, (tx_hex,): &(String,)) -> Result<Value> {
        let txid = self.daemon.broadcast(&tx_from_hex(tx_hex)?)?;
        Ok(json!(txid))
    }

    fn transaction_broadcast_package(&self, args: &BroadcastArgs) -> Result<Value> {
        let txs: Vec<Transaction> = args
            .txs()
            .iter()
            .map(|s| tx_from_hex(s))
            .collect::<Result<_>>()?;
        let response = self.daemon.submitpackage(&txs)?;
        if args.verbose() {
            return Ok(response);
        }
        let build_result = || -> Option<Value> {
            let success = response.get("package_msg")? == &json!("success");

            let mut errors = vec![];
            for tx in response.get("tx-results")?.as_object()?.values() {
                let tx_obj = tx.as_object()?;
                if let Some(error) = tx_obj.get("error") {
                    let txid = tx_obj.get("txid");
                    errors.push(json!({"error": error, "txid": txid}));
                }
            }
            Some(if errors.is_empty() {
                json!({"success": success})
            } else {
                json!({"success": success, "errors": errors})
            })
        };
        build_result().ok_or(anyhow!("Unexpected `submitpackage` response"))
    }

    fn transaction_get(&self, args: &TxGetArgs) -> Result<Value> {
        let (txid, verbose) = args.into();
        if verbose {
            let blockhash = self
                .tracker
                .lookup_transaction(txid)?
                .map(|(blockhash, _tx)| blockhash);
            return self.daemon.get_transaction(&txid, blockhash, verbose);
        }
        // use internal index to load confirmed transaction
        if let Some(tx_hex) = self
            .tracker
            .lookup_transaction(txid)?
            .map(|(_blockhash, tx)| tx.to_lower_hex_string())
        {
            return Ok(json!(tx_hex));
        }
        // load unconfirmed transaction via RPC
        Ok(json!(self.daemon.get_transaction(&txid, None, verbose)?))
    }

    fn transaction_get_merkle(&self, (txid, height): &(Txid, usize)) -> Result<Value> {
        let blockhash = match self.tracker.headers().iter_headers().nth(*height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        match txids.iter().position(|current_txid| *current_txid == *txid) {
            None => bail!("missing txid {} in block {}", txid, blockhash),
            Some(position) => {
                let proof = Proof::create(&txids, position);
                Ok(json!({
                    "block_height": height,
                    "pos": proof.position(),
                    "merkle": proof.to_hex(),
                }))
            }
        }
    }

    fn transaction_from_pos(&self, args: &TxFromPosArgs) -> Result<Value> {
        let (height, tx_pos, merkle) = args.into();
        let blockhash = match self.tracker.headers().iter_headers().nth(height) {
            None => bail!("missing block at {}", height),
            Some(header) => header.hash(),
        };
        let txids = self.daemon.get_block_txids(blockhash)?;
        if tx_pos >= txids.len() {
            bail!("invalid tx_pos {} in block at height {}", tx_pos, height);
        }
        let txid: Txid = txids[tx_pos];
        if merkle {
            let proof = Proof::create(&txids, tx_pos);
            Ok(json!({"tx_hash": txid, "merkle": proof.to_hex()}))
        } else {
            // The protocol specifies a bare transaction hash when `merkle` is false.
            Ok(json!(txid))
        }
    }

    fn get_fee_histogram(&self) -> Result<Value> {
        Ok(json!(self.tracker.fees_histogram()))
    }

    fn server_id(&self) -> String {
        format!("electrs/{}", ELECTRS_VERSION)
    }

    fn version(&self, (client_id, client_version): &(String, VersionRequest)) -> Result<Value> {
        match client_version {
            VersionRequest::Single(exact) => check_between(PROTOCOL_VERSION, exact, exact),
            VersionRequest::MinMax(min, max) => check_between(PROTOCOL_VERSION, min, max),
        }
        .with_context(|| format!("unsupported request {:?} by {}", client_version, client_id))?;
        Ok(json!([self.server_id(), PROTOCOL_VERSION]))
    }

    fn features(&self) -> Result<Value> {
        Ok(json!({
            "genesis_hash": self.tracker.headers().genesis().unwrap().hash(),
            "hosts": {
                self.addr.ip().to_string(): {
                    "tcp_port": self.addr.port()
                }
            },
            "protocol_max": PROTOCOL_VERSION,
            "protocol_min": PROTOCOL_VERSION,
            "pruning": null,
            "server_version": self.server_id(),
            "hash_function": "sha256"
        }))
    }

    pub fn handle_requests(&self, client: &mut Client, lines: &[String]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                parse_requests(line)
                    .map(Calls::parse)
                    .map_err(error_msg_no_id)
            })
            .map(|calls| self.handle_calls(client, calls))
            .collect()
    }

    fn handle_calls(&self, client: &mut Client, calls: Result<Calls, Value>) -> String {
        let calls: Calls = match calls {
            Ok(calls) => calls,
            // JSON parsing failed - the response does not contain request id
            Err(response) => return response.to_string(),
        };

        match calls {
            Calls::Batch(batch) if batch.len() > MAX_BATCH => {
                if note::due("batch") {
                    warn!("a batch of {} calls refused, at most {}", batch.len(), MAX_BATCH);
                }
                error_msg(
                    &Value::Null,
                    RpcError::BadRequest(anyhow!("at most {} calls per batch", MAX_BATCH)),
                )
                .to_string()
            }
            Calls::Batch(batch) => {
                if let Some(result) = self.try_multi_call(client, &batch) {
                    return json!(result).to_string();
                }
                self.batch_answer(client, batch)
            }
            Calls::Single(result) => self.single_call(client, result).to_string(),
        }
    }

    /// The answers of a batch as one JSON array, built call by call; once it is over MAX_ANSWER the remaining calls
    /// answer an error instead of being run
    fn batch_answer(&self, client: &mut Client, batch: Vec<Result<Call, Value>>) -> String {
        let mut answer = String::from("[");
        let mut refused = 0;
        for (i, call) in batch.into_iter().enumerate() {
            if i > 0 {
                answer.push(',');
            }
            let value = if answer.len() <= MAX_ANSWER {
                self.single_call(client, call)
            } else {
                refused += 1;
                match call {
                    Ok(call) => error_msg(
                        &call.id,
                        RpcError::BadRequest(anyhow!(
                            "batch answer over {} bytes, ask in smaller batches",
                            MAX_ANSWER
                        )),
                    ),
                    Err(response) => response,
                }
            };
            answer.push_str(&value.to_string());
        }
        answer.push(']');
        if refused > 0 && note::due("answer") {
            warn!(
                "a batch answer passed {} bytes, its last {} calls answered an error",
                MAX_ANSWER, refused
            );
        }
        answer
    }

    fn try_multi_call(
        &self,
        client: &mut Client,
        calls: &[Result<Call, Value>],
    ) -> Option<Vec<Value>> {
        // exit if any call failed to parse
        let valid_calls = calls
            .iter()
            .map(|result| result.as_ref().ok())
            .collect::<Option<Vec<&Call>>>()?;

        // only "blockchain.scripthashes.subscribe" are supported
        let scripthashes: Vec<ScriptHash> = valid_calls
            .iter()
            .map(|call| match &call.params {
                Params::ScriptHashSubscribe((scripthash,)) => Some(*scripthash),
                _ => None, // exit if any of the calls is not supported
            })
            .collect::<Option<Vec<ScriptHash>>>()?;

        Some(
            self.rpc_duration
                .observe_duration("blockchain.scripthash.subscribe:multi", || {
                    self.scripthashes_subscribe(client, &scripthashes)
                        .zip(valid_calls)
                        .map(|(result, call)| call.response(result))
                        .collect::<Vec<Value>>()
                }),
        )
    }

    fn single_call(&self, client: &mut Client, call: Result<Call, Value>) -> Value {
        let call = match call {
            Ok(call) => call,
            Err(response) => return response, // params parsing may fail - the response contains request id
        };
        self.rpc_duration.observe_duration(&call.method, || {
            if self.tracker.status().is_err() {
                // Allow only a few RPC (for sync status notification) not requiring index DB being compacted.
                match &call.params {
                    Params::BlockHeader(_)
                    | Params::BlockHeaders(_)
                    | Params::HeadersSubscribe
                    | Params::Version(_) => (),
                    _ => return error_msg(&call.id, RpcError::UnavailableIndex),
                };
            }
            let result = match &call.params {
                Params::Banner => Ok(json!(self.banner)),
                Params::BlockHeader(args) => self.block_header(*args),
                Params::BlockHeaders(args) => self.block_headers(*args),
                Params::Donation => Ok(Value::Null),
                Params::EstimateFee(args) => self.estimate_fee(*args),
                Params::Features => self.features(),
                Params::HeadersSubscribe => self.headers_subscribe(client),
                Params::MempoolFeeHistogram => self.get_fee_histogram(),
                Params::PeersSubscribe => Ok(json!([])),
                Params::Ping => Ok(Value::Null),
                Params::RelayFee => self.relayfee(),
                Params::ScriptHashGetBalance(args) => self.scripthash_get_balance(client, args),
                Params::ScriptHashGetHistory(args) => self.scripthash_get_history(client, args),
                Params::ScriptHashListUnspent(args) => self.scripthash_list_unspent(client, args),
                Params::ScriptHashSubscribe(args) => self.scripthash_subscribe(client, args),
                Params::ScriptHashUnsubscribe(args) => self.scripthash_unsubscribe(client, args),
                Params::TransactionBroadcast(args) => self.transaction_broadcast(args),
                Params::TransactionBroadcastPackage(args) => {
                    self.transaction_broadcast_package(args)
                }
                Params::TransactionGet(args) => self.transaction_get(args),
                Params::TransactionGetMerkle(args) => self.transaction_get_merkle(args),
                Params::TransactionFromPosition(args) => self.transaction_from_pos(args),
                Params::Version(args) => self.version(args),
            };
            call.response(result)
        })
    }
}

#[derive(Deserialize)]
enum Params {
    Banner,
    BlockHeader((usize,)),
    BlockHeaders((usize, usize)),
    TransactionBroadcast((String,)),
    TransactionBroadcastPackage(BroadcastArgs),
    Donation,
    EstimateFee((u16,)),
    Features,
    HeadersSubscribe,
    MempoolFeeHistogram,
    PeersSubscribe,
    Ping,
    RelayFee,
    ScriptHashGetBalance((ScriptHash,)),
    ScriptHashGetHistory((ScriptHash,)),
    ScriptHashListUnspent((ScriptHash,)),
    ScriptHashSubscribe((ScriptHash,)),
    ScriptHashUnsubscribe((ScriptHash,)),
    TransactionGet(TxGetArgs),
    TransactionGetMerkle((Txid, usize)),
    TransactionFromPosition(TxFromPosArgs),
    Version((String, VersionRequest)),
}

impl Params {
    fn parse(method: &str, params: Value) -> std::result::Result<Params, StandardError> {
        Ok(match method {
            "blockchain.block.header" => Params::BlockHeader(convert(params)?),
            "blockchain.block.headers" => Params::BlockHeaders(convert(params)?),
            "blockchain.estimatefee" => Params::EstimateFee(convert(params)?),
            "blockchain.headers.subscribe" => Params::HeadersSubscribe,
            "blockchain.relayfee" => Params::RelayFee,
            "blockchain.scripthash.get_balance" => Params::ScriptHashGetBalance(convert(params)?),
            "blockchain.scripthash.get_history" => Params::ScriptHashGetHistory(convert(params)?),
            "blockchain.scripthash.listunspent" => Params::ScriptHashListUnspent(convert(params)?),
            "blockchain.scripthash.subscribe" => Params::ScriptHashSubscribe(convert(params)?),
            "blockchain.scripthash.unsubscribe" => Params::ScriptHashUnsubscribe(convert(params)?),
            "blockchain.transaction.broadcast" => Params::TransactionBroadcast(convert(params)?),
            "blockchain.transaction.broadcast_package" => {
                Params::TransactionBroadcastPackage(convert(params)?)
            }
            "blockchain.transaction.get" => Params::TransactionGet(convert(params)?),
            "blockchain.transaction.get_merkle" => Params::TransactionGetMerkle(convert(params)?),
            "blockchain.transaction.id_from_pos" => {
                Params::TransactionFromPosition(convert(params)?)
            }
            "mempool.get_fee_histogram" => Params::MempoolFeeHistogram,
            "server.banner" => Params::Banner,
            "server.donation_address" => Params::Donation,
            "server.features" => Params::Features,
            "server.peers.subscribe" => Params::PeersSubscribe,
            "server.ping" => Params::Ping,
            "server.version" => Params::Version(convert(params)?),
            _ => {
                if note::due("method") {
                    warn!("unknown method {}", note::cut(method));
                }
                return Err(StandardError::MethodNotFound);
            }
        })
    }
}

struct Call {
    id: Value,
    method: String,
    params: Params,
}

impl Call {
    fn parse(request: Request) -> Result<Call, Value> {
        match Params::parse(&request.method, request.params) {
            Ok(params) => Ok(Call {
                id: request.id,
                method: request.method,
                params,
            }),
            Err(e) => Err(error_msg(&request.id, RpcError::Standard(e))),
        }
    }

    fn response(&self, result: Result<Value>) -> Value {
        match result {
            Ok(value) => result_msg(&self.id, value),
            Err(err) => {
                if note::due("rpc") {
                    warn!("RPC {} failed: {}", self.method, note::cut(&format!("{:#}", err)));
                }
                match err
                    .downcast_ref::<jsonrpc::Error>()
                    .and_then(extract_bitcoind_error)
                {
                    Some(e) => error_msg(&self.id, RpcError::DaemonError(e.clone())),
                    None => error_msg(&self.id, RpcError::BadRequest(err)),
                }
            }
        }
    }
}

enum Calls {
    Batch(Vec<Result<Call, Value>>),
    Single(Result<Call, Value>),
}

impl Calls {
    fn parse(requests: Requests) -> Calls {
        match requests {
            Requests::Single(request) => Calls::Single(Call::parse(request)),
            Requests::Batch(batch) => {
                Calls::Batch(batch.into_iter().map(Call::parse).collect::<Vec<_>>())
            }
        }
    }
}

fn convert<T>(params: Value) -> std::result::Result<T, StandardError>
where
    T: serde::de::DeserializeOwned,
{
    <T as serde::Deserialize>::deserialize(&params).map_err(|err| {
        if note::due("params") {
            warn!("invalid params {}: {}", note::cut(&params.to_string()), err);
        }
        StandardError::InvalidParams
    })
}

fn notification(method: &str, params: &[Value]) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

fn result_msg(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_msg(id: &Value, error: RpcError) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": error.to_value()})
}

fn error_msg_no_id(err: StandardError) -> Value {
    error_msg(&Value::Null, RpcError::Standard(err))
}

fn parse_requests(line: &str) -> Result<Requests, StandardError> {
    match serde_json::from_str(line) {
        // parse JSON from str
        Ok(value) => match serde_json::from_value(value) {
            // parse RPC from JSON
            Ok(requests) => Ok(requests),
            Err(err) => {
                if note::due("request") {
                    warn!("invalid RPC request ({:?}): {}", note::cut(line), err);
                }
                Err(StandardError::InvalidRequest)
            }
        },
        Err(err) => {
            if note::due("request") {
                warn!("invalid JSON ({:?}): {}", note::cut(line), err);
            }
            Err(StandardError::ParseError)
        }
    }
}

fn parse_version(version: &str) -> Result<Version> {
    let result = version
        .split('.')
        .map(|part| usize::from_str(part).with_context(|| format!("invalid version {}", version)))
        .collect::<Result<Vec<usize>>>()?;
    Ok(Version(result))
}

#[derive(PartialOrd, PartialEq, Debug)]
struct Version(Vec<usize>);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{}", v)?;
        }
        Ok(())
    }
}

fn check_between(version_str: &str, min_str: &str, max_str: &str) -> Result<()> {
    let version = parse_version(version_str)?;
    let min = parse_version(min_str)?;
    if version < min {
        bail!("version {} < {}", version, min);
    }
    let max = parse_version(max_str)?;
    if version > max {
        bail!("version {} > {}", version, max);
    }
    Ok(())
}

fn tx_from_hex(tx_hex: &str) -> Result<Transaction> {
    let tx_bytes = Vec::from_hex(tx_hex).context("non-hex transaction")?;
    let tx = deserialize(&tx_bytes).context("invalid transaction")?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        assert_eq!(parse_version("1").unwrap(), Version(vec![1]));
        assert_eq!(parse_version("1.2").unwrap(), Version(vec![1, 2]));
        assert_eq!(parse_version("1.2.345").unwrap(), Version(vec![1, 2, 345]));

        assert!(parse_version("1.2").unwrap() < parse_version("1.100").unwrap());
    }

    #[test]
    fn test_between() {
        assert!(check_between("1.4", "1.4", "1.4").is_ok());
        assert!(check_between("1.4", "1.4", "1.5").is_ok());
        assert!(check_between("1.4", "1.3", "1.4").is_ok());
        assert!(check_between("1.4", "1.3", "1.5").is_ok());

        assert!(check_between("1.4", "1.5", "1.5").is_err());
        assert!(check_between("1.4", "1.3", "1.3").is_err());
        assert!(check_between("1.4", "1.4.1", "1.5").is_err());
        assert!(check_between("1.4", "1", "1").is_err());
    }

    #[test]
    fn test_tx_from_pos_args() {
        // `merkle` is optional per the protocol, defaulting to false.
        let args: TxFromPosArgs = serde_json::from_str("[630000,68]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,false]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, false));

        let args: TxFromPosArgs = serde_json::from_str("[630000,68,true]").unwrap();
        assert_eq!(<(usize, usize, bool)>::from(&args), (630000, 68, true));

        // Malformed params are still rejected.
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,1]").is_err());
        assert!(serde_json::from_str::<TxFromPosArgs>("[630000,68,true,1]").is_err());
    }

    #[test]
    fn test_params_id_from_pos() {
        // Both arities are accepted by the method dispatcher.
        for params in ["[630000,68]", "[630000,68,true]"] {
            let parsed = Params::parse(
                "blockchain.transaction.id_from_pos",
                serde_json::from_str(params).unwrap(),
            );
            assert!(
                matches!(parsed, Ok(Params::TransactionFromPosition(_))),
                "failed to parse {params}"
            );
        }
    }

    #[test]
    fn test_requests() {
        assert!(matches!(
            parse_requests("foo"),
            Err(StandardError::ParseError)
        ));
        assert!(matches!(
            parse_requests(r"{}"),
            Err(StandardError::InvalidRequest)
        ));
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[]}"#).is_ok());
        assert!(parse_requests(r#"{"id":1,"method":"name","params":[],"unrelated":42}"#).is_ok());
        assert!(parse_requests(r#" { "id" : 1 , "method" : "name" , "params" : [ ] } "#).is_ok());
    }
}
