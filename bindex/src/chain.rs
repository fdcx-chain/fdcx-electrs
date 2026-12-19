use std::collections::HashMap;
use std::fmt::Debug;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use bitcoin::BlockHash;
use bitcoin::{hashes::Hash, Network};
use log::*;

use crate::{client, db, headers, index, Location};

/// Undo of spent outputs is kept for this many last blocks (a deeper reorg needs a reindex)
pub const UNDO_BLOCKS: usize = 1000;

/// Blocks fetched from the node at the same time while indexing
const FETCH_BLOCKS: usize = 10;

/// Idle connections kept open to the node: at least one per parallel fetch, so every fetch reuses its connection.
/// With fewer, the extra connections are closed after each request, and each closed connection holds a local port
/// for minutes (Windows has about 16000 of them for outgoing connections, indexing makes thousands of requests a
/// second).
const IDLE_CONNECTIONS: usize = 2 * FETCH_BLOCKS;

/// What the node's REST interface gives besides whole blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// `/rest/spenttxouts/` and `/rest/blockpart/` (FDCX Core): spent outputs and single transactions come from
    /// the node.
    Rest,
    /// Whole blocks only (Litecoin Core, Bitcoin Core 0.21 base, run with `rpcserialversion=1` so blocks come without
    /// MWEB data): spent outputs come from the index's own outpoint table, a transaction is cut from its block.
    BlocksOnly,
}

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("client failed: {0}")]
    Client(#[from] client::Error),

    #[error("use https://github.com/bitcoin/bitcoin/pull/33657")]
    NotSupported,

    #[error("indexing failed: {0:?}")]
    Index(#[from] index::Error),

    #[error("RocksDB failed: {0}")]
    RocksDB(#[from] rust_rocksdb::Error),

    #[error("Genesis block hash mismatch: {0} != {1}")]
    ChainMismatch(bitcoin::BlockHash, bitcoin::BlockHash),

    #[error("invalid address: {0}")]
    Address(#[from] bitcoin::address::ParseError),

    #[error("block not found: {0}")]
    BlockNotFound(#[from] headers::Reorg),

    #[error("block {0} can not be read ({1}); a Litecoin node needs rpcserialversion=1")]
    BlockNotReadable(bitcoin::BlockHash, bitcoin::consensus::encode::Error),

    #[error("output {0} spent in block {1} is not in the outpoint table, reindex")]
    MissingOutput(bitcoin::OutPoint, bitcoin::BlockHash),

    #[error("no undo for block {0} (kept for the last {UNDO_BLOCKS} blocks), reindex")]
    MissingUndo(bitcoin::BlockHash),

    #[error("transaction position {0:?} is outside block {1}")]
    BadTxPos(index::TxBlockPos, bitcoin::BlockHash),
}

#[derive(Debug)]
pub struct Stats {
    pub tip: bitcoin::BlockHash,
    pub indexed_blocks: usize,
    pub size_read: usize,
    pub elapsed: Duration,
}

impl Stats {
    fn new(tip: bitcoin::BlockHash) -> Self {
        Self {
            tip,
            indexed_blocks: 0,
            size_read: 0,
            elapsed: Duration::ZERO,
        }
    }
}

pub struct IndexedChain {
    genesis_hash: bitcoin::BlockHash,
    headers: headers::Headers,
    client: client::Client,
    store: db::DB,
    source: Source,
}

#[derive(Debug)]
pub struct Config {
    db_path: PathBuf,
    url: String,
    source: Source,
}

struct HeaderChunk {
    headers: Vec<bitcoin::block::Header>,
    to_skip: usize,
}

impl HeaderChunk {
    fn get(&self) -> &[bitcoin::block::Header] {
        &self.headers[self.to_skip..]
    }
}

struct PerBlockData {
    blockhash: BlockHash,
    block_bytes: index::BlockBytes,
    spent: index::Spent,
    txs_count: u32,
}

struct Builder<'a> {
    items: Vec<(index::TxNumRange, &'a PerBlockData)>,
    tip: BlockHash,
}

impl<'a> Builder<'a> {
    fn new(tip: Option<&index::IndexedHeader>, items: &'a [PerBlockData]) -> Self {
        let mut next_txnum = tip.map_or_else(index::TxNum::default, |header| header.next_txnum());
        let tip = tip.map_or_else(bitcoin::BlockHash::all_zeros, |header| header.hash());

        let items = items
            .iter()
            .map(|data| {
                let first_txnum = next_txnum;
                next_txnum.increment_by(data.txs_count);
                let range = index::TxNumRange::new(first_txnum, next_txnum);
                (range, data)
            })
            .collect();
        Self { items, tip }
    }

    fn build(self) -> Result<Vec<index::Batch>, Error> {
        use rayon::prelude::*;

        for pair in self.items.windows(2) {
            assert!(index::TxNumRange::adjacent(&pair[0].0, &pair[1].0));
        }
        let batches = self
            .items
            .into_par_iter()
            .map(|(txnum_range, data)| {
                let PerBlockData {
                    blockhash,
                    block_bytes,
                    spent,
                    txs_count,
                } = data;
                assert_eq!(txnum_range.len(), *txs_count);
                index::Batch::build(txnum_range, *blockhash, block_bytes, spent)
            })
            .collect::<Result<Vec<_>, index::Error>>()?;
        let mut tip = self.tip;
        for batch in &batches {
            let header = &batch.header;
            assert_eq!(tip, header.header().prev_blockhash);
            tip = header.hash();
        }
        Ok(batches)
    }
}

impl IndexedChain {
    /// Open an existing DB, or create if missing.
    /// Use binary format REST API for fetching the data from bitcoind.
    /// Allow setting REST server URL (e.g. "http://hostname:8332").
    pub fn open(
        db_dir: impl AsRef<Path>,
        network: Network,
        url: Option<String>,
    ) -> Result<Self, Error> {
        let db_path = db_dir.as_ref().to_path_buf().join(network.to_string());
        let url = url.unwrap_or_else(|| format!("http://localhost:{}", default_rpc_port(network)));
        Self::open_at(db_path, url, Source::Rest)
    }

    /// Open the index in `db_path` for the node at `url` (e.g. "http://hostname:8332").
    pub fn open_at(db_path: PathBuf, url: String, source: Source) -> Result<Self, Error> {
        Self::from_config(Config {
            db_path,
            url,
            source,
        })
    }

    fn from_config(config: Config) -> Result<Self, Error> {
        info!("index: {:?}", config);
        let agent = ureq::Agent::new_with_config(
            ureq::config::Config::builder()
                .max_response_header_size(usize::MAX) // Disabled as a workaround
                .max_idle_connections(IDLE_CONNECTIONS)
                .max_idle_connections_per_host(IDLE_CONNECTIONS)
                .build(),
        );
        let client = client::Client::new(agent, config.url);
        let genesis_hash = client.get_blockhash_by_height(0)?;
        let genesis_block = client.get_block_bytes(genesis_hash)?;

        match config.source {
            Source::Rest => {
                // make sure bitcoind supports the required REST API endpoints
                // * /rest/getspenttxouts/ (added in https://github.com/bitcoin/bitcoin/pull/32540)
                match client.get_spent_bytes(genesis_hash) {
                    Err(client::Error::Http(ureq::Error::StatusCode(404))) => {
                        Err(Error::NotSupported)?
                    }
                    res => res?,
                };
                // * /rest/blockpart/ (added in https://github.com/bitcoin/bitcoin/pull/33657)
                let txpos = index::TxBlockPos {
                    offset: 0,
                    size: genesis_block
                        .len()
                        .try_into()
                        .expect("too large genesis block"),
                };
                match client.get_block_part(genesis_hash, txpos) {
                    Err(client::Error::Http(ureq::Error::StatusCode(404))) => {
                        Err(Error::NotSupported)?
                    }
                    res => assert_eq!(index::BlockBytes::new(res?), genesis_block),
                };
            }
            Source::BlocksOnly => {
                // the genesis block must read as a plain block (no MWEB data from a Litecoin node)
                compute_spent(genesis_hash, &genesis_block, &mut HashMap::new(), |_| Ok(None))?;
                info!(
                    "spent outputs from the own outpoint table, undo kept for the last {UNDO_BLOCKS} blocks"
                );
            }
        }

        let store = db::DB::open(config.db_path)?;
        let headers = headers::Headers::new(store.headers()?);
        if let Some(indexed_genesis) = headers.genesis() {
            if indexed_genesis.hash() != genesis_hash {
                return Err(Error::ChainMismatch(indexed_genesis.hash(), genesis_hash));
            }
            info!(
                "block={} height={} headers loaded",
                headers.tip_hash(),
                headers.tip_height().unwrap(),
            );
        }
        Ok(IndexedChain {
            genesis_hash,
            headers,
            client,
            store,
            source: config.source,
        })
    }

    fn drop_tip(&mut self) -> Result<bitcoin::BlockHash, Error> {
        let stale = self
            .headers
            .pop()
            .expect("cannot drop tip of an empty chain");
        // the outputs a stale block spent are gone from the outpoint table, its undo has them
        let undo = match self.source {
            Source::Rest => None,
            Source::BlocksOnly => Some(
                self.store
                    .get_undo(stale.next_txnum())?
                    .ok_or(Error::MissingUndo(stale.hash()))?,
            ),
        };
        // "Re-index" stale block in order to delete its entries from the DB
        self.store
            .delete(&self.index(&[*stale.header()], None, undo.as_ref())?)?;
        Ok(stale.hash())
    }

    fn fetch_new_headers(&mut self, limit: usize) -> Result<HeaderChunk, Error> {
        loop {
            // usually the first header is already part of the current chain
            let (mut blockhash, mut to_skip) = (self.headers.tip_hash(), 1);
            if blockhash == bitcoin::BlockHash::all_zeros() {
                // but if the chain is empty, we need also to fetch the genesis header
                (blockhash, to_skip) = (self.genesis_hash, 0)
            }
            let headers = self.client.get_headers(blockhash, limit)?;
            if !headers.is_empty() {
                return Ok(HeaderChunk { headers, to_skip });
            }
            warn!(
                "block={} height={} was rolled back",
                blockhash,
                self.headers.tip_height().unwrap(),
            );
            // drop stale tip and retry fetching
            assert_eq!(blockhash, self.drop_tip()?);
        }
    }

    /// Block bytes, and its spent outputs when the node gives them.
    fn fetch_data(
        &self,
        blockhash: BlockHash,
    ) -> Result<(index::BlockBytes, Option<index::SpentBytes>), Error> {
        // TODO: can be done concurrently
        let block_bytes = self.client.get_block_bytes(blockhash)?;
        let spent_bytes = match self.source {
            Source::Rest => Some(self.client.get_spent_bytes(blockhash)?),
            Source::BlocksOnly => None,
        };
        Ok((block_bytes, spent_bytes))
    }

    /// Index blocks; without spent outputs from the node they come from the outpoint table, or from `undo` for a
    /// stale block.
    fn index(
        &self,
        headers: &[bitcoin::block::Header],
        mut stats: Option<&mut Stats>,
        undo: Option<&HashMap<index::OutPointKey, index::Prefix>>,
    ) -> Result<Vec<index::Batch>, Error> {
        use rayon::prelude::*;

        // outputs made by the blocks of this call, not in the outpoint table yet
        let mut created = HashMap::new();
        let mut batches = Vec::with_capacity(headers.len());
        for chunk in headers.chunks(FETCH_BLOCKS) {
            let fetched: Vec<_> = chunk
                .par_iter()
                .map(|header| self.fetch_data(header.block_hash()))
                .collect::<Result<Vec<_>, Error>>()?;

            // spent outputs are worked out block after block, a block may spend outputs of the one before
            let mut items = Vec::with_capacity(fetched.len());
            for (header, (block_bytes, spent_bytes)) in chunk.iter().zip(fetched) {
                let blockhash = header.block_hash();
                let spent = match spent_bytes {
                    Some(bytes) => index::Spent::Rest(bytes),
                    None => compute_spent(blockhash, &block_bytes, &mut created, |key| match undo {
                        Some(undo) => Ok(undo.get(key).copied()),
                        None => Ok(self.store.get_outpoint(key)?),
                    })?,
                };
                let txs_count = block_bytes.txs_count();
                assert_eq!(txs_count, spent.txs_count());
                items.push(PerBlockData {
                    blockhash,
                    block_bytes,
                    spent,
                    txs_count,
                });
            }

            let tip = batches
                .last()
                .map_or_else(|| self.headers.tip(), |b: &index::Batch| Some(&b.header));
            batches.extend(Builder::new(tip, &items).build()?);

            for item in items {
                if let Some(s) = stats.as_mut() {
                    s.tip = item.blockhash;
                    s.size_read += item.block_bytes.len() + item.spent.size_read();
                    s.indexed_blocks += 1;
                }
            }
        }
        Ok(batches)
    }

    /// Synchornize index with bitcoind.
    /// Compactions are started when no new blocks are indexed.
    pub fn sync(&mut self, limit: usize) -> Result<Stats, Error> {
        let t = std::time::Instant::now();
        // get new headers (and drop stale ones if needed)
        let chunk = self.fetch_new_headers(limit)?;
        // start indexing from a valid tip
        let mut stats = Stats::new(self.headers.tip_hash());
        let batches = self.index(chunk.get(), Some(&mut stats), None)?;
        self.store.write(&batches)?;
        for batch in batches {
            self.headers.add(batch.header);
        }

        stats.elapsed = t.elapsed();
        if stats.indexed_blocks > 0 {
            if self.source == Source::BlocksOnly {
                // undo of blocks below the last UNDO_BLOCKS goes
                let keep_from = self
                    .headers
                    .tip_height()
                    .and_then(|height| height.checked_sub(UNDO_BLOCKS))
                    .and_then(|height| self.headers.iter_headers().nth(height));
                if let Some(header) = keep_from {
                    self.store.drop_undo_before(header.next_txnum())?;
                }
            }
            self.store.flush()?;
            self.store.blocks_indexed(stats.indexed_blocks);
            info!(
                "block={} height={}: indexed {} blocks, {:.3}[MB], dt = {:.3}[s]: {:.3} [ms/block], {:.3} [MB/block], {:.3} [MB/s]",
                self.headers.tip_hash(),
                self.headers.tip_height().unwrap(),
                stats.indexed_blocks,
                stats.size_read as f64 / (1e6),
                stats.elapsed.as_secs_f64(),
                stats.elapsed.as_secs_f64() * 1e3 / (stats.indexed_blocks as f64),
                stats.size_read as f64 / (1e6 * stats.indexed_blocks as f64),
                stats.size_read as f64 / (1e6 * stats.elapsed.as_secs_f64()),
            );
        } else {
            // Start autocompactions when there are no new indexed blocks
            self.store.start_compactions()?;
        }
        Ok(stats)
    }

    /// Collect transactions' locations spending/funding this scripthash.
    /// False-positive may occur, so post-filtering should be applied.
    pub fn locations_by_scripthash(
        &self,
        script_hash: &index::ScriptHash,
        latest_header: Option<&index::IndexedHeader>,
    ) -> Result<impl Iterator<Item = Location<'_>>, Error> {
        let from = latest_header
            .map(|header| header.next_txnum())
            .unwrap_or_default();
        let txnums = self.store.scan_by_script_hash(script_hash, from)?;
        Ok(txnums
            .into_iter()
            // chain and store must be in sync
            .map(|txnum| self.headers.find_by_txnum(txnum)))
    }

    /// Collect transactions' locations matching this txid.
    /// False-positive may occur, so post-filtering should be applied.
    pub fn locations_by_txid(
        &self,
        txid: &bitcoin::Txid,
    ) -> Result<impl Iterator<Item = Location<'_>>, Error> {
        let txnums = self.store.scan_by_txid(txid)?;
        Ok(txnums
            .into_iter()
            // chain and store must be in sync
            .map(|txnum| self.headers.find_by_txnum(txnum)))
    }

    /// Fetch transaction's bytes from bitcoind.
    pub fn get_tx_bytes(&self, location: &Location) -> Result<Vec<u8>, Error> {
        // Lookup tx position within its block (offset & size)
        let pos = self.store.get_tx_block_pos(location.txnum)?;
        let blockhash = location.indexed_header.hash();
        // Fetch the bytes from bitcoind
        match self.source {
            Source::Rest => Ok(self.client.get_block_part(blockhash, pos)?),
            Source::BlocksOnly => self
                .client
                .get_block_bytes(blockhash)?
                .part(pos)
                .ok_or(Error::BadTxPos(pos, blockhash)),
        }
    }

    pub fn headers(&self) -> &headers::Headers {
        &self.headers
    }
}

/// Spent outputs of a block from `created` (outputs of earlier blocks of this run, taken out when spent) or
/// `stored`, and the block's own outputs added to `created`.
fn compute_spent(
    blockhash: BlockHash,
    block_bytes: &index::BlockBytes,
    created: &mut HashMap<index::OutPointKey, index::Prefix>,
    stored: impl Fn(&index::OutPointKey) -> Result<Option<index::Prefix>, Error>,
) -> Result<index::Spent, Error> {
    let block: bitcoin::Block = bitcoin::consensus::deserialize(block_bytes.as_bytes())
        .map_err(|err| Error::BlockNotReadable(blockhash, err))?;
    let mut prefixes = Vec::with_capacity(block.txdata.len());
    let mut rows = index::OutPointRows {
        created: vec![],
        spent: vec![],
    };
    for tx in &block.txdata {
        let mut tx_prefixes = vec![];
        if !tx.is_coinbase() {
            for txin in &tx.input {
                let outpoint = txin.previous_output;
                let key = index::OutPointKey::new(&outpoint.txid, outpoint.vout);
                let prefix = match created.remove(&key) {
                    Some(prefix) => prefix,
                    None => stored(&key)?.ok_or(Error::MissingOutput(outpoint, blockhash))?,
                };
                tx_prefixes.push(prefix);
                rows.spent.push((key, prefix));
            }
        }
        let txid = tx.compute_txid();
        for (vout, txout) in tx.output.iter().enumerate() {
            if txout.script_pubkey.is_op_return() {
                continue; // never spent, not indexed either
            }
            let vout = u32::try_from(vout).expect("too many outputs");
            let key = index::OutPointKey::new(&txid, vout);
            let prefix = index::ScriptHash::new(&txout.script_pubkey).into();
            created.insert(key, prefix);
            rows.created.push((key, prefix));
        }
        prefixes.push(tx_prefixes);
    }
    Ok(index::Spent::Computed { prefixes, rows })
}

fn default_rpc_port(nework: Network) -> u16 {
    match nework {
        Network::Bitcoin => 8332,
        Network::Testnet => 18332,
        Network::Testnet4 => 48332,
        Network::Signet => 38332,
        Network::Regtest => 18443,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bitcoin::{consensus::deserialize, Amount, Transaction};
    use corepc_node::{exe_path, Conf, Node};

    #[test]
    fn test_chain_bitcoind() -> Result<(), Box<dyn std::error::Error>> {
        let mut conf = Conf::default();
        conf.args.push("-rest");

        let node = Node::with_conf(exe_path().unwrap(), &conf).unwrap();

        let get_tip = || {
            node.client
                .get_best_block_hash()
                .unwrap()
                .block_hash()
                .unwrap()
        };
        let addr = node.client.new_address().unwrap();

        const BLOCKS: usize = 101; // so that the first coinbase will be spendable
        node.client.generate_to_address(BLOCKS, &addr).unwrap();

        let dir = tempfile::TempDir::with_prefix("bindex_db").unwrap();
        let config = Config {
            db_path: dir.path().to_path_buf(),
            url: format!("http://{}", node.params.rpc_socket),
            source: Source::Rest,
        };
        let mut chain = IndexedChain::from_config(config).unwrap();
        let stats = chain.sync(1000).unwrap();
        assert_eq!(stats.indexed_blocks, BLOCKS + 1);
        assert_eq!(stats.tip, get_tip());

        let addr1 = node.client.new_address().unwrap();
        let addr2 = node.client.new_address().unwrap();

        let txid1 = node
            .client
            .send_to_address(&addr1, Amount::from_int_btc(20))
            .unwrap()
            .txid()
            .unwrap();
        let tx1 = node
            .client
            .get_raw_transaction(txid1)
            .unwrap()
            .transaction()
            .unwrap();
        let txid2 = node
            .client
            .send_to_address(&addr2, Amount::from_int_btc(40))
            .unwrap()
            .txid()
            .unwrap();
        let tx2 = node
            .client
            .get_raw_transaction(txid2)
            .unwrap()
            .transaction()
            .unwrap();
        node.client.generate_to_address(1, &addr).unwrap();
        assert_eq!(node.client.get_mempool_info().unwrap().size, 0);

        let stats = chain.sync(1000).unwrap();
        assert_eq!(stats.indexed_blocks, 1);
        assert_eq!(stats.tip, get_tip());
        let stats = chain.sync(1000).unwrap();
        assert_eq!(stats.indexed_blocks, 0);
        assert_eq!(stats.tip, get_tip());

        let loc1 = exactly_one(chain.locations_by_txid(&txid1).unwrap());
        assert_eq!(loc1.block_height, BLOCKS + 1);
        let tx_bytes = chain.get_tx_bytes(&loc1).unwrap();
        assert_eq!(deserialize::<Transaction>(&tx_bytes).unwrap(), tx1);

        let loc2 = exactly_one(chain.locations_by_txid(&txid2).unwrap());
        assert_eq!(loc1.block_height, BLOCKS + 1);
        let tx_bytes = chain.get_tx_bytes(&loc2).unwrap();
        assert_eq!(deserialize::<Transaction>(&tx_bytes).unwrap(), tx2);

        let txs: Vec<_> = chain
            .locations_by_scripthash(&index::ScriptHash::new(&addr.script_pubkey()), None)
            .unwrap()
            .collect();
        assert_eq!(txs.len(), BLOCKS + 2);

        let locations: Vec<_> = chain
            .locations_by_scripthash(&index::ScriptHash::new(&addr1.script_pubkey()), None)
            .unwrap()
            .collect();
        assert_eq!(locations, vec![loc1, loc2]);

        let locations: Vec<_> = chain
            .locations_by_scripthash(&index::ScriptHash::new(&addr2.script_pubkey()), None)
            .unwrap()
            .collect();
        assert_eq!(locations, vec![loc2]);

        // check reorg
        let old_tip = get_tip();
        node.client.invalidate_block(old_tip).unwrap();
        let stats = chain.sync(1000).unwrap();
        assert!(old_tip != stats.tip);
        assert_eq!(stats.indexed_blocks, 0);
        assert_eq!(stats.tip, get_tip());

        assert_eq!(chain.locations_by_txid(&txid1).unwrap().next(), None);
        assert_eq!(chain.locations_by_txid(&txid2).unwrap().next(), None);
        assert_eq!(
            chain
                .locations_by_scripthash(&index::ScriptHash::new(&addr1.script_pubkey()), None)
                .unwrap()
                .next(),
            None,
        );

        assert_eq!(
            chain
                .locations_by_scripthash(&index::ScriptHash::new(&addr2.script_pubkey()), None)
                .unwrap()
                .next(),
            None,
        );

        Ok(())
    }

    fn exactly_one<T>(mut iter: impl Iterator<Item = T>) -> T {
        let res = iter.next().unwrap();
        assert!(iter.next().is_none());
        res
    }
}
