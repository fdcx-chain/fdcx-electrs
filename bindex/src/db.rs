use std::collections::HashMap;
use std::path::Path;

use crate::index::{self, TxBlockPosRow};

use log::*;
use rust_rocksdb as rocksdb;

/// Key-value database
pub struct DB {
    db: rocksdb::DB,
    compacting: bool,
    blocks_since_merge: usize,
}

/// `headers` and `txpos` keys only rise, so RocksDB moves each flushed file to the last level
/// without merging it (about 2 files per block, forever); they are merged at open and after
/// every this many indexed blocks (small, well under a second)
const MERGE_EVERY_BLOCKS: usize = 100;

fn default_opts() -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    opts.set_compaction_style(rocksdb::DBCompactionStyle::Level);
    opts.set_compression_type(rocksdb::DBCompressionType::Zstd);
    opts.set_max_open_files(256);
    // RocksDB's own info log rolls at 10 MB and keeps 2 old files, no periodic statistics in it;
    // the manifest rolls at 64 MB, so a server running for months uses at most about 100 MB for both
    opts.set_max_log_file_size(10 << 20);
    opts.set_keep_log_file_num(2);
    opts.set_stats_dump_period_sec(0);
    opts.set_max_manifest_file_size(64 << 20);
    opts.set_disable_auto_compactions(true);

    let parallelism = std::thread::available_parallelism()
        .ok()
        .and_then(|v| u16::try_from(v.get()).ok())
        .unwrap_or(2)
        .clamp(1, 8);
    opts.increase_parallelism(parallelism.into());
    opts.set_max_subcompactions(parallelism.into());
    opts
}

const CONFIG_CF: &str = "config";
const CONFIG_KEY: &[u8] = b"C";

const HEADERS_CF: &str = "headers";
const SCRIPT_HASH_CF: &str = "script_hash";
const TXPOS_CF: &str = "txpos";
const TXID_CF: &str = "txid";
// Filled only for nodes without /rest/spenttxouts/ (Litecoin Core):
// txid || vout -> script hash prefix of each unspent output
const OUTPOINT_CF: &str = "outpoint";
// next_txnum of a block -> the outputs it spent (txid || vout || prefix each), for the last UNDO_BLOCKS blocks
const UNDO_CF: &str = "undo";
const UNDO_ROW_LEN: usize = index::OutPointKey::LEN + index::Prefix::LEN;

// Will be used later:
const SPENDING_CF: &str = "spending";

// Deprecated CFs:
const FUNDING_CF: &str = "funding"; // used by electrs (before bindex)

const COLUMN_FAMILIES: &[&str] = &[
    CONFIG_CF,
    HEADERS_CF,
    TXPOS_CF,
    TXID_CF,
    SCRIPT_HASH_CF,
    OUTPOINT_CF,
    UNDO_CF,
    SPENDING_CF,
    FUNDING_CF,
];

#[derive(Debug, serde::Deserialize)]
struct Config {
    format: u64, // bumped to enforce reindexing
}

fn cf_descriptors(
    opts: &rocksdb::Options,
) -> impl IntoIterator<Item = rocksdb::ColumnFamilyDescriptor> + '_ {
    COLUMN_FAMILIES
        .iter()
        .map(|&name| rocksdb::ColumnFamilyDescriptor::new(name, opts.clone()))
}

impl DB {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rocksdb::Error> {
        let opts = default_opts();
        let db = rocksdb::DB::open_cf_descriptors(&opts, path, cf_descriptors(&opts))?;

        let store = Self {
            db,
            compacting: false,
            blocks_since_merge: 0,
        };

        if let Some(config) = store.get_config()? {
            const CURRENT: u64 = 1;
            if config.format < CURRENT {
                panic!(
                    "Unsupported DB format ({} < {}) - please reindex!",
                    config.format, CURRENT
                );
            }
        }

        for &cf_name in COLUMN_FAMILIES {
            let cf = store.cf(cf_name);
            let metadata = store.db.get_column_family_metadata_cf(cf);
            info!(
                "CF {}: {} files, {:.6} MBs",
                cf_name,
                metadata.file_count,
                metadata.size as f64 / 1e6
            );
        }
        info!("CF {HEADERS_CF} and {TXPOS_CF} are merged every {MERGE_EVERY_BLOCKS} blocks");
        store.merge_rising_key_cfs();
        Ok(store)
    }

    /// Merge the files of the column families whose keys only rise into one each
    fn merge_rising_key_cfs(&self) {
        let mut opts = rocksdb::CompactOptions::default();
        opts.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::Force);
        for cf_name in [HEADERS_CF, TXPOS_CF] {
            let cf = self.cf(cf_name);
            let before = self.db.get_column_family_metadata_cf(cf).file_count;
            self.db
                .compact_range_cf_opt(cf, None::<&[u8]>, None::<&[u8]>, &opts);
            let after = self.db.get_column_family_metadata_cf(cf).file_count;
            info!("CF {cf_name}: merged {before} files into {after}");
        }
    }

    /// Count indexed blocks, merging the rising-key column families every MERGE_EVERY_BLOCKS
    pub fn blocks_indexed(&mut self, blocks: usize) {
        self.blocks_since_merge += blocks;
        if self.blocks_since_merge >= MERGE_EVERY_BLOCKS {
            self.blocks_since_merge = 0;
            self.merge_rising_key_cfs();
        }
    }

    fn get_config(&self) -> Result<Option<Config>, rocksdb::Error> {
        Ok(self
            .db
            .get_cf(self.cf(CONFIG_CF), CONFIG_KEY)?
            .map(|value| serde_json::from_slice::<Config>(&value).expect("invalid config")))
    }

    fn cf(&self, name: &str) -> &rocksdb::ColumnFamily {
        self.db
            .cf_handle(name)
            .unwrap_or_else(|| panic!("missing CF: {name}"))
    }

    fn apply_batch<F, G>(
        &self,
        f: F,
        outpoints: G,
        batches: &[index::Batch],
    ) -> Result<(), rocksdb::Error>
    where
        F: Fn(&mut rocksdb::WriteBatch, &rocksdb::ColumnFamily, &[u8], &[u8]),
        G: FnOnce(&mut rocksdb::WriteBatch),
    {
        if batches.is_empty() {
            return Ok(());
        }
        let mut write_batch = rocksdb::WriteBatch::default();

        // key = scripthash prefix || matching txnum, value = b""
        let cf = self.cf(SCRIPT_HASH_CF);
        let mut scripthash_rows = vec![];
        for batch in batches {
            scripthash_rows.extend(batch.scripthash_rows.iter().map(index::HashPrefixRow::key));
        }
        scripthash_rows.sort_unstable();
        for row in scripthash_rows {
            f(&mut write_batch, cf, row, b"");
        }

        // key = txid prefix || matching txnum, value = b""
        let cf = self.cf(TXID_CF);
        let mut txid_rows = vec![];
        for batch in batches {
            txid_rows.extend(batch.txid_rows.iter().map(index::HashPrefixRow::key));
        }
        txid_rows.sort_unstable();
        for row in txid_rows {
            f(&mut write_batch, cf, row, b"");
        }

        // outpoint table and undo (only for nodes without /rest/spenttxouts/)
        outpoints(&mut write_batch);

        // key = last_txnum, value = chunk of offsets
        let cf = self.cf(TXPOS_CF);
        // Rows are sorted by `txnum`.
        batches
            .iter()
            .flat_map(|batch| batch.txpos_rows.iter())
            .map(index::TxBlockPosRow::serialize)
            .for_each(|(k, v)| f(&mut write_batch, cf, &k, &v));

        // key = next_txnum, value = blockhash || blockheader
        let cf = self.cf(HEADERS_CF);
        for batch in batches {
            let (key, value) = batch.header.serialize();
            f(&mut write_batch, cf, &key, &value);
        }

        let opts = rocksdb::WriteOptions::default();
        self.db.write_opt(write_batch, &opts)?;
        Ok(())
    }

    pub fn write(&self, batches: &[index::Batch]) -> Result<(), rocksdb::Error> {
        // Block after block: its outputs go into the outpoint table, the outputs it spends go out (also those made
        // earlier in these blocks) and stay as the block's undo, key = next_txnum.
        let outpoints = |wb: &mut rocksdb::WriteBatch| {
            let (outpoint_cf, undo_cf) = (self.cf(OUTPOINT_CF), self.cf(UNDO_CF));
            for batch in batches {
                let Some(rows) = &batch.outpoint_rows else {
                    continue;
                };
                for (key, prefix) in &rows.created {
                    wb.put_cf(outpoint_cf, key.as_bytes(), prefix.as_bytes());
                }
                let mut undo = Vec::with_capacity(rows.spent.len() * UNDO_ROW_LEN);
                for (key, prefix) in &rows.spent {
                    wb.delete_cf(outpoint_cf, key.as_bytes());
                    undo.extend_from_slice(key.as_bytes());
                    undo.extend_from_slice(prefix.as_bytes());
                }
                wb.put_cf(undo_cf, batch.header.next_txnum().serialize(), undo);
            }
        };
        self.apply_batch(|wb, cf, k, v| wb.put_cf(cf, k, v), outpoints, batches)
    }

    pub fn delete(&self, batches: &[index::Batch]) -> Result<(), rocksdb::Error> {
        // Newest block first: the outputs it spent come back from its undo, then its own outputs go (also those it
        // spent itself).
        let outpoints = |wb: &mut rocksdb::WriteBatch| {
            let (outpoint_cf, undo_cf) = (self.cf(OUTPOINT_CF), self.cf(UNDO_CF));
            for batch in batches.iter().rev() {
                let Some(rows) = &batch.outpoint_rows else {
                    continue;
                };
                for (key, prefix) in &rows.spent {
                    wb.put_cf(outpoint_cf, key.as_bytes(), prefix.as_bytes());
                }
                for (key, _) in &rows.created {
                    wb.delete_cf(outpoint_cf, key.as_bytes());
                }
                wb.delete_cf(undo_cf, batch.header.next_txnum().serialize());
            }
        };
        // All keys contains txnum, so they are safe to delete in case of a reorg.
        self.apply_batch(|wb, cf, k, _v| wb.delete_cf(cf, k), outpoints, batches)
    }

    /// Outputs a block spent, from its undo (None when it is not kept).
    pub fn get_undo(
        &self,
        next_txnum: index::TxNum,
    ) -> Result<Option<HashMap<index::OutPointKey, index::Prefix>>, rocksdb::Error> {
        let Some(value) = self
            .db
            .get_cf(self.cf(UNDO_CF), next_txnum.serialize())?
        else {
            return Ok(None);
        };
        let mut spent = HashMap::with_capacity(value.len() / UNDO_ROW_LEN);
        for row in value.chunks_exact(UNDO_ROW_LEN) {
            let (key, prefix) = row.split_at(index::OutPointKey::LEN);
            if let (Some(key), Some(prefix)) = (
                index::OutPointKey::from_bytes(key),
                index::Prefix::from_bytes(prefix),
            ) {
                spent.insert(key, prefix);
            }
        }
        Ok(Some(spent))
    }

    /// Drop the undo of the blocks before the one ending at `next_txnum`.
    pub fn drop_undo_before(&self, next_txnum: index::TxNum) -> Result<(), rocksdb::Error> {
        self.db.delete_range_cf(
            self.cf(UNDO_CF),
            index::TxNum::default().serialize(),
            next_txnum.serialize(),
        )
    }

    pub fn flush(&self) -> Result<(), rocksdb::Error> {
        let opts = rocksdb::FlushOptions::new();
        for cf in COLUMN_FAMILIES {
            self.db.flush_cf_opt(self.cf(cf), &opts)?;
        }
        Ok(())
    }

    pub fn start_compactions(&mut self) -> Result<(), rocksdb::Error> {
        if !self.compacting {
            const OPTION: (&str, &str) = ("disable_auto_compactions", "false");
            for &cf_name in COLUMN_FAMILIES {
                let cf = self.cf(cf_name);
                self.db.set_options_cf(cf, &[OPTION])?;
            }
            info!("started auto compactions");
            self.compacting = true;
        }
        Ok(())
    }

    /// Collect a list of `TxNum`s for specified `script_hash`.
    pub fn scan_by_script_hash(
        &self,
        script_hash: &index::ScriptHash,
        from: index::TxNum,
    ) -> Result<Vec<index::TxNum>, rocksdb::Error> {
        let cf = self.cf(SCRIPT_HASH_CF);
        let mut txnums = Vec::new();

        let hash_prefix = (*script_hash).into();
        let start = index::HashPrefixRow::new(hash_prefix, from);
        // Allow resuming iteration from a specified txnum (for incremental sync)
        let mode = rocksdb::IteratorMode::From(start.key(), rocksdb::Direction::Forward);
        for kv in self.db.iterator_cf(cf, mode) {
            let (key, _) = kv?;
            if !key.starts_with(hash_prefix.as_bytes()) {
                break;
            }
            let row = index::HashPrefixRow::from_bytes(key[..].try_into().unwrap());
            assert!(row.txnum() >= from);
            txnums.push(row.txnum());
        }
        Ok(txnums)
    }

    /// Collect a list of `TxNum`s for specified `txid`.
    pub fn scan_by_txid(&self, txid: &bitcoin::Txid) -> Result<Vec<index::TxNum>, rocksdb::Error> {
        let cf = self.cf(TXID_CF);
        let mut txnums = Vec::new();

        let hash_prefix = (*txid.as_raw_hash()).into();
        let start = index::HashPrefixRow::new(hash_prefix, index::TxNum::default());
        let mode = rocksdb::IteratorMode::From(start.key(), rocksdb::Direction::Forward);
        for kv in self.db.iterator_cf(cf, mode) {
            let (key, _) = kv?;
            if !key.starts_with(hash_prefix.as_bytes()) {
                break;
            }
            let row = index::HashPrefixRow::from_bytes(key[..].try_into().unwrap());
            txnums.push(row.txnum());
        }
        Ok(txnums)
    }

    /// Script hash prefix of an output from the outpoint table, None when the table does not have it.
    pub fn get_outpoint(
        &self,
        key: &index::OutPointKey,
    ) -> Result<Option<index::Prefix>, rocksdb::Error> {
        Ok(self
            .db
            .get_cf(self.cf(OUTPOINT_CF), key.as_bytes())?
            .and_then(|value| index::Prefix::from_bytes(&value)))
    }

    /// Lookup transaction position (offset & size) within its block.
    pub fn get_tx_block_pos(
        &self,
        txnum: index::TxNum,
    ) -> Result<index::TxBlockPos, rocksdb::Error> {
        let cf = self.cf(TXPOS_CF);

        let from_key = txnum.serialize();
        let mode = rocksdb::IteratorMode::From(&from_key, rocksdb::Direction::Forward);
        if let Some(kv) = self.db.iterator_cf(cf, mode).next() {
            let (key, value) = kv?;
            assert!(from_key[..] <= key[..]);
            let row = TxBlockPosRow::deserialize(&key, &value);
            return Ok(row.get_tx_block_pos(txnum));
        }
        panic!("Missing {:?}", txnum)
    }

    /// Load all headers from DB.
    pub fn headers(&self) -> Result<Vec<index::IndexedHeader>, rocksdb::Error> {
        let cf = self.cf(HEADERS_CF);
        let mut result = Vec::with_capacity(1_000_000);
        for kv in self.db.iterator_cf(cf, rocksdb::IteratorMode::Start) {
            let (key, value) = kv?;
            let row = index::IndexedHeader::deserialize((
                key[..].try_into().unwrap(),
                value[..].try_into().unwrap(),
            ));
            result.push(row)
        }
        Ok(result)
    }
}
