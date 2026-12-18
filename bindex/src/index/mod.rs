mod header;
mod scripthash;
mod txid;
mod txpos;

use bitcoin::{
    hashes::{sha256d, Hash as _},
    BlockHash,
};
use bitcoin_slices::bsl;

pub use header::IndexedHeader;
pub use scripthash::ScriptHash;
pub use txpos::{TxBlockPos, TxBlockPosRow};

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("decoding failed: {0}")]
    Decode(#[from] bitcoin::consensus::encode::Error),

    #[error("parsing failed: {0:?}")]
    Parse(bitcoin_slices::Error),

    #[error("{0} bytes were not parsed")]
    Leftover(usize),
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, PartialOrd, Ord)]
pub struct Prefix([u8; Prefix::LEN]);

/// Fixed-size prefix of a hash (e.g. ScriptHash, Txid).
/// The resulting index uses less storage, but requires lookup post-filtering (to avoid false negatives).
impl Prefix {
    pub const LEN: usize = 8;

    fn new(hash: &[u8]) -> Self {
        Self(hash[..Prefix::LEN].try_into().unwrap())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// A prefix stored in the outpoint table, or None for a value of another length.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        Some(Self(bytes.try_into().ok()?))
    }
}

/// Key of the outpoint table: txid (32 bytes) and output number (big-endian).
#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy, PartialOrd, Ord)]
pub struct OutPointKey([u8; OutPointKey::LEN]);

impl OutPointKey {
    pub const LEN: usize = 32 + 4;

    pub fn new(txid: &bitcoin::Txid, vout: u32) -> Self {
        let mut key = [0u8; Self::LEN];
        key[..32].copy_from_slice(txid.as_byte_array());
        key[32..].copy_from_slice(&vout.to_be_bytes());
        Self(key)
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        Some(Self(bytes.try_into().ok()?))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Outpoint table changes of one block (only for nodes without `/rest/spenttxouts/`).
#[derive(Debug, Clone)]
pub struct OutPointRows {
    /// Outputs the block makes (OP_RETURN outputs left out)
    pub created: Vec<(OutPointKey, Prefix)>,
    /// Outputs the block spends, in input order; kept as the block's undo for a reorg
    pub spent: Vec<(OutPointKey, Prefix)>,
}

impl From<ScriptHash> for Prefix {
    fn from(value: ScriptHash) -> Self {
        Self::new(&value[..])
    }
}

// Used for Txid prefix extraction
impl From<sha256d::Hash> for Prefix {
    fn from(value: sha256d::Hash) -> Self {
        Self::new(&value[..])
    }
}

/// Represents the "chronological" position of a confirmed transaction in the chain.
/// It is used as the globally unique transaction identifier for efficient storage encoding
/// (instead of 32-byte pseudo-random transaction hash).
/// There has been ~1.3e9 transactions at Dec. 2025, so using `u32` here should be OK till ~2060.
/// Big-endian encoding is used to make lexicographic order and "choronological" order the same.
#[derive(Debug, PartialEq, Eq, Clone, Copy, PartialOrd, Ord, Default)]
pub struct TxNum(u32);

impl TxNum {
    const LEN: usize = std::mem::size_of::<Self>();

    pub fn offset_from(&self, base: TxNum) -> Option<u32> {
        self.0.checked_sub(base.0)
    }

    pub fn increment_by(&mut self, delta: u32) {
        self.0 = self.0.checked_add(delta).expect("txnum overflow");
    }

    pub fn serialize(&self) -> [u8; Self::LEN] {
        self.0.to_be_bytes()
    }

    pub fn deserialize(bytes: [u8; Self::LEN]) -> Self {
        Self(u32::from_be_bytes(bytes))
    }
}

pub struct TxNumRange {
    first: TxNum,
    next: TxNum,
    len: u32,
}

impl TxNumRange {
    pub fn new(first: TxNum, next: TxNum) -> Self {
        let len = next.offset_from(first).expect("invalid range");
        Self { first, next, len }
    }

    pub fn adjacent(prev: &TxNumRange, next: &TxNumRange) -> bool {
        prev.next == next.first
    }

    pub fn len(&self) -> u32 {
        self.len
    }
}

/// Serialized and concatenated `prefix` & `txnum`, to be stored in a RockDB key-only entry.
/// RocksDB prefix scan is used to collect all `txnum`s matching a specific ScriptHash/Txid.
#[derive(Debug, PartialEq, Eq, Clone, Copy, PartialOrd, Ord)]
pub struct HashPrefixRow {
    key: [u8; HashPrefixRow::LEN],
}

impl HashPrefixRow {
    const LEN: usize = Prefix::LEN + TxNum::LEN;

    pub fn new(prefix: Prefix, txnum: TxNum) -> Self {
        let mut key = [0u8; Prefix::LEN + TxNum::LEN];
        key[..Prefix::LEN].copy_from_slice(prefix.as_bytes());
        key[Prefix::LEN..].copy_from_slice(&txnum.serialize());
        Self { key }
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn from_bytes(key: [u8; Self::LEN]) -> Self {
        Self { key }
    }

    pub fn txnum(&self) -> TxNum {
        TxNum::deserialize(self.key[Prefix::LEN..].try_into().unwrap())
    }
}

#[derive(PartialEq, Eq, Debug)]
pub struct BlockBytes(Vec<u8>);

impl BlockBytes {
    pub fn new(data: Vec<u8>) -> Self {
        BlockBytes(data)
    }

    pub fn header(&self) -> &[u8] {
        &self.0[..bitcoin::block::Header::SIZE]
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn txs_count(&self) -> u32 {
        parse_txs_count(&self.0[bitcoin::block::Header::SIZE..])
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes of one transaction at its position in the block, or None when the position is outside.
    pub fn part(&self, pos: TxBlockPos) -> Option<Vec<u8>> {
        let start = usize::try_from(pos.offset).ok()?;
        let end = start.checked_add(usize::try_from(pos.size).ok()?)?;
        self.0.get(start..end).map(<[u8]>::to_vec)
    }
}

/// Spent outputs of a block, one list per transaction (empty for the coinbase).
pub enum Spent {
    /// From the node's `/rest/spenttxouts/` (FDCX Core).
    Rest(SpentBytes),
    /// Worked out by the index from its own outpoint table, for nodes without that REST call (Litecoin Core):
    /// the script hash prefixes of the spent outputs per transaction, and the block's outpoint table changes.
    Computed {
        prefixes: Vec<Vec<Prefix>>,
        rows: OutPointRows,
    },
}

impl Spent {
    /// Bytes read from the node.
    pub fn size_read(&self) -> usize {
        match self {
            Spent::Rest(bytes) => bytes.len(),
            Spent::Computed { .. } => 0, // nothing read from the node
        }
    }

    pub fn txs_count(&self) -> u32 {
        match self {
            Spent::Rest(bytes) => bytes.txs_count(),
            Spent::Computed { prefixes, .. } => {
                u32::try_from(prefixes.len()).expect("txs count too large")
            }
        }
    }
}

pub struct SpentBytes(Vec<u8>);

impl SpentBytes {
    pub fn new(data: Vec<u8>) -> Self {
        SpentBytes(data)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn txs_count(&self) -> u32 {
        parse_txs_count(&self.0)
    }
}

fn parse_txs_count(slice: &[u8]) -> u32 {
    let mut consumed = 0;
    bsl::scan_len(slice, &mut consumed)
        .expect("cannot parse txs count")
        .try_into()
        .expect("txs count too large")
}

struct IndexedBlock<R> {
    next_txnum: TxNum,
    rows: Vec<R>,
}

impl<R> IndexedBlock<R> {
    fn new(next_txnum: TxNum) -> Self {
        Self {
            next_txnum,
            rows: vec![],
        }
    }
}

pub struct Batch {
    pub scripthash_rows: Vec<HashPrefixRow>,
    pub txid_rows: Vec<HashPrefixRow>,
    pub txpos_rows: Vec<txpos::TxBlockPosRow>,
    /// Outpoint table changes of the block (only with `Spent::Computed`)
    pub outpoint_rows: Option<OutPointRows>,
    pub header: IndexedHeader,
}

impl Batch {
    pub fn build(
        txnum_range: TxNumRange,
        blockhash: BlockHash,
        block: &BlockBytes,
        spent: &Spent,
    ) -> Result<Self, Error> {
        let first_txnum = txnum_range.first;
        let scripthash = scripthash::index(block, spent, first_txnum)?;
        let txpos = txpos::index(block, first_txnum)?;
        let txid = txid::index(block, first_txnum)?;

        // All must have the same number of transactions
        assert_eq!(txnum_range.next, scripthash.next_txnum);
        assert_eq!(txnum_range.next, txpos.next_txnum);
        assert_eq!(txnum_range.next, txid.next_txnum);

        let outpoint_rows = match spent {
            Spent::Rest(_) => None,
            Spent::Computed { rows, .. } => Some(rows.clone()),
        };
        Ok(Batch {
            scripthash_rows: scripthash.rows,
            txpos_rows: txpos.rows,
            txid_rows: txid.rows,
            outpoint_rows,
            header: IndexedHeader::new(txnum_range.next, blockhash, block),
        })
    }
}

#[cfg(test)]
mod tests {
    use hex_lit::hex;

    use super::*;

    #[test]
    fn test_serde_row() {
        let txnum = TxNum(0x12345678);
        let row = HashPrefixRow::new(Prefix([1, 2, 3, 4, 5, 6, 7, 8]), txnum);
        assert_eq!(row.txnum(), txnum);
        let data = row.key;
        assert_eq!(data, hex!("010203040506070812345678"));
        assert_eq!(HashPrefixRow::from_bytes(data), row);
    }

    #[test]
    fn test_map_txnum() {
        let txnum = [10, 20, 30, 40];

        assert_eq!(txnum.binary_search(&0), Err(0));
        assert_eq!(txnum.binary_search(&1), Err(0));
        assert_eq!(txnum.binary_search(&9), Err(0));
        assert_eq!(txnum.binary_search(&10), Ok(0));
        assert_eq!(txnum.binary_search(&11), Err(1));
        assert_eq!(txnum.binary_search(&19), Err(1));
        assert_eq!(txnum.binary_search(&20), Ok(1));
        assert_eq!(txnum.binary_search(&21), Err(2));
        assert_eq!(txnum.binary_search(&29), Err(2));
        assert_eq!(txnum.binary_search(&30), Ok(2));
        assert_eq!(txnum.binary_search(&31), Err(3));
        assert_eq!(txnum.binary_search(&39), Err(3));
        assert_eq!(txnum.binary_search(&40), Ok(3));
        assert_eq!(txnum.binary_search(&41), Err(4));
    }
}
