//! The store: branches, states and records over the log and its index.
//!
//! Every write is one commit: its frames go to the log in one call, and then `apply` changes what
//! is in memory. Opening the store runs the same `apply` over the commits its index hasn't seen.

use crate::codec::{pack, unpack, Reader, Writer};
use crate::error::{Result, StoreError};
use crate::field_index::{self, ChunkValues, FieldIndexKind, FieldValues};
use crate::index::{BlobRow, Index, Position, Row};
use crate::log::{Batch, Log, RecoveryReport};
use crate::subscriptions::{StoreEvent, SubscriptionConfig, SubscriptionHandle, SubscriptionId, SubscriptionManager};
use crate::tree::{get_entries, put_entries, Entry, List};
use crate::types::*;
use fs2::FileExt;
use lru::LruCache;
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

const MAGIC: &[u8; 4] = b"RST\0";
/// Versions 1 and 2 are the first chronicle's.
const VERSION: u8 = 5;
const MAIN: &str = "main";
/// Content up to this size stays in its record; more is stored as chunks.
const INLINE: usize = 2048;
/// A list version is saved at least this often, so reading one applies few operations.
const LIST_EVERY: u32 = 64;
const MAP_EVERY: u32 = 256;
const CACHE_BYTES: usize = 64 << 20;

pub(crate) mod frame {
    use crate::log::kind;
    pub const ITEM: u8 = kind(1);
    pub const CHUNK: u8 = kind(2);
    pub const RECORD: u8 = kind(3);
    pub const UPDATE: u8 = kind(4);
    pub const BRANCH: u8 = kind(5);
    pub const BLOB: u8 = kind(6);
    // 7 is COMMIT, the log's own.
    pub const STATE: u8 = kind(8);
    pub const FIELD: u8 = kind(9);
}

#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub path: PathBuf,
    /// Kept for callers of the first chronicle; the cache is bounded by bytes instead.
    pub blob_cache_size: usize,
    pub create_if_missing: bool,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self { path: PathBuf::from("./store"), blob_cache_size: 1000, create_if_missing: true }
    }
}

/// Sizes that only tests change, so that small stores go through what large ones do.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    pub segment_bytes: u64,
    /// Below this an open replays the log, which takes milliseconds; above it, closing writes an index.
    pub index_from: u64,
    pub flush_rows: usize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self { segment_bytes: 256 << 20, index_from: 4 << 20, flush_rows: 4000 }
    }
}

#[derive(Clone, Debug)]
pub struct AppendedBatch {
    pub record: Record,
    pub first_ordinal: usize,
}

#[derive(Clone, Debug, Default)]
pub struct CompactionSummary {
    pub total_operations: u64,
    pub compactable_operations: u64,
    pub total_bytes: u64,
    pub compactable_bytes: u64,
    pub states_needing_compaction: usize,
}

#[derive(Clone, Debug, Default)]
pub struct StateSelection {
    pub state_ids: Vec<String>,
    pub state_prefixes: Vec<String>,
}

impl StateSelection {
    pub fn matches(&self, id: &str) -> bool {
        self.state_ids.iter().any(|i| i == id) || self.state_prefixes.iter().any(|p| id.starts_with(p.as_str()))
    }
}

pub struct StateInfo {
    pub id: String,
    pub strategy: StateStrategy,
    pub item_count: Option<usize>,
}

/// A whole value: in its record, or as chunks.
#[derive(Clone, Debug)]
pub(crate) enum Whole {
    Inline(Arc<[u8]>),
    Chunks(Arc<[u64]>, u64),
}

#[derive(Clone, Debug)]
pub(crate) enum Val {
    None,
    List(List),
    /// With the number of top-level items if it is a JSON array.
    Whole(Whole, u64),
    Map(Arc<TreeState>),
}

/// A state as one record left it.
#[derive(Clone, Debug)]
pub(crate) struct Version {
    pub(crate) id: u64,
    pub(crate) val: Val,
    pub(crate) since: u32,
}

/// What an update did, in the caller's words, with the numbers it named.
#[derive(Clone, Copy, PartialEq, Debug)]
#[repr(u8)]
pub(crate) enum Said {
    Set,
    Append,
    AppendMany,
    Redact,
    Edit,
    Snapshot,
    TreeSet,
    TreeRemove,
    TreeBatch,
}

impl Said {
    fn from(b: u64) -> Result<Self> {
        use Said::*;
        [Set, Append, AppendMany, Redact, Edit, Snapshot, TreeSet, TreeRemove, TreeBatch].get(b as usize).copied().ok_or_else(|| StoreError::Corruption(format!("an update of kind {b}")))
    }
}

pub(crate) enum Act {
    Splice { at: u64, del: u64, items: Vec<Entry> },
    Whole(Whole, u64),
    Map(Vec<TreeOp>),
    Same,
}

pub(crate) struct Update {
    pub(crate) id: u64,
    pub(crate) branch: u64,
    pub(crate) seq: u64,
    pub(crate) time: i64,
    pub(crate) state: u32,
    /// The version this one changes; 0 to start from nothing.
    pub(crate) from: u64,
    /// The state's version before, which is `from` except where a write replaced everything.
    pub(crate) prev: u64,
    pub(crate) said: Said,
    pub(crate) a: u64,
    pub(crate) b: u64,
    pub(crate) act: Act,
}

pub(crate) struct Plain {
    pub(crate) id: u64,
    pub(crate) branch: u64,
    pub(crate) seq: u64,
    pub(crate) time: i64,
    pub(crate) kind: String,
    pub(crate) encoding: PayloadEncoding,
    pub(crate) caused_by: Vec<u64>,
    pub(crate) linked_to: Vec<u64>,
    pub(crate) payload: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct Head {
    pub(crate) id: u64,
    pub(crate) version: Option<Arc<Version>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct StateEntry {
    pub(crate) name: String,
    /// None for a state that was written without being registered.
    pub(crate) strategy: Option<StateStrategy>,
}

/// The small tables, all in memory; saved whole with the index.
#[derive(Serialize, Deserialize, Default)]
struct Catalog {
    branches: Vec<Branch>,
    next_branch: u64,
    current: u64,
    states: Vec<StateEntry>,
    kinds: Vec<String>,
    heads: Vec<(u64, Vec<(u32, u64)>)>,
    fields: Vec<(u64, u32, String, FieldIndexKind)>,
    records: u64,
    jumps: Vec<(u64, u32, u64, u64)>,
    /// Where the log holds content that a replay found damaged.
    damaged: Vec<u64>,
}

pub(crate) struct FieldEntry {
    kind: FieldIndexKind,
    found: Option<(u64, Arc<ChunkValues>)>,
}

pub(crate) struct Inner {
    pub(crate) log: Log,
    pub(crate) index: Index,
    pub(crate) last_id: u64,
    /// How many records there are; ids can have gaps.
    pub(crate) records: u64,
    pub(crate) commits: u64,
    pub(crate) branches: BTreeMap<u64, Branch>,
    pub(crate) by_name: HashMap<String, u64>,
    pub(crate) next_branch: u64,
    pub(crate) current: u64,
    pub(crate) states: Vec<StateEntry>,
    pub(crate) state_ids: HashMap<String, u32>,
    pub(crate) kinds: Vec<String>,
    pub(crate) kind_ids: HashMap<String, u32>,
    pub(crate) heads: HashMap<u64, HashMap<u32, Head>>,
    pub(crate) fields: HashMap<(u64, u32, String), FieldEntry>,
    /// Where a state's history on a branch doesn't go on from the update before it there: from
    /// which sequence, and with which version. Only imported stores have these, from old repairs.
    pub(crate) jumps: BTreeMap<(u64, u32, u64), u64>,
    /// A version an import has at hand for the update it is about to write.
    pub(crate) at_hand: Option<Arc<Version>>,
    pub(crate) leaf_values: HashMap<(u64, String, FieldIndexKind), Arc<FieldValues>>,
    pub(crate) cache: LruCache<u64, Arc<[u8]>>,
    pub(crate) cached: usize,
    /// Chunks written or read back since the store was opened: new values are put on these as they are.
    pub(crate) sound: HashSet<u64>,
    /// Those a replay found, which the index remembers.
    damaged: Vec<u64>,
    pub(crate) tuning: Tuning,
    /// Set if memory and log may disagree; every call after it fails.
    pub(crate) broken: Option<String>,
}

pub struct Store {
    config: StoreConfig,
    _lock: File,
    inner: Mutex<Inner>,
    subscriptions: SubscriptionManager,
    auto_snapshot: AtomicBool,
    recovery: Option<RecoveryReport>,
}

fn parse<T: serde::de::DeserializeOwned>(b: &[u8]) -> Result<T> {
    serde_json::from_slice(b).map_err(|e| StoreError::Deserialization(e.to_string()))
}

fn json(v: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| StoreError::Serialization(e.to_string()))
}

/// A tree's files, where the value says nothing else.
pub(crate) fn as_tree(v: &[u8]) -> Option<TreeState> {
    let files: TreeState = serde_json::from_slice(v).ok()?;
    let all: serde_json::Value = serde_json::from_slice(v).ok()?;
    (serde_json::to_value(&files).ok()? == all).then_some(files)
}

/// A JSON array's items as they are written, or None if it isn't an array.
pub(crate) fn array_items(b: &[u8]) -> Result<Option<Vec<&[u8]>>> {
    if b.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if b.iter().find(|c| !c.is_ascii_whitespace()) != Some(&b'[') {
        return Ok(None);
    }
    let items: Vec<&serde_json::value::RawValue> = parse_ref(b)?;
    Ok(Some(items.into_iter().map(|r| r.get().as_bytes()).collect()))
}

fn parse_ref<'a, T: Deserialize<'a>>(b: &'a [u8]) -> Result<T> {
    serde_json::from_slice(b).map_err(|e| StoreError::Deserialization(e.to_string()))
}

fn join<'a>(items: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = vec![b'['];
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(item);
    }
    out.push(b']');
    out
}

/// Content-defined chunk ends: the same text gives the same chunks wherever it sits.
fn chunk_ends(b: &[u8]) -> Vec<usize> {
    static GEAR: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let gear = GEAR.get_or_init(|| {
        let mut x = 0x9e37_79b9_u32;
        std::array::from_fn(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x
        })
    });
    let (min, max, mask) = (2048, 32768, 0x7ffc_0000_u32);
    let (mut out, mut start) = (Vec::new(), 0);
    while start < b.len() {
        let end = (start + max).min(b.len());
        let mut i = (start + min).min(b.len());
        let mut h = 0u32;
        while i < end {
            h = (h << 1).wrapping_add(gear[b[i] as usize]);
            i += 1;
            if h & mask == 0 {
                break;
            }
        }
        out.push(i);
        start = i;
    }
    out
}

pub(crate) fn put_whole(w: &mut Writer, v: &Whole) {
    match v {
        Whole::Inline(b) => {
            w.u(0);
            w.b(b);
        }
        Whole::Chunks(locs, len) => {
            w.u(1);
            w.u(*len);
            w.u(locs.len() as u64);
            for l in locs.iter() {
                w.u(*l);
            }
        }
    }
}

fn get_whole(r: &mut Reader) -> Result<Whole> {
    Ok(if r.u()? == 0 {
        Whole::Inline(r.b()?.into())
    } else {
        let len = r.u()?;
        let n = r.u()? as usize;
        let mut locs = Vec::with_capacity(n.min(1 << 20));
        for _ in 0..n {
            locs.push(r.u()?);
        }
        Whole::Chunks(locs.into(), len)
    })
}

impl Update {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        for v in [self.id, self.branch, self.seq] {
            w.u(v);
        }
        w.i(self.time);
        for v in [u64::from(self.state), self.from, self.prev, self.said as u64, self.a, self.b] {
            w.u(v);
        }
        match &self.act {
            Act::Splice { at, del, items } => {
                w.u(0);
                w.u(*at);
                w.u(*del);
                put_entries(&mut w, items);
            }
            Act::Whole(v, n) => {
                w.u(1);
                w.u(*n);
                put_whole(&mut w, v);
            }
            Act::Map(ops) => {
                w.u(2);
                w.raw(&pack(&serde_json::to_vec(ops).expect("tree operations are plain data")));
            }
            Act::Same => w.u(3),
        }
        w.0
    }

    fn decode(b: &[u8]) -> Result<Self> {
        let mut r = Reader(b);
        let (id, branch, seq, time) = (r.u()?, r.u()?, r.u()?, r.i()?);
        let (state, from, prev, said, a, b) = (r.u()? as u32, r.u()?, r.u()?, Said::from(r.u()?)?, r.u()?, r.u()?);
        let act = match r.u()? {
            0 => Act::Splice { at: r.u()?, del: r.u()?, items: get_entries(&mut r)? },
            1 => {
                let n = r.u()?;
                Act::Whole(get_whole(&mut r)?, n)
            }
            2 => Act::Map(parse(&unpack(r.0)?)?),
            3 => Act::Same,
            n => return Err(StoreError::Corruption(format!("an update of form {n}"))),
        };
        Ok(Update { id, branch, seq, time, state, from, prev, said, a, b, act })
    }
}

impl Plain {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        for v in [self.id, self.branch, self.seq] {
            w.u(v);
        }
        w.i(self.time);
        w.s(&self.kind);
        w.u(self.encoding as u64);
        for ids in [&self.caused_by, &self.linked_to] {
            w.u(ids.len() as u64);
            for id in ids {
                w.u(*id);
            }
        }
        w.raw(&pack(&self.payload));
        w.0
    }
    fn decode(b: &[u8]) -> Result<Self> {
        let mut r = Reader(b);
        let (id, branch, seq, time, kind) = (r.u()?, r.u()?, r.u()?, r.i()?, r.s()?);
        let encoding = match r.u()? {
            0 => PayloadEncoding::Json,
            1 => PayloadEncoding::MessagePack,
            _ => PayloadEncoding::Raw,
        };
        let mut ids = || -> Result<Vec<u64>> {
            let n = r.u()?;
            (0..n).map(|_| r.u()).collect()
        };
        let (caused_by, linked_to) = (ids()?, ids()?);
        Ok(Plain { id, branch, seq, time, kind, encoding, caused_by, linked_to, payload: unpack(r.0)? })
    }
    fn into_record(self) -> Record {
        let ids = |v: Vec<u64>| v.into_iter().map(RecordId).collect();
        Record {
            id: RecordId(self.id),
            sequence: Sequence(self.seq),
            branch: BranchId(self.branch),
            timestamp: Timestamp(self.time),
            record_type: self.kind,
            payload: self.payload,
            encoding: self.encoding,
            caused_by: ids(self.caused_by),
            linked_to: ids(self.linked_to),
        }
    }
}

impl Inner {
    fn new(log: Log, index: Index, tuning: Tuning) -> Self {
        let main = Branch { id: BranchId(1), name: MAIN.into(), head: Sequence(0), parent: None, branch_point: None, created: Timestamp::now() };
        Inner {
            log,
            index,
            last_id: 0,
            records: 0,
            commits: 0,
            branches: BTreeMap::from([(1, main)]),
            by_name: HashMap::from([(MAIN.to_string(), 1)]),
            next_branch: 2,
            current: 1,
            states: Vec::new(),
            state_ids: HashMap::new(),
            kinds: vec!["state_update".into()],
            kind_ids: HashMap::from([("state_update".to_string(), 0)]),
            heads: HashMap::new(),
            fields: HashMap::new(),
            jumps: BTreeMap::new(),
            at_hand: None,
            leaf_values: HashMap::new(),
            cache: LruCache::unbounded(),
            cached: 0,
            sound: HashSet::new(),
            damaged: Vec::new(),
            tuning,
            broken: None,
        }
    }

    fn catalog(&self) -> Result<Vec<u8>> {
        let c = Catalog {
            branches: self.branches.values().cloned().collect(),
            next_branch: self.next_branch,
            current: self.current,
            states: self.states.clone(),
            kinds: self.kinds.clone(),
            heads: self.heads.iter().map(|(b, hs)| (*b, hs.iter().map(|(s, h)| (*s, h.id)).collect())).collect(),
            fields: self.fields.iter().map(|((b, s, p), f)| (*b, *s, p.clone(), f.kind)).collect(),
            records: self.records,
            jumps: self.jumps.iter().map(|((b, s, q), id)| (*b, *s, *q, *id)).collect(),
            damaged: self.damaged.clone(),
        };
        Ok(rmp_serde::to_vec(&c)?)
    }

    fn restore(&mut self, p: Position) -> Result<()> {
        let c: Catalog = rmp_serde::from_slice(&p.catalog)?;
        self.records = c.records;
        self.damaged = c.damaged;
        self.jumps = c.jumps.into_iter().map(|(b, s, q, id)| ((b, s, q), id)).collect();
        (self.last_id, self.commits, self.next_branch, self.current) = (p.last_id, p.commits, c.next_branch, c.current);
        self.by_name = c.branches.iter().map(|b| (b.name.clone(), b.id.0)).collect();
        self.branches = c.branches.into_iter().map(|b| (b.id.0, b)).collect();
        self.state_ids = c.states.iter().enumerate().map(|(i, s)| (s.name.clone(), i as u32)).collect();
        self.states = c.states;
        self.kind_ids = c.kinds.iter().enumerate().map(|(i, s)| (s.clone(), i as u32)).collect();
        self.kinds = c.kinds;
        self.heads = c.heads.into_iter().map(|(b, hs)| (b, hs.into_iter().map(|(s, id)| (s, Head { id, version: None })).collect())).collect();
        self.fields = c.fields.into_iter().map(|(b, s, p, kind)| ((b, s, p), FieldEntry { kind, found: None })).collect();
        Ok(())
    }

    // ---- content

    fn remember(&mut self, key: u64, b: Arc<[u8]>) {
        self.cached += b.len() + 64;
        if let Some(old) = self.cache.put(key, b) {
            self.cached -= old.len() + 64;
        }
        while self.cached > CACHE_BYTES && self.cache.len() > 1 {
            let (_, old) = self.cache.pop_lru().expect("more than one");
            self.cached -= old.len() + 64;
        }
    }

    fn content(&mut self, loc: u64, kind: u8, skip: usize) -> Result<Vec<u8>> {
        let (found, b) = self.log.read(loc).inspect_err(|_| {
            self.sound.remove(&loc);
        })?;
        if found != kind || b.len() < skip {
            return Err(StoreError::Corruption("the index points at the wrong log record. Delete index.db, and the next open rebuilds it from the log".into()));
        }
        unpack(&b[skip..])
    }

    fn item(&mut self, e: Entry) -> Result<Arc<[u8]>> {
        if let Some(b) = self.cache.get(&e.loc) {
            return Ok(Arc::clone(b));
        }
        let b: Arc<[u8]> = self.content(e.loc, frame::ITEM, 0)?.into();
        self.remember(e.loc, Arc::clone(&b));
        Ok(b)
    }

    pub(crate) fn whole(&mut self, key: u64, v: &Whole) -> Result<Arc<[u8]>> {
        match v {
            Whole::Inline(b) => Ok(Arc::clone(b)),
            Whole::Chunks(locs, len) => {
                let key = key | 1 << 63;
                if let Some(b) = self.cache.get(&key) {
                    return Ok(Arc::clone(b));
                }
                let mut out = Vec::with_capacity(*len as usize);
                for l in locs.iter() {
                    out.extend(self.content(*l, frame::CHUNK, 32)?);
                }
                if out.len() as u64 != *len {
                    return Err(StoreError::Corruption("a value's chunks don't add up to its length".into()));
                }
                let b: Arc<[u8]> = out.into();
                self.remember(key, Arc::clone(&b));
                Ok(b)
            }
        }
    }

    /// Whether a chunk or an item still reads back as this. A damaged one must not carry anything new.
    fn is_sound(&mut self, loc: u64, kind: u8, piece: &[u8]) -> bool {
        let skip = if kind == frame::CHUNK { 32 } else { 0 };
        let sound = self.sound.contains(&loc) || self.content(loc, kind, skip).is_ok_and(|b| b == piece);
        if sound {
            self.sound.insert(loc);
        }
        sound
    }

    /// The value as chunks, writing the ones the store doesn't have. `ready` holds chunks a caller compressed beforehand.
    pub(crate) fn store_whole(&mut self, b: &mut Batch, made: &mut HashMap<[u8; 32], u64>, v: &[u8], single: bool, ready: &HashMap<[u8; 32], Vec<u8>>) -> Result<Whole> {
        if v.len() <= INLINE {
            return Ok(Whole::Inline(v.into()));
        }
        let ends = if single { vec![v.len()] } else { chunk_ends(v) };
        let mut locs = Vec::with_capacity(ends.len());
        let mut start = 0;
        for end in ends {
            let piece = &v[start..end];
            start = end;
            let h = *blake3::hash(piece).as_bytes();
            let loc = match made.get(&h).copied() {
                Some(l) => l,
                None => match self.index.chunk(&h)?.filter(|l| self.is_sound(*l, frame::CHUNK, piece)) {
                    Some(l) => l,
                    None => {
                        let mut p = h.to_vec();
                        match ready.get(&h) {
                            Some(z) => p.extend_from_slice(z),
                            None => p.extend(pack(piece)),
                        }
                        let l = b.add(frame::CHUNK, &p);
                        made.insert(h, l);
                        self.sound.insert(l);
                        l
                    }
                },
            };
            locs.push(loc);
        }
        Ok(Whole::Chunks(locs.into(), v.len() as u64))
    }

    fn blob(&mut self, hash: &Hash) -> Result<Option<Blob>> {
        let Some(row) = self.index.blob(&hash.0)? else { return Ok(None) };
        let (kind, b) = self.log.read(row.loc)?;
        if kind != frame::BLOB || b.get(..32) != Some(&hash.0[..]) {
            return Err(StoreError::Corruption(format!("the index points blob {hash} at another record. Delete index.db, and the next open rebuilds it from the log")));
        }
        let mut r = Reader(&b[32..]);
        let (content_type, _) = (r.s()?, r.u()?);
        let whole = get_whole(&mut r)?;
        let content = self.whole(row.loc | 1 << 62, &whole)?.to_vec();
        Ok(Some(Blob { hash: *hash, content, content_type }))
    }

    /// Whether the store has these bytes and can read them; if not, storing them again mends it.
    fn holds_blob(&mut self, hash: &Hash, content: &[u8]) -> Result<bool> {
        Ok(self.index.blob(&hash.0)?.is_some() && self.blob(hash).is_ok_and(|b| b.is_some_and(|b| b.content == content)))
    }

    // ---- applying what the log says

    fn apply(&mut self, kind: u8, loc: u64, p: &[u8]) -> Result<()> {
        match kind {
            frame::ITEM => {}
            frame::CHUNK => {
                let h: [u8; 32] = p.get(..32).and_then(|h| h.try_into().ok()).ok_or_else(|| StoreError::Corruption("a chunk without its hash".into()))?;
                self.index.pending.chunks.insert(h, loc);
            }
            frame::RECORD => {
                let r = Plain::decode(p)?;
                let kind = self.kind_id(&r.kind);
                self.index.pending.links.extend(r.caused_by.iter().map(|to| (*to, r.id, 0)));
                self.index.pending.links.extend(r.linked_to.iter().map(|to| (*to, r.id, 1)));
                self.took(r.id, Row { branch: r.branch, seq: r.seq, kind, state: 0, loc, prev: 0 })?;
            }
            frame::UPDATE => {
                let u = Update::decode(p)?;
                self.took(u.id, Row { branch: u.branch, seq: u.seq, kind: 0, state: u.state, loc, prev: u.from })?;
                self.index.note(64);
                let (branch, state, id) = (u.branch, u.state, u.id);
                if self.heads.get(&branch).and_then(|h| h.get(&state)).is_some_and(|h| h.id != u.prev) {
                    self.jumps.insert((branch, state, u.seq), u.prev);
                }
                let before = if u.from == 0 { Arc::new(Version { id: 0, val: Val::None, since: 0 }) } else { self.take_version(branch, state, u.from)? };
                let after = self.step(before, u, true)?;
                self.heads.entry(branch).or_default().insert(state, Head { id, version: Some(after) });
            }
            frame::BRANCH => self.apply_branch(p)?,
            frame::BLOB => {
                let h: [u8; 32] = p.get(..32).and_then(|h| h.try_into().ok()).ok_or_else(|| StoreError::Corruption("a blob without its hash".into()))?;
                let mut r = Reader(&p[32..]);
                let (kind, len) = (r.s()?, r.u()?);
                // One stored again takes the place of one that couldn't be read.
                if self.index.blob(&h)?.is_none() {
                    self.index.blob_count += 1;
                    self.index.blob_bytes += len;
                }
                self.index.pending.blobs.insert(h, BlobRow { kind, len, loc });
            }
            frame::STATE => {
                let (id, entry): (u32, StateEntry) = rmp_serde::from_slice(p)?;
                self.state_ids.insert(entry.name.clone(), id);
                match self.states.get_mut(id as usize) {
                    Some(s) => *s = entry,
                    None => self.states.push(entry),
                }
            }
            frame::FIELD => {
                let (branch, state, pointer, kind): (u64, u32, String, FieldIndexKind) = rmp_serde::from_slice(p)?;
                self.fields.insert((branch, state, pointer), FieldEntry { kind, found: None });
            }
            n => return Err(StoreError::InvalidFormat(format!("a log record of kind {n}, which a newer chronicle may have written"))),
        }
        Ok(())
    }

    fn took(&mut self, id: u64, row: Row) -> Result<()> {
        self.last_id = self.last_id.max(id);
        self.records += 1;
        if let Some(b) = self.branches.get_mut(&row.branch) {
            b.head = Sequence(row.seq);
        }
        self.index.pending.rows.insert(id, row);
        Ok(())
    }

    fn apply_branch(&mut self, p: &[u8]) -> Result<()> {
        match rmp_serde::from_slice::<BranchChange>(p)? {
            BranchChange::Made(b, heads) => {
                self.next_branch = self.next_branch.max(b.id.0 + 1);
                let parents = b.parent.and_then(|p| self.heads.get(&p.0));
                if let Some(had) = self.heads.get(&b.id.0) {
                    for (s, id) in &heads {
                        if had.get(s).is_some_and(|h| h.id != *id) {
                            self.jumps.insert((b.id.0, *s, b.head.0 + 1), *id);
                        }
                    }
                }
                // A head the parent still has comes with its loaded version.
                let heads = heads.into_iter().map(|(s, id)| (s, parents.and_then(|h| h.get(&s)).filter(|h| h.id == id).cloned().unwrap_or(Head { id, version: None }))).collect();
                self.heads.insert(b.id.0, heads);
                self.by_name.insert(b.name.clone(), b.id.0);
                self.branches.insert(b.id.0, b);
            }
            BranchChange::Gone(id) => {
                // Its records stay in the log under its number, which no other branch may have.
                self.next_branch = self.next_branch.max(id + 1);
                if let Some(b) = self.branches.remove(&id) {
                    self.by_name.remove(&b.name);
                }
                self.heads.remove(&id);
                self.fields.retain(|k, _| k.0 != id);
            }
            BranchChange::Current(id) => self.current = id,
        }
        Ok(())
    }

    fn kind_id(&mut self, name: &str) -> u32 {
        if let Some(k) = self.kind_ids.get(name) {
            return *k;
        }
        let k = self.kinds.len() as u32;
        self.kinds.push(name.into());
        self.kind_ids.insert(name.into(), k);
        k
    }

    /// A version to build on. A branch's own head is taken out of it, so that changing it copies nothing.
    pub(crate) fn take_version(&mut self, branch: u64, state: u32, id: u64) -> Result<Arc<Version>> {
        if self.at_hand.as_ref().is_some_and(|v| v.id == id) {
            return Ok(self.at_hand.take().expect("looked at just before"));
        }
        if let Some(h) = self.heads.get_mut(&branch).and_then(|h| h.get_mut(&state)) {
            if h.id == id {
                if let Some(v) = h.version.take() {
                    return Ok(v);
                }
            }
        }
        self.load_version(id)
    }

    fn load_version(&mut self, id: u64) -> Result<Arc<Version>> {
        let mut updates = Vec::new();
        let mut at = id;
        let mut v = Version { id: 0, val: Val::None, since: 0 };
        while at != 0 {
            match self.index.checkpoint(at)? {
                Some(Ok(list)) => {
                    v = Version { id: at, val: Val::List(list), since: 0 };
                    break;
                }
                Some(Err(map)) => {
                    v = Version { id: at, val: Val::Map(Arc::new(parse(&map)?)), since: 0 };
                    break;
                }
                None => {}
            }
            let u = self.update(at)?;
            at = u.from;
            let whole = matches!(u.act, Act::Whole(..));
            updates.push(u);
            if whole {
                break;
            }
        }
        let mut v = Arc::new(v);
        for u in updates.into_iter().rev() {
            v = self.step(v, u, false)?;
        }
        Ok(v)
    }

    fn update(&self, id: u64) -> Result<Update> {
        let row = self.index.row(id)?.ok_or_else(|| StoreError::Corruption(format!("no record {id}, which a version is built on")))?;
        let (kind, b) = self.log.read(row.loc)?;
        if kind != frame::UPDATE {
            return Err(StoreError::Corruption(format!("record {id} isn't a state update")));
        }
        let u = Update::decode(&b)?;
        if (u.id, u.branch, u.seq, u.state) != (id, row.branch, row.seq, row.state) {
            return Err(StoreError::Corruption(format!("the index has record {} of sequence {} for {id} of {}. Delete index.db, and the next open rebuilds it from the log", u.id, u.seq, row.seq)));
        }
        Ok(u)
    }

    /// One update on a version. Only a write may make tree nodes, and it saves a checkpoint
    /// whenever it does, so a read never needs to.
    fn step(&mut self, v: Arc<Version>, u: Update, writing: bool) -> Result<Arc<Version>> {
        let id = u.id;
        let since = v.since + 1;
        Ok(match u.act {
            Act::Whole(w, n) => Arc::new(Version { id, val: Val::Whole(w, n), since: 0 }),
            Act::Same => {
                let mut v = v;
                let m = Arc::make_mut(&mut v);
                (m.id, m.since) = (id, since);
                self.save_if_due(m, writing, false);
                v
            }
            Act::Splice { at, del, items } => {
                let mut v = v;
                let m = Arc::make_mut(&mut v);
                if !matches!(m.val, Val::List(_)) {
                    m.val = Val::List(List::default());
                }
                let Val::List(list) = &mut m.val else { unreachable!("set just above") };
                let builds = list.needs_nodes(at, del, items.len());
                if builds && !writing {
                    return Err(StoreError::Corruption(format!("version {id} of a list has no checkpoint. Delete index.db, and the next open rebuilds it from the log")));
                }
                list.splice(&mut self.index, at, del, &items)?;
                (m.id, m.since) = (id, since);
                self.save_if_due(m, writing, builds);
                v
            }
            Act::Map(ops) => {
                let mut v = v;
                let m = Arc::make_mut(&mut v);
                if !matches!(m.val, Val::Map(_)) {
                    m.val = Val::Map(Arc::default());
                }
                let Val::Map(map) = &mut m.val else { unreachable!("set just above") };
                let map = Arc::make_mut(map);
                for op in ops {
                    match op {
                        TreeOp::Set { path, entry } => {
                            map.insert(path, entry);
                        }
                        TreeOp::Remove { path } => {
                            map.remove(&path);
                        }
                    }
                }
                (m.id, m.since) = (id, since);
                self.save_if_due(m, writing, false);
                v
            }
        })
    }

    fn save_if_due(&mut self, v: &mut Version, writing: bool, built: bool) {
        if !writing {
            return;
        }
        match &v.val {
            Val::List(l) if built || v.since >= LIST_EVERY => self.index.put_checkpoint(v.id, Ok(l)),
            Val::Map(m) if v.since >= MAP_EVERY => self.index.put_checkpoint(v.id, Err(serde_json::to_vec(&**m).expect("a tree is plain data"))),
            _ => return,
        }
        v.since = 0;
    }

    // ---- writing

    fn usable(&self) -> Result<()> {
        match &self.broken {
            Some(why) => Err(StoreError::Corruption(format!("an earlier write was recorded but couldn't be followed up: {why}. Open the store again"))),
            None => Ok(()),
        }
    }

    /// Writes the batch and applies it; the caller has checked everything it could.
    pub(crate) fn commit(&mut self, mut b: Batch, last_id: u64) -> Result<()> {
        if b.frames == 0 {
            return Ok(());
        }
        let base = (self.log.segment() as u64) << 32 | self.log.off;
        self.log.commit(&mut b, last_id)?;
        self.commits += 1;
        let mut i = 0;
        while i < b.buf.len() {
            let n = u32::from_le_bytes(b.buf[i..i + 4].try_into().expect("four bytes")) as usize;
            let (from, to) = (i + crate::log::FRAME, i + crate::log::FRAME + n);
            if let Err(e) = self.apply(b.buf[i + 8], base + i as u64, &b.buf[from..to]) {
                self.broken = Some(e.to_string());
                return Err(e);
            }
            i = to;
        }
        if self.due() {
            // The write stands whether or not this succeeds; the rows wait for the next one.
            if let Err(error) = self.flush() {
                tracing::warn!(%error, "writing the index failed; the log has everything");
            }
        }
        Ok(())
    }

    fn due(&self) -> bool {
        self.index.due(self.tuning.flush_rows) && (self.index.exists() || self.log.size() >= self.tuning.index_from)
    }

    fn flush(&mut self) -> Result<()> {
        self.log.sync()?;
        let at = Position { segment: self.log.segment(), off: self.log.off, last_id: self.last_id, commits: self.commits, chain: self.log.chain, catalog: self.catalog()? };
        self.index.flush(&at)
    }

    fn branch(&self, id: BranchId) -> Result<&Branch> {
        self.branches.get(&id.0).ok_or_else(|| StoreError::BranchNotFound(format!("branch id {} (deleted?)", id.0)))
    }

    fn named(&self, name: &str) -> Result<&Branch> {
        self.by_name.get(name).and_then(|id| self.branches.get(id)).ok_or_else(|| StoreError::BranchNotFound(name.into()))
    }

    fn version(&mut self, branch: BranchId, state: &str) -> Result<Option<Arc<Version>>> {
        self.usable()?;
        self.branch(branch)?;
        let Some(&s) = self.state_ids.get(state) else { return Ok(None) };
        let Some(h) = self.heads.get(&branch.0).and_then(|h| h.get(&s)) else { return Ok(None) };
        if let Some(v) = &h.version {
            return Ok(Some(Arc::clone(v)));
        }
        let id = h.id;
        let v = self.load_version(id)?;
        if let Some(h) = self.heads.get_mut(&branch.0).and_then(|h| h.get_mut(&s)) {
            h.version = Some(Arc::clone(&v));
        }
        Ok(Some(v))
    }

    /// The version a state had when its branch stood at a sequence.
    fn version_at(&self, branch: u64, state: u32, at: u64) -> Result<Option<u64>> {
        let Some(h) = self.heads.get(&branch).and_then(|h| h.get(&state)) else { return Ok(None) };
        let mut id = h.id;
        loop {
            // From the log, not the index: a branch may be built on the answer for good.
            let row = self.update(id)?;
            if row.seq <= at {
                return Ok(Some(id));
            }
            let jump = self.jumps.range((row.branch, state, 0)..=(row.branch, state, row.seq)).next_back().map(|(k, to)| (k.2, *to));
            if let Some(found) = self.index.update_at(row.branch, state, at, id)? {
                let since = jump.map_or(0, |j| j.0);
                if since == 0 || self.index.row(found)?.is_some_and(|r| r.seq >= since) {
                    // The log has to say so too: the next version is a later one, and came from this.
                    let was = self.update(found)?;
                    let next = self.index.update_after(row.branch, state, was.seq)?.map(|n| self.update(n)).transpose()?;
                    if was.seq > at || !next.is_some_and(|n| n.seq > at && n.prev == found) {
                        return Err(StoreError::Corruption(format!("the index has record {found} for a state at sequence {at}, and the log doesn't. Delete index.db, and the next open rebuilds it from the log")));
                    }
                    return Ok(Some(found));
                }
            }
            if let Some((_, to)) = jump {
                if to == 0 {
                    return Ok(None);
                }
                id = to;
                continue;
            }
            // Everything on this branch is later: go on with what its first update changed.
            let first = self.index.first_update(row.branch, state)?.ok_or_else(|| StoreError::Corruption(format!("no first update on branch {}", row.branch)))?;
            id = self.update(first)?.prev;
            if id == 0 {
                return Ok(None);
            }
        }
    }

    fn bytes(&mut self, v: &Version) -> Result<Vec<u8>> {
        match &v.val {
            Val::None => Ok(b"[]".to_vec()),
            Val::Whole(w, _) => Ok(self.whole(v.id, w)?.to_vec()),
            Val::Map(m) => json(&**m),
            Val::List(l) => Ok(join(self.items(l, 0, l.len())?.iter().map(|b| &b[..]))),
        }
    }

    fn items(&mut self, l: &List, from: u64, to: u64) -> Result<Vec<Arc<[u8]>>> {
        let mut at = Vec::with_capacity(to.min(l.len()).saturating_sub(from) as usize);
        l.each(&mut self.index, from, to, &mut |_, e| {
            at.push(e);
            Ok(())
        })?;
        at.into_iter().map(|e| self.item(e)).collect()
    }

    pub(crate) fn count(v: &Version) -> usize {
        match &v.val {
            Val::None => 0,
            Val::List(l) => l.len() as usize,
            Val::Whole(_, n) => *n as usize,
            Val::Map(m) => m.len(),
        }
    }

    pub(crate) fn add_item(b: &mut Batch, item: &[u8]) -> Entry {
        Entry { loc: b.add(frame::ITEM, &pack(item)), len: item.len() as u32, hash: xxh3_64(item) }
    }

    /// Records one state operation. `make` gets the id and sequence the record will have.
    fn change(&mut self, branch: BranchId, state: &str, make: impl FnOnce(u64, u64) -> Result<StateOperation>) -> Result<(Record, StateOperation, String, usize)> {
        self.usable()?;
        let br = self.branch(branch)?;
        let (seq, name) = (br.head.0 + 1, br.name.clone());
        let id = self.last_id + 1;
        let op = make(id, seq)?;
        if op.contains_empty_batch() {
            return Err(StoreError::InvalidOperation("AppendMany needs at least one item: an empty batch would be a record that appends nothing".into()));
        }
        let new: &[Vec<u8>] = match &op {
            StateOperation::Append(i) | StateOperation::Edit { new_value: i, .. } => std::slice::from_ref(i),
            StateOperation::AppendMany(is) => is,
            _ => &[],
        };
        for i in new {
            // One item that isn't JSON would make the whole list unreadable.
            serde_json::from_slice::<serde_json::Value>(i).map_err(|e| StoreError::InvalidOperation(format!("an item for state '{state}' isn't JSON: {e}")))?;
        }
        let cur = self.version(branch, state)?;
        let known = self.state_ids.get(state).copied();
        let strategy = known.and_then(|s| self.states[s as usize].strategy.clone());
        let had = cur.as_ref().map_or(0, |v| Self::count(v));
        let prev = cur.as_ref().map_or(0, |v| v.id);
        let mut b = self.log.batch()?;
        let s = known.unwrap_or(self.states.len() as u32);
        if known.is_none() {
            b.add(frame::STATE, &rmp_serde::to_vec(&(s, StateEntry { name: state.into(), strategy: None }))?);
        }
        let none = Val::None;
        let val = cur.as_ref().map_or(&none, |v| &v.val);
        let is_list = matches!(strategy, Some(StateStrategy::AppendLog { .. }));
        if matches!(op, StateOperation::TreeSet { .. } | StateOperation::TreeRemove { .. } | StateOperation::TreeBatch { .. }) && !matches!(strategy, Some(StateStrategy::Tree { .. })) {
            return Err(StoreError::InvalidOperation(format!("Tree operations require Tree strategy, state '{state}' uses {strategy:?}")));
        }
        if let StateOperation::Edit { index, .. } = &op {
            if *index >= had {
                return Err(StoreError::InvalidOperation(format!("Edit index {index} out of bounds (len={had})")));
            }
        }
        // A list operation on a value that isn't kept as a list yet turns it into one.
        let mut from = prev;
        let mut turned: Option<Vec<Entry>> = None;
        if matches!(op, StateOperation::Append(_) | StateOperation::AppendMany(_) | StateOperation::Redact { .. } | StateOperation::Edit { .. }) {
            match val {
                Val::None | Val::List(_) => {}
                Val::Map(_) => return Err(StoreError::Deserialization("state is not a JSON array".into())),
                Val::Whole(w, _) => {
                    let held = self.whole(prev, w)?;
                    let items = array_items(&held)?.ok_or_else(|| StoreError::Deserialization("state is not a JSON array".into()))?;
                    turned = Some(items.into_iter().map(|i| Self::add_item(&mut b, i)).collect());
                    from = 0;
                }
            }
        }
        // Nor does an operation on a file of a tree that isn't kept as one lose the others.
        let mut inherited: Vec<TreeOp> = Vec::new();
        if matches!(op, StateOperation::TreeSet { .. } | StateOperation::TreeRemove { .. } | StateOperation::TreeBatch { .. }) {
            inherited = self.files_of(prev, val)?;
            if !matches!(val, Val::Map(_)) {
                from = 0;
            }
        }
        let mut with = |ops: Vec<TreeOp>| Act::Map(inherited.drain(..).chain(ops).collect());
        let mut splice = |b: &mut Batch, at: usize, del: usize, new: &[&[u8]]| {
            let new: Vec<Entry> = new.iter().map(|i| Self::add_item(b, i)).collect();
            match turned.take() {
                None => Act::Splice { at: at as u64, del: del as u64, items: new },
                Some(mut all) => {
                    all.splice(at..at + del, new);
                    Act::Splice { at: 0, del: 0, items: all }
                }
            }
        };
        let mut made = HashMap::new();
        let (said, a, z, act) = match &op {
            StateOperation::Append(i) => (Said::Append, 0, 0, splice(&mut b, had, 0, &[i])),
            StateOperation::AppendMany(is) => (Said::AppendMany, is.len(), 0, splice(&mut b, had, 0, &is.iter().map(|i| &i[..]).collect::<Vec<_>>())),
            StateOperation::Edit { index, new_value } => (Said::Edit, *index, 0, splice(&mut b, *index, 1, &[new_value])),
            StateOperation::Redact { start, end } => {
                let (f, t) = ((*start).min(had), (*end).min(had));
                (Said::Redact, *start, *end, splice(&mut b, f, t.saturating_sub(f), &[]))
            }
            StateOperation::TreeSet { path, entry } => (Said::TreeSet, 0, 0, with(vec![TreeOp::Set { path: path.clone(), entry: entry.clone() }])),
            StateOperation::TreeRemove { path } => (Said::TreeRemove, 0, 0, with(vec![TreeOp::Remove { path: path.clone() }])),
            StateOperation::TreeBatch { ops } => (Said::TreeBatch, ops.len(), 0, with(ops.clone())),
            StateOperation::Set(v) | StateOperation::Snapshot(v) | StateOperation::Delta { new_value: v, .. } => {
                let said = if matches!(op, StateOperation::Snapshot(_)) { Said::Snapshot } else { Said::Set };
                let act = if is_list && array_items(v)?.is_some() {
                    let items = array_items(v)?.expect("checked just before");
                    let (act, start) = self.replace_list(&mut b, val, &items)?;
                    if start {
                        from = 0;
                    }
                    act
                } else if let (Some(StateStrategy::Tree { .. }), Some(new)) = (&strategy, as_tree(v)) {
                    let empty = TreeState::new();
                    let old = if let Val::Map(m) = val { &**m } else { &empty };
                    if !matches!(val, Val::Map(_)) {
                        from = 0;
                    }
                    let gone = old.keys().filter(|k| !new.contains_key(*k)).map(|k| TreeOp::Remove { path: k.clone() });
                    let set = new.iter().filter(|(k, e)| old.get(*k) != Some(e)).map(|(k, e)| TreeOp::Set { path: k.clone(), entry: e.clone() });
                    Act::Map(gone.chain(set).collect())
                } else {
                    from = 0;
                    let n = array_items(v).ok().flatten().map_or(0, |i| i.len());
                    Act::Whole(self.store_whole(&mut b, &mut made, v, false, &HashMap::new())?, n as u64)
                };
                (said, 0, 0, act)
            }
            StateOperation::DeltaSnapshot(_) | StateOperation::TreeDeltaSnapshot(_) => return Err(StoreError::InvalidOperation("the store keeps no delta snapshots".into())),
            StateOperation::Field { .. } => return Err(StoreError::InvalidOperation("operations on a struct's fields aren't supported".into())),
        };
        let time = Timestamp::now();
        b.add(frame::UPDATE, &Update { id, branch: branch.0, seq, time: time.0, state: s, from, prev, said, a: a as u64, b: z as u64, act }.encode());
        drop(cur);
        self.commit(b, id)?;
        let update = StateUpdateRecord {
            record_id: RecordId(0),
            global_sequence: Sequence(seq),
            state_id: state.into(),
            prev_update_offset: (prev != 0).then_some(prev),
            operation: op,
            timestamp: time,
        };
        let (payload, encoding) = update.encode()?;
        let record = Record { id: RecordId(id), sequence: Sequence(seq), branch, timestamp: time, record_type: "state_update".into(), payload, encoding, caused_by: vec![], linked_to: vec![] };
        Ok((record, update.operation, name, had))
    }

    /// The files of a value that a tree operation starts from, where it isn't kept as a tree yet.
    pub(crate) fn files_of(&mut self, id: u64, val: &Val) -> Result<Vec<TreeOp>> {
        let held = match val {
            Val::None | Val::Map(_) => return Ok(Vec::new()),
            Val::List(_) => return Err(StoreError::Deserialization("state is not a tree".into())),
            Val::Whole(w, _) => self.whole(id, w)?,
        };
        Ok(parse::<TreeState>(&held)?.into_iter().map(|(path, entry)| TreeOp::Set { path, entry }).collect())
    }

    /// Replaces a list with another, storing only what lies between their common start and end.
    /// The flag says that the new list starts from nothing.
    fn replace_list(&mut self, b: &mut Batch, val: &Val, items: &[&[u8]]) -> Result<(Act, bool)> {
        let Val::List(old) = val else {
            return Ok((Act::Splice { at: 0, del: 0, items: items.iter().map(|i| Self::add_item(b, i)).collect() }, true));
        };
        let mut had = Vec::with_capacity(old.len() as usize);
        old.each(&mut self.index, 0, old.len(), &mut |_, e| {
            had.push(e);
            Ok(())
        })?;
        let mut same = |e: &Entry, i: &[u8]| e.len as usize == i.len() && e.hash == xxh3_64(i) && self.is_sound(e.loc, frame::ITEM, i);
        let start = had.iter().zip(items).take_while(|(e, i)| same(e, i)).count();
        let end = had[start..].iter().rev().zip(items[start..].iter().rev()).take_while(|(e, i)| same(e, i)).count();
        let new = items[start..items.len() - end].iter().map(|i| Self::add_item(b, i)).collect();
        Ok((Act::Splice { at: start as u64, del: (had.len() - start - end) as u64, items: new }, false))
    }

    fn record(&mut self, id: u64) -> Result<Option<Record>> {
        let Some(row) = self.index.row(id)? else { return Ok(None) };
        if row.kind != 0 {
            let (_, b) = self.log.read(row.loc)?;
            let r = Plain::decode(&b)?;
            return if r.id == id { Ok(Some(r.into_record())) } else { Err(StoreError::Corruption(format!("the index has record {} for {id}. Delete index.db, and the next open rebuilds it from the log", r.id))) };
        }
        let u = self.update(id)?;
        let last = |s: &mut Self, n: usize| -> Result<Vec<Vec<u8>>> {
            let Act::Splice { items, .. } = &u.act else { return Err(StoreError::Corruption(format!("record {id} says one thing and does another"))) };
            items[items.len().saturating_sub(n)..].iter().map(|e| Ok(s.item(*e)?.to_vec())).collect()
        };
        let operation = match (u.said, &u.act) {
            (Said::Append, _) => StateOperation::Append(last(self, 1)?.pop().unwrap_or_default()),
            (Said::AppendMany, _) => StateOperation::AppendMany(last(self, u.a as usize)?),
            (Said::Redact, _) => StateOperation::Redact { start: u.a as usize, end: u.b as usize },
            (Said::Edit, Act::Splice { items, .. }) => {
                let e = if u.from == 0 { items.get(u.a as usize) } else { items.first() };
                let e = *e.ok_or_else(|| StoreError::Corruption(format!("record {id} is an edit without its item")))?;
                StateOperation::Edit { index: u.a as usize, new_value: self.item(e)?.to_vec() }
            }
            (Said::TreeSet | Said::TreeRemove, Act::Map(ops)) => match ops.last() {
                Some(TreeOp::Set { path, entry }) => StateOperation::TreeSet { path: path.clone(), entry: entry.clone() },
                Some(TreeOp::Remove { path }) => StateOperation::TreeRemove { path: path.clone() },
                None => return Err(StoreError::Corruption(format!("record {id} is an empty tree operation"))),
            },
            (Said::TreeBatch, Act::Map(ops)) => StateOperation::TreeBatch { ops: ops[ops.len().saturating_sub(u.a as usize)..].to_vec() },
            (Said::Set | Said::Snapshot, _) => {
                let v = self.load_version(id)?;
                let b = self.bytes(&v)?;
                if u.said == Said::Set { StateOperation::Set(b) } else { StateOperation::Snapshot(b) }
            }
            _ => return Err(StoreError::Corruption(format!("record {id} says one thing and does another"))),
        };
        let update = StateUpdateRecord {
            record_id: RecordId(0),
            global_sequence: Sequence(u.seq),
            state_id: self.states[u.state as usize].name.clone(),
            prev_update_offset: (u.prev != 0).then_some(u.prev),
            operation,
            timestamp: Timestamp(u.time),
        };
        let (payload, encoding) = update.encode()?;
        Ok(Some(Record {
            id: RecordId(id),
            sequence: Sequence(u.seq),
            branch: BranchId(u.branch),
            timestamp: Timestamp(u.time),
            record_type: "state_update".into(),
            payload,
            encoding,
            caused_by: vec![],
            linked_to: vec![],
        }))
    }

    fn make_branch(&mut self, name: &str, from: Option<&str>, at: Option<Sequence>, keep: impl Fn(&str) -> bool) -> Result<(Branch, String)> {
        self.usable()?;
        if self.by_name.contains_key(name) {
            // The parent is looked up first where the caller named one, as the first chronicle did.
            if let Some(f) = from {
                self.named(f)?;
            }
            return Err(StoreError::BranchExists(name.into()));
        }
        let parent = match from {
            Some(f) => self.named(f)?.clone(),
            None => self.branches[&self.current].clone(),
        };
        let head = at.unwrap_or(parent.head);
        if head > parent.head {
            return Err(StoreError::InvalidSequence(head, parent.head));
        }
        let mut heads = Vec::new();
        let all: Vec<(u32, u64)> = self.heads.get(&parent.id.0).map(|h| h.iter().map(|(s, h)| (*s, h.id)).collect()).unwrap_or_default();
        for (s, id) in all {
            if !keep(&self.states[s as usize].name) {
                continue;
            }
            match at {
                None => heads.push((s, id)),
                Some(at) => heads.extend(self.version_at(parent.id.0, s, at.0)?.map(|id| (s, id))),
            }
        }
        heads.sort_unstable();
        let b = Branch { id: BranchId(self.next_branch), name: name.into(), head, parent: Some(parent.id), branch_point: Some(head), created: Timestamp::now() };
        self.branch_change(&BranchChange::Made(b.clone(), heads))?;
        Ok((b, parent.name))
    }

    pub(crate) fn branch_change(&mut self, c: &BranchChange) -> Result<()> {
        let mut b = self.log.batch()?;
        b.add(frame::BRANCH, &rmp_serde::to_vec(c)?);
        self.commit(b, self.last_id)
    }

    pub(crate) fn put_state(&mut self, id: &str, strategy: StateStrategy) -> Result<()> {
        let n = self.state_ids.get(id).copied().unwrap_or(self.states.len() as u32);
        let mut b = self.log.batch()?;
        b.add(frame::STATE, &rmp_serde::to_vec(&(n, StateEntry { name: id.into(), strategy: Some(strategy) }))?);
        self.commit(b, self.last_id)
    }

    fn field_values(&mut self, branch: BranchId, state: &str, pointer: &str, kind: FieldIndexKind) -> Result<Option<Arc<ChunkValues>>> {
        let Some(&s) = self.state_ids.get(state) else { return Ok(None) };
        let key = (branch.0, s, pointer.to_string());
        match self.fields.get(&key) {
            Some(f) if f.kind == kind => {}
            _ => return Ok(None),
        }
        let v = self.version(branch, state)?;
        let id = v.as_ref().map_or(0, |v| v.id);
        if let Some((at, found)) = &self.fields[&key].found {
            if *at == id {
                return Ok(Some(Arc::clone(found)));
            }
        }
        let read = |items: Vec<Vec<u8>>| Arc::new(FieldValues::read(&items, pointer, kind));
        let mut out: ChunkValues = Vec::new();
        match v.as_ref().map(|v| &v.val) {
            None | Some(Val::None) => {}
            Some(Val::Map(_)) => return Ok(None),
            Some(Val::Whole(w, _)) => {
                let b = self.whole(id, w)?;
                let Ok(Some(items)) = array_items(&b) else { return Ok(None) };
                for (i, c) in items.chunks(256).enumerate() {
                    out.push((i as u64 * 256, read(c.iter().map(|i| i.to_vec()).collect())));
                }
            }
            Some(Val::List(l)) => {
                for (first, leaf) in l.leaves(&mut self.index)? {
                    let k = (leaf, pointer.to_string(), kind);
                    let values = match self.leaf_values.get(&k) {
                        Some(v) => Arc::clone(v),
                        None => {
                            let node = crate::tree::Nodes::node(&mut self.index, leaf)?;
                            let crate::tree::Node::Leaf(es) = &*node else { return Err(StoreError::Corruption("a list's leaf isn't one".into())) };
                            // Read past the cache: a first pass over a long list would only push everything else out.
                            let items = es.iter().map(|e| self.content(e.loc, frame::ITEM, 0)).collect::<Result<Vec<_>>>()?;
                            let v = read(items);
                            self.leaf_values.insert(k, Arc::clone(&v));
                            v
                        }
                    };
                    out.push((first, values));
                }
                if !l.tail.is_empty() {
                    let tail = self.items(l, l.count, l.len())?;
                    out.push((l.count, read(tail.iter().map(|i| i.to_vec()).collect())));
                }
            }
        }
        let out = Arc::new(out);
        self.fields.get_mut(&key).expect("looked up above").found = Some((id, Arc::clone(&out)));
        Ok(Some(out))
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) enum BranchChange {
    Made(Branch, Vec<(u32, u64)>),
    Gone(u64),
    Current(u64),
}

/// Puts the record's own id and sequence into an item.
fn stamp(mut item: serde_json::Value, id_field: &str, seq_field: &str, id: u64, seq: u64) -> Result<Vec<u8>> {
    let map = item.as_object_mut().ok_or_else(|| StoreError::InvalidOperation("payload must be a JSON object".into()))?;
    map.insert(id_field.into(), serde_json::Value::String(id.to_string()));
    map.insert(seq_field.into(), serde_json::Value::from(seq));
    json(&item)
}

impl Store {
    // ---- opening

    pub fn open_or_create(config: StoreConfig) -> Result<Self> {
        if fs::symlink_metadata(config.path.join("MANIFEST")).is_ok() {
            return Self::open(config);
        }
        if let Some(other) = Self::foreign(&config.path)? {
            return Err(StoreError::InvalidFormat(format!("{} has no MANIFEST and holds {other}, so it isn't a Chronicle store or an empty place for one", config.path.display())));
        }
        if !config.create_if_missing {
            return Err(StoreError::NotInitialized);
        }
        match Self::create(config.clone()) {
            // Another process made it in between.
            Err(StoreError::InvalidOperation(_)) => Self::open(config),
            other => other,
        }
    }

    /// Something in the directory that a new store shouldn't move in beside.
    fn foreign(path: &Path) -> Result<Option<String>> {
        const FINE: [&str; 10] = ["lost+found", ".fseventsd", ".Spotlight-V100", ".Trashes", ".TemporaryItems", "System Volume Information", "$RECYCLE.BIN", ".DS_Store", "LOCK", "blobs"];
        // What `create` has there until its last step: a creation that was cut short, which starts over.
        let unfinished = path.join("MANIFEST.new").exists();
        let entries = match fs::read_dir(path) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(std::io::Error::new(e.kind(), format!("cannot list {} to tell whether a new store can go there: {e}", path.display())).into()),
        };
        for e in entries {
            let name = e?.file_name().to_string_lossy().into_owned();
            if !FINE.contains(&name.as_str()) && !(unfinished && ["MANIFEST.new", "log-000001"].contains(&name.as_str())) {
                return Ok(Some(name));
            }
        }
        Ok(None)
    }

    pub fn create(config: StoreConfig) -> Result<Self> {
        let new: Vec<PathBuf> = config.path.ancestors().take_while(|p| !p.as_os_str().is_empty() && !p.exists()).map(Path::to_path_buf).collect();
        fs::create_dir_all(&config.path)?;
        let lock = Self::lock(&config.path)?;
        let manifest = config.path.join("MANIFEST");
        if fs::symlink_metadata(&manifest).is_ok() {
            return Err(StoreError::InvalidOperation(format!(
                "create: {} already holds a Chronicle store; open it with Store::open or Store::open_or_create (open or openOrCreate in the Node API)",
                config.path.display()
            )));
        }
        let staged = config.path.join("MANIFEST.new");
        let unfinished = staged.exists();
        for f in ["records.log", "state.bin", "branches.bin", "log-000001"] {
            if config.path.join(f).exists() && !(unfinished && f == "log-000001") {
                return Err(StoreError::InvalidOperation(format!("create: {} holds {f} but no MANIFEST: a damaged Chronicle store, which create won't write over", config.path.display())));
            }
        }
        // The MANIFEST takes its name last, so a store that has one also has a log with a commit in it.
        let mut f = File::create(&staged)?;
        std::io::Write::write_all(&mut f, &[&MAGIC[..], &[VERSION]].concat())?;
        f.sync_all()?;
        if unfinished {
            let _ = fs::remove_file(Log::segment_path(&config.path, 1));
        }
        let store = Self::start(config, lock, Tuning::default(), true)?;
        fs::rename(&staged, &manifest)?;
        #[cfg(unix)]
        {
            File::open(&store.config.path)?.sync_all()?;
            // Each new directory's name is in the one above it.
            for dir in new.iter().filter_map(|p| p.parent()) {
                File::open(if dir.as_os_str().is_empty() { Path::new(".") } else { dir })?.sync_all()?;
            }
        }
        Ok(store)
    }

    pub fn open(config: StoreConfig) -> Result<Self> {
        Self::check_manifest(&config.path)?;
        let lock = Self::lock(&config.path)?;
        Self::check_manifest(&config.path)?;
        Self::start(config, lock, Tuning::default(), false)
    }

    #[doc(hidden)]
    pub fn open_tuned(config: StoreConfig, tuning: Tuning) -> Result<Self> {
        if !config.path.join("MANIFEST").exists() {
            drop(Self::create(config.clone())?);
        }
        let lock = Self::lock(&config.path)?;
        Self::check_manifest(&config.path)?;
        Self::start(config, lock, tuning, false)
    }

    pub(crate) fn state_names(&self) -> Vec<String> {
        self.lock_inner().states.iter().map(|s| s.name.clone()).collect()
    }

    /// The newest log file and how much of it a power cut can't take.
    #[doc(hidden)]
    pub fn synced(&self) -> (usize, u64) {
        self.lock_inner().log.synced()
    }

    /// Lets go of the store without writing anything more, as a crash would.
    #[doc(hidden)]
    pub fn abandon(self) {
        self.inner.lock().broken = Some("abandoned".into());
    }

    fn check_manifest(path: &Path) -> Result<()> {
        let manifest = path.join("MANIFEST");
        let b = fs::read(&manifest).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => StoreError::InvalidFormat(format!("{} has no MANIFEST, so it isn't a Chronicle store", path.display())),
            _ => e.into(),
        })?;
        match b.strip_prefix(MAGIC) {
            None => Err(StoreError::InvalidFormat(format!("{} isn't a Chronicle store's MANIFEST", manifest.display()))),
            Some([VERSION, ..]) => Ok(()),
            Some([3 | 4, ..]) => Err(StoreError::InvalidFormat(format!("{} was written by a trial version of this store; import it again from the first chronicle's", path.display()))),
            Some([1 | 2, ..]) => Err(StoreError::InvalidFormat(format!("{} was written by an earlier chronicle; import it into a new store first", path.display()))),
            Some(_) => Err(StoreError::InvalidFormat(format!("Unsupported store version in {}", manifest.display()))),
        }
    }

    fn lock(path: &Path) -> Result<File> {
        let at = path.join("LOCK");
        if fs::symlink_metadata(&at).is_ok_and(|m| !m.file_type().is_file()) {
            return Err(StoreError::InvalidFormat(format!("{} isn't a regular file, and the store takes its lock only on one of its own", at.display())));
        }
        let f = OpenOptions::new().write(true).create(true).truncate(false).open(&at)?;
        f.try_lock_exclusive().map_err(|e| if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() { StoreError::Locked } else { e.into() })?;
        Ok(f)
    }

    fn start(config: StoreConfig, lock: File, tuning: Tuning, new: bool) -> Result<Self> {
        let first = Log::segment_path(&config.path, 1);
        if !new && !fs::metadata(&first).is_ok_and(|m| m.len() > 0) {
            return Err(StoreError::Corruption(format!("{} is missing or empty, and a store that has been used can't be without it. Nothing was written; put it back", first.display())));
        }
        let mut log = Log::open(&config.path, tuning.segment_bytes)?;
        let mut index = Index::new(&config.path);
        let (mut segment, mut off) = (1, 0);
        let at = index.load();
        // The index is saved only once the log it speaks of is on the disk.
        if let Some(p) = at.as_ref().filter(|p| !log.reaches(p.segment, p.off)) {
            return Err(StoreError::Corruption(format!(
                "the log ends before {} of file {}, which the index knows was on the disk: part of it is gone. Nothing was written. Put the log files back, or delete index.db to go on with what is left",
                p.off, p.segment
            )));
        }
        let sound = at.as_ref().is_some_and(|p| log.commit_ends_at(p.segment, p.off, p.last_id, p.chain));
        if let Some(p) = &at {
            log.known = (p.segment, p.off);
        }
        // An open that is refused, or cut short, leaves the next one what this index knew.
        let known = config.path.join("index.known");
        if let Some([n, off]) = fs::read(&known).ok().and_then(|b| rmp_serde::from_slice::<[u64; 2]>(&b).ok()) {
            log.known = log.known.max((n as usize, off));
        }
        if !sound {
            if log.known.1 > 0 {
                let mut f = File::create(&known)?;
                std::io::Write::write_all(&mut f, &rmp_serde::to_vec(&[log.known.0 as u64, log.known.1])?)?;
                f.sync_all()?;
                #[cfg(unix)]
                File::open(&config.path)?.sync_all()?;
            }
            index.discard()?;
        }
        let mut inner = Inner::new(log, index, tuning);
        if let Some(p) = at.filter(|_| sound) {
            (segment, off) = (p.segment, p.off);
            if let Err(error) = inner.restore(p) {
                tracing::warn!(%error, "the index's catalog can't be read; rebuilding it from the log");
                let Inner { log, mut index, .. } = inner;
                index.discard()?;
                inner = Inner::new(log, index, tuning);
                (segment, off) = (1, 0);
            }
        }
        // The log is read by one part of the store while another takes in what it says.
        let mut reading = Log::open(&config.path, tuning.segment_bytes)?;
        reading.known = inner.log.known;
        let cut = reading.replay(segment, off, &crate::log::CONTENT, |frames, at| {
            for (kind, loc, p) in frames {
                inner.apply(*kind, *loc, p)?;
            }
            if inner.last_id != at.last_id {
                return Err(StoreError::Corruption(format!("the commit that ends at {} of log file {} is of record {}, and the log before it comes to {}", at.end, at.segment, at.last_id, inner.last_id)));
            }
            inner.damaged.extend(at.left_out);
            inner.commits += 1;
            inner.log.off = at.end;
            if inner.due() {
                let at = Position { segment: at.segment, off: at.end, last_id: inner.last_id, commits: inner.commits, chain: at.chain, catalog: inner.catalog()? };
                inner.index.flush(&at)?;
            }
            Ok(())
        })?;
        if let Err(e) = fs::remove_file(&known) {
            if e.kind() != std::io::ErrorKind::NotFound {
                return Err(e.into());
            }
        }
        inner.log = reading;
        if inner.commits == 0 {
            // A new store's first commit is its main branch, so that every open finds the same one.
            let main = inner.branches[&1].clone();
            inner.branch_change(&BranchChange::Made(main, vec![]))?;
            inner.log.sync()?;
        }
        let damaged_content = inner.damaged.len() as u64;
        if let Some((truncated_at, dropped_bytes)) = cut {
            tracing::warn!(truncated_at, dropped_bytes, "the log ended in an unfinished commit, which was cut off");
        }
        let (truncated_at, dropped_bytes) = cut.unwrap_or((inner.log.size(), 0));
        let recovery = (cut.is_some() || damaged_content > 0).then_some(RecoveryReport { truncated_at, dropped_bytes, valid_records: inner.last_id, unregistered_states: vec![], undecodable_state_updates: 0, updates_on_missing_branches: 0, damaged_content });
        Ok(Store { config, _lock: lock, inner: Mutex::new(inner), subscriptions: SubscriptionManager::new(), auto_snapshot: AtomicBool::new(true), recovery })
    }

    pub(crate) fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock()
    }

    pub fn path(&self) -> &Path {
        &self.config.path
    }

    pub fn recovery(&self) -> Option<RecoveryReport> {
        self.recovery.clone()
    }

    pub fn sync(&self) -> Result<()> {
        let mut g = self.lock_inner();
        let last = g.last_id;
        let said = g.log.sync_and_say_so(last)?;
        g.commits += u64::from(said);
        Ok(())
    }

    /// The first chronicle wrote snapshots after some writes, and reported those that failed. This one has none.
    pub fn snapshot_failures(&self) -> Vec<SnapshotFailure> {
        Vec::new()
    }
    pub fn set_auto_snapshot(&self, enabled: bool) {
        self.auto_snapshot.store(enabled, Ordering::Relaxed)
    }
    pub fn auto_snapshot_enabled(&self) -> bool {
        self.auto_snapshot.load(Ordering::Relaxed)
    }

    // ---- records

    pub fn append_on(&self, branch: BranchId, input: RecordInput) -> Result<Record> {
        if input.record_type == "state_update" {
            return Err(StoreError::InvalidOperation("record type 'state_update' is reserved; use update_state instead".into()));
        }
        let mut g = self.lock_inner();
        g.usable()?;
        let br = g.branch(branch)?;
        let name = br.name.clone();
        let ids = |v: &[RecordId]| v.iter().map(|i| i.0).collect();
        let r = Plain {
            id: g.last_id + 1,
            branch: branch.0,
            seq: br.head.0 + 1,
            time: Timestamp::now().0,
            kind: input.record_type,
            encoding: input.encoding,
            caused_by: ids(&input.caused_by),
            linked_to: ids(&input.linked_to),
            payload: input.payload,
        };
        let mut b = g.log.batch()?;
        b.add(frame::RECORD, &r.encode());
        g.commit(b, r.id)?;
        let record = r.into_record();
        if self.subscriptions.subscription_count() > 0 {
            self.subscriptions.broadcast_record(&record);
            self.subscriptions.broadcast_branch_head(&name, record.sequence);
        }
        Ok(record)
    }

    pub fn get_record(&self, id: RecordId) -> Result<Option<Record>> {
        self.lock_inner().record(id.0)
    }

    pub fn get_records(&self, ids: &[RecordId]) -> Result<Vec<Option<Record>>> {
        let mut g = self.lock_inner();
        ids.iter().map(|id| g.record(id.0)).collect()
    }

    pub fn get_records_by_type(&self, kind: &str) -> Result<Vec<RecordId>> {
        let g = self.lock_inner();
        let Some(&k) = g.kind_ids.get(kind) else { return Ok(vec![]) };
        Ok(g.index.ids_of_kind(k)?.into_iter().map(RecordId).collect())
    }

    pub fn query_range_on(&self, branch: BranchId, from: Option<Sequence>, to: Option<Sequence>, limit: usize, reverse: bool, types: Option<&[String]>) -> Result<Vec<Record>> {
        let mut g = self.lock_inner();
        g.branch(branch)?;
        let kinds: Option<Vec<u32>> = types.map(|t| t.iter().filter_map(|t| g.kind_ids.get(t).copied()).collect());
        let rows = g.index.range(branch.0, from.map_or(0, |s| s.0), to.map_or(u64::MAX, |s| s.0), limit, reverse, kinds.as_deref())?;
        rows.into_iter().map(|(id, _)| g.record(id)?.ok_or(StoreError::RecordNotFound(RecordId(id)))).collect()
    }

    pub fn get_effects(&self, id: RecordId) -> Result<Vec<RecordId>> {
        Ok(self.lock_inner().index.links(id.0, 0)?.into_iter().map(RecordId).collect())
    }
    pub fn get_links_to(&self, id: RecordId) -> Result<Vec<RecordId>> {
        Ok(self.lock_inner().index.links(id.0, 1)?.into_iter().map(RecordId).collect())
    }

    // ---- blobs

    pub fn store_blob(&self, content: &[u8], kind: &str) -> Result<Hash> {
        if kind.len() > usize::from(u16::MAX) {
            return Err(StoreError::InvalidOperation(format!("a content type of {} bytes is longer than the {} a blob can hold", kind.len(), u16::MAX)));
        }
        let hash = Hash::from_bytes(content);
        if self.lock_inner().holds_blob(&hash, content)? {
            return Ok(hash);
        }
        let media = ["image/", "audio/", "video/"].iter().any(|m| kind.starts_with(m)) && !kind.starts_with("image/svg");
        // Hashing and compressing happen outside the lock, so a writer thread doesn't hold up the others.
        let mut ready = HashMap::new();
        if content.len() > INLINE {
            let ends = if media { vec![content.len()] } else { chunk_ends(content) };
            let (mut start, mut seen) = (0, HashSet::new());
            for end in ends {
                let piece = &content[start..end];
                start = end;
                let h = *blake3::hash(piece).as_bytes();
                if seen.insert(h) && self.lock_inner().index.chunk(&h)?.is_none() {
                    ready.insert(h, pack(piece));
                }
            }
        }
        let mut g = self.lock_inner();
        g.usable()?;
        if g.holds_blob(&hash, content)? {
            return Ok(hash);
        }
        let mut b = g.log.batch()?;
        let whole = g.store_whole(&mut b, &mut HashMap::new(), content, media, &ready)?;
        let mut w = Writer::default();
        w.raw(&hash.0);
        w.s(kind);
        w.u(content.len() as u64);
        put_whole(&mut w, &whole);
        b.add(frame::BLOB, &w.0);
        let last = g.last_id;
        g.commit(b, last)?;
        Ok(hash)
    }

    #[cfg(feature = "napi-bindings")]
    pub(crate) fn store_blob_chunked(&self, content: &[u8], kind: &str) -> Result<Hash> {
        self.store_blob(content, kind)
    }

    pub fn get_blob(&self, hash: &Hash) -> Result<Option<Blob>> {
        self.lock_inner().blob(hash)
    }

    pub fn blob_len(&self, hash: &Hash) -> Result<Option<u64>> {
        Ok(self.lock_inner().index.blob(&hash.0)?.map(|b| b.len))
    }

    // ---- states

    pub fn register_state(&self, r: StateRegistration) -> Result<()> {
        let mut g = self.lock_inner();
        g.usable()?;
        if g.state_ids.get(&r.id).is_some_and(|s| g.states[*s as usize].strategy.is_some()) {
            return Err(StoreError::StateExists(r.id));
        }
        g.put_state(&r.id, r.strategy)
    }

    pub fn update_state_strategy(&self, id: &str, strategy: StateStrategy) -> Result<()> {
        let mut g = self.lock_inner();
        g.usable()?;
        let old = g.state_ids.get(id).and_then(|s| g.states[*s as usize].strategy.clone()).ok_or_else(|| StoreError::StateNotRegistered(id.into()))?;
        if std::mem::discriminant(&old) != std::mem::discriminant(&strategy) {
            return Err(StoreError::InvalidOperation(format!("update_state_strategy('{id}'): cannot change strategy kind ({old:?} -> {strategy:?})")));
        }
        g.put_state(id, strategy)
    }

    pub fn list_states(&self, branch: BranchId) -> Result<Vec<StateInfo>> {
        let mut g = self.lock_inner();
        let all: Vec<(String, StateStrategy)> = g.states.iter().filter_map(|s| Some((s.name.clone(), s.strategy.clone()?))).collect();
        all.into_iter()
            .map(|(id, strategy)| {
                let item_count = g.version(branch, &id)?.map(|v| Inner::count(&v));
                Ok(StateInfo { id, strategy, item_count })
            })
            .collect()
    }

    fn tell(&self, state: &str, op: StateOperation, seq: Sequence, branch: &str) {
        if self.subscriptions.subscription_count() > 0 {
            self.subscriptions.broadcast_state_delta(state, op, seq);
            self.subscriptions.broadcast_branch_head(branch, seq);
        }
    }

    fn change(&self, branch: BranchId, state: &str, make: impl FnOnce(u64, u64) -> Result<StateOperation>) -> Result<(Record, usize)> {
        let mut g = self.lock_inner();
        let (record, op, name, had) = g.change(branch, state, make)?;
        self.tell(state, op, record.sequence, &name);
        Ok((record, had))
    }

    pub fn update_state_on(&self, branch: BranchId, state: &str, op: StateOperation) -> Result<Record> {
        Ok(self.change(branch, state, |_, _| Ok(op))?.0)
    }

    pub fn append_to_state_json_with_identity_on(&self, branch: BranchId, state: &str, item: serde_json::Value, id_field: &str, seq_field: &str) -> Result<Record> {
        Ok(self.change(branch, state, |id, seq| Ok(StateOperation::Append(stamp(item, id_field, seq_field, id, seq)?)))?.0)
    }

    pub fn append_many_to_state_json_on(&self, branch: BranchId, state: &str, items: &[serde_json::Value]) -> Result<AppendedBatch> {
        let (record, first_ordinal) = self.change(branch, state, |_, _| Ok(StateOperation::AppendMany(items.iter().map(json).collect::<Result<_>>()?)))?;
        Ok(AppendedBatch { record, first_ordinal })
    }

    pub fn append_many_to_state_json_with_identity_on(&self, branch: BranchId, state: &str, items: &[serde_json::Value], id_field: &str, seq_field: &str) -> Result<AppendedBatch> {
        if id_field == seq_field {
            return Err(StoreError::InvalidOperation(format!(
                "the id field and the sequence field are both \"{id_field}\": an item holds one value at a key, so it can't carry both the record id and the sequence there"
            )));
        }
        if let Some(at) = items.iter().position(|i| !i.is_object()) {
            return Err(StoreError::InvalidOperation(format!("payload must be a JSON object: item {at} of the batch is not")));
        }
        let (record, first_ordinal) = self.change(branch, state, |id, seq| Ok(StateOperation::AppendMany(items.iter().map(|i| stamp(i.clone(), id_field, seq_field, id, seq)).collect::<Result<_>>()?)))?;
        Ok(AppendedBatch { record, first_ordinal })
    }

    pub fn get_state_on(&self, branch: BranchId, state: &str) -> Result<Option<Vec<u8>>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(None) };
        g.bytes(&v).map(Some)
    }

    pub fn get_state_at_on(&self, branch: BranchId, state: &str, at: Sequence) -> Result<Option<Vec<u8>>> {
        let mut g = self.lock_inner();
        g.usable()?;
        g.branch(branch)?;
        let Some(&s) = g.state_ids.get(state) else { return Ok(None) };
        let Some(id) = g.version_at(branch.0, s, at.0)? else { return Ok(None) };
        let v = g.load_version(id)?;
        g.bytes(&v).map(Some)
    }

    pub fn get_state_len_on(&self, branch: BranchId, state: &str) -> Result<Option<usize>> {
        Ok(self.lock_inner().version(branch, state)?.map(|v| Inner::count(&v)))
    }

    /// Changes whenever the state does; the id of its latest update.
    pub fn state_head_offset_on(&self, branch: BranchId, state: &str) -> Result<Option<u64>> {
        let g = self.lock_inner();
        g.branch(branch)?;
        Ok(g.state_ids.get(state).and_then(|s| g.heads.get(&branch.0)?.get(s)).map(|h| h.id))
    }

    /// Some of a list's items, by position range.
    fn part(&self, branch: BranchId, state: &str, range: impl FnOnce(usize) -> (usize, usize)) -> Result<Option<Vec<Vec<u8>>>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(None) };
        Ok(Some(match &v.val {
            Val::None => vec![],
            Val::List(l) => {
                let (from, to) = range(l.len() as usize);
                g.items(l, from as u64, to as u64)?.iter().map(|b| b.to_vec()).collect()
            }
            Val::Map(_) => return Err(StoreError::Deserialization("state is not a JSON array".into())),
            Val::Whole(w, _) => {
                let b = g.whole(v.id, w)?;
                let items = array_items(&b)?.ok_or_else(|| StoreError::Deserialization("state is not a JSON array".into()))?;
                let (from, to) = range(items.len());
                items[from.min(items.len())..to.min(items.len())].iter().map(|b| b.to_vec()).collect()
            }
        }))
    }

    pub fn get_state_slice_on(&self, branch: BranchId, state: &str, offset: usize, limit: usize) -> Result<Option<Vec<u8>>> {
        Ok(self.part(branch, state, |n| (offset.min(n), offset.saturating_add(limit).min(n)))?.map(|p| join(p.iter().map(|b| &b[..]))))
    }

    pub fn get_state_tail_on(&self, branch: BranchId, state: &str, count: usize) -> Result<Option<Vec<u8>>> {
        Ok(self.part(branch, state, |n| (n - count.min(n), n))?.map(|p| join(p.iter().map(|b| &b[..]))))
    }

    pub fn get_state_item_on(&self, branch: BranchId, state: &str, index: usize) -> Result<Option<Vec<u8>>> {
        Ok(self.get_state_items_by_ordinal_on(branch, state, &[index])?.pop().flatten())
    }

    pub fn get_state_items_by_ordinal_on(&self, branch: BranchId, state: &str, at: &[usize]) -> Result<Vec<Option<Vec<u8>>>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(vec![None; at.len()]) };
        match &v.val {
            Val::None | Val::Map(_) => Ok(vec![None; at.len()]),
            Val::List(l) => at.iter().map(|i| Ok(g.items(l, *i as u64, (*i as u64).saturating_add(1))?.pop().map(|b| b.to_vec()))).collect(),
            Val::Whole(w, _) => {
                let b = g.whole(v.id, w)?;
                let items = array_items(&b)?;
                Ok(at.iter().map(|i| items.as_ref()?.get(*i).map(|b| b.to_vec())).collect())
            }
        }
    }

    /// Where each item of a list is in the log, as little-endian u64s. An item's place never holds
    /// anything else, so what a caller works out from an item can be kept under it for good.
    pub fn get_state_item_places_on(&self, branch: BranchId, state: &str) -> Result<Option<Vec<u8>>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(None) };
        let Val::List(l) = &v.val else { return Ok(None) };
        let mut out = Vec::with_capacity(l.len() as usize * 8);
        l.each(&mut g.index, 0, l.len(), &mut |_, e| {
            out.extend_from_slice(&e.loc.to_le_bytes());
            Ok(())
        })?;
        Ok(Some(out))
    }

    /// The items at these places, as one JSON array.
    pub fn get_items_at_places(&self, places: &[u64]) -> Result<Vec<u8>> {
        let mut g = self.lock_inner();
        let items = places.iter().map(|&loc| g.item(Entry { loc, len: 0, hash: 0 })).collect::<Result<Vec<_>>>()?;
        Ok(join(items.iter().map(|b| &b[..])))
    }

    /// Keeps bytes a caller derived from the store and could derive again: after what is there
    /// under the name, or in its place. They may speak of items by place.
    pub fn put_derived(&self, name: &str, data: &[u8], replace: bool) -> Result<()> {
        let mut g = self.lock_inner();
        g.usable()?;
        g.flush()?;
        g.index.put_derived(name, data, replace)
    }

    /// What is kept under a name, in the order it came. Empty again whenever the index was rebuilt.
    pub fn get_derived(&self, name: &str) -> Result<Vec<Vec<u8>>> {
        self.lock_inner().index.derived(name)
    }

    // ---- snapshots, which this store doesn't need: any version is a few steps from a checkpoint

    pub fn compact_state_on(&self, branch: BranchId, state: &str) -> Result<Option<Record>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(None) };
        // What can't be read isn't said again.
        g.bytes(&v)?;
        let s = g.state_ids[state];
        let (id, seq, time) = (g.last_id + 1, g.branch(branch)?.head.0 + 1, Timestamp::now().0);
        let mut b = g.log.batch()?;
        b.add(frame::UPDATE, &Update { id, branch: branch.0, seq, time, state: s, from: v.id, prev: v.id, said: Said::Snapshot, a: 0, b: 0, act: Act::Same }.encode());
        drop(v);
        g.commit(b, id)?;
        g.record(id)
    }

    pub fn compact_all_states_on(&self, branch: BranchId) -> Result<usize> {
        let names: Vec<String> = self.lock_inner().states.iter().filter(|s| s.strategy.is_some()).map(|s| s.name.clone()).collect();
        let mut n = 0;
        for s in names {
            n += usize::from(self.compact_state_on(branch, &s)?.is_some());
        }
        Ok(n)
    }

    pub fn get_compaction_summary_on(&self, branch: BranchId) -> Result<CompactionSummary> {
        self.lock_inner().branch(branch)?;
        Ok(CompactionSummary::default())
    }

    // ---- field indexes

    pub fn register_state_field_index_on(&self, branch: BranchId, state: &str, pointer: &str, kind: FieldIndexKind) -> Result<()> {
        let mut g = self.lock_inner();
        g.usable()?;
        g.branch(branch)?;
        if !pointer.is_empty() && !pointer.starts_with('/') {
            return Err(StoreError::InvalidOperation(format!("field index path '{pointer}' is not a valid JSON pointer (must be empty or start with '/')")));
        }
        let mut b = g.log.batch()?;
        let s = match g.state_ids.get(state) {
            Some(s) => *s,
            None => {
                let s = g.states.len() as u32;
                b.add(frame::STATE, &rmp_serde::to_vec(&(s, StateEntry { name: state.into(), strategy: None }))?);
                s
            }
        };
        if g.fields.get(&(branch.0, s, pointer.to_string())).is_some_and(|f| f.kind == kind) {
            return Ok(());
        }
        b.add(frame::FIELD, &rmp_serde::to_vec(&(branch.0, s, pointer, kind))?);
        let last = g.last_id;
        g.commit(b, last)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn query_state_index_range_on(&self, branch: BranchId, state: &str, pointer: &str, gte: Option<f64>, lte: Option<f64>, limit: Option<usize>, offset: Option<usize>, reverse: bool) -> Result<Option<Vec<u32>>> {
        if [gte, lte].into_iter().flatten().any(f64::is_nan) {
            return Err(StoreError::InvalidOperation(format!("a bound of a range of '{pointer}' in state '{state}' is NaN")));
        }
        let v = self.field(branch, state, pointer, FieldIndexKind::Number)?;
        Ok(v.map(|v| field_index::page(field_index::in_range(&v, gte, lte, reverse), offset, limit)))
    }

    pub fn query_state_index_eq_on(&self, branch: BranchId, state: &str, pointer: &str, value: &str, limit: Option<usize>, offset: Option<usize>) -> Result<Option<Vec<u32>>> {
        let v = self.field(branch, state, pointer, FieldIndexKind::String)?;
        Ok(v.map(|v| field_index::page(field_index::equal_to(&v, value), offset, limit)))
    }

    pub fn get_state_index_value_counts_on(&self, branch: BranchId, state: &str, pointer: &str) -> Result<Option<Vec<(String, u32)>>> {
        Ok(self.field(branch, state, pointer, FieldIndexKind::String)?.map(|v| field_index::value_counts(&v)))
    }

    fn field(&self, branch: BranchId, state: &str, pointer: &str, kind: FieldIndexKind) -> Result<Option<Arc<ChunkValues>>> {
        let mut g = self.lock_inner();
        if !g.branches.contains_key(&branch.0) {
            return Ok(None);
        }
        g.field_values(branch, state, pointer, kind)
    }

    // ---- trees

    fn check_path(path: &str) -> Result<()> {
        if path.is_empty() || path.starts_with('/') || path.contains('\0') || path.split('/').any(|c| c == ".." || c == ".") {
            return Err(StoreError::InvalidOperation(format!("Invalid tree path: '{path}'")));
        }
        Ok(())
    }

    pub fn tree_set_on(&self, branch: BranchId, state: &str, path: &str, entry: &TreeEntry) -> Result<Record> {
        Self::check_path(path)?;
        self.update_state_on(branch, state, StateOperation::TreeSet { path: path.into(), entry: entry.clone() })
    }

    pub fn tree_remove_on(&self, branch: BranchId, state: &str, path: &str) -> Result<Record> {
        Self::check_path(path)?;
        self.update_state_on(branch, state, StateOperation::TreeRemove { path: path.into() })
    }

    pub fn tree_batch_on(&self, branch: BranchId, state: &str, ops: &[TreeOp]) -> Result<Record> {
        for op in ops {
            let (TreeOp::Set { path, .. } | TreeOp::Remove { path }) = op;
            Self::check_path(path)?;
        }
        self.update_state_on(branch, state, StateOperation::TreeBatch { ops: ops.to_vec() })
    }

    fn tree(&self, branch: BranchId, state: &str) -> Result<Option<Arc<TreeState>>> {
        let mut g = self.lock_inner();
        let Some(v) = g.version(branch, state)? else { return Ok(None) };
        match &v.val {
            Val::Map(m) => Ok(Some(Arc::clone(m))),
            Val::None => Ok(None),
            _ => {
                let b = g.bytes(&v)?;
                if b.is_empty() { Ok(None) } else { Ok(Some(Arc::new(parse(&b)?))) }
            }
        }
    }

    pub fn tree_get_on(&self, branch: BranchId, state: &str, path: &str) -> Result<Option<TreeEntry>> {
        Ok(self.tree(branch, state)?.and_then(|t| t.get(path).cloned()))
    }

    pub fn tree_list_on(&self, branch: BranchId, state: &str, prefix: Option<&str>) -> Result<Vec<(String, TreeEntry)>> {
        let Some(t) = self.tree(branch, state)? else { return Ok(vec![]) };
        let p = prefix.unwrap_or("");
        Ok(t.range(p.to_string()..).take_while(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
    }

    pub fn tree_diff_on(&self, branch: BranchId, state: &str, from: Sequence, to: Sequence) -> Result<Vec<TreeChange>> {
        let read = |at| -> Result<TreeState> {
            match self.get_state_at_on(branch, state, at)? {
                Some(b) if !b.is_empty() => parse(&b),
                _ => Ok(TreeState::new()),
            }
        };
        let (old, new) = (read(from)?, read(to)?);
        let paths: std::collections::BTreeSet<&String> = old.keys().chain(new.keys()).collect();
        Ok(paths
            .into_iter()
            .filter_map(|p| match (old.get(p), new.get(p)) {
                (Some(a), None) => Some(TreeChange::Removed { path: p.clone(), entry: a.clone() }),
                (None, Some(b)) => Some(TreeChange::Added { path: p.clone(), entry: b.clone() }),
                (Some(a), Some(b)) if a != b => Some(TreeChange::Modified { path: p.clone(), old: a.clone(), new: b.clone() }),
                _ => None,
            })
            .collect())
    }

    pub fn tree_snapshot_on(&self, branch: BranchId, state: &str) -> Result<Option<Record>> {
        self.compact_state_on(branch, state)
    }

    // ---- branches

    pub fn branch_exists(&self, id: BranchId) -> bool {
        self.lock_inner().branches.contains_key(&id.0)
    }
    pub fn get_branch_by_id(&self, id: BranchId) -> Option<Branch> {
        self.lock_inner().branches.get(&id.0).cloned()
    }
    pub fn get_branch(&self, name: &str) -> Option<Branch> {
        self.lock_inner().named(name).ok().cloned()
    }
    pub fn current_branch(&self) -> Branch {
        let g = self.lock_inner();
        g.branches[&g.current].clone()
    }
    pub fn list_branches(&self) -> Vec<Branch> {
        self.lock_inner().branches.values().cloned().collect()
    }

    fn new_branch(&self, name: &str, from: Option<&str>, at: Option<Sequence>, keep: impl Fn(&str) -> bool) -> Result<Branch> {
        let mut g = self.lock_inner();
        let (b, parent) = g.make_branch(name, from, at, keep)?;
        self.subscriptions.broadcast_branch_created(&b, Some(parent));
        Ok(b)
    }

    pub fn create_branch(&self, name: &str, from: Option<&str>) -> Result<Branch> {
        self.new_branch(name, from, None, |_| true)
    }
    pub fn create_branch_with_states(&self, name: &str, from: Option<&str>, keep: &StateSelection) -> Result<Branch> {
        self.new_branch(name, from, None, |s| keep.matches(s))
    }
    /// Without a parent named, an empty branch comes from main.
    pub fn create_empty_branch(&self, name: &str, from: Option<&str>) -> Result<Branch> {
        self.new_branch(name, Some(from.unwrap_or(MAIN)), None, |_| false)
    }
    pub fn create_branch_at(&self, name: &str, from: &str, at: Sequence) -> Result<Branch> {
        self.new_branch(name, Some(from), Some(at), |_| true)
    }
    pub fn create_branch_at_with_states(&self, name: &str, from: &str, at: Sequence, keep: &StateSelection) -> Result<Branch> {
        self.new_branch(name, Some(from), Some(at), |s| keep.matches(s))
    }

    pub fn switch_branch(&self, name: &str) -> Result<Branch> {
        let mut g = self.lock_inner();
        g.usable()?;
        let b = g.named(name)?.clone();
        if b.id.0 != g.current {
            g.branch_change(&BranchChange::Current(b.id.0))?;
        }
        Ok(b)
    }

    pub fn delete_branch(&self, name: &str) -> Result<()> {
        if name == MAIN {
            return Err(StoreError::InvalidOperation("Cannot delete main branch".into()));
        }
        let mut g = self.lock_inner();
        g.usable()?;
        let id = g.named(name)?.id.0;
        if id == g.current {
            return Err(StoreError::InvalidOperation("Cannot delete current branch".into()));
        }
        g.branch_change(&BranchChange::Gone(id))?;
        self.subscriptions.broadcast_branch_deleted(name);
        Ok(())
    }

    pub fn stats(&self) -> Result<StoreStats> {
        let g = self.lock_inner();
        Ok(StoreStats {
            record_count: g.records,
            blob_count: g.index.blob_count,
            branch_count: g.branches.len() as u64,
            state_slot_count: g.states.iter().filter(|s| s.strategy.is_some()).count() as u64,
            total_size_bytes: g.log.size(),
            blob_size_bytes: g.index.blob_bytes,
            index_size_bytes: fs::metadata(self.config.path.join("index.db")).map_or(0, |m| m.len()),
        })
    }

    // ---- subscriptions

    pub fn subscribe(&self, config: SubscriptionConfig) -> SubscriptionHandle {
        self.subscriptions.subscribe(config)
    }
    pub fn unsubscribe(&self, id: SubscriptionId) {
        self.subscriptions.unsubscribe(id)
    }
    pub fn subscription_count(&self) -> usize {
        self.subscriptions.subscription_count()
    }

    pub fn catch_up_subscription_on(&self, branch: BranchId, id: SubscriptionId) -> Result<()> {
        let head = self.get_branch_by_id(branch).ok_or_else(|| StoreError::BranchNotFound(format!("branch id {} (deleted?)", branch.0)))?.head;
        let config = self.subscriptions.get_config(id).ok_or(StoreError::SubscriptionDropped)?;
        let Some(from) = config.from_sequence else { return self.subscriptions.mark_caught_up(id) };
        let send = |e| if self.subscriptions.send_to(id, e) { Ok(()) } else { Err(StoreError::SubscriptionDropped) };
        if config.filter.include_state_changes {
            let ids = config.filter.state_ids.clone().unwrap_or_else(|| self.lock_inner().states.iter().filter(|s| s.strategy.is_some()).map(|s| s.name.clone()).collect());
            for state_id in ids {
                let (b, sequence) = match self.get_state_at_on(branch, &state_id, from)? {
                    Some(b) => (b, from),
                    None => match self.get_state_on(branch, &state_id)? {
                        Some(b) => (b, head),
                        None => continue,
                    },
                };
                let total_bytes = b.len();
                let (mut data, mut truncated, mut from_index, mut total_length) = (serde_json::from_slice(&b).unwrap_or(serde_json::Value::Null), false, None, None);
                if total_bytes > config.max_snapshot_bytes {
                    truncated = true;
                    data = match data {
                        serde_json::Value::Array(items) => {
                            let (mut size, mut start) = (0, items.len());
                            for (i, item) in items.iter().enumerate().rev() {
                                size += serde_json::to_string(item).map_or(0, |s| s.len());
                                if size > config.max_snapshot_bytes {
                                    break;
                                }
                                start = i;
                            }
                            (from_index, total_length) = (Some(start), Some(items.len()));
                            serde_json::Value::Array(items[start..].to_vec())
                        }
                        _ => serde_json::Value::Null,
                    };
                }
                send(StoreEvent::StateSnapshot { state_id, data, sequence, truncated, total_bytes, from_index, total_length })?;
            }
        }
        if config.filter.include_records {
            for r in self.query_range_on(branch, Some(from), None, usize::MAX, false, config.filter.record_types.as_deref())? {
                send(StoreEvent::Record { record: crate::subscriptions::RecordSummary::from_record(&r, 4096) })?;
            }
        }
        self.subscriptions.mark_caught_up(id)
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let g = self.inner.get_mut();
        if g.broken.is_some() {
            return;
        }
        let last = g.last_id;
        let r = g.log.sync_and_say_so(last).and_then(|said| {
            g.commits += u64::from(said);
            if g.index.exists() || g.log.size() >= g.tuning.index_from { g.flush() } else { g.log.sync() }
        });
        if let Err(error) = r {
            tracing::warn!(%error, path = %self.config.path.display(), "the last sync failed; the next open recovers what reached the disk");
        }
    }
}
