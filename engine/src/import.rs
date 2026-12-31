//! Brings a store of the first chronicle into a new one: every record with its id, sequence and
//! time, every version of every state, every branch and blob. The old store is only read.
//!
//! What the old store's catalog holds (branches, strategies, heads) comes from its own library,
//! through `import.mjs`. The rest is its log, whose updates are followed by its rules: a version
//! is the last whole value and the operations after it, where a delta snapshot stands for the
//! operations since the snapshot before it.

use crate::log::Log;
use crate::error::{Result, StoreError};
use crate::log::Batch;
use crate::store::{array_items, as_tree, frame, Act, BranchChange, Inner, Plain, Said, StateEntry, Store, StoreConfig, Update, Val, Version};
use crate::tree::{Entry, List};
use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

#[derive(Deserialize)]
pub struct Catalog {
    current: String,
    branches: Vec<OldBranch>,
    states: Vec<OldState>,
    /// (branch, state, offset of its newest update)
    heads: Vec<(u64, String, u64)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OldBranch {
    id: String,
    name: String,
    head: u64,
    parent_id: Option<String>,
    branch_point: Option<u64>,
    created: i64,
}

#[derive(Deserialize)]
struct OldState {
    id: String,
    strategy: String,
}

#[derive(Default, Debug)]
pub struct Summary {
    pub records: u64,
    pub updates: u64,
    pub blobs: u64,
    pub blob_bytes: u64,
    /// Versions the old store couldn't read either: something they are built on is gone.
    pub unreadable: u64,
    /// Snapshots that said what the version before them did.
    pub same: u64,
    /// Versions rebuilt from the old log, where a delta snapshot replaced changed items.
    pub walked: u64,
    pub deleted_branches: Vec<u64>,
    pub damaged_blobs: Vec<String>,
}

fn bad(s: String) -> StoreError {
    StoreError::InvalidFormat(s)
}

fn u16_at(b: &[u8], i: usize) -> usize {
    u16::from_le_bytes(b[i..i + 2].try_into().expect("two bytes")) as usize
}
fn u32_at(b: &[u8], i: usize) -> usize {
    u32::from_le_bytes(b[i..i + 4].try_into().expect("four bytes")) as usize
}
fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().expect("eight bytes"))
}

struct OldLog {
    file: File,
    size: u64,
}

impl OldLog {
    fn read_at(&self, off: u64, len: usize) -> Result<Vec<u8>> {
        let len = (len as u64).min(self.size.saturating_sub(off)) as usize;
        let mut b = vec![0; len];
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(&self.file, &mut b, off)?;
        #[cfg(windows)]
        std::os::windows::fs::FileExt::seek_read(&self.file, &mut b, off)?;
        Ok(b)
    }

    /// The record at the start of `b`, and its length; None where `b` ends before it does.
    fn parse(b: &[u8], off: u64) -> Result<Option<(Record, usize)>> {
        if b.len() < 40 {
            return Ok(None);
        }
        if &b[..4] != b"REC\0" {
            return Err(bad(format!("no record at {off} of records.log")));
        }
        let kind = u16_at(b, 38);
        let mut q = 40 + kind;
        if b.len() < q + 5 {
            return Ok(None);
        }
        let encoding = match b[q] {
            0 => PayloadEncoding::Json,
            1 => PayloadEncoding::MessagePack,
            _ => PayloadEncoding::Raw,
        };
        let (from, to) = (q + 5, q + 5 + u32_at(b, q + 1));
        q = to;
        let mut ids = || -> Option<Vec<RecordId>> {
            let n = u16_at(b.get(q..q + 2)?, 0);
            let list = b.get(q + 2..q + 2 + 8 * n)?;
            q += 2 + 8 * n;
            Some(list.chunks(8).map(|c| RecordId(u64_at(c, 0))).collect())
        };
        let (Some(caused_by), Some(linked_to)) = (ids(), ids()) else { return Ok(None) };
        if b.len() < q + 4 {
            return Ok(None);
        }
        if crc32fast::hash(&b[from..to]) as usize != u32_at(b, q) {
            return Err(bad(format!("the record at {off} of records.log doesn't match its checksum")));
        }
        let record = Record {
            id: RecordId(u64_at(b, 6)),
            sequence: Sequence(u64_at(b, 14)),
            branch: BranchId(u64_at(b, 22)),
            timestamp: Timestamp(u64_at(b, 30) as i64),
            record_type: String::from_utf8_lossy(&b[40..40 + kind]).into_owned(),
            payload: b[from..to].to_vec(),
            encoding,
            caused_by,
            linked_to,
        };
        Ok(Some((record, q + 4)))
    }

    fn each(&self, from: u64, f: &mut dyn FnMut(u64, Record) -> Result<()>) -> Result<()> {
        let (mut at, mut want) = (from, 64 << 20);
        while at < self.size {
            let b = self.read_at(at, want)?;
            let mut i = 0;
            while let Some((r, n)) = Self::parse(&b[i..], at + i as u64)? {
                f(at + i as u64, r)?;
                i += n;
            }
            if i == 0 {
                if at + b.len() as u64 == self.size {
                    return Err(bad(format!("records.log ends within the record at {at}; open the old store once with its own library, which mends that")));
                }
                want *= 2;
            } else {
                want = 64 << 20;
            }
            at += i as u64;
        }
        Ok(())
    }

    fn update(&self, off: u64) -> Result<StateUpdateRecord> {
        let mut want = 1 << 16;
        loop {
            let b = self.read_at(off, want)?;
            if let Some((r, _)) = Self::parse(&b, off)? {
                return StateUpdateRecord::decode(&r);
            }
            if off + b.len() as u64 >= self.size {
                return Err(bad(format!("the record at {off} of records.log is cut short")));
            }
            want *= 8;
        }
    }
}

/// What following the old rules needs of a state's newest version besides its value.
#[derive(Clone, Default)]
struct Since {
    id: u64,
    /// How long the list was at its last snapshot, if nothing before that has changed since.
    base: Option<u64>,
    tree: Option<Arc<TreeState>>,
    unreadable: bool,
}

struct Import<'a> {
    old: OldLog,
    inner: &'a mut Inner,
    kinds: HashMap<String, String>,
    /// Record ids by the offset of their update.
    ids: HashMap<u64, u64>,
    since: HashMap<(u64, u32), Since>,
    /// Each state's items by hash and length, so that a snapshot's are found again.
    held: HashMap<(u32, u64, u32), Entry>,
    sum: Summary,
}

enum Built {
    List(Vec<Vec<u8>>),
    Tree(TreeState),
    Value(Vec<u8>),
}

impl Import<'_> {
    fn add(&mut self, b: &mut Batch, state: u32, item: &[u8]) -> Entry {
        let e = Inner::add_item(b, item);
        self.held.insert((state, e.hash, e.len), e);
        e
    }

    fn entries(&mut self, l: &List) -> Result<Vec<Entry>> {
        let mut out = Vec::with_capacity(l.len() as usize);
        l.each(&mut self.inner.index, 0, l.len(), &mut |_, e| {
            out.push(e);
            Ok(())
        })?;
        Ok(out)
    }

    /// The old store's own way to a version: back to the last whole value, passing over the
    /// operations a delta snapshot stands for, then forward.
    fn walk(&mut self, off: u64) -> Result<Built> {
        self.sum.walked += 1;
        let (mut ops, mut next, mut behind) = (Vec::new(), Some(off), false);
        while let Some(at) = next {
            let u = self.old.update(at)?;
            next = u.prev_update_offset;
            match u.operation {
                StateOperation::Set(_) | StateOperation::Snapshot(_) => {
                    ops.push(u.operation);
                    break;
                }
                StateOperation::DeltaSnapshot(_) | StateOperation::TreeDeltaSnapshot(_) => {
                    behind = true;
                    ops.push(u.operation);
                }
                _ if behind => {}
                op => ops.push(op),
            }
        }
        let mut v = Built::List(Vec::new());
        for op in ops.into_iter().rev() {
            if let StateOperation::Set(b) | StateOperation::Snapshot(b) = op {
                v = Built::Value(b);
                continue;
            }
            let tree = matches!(op, StateOperation::TreeSet { .. } | StateOperation::TreeRemove { .. } | StateOperation::TreeBatch { .. } | StateOperation::TreeDeltaSnapshot(_));
            v = match v {
                Built::Value(b) if tree => Built::Tree(serde_json::from_slice(&b)?),
                Built::Value(b) => Built::List(array_items(&b)?.ok_or_else(|| bad("a list operation on a value that isn't a list".into()))?.into_iter().map(<[u8]>::to_vec).collect()),
                Built::List(l) if tree && l.is_empty() => Built::Tree(TreeState::new()),
                v => v,
            };
            match (&mut v, op) {
                (Built::List(l), StateOperation::Append(i)) => l.push(i),
                (Built::List(l), StateOperation::AppendMany(is)) => l.extend(is),
                (Built::List(l), StateOperation::DeltaSnapshot(b)) => l.extend(array_items(&b)?.unwrap_or_default().into_iter().map(<[u8]>::to_vec)),
                (Built::List(l), StateOperation::Edit { index, new_value }) => *l.get_mut(index).ok_or_else(|| bad("an edit past the end of a list".into()))? = new_value,
                (Built::List(l), StateOperation::Redact { start, end }) => {
                    let (s, e) = (start.min(l.len()), end.min(l.len()));
                    if s < e {
                        l.drain(s..e);
                    }
                }
                (Built::Tree(t), StateOperation::TreeSet { path, entry }) => {
                    t.insert(path, entry);
                }
                (Built::Tree(t), StateOperation::TreeRemove { path }) => {
                    t.remove(&path);
                }
                (Built::Tree(t), StateOperation::TreeBatch { ops } | StateOperation::TreeDeltaSnapshot(ops)) => apply_tree(t, ops),
                _ => return Err(bad(format!("an operation at {off} doesn't fit its state"))),
            }
        }
        Ok(v)
    }

    /// Makes a list say what `items` do, keeping the part of `was` that already does.
    fn relist(&mut self, b: &mut Batch, state: u32, was: Option<&List>, keep: usize, items: &[&[u8]]) -> Result<(Act, bool)> {
        let had = was.map(|l| self.entries(l)).transpose()?.unwrap_or_default();
        // The exact text counts, field order too: some snapshots sorted fields, and what the old
        // store reads from then on is their text.
        let old: Vec<(u64, u32)> = had.iter().map(|e| (e.hash, e.len)).collect();
        let mut new = old[..keep].to_vec();
        new.extend(items.iter().map(|i| (xxh3_64(i), i.len() as u32)));
        let start = old.iter().zip(&new).take_while(|(a, b)| a == b).count();
        let end = old[start..].iter().rev().zip(new[start..].iter().rev()).take_while(|(a, b)| a == b).count();
        if was.is_some() && start == old.len() && start == new.len() {
            self.sum.same += 1;
            return Ok((Act::Same, true));
        }
        let mut out = Vec::with_capacity(new.len() - start - end);
        for i in start..new.len() - end {
            out.push(match self.held.get(&(state, new[i].0, new[i].1)) {
                Some(e) => *e,
                None => self.add(b, state, items[i - keep]),
            });
        }
        Ok((Act::Splice { at: start as u64, del: (old.len() - start - end) as u64, items: out }, was.is_some()))
    }

    fn update(&mut self, off: u64, r: Record) -> Result<()> {
        let u = StateUpdateRecord::decode(&r)?;
        let branch = r.branch.0;
        let mut b = self.inner.log.batch()?;
        let s = match self.inner.state_ids.get(&u.state_id) {
            Some(s) => *s,
            None => {
                let s = self.inner.states.len() as u32;
                b.add(frame::STATE, &rmp_serde::to_vec(&(s, StateEntry { name: u.state_id.clone(), strategy: None }))?);
                s
            }
        };
        let kind = self.kinds.get(&u.state_id).cloned().unwrap_or_default();
        let prev = match u.prev_update_offset {
            None => Some(0),
            Some(p) => self.ids.get(&p).copied(),
        };
        let mut since = match prev {
            Some(0) => Since { base: Some(0), ..Default::default() },
            Some(p) => match self.since.get(&(branch, s)) {
                Some(x) if x.id == p => x.clone(),
                _ => self.since.values().find(|x| x.id == p).cloned().unwrap_or(Since { id: p, ..Default::default() }),
            },
            None => Since { unreadable: true, ..Default::default() },
        };
        let set = !matches!(u.operation, StateOperation::Snapshot(_));
        let whole = matches!(u.operation, StateOperation::Set(_) | StateOperation::Snapshot(_));
        if whole {
            since.unreadable = false;
        }
        let mut from = prev.unwrap_or(0);
        let version = if from == 0 { Arc::new(Version { id: 0, val: Val::None, since: 0 }) } else { self.inner.take_version(branch, s, from)? };
        let len = Inner::count(&version) as u64;
        let mut turned: Option<Vec<Entry>> = None;
        let listed = matches!(u.operation, StateOperation::Append(_) | StateOperation::AppendMany(_) | StateOperation::Edit { .. } | StateOperation::Redact { .. });
        if let (true, Val::Whole(w, _)) = (listed, &version.val) {
            let held = self.inner.whole(from, w)?;
            let items = array_items(&held)?.ok_or_else(|| bad(format!("the update at {off} changes a list that isn't one")))?;
            turned = Some(items.into_iter().map(|i| self.add(&mut b, s, i)).collect());
            from = 0;
            since.base = Some(len);
        }
        let mut splice = |at: u64, del: u64, new: Vec<Entry>| match turned.take() {
            None => Act::Splice { at, del, items: new },
            Some(mut all) => {
                all.splice(at as usize..(at + del) as usize, new);
                Act::Splice { at: 0, del: 0, items: all }
            }
        };
        let cur = if let Val::List(l) = &version.val { Some(l) } else { None };
        let files = match u.operation {
            StateOperation::TreeSet { .. } | StateOperation::TreeRemove { .. } | StateOperation::TreeBatch { .. } => self.inner.files_of(version.id, &version.val)?,
            _ => Vec::new(),
        };
        let (mut said, mut p1, mut p2) = (Said::Snapshot, 0, 0);
        let act = match u.operation {
            StateOperation::Append(i) => {
                said = Said::Append;
                checked(off, &i)?;
                let e = self.add(&mut b, s, &i);
                splice(len, 0, vec![e])
            }
            StateOperation::AppendMany(is) => {
                (said, p1) = (Said::AppendMany, is.len() as u64);
                is.iter().try_for_each(|i| checked(off, i))?;
                let es = is.iter().map(|i| self.add(&mut b, s, i)).collect();
                splice(len, 0, es)
            }
            StateOperation::Edit { index, new_value } => {
                (said, p1) = (Said::Edit, index as u64);
                if p1 >= len {
                    return Err(bad(format!("the update at {off} edits item {index} of a list of {len}")));
                }
                since.base = since.base.filter(|b| p1 >= *b);
                checked(off, &new_value)?;
                let e = self.add(&mut b, s, &new_value);
                splice(p1, 1, vec![e])
            }
            StateOperation::Redact { start, end } => {
                (said, p1, p2) = (Said::Redact, start as u64, end as u64);
                let (f, t) = (p1.min(len), p2.min(len));
                if f < t {
                    since.base = since.base.filter(|b| f >= *b);
                }
                splice(f, t.saturating_sub(f), vec![])
            }
            StateOperation::TreeSet { path, entry } => {
                said = Said::TreeSet;
                Act::Map(files.into_iter().chain([TreeOp::Set { path, entry }]).collect())
            }
            StateOperation::TreeRemove { path } => {
                said = Said::TreeRemove;
                Act::Map(files.into_iter().chain([TreeOp::Remove { path }]).collect())
            }
            StateOperation::TreeBatch { ops } => {
                (said, p1) = (Said::TreeBatch, ops.len() as u64);
                Act::Map(files.into_iter().chain(ops).collect())
            }
            StateOperation::DeltaSnapshot(v) => {
                let part = array_items(&v)?.unwrap_or_default();
                let (act, kept) = match (since.base, since.unreadable) {
                    (Some(base), false) => self.relist(&mut b, s, cur, base as usize, &part)?,
                    (_, true) => self.relist(&mut b, s, None, 0, &part)?,
                    (None, false) => {
                        let Built::List(all) = self.walk(off)? else { return Err(bad(format!("the snapshot at {off} isn't of a list"))) };
                        self.relist(&mut b, s, cur, 0, &all.iter().map(|i| &i[..]).collect::<Vec<_>>())?
                    }
                };
                if !kept {
                    from = 0;
                }
                since.base = None; // set below, from the length it comes to
                act
            }
            StateOperation::TreeDeltaSnapshot(ops) => {
                let new = match &since.tree {
                    Some(t) => {
                        let mut t = (**t).clone();
                        apply_tree(&mut t, ops);
                        t
                    }
                    None => match self.walk(off)? {
                        Built::Tree(t) => t,
                        _ => return Err(bad(format!("the snapshot at {off} isn't of a tree"))),
                    },
                };
                let act = self.remap(&version, &new);
                since.tree = Some(Arc::new(new));
                act
            }
            StateOperation::Set(v) | StateOperation::Snapshot(v) | StateOperation::Delta { new_value: v, .. } => {
                if set {
                    said = Said::Set;
                }
                let items = if kind == "append_log" { array_items(&v)? } else { None };
                if let Some(items) = items {
                    let (act, kept) = self.relist(&mut b, s, cur, 0, &items)?;
                    if !kept {
                        from = 0;
                    }
                    act
                } else if let (true, Some(new)) = (kind == "tree", as_tree(&v)) {
                    let act = self.remap(&version, &new);
                    if !matches!(version.val, Val::Map(_)) {
                        from = 0;
                    }
                    since.tree = Some(Arc::new(new));
                    act
                } else {
                    from = 0;
                    since.tree = serde_json::from_slice(&v).ok().map(Arc::new);
                    let n = array_items(&v).ok().flatten().map_or(0, |i| i.len());
                    Act::Whole(self.inner.store_whole(&mut b, &mut HashMap::new(), &v, false, &HashMap::new())?, n as u64)
                }
            }
            StateOperation::Field { .. } => return Err(bad(format!("the update at {off} is of a struct's field"))),
        };
        let snapshot = whole || matches!(said, Said::Snapshot);
        if since.unreadable {
            self.sum.unreadable += 1;
        }
        // `apply` takes the version from here.
        self.inner.at_hand = (from != 0).then_some(version);
        let id = r.id.0;
        b.add(frame::UPDATE, &Update { id, branch, seq: r.sequence.0, time: r.timestamp.0, state: s, from, prev: prev.unwrap_or(0), said, a: p1, b: p2, act }.encode());
        self.inner.commit(b, id)?;
        if snapshot && !since.unreadable {
            since.base = self.inner.heads[&branch][&s].version.as_ref().map(|v| Inner::count(v) as u64);
        }
        since.id = id;
        self.since.insert((branch, s), since);
        self.ids.insert(off, id);
        self.sum.updates += 1;
        Ok(())
    }

    fn remap(&mut self, was: &Version, new: &TreeState) -> Act {
        let empty = TreeState::new();
        let old = if let Val::Map(m) = &was.val { &**m } else { &empty };
        let gone = old.keys().filter(|k| !new.contains_key(*k)).map(|k| TreeOp::Remove { path: k.clone() });
        let set = new.iter().filter(|(k, e)| old.get(*k) != Some(e)).map(|(k, e)| TreeOp::Set { path: k.clone(), entry: e.clone() });
        let ops: Vec<TreeOp> = gone.chain(set).collect();
        if ops.is_empty() && matches!(was.val, Val::Map(_)) {
            self.sum.same += 1;
            return Act::Same;
        }
        Act::Map(ops)
    }
}

fn apply_tree(t: &mut TreeState, ops: Vec<TreeOp>) {
    for op in ops {
        match op {
            TreeOp::Set { path, entry } => {
                t.insert(path, entry);
            }
            TreeOp::Remove { path } => {
                t.remove(&path);
            }
        }
    }
}

/// Where an import stands, kept in the new store's folder: what the rest of the old log needs, and where
/// in the new log everything written after the import begins.
#[derive(Serialize, Deserialize)]
pub struct Progress {
    /// How much of the old log is in, and a hash of the last of it, which names this very log.
    old_size: u64,
    old_hash: String,
    /// A hash of the catalog the import was given, which has the old store's branches and heads.
    catalog: String,
    next_branch: u64,
    /// A hash of the names of the old store's blobs.
    blobs: String,
    pub segment: usize,
    pub off: u64,
    ids: Vec<(u64, u64)>,
    since: Vec<(u64, u32, u64, Option<u64>, bool)>,
}

pub fn progress_file(new: &Path) -> std::path::PathBuf {
    new.join("import.progress")
}

pub fn read_progress(new: &Path) -> Result<Progress> {
    Ok(rmp_serde::from_slice(&fs::read(progress_file(new))?)?)
}

impl Progress {
    /// Whether the store at `old`, whose catalog this is, is the one this import read, and nothing more.
    pub fn is_all_of(&self, old: &Path, catalog: &[u8]) -> Result<bool> {
        let file = File::open(old.join("records.log"))?;
        let size = file.metadata()?.len();
        Ok(size == self.old_size && blake3::hash(catalog).to_hex().as_str() == self.catalog && next_branch(old)? == self.next_branch && names_of_blobs(old)? == self.blobs && hash_of(&OldLog { file, size }, size)? == self.old_hash)
    }
}

/// The names of the states the old store holds values for, registered or not: those the new one has, where
/// there is one, and those in what the old log got since.
pub fn names(old: &Path, new: Option<&Path>) -> Result<std::collections::BTreeSet<String>> {
    let (mut names, mut from) = (std::collections::BTreeSet::new(), 0);
    if let Some(new) = new {
        from = read_progress(new)?.old_size;
        names.extend(Store::open(StoreConfig { path: new.into(), ..Default::default() })?.state_names());
    }
    let file = File::open(old.join("records.log"))?;
    let size = file.metadata()?.len();
    OldLog { file, size }.each(from, &mut |_, r| {
        if r.record_type == "state_update" {
            let id = StateUpdateRecord::decode(&r)?.state_id;
            if !names.contains(&id) {
                names.insert(id);
            }
        }
        Ok(())
    })?;
    Ok(names)
}

/// Whether anything was written to the store at `new` since its import. Opening and closing it leaves only empty commits,
/// and which fields are indexed says nothing of what is stored.
fn changed_since(new: &Path, p: &Progress) -> Result<bool> {
    let mut changed = false;
    Log::open(new, u64::MAX)?.replay(p.segment, p.off, &[], |frames, _| {
        changed |= frames.iter().any(|(kind, _, _)| *kind != frame::FIELD);
        Ok(())
    })?;
    Ok(changed)
}

/// Tells one log from another: a hash of all of a small one, and of a piece every 16 MiB and the end of a large one.
fn hash_of(log: &OldLog, size: u64) -> Result<String> {
    const STEP: u64 = 16 << 20;
    let piece = if size > 8 * STEP { 64 << 10 } else { STEP };
    let mut h = blake3::Hasher::new();
    for at in (0..size).step_by(STEP as usize).chain([size.saturating_sub(1 << 20)]) {
        h.update(&log.read_at(at, piece.max(if at + (1 << 20) == size { 1 << 20 } else { 0 }).min(size - at) as usize)?);
    }
    Ok(h.finalize().to_hex().to_string())
}

/// The folders of the old store's blobs, by the first two digits of what they hold.
fn shards(old: &Path) -> Result<Vec<std::path::PathBuf>> {
    let dir = old.join("blobs");
    let cannot = |p: &Path, e: std::io::Error| std::io::Error::new(e.kind(), format!("the old store's blobs can't be listed at {}: {e}", p.display()));
    let mut all = Vec::new();
    for e in fs::read_dir(&dir).map_err(|e| cannot(&dir, e))? {
        let p = e?.path();
        let named = p.file_name().is_some_and(|n| n.len() == 2 && n.to_string_lossy().chars().all(|c| c.is_ascii_hexdigit()));
        if named || p.is_dir() {
            fs::read_dir(&p).map_err(|e| cannot(&p, e))?;
            all.push(p);
        }
    }
    all.sort();
    Ok(all)
}

fn names_of_blobs(old: &Path) -> Result<String> {
    let mut h = blake3::Hasher::new();
    for shard in shards(old)? {
        let mut names = fs::read_dir(shard)?.map(|f| Ok(f?.file_name().to_string_lossy().into_owned())).collect::<Result<Vec<_>>>()?;
        names.retain(|n| n.len() == 64);
        names.sort();
        for n in names {
            h.update(n.as_bytes());
        }
    }
    Ok(h.finalize().to_hex().to_string())
}

/// The number the old store will give its next branch: one made and deleted since has left no other trace.
fn next_branch(old: &Path) -> Result<u64> {
    let b = fs::read(old.join("branches.bin"))?;
    let body = b.get(21..).filter(|_| b.starts_with(b"BRI\0\x01")).ok_or_else(|| bad("the old store's branches.bin isn't one this knows".into()))?;
    Ok(rmp_serde::from_slice::<(serde::de::IgnoredAny, serde::de::IgnoredAny, u64)>(body)?.2)
}

/// A list's item has to be one JSON value: joined with the others, half of one could pass for another list.
fn checked(off: u64, item: &[u8]) -> Result<()> {
    serde_json::from_slice::<serde_json::Value>(item).map_err(|e| bad(format!("the update at {off} puts something into a list that isn't JSON ({e})")))?;
    Ok(())
}

/// Imports the store at `old` into a new one at `new`, or with `rest`, what the old one got since
/// an import of it. Nothing may have been written to the new one in between. `say` hears of progress.
pub fn import(old: &Path, new: &Path, catalog: &[u8], rest: bool, say: &mut dyn FnMut(&str)) -> Result<Summary> {
    let c: Catalog = serde_json::from_slice(catalog)?;
    let config = StoreConfig { path: new.into(), ..Default::default() };
    let before = if rest { Some(read_progress(new)?) } else { None };
    if let Some(b) = &before {
        if changed_since(new, b)? {
            return Err(bad("the new store was written to since the import, so what the old one got can't follow".into()));
        }
    }
    let store = if rest { Store::open(config)? } else { Store::create(config)? };
    let mut inner = store.lock_inner();
    inner.log.sync_every(u32::MAX);
    for s in &c.states {
        let strategy = match s.strategy.as_str() {
            "append_log" => StateStrategy::AppendLog { delta_snapshot_every: 50, full_snapshot_every: 10 },
            "tree" => StateStrategy::Tree { delta_snapshot_every: 50, full_snapshot_every: 10 },
            "delta" => StateStrategy::Delta { snapshot_every: 50 },
            "snapshot" => StateStrategy::Snapshot,
            other => return Err(bad(format!("state '{}' is kept as '{other}', which can't be imported", s.id))),
        };
        if !inner.state_ids.get(&s.id).is_some_and(|i| inner.states[*i as usize].strategy.is_some()) {
            inner.put_state(&s.id, strategy)?;
        }
    }
    let file = File::open(old.join("records.log"))?;
    let size = file.metadata()?.len();
    let mut im = Import {
        old: OldLog { file, size },
        inner: &mut inner,
        kinds: c.states.iter().map(|s| (s.id.clone(), s.strategy.clone())).collect(),
        ids: HashMap::new(),
        since: HashMap::new(),
        held: HashMap::new(),
        sum: Summary::default(),
    };
    let known: HashSet<u64> = c.branches.iter().filter_map(|b| b.id.parse().ok()).collect();
    let mut deleted = HashSet::new();
    let log = OldLog { file: im.old.file.try_clone()?, size };
    let from = before.as_ref().map_or(0, |b| b.old_size);
    if let Some(b) = before {
        if size < b.old_size || hash_of(&log, b.old_size)? != b.old_hash {
            return Err(bad(format!("{} doesn't go on from the log that was imported", old.display())));
        }
        im.ids = b.ids.into_iter().collect();
        im.since = b.since.into_iter().map(|(b, s, id, base, unreadable)| ((b, s), Since { id, base, tree: None, unreadable })).collect();
    }
    // A number never goes to another branch, so one that has isn't of this store.
    for b in &c.branches {
        let ours = b.id.parse().ok().and_then(|id: u64| im.inner.branches.get(&id));
        if rest && ours.is_some_and(|o| o.name != b.name || o.created.0 != b.created) {
            return Err(bad(format!("{} has another branch {} than the store that was imported, so it isn't that one", old.display(), b.id)));
        }
    }
    log.each(from, &mut |off, r| {
        im.sum.records += 1;
        if im.sum.records % 200_000 == 0 {
            say(&format!("{} records, {:.1} of {:.1} GB", im.sum.records, off as f64 / 1e9, size as f64 / 1e9));
        }
        if !known.contains(&r.branch.0) {
            deleted.insert(r.branch.0);
        }
        if r.record_type == "state_update" {
            return im.update(off, r);
        }
        let ids = |v: Vec<RecordId>| v.into_iter().map(|i| i.0).collect();
        let p = Plain { id: r.id.0, branch: r.branch.0, seq: r.sequence.0, time: r.timestamp.0, kind: r.record_type, encoding: r.encoding, caused_by: ids(r.caused_by), linked_to: ids(r.linked_to), payload: r.payload };
        let mut b = im.inner.log.batch()?;
        b.add(frame::RECORD, &p.encode());
        im.inner.commit(b, p.id)
    })?;
    let Import { ids, since, mut sum, .. } = im;
    let mut heads: HashMap<u64, Vec<(u32, u64)>> = HashMap::new();
    for (b, state, off) in &c.heads {
        let id = *ids.get(off).ok_or_else(|| bad(format!("branch {b}'s head of '{state}' is at {off}, where there's no update")))?;
        heads.entry(*b).or_default().push((inner.state_ids[state], id));
    }
    let number = |s: &str| s.parse::<u64>().map_err(|_| bad(format!("a branch numbered '{s}'")));
    // A branch of the new store that the old one no longer has was deleted since; its name may be in use again.
    deleted.extend(inner.branches.keys().filter(|b| rest && !known.contains(b)));
    sum.deleted_branches = deleted.into_iter().collect();
    sum.deleted_branches.sort_unstable();
    for id in &sum.deleted_branches {
        inner.branch_change(&BranchChange::Gone(*id))?;
    }
    let mut branches = c.branches;
    branches.sort_by_key(|b| b.id.parse::<u64>().unwrap_or(0));
    for b in branches {
        let id = number(&b.id)?;
        let parent = b.parent_id.as_deref().map(number).transpose()?;
        let made = Branch { id: BranchId(id), name: b.name, head: Sequence(b.head), parent: parent.map(BranchId), branch_point: b.branch_point.map(Sequence), created: Timestamp(b.created) };
        let mut h = heads.remove(&id).unwrap_or_default();
        h.sort_unstable();
        let same = |b: &Branch| (b.head, b.parent, b.branch_point, b.created) == (made.head, made.parent, made.branch_point, made.created) && b.name == made.name;
        let has = inner.heads.get(&id).map_or(0, |x| x.len());
        if inner.branches.get(&id).is_some_and(same) && has == h.len() && h.iter().all(|(s, v)| inner.heads[&id].get(s).is_some_and(|x| x.id == *v)) {
            continue;
        }
        inner.branch_change(&BranchChange::Made(made, h))?;
    }
    let next = next_branch(old)?;
    if next > inner.next_branch {
        inner.branch_change(&BranchChange::Gone(next - 1))?;
    }
    let current = *inner.by_name.get(&c.current).ok_or_else(|| bad(format!("no branch '{}'", c.current)))?;
    inner.branch_change(&BranchChange::Current(current))?;
    say(&format!("records done: {} in {:.2} GB", sum.records, inner.log.size() as f64 / 1e9));
    drop(inner);
    blobs(old, &store, &mut sum, say)?;
    store.sync()?;
    let inner = store.lock_inner();
    let p = Progress {
        old_size: size,
        old_hash: hash_of(&log, size)?,
        catalog: blake3::hash(catalog).to_hex().to_string(),
        next_branch: next,
        blobs: names_of_blobs(old)?,
        segment: inner.log.segment(),
        off: inner.log.off,
        ids: ids.into_iter().collect(),
        since: since.into_iter().map(|((b, s), x)| (b, s, x.id, x.base, x.unreadable)).collect(),
    };
    // Only here is it said what of the store came from the import, so it has to be as safe as the store.
    let (at, staged) = (progress_file(new), new.join("import.progress.new"));
    let mut f = File::create(&staged)?;
    std::io::Write::write_all(&mut f, &rmp_serde::to_vec(&p)?)?;
    f.sync_all()?;
    fs::rename(&staged, &at)?;
    #[cfg(unix)]
    File::open(new)?.sync_all()?;
    drop(inner);
    Ok(sum)
}

fn blobs(old: &Path, store: &Store, sum: &mut Summary, say: &mut dyn FnMut(&str)) -> Result<()> {
    let read = |name: &str| -> Option<(String, u8, Vec<u8>)> {
        let b = fs::read(old.join("blobs").join(&name[..2]).join(name)).ok()?;
        if b.len() < 19 || &b[..4] != b"BLB\0" {
            return None;
        }
        let k = u16_at(&b, 5);
        Some((String::from_utf8(b.get(7..7 + k)?.to_vec()).ok()?, b[4], b.get(7 + k..b.len() - 4)?.to_vec()))
    };
    for shard in shards(old)? {
        for f in fs::read_dir(shard)? {
            let name = f?.file_name().to_string_lossy().into_owned();
            let Ok(hash) = Hash::from_hex(&name) else { continue };
            if store.blob_len(&hash)?.is_some() {
                continue;
            }
            let found = read(&name).and_then(|(kind, version, body)| {
                let content = if version == 1 {
                    body.get(8..)?.to_vec()
                } else {
                    let mut all = Vec::with_capacity(u64_at(body.get(..8)?, 0) as usize);
                    for h in body.get(12..)?.chunks(32) {
                        all.extend_from_slice(read(&hex::encode(h))?.2.get(8..)?);
                    }
                    all
                };
                (Hash::from_bytes(&content).to_string() == name).then_some((kind, content))
            });
            match found {
                None => sum.damaged_blobs.push(name),
                Some((kind, content)) => {
                    store.store_blob(&content, &kind)?;
                    sum.blobs += 1;
                    sum.blob_bytes += content.len() as u64;
                    if sum.blobs % 10_000 == 0 {
                        say(&format!("{} blobs, {:.1} GB", sum.blobs, sum.blob_bytes as f64 / 1e9));
                    }
                }
            }
        }
    }
    Ok(())
}
