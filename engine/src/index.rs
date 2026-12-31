//! What the log holds and where: derived, and rebuilt from the log whenever it is missing or damaged.
//!
//! New rows wait in memory and go to SQLite in batches, always after the log they describe is
//! durable, so the index can't point past the log. A store that stays small never gets an index
//! file: opening it replays its log.

use crate::codec::{Reader, Writer};
use crate::error::{Result, StoreError};
use crate::tree::{Entry, List, Node, Nodes};
use lru::LruCache;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Row {
    pub branch: u64,
    pub seq: u64,
    /// 0 for a state update, else the record type's number.
    pub kind: u32,
    pub state: u32,
    pub loc: u64,
    pub prev: u64,
}

#[derive(Clone)]
pub(crate) struct BlobRow {
    pub kind: String,
    pub len: u64,
    pub loc: u64,
}

#[derive(Default)]
pub(crate) struct Pending {
    pub rows: BTreeMap<u64, Row>,
    pub links: Vec<(u64, u64, u8)>,
    nodes: HashMap<u64, Arc<Node>>,
    checkpoints: HashMap<u64, Vec<u8>>,
    pub chunks: HashMap<[u8; 32], u64>,
    pub blobs: HashMap<[u8; 32], BlobRow>,
    bytes: usize,
}

pub(crate) struct Index {
    path: PathBuf,
    db: Option<Connection>,
    pub pending: Pending,
    next_node: u64,
    cache: LruCache<u64, Arc<Node>>,
    pub blob_count: u64,
    pub blob_bytes: u64,
    /// After a failed flush, how much must be waiting before the next try.
    wait_for: usize,
}

/// Where in the log an index stands, with the small tables the store keeps in memory.
pub(crate) struct Position {
    pub segment: usize,
    pub off: u64,
    pub last_id: u64,
    pub commits: u64,
    /// A hash of the log up to here, so that an index is only ever used with its own.
    pub chain: u64,
    pub catalog: Vec<u8>,
}

fn db(e: rusqlite::Error) -> StoreError {
    StoreError::Corruption(format!("the index: {e}. Delete index.db, and the next open rebuilds it from the log"))
}

fn sealed(mut b: Vec<u8>) -> Vec<u8> {
    b.extend_from_slice(&crc32fast::hash(&b).to_le_bytes());
    b
}

fn unseal(b: &[u8]) -> Result<&[u8]> {
    let (body, sum) = b.split_at_checked(b.len().wrapping_sub(4)).ok_or_else(damaged)?;
    if crc32fast::hash(body).to_le_bytes() == sum { Ok(body) } else { Err(damaged()) }
}

/// The same with a name in the sum, so that it's only read under that one.
fn sealed_as(name: &str, mut b: Vec<u8>) -> Vec<u8> {
    let sum = crc32fast::hash(&[name.as_bytes(), &b].concat());
    b.extend_from_slice(&sum.to_le_bytes());
    b
}

fn unseal_as<'a>(name: &str, b: &'a [u8]) -> Result<&'a [u8]> {
    let (body, sum) = b.split_at_checked(b.len().wrapping_sub(4)).ok_or_else(damaged)?;
    if crc32fast::hash(&[name.as_bytes(), body].concat()).to_le_bytes() == sum { Ok(body) } else { Err(damaged()) }
}

fn damaged() -> StoreError {
    StoreError::Corruption("the index is damaged. Delete index.db, and the next open rebuilds it from the log".into())
}

const FLUSH_BYTES: usize = 16 << 20;

impl Index {
    pub fn new(dir: &Path) -> Self {
        Index {
            path: dir.join("index.db"),
            db: None,
            pending: Pending::default(),
            next_node: 1,
            cache: LruCache::new(NonZeroUsize::new(16 << 10).expect("not zero")),
            blob_count: 0,
            blob_bytes: 0,
            wait_for: 0,
        }
    }

    pub fn exists(&self) -> bool {
        self.db.is_some()
    }

    /// Opens the index file if there is a readable one, and says where it stands.
    pub fn load(&mut self) -> Option<Position> {
        if !self.path.exists() {
            return None;
        }
        let read = || -> Result<(Connection, Position, [u64; 3])> {
            let c = Self::connect(&self.path)?;
            let (p, sum, n) = c
                .query_row("select segment,off,last_id,commits,catalog,next_node,blob_count,blob_bytes,sum,chain from meta", [], |r| {
                    Ok((
                        Position {
                            segment: r.get::<_, i64>(0)? as usize,
                            off: r.get::<_, i64>(1)? as u64,
                            last_id: r.get::<_, i64>(2)? as u64,
                            commits: r.get::<_, i64>(3)? as u64,
                            chain: r.get::<_, i64>(9)? as u64,
                            catalog: r.get(4)?,
                        },
                        r.get::<_, i64>(8)?,
                        [r.get::<_, i64>(5)? as u64, r.get::<_, i64>(6)? as u64, r.get::<_, i64>(7)? as u64],
                    ))
                })
                .map_err(db)?;
            if i64::from(crc32fast::hash(&p.catalog)) != sum {
                return Err(damaged());
            }
            Ok((c, p, n))
        };
        match read() {
            Ok((c, p, [node, count, bytes])) => {
                (self.db, self.next_node, self.blob_count, self.blob_bytes) = (Some(c), node, count, bytes);
                Some(p)
            }
            Err(error) => {
                tracing::warn!(%error, "the index can't be read; rebuilding it from the log");
                None
            }
        }
    }

    pub fn discard(&mut self) -> Result<()> {
        self.db = None;
        for end in ["", "-wal", "-shm", "-journal"] {
            let mut p = self.path.clone().into_os_string();
            p.push(end);
            match std::fs::remove_file(&p) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        let path = self.path.parent().expect("the index is in a directory").to_path_buf();
        *self = Self::new(&path);
        Ok(())
    }

    fn connect(path: &Path) -> Result<Connection> {
        let c = Connection::open(path).map_err(db)?;
        c.execute_batch(
            "pragma page_size=8192; pragma journal_mode=wal; pragma synchronous=normal; pragma cache_size=-32768;
             create table if not exists meta(k integer primary key,segment int,off int,last_id int,commits int,catalog blob,next_node int,blob_count int,blob_bytes int,sum int,chain int);
             create table if not exists rec(id integer primary key,b int,seq int,t int,s int,loc int,prev int);
             create index if not exists rec_bs on rec(b,s,seq);
             create index if not exists rec_b on rec(b,seq);
             create index if not exists rec_t on rec(t,id) where t<>0;
             create table if not exists link(dst int,src int,k int);
             create index if not exists link_d on link(dst,k);
             create table if not exists node(id integer primary key,d blob);
             create table if not exists ck(id integer primary key,d blob);
             create table if not exists chunk(h blob primary key,loc int) without rowid;
             create table if not exists blob(h blob primary key,t text,len int,loc int) without rowid;
             create table if not exists derived(n integer primary key,name text,d blob);",
        )
        .map_err(db)?;
        c.set_prepared_statement_cache_capacity(64);
        Ok(c)
    }

    /// Keeps something a caller derived from the store. It goes when the index does, and the index is
    /// never ahead of the log, so it can speak of places in the log.
    pub fn put_derived(&mut self, name: &str, data: &[u8], replace: bool) -> Result<()> {
        let c = self.db.as_mut().expect("the index was flushed just before");
        let tx = c.transaction().map_err(db)?;
        if replace {
            tx.execute("delete from derived where name=?", [name]).map_err(db)?;
        }
        tx.execute("insert into derived(name,d) values(?,?)", params![name, sealed_as(name, crate::codec::pack(data))]).map_err(db)?;
        tx.commit().map_err(db)
    }

    /// What was kept under a name, in order; nothing if any of it is damaged, since it can be derived again.
    pub fn derived(&self, name: &str) -> Result<Vec<Vec<u8>>> {
        let Some(c) = &self.db else { return Ok(vec![]) };
        let mut q = c.prepare_cached("select d from derived where name=? order by n").map_err(db)?;
        let rows = q.query_map([name], |r| r.get::<_, Vec<u8>>(0)).map_err(db)?.collect::<rusqlite::Result<Vec<_>>>().map_err(db)?;
        Ok(rows.into_iter().map(|d| crate::codec::unpack(unseal_as(name, &d)?)).collect::<Result<Vec<_>>>().unwrap_or_default())
    }

    pub fn due(&self, rows: usize) -> bool {
        self.pending.bytes >= self.wait_for && (self.pending.rows.len() >= rows || self.pending.bytes >= FLUSH_BYTES || self.pending.chunks.len() >= rows)
    }

    pub fn note(&mut self, bytes: usize) {
        self.pending.bytes += bytes;
    }

    /// Writes what is pending. The log must already be durable up to `at`.
    pub fn flush(&mut self, at: &Position) -> Result<()> {
        if self.db.is_none() {
            self.db = Some(Self::connect(&self.path)?);
        }
        let c = self.db.as_mut().expect("connected above");
        let p = &self.pending;
        let run = |c: &mut Connection| -> rusqlite::Result<()> {
            let tx = c.transaction()?;
            {
                let mut q = tx.prepare_cached("insert into rec values(?,?,?,?,?,?,?)")?;
                for (id, r) in &p.rows {
                    q.execute(params![*id as i64, r.branch as i64, r.seq as i64, r.kind, r.state, r.loc as i64, r.prev as i64])?;
                }
                let mut q = tx.prepare_cached("insert into link values(?,?,?)")?;
                for (dst, src, k) in &p.links {
                    q.execute(params![*dst as i64, *src as i64, k])?;
                }
                let mut q = tx.prepare_cached("insert into node values(?,?)")?;
                let mut ids: Vec<_> = p.nodes.keys().copied().collect();
                ids.sort_unstable();
                for id in ids {
                    q.execute(params![id as i64, sealed(p.nodes[&id].encode())])?;
                }
                let mut q = tx.prepare_cached("insert into ck values(?,?)")?;
                for (id, d) in &p.checkpoints {
                    q.execute(params![*id as i64, sealed(d.clone())])?;
                }
                let mut q = tx.prepare_cached("insert or replace into chunk values(?,?)")?;
                for (h, loc) in &p.chunks {
                    q.execute(params![&h[..], *loc as i64])?;
                }
                let mut q = tx.prepare_cached("insert or replace into blob values(?,?,?,?)")?;
                for (h, b) in &p.blobs {
                    q.execute(params![&h[..], b.kind, b.len as i64, b.loc as i64])?;
                }
                tx.prepare_cached("insert or replace into meta values(0,?,?,?,?,?,?,?,?,?,?)")?.execute(params![
                    at.segment as i64,
                    at.off as i64,
                    at.last_id as i64,
                    at.commits as i64,
                    at.catalog,
                    self.next_node as i64,
                    self.blob_count as i64,
                    self.blob_bytes as i64,
                    i64::from(crc32fast::hash(&at.catalog)),
                    at.chain as i64
                ])?;
            }
            tx.commit()
        };
        if let Err(e) = run(c) {
            self.wait_for = p.bytes * 2;
            return Err(db(e));
        }
        self.wait_for = 0;
        let done = std::mem::take(&mut self.pending);
        for (id, n) in done.nodes {
            self.cache.put(id, n);
        }
        Ok(())
    }

    fn row_of(r: &rusqlite::Row) -> rusqlite::Result<(u64, Row)> {
        let n = |i| r.get::<_, i64>(i).map(|v| v as u64);
        Ok((n(0)?, Row { branch: n(1)?, seq: n(2)?, kind: n(3)? as u32, state: n(4)? as u32, loc: n(5)?, prev: n(6)? }))
    }

    pub fn row(&self, id: u64) -> Result<Option<Row>> {
        if let Some(r) = self.pending.rows.get(&id) {
            return Ok(Some(*r));
        }
        let Some(c) = &self.db else { return Ok(None) };
        c.prepare_cached("select * from rec where id=?").and_then(|mut q| q.query_row([id as i64], Self::row_of).optional()).map(|r| r.map(|r| r.1)).map_err(db)
    }

    /// The newest update of a state on one branch, no later than `seq` and no newer than `id`.
    pub fn update_at(&self, branch: u64, state: u32, seq: u64, id: u64) -> Result<Option<u64>> {
        if let Some((&id, _)) = self.pending.rows.range(..=id).rev().find(|(_, r)| r.branch == branch && r.state == state && r.kind == 0 && r.seq <= seq) {
            return Ok(Some(id));
        }
        self.one("select id from rec where b=? and s=? and seq<=? and t=0 order by seq desc limit 1", &[branch as i64, i64::from(state), seq.min(i64::MAX as u64) as i64])
    }

    /// The next update of a state on one branch after a sequence.
    pub fn update_after(&self, branch: u64, state: u32, seq: u64) -> Result<Option<u64>> {
        if let Some(id) = self.one("select id from rec where b=? and s=? and seq>? and t=0 order by seq limit 1", &[branch as i64, i64::from(state), seq.min(i64::MAX as u64) as i64])? {
            return Ok(Some(id));
        }
        Ok(self.pending.rows.iter().find(|(_, r)| r.branch == branch && r.state == state && r.kind == 0 && r.seq > seq).map(|(id, _)| *id))
    }

    /// The oldest update of a state on one branch.
    pub fn first_update(&self, branch: u64, state: u32) -> Result<Option<u64>> {
        if let Some(id) = self.one("select id from rec where b=? and s=? and t=0 order by seq limit 1", &[branch as i64, i64::from(state)])? {
            return Ok(Some(id));
        }
        Ok(self.pending.rows.iter().find(|(_, r)| r.branch == branch && r.state == state && r.kind == 0).map(|(id, _)| *id))
    }

    fn one(&self, sql: &str, args: &[i64]) -> Result<Option<u64>> {
        let Some(c) = &self.db else { return Ok(None) };
        c.prepare_cached(sql)
            .and_then(|mut q| q.query_row(rusqlite::params_from_iter(args), |r| r.get::<_, i64>(0)).optional())
            .map(|v| v.map(|v| v as u64))
            .map_err(db)
    }

    pub fn ids_of_kind(&self, kind: u32) -> Result<Vec<u64>> {
        let mut out = self.many("select id from rec where t=? order by id", &[i64::from(kind)])?;
        out.extend(self.pending.rows.iter().filter(|(_, r)| r.kind == kind).map(|(id, _)| *id));
        Ok(out)
    }

    fn many(&self, sql: &str, args: &[i64]) -> Result<Vec<u64>> {
        let Some(c) = &self.db else { return Ok(Vec::new()) };
        c.prepare_cached(sql)
            .and_then(|mut q| q.query_map(rusqlite::params_from_iter(args), |r| r.get::<_, i64>(0).map(|v| v as u64))?.collect())
            .map_err(db)
    }

    /// A branch's own records in a range, in the order asked for, as (id, row).
    pub fn range(&self, branch: u64, from: u64, to: u64, limit: usize, reverse: bool, kinds: Option<&[u32]>) -> Result<Vec<(u64, Row)>> {
        let wanted = |r: &Row| kinds.is_none_or(|k| k.contains(&r.kind));
        let waiting: Vec<(u64, Row)> = self.pending.rows.iter().filter(|(_, r)| r.branch == branch && r.seq >= from && r.seq <= to && wanted(r)).map(|(i, r)| (*i, *r)).collect();
        let mut out = Vec::new();
        if reverse {
            out.extend(waiting.iter().rev().take(limit).copied());
        }
        if let Some(c) = &self.db {
            if out.len() < limit {
                let sql = if reverse { "select * from rec where b=? and seq between ? and ? order by seq desc" } else { "select * from rec where b=? and seq between ? and ? order by seq" };
                let clamp = |v: u64| v.min(i64::MAX as u64) as i64;
                let mut q = c.prepare_cached(sql).map_err(db)?;
                let mut rows = q.query(params![branch as i64, clamp(from), clamp(to)]).map_err(db)?;
                while out.len() < limit {
                    let Some(r) = rows.next().map_err(db)? else { break };
                    let r = Self::row_of(r).map_err(db)?;
                    if wanted(&r.1) {
                        out.push(r);
                    }
                }
            }
        }
        if !reverse {
            let room = limit - out.len();
            out.extend(waiting.into_iter().take(room));
        }
        Ok(out)
    }

    pub fn links(&self, dst: u64, kind: u8) -> Result<Vec<u64>> {
        let mut out = self.many("select src from link where dst=? and k=? order by src", &[dst as i64, i64::from(kind)])?;
        out.extend(self.pending.links.iter().filter(|l| l.0 == dst && l.2 == kind).map(|l| l.1));
        Ok(out)
    }

    pub fn chunk(&self, h: &[u8; 32]) -> Result<Option<u64>> {
        if let Some(l) = self.pending.chunks.get(h) {
            return Ok(Some(*l));
        }
        let Some(c) = &self.db else { return Ok(None) };
        c.prepare_cached("select loc from chunk where h=?").and_then(|mut q| q.query_row([&h[..]], |r| r.get::<_, i64>(0)).optional()).map(|v| v.map(|v| v as u64)).map_err(db)
    }

    pub fn blob(&self, h: &[u8; 32]) -> Result<Option<BlobRow>> {
        if let Some(b) = self.pending.blobs.get(h) {
            return Ok(Some(b.clone()));
        }
        let Some(c) = &self.db else { return Ok(None) };
        c.prepare_cached("select t,len,loc from blob where h=?")
            .and_then(|mut q| q.query_row([&h[..]], |r| Ok(BlobRow { kind: r.get(0)?, len: r.get::<_, i64>(1)? as u64, loc: r.get::<_, i64>(2)? as u64 })).optional())
            .map_err(db)
    }

    pub fn put_checkpoint(&mut self, id: u64, list: std::result::Result<&List, Vec<u8>>) {
        let mut w = Writer::default();
        match list {
            Ok(l) => {
                w.u(0);
                w.u(l.root);
                w.u(u64::from(l.depth));
                w.u(l.count);
                crate::tree::put_entries(&mut w, &l.tail);
            }
            Err(map) => {
                w.u(1);
                w.raw(&crate::codec::pack(&map));
            }
        }
        self.pending.bytes += w.0.len();
        self.pending.checkpoints.insert(id, w.0);
    }

    /// A version's saved value, if it has one: a list, or a map's JSON.
    pub fn checkpoint(&self, id: u64) -> Result<Option<std::result::Result<List, Vec<u8>>>> {
        let held;
        let body: &[u8] = if let Some(b) = self.pending.checkpoints.get(&id) {
            b
        } else {
            let Some(c) = &self.db else { return Ok(None) };
            let found: Option<Vec<u8>> = c.prepare_cached("select d from ck where id=?").and_then(|mut q| q.query_row([id as i64], |r| r.get(0)).optional()).map_err(db)?;
            let Some(b) = found else { return Ok(None) };
            held = b;
            unseal(&held)?
        };
        let mut r = Reader(body);
        Ok(Some(if r.u()? == 0 {
            Ok(List { root: r.u()?, depth: r.u()? as u32, count: r.u()?, tail: crate::tree::get_entries(&mut r)? as Vec<Entry> })
        } else {
            Err(crate::codec::unpack(r.0)?)
        }))
    }
}

impl Nodes for Index {
    fn node(&mut self, id: u64) -> Result<Arc<Node>> {
        if let Some(n) = self.pending.nodes.get(&id) {
            return Ok(Arc::clone(n));
        }
        if let Some(n) = self.cache.get(&id) {
            return Ok(Arc::clone(n));
        }
        let c = self.db.as_ref().ok_or_else(damaged)?;
        let b: Vec<u8> = c.prepare_cached("select d from node where id=?").and_then(|mut q| q.query_row([id as i64], |r| r.get(0))).map_err(db)?;
        let n = Arc::new(Node::decode(unseal(&b)?)?);
        self.cache.put(id, Arc::clone(&n));
        Ok(n)
    }
    fn save(&mut self, node: Node) -> u64 {
        let id = self.next_node;
        self.next_node += 1;
        self.pending.bytes += 1536;
        self.pending.nodes.insert(id, Arc::new(node));
        id
    }
}
