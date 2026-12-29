//! A list version: a persistent counted tree plus a short tail. Nodes are never changed; an edit
//! writes the path to it again, so versions share everything they have in common.

use crate::codec::{Reader, Writer};
use crate::error::Result;
use std::sync::Arc;

pub(crate) const FANOUT: usize = 64;

/// One list item: where its bytes are in the log, how many, and their hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub loc: u64,
    pub len: u32,
    pub hash: u64,
}

pub(crate) enum Node {
    Leaf(Vec<Entry>),
    Inner(Vec<(u64, u64)>),
}

pub(crate) trait Nodes {
    fn node(&mut self, id: u64) -> Result<Arc<Node>>;
    fn save(&mut self, node: Node) -> u64;
}

#[derive(Clone, Debug, Default)]
pub(crate) struct List {
    pub root: u64,
    pub depth: u32,
    pub count: u64,
    pub tail: Vec<Entry>,
}

pub(crate) fn put_entries(w: &mut Writer, es: &[Entry]) {
    w.u(es.len() as u64);
    for e in es {
        w.u(e.loc);
        w.u(u64::from(e.len));
        w.raw(&e.hash.to_le_bytes());
    }
}

pub(crate) fn get_entries(r: &mut Reader) -> Result<Vec<Entry>> {
    let n = r.u()? as usize;
    let mut out = Vec::with_capacity(n.min(1 << 20));
    for _ in 0..n {
        out.push(Entry { loc: r.u()?, len: r.u()? as u32, hash: u64::from_le_bytes(r.take(8)?.try_into().expect("eight bytes")) });
    }
    Ok(out)
}

impl Node {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        match self {
            Node::Leaf(es) => {
                w.u(0);
                put_entries(&mut w, es);
            }
            Node::Inner(ks) => {
                w.u(1);
                w.u(ks.len() as u64);
                for &(id, n) in ks {
                    w.u(id);
                    w.u(n);
                }
            }
        }
        w.0
    }
    pub fn decode(b: &[u8]) -> Result<Self> {
        let mut r = Reader(b);
        Ok(if r.u()? == 0 {
            Node::Leaf(get_entries(&mut r)?)
        } else {
            let n = r.u()? as usize;
            let mut ks = Vec::with_capacity(n.min(FANOUT));
            for _ in 0..n {
                ks.push((r.u()?, r.u()?));
            }
            Node::Inner(ks)
        })
    }
}

fn group(s: &mut dyn Nodes, kids: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    kids.chunks(FANOUT).map(|g| (s.save(Node::Inner(g.to_vec())), g.iter().map(|k| k.1).sum())).collect()
}

fn leaves(s: &mut dyn Nodes, es: &[Entry]) -> Vec<(u64, u64)> {
    es.chunks(FANOUT).map(|g| (s.save(Node::Leaf(g.to_vec())), g.len() as u64)).collect()
}

fn splice_node(s: &mut dyn Nodes, id: u64, depth: u32, count: u64, at: u64, del: u64, ins: &[Entry]) -> Result<Vec<(u64, u64)>> {
    if depth == 0 {
        if id == 0 {
            return Ok(leaves(s, ins));
        }
        if at == count && del == 0 && count == FANOUT as u64 {
            let mut out = vec![(id, count)];
            out.extend(leaves(s, ins));
            return Ok(out);
        }
        let node = s.node(id)?;
        let Node::Leaf(es) = &*node else { return Err(shape()) };
        let (at, end) = (at as usize, (at + del) as usize);
        if end > es.len() {
            return Err(shape());
        }
        let all: Vec<Entry> = es[..at].iter().chain(ins).chain(&es[end..]).copied().collect();
        return Ok(leaves(s, &all));
    }
    let node = s.node(id)?;
    let Node::Inner(kids) = &*node else { return Err(shape()) };
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(kids.len() + 2);
    let (mut from, mut placed) = (0u64, ins.is_empty());
    for (i, &(kid, n)) in kids.iter().enumerate() {
        let to = from + n;
        let here = !placed && at >= from && (at < to || i + 1 == kids.len());
        let (cut_from, cut_to) = (at.max(from), (at + del).min(to));
        if here || cut_from < cut_to {
            out.extend(splice_node(s, kid, depth - 1, n, cut_from.min(to) - from, cut_to.saturating_sub(cut_from), if here { ins } else { &[] })?);
            placed |= here;
        } else {
            out.push((kid, n));
        }
        from = to;
    }
    // Join small neighbours, so removals don't leave a trail of tiny leaves.
    if depth == 1 && del > 0 {
        let mut i = 0;
        while i + 1 < out.len() {
            if out[i].1 + out[i + 1].1 <= FANOUT as u64 && out[i].1.min(out[i + 1].1) < FANOUT as u64 / 2 {
                let (a, b) = (s.node(out[i].0)?, s.node(out[i + 1].0)?);
                let (Node::Leaf(a), Node::Leaf(b)) = (&*a, &*b) else { return Err(shape()) };
                let joined = [&a[..], &b[..]].concat();
                let n = joined.len() as u64;
                out[i] = (s.save(Node::Leaf(joined)), n);
                out.remove(i + 1);
            } else {
                i += 1;
            }
        }
    }
    Ok(group(s, out))
}

fn shape() -> crate::error::StoreError {
    crate::error::StoreError::Corruption("a list's index doesn't fit together; delete index.db, and the next open rebuilds it from the log".into())
}

impl List {
    pub fn len(&self) -> u64 {
        self.count + self.tail.len() as u64
    }

    fn splice_tree(&mut self, s: &mut dyn Nodes, at: u64, del: u64, ins: &[Entry]) -> Result<()> {
        if self.root == 0 && ins.is_empty() {
            return Ok(());
        }
        let mut out = splice_node(s, self.root, self.depth, self.count, at, del, ins)?;
        self.count = self.count + ins.len() as u64 - del;
        if out.is_empty() {
            (self.root, self.depth) = (0, 0);
            return Ok(());
        }
        while out.len() > 1 {
            out = group(s, out);
            self.depth += 1;
        }
        self.root = out[0].0;
        // A tree that shrank keeps no chain of single children.
        while self.depth > 0 {
            let node = s.node(self.root)?;
            match &*node {
                Node::Inner(k) if k.len() == 1 => {
                    self.root = k[0].0;
                    self.depth -= 1;
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// Whether a splice touches the tree, or fills the tail so that it must move there.
    pub fn needs_nodes(&self, at: u64, del: u64, ins: usize) -> bool {
        at < self.count || ins > FANOUT || self.tail.len() - del.min(self.tail.len() as u64) as usize + ins >= FANOUT
    }

    pub fn splice(&mut self, s: &mut dyn Nodes, at: u64, del: u64, ins: &[Entry]) -> Result<()> {
        if at + del > self.len() {
            return Err(shape());
        }
        if at >= self.count && ins.len() <= FANOUT {
            let i = (at - self.count) as usize;
            self.tail.splice(i..i + del as usize, ins.iter().copied());
            let full = self.tail.len() / FANOUT * FANOUT;
            if full > 0 {
                let rest = self.tail.split_off(full);
                let moved = std::mem::replace(&mut self.tail, rest);
                self.splice_tree(s, self.count, 0, &moved)?;
            }
            return Ok(());
        }
        if !self.tail.is_empty() && at + del.max(1) > self.count {
            let tail = std::mem::take(&mut self.tail);
            self.splice_tree(s, self.count, 0, &tail)?;
        }
        self.splice_tree(s, at, del, ins)
    }

    /// Entries `from..to`, in order.
    pub fn each(&self, s: &mut dyn Nodes, from: u64, to: u64, f: &mut dyn FnMut(u64, Entry) -> Result<()>) -> Result<()> {
        fn walk(s: &mut dyn Nodes, id: u64, base: u64, from: u64, to: u64, f: &mut dyn FnMut(u64, Entry) -> Result<()>) -> Result<()> {
            match &*s.node(id)? {
                Node::Leaf(es) => {
                    for (i, e) in es.iter().enumerate() {
                        let at = base + i as u64;
                        if at >= from && at < to {
                            f(at, *e)?;
                        }
                    }
                }
                Node::Inner(kids) => {
                    let mut at = base;
                    for &(kid, n) in kids {
                        if at >= to {
                            break;
                        }
                        if at + n > from {
                            walk(s, kid, at, from, to, f)?;
                        }
                        at += n;
                    }
                }
            }
            Ok(())
        }
        if self.root != 0 && from < self.count {
            walk(s, self.root, 0, from, to, f)?;
        }
        for (i, e) in self.tail.iter().enumerate() {
            let at = self.count + i as u64;
            if at >= from && at < to {
                f(at, *e)?;
            }
        }
        Ok(())
    }

    /// The leaves in order, each with the position of its first entry.
    pub fn leaves(&self, s: &mut dyn Nodes) -> Result<Vec<(u64, u64)>> {
        fn walk(s: &mut dyn Nodes, id: u64, depth: u32, base: &mut u64, n: u64, out: &mut Vec<(u64, u64)>) -> Result<()> {
            if depth == 0 {
                out.push((*base, id));
                *base += n;
                return Ok(());
            }
            let node = s.node(id)?;
            let Node::Inner(kids) = &*node else { return Err(shape()) };
            for &(kid, n) in kids {
                walk(s, kid, depth - 1, base, n, out)?;
            }
            Ok(())
        }
        let mut out = Vec::new();
        if self.root != 0 {
            walk(s, self.root, self.depth, &mut 0, self.count, &mut out)?;
        }
        Ok(out)
    }
}
