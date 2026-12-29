//! A repeatable random workload and the plain model it must agree with.
#![allow(dead_code)]
use chronicle::*;
use std::collections::BTreeMap;
use std::path::Path;

pub const SMALL: Tuning = Tuning { segment_bytes: 300_000, index_from: 60_000, flush_rows: 250 };

pub fn open(dir: &Path) -> Store {
    for _ in 0..200 {
        match Store::open_tuned(StoreConfig { path: dir.into(), ..Default::default() }, SMALL) {
            // A child that another test thread is starting holds a copy of every open lock until it is running.
            Err(StoreError::Locked) => std::thread::sleep(std::time::Duration::from_millis(5)),
            other => return other.unwrap(),
        }
    }
    panic!("{} stays locked", dir.display());
}

#[derive(Clone, Default, PartialEq, Debug)]
pub struct States {
    pub list: Option<Vec<String>>,
    pub value: Option<String>,
    pub tree: Option<BTreeMap<String, TreeEntry>>,
}

pub struct Work {
    r: u32,
    pub steps: u64,
    n: u64,
    /// By branch id: name, head sequence, states, and the states after each sequence the branch has had.
    pub branches: BTreeMap<u64, (String, u64, States)>,
    /// (branch id, sequence, states then)
    pub past: Vec<(u64, u64, States)>,
    pub records: u64,
    next_branch: u64,
    pub blobs: Vec<(Hash, Vec<u8>)>,
}

impl Work {
    pub fn new(seed: u32) -> Self {
        Work { r: seed, steps: 0, n: 0, branches: BTreeMap::from([(1, ("main".into(), 0, States::default()))]), past: vec![], records: 0, next_branch: 2, blobs: vec![] }
    }
    fn r(&mut self, n: usize) -> usize {
        self.r = self.r.wrapping_mul(1_103_515_245).wrapping_add(12345);
        (self.r >> 8) as usize % n.max(1)
    }
    fn text(&mut self) -> String {
        self.n += 1;
        let n = self.r(if self.n % 40 == 0 { 9000 } else { 400 });
        format!("{{\"n\":{},\"t\":\"é{}\",\"c\":\"ch{}\"}}", self.n, "z".repeat(n), self.n % 7)
    }
    fn wrote(&mut self, b: u64) {
        self.records += 1;
        let e = self.branches.get_mut(&b).unwrap();
        e.1 += 1;
        let (seq, st) = (e.1, e.2.clone());
        if self.r(60) == 0 {
            self.past.push((b, seq, st));
        }
    }
    /// One step, on the model and, if there is one, the store.
    pub fn step(&mut self, s: Option<&Store>) {
        self.steps += 1;
        if self.steps <= 3 {
            let (id, strategy) = [
                ("list", StateStrategy::AppendLog { delta_snapshot_every: 50, full_snapshot_every: 10 }),
                ("value", StateStrategy::Snapshot),
                ("tree", StateStrategy::Tree { delta_snapshot_every: 50, full_snapshot_every: 10 }),
            ][self.steps as usize - 1]
                .clone();
            if let Some(s) = s {
                s.register_state(StateRegistration { id: id.into(), strategy, initial_value: None }).unwrap();
            }
            return;
        }
        let ids: Vec<u64> = self.branches.keys().copied().collect();
        let b = ids[self.r(ids.len())];
        let x = self.r(100);
        let len = self.branches[&b].2.list.as_ref().map_or(0, |l| l.len());
        let up = |s: Option<&Store>, st: &str, op: StateOperation| {
            if let Some(s) = s {
                s.update_state_on(BranchId(b), st, op).unwrap();
            }
        };
        match x {
            0..=49 => {
                let t = self.text();
                up(s, "list", StateOperation::Append(t.clone().into()));
                self.branches.get_mut(&b).unwrap().2.list.get_or_insert_default().push(t);
            }
            50..=53 => {
                let k = 1 + self.r(90);
                let ts: Vec<String> = (0..k).map(|_| self.text()).collect();
                up(s, "list", StateOperation::AppendMany(ts.iter().map(|t| t.clone().into()).collect()));
                self.branches.get_mut(&b).unwrap().2.list.get_or_insert_default().extend(ts);
            }
            54..=60 if len > 0 => {
                let i = if self.r(3) > 0 { len - 1 - self.r(80.min(len)) } else { self.r(len) };
                let t = self.text();
                up(s, "list", StateOperation::Edit { index: i, new_value: t.clone().into() });
                self.branches.get_mut(&b).unwrap().2.list.as_mut().unwrap()[i] = t;
            }
            61..=68 => {
                let start = if self.r(3) > 0 { len.saturating_sub(self.r(80)) } else { self.r(len + 5) };
                let most = if self.r(5) == 0 { 200 } else { 4 };
                let end = start + self.r(most);
                up(s, "list", StateOperation::Redact { start, end });
                let l = self.branches.get_mut(&b).unwrap().2.list.get_or_insert_default();
                l.drain(start.min(l.len())..end.min(l.len()));
            }
            69..=70 => {
                // A whole list set over the old one: some of it kept, some changed.
                let mut l = self.branches[&b].2.list.clone().unwrap_or_default();
                let at = self.r(l.len() + 1);
                let cut = self.r(10).min(l.len() - at);
                let new: Vec<String> = (0..self.r(100)).map(|_| self.text()).collect();
                l.splice(at..at + cut, new);
                up(s, "list", StateOperation::Set(format!("[{}]", l.join(",")).into()));
                self.branches.get_mut(&b).unwrap().2.list = Some(l);
            }
            71..=79 => {
                let k = self.r(12000);
                self.n += 1;
                let v = format!("{{\"v\":{},\"pad\":\"{}\"}}", self.n, (0..k / 10).map(|i| format!("{:010}", i * 7919)).collect::<String>());
                up(s, "value", StateOperation::Set(v.clone().into()));
                self.branches.get_mut(&b).unwrap().2.value = Some(v);
            }
            80..=91 => {
                let path = format!("d{}/f{}", self.r(9), self.r(300));
                let e = TreeEntry { blob_hash: format!("{:064x}", self.n), size: self.n, mode: 0o644 };
                self.n += 1;
                let gone = self.r(5) == 0;
                up(s, "tree", if gone { StateOperation::TreeRemove { path: path.clone() } } else { StateOperation::TreeSet { path: path.clone(), entry: e.clone() } });
                let t = self.branches.get_mut(&b).unwrap().2.tree.get_or_insert_default();
                if gone {
                    t.remove(&path);
                } else {
                    t.insert(path, e);
                }
            }
            92..=93 => {
                let t = self.text();
                if let Some(s) = s {
                    s.append_on(BranchId(b), RecordInput::raw("note", t.into())).unwrap();
                }
            }
            94..=95 => {
                let len = self.r(20000);
                let c: Vec<u8> = (0..len).map(|i| (i / 13 % 251) as u8 ^ self.n as u8).collect();
                self.n += 1;
                let h = match s {
                    Some(s) => s.store_blob(&c, "application/json").unwrap(),
                    None => Hash::from_bytes(&c),
                };
                self.blobs.push((h, c));
                return;
            }
            96..=97 if self.branches.len() < 12 => {
                let name = format!("b{}", self.next_branch);
                let pick = self.r(self.past.len());
                let old = (self.r(2) == 0).then(|| self.past.get(pick).cloned()).flatten().filter(|p| self.branches.contains_key(&p.0));
                let (from, seq, st) = old.clone().unwrap_or_else(|| (b, self.branches[&b].1, self.branches[&b].2.clone()));
                if let Some(s) = s {
                    let parent = &self.branches[&from].0;
                    let made = if old.is_some() { s.create_branch_at(&name, parent, Sequence(seq)) } else { s.create_branch(&name, Some(parent)) }.unwrap();
                    assert_eq!((made.id.0, made.head.0), (self.next_branch, seq));
                }
                self.branches.insert(self.next_branch, (name, seq, st));
                self.next_branch += 1;
                return;
            }
            98 if self.branches.len() > 6 && b != 1 => {
                if let Some(s) = s {
                    s.delete_branch(&self.branches[&b].0).unwrap();
                }
                self.branches.remove(&b);
                self.past.retain(|p| p.0 != b);
                return;
            }
            _ => {
                if let Some(s) = s {
                    s.compact_state_on(BranchId(b), "list").unwrap();
                }
                if self.branches[&b].2.list.is_none() {
                    return;
                }
            }
        }
        self.wrote(b);
    }

    pub fn check(&self, s: &Store, what: &str) {
        let same = |get: &dyn Fn(&str) -> Option<Vec<u8>>, st: &States, at: String| {
            let text = |b: Option<Vec<u8>>| b.map(|b| String::from_utf8(b).unwrap());
            assert!(text(get("list")) == st.list.as_ref().map(|l| format!("[{}]", l.join(","))), "{what}: list {at}");
            assert!(text(get("value")) == st.value, "{what}: value {at}");
            assert!(get("tree").map(|b| serde_json::from_slice::<BTreeMap<String, TreeEntry>>(&b).unwrap()) == st.tree, "{what}: tree {at}");
        };
        assert_eq!(s.list_branches().iter().map(|b| (b.id.0, b.name.clone(), b.head.0)).collect::<Vec<_>>(), self.branches.iter().map(|(i, b)| (*i, b.0.clone(), b.1)).collect::<Vec<_>>(), "{what}: branches");
        for (&id, (name, _, st)) in &self.branches {
            let b = BranchId(id);
            same(&|n| s.get_state_on(b, n).unwrap(), st, format!("on {name}"));
            let l = st.list.clone().unwrap_or_default();
            assert_eq!(s.get_state_len_on(b, "list").unwrap(), st.list.as_ref().map(|l| l.len()), "{what}: length");
            if !l.is_empty() {
                for at in [0, l.len() / 2, l.len() - 1] {
                    assert_eq!(s.get_state_item_on(b, "list", at).unwrap().unwrap(), l[at].as_bytes(), "{what}: item {at}");
                }
                assert_eq!(s.get_state_slice_on(b, "list", l.len() / 3, 70).unwrap().unwrap(), format!("[{}]", l[l.len() / 3..(l.len() / 3 + 70).min(l.len())].join(",")).into_bytes(), "{what}: slice");
                s.register_state_field_index_on(b, "list", "/c", FieldIndexKind::String).unwrap();
                let hits: Vec<u32> = l.iter().enumerate().filter(|(_, t)| t.contains("\"c\":\"ch3\"")).map(|(i, _)| i as u32).collect();
                assert_eq!(s.query_state_index_eq_on(b, "list", "/c", "ch3", None, None).unwrap().unwrap(), hits, "{what}: field index");
            }
        }
        for (id, seq, st) in &self.past {
            same(&|n| s.get_state_at_on(BranchId(*id), n, Sequence(*seq)).unwrap(), st, format!("on {id} at {seq}"));
        }
        for (h, c) in &self.blobs {
            assert!(s.get_blob(h).unwrap().is_some_and(|b| &b.content == c), "{what}: blob");
        }
        assert_eq!(s.stats().unwrap().record_count, self.records, "{what}: records");
    }

    /// The model as it was when a store had taken this many steps.
    pub fn replay(seed: u32, steps: u64) -> Self {
        let mut w = Self::new(seed);
        while w.steps < steps {
            w.step(None);
        }
        w
    }
}

pub fn copy(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
    }
}

pub fn no_index(dir: &Path) {
    for f in ["index.db", "index.db-wal", "index.db-shm"] {
        let _ = std::fs::remove_file(dir.join(f));
    }
}
