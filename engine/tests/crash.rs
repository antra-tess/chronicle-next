mod common;
use chronicle::*;
use common::*;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

/// Steps after `at` whose effect the store may or may not have: finds the model that agrees with it.
fn settle(seed: u32, at: u64, s: &Store) -> Work {
    let mut w = Work::replay(seed, at);
    for _ in 0..60 {
        if agrees(&w, s) {
            return w;
        }
        w.step(None);
    }
    panic!("seed {seed}: acknowledged step {at} is not all there: {:?}", s.stats());
}

fn writer() -> std::path::PathBuf {
    // target/release/deps/crash-… → target/release/examples/writer
    std::env::current_exe().unwrap().parent().unwrap().parent().unwrap().join("examples/writer")
}

#[test]
fn a_killed_writer_loses_nothing_it_acknowledged() {
    assert!(writer().exists(), "build it first: cargo build --release --examples");
    std::thread::scope(|t| {
        for seed in 1..=6u32 {
            t.spawn(move || {
                let tmp = tempfile::tempdir().unwrap();
                let dir = tmp.path().join("s");
                let mut at = 0;
                for k in 0..25u64 {
                    let mut p = Command::new(writer()).args([dir.as_os_str(), seed.to_string().as_ref(), at.to_string().as_ref()]).stdout(Stdio::piped()).spawn().unwrap();
                    let mut out = p.stdout.take().unwrap();
                    let read = std::thread::spawn(move || {
                        let mut s = String::new();
                        let _ = out.read_to_string(&mut s);
                        s
                    });
                    std::thread::sleep(Duration::from_millis(if k % 4 == 0 { k * 3 % 40 } else { 60 + k * 53 % 300 }));
                    assert!(p.try_wait().unwrap().is_none(), "the writer stopped by itself");
                    p.kill().unwrap();
                    p.wait().unwrap();
                    let said = read.join().unwrap();
                    let last = said.lines().rev().find_map(|l| l.strip_prefix("did ")?.parse().ok()).unwrap_or(at);
                    if k % 5 == 4 {
                        no_index(&dir);
                    }
                    let s = open(&dir);
                    let w = settle(seed, last, &s);
                    assert!(w.steps <= last + 4, "more than the step under way");
                    w.check(&s, &format!("seed {seed} kill {k}"));
                    at = w.steps;
                    if k % 2 == 0 { s.abandon() }
                }
            });
        }
    });
}

/// What a power cut can leave: everything synced, any of the 4 KB pages written since, and any index state from before.
#[test]
fn a_power_cut_loses_nothing_that_was_synced() {
    std::thread::scope(|t| {
        for seed in 1..=6u32 {
            t.spawn(move || {
                let tmp = tempfile::tempdir().unwrap();
                let dir = tmp.path().join("s");
                let s = open(&dir);
                let mut w = Work::new(seed);
                let sizes = |d: &Path| -> Vec<u64> { (1..).map(|n| d.join(format!("log-{n:06}"))).take_while(|p| p.exists()).map(|p| p.metadata().unwrap().len()).collect() };
                // (steps, log sizes, whether a sync had just finished, a copy of the index then, what of the newest log was synced)
                let mut seen: Vec<(u64, Vec<u64>, bool, Option<std::path::PathBuf>, (usize, u64))> = vec![];
                for i in 0..2500u64 {
                    w.step(Some(&s));
                    let synced = i % 41 == 0;
                    if synced {
                        s.sync().unwrap();
                    }
                    let mut index = None;
                    if i % 97 == 0 && dir.join("index.db").exists() {
                        let d = tmp.path().join(format!("i{i}"));
                        std::fs::create_dir_all(&d).unwrap();
                        for f in ["index.db", "index.db-wal"] {
                            if dir.join(f).exists() {
                                std::fs::copy(dir.join(f), d.join(f)).unwrap();
                            }
                        }
                        index = Some(d);
                    }
                    seen.push((w.steps, sizes(&dir), synced, index, s.synced()));
                }
                s.abandon();
                let mut r = u64::from(seed) * 7919;
                let mut rand = move |n: u64| {
                    r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    (r >> 33) % n.max(1)
                };
                for k in 0..60 {
                    let at = rand(seen.len() as u64) as usize;
                    let safe = seen[..=at].iter().rev().find(|s| s.2).unwrap();
                    let cut = tmp.path().join("cut");
                    let _ = std::fs::remove_dir_all(&cut);
                    std::fs::create_dir_all(&cut).unwrap();
                    std::fs::copy(dir.join("MANIFEST"), cut.join("MANIFEST")).unwrap();
                    let keep = [0, 50, 90, 100][rand(4) as usize];
                    for (n, &len) in seen[at].1.iter().enumerate() {
                        let name = format!("log-{:06}", n + 1);
                        let mut b = std::fs::read(dir.join(&name)).unwrap();
                        b.truncate(len as usize);
                        // The store syncs a file before it starts the next one.
                        let sure = if n + 1 < seen[at].1.len() { len } else { seen[at].4 .1 } as usize;
                        let mut end = sure;
                        let mut p = sure;
                        while p < b.len() {
                            let to = ((p / 4096 + 1) * 4096).min(b.len());
                            if rand(100) < keep { end = to } else { b[p..to].fill(0) }
                            p = to;
                        }
                        b.truncate(end);
                        std::fs::write(cut.join(&name), b).unwrap();
                    }
                    let had: Vec<_> = seen[..=at].iter().filter_map(|s| s.3.as_ref()).collect();
                    if let Some(i) = (had.len() as u64).checked_sub(1 + rand(3)).filter(|_| rand(4) > 0) {
                        copy_into(had[i as usize], &cut);
                        let wal = cut.join("index.db-wal");
                        if rand(2) == 0 && wal.exists() {
                            let n = wal.metadata().unwrap().len();
                            std::fs::OpenOptions::new().write(true).open(&wal).unwrap().set_len(n - rand(30_000).min(n)).unwrap();
                        }
                    }
                    let s = open(&cut);
                    let mut m = Work::replay(seed, safe.0);
                    while !agrees(&m, &s) {
                        assert!(m.steps <= seen[at].0 + 1, "seed {seed} cut {k}: synced step {} is not all there", safe.0);
                        m.step(None);
                    }
                    m.check(&s, &format!("seed {seed} cut {k}"));
                    for _ in 0..20 {
                        m.step(Some(&s));
                    }
                    s.abandon();
                    m.check(&open(&cut), &format!("seed {seed} after cut {k}"));
                }
            });
        }
    });
}

fn agrees(w: &Work, s: &Store) -> bool {
    let b: Vec<_> = s.list_branches().iter().map(|b| (b.id.0, b.head.0)).collect();
    s.stats().unwrap().record_count == w.records && b == w.branches.iter().map(|(i, b)| (*i, b.1)).collect::<Vec<_>>() && w.blobs.iter().all(|(h, _)| s.blob_len(h).unwrap().is_some()) && s.list_states(BranchId(1)).unwrap().len() as u64 == w.steps.min(3)
}

fn copy_into(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
    }
}

/// A writer stopped by a limit on file size, which cuts a write short as a full disk does.
#[test]
fn a_sync_after_a_crash_covers_what_the_dead_process_wrote() {
    let tmp = tempfile::tempdir().unwrap();
    let s = open(tmp.path());
    let mut w = Work::new(3);
    s.sync().unwrap();
    for _ in 0..30 {
        w.step(Some(&s));
    }
    let size = tmp.path().join("log-000001").metadata().unwrap().len();
    assert!(s.synced().1 < size, "premise: some of it isn't synced");
    s.abandon();
    let s = open(tmp.path());
    s.sync().unwrap();
    assert!(s.synced().1 >= size, "{} of {size} synced", s.synced().1);
}

#[test]
fn a_write_cut_short_leaves_every_whole_commit() {
    for (seed, blocks) in [(1u32, 40), (2, 90), (3, 133), (4, 201), (5, 260)] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("s");
        // With the signal ignored the write returns an error, as ENOSPC would.
        for ignore in ["", "trap '' XFSZ; "] {
            let _ = std::fs::remove_dir_all(&dir);
            let out = Command::new("sh").arg("-c").arg(format!("{ignore}ulimit -f {blocks}; exec \"$0\" \"$@\"")).arg(writer()).args([dir.as_os_str(), seed.to_string().as_ref(), "0".as_ref()]).output().unwrap();
            assert!(!out.status.success());
            let said = String::from_utf8(out.stdout).unwrap();
            let last = said.lines().rev().find_map(|l| l.strip_prefix("did ")?.parse().ok()).unwrap_or(0);
            let s = open(&dir);
            let w = settle(seed, last, &s);
            assert!(w.steps <= last + 4);
            w.check(&s, &format!("seed {seed} at {blocks} blocks"));
        }
    }
}
