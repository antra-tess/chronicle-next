mod common;
use chronicle::*;
use common::*;
use std::path::Path;

fn log(dir: &Path, n: usize) -> std::path::PathBuf {
    dir.join(format!("log-{n:06}"))
}

/// Flips a bit of the first byte string found in a log file; says where.
fn spoil(dir: &Path, what: &[u8]) -> (usize, usize) {
    for n in 1.. {
        let Ok(mut b) = std::fs::read(log(dir, n)) else { break };
        if let Some(at) = b.windows(what.len()).position(|w| w == what) {
            b[at] ^= 1;
            std::fs::write(log(dir, n), b).unwrap();
            return (n, at);
        }
    }
    panic!("not in the log");
}

/// Bytes that don't compress, so that they are in the log as they are.
fn noise(seed: u8, len: usize) -> Vec<u8> {
    (0..len as u32).flat_map(|i| blake3::hash(&[&[seed], &i.to_le_bytes()[..]].concat()).as_bytes()[..4].to_vec()).take(len).collect()
}

#[test]
fn storing_again_mends_what_was_damaged() {
    for len in [900, 50_000] {
        for rebuilt in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("s");
            let s = open(&dir);
            let bytes = noise(1, len);
            let h = s.store_blob(&bytes, "text/plain").unwrap();
            for i in 0..900 {
                s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
            }
            drop(s);
            spoil(&dir, &bytes[len / 2..len / 2 + 40]);
            if rebuilt {
                no_index(&dir);
            }
            let s = open(&dir);
            assert!(!matches!(s.get_blob(&h), Ok(Some(_))), "damaged bytes were given out");
            assert_eq!(s.store_blob(&bytes, "text/plain").unwrap(), h);
            assert_eq!(s.get_blob(&h).unwrap().unwrap().content, bytes);
            drop(s);
            assert_eq!(open(&dir).get_blob(&h).unwrap().unwrap().content, bytes, "after a reopen");
            no_index(&dir);
            assert_eq!(open(&dir).get_blob(&h).unwrap().unwrap().content, bytes, "after a rebuild");
        }
    }
}

#[test]
fn a_new_value_is_not_put_on_a_damaged_piece() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    s.register_state(StateRegistration { id: "v".into(), strategy: StateStrategy::Snapshot, initial_value: None }).unwrap();
    let text: String = noise(2, 60_000).iter().map(|b| char::from(33 + b % 90)).filter(|c| !"\"\\".contains(*c)).collect();
    let value = |n: u32| format!("{{\"n\":{n},\"text\":\"{text}\"}}").into_bytes();
    s.update_state_on(BranchId(1), "v", StateOperation::Set(value(1))).unwrap();
    drop(s);
    // The text is compressed in the log, so a byte near the middle of the file is one of its pieces.
    let mut b = std::fs::read(log(&dir, 1)).unwrap();
    let mid = b.len() / 2;
    b[mid] ^= 4;
    std::fs::write(log(&dir, 1), b).unwrap();
    let s = open(&dir);
    assert!(s.get_state_on(BranchId(1), "v").is_err());
    s.update_state_on(BranchId(1), "v", StateOperation::Set(value(2))).unwrap();
    assert_eq!(s.get_state_on(BranchId(1), "v").unwrap().unwrap(), value(2));
}

/// With the index gone the whole log is read again. Damage in it must cost what is damaged and no more:
/// never the commits after it.
#[test]
fn damage_to_synced_data_never_costs_what_came_after_it() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    let mut w = Work::new(77);
    for i in 0..3000 {
        w.step(Some(&s));
        if i % 50 == 0 {
            s.sync().unwrap();
        }
    }
    drop(s);
    let files = (1..).take_while(|n| log(&dir, *n).exists()).count();
    let bad = tmp.path().join("bad");
    let (mut opened, mut refused) = (0, 0);
    let mut r = 5u64;
    let mut rand = |n: usize| {
        r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (r >> 33) as usize % n
    };
    for k in 0..200 {
        copy(&dir, &bad);
        no_index(&bad);
        let n = if k % 2 == 0 { files } else { 1 + rand(files) };
        let mut b = std::fs::read(log(&bad, n)).unwrap();
        // Short of the very end, where the last commits have none after them to say they were synced.
        let at = rand(b.len() * 9 / 10);
        b[at] ^= 1 << (k % 8);
        std::fs::write(log(&bad, n), &b).unwrap();
        match Store::open_tuned(StoreConfig { path: bad.clone(), ..Default::default() }, SMALL) {
            Ok(s) => {
                opened += 1;
                assert_eq!(s.stats().unwrap().record_count, w.records, "byte {at} of file {n}: records were lost");
                for (&id, (name, head, st)) in &w.branches {
                    assert_eq!(s.get_branch_by_id(BranchId(id)).unwrap().head.0, *head);
                    if let Ok(v) = s.get_state_on(BranchId(id), "value") {
                        assert_eq!(v.map(|v| String::from_utf8(v).unwrap()), st.value, "value on {name}");
                    }
                    if let Ok(v) = s.get_state_on(BranchId(id), "list") {
                        assert_eq!(v.map(|v| String::from_utf8(v).unwrap()), st.list.as_ref().map(|l| format!("[{}]", l.join(","))), "list on {name}");
                    }
                }
                s.abandon();
            }
            Err(_) => {
                refused += 1;
                assert_eq!(std::fs::read(log(&bad, n)).unwrap().len(), b.len(), "a refused store was changed");
            }
        }
    }
    println!("opened with everything {opened}, refused unchanged {refused}");
    assert!(opened > 100);
}

/// A used store never starts over as an empty one.
#[test]
fn a_store_without_its_log_is_refused_and_left_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    let mut w = Work::new(3);
    for _ in 0..2500 {
        w.step(Some(&s));
    }
    drop(s);
    let files = (1..).take_while(|n| log(&dir, *n).exists()).count();
    assert!(files > 2 && dir.join("index.db").exists());
    let bad = tmp.path().join("bad");
    let listing = |d: &Path| {
        let mut l: Vec<_> = std::fs::read_dir(d).unwrap().map(|e| e.unwrap()).map(|e| (e.file_name(), e.metadata().unwrap().len())).filter(|e| !e.0.to_string_lossy().starts_with("index.db-") && e.0 != "LOCK").collect();
        l.sort();
        l
    };
    for (what, index) in [("all", true), ("all", false), ("first", true), ("first", false), ("middle", true), ("middle", false), ("last", true), ("emptied", true), ("emptied", false), ("garbled", false)] {
        copy(&dir, &bad);
        if !index {
            no_index(&bad);
        }
        match what {
            "all" => (1..=files).for_each(|n| std::fs::remove_file(log(&bad, n)).unwrap()),
            "first" => std::fs::remove_file(log(&bad, 1)).unwrap(),
            "middle" => std::fs::remove_file(log(&bad, 2)).unwrap(),
            "last" => std::fs::remove_file(log(&bad, files)).unwrap(),
            "emptied" => std::fs::write(log(&bad, 1), b"").unwrap(),
            _ => {
                (2..=files).for_each(|n| std::fs::remove_file(log(&bad, n)).unwrap());
                std::fs::write(log(&bad, 1), vec![0; 5000]).unwrap();
            }
        }
        let before = listing(&bad);
        for _ in 0..2 {
            let r = Store::open_or_create(StoreConfig { path: bad.clone(), ..Default::default() });
            assert!(matches!(r, Err(StoreError::Corruption(_))), "{what}, index {index}: {:?}", r.map(|s| s.stats().unwrap().record_count));
        }
        assert_eq!(listing(&bad), before, "{what}: something was written");
    }
    // One whose creation was cut short holds nothing yet, and starts over.
    let new = tmp.path().join("new");
    drop(Store::create(StoreConfig { path: new.clone(), ..Default::default() }).unwrap());
    std::fs::rename(new.join("MANIFEST"), new.join("MANIFEST.new")).unwrap();
    let s = Store::open_or_create(StoreConfig { path: new, ..Default::default() }).unwrap();
    assert_eq!(s.list_branches().len(), 1);
}

fn list(s: &Store, items: &str) {
    s.update_state_on(BranchId(1), "l", StateOperation::Set(items.as_bytes().to_vec())).unwrap();
}

fn with_list(dir: &Path) -> Store {
    let s = open(dir);
    s.register_state(StateRegistration { id: "l".into(), strategy: StateStrategy::AppendLog { delta_snapshot_every: 50, full_snapshot_every: 10 }, initial_value: None }).unwrap();
    s
}

/// Whatever becomes of a frame's type, it is never taken for another.
#[test]
fn a_changed_type_never_hides_a_record() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = with_list(&dir);
    s.append_on(BranchId(1), RecordInput::raw("r", b"first".to_vec())).unwrap();
    s.append_on(BranchId(1), RecordInput::raw("r", b"second".to_vec())).unwrap();
    list(&s, "[1,2,3]");
    s.create_branch("b", None).unwrap();
    drop(s);
    let whole = std::fs::read(log(&dir, 1)).unwrap();
    let mut at = 0;
    while at < whole.len() {
        for change in 1..=255u8 {
            let mut b = whole.clone();
            b[at + 8] ^= change;
            std::fs::write(log(&dir, 1), &b).unwrap();
            no_index(&dir);
            let r = Store::open(StoreConfig { path: dir.clone(), ..Default::default() });
            if at + 9 + 28 == whole.len() {
                // The last commit only says that all before it is on the disk.
                assert_eq!(r.unwrap().stats().unwrap().record_count, 3);
                continue;
            }
            assert!(r.is_err(), "the type at {at} changed by {change:#x} went unnoticed");
            assert_eq!(std::fs::read(log(&dir, 1)).unwrap(), b, "and nothing was written");
        }
        at += 9 + u32::from_le_bytes(whole[at..at + 4].try_into().unwrap()) as usize;
    }
}

/// What a sync covered is never cut off, though the process died right after it.
#[test]
fn damage_to_what_was_synced_is_refused_after_a_crash() {
    for (indexed, reopened) in [(false, false), (true, false), (false, true)] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("s");
        let s = with_list(&dir);
        if indexed {
            for i in 0..900 {
                s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
            }
        }
        s.append_on(BranchId(1), RecordInput::raw("r", b"a record to spoil".to_vec())).unwrap();
        s.append_on(BranchId(1), RecordInput::raw("r", b"another".to_vec())).unwrap();
        s.sync().unwrap();
        s.abandon();
        if reopened {
            drop(open(&dir));
        }
        spoil(&dir, b"a record to spoil");
        no_index(&dir);
        let before = std::fs::read(log(&dir, 1)).unwrap();
        assert!(Store::open(StoreConfig { path: dir.clone(), ..Default::default() }).is_err());
        assert_eq!(std::fs::read(log(&dir, 1)).unwrap(), before);
    }
}

#[test]
fn a_list_set_again_leaves_nothing_on_a_damaged_item() {
    for (rebuilt, read_first) in [(false, true), (true, true), (false, false), (true, false)] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("s");
        let s = with_list(&dir);
        let long = "an item to spoil".repeat(4);
        list(&s, &format!("[\"{long}\",\"b\",\"c\"]"));
        for i in 0..900 {
            s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
        }
        drop(s);
        spoil(&dir, b"an item to spoil");
        if rebuilt {
            no_index(&dir);
        }
        if !read_first {
            let s = open(&dir);
            let good = format!("[\"{long}\",\"y\",\"c\"]");
            list(&s, &good);
            assert_eq!(s.get_state_on(BranchId(1), "l").unwrap().unwrap(), good.as_bytes());
            continue;
        }
        let s = open(&dir);
        assert!(s.get_state_on(BranchId(1), "l").is_err());
        assert_eq!(s.recovery().map_or(0, |r| r.damaged_content), u64::from(rebuilt));
        let count = s.stats().unwrap().record_count;
        assert!(s.compact_state_on(BranchId(1), "l").is_err());
        assert_eq!(s.stats().unwrap().record_count, count, "what failed left nothing");
        let good = format!("[\"{long}\",\"x\",\"c\"]");
        list(&s, &good);
        assert_eq!(s.get_state_on(BranchId(1), "l").unwrap().unwrap(), good.as_bytes());
        drop(s);
        let s = open(&dir);
        assert_eq!(s.get_state_on(BranchId(1), "l").unwrap().unwrap(), good.as_bytes());
        assert_eq!(s.recovery().map_or(0, |r| r.damaged_content), u64::from(rebuilt), "the index remembers it");
    }
}

/// In one session: a piece that was fine when it was written and then isn't.
#[test]
fn a_failed_read_ends_the_trust_in_a_piece() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    let bytes = noise(7, 5000);
    let h = s.store_blob(&bytes, "image/png").unwrap();
    s.sync().unwrap();
    spoil(&dir, &bytes[2000..2040]);
    assert!(s.get_blob(&h).is_err());
    s.store_blob(&bytes, "image/png").unwrap();
    assert_eq!(s.get_blob(&h).unwrap().unwrap().content, bytes);
}

/// Two stores that came from one and went on alike in size aren't taken for each other.
#[test]
fn an_index_is_only_used_with_its_own_log() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().join("base");
    let s = open(&base);
    for i in 0..900 {
        s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
    }
    drop(s);
    let made: Vec<_> = ["left", "rite"]
        .into_iter()
        .map(|name| {
            let dir = tmp.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            for f in std::fs::read_dir(&base).unwrap() {
                let f = f.unwrap();
                std::fs::copy(f.path(), dir.join(f.file_name())).unwrap();
            }
            let s = open(&dir);
            s.create_branch(name, None).unwrap();
            s.append_on(BranchId(2), RecordInput::raw(name, b"x".to_vec())).unwrap();
            drop(s);
            dir
        })
        .collect();
    no_index(&made[1]);
    std::fs::copy(made[0].join("index.db"), made[1].join("index.db")).unwrap();
    let s = open(&made[1]);
    assert!(s.list_branches().iter().any(|b| b.name == "rite"));
    assert!(!s.list_branches().iter().any(|b| b.name == "left"));
}

/// A refused open leaves the next one just as well informed.
#[test]
fn a_refused_open_is_refused_again() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    for i in 0..900 {
        s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
    }
    s.put_derived("d", b"x", true).unwrap();
    s.abandon();
    let mut b = std::fs::read(log(&dir, 1)).unwrap();
    let end = b.len() - 3;
    b[end] ^= 1;
    std::fs::write(log(&dir, 1), &b).unwrap();
    for _ in 0..3 {
        assert!(Store::open(StoreConfig { path: dir.clone(), ..Default::default() }).is_err());
        assert_eq!(std::fs::read(log(&dir, 1)).unwrap(), b);
    }
    b[end] ^= 1;
    std::fs::write(log(&dir, 1), &b).unwrap();
    assert_eq!(open(&dir).stats().unwrap().record_count, 900);
    assert!(!dir.join("index.known").exists());
}

/// A damaged checksum of a piece of content costs that piece, not what came after it.
#[test]
fn a_damaged_checksum_costs_its_piece_only() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = with_list(&dir);
    list(&s, "[\"an item whose checksum goes\",2]");
    s.append_on(BranchId(1), RecordInput::raw("r", b"after".to_vec())).unwrap();
    drop(s);
    let mut b = std::fs::read(log(&dir, 1)).unwrap();
    let what = b"\"an item whose checksum goes\"";
    // The payload starts with a byte that says how it is packed.
    let at = b.windows(what.len()).position(|w| w == what).unwrap() - 1;
    b[at - 4] ^= 1;
    std::fs::write(log(&dir, 1), b).unwrap();
    no_index(&dir);
    let s = open(&dir);
    assert_eq!((s.stats().unwrap().record_count, s.recovery().unwrap().damaged_content), (2, 1));
}

/// Damage found by a rebuild is still known after one that was cut short.
#[test]
fn a_rebuild_cut_short_forgets_no_damage() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = with_list(&dir);
    list(&s, "[\"an item to spoil\",2]");
    for i in 0..9000 {
        s.append_on(BranchId(1), RecordInput::raw("r", noise(i as u8, 90))).unwrap();
    }
    drop(s);
    spoil(&dir, b"an item to spoil");
    no_index(&dir);
    for _ in 0..3 {
        let s = open(&dir);
        assert!(dir.join("index.db").exists(), "premise: the rebuild saves its index on the way");
        assert_eq!(s.recovery().unwrap().damaged_content, 1);
        s.abandon();
    }
}

/// What the index says of the past is held against the log before anything is built on it.
#[test]
fn a_changed_row_of_the_index_is_found_out() {
    for change in ["seq=2 where id=3", "seq=9 where id=2", "b=2 where id=3", "seq=1 where id=2", "b=1 where id=5", "s=1 where id=2"] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("s");
        let s = open(&dir);
        s.create_branch("other", None).unwrap();
        for (branch, n) in [(1, 1), (1, 2), (1, 3), (2, 7), (2, 8), (2, 9)] {
            s.update_state_on(BranchId(branch), "v", StateOperation::Set(n.to_string().into_bytes())).unwrap();
        }
        s.update_state_on(BranchId(2), "w", StateOperation::Set(b"0".to_vec())).unwrap();
        s.put_derived("one", b"1", true).unwrap();
        s.put_derived("two", b"2", true).unwrap();
        drop(s);
        let c = rusqlite::Connection::open(dir.join("index.db")).unwrap();
        assert_eq!(c.execute(&format!("update rec set {change}"), []).unwrap(), 1);
        c.execute("update derived set name='two' where name='one'", []).unwrap();
        drop(c);
        let s = open(&dir);
        let mut made = vec![];
        for (branch, name, right) in [(1, "main", b"2"), (2, "other", b"8")] {
            if let Ok(v) = s.get_state_at_on(BranchId(branch), "v", Sequence(2)) {
                assert_eq!(v.unwrap(), right, "{change}: {name} at 2");
            }
            if let Ok(b) = s.create_branch_at(&format!("from {name}"), name, Sequence(2)) {
                made.push((b.id, right));
            }
        }
        assert!(s.get_derived("two").unwrap().is_empty(), "it can be derived again");
        drop(s);
        no_index(&dir);
        let s = open(&dir);
        for (id, right) in made {
            assert_eq!(s.get_state_on(id, "v").unwrap().unwrap(), right, "{change}: branch {} for good", id.0);
        }
    }
}

/// Stores that differ in a blob only have different logs too.
#[test]
fn an_index_of_other_blobs_is_not_used() {
    let tmp = tempfile::tempdir().unwrap();
    let [a, b] = [1, 2].map(|seed| {
        let dir = tmp.path().join(seed.to_string());
        let s = open(&dir);
        let h = s.store_blob(&noise(seed, 4096), "image/png").unwrap();
        s.put_derived("d", &[seed], true).unwrap();
        drop(s);
        (dir, h)
    });
    no_index(&b.0);
    std::fs::copy(a.0.join("index.db"), b.0.join("index.db")).unwrap();
    let s = open(&b.0);
    assert!(s.get_blob(&b.1).unwrap().is_some() && s.get_blob(&a.1).unwrap().is_none());
    assert!(s.get_derived("d").unwrap().is_empty());
}
