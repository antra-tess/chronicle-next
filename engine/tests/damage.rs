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
