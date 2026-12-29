mod common;
use chronicle::*;
use common::*;

fn run(seed: u32) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let mut s = open(&dir);
    let mut w = Work::new(seed);
    for round in 0..5 {
        for _ in 0..900 {
            w.step(Some(&s));
        }
        w.check(&s, &format!("seed {seed} live {round}"));
        match round {
            0 => {
                drop(s);
                assert!(dir.join("index.db").exists());
                s = open(&dir);
            }
            1 => {
                s.abandon();
                s = open(&dir);
            }
            2 => {
                drop(s);
                no_index(&dir);
                s = open(&dir);
            }
            3 => {
                drop(s);
                let f = std::fs::OpenOptions::new().write(true).open(dir.join("index.db")).unwrap();
                std::os::unix::fs::FileExt::write_all_at(&f, &[7; 5000], 0).unwrap();
                s = open(&dir);
            }
            _ => {}
        }
        w.check(&s, &format!("seed {seed} reopened {round}"));
    }
    // A log cut anywhere opens at its last whole commit, and takes writes again.
    drop(s);
    let logs: Vec<_> = (1..).map(|n| dir.join(format!("log-{n:06}"))).take_while(|p| p.exists()).collect();
    assert!(logs.len() > 2);
    let last = logs.last().unwrap().file_name().unwrap().to_owned();
    let size = std::fs::metadata(logs.last().unwrap()).unwrap().len();
    let cut = tmp.path().join("cut");
    for k in 0..25u64 {
        copy(&dir, &cut);
        if k % 2 == 0 {
            no_index(&cut);
        }
        let f = std::fs::OpenOptions::new().write(true).open(cut.join(&last)).unwrap();
        f.set_len(size * (k * 37 % 100) / 100).unwrap();
        // An index that knows of more says so, and the store is left as it is.
        if let Err(e) = Store::open_tuned(StoreConfig { path: cut.clone(), ..Default::default() }, SMALL) {
            assert!(k % 2 == 1 && matches!(e, StoreError::Corruption(_)), "seed {seed} cut {k}: {e}");
            assert_eq!(std::fs::metadata(cut.join(&last)).unwrap().len(), size * (k * 37 % 100) / 100);
            no_index(&cut);
        }
        let s = open(&cut);
        let n = s.stats().unwrap().record_count;
        for (id, seq, st) in &w.past {
            // Only what the cut left whole can be asked for.
            if s.get_branch_by_id(BranchId(*id)).is_some_and(|b| b.head.0 >= *seq) {
                let got = s.get_state_at_on(BranchId(*id), "value", Sequence(*seq)).unwrap();
                assert_eq!(got.map(|b| String::from_utf8(b).unwrap()), st.value, "seed {seed} cut {k}");
            }
        }
        s.append_on(BranchId(1), RecordInput::raw("after", vec![1])).unwrap();
        drop(s);
        assert_eq!(open(&cut).stats().unwrap().record_count, n + 1);
    }
}

#[test]
fn agrees_with_a_plain_model_across_reopens_and_lost_indexes() {
    std::thread::scope(|t| {
        for seed in 1..=8 {
            t.spawn(move || run(seed));
        }
    });
}

#[test]
fn a_flipped_bit_anywhere_in_the_index_or_the_log_is_never_a_wrong_answer() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let s = open(&dir);
    let mut w = Work::new(42);
    for _ in 0..1500 {
        w.step(Some(&s));
    }
    drop(s);
    let (mut refused, mut same) = (0, 0);
    let bad = tmp.path().join("bad");
    let mut r = 99u64;
    for k in 0..300 {
        copy(&dir, &bad);
        let name = if k % 3 == 0 { "log-000001" } else { "index.db" };
        let mut b = std::fs::read(bad.join(name)).unwrap();
        r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let at = (r >> 20) as usize % b.len();
        b[at] ^= 1 << (r >> 60 & 7);
        std::fs::write(bad.join(name), b).unwrap();
        let Ok(s) = Store::open_tuned(StoreConfig { path: bad.clone(), ..Default::default() }, SMALL) else {
            refused += 1;
            continue;
        };
        let mut ok = true;
        for (&id, (_, _, st)) in &w.branches {
            let mut see = |r: Result<Option<Vec<u8>>>, want: Option<String>, what: &str| match r {
                Ok(b) => assert_eq!(b.map(|b| String::from_utf8(b).unwrap()), want, "bit {at} of {name}: {what} on {id}"),
                Err(_) => ok = false,
            };
            see(s.get_state_on(BranchId(id), "list"), st.list.as_ref().map(|l| format!("[{}]", l.join(","))), "list");
            see(s.get_state_on(BranchId(id), "value"), st.value.clone(), "value");
        }
        for (id, seq, st) in &w.past {
            match s.get_state_at_on(BranchId(*id), "value", Sequence(*seq)) {
                Ok(b) => assert_eq!(b.map(|b| String::from_utf8(b).unwrap()), st.value, "bit {at} of {name}: value on {id} at {seq}"),
                Err(_) => ok = false,
            }
        }
        if ok { same += 1 } else { refused += 1 }
        s.abandon();
    }
    println!("answered right {same}, refused {refused}");
}
