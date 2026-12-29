mod common;
use chronicle::*;
use common::*;

/// A place gives its item's bytes on every branch, after edits and removals, and after a reopen.
#[test]
fn a_place_always_holds_the_same_item() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("s");
    let mut s = open(&dir);
    let mut w = Work::new(5);
    let mut seen = std::collections::HashMap::new();
    for round in 0..12 {
        for _ in 0..250 {
            w.step(Some(&s));
        }
        for (&id, (_, _, st)) in &w.branches {
            let Some(list) = &st.list else { continue };
            let b = s.get_state_item_places_on(BranchId(id), "list").unwrap().unwrap();
            let places: Vec<u64> = b.chunks(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect();
            assert_eq!(s.get_items_at_places(&places).unwrap(), format!("[{}]", list.join(",")).into_bytes());
            for (p, item) in places.into_iter().zip(list) {
                assert_eq!(seen.entry(p).or_insert_with(|| item.clone()), item);
            }
        }
        if round % 3 == 0 {
            drop(s);
            s = open(&dir);
        }
    }
    assert!(seen.len() > 1000);
}
