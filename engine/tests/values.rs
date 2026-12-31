mod common;
use chronicle::*;
use common::*;

fn tree(s: &Store) {
    s.register_state(StateRegistration { id: "t".into(), strategy: StateStrategy::Tree { delta_snapshot_every: 50, full_snapshot_every: 10 }, initial_value: None }).unwrap();
}

fn set(s: &Store, v: &str) {
    s.update_state_on(BranchId(1), "t", StateOperation::Set(v.as_bytes().to_vec())).unwrap();
}

fn file(size: u64) -> TreeEntry {
    TreeEntry { blob_hash: "ab".repeat(32), size, mode: 420 }
}

/// A tree written before it was registered as one keeps its files when one of them changes.
#[test]
fn an_operation_on_a_file_keeps_the_others() {
    let tmp = tempfile::tempdir().unwrap();
    let s = open(&tmp.path().join("s"));
    let hash = "ab".repeat(32);
    set(&s, &format!("{{\"f\":{{\"blob_hash\":\"{hash}\",\"size\":9,\"mode\":420}}}}"));
    tree(&s);
    let r = s.update_state_on(BranchId(1), "t", StateOperation::TreeSet { path: "g".into(), entry: file(1) }).unwrap();
    assert_eq!(s.tree_list_on(BranchId(1), "t", None).unwrap(), vec![("f".into(), file(9)), ("g".into(), file(1))]);
    let u = StateUpdateRecord::decode(&s.get_record(r.id).unwrap().unwrap()).unwrap();
    assert!(matches!(u.operation, StateOperation::TreeSet { path, .. } if path == "g"), "the record says what was asked for");
    set(&s, "{\"f\":\"not a file\"}");
    let head = s.stats().unwrap().record_count;
    assert!(s.update_state_on(BranchId(1), "t", StateOperation::TreeRemove { path: "f".into() }).is_err());
    assert_eq!(s.stats().unwrap().record_count, head);
}

/// A tree given whole comes back whole, with what a tree entry has no field for.
#[test]
fn a_tree_keeps_what_it_was_given() {
    let tmp = tempfile::tempdir().unwrap();
    let s = open(&tmp.path().join("s"));
    tree(&s);
    let v = format!("{{\"f\":{{\"blob_hash\":\"{}\",\"size\":9,\"mode\":420,\"note\":\"mine\"}}}}", "ab".repeat(32));
    set(&s, &v);
    assert_eq!(s.get_state_on(BranchId(1), "t").unwrap().unwrap(), v.as_bytes());
}

#[test]
fn an_item_the_list_could_not_be_read_with_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let s = open(&tmp.path().join("s"));
    s.register_state(StateRegistration { id: "l".into(), strategy: StateStrategy::AppendLog { delta_snapshot_every: 50, full_snapshot_every: 10 }, initial_value: None }).unwrap();
    for bad in [&b"\"\xff\""[..], b"1,2", b"", b"1e400"] {
        assert!(s.update_state_on(BranchId(1), "l", StateOperation::Append(bad.to_vec())).is_err());
    }
    assert_eq!(s.stats().unwrap().record_count, 0);
}
