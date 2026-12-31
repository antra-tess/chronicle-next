//! The way back: everything written to an imported store since its import, in order, as lines that
//! `back.mjs` writes into the store it was imported from.

use crate::error::{Result, StoreError};
use crate::import::read_progress;
use crate::log::Log;
use crate::store::{frame, BranchChange, StateEntry, Store, StoreConfig};
use crate::types::*;
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;

fn text(b: &[u8]) -> Value {
    // Almost everything is JSON text, which goes as it is; other bytes go as hex.
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex::encode(b) }),
    }
}

fn number(b: &[u8]) -> Result<u64> {
    crate::codec::Reader(b).u()
}

/// Writes one JSON line for each thing done since the import; says how many. `old`, whose catalog
/// `import.mjs` would give as this, has to be as it was then.
pub fn since_import(path: &Path, old: &Path, catalog: &[u8], out: &mut dyn Write) -> Result<u64> {
    let p = read_progress(path)?;
    if !p.is_all_of(old, catalog)? {
        return Err(StoreError::InvalidOperation(format!("{} isn't as it was at the import, so nothing was written to it", old.display())));
    }
    let store = Store::open(StoreConfig { path: path.into(), ..Default::default() })?;
    let mut log = Log::open(path, u64::MAX)?;
    let mut n = 0;
    writeln!(out, "{{\"k\":\"begin\"}}")?;
    let mut say = |v: Value| -> Result<()> {
        n += 1;
        serde_json::to_writer(&mut *out, &v)?;
        out.write_all(b"\n")?;
        Ok(())
    };
    log.replay(p.segment, p.off, &[], |frames, _, _, _, _| {
        for (kind, _, b) in frames {
            match *kind {
                frame::RECORD | frame::UPDATE => {
                    let id = number(b)?;
                    let r = store.get_record(RecordId(id))?.ok_or(StoreError::RecordNotFound(RecordId(id)))?;
                    let (id, sequence, branch) = (r.id.0, r.sequence.0, r.branch.0);
                    if *kind == frame::RECORD {
                        let ids = |v: &[RecordId]| v.iter().map(|i| i.0.to_string()).collect::<Vec<_>>();
                        say(json!({ "k": "record", "id": id, "sequence": sequence, "branch": branch, "type": r.record_type, "encoding": r.encoding as u8, "payload": text(&r.payload), "causedBy": ids(&r.caused_by), "linkedTo": ids(&r.linked_to) }))?;
                        continue;
                    }
                    let u = StateUpdateRecord::decode(&r)?;
                    let set = |path: &str, e: &TreeEntry| json!({ "path": path, "blobHash": e.blob_hash, "size": e.size, "mode": e.mode });
                    let op = match &u.operation {
                        StateOperation::Set(v) => json!({ "op": "set", "value": text(v) }),
                        StateOperation::Append(v) => json!({ "op": "append", "value": text(v) }),
                        StateOperation::AppendMany(vs) => json!({ "op": "appendMany", "values": vs.iter().map(|v| text(v)).collect::<Vec<_>>() }),
                        StateOperation::Edit { index, new_value } => json!({ "op": "edit", "index": index, "value": text(new_value) }),
                        StateOperation::Redact { start, end } => json!({ "op": "redact", "start": start, "end": end }),
                        StateOperation::Snapshot(_) => json!({ "op": "compact" }),
                        StateOperation::TreeSet { path, entry } => json!({ "op": "treeSet", "entry": set(path, entry) }),
                        StateOperation::TreeRemove { path } => json!({ "op": "treeRemove", "path": path }),
                        StateOperation::TreeBatch { ops } => json!({ "op": "treeBatch", "ops": ops.iter().map(|o| match o {
                            TreeOp::Set { path, entry } => json!({ "set": set(path, entry) }),
                            TreeOp::Remove { path } => json!({ "remove": path }),
                        }).collect::<Vec<_>>() }),
                        other => return Err(StoreError::InvalidOperation(format!("record {id} is a {other:?}, which this store doesn't write"))),
                    };
                    say(json!({ "k": "update", "id": id, "sequence": sequence, "branch": branch, "state": u.state_id, "do": op }))?;
                }
                frame::BRANCH => match rmp_serde::from_slice::<BranchChange>(b)? {
                    BranchChange::Made(b, heads) => {
                        let names = store.state_names();
                        let states: Vec<&String> = heads.iter().map(|(s, _)| &names[*s as usize]).collect();
                        say(json!({ "k": "made", "branch": b.id.0, "name": b.name, "parent": b.parent.map(|p| p.0), "at": b.branch_point.map(|s| s.0), "states": states }))?;
                    }
                    BranchChange::Gone(id) => say(json!({ "k": "gone", "branch": id }))?,
                    BranchChange::Current(id) => say(json!({ "k": "current", "branch": id }))?,
                },
                frame::BLOB => {
                    let hash = Hash(b[..32].try_into().expect("a hash"));
                    let blob = store.get_blob(&hash)?.ok_or_else(|| StoreError::Corruption(format!("blob {hash} is missing")))?;
                    say(json!({ "k": "blob", "hash": hash.to_string(), "type": blob.content_type, "hex": hex::encode(&blob.content) }))?;
                }
                frame::STATE => {
                    let (_, e): (u32, StateEntry) = rmp_serde::from_slice(b)?;
                    if let Some(strategy) = e.strategy {
                        let (kind, delta, full) = match strategy {
                            StateStrategy::Snapshot => ("snapshot", None, None),
                            StateStrategy::Delta { snapshot_every } => ("delta", Some(snapshot_every), None),
                            StateStrategy::AppendLog { delta_snapshot_every: d, full_snapshot_every: f } => ("append_log", Some(d), Some(f)),
                            StateStrategy::Tree { delta_snapshot_every: d, full_snapshot_every: f } => ("tree", Some(d), Some(f)),
                            StateStrategy::Struct { .. } => return Err(StoreError::InvalidOperation(format!("state '{}' is a struct", e.name))),
                        };
                        say(json!({ "k": "state", "id": e.name, "strategy": kind, "delta": delta, "full": full }))?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    })?;
    Ok(n)
}
