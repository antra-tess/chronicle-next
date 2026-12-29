# Design

## Files

| File | What | If lost |
|---|---|---|
| `MANIFEST` | the format's version | the store doesn't open until it is put back |
| `log-000001`, ... | every commit, append-only, a new file about every 256 MB | the data is lost |
| `index.db` | SQLite: where things are, list trees, checkpoints; a store under 4 MB has none and replays its log | rebuilt from the log at the next open |
| `LOCK` | held while a process has the store open | made again |

A log file is never changed once the next one exists. Permanent deletion will be the one exception, as a separate operation that rewrites a file.

## Log records

A frame is `length u32, crc32 u32, type u8, payload`; the checksum covers the type and payload, and every read checks it. Numbers in payloads are variable-length.

| Type | Payload |
|---|---|
| 1 ITEM | one list item's bytes (zstd when that helps) |
| 2 CHUNK | blake3 hash, bytes of a piece of a value |
| 3 RECORD | a record a caller appended: id, branch, sequence, time, type, causes, links, payload |
| 4 UPDATE | a state's new version: id, branch, sequence, time, state, the version it changes, and how |
| 5 BRANCH | a branch made (with the version of each state it starts from), deleted, or made current |
| 6 BLOB | sha256, type, length, the chunks it is made of |
| 7 COMMIT | the last record id and the number of frames; ends every commit |
| 8 STATE | a state's number, name and strategy |
| 9 FIELD | a field index registered on a state |

A commit is written with one write call and counts only once its COMMIT frame is whole. A place in the log is a file number and an offset, and a list entry or a value names its content by place, so reading it takes no lookup.

An update changes its state in one of four ways: splice a list (append, edit and remove are all splices), a whole value (in the record up to 2 KB, else as chunks), changes to a tree, or nothing (a new version of the same value).

The prototype numbers its record types differently; the two don't read each other's stores.

## Lists

A list version is a tree of counted nodes, up to 64 entries a leaf and 64 children a node, plus a tail of fewer than 64 entries. An entry is `place, length, hash`, so sizes are known without reading the items. Nodes are never changed; an edit writes the path to it again. A version keeps a checkpoint when it made nodes or 64 versions after the last, so reading any version applies at most 64 operations.

## Order of writes

1. The commit goes to the log. By default the log is synced every 100 commits, and whenever the caller asks.
2. The index is written in batches: sync the log, then commit to SQLite along with the log position it covers.

So the index never points past what is durable in the log.

## Opening

1. Take the lock.
2. Check that the index's position is the end of a commit the log holds. If not, or if SQLite calls the file damaged, start the index over.
3. Replay the commits after that position, through the same code live writes use.
4. A broken end of the newest log file is cut back to the last whole commit. Damage anywhere else refuses the open.

## Differences from the first chronicle

- No automatic snapshots, so no sequence numbers go to them.
- A state update's `prev_update_offset`, and `stateHeadOffset`, are record ids, not file offsets.
- A list operation on a value that isn't a JSON array, and a list item that isn't JSON, are refused when written; the first chronicle took them, and reads failed later.
- Registering a state, and making, switching or deleting a branch, are in the log in order with everything else, and become durable with it rather than at once.

## Additions to the API

- `getStateItemPlaces(state)` gives where each item of a list is in the log, and `getItemsAtPlaces(places)` reads items there. A place never comes to hold anything else, so what a caller derives from an item can be kept under its place and never goes stale.

- `putDerived(name, bytes, replace)` and `getDerived(name)` keep bytes a caller derived from the store, such as measurements of its items by place. They live in the index, which is never ahead of the log and is dropped when it disagrees with it, so they can't describe content that a power cut took back.

## Import

`node import.mjs <the first chronicle's folder> <old store> <new store>` brings a store over: every record with its id, sequence and time, every version of every state, every branch and blob. The old store's library gives its catalog (branches, strategies, heads); its log is read once, by its own rules. The old store isn't changed.

- Text is kept to the letter. Some of the first chronicle's snapshots sorted an item's fields; from there on its readers saw that text, so the import takes it over.
- A state's updates on a branch are one chain, except where an old repair cut some out. The store notes where such a chain jumps, and reads of the past follow it.
- `tests/import.mjs` compares random stores through both libraries; `tests/same.mjs` compares an imported store with its original.

## Not done

- Search.
- Permanent deletion.
- Several processes reading one store.
