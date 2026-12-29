# Design

## Files

| File | What | If lost |
|---|---|---|
| `log-000001`, ... | every commit, append-only, a new file about every 256 MB | the data is lost |
| `index.db` | SQLite: where things are, list trees, checkpoints | rebuilt from the log at the next open |
| `text`, `text.off` | message text for search | rebuilt with the index |
| `lock` | held while a process has the store open | made again |

A log file is never changed once the next one exists. Permanent deletion will be the one exception, as a separate operation that rewrites a file.

## Log records

A record is `length u32, crc32 u32, type u8, payload`; the checksum covers the type and payload. Every read checks it.

| Type | Payload |
|---|---|
| ITEM | one list item: id, own id, time, channel, tokens, then its bytes (zstd when that helps) |
| CHUNK | id, blake3, bytes of a piece of a value |
| OP | branch, state, kind, previous version, arguments |
| FORK | a branch: id, name, parent, the version it starts from |
| BLOB | hash, type, the chunks it is made of |
| STATE | a number for a state's name |
| COMMIT | the sequence reached and the number of records |

A commit is written with one write call and counts only once its COMMIT record is whole. OP, FORK and BLOB records each take the next sequence number.

Operation kinds: `s` splice a list (append, edit and remove are all splices), `v` whole value, `m` map changes, `n` same value as a new version, `h` point a branch at a version, `x` imported content whose earlier version was unreadable, `r` any other record.

## Lists

A list version is a tree of counted nodes, up to 64 entries a leaf and 64 children a node, plus a tail of fewer than 64 entries. An entry is `item id, tokens, time`, so planning a context reads sizes without reading texts. Nodes are never changed; an edit writes the path to it again. A version keeps a checkpoint when it made nodes or 64 versions after the last, so reading any version applies at most 64 operations.

## Order of writes

1. The commit goes to the log. By default the log is synced every 100 commits, and whenever the caller asks.
2. The index is written in batches: sync the log, write and sync the search text, then commit to SQLite along with the log position it covers.

So the index never points past what is durable in the log.

## Opening

1. Take the lock.
2. Check that the index's position is the end of a commit the log holds. If not, or if SQLite calls the file damaged, start the index over.
3. Replay the commits after that position, through the same code live writes use.
4. A broken end of the newest log file is cut back to the last whole commit. Damage anywhere else refuses the open.

## Not done

- Permanent deletion.
- Checksums on index pages. SQLite notices some damage but not all; the log is the truth, but a flipped bit in the index could be read as a wrong answer.
- Several processes reading one store.
- `prototype/tools/import.ts` keeps chronicle's record ids, sequences and times, and its strategies as data; it doesn't recreate field indexes or subscriptions.
