# chronicle-next

A redesign of [chronicle](https://github.com/anima-research/chronicle), the branching store under Connectome agents. Experimental: it is still being reviewed and proven, no agent runs on it yet, and its format may change.

- **Append-only log files are the only truth.** The SQLite index, the list trees and the search text are derived, and can be rebuilt from the log.
- **Content is stored once.** Whole values are split into chunks by content, so saving a large value again costs only what changed.
- **Every write is a version that names the one it came from.** Branches, old versions and imports are one mechanism.
- **Nothing reads the whole history at start.**

See [docs/DESIGN.md](docs/DESIGN.md) for the format and the rules.

## Layout

- `engine/`: the store in Rust, with Node bindings that keep chronicle's JavaScript API. `engine/install.sh <checkout>` builds it and puts it in place of a checkout's `@animalabs/chronicle`.
- `prototype/`: a working reference in TypeScript (Bun) with a small Rust library. It fixes the format and is what the real implementation is tested against.
  - `src/store.ts` the store, `src/orig.ts` a reader for chronicle's log
  - `tools/` import from chronicle, compare every version, compare with chronicle's own reader
  - `test/` randomized checks, process kills, simulated power cuts

## Running the checks

```bash
cd engine && cargo build --release --examples && cargo test --release
```

Import, against the first chronicle's own library:

```bash
cd engine && node tests/import.mjs <its folder> <this engine's folder>
```

## Moving a store over, and back

```bash
cd engine && cargo build --release --bins
node import.mjs <first chronicle's folder> <old store> <new store>        # on a copy, while the old one is in use
node import.mjs <first chronicle's folder> <old store> <new store> rest   # what it got since, with nothing using either
node current.mjs <first chronicle's folder> <this engine's folder> <old store> <new store>
node back.mjs <first chronicle's folder> <new store> <a copy of the old store>   # everything written since, into the old format
```

`tests/switch.mjs` does all of it with random histories.

The prototype's:

```bash
(cd prototype/native && cargo build --release)
cd prototype
bun test/random.ts 1        # seed
bun test/kill.ts 100        # number of kills
bun test/power.ts 250 1     # number of cuts, seed
```

Importing a store reads the original and never writes to it, but chronicle itself changes a store when it opens one, so `tools/heads.mjs` and `tools/oracle.ts` must be given a copy.

```bash
export L8=<path to node_modules/@animalabs/chronicle>
bun tools/heads.mjs <copy> meta.json
bun tools/import.ts <store> <new store> meta.json   # then tools/blobs.ts <store> <new store> if a damaged blob stopped it
bun tools/verify.ts <store> <new store> meta.json
bun tools/oracle.ts <copy> <new store> meta.json
```

## Licence

MIT, like chronicle, from whose source the types, the subscriptions and the bindings' surface come.
