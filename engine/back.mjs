// The way back: writes everything done since an import into the store it was imported from.
// node back.mjs <the first chronicle's folder> <new store> <old store>
// The old store must be as it was at the last import. Records get the ids and sequences they have in the
// new store; their times are those of this run, except where an item holds its own.
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';
import { catalogOf, namesIn, tool } from './catalog.mjs';

const [library, from, to] = process.argv.slice(2);
if (!to) throw Error('node back.mjs <@animalabs/chronicle folder> <new store> <old store>');
const { JsStore } = createRequire(import.meta.url)(path.resolve(library, 'index.js'));
function update(s, id, d) {
  switch (d.op) {
    case 'set': return s.setState(id, bytes(d.value));
    case 'append': return s.appendToState(id, bytes(d.value));
    case 'appendMany': return s.appendManyToStateJson(id, d.values.map((v) => JSON.parse(bytes(v)))).record;
    case 'edit': return s.editStateItem(id, d.index, bytes(d.value));
    case 'redact': return s.redactStateItems(id, d.start, d.end);
    case 'treeSet': return s.treeSet(id, d.entry.path, d.entry);
    case 'treeRemove': return s.treeRemove(id, d.path);
    case 'treeBatch': return s.treeBatch(id, d.ops.map((o) => (o.set ? { op: 'set', path: o.set.path, entry: o.set } : { op: 'remove', path: o.remove })));
    // A snapshot changes nothing but takes an id; where the first chronicle makes none, the value set again does.
    case 'compact': return s.compactState(id) ?? s.setState(id, s.getState(id));
    default: throw Error(`don't know how to ${d.op}`);
  }
}

const names = namesIn(to, from), catalog = `${path.resolve(to)}.catalog.json`;
fs.writeFileSync(catalog, catalogOf(JsStore, to, names));
const run = spawn(tool('chronicle-back'), [from, to, catalog], { stdio: ['ignore', 'pipe', 'inherit'] });
const lines = readline.createInterface({ input: run.stdout, crlfDelay: Infinity })[Symbol.asyncIterator]();
// Its first line comes once the old store is found to be as it was; before that nothing is written to it.
const begun = await lines.next();
fs.unlinkSync(catalog);
if (begun.done) process.exit(1);
const old = JsStore.open({ path: to });
// The first chronicle's own snapshots take ids; without them each record gets the one it had.
old.setAutoSnapshot(false);
const branches = new Map(old.listBranches().map((b) => [Number(b.id), b.name]));
const views = new Map();
const on = (branch) => { if (!views.has(branch)) views.set(branch, old.view(branches.get(branch))); return views.get(branch); };
const bytes = (v) => (typeof v === 'string' ? Buffer.from(v, 'utf8') : Buffer.from(v.hex, 'hex'));
const known = new Map(old.listStates().map((s) => [s.id, s.strategy]));

let count = 0, ended = false;
const check = (r, line) => { if (Number(r.id) !== line.id || Number(r.sequence) !== line.sequence) throw Error(`record ${line.id} (sequence ${line.sequence}) became ${r.id} (${r.sequence}): the old store isn't as it was at the import`); };
for await (const text of { [Symbol.asyncIterator]: () => lines }) {
  const line = JSON.parse(text);
  if (line.k === 'end') { ended = line.count === count; break; }
  count++;
  if (line.k === 'record') {
    const links = { causedBy: line.causedBy, linkedTo: line.linkedTo };
    const s = on(line.branch), any = line.causedBy.length + line.linkedTo.length > 0;
    check(line.encoding === 0 ? (any ? s.appendJsonWithLinks(line.type, JSON.parse(bytes(line.payload)), links) : s.appendJson(line.type, JSON.parse(bytes(line.payload)))) : any ? s.appendWithLinks(line.type, bytes(line.payload), links) : s.append(line.type, bytes(line.payload)), line);
  } else if (line.k === 'update') check(update(on(line.branch), line.state, line.do), line);
  else if (line.k === 'blob') { if (old.storeBlob(Buffer.from(line.hex, 'hex'), line.type) !== line.hash) throw Error(`blob ${line.hash} came out as another`); }
  else if (line.k === 'state') {
    const r = { id: line.id, strategy: line.strategy, ...(line.delta === null ? {} : { deltaSnapshotEvery: line.delta }), ...(line.full === null ? {} : { fullSnapshotEvery: line.full }) };
    if (known.has(line.id)) old.updateStateStrategy(r); else old.registerState(r);
    known.set(line.id, line.strategy);
  } else if (line.k === 'made') {
    const parent = branches.get(line.parent), has = on(line.parent), at = Number(old.listBranches().find((b) => b.name === parent).head);
    const kept = new Set(line.states), all = [...new Set([...known.keys(), ...names])].filter((s) => (line.at === at ? has.stateHeadOffset(s) !== null : has.getStateAt?.(s, line.at) != null || has.getStateJsonAt(s, line.at) !== null));
    const part = all.some((s) => !kept.has(s)) ? { stateIds: [...kept] } : null;
    const b = line.at === at ? (part ? (kept.size ? old.createBranchWithStates(line.name, parent, part) : old.createEmptyBranch(line.name, parent)) : old.createBranch(line.name, parent)) : part ? old.createBranchAtWithStates(line.name, parent, line.at, part) : old.createBranchAt(line.name, parent, line.at);
    if (Number(b.id) !== line.branch) throw Error(`branch ${line.name} was ${line.branch} and became ${b.id}`);
    branches.set(line.branch, line.name);
  } else if (line.k === 'gone') { old.deleteBranch(branches.get(line.branch)); branches.delete(line.branch); views.delete(line.branch); }
  else if (line.k === 'current') old.switchBranch(branches.get(line.branch));
  if (count % 20000 === 0) console.log(`${count} done`);
}
if (!ended) throw Error('the list of changes ended early: the old store is incomplete, start again from its copy');
old.close();
console.log(`${count} changes written back`);
