// Random histories written by the first chronicle, imported, and compared through both libraries.
// node tests/import.mjs <first chronicle's folder> <this engine's folder> [seeds]
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const [first, second, seeds = '12'] = process.argv.slice(2).map((a, i) => (i < 2 ? path.resolve(a) : a));
const load = (dir) => createRequire(import.meta.url)(path.join(dir, 'index.js')).JsStore;
const Old = load(first), New = load(second);
const here = path.dirname(new URL(import.meta.url).pathname);
const said = (r) => r && { id: r.id, sequence: r.sequence, branch: r.branch ?? r.branchId, type: r.recordType ?? r.type, timestamp: r.timestamp, causedBy: r.causedBy, linkedTo: r.linkedTo };

for (let seed = 1; seed <= Number(seeds); seed++) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-import-'));
  const from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  let r = seed * 7919;
  const rand = (n) => ((r = (Math.imul(r, 1103515245) + 12345) >>> 0), (r >>> 8) % n);
  let s = Old.openOrCreate({ path: from });
  const every = { deltaSnapshotEvery: 3 + rand(12), fullSnapshotEvery: 2 + rand(4) };
  s.registerState({ id: 'list', strategy: 'append_log', ...every });
  s.registerState({ id: 'other', strategy: 'append_log' });
  s.registerState({ id: 'value', strategy: 'snapshot' });
  s.registerState({ id: 'tree', strategy: 'tree', ...every });
  let n = 0;
  const moments = [], blobs = [];
  const item = () => ({ z: n++, text: 'é'.repeat(rand(30)) + 'x'.repeat(rand(9) ? rand(80) : 5000), a: { y: rand(5) / 4, b: [1, null, true] }, big: rand(3) ? undefined : 2 ** 40 + n });
  const rec = [];
  for (let i = 0; i < 700; i++) {
    const x = rand(100), st = rand(4) ? 'list' : 'other', len = s.getStateLen(st) ?? 0;
    if (x < 42) s.appendToStateJson(st, item());
    else if (x < 47 && s.appendManyToStateJson) s.appendManyToStateJson(st, Array.from({ length: 1 + rand(9) }, item));
    else if (x < 56 && len) s.editStateItem(st, rand(2) ? len - 1 - rand(Math.min(4, len)) : rand(len), Buffer.from(JSON.stringify(item())));
    else if (x < 62 && len) { const at = rand(2) ? Math.max(0, len - rand(5)) : rand(len); s.redactStateItems(st, at, at + rand(5)); }
    else if (x < 64) s.setStateJson(st, rand(3) ? (s.getStateJson(st) ?? []).concat([item()]) : [item(), item()]);
    else if (x < 71) s.setStateJson('value', rand(5) ? { v: n++, pad: 'p'.repeat(rand(9000)) } : [item(), n++]);
    else if (x < 82) { const p = `d${rand(4)}/f${rand(30)}`; if (rand(4)) s.treeSet('tree', p, { blobHash: 'ab'.repeat(32), size: n++, mode: 420 }); else s.treeRemove('tree', p); }
    else if (x < 86) rec.push(s.appendJson('note', { n: n++ }, rec.length && rand(2) ? [String(rec.at(-1).id)] : undefined).id && s.appendJson('note', { n }));
    else if (x < 89) blobs.push(s.storeBlob(Buffer.alloc(rand(60000), n++ & 255), rand(2) ? 'image/png' : 'text/plain'));
    else if (x < 92) { const name = `b${i}`; if (rand(2) && s.currentSequence() > 5) s.createBranchAt(name, s.currentBranch().name, 1 + rand(s.currentSequence())); else s.createBranch(name); if (rand(3)) s.switchBranch(name); }
    else if (x < 95) { const all = s.listBranches(); s.switchBranch(all[rand(all.length)].name); }
    else if (x < 96) { const all = s.listBranches().filter((b) => b.name !== 'main' && b.id !== s.currentBranch().id); if (all.length > 2) s.deleteBranch(all[rand(all.length)].name); }
    else if (x < 97) { s.close(); s = Old.open({ path: from }); }
    else if (x < 98) s.compactState(st);
    if (rand(12) === 0) moments.push([s.currentBranch().name, s.currentSequence()]);
  }
  s.close();
  const before = fs.readFileSync(path.join(from, 'records.log'));
  const run = spawnSync('node', [path.join(here, '../import.mjs'), first, from, to], { encoding: 'utf8' });
  assert.equal(run.status, 0, `seed ${seed}: ${run.stdout}${run.stderr}`);
  assert.ok(before.equals(fs.readFileSync(path.join(from, 'records.log'))), 'the old log is unchanged');
  const compare = (old, now, what) => {
    const states = ['list', 'other', 'value', 'tree'];
    assert.equal(now.currentBranch().name, old.currentBranch().name, what);
    assert.deepEqual(now.listBranches().map((b) => ({ ...b })).sort((a, b) => a.id - b.id), old.listBranches().map((b) => ({ ...b })).sort((a, b) => a.id - b.id), `${what}: branches`);
    for (const b of old.listBranches()) {
      const [o, k] = [old.view(b.name), now.view(b.name)];
      for (const st of states) {
        assert.equal(JSON.stringify(k.getStateJson(st)), JSON.stringify(o.getStateJson(st)), `${what}: ${st} on ${b.name}, to the letter`);
        // The first chronicle goes on giving a list's length after something else replaced it.
        if (Array.isArray(o.getStateJson(st))) assert.equal(k.getStateLen(st), o.getStateLen(st), `${what}: length of ${st} on ${b.name}`);
      }
    }
    const there = new Set(old.listBranches().map((b) => b.name));
    for (const [b, at] of moments) if (there.has(b)) for (const st of states) assert.equal(JSON.stringify(now.view(b).getStateJsonAt(st, at)), JSON.stringify(old.view(b).getStateJsonAt(st, at)), `${what}: ${st} on ${b} at ${at}`);
    for (const h of blobs) assert.ok(now.getBlob(h).equals(old.getBlob(h)), `${what}: blob`);
    assert.deepEqual(now.getRecordIdsByType('note'), old.getRecordIdsByType('note'), `${what}: records by type`);
    for (let id = 1; id <= old.stats().recordCount; id++) {
      const [a, z] = [old.getRecord(String(id)), now.getRecord(String(id))];
      assert.deepEqual(said(z), said(a), `${what}: record ${id}`);
      if (a && a.recordType === 'note') assert.ok(a.payload.equals(z.payload), `${what}: payload ${id}`);
    }
  };
  let old = Old.open({ path: from }), now = New.open({ path: to });
  compare(old, now, `seed ${seed}`);
  // Both go on alike: what is written after the import builds on it.
  for (const k of [old, now]) { k.appendToStateJson('list', { after: 1 }); k.editStateItem('list', 0, Buffer.from('{"after":2}')); k.createBranch('later'); k.view('later').setStateJson('value', { later: true }); k.close(); }
  for (const f of ['index.db', 'index.db-wal', 'index.db-shm']) fs.rmSync(path.join(to, f), { force: true });
  old = Old.open({ path: from }); now = New.open({ path: to });
  for (const b of ['main', 'later']) for (const st of ['list', 'value', 'tree']) assert.deepEqual(now.view(b).getStateJson(st), old.view(b).getStateJson(st), `seed ${seed}: after more writes`);
  const count = old.stats().recordCount;
  old.close(); now.close();
  fs.rmSync(tmp, { recursive: true });
  console.log(`seed ${seed}: ${count} records, ${old.listBranches ? moments.length : 0} moments: ${run.stdout.trim().split('\n').at(-1).slice(0, 230)}`);
}
console.log('all the same');
