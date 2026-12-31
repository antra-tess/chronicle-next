// The whole switch and the way back: a store imported, what it got since brought over, written to by the
// new engine, and written back into the first chronicle's store. All of it random.
// node tests/switch.mjs <first chronicle's folder> <this engine's folder> [seeds]
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { compare, history } from './history.mjs';

const [first, second, seeds = '12', start = '1'] = process.argv.slice(2).map((a, i) => (i < 2 ? path.resolve(a) : a));
const load = (dir) => createRequire(import.meta.url)(path.join(dir, 'index.js')).JsStore;
const Old = load(first), New = load(second);
const here = path.dirname(new URL(import.meta.url).pathname);
const run = (script, ...args) => { const r = spawnSync('node', [path.join(here, '..', script), first, ...args], { encoding: 'utf8' }); return { ok: r.status === 0, said: r.stdout + r.stderr }; };

for (let seed = Number(start); seed < Number(start) + Number(seeds); seed++) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-'));
  const from = path.join(tmp, 'old'), to = path.join(tmp, 'new'), what = `seed ${seed}`;
  const h = history(seed, from);
  const both = (f) => { const old = Old.open({ path: from }), now = New.open({ path: to }); try { f(old, now); } finally { old.close(); now.close(); } };
  h.write(Old, 400);
  let r = run('import.mjs', from, to);
  assert.ok(r.ok, `${what}: ${r.said}`);
  for (const round of ['r1', 'r2']) {
    h.write(Old, 150, from, round);
    r = run('import.mjs', from, to, 'rest');
    assert.ok(r.ok, `${what}, ${round}: ${r.said}`);
    both((old, now) => compare(old, now, `${what}, the rest ${round}`, h));
  }
  // From here only the new one is written to, then the old one gets it all.
  h.write(New, 400, to, 'n');
  assert.ok(!run('import.mjs', from, to, 'rest').ok, `${what}: a store with records of its own takes no rest`);
  r = run('back.mjs', to, from);
  assert.ok(r.ok, `${what}, back: ${r.said}`);
  both((old, now) => compare(old, now, `${what}, back`, h, false));
  // The old one works on as before, and a second way back into it is refused.
  const size = fs.statSync(path.join(from, 'records.log')).size;
  assert.ok(!run('back.mjs', to, from).ok, `${what}: written back twice`);
  assert.equal(fs.statSync(path.join(from, 'records.log')).size, size, `${what}: and nothing of it written`);
  h.write(Old, 100, from, 'o');
  fs.rmSync(tmp, { recursive: true });
  console.log(`${what}: ${r.said.trim().split('\n').at(-1)}`);
}
{
  // A deleted branch's number isn't given out again, and a store changed since its import takes no rest.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-')), from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  let s = Old.openOrCreate({ path: from });
  s.registerState({ id: 'list', strategy: 'append_log' });
  s.appendToStateJson('list', 'base');
  s.createBranch('discarded');
  s.view('discarded').setStateJson('list', ['private']);
  s.deleteBranch('discarded');
  s.close();
  assert.ok(run('import.mjs', from, to).ok);
  s = New.open({ path: to });
  s.createBranch('fresh');
  const v = s.view('fresh');
  assert.deepEqual(v.query({}), [], 'a new branch has no records');
  v.appendToStateJson('list', 'more');
  assert.deepEqual(v.getStateJsonAt('list', 2), ['base', 'more']);
  s.close();
  const r = run('back.mjs', to, from);
  assert.ok(r.ok, r.said);
  s = Old.open({ path: from });
  assert.deepEqual([s.getStateJson('list'), s.view('fresh').getStateJson('list')], [['base'], ['base', 'more']]);
  s.close();
  for (const change of [(k) => k.createBranch('mine'), (k) => k.registerState({ id: 'mine', strategy: 'snapshot' }), (k) => k.storeBlob(Buffer.from('mine'), 'text/plain')]) {
    fs.rmSync(to, { recursive: true });
    assert.ok(run('import.mjs', from, to).ok);
    s = New.open({ path: to });
    s.registerStateFieldIndex('list', '/x', 'string');
    s.close();
    assert.ok(run('import.mjs', from, to, 'rest').ok, 'opening it changes nothing, nor does indexing a field');
    s = New.open({ path: to });
    change(s);
    s.close();
    assert.ok(!run('import.mjs', from, to, 'rest').ok, `a store changed since its import takes no rest: ${change}`);
  }
  fs.rmSync(tmp, { recursive: true });
}
{
  // A branch made with some of the states gets no others back, registered or not; and one made and deleted before the import left its number used.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-')), from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  let s = Old.openOrCreate({ path: from });
  s.registerState({ id: 'a', strategy: 'snapshot' });
  s.setStateJson('a', 'public');
  s.setStateJson('z', 'private');
  s.setStateJson('z', 'private too');
  s.createBranch('gone');
  s.deleteBranch('gone');
  s.close();
  const other = path.join(tmp, 'other');
  fs.cpSync(from, other, { recursive: true });
  assert.ok(run('import.mjs', from, to).ok);
  s = New.open({ path: to });
  s.createBranchWithStates('head', 'main', { stateIds: ['a'] });
  s.createBranchAtWithStates('past', 'main', 2, { stateIds: ['a'] });
  s.createEmptyBranch('empty', 'main');
  s.view('head').setStateJson('z', 'its own');
  s.close();
  // The same log, but another branch: not the store that was imported.
  s = Old.open({ path: other });
  s.createBranch('theirs');
  s.close();
  assert.ok(!run('back.mjs', to, other).ok, 'a store with other branches');
  const r = run('back.mjs', to, from);
  assert.ok(r.ok, r.said);
  s = Old.open({ path: from });
  assert.deepEqual(['head', 'past', 'empty'].map((b) => [s.view(b).getStateJson('a'), s.view(b).getStateJson('z')]), [['public', 'its own'], ['public', null], [null, null]]);
  assert.equal(s.view('head').getStateJsonAt('z', 2), null, 'nor its past');
  s.close();
  fs.rmSync(tmp, { recursive: true });
}
{
  // What would join into another list is refused, a readable folder of blobs is read wherever it is, and a damaged blob is named.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-')), from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  let s = Old.openOrCreate({ path: from });
  s.registerState({ id: 'list', strategy: 'append_log' });
  s.registerState({ id: 'tree', strategy: 'tree' });
  const [kept, spoilt] = ['one', 'two'].map((t) => s.storeBlob(Buffer.from(t.repeat(400)), 'text/plain'));
  const tree = { f: { blob_hash: 'ab'.repeat(32), size: 9, mode: 420, note: 'mine' } };
  s.setStateJson('tree', tree);
  s.treeSet('tree', 'g', { blobHash: 'cd'.repeat(32), size: 1, mode: 420 });
  const files = s.treeList('tree').map((e) => e.path);
  s.close();
  const shard = (h) => path.join(from, 'blobs', h.slice(0, 2));
  fs.renameSync(shard(kept), path.join(tmp, 'elsewhere'));
  fs.symlinkSync(path.join(tmp, 'elsewhere'), shard(kept));
  fs.truncateSync(path.join(shard(spoilt), spoilt), 30);
  let r = run('import.mjs', from, to);
  assert.ok(r.ok, r.said);
  assert.match(r.said, new RegExp(`WARNING: 1 blob\\(s\\) are damaged.*${spoilt}`));
  s = New.open({ path: to });
  assert.equal(s.getBlob(kept).toString(), 'one'.repeat(400));
  assert.deepEqual(s.treeList('tree').map((e) => e.path), files);
  assert.deepEqual(s.getStateJsonAt('tree', 1), tree);
  s.close();
  s = Old.open({ path: from });
  s.appendToState('list', Buffer.from('1,2'));
  s.close();
  r = run('import.mjs', from, path.join(tmp, 'again'));
  assert.ok(!r.ok && /isn't JSON/.test(r.said), r.said);
  fs.rmSync(tmp, { recursive: true });
}
{
  // A number reads the same whichever way it is asked for, and as it was written.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-')), s = New.openOrCreate({ path: path.join(tmp, 's') });
  s.registerState({ id: 'list', strategy: 'append_log' });
  let r = 7;
  const numbers = Array.from({ length: 3000 }, () => ((r = (Math.imul(r, 1103515245) + 12345) >>> 0) % 9973) / (1 + ((r >>> 9) % 997)));
  for (let i = 0; i < 3000; i += 100) s.appendToStateJson('list', numbers.slice(i, i + 100));
  const places = new BigUint64Array(new Uint8Array(s.getStateItemPlaces('list')).buffer);
  for (const read of [s.getStateJson('list'), JSON.parse(s.getStateSlice('list', 0, 30)), JSON.parse(s.getItemsAtPlaces(Array.from(places, Number))), Array.from(places, (_, i) => s.getStateItemJson('list', i))]) assert.deepEqual(read.flat(), numbers);
  s.close();
  // The first chronicle misreads some of them in the last digit. The check after a move passes over that, and over nothing larger.
  const from = path.join(tmp, 'old'), to = path.join(tmp, 'new'), check = () => run('current.mjs', second, from, to, 'quick');
  let k = Old.openOrCreate({ path: from });
  k.registerState({ id: 'list', strategy: 'append_log' });
  k.setStateJson('list', numbers);
  k.setStateJson('one', { all: numbers });
  assert.notDeepEqual(k.getStateJson('one').all, numbers, 'premise: it misreads some');
  k.close();
  assert.ok(run('import.mjs', from, to).ok);
  assert.ok(check().ok, check().said);
  k = New.open({ path: to });
  k.setStateJson('one', { all: numbers.map((n, i) => (i === 7 ? n * (1 + 1e-12) : n)) });
  k.close();
  assert.match(check().said, /DIFFERENT: .*one/);
  fs.rmSync(tmp, { recursive: true });
}
{
  // Only the store that was imported gets the rest, or what came after: not a copy that went another way, whatever tells them apart.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-switch-')), from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  let s = Old.openOrCreate({ path: from });
  s.registerState({ id: 'v', strategy: 'snapshot' });
  s.setStateJson('v', 1);
  const shard = (h) => path.join(from, 'blobs', h.slice(0, 2)), blob = s.storeBlob(Buffer.from('kept'.repeat(99)), 'text/plain');
  s.close();
  const early = path.join(tmp, 'early'), copy = (to) => { fs.rmSync(to, { recursive: true, force: true }); fs.cpSync(from, to, { recursive: true }); return to; };
  const change = (dir, f) => { const k = Old.open({ path: dir }); f(k); k.close(); };
  for (const [what, f] of [['a blob', (k) => k.storeBlob(Buffer.from('new'.repeat(99)), 'text/plain')], ['a branch number', (k) => { k.createBranch('x'); k.deleteBranch('x'); }]]) {
    copy(early);
    change(from, f);
    fs.rmSync(to, { recursive: true, force: true });
    assert.ok(run('import.mjs', from, to).ok);
    const k = New.open({ path: to });
    k.setStateJson('v', 2);
    k.close();
    const r = run('back.mjs', to, early);
    assert.ok(!r.ok && /isn't as it was/.test(r.said), `${what}: ${r.said}`);
    assert.ok(run('back.mjs', to, copy(path.join(tmp, 'right'))).ok, what);
  }
  copy(early);
  change(from, (k) => k.createBranch('alpha'));
  change(early, (k) => { k.createBranch('beta'); k.view('beta').setStateJson('v', 'B'); });
  fs.rmSync(to, { recursive: true });
  assert.ok(run('import.mjs', from, to).ok);
  let r = run('import.mjs', early, to, 'rest');
  assert.ok(!r.ok && /isn't that one/.test(r.said), r.said);
  // Blobs that can't be listed stop it.
  fs.renameSync(shard(blob), path.join(tmp, 'away'));
  fs.symlinkSync(path.join(tmp, 'nowhere'), shard(blob));
  r = run('import.mjs', from, path.join(tmp, 'again'));
  assert.ok(!r.ok && /can't be listed/.test(r.said), r.said);
  fs.renameSync(path.join(from, 'blobs'), path.join(tmp, 'all'));
  r = run('import.mjs', from, path.join(tmp, 'again2'));
  assert.ok(!r.ok && /no folder of blobs/.test(r.said), r.said);
  fs.rmSync(tmp, { recursive: true });
}
console.log('all the same');
