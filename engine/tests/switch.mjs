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
    s.close();
    assert.ok(run('import.mjs', from, to, 'rest').ok, 'opening it changes nothing');
    s = New.open({ path: to });
    change(s);
    s.close();
    assert.ok(!run('import.mjs', from, to, 'rest').ok, `a store changed since its import takes no rest: ${change}`);
  }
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
  fs.rmSync(tmp, { recursive: true });
}
console.log('all the same');
