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
console.log('all the same');
