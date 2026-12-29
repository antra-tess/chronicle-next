// Random histories written by the first chronicle, imported, and compared through both libraries.
// node tests/import.mjs <first chronicle's folder> <this engine's folder> [seeds]
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { compare, history } from './history.mjs';

const [first, second, seeds = '12'] = process.argv.slice(2).map((a, i) => (i < 2 ? path.resolve(a) : a));
const load = (dir) => createRequire(import.meta.url)(path.join(dir, 'index.js')).JsStore;
const Old = load(first), New = load(second);
const here = path.dirname(new URL(import.meta.url).pathname);

for (let seed = 1; seed <= Number(seeds); seed++) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'chronicle-import-'));
  const from = path.join(tmp, 'old'), to = path.join(tmp, 'new');
  const h = history(seed, from), { moments } = h;
  h.write(Old, 700);
  const before = fs.readFileSync(path.join(from, 'records.log'));
  const run = spawnSync('node', [path.join(here, '../import.mjs'), first, from, to], { encoding: 'utf8' });
  assert.equal(run.status, 0, `seed ${seed}: ${run.stdout}${run.stderr}`);
  assert.ok(before.equals(fs.readFileSync(path.join(from, 'records.log'))), 'the old log is unchanged');
  let old = Old.open({ path: from }), now = New.open({ path: to });
  compare(old, now, `seed ${seed}`, h);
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
