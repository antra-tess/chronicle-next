// What the first chronicle's own library says of a store that its log alone doesn't: which branch is in use,
// the branches, the states, and where each branch's states stand.
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import url from 'node:url';

export const tool = (name) => path.join(path.dirname(url.fileURLToPath(import.meta.url)), 'target/release', name);

/** The names of the states that hold values. One nobody registered has its name in the log only. */
export function namesIn(old, now) {
  const run = spawnSync(tool('chronicle-import'), ['names', old, ...(now ? [now] : [])], { encoding: 'utf8', maxBuffer: 1 << 30, stdio: ['ignore', 'pipe', 'inherit'] });
  if (run.status !== 0) process.exit(1);
  return JSON.parse(run.stdout);
}

/** The catalog of the store at `from`, as JSON text. */
export function catalogOf(JsStore, from, names) {
  // Opening the store would make the folder again, and hide that it is gone.
  if (!fs.existsSync(path.join(from, 'blobs'))) throw Error(`${from} has no folder of blobs`);
  const old = JsStore.open({ path: from });
  // Its lists come in another order each time, and two catalogs of one store have to be alike.
  const branches = old.listBranches().sort((a, b) => Number(a.id) - Number(b.id)), heads = [];
  const states = old.listStates().sort((a, b) => (a.id < b.id ? -1 : 1));
  for (const b of branches) {
    const view = old.view(b.name);
    for (const name of new Set([...states.map((s) => s.id), ...names])) {
      const at = view.stateHeadOffset(name);
      if (at !== null) heads.push([Number(b.id), name, at]);
    }
  }
  const text = JSON.stringify({ current: old.currentBranch().name, branches, states: states.map(({ id, strategy }) => ({ id, strategy })), heads });
  old.close();
  return text;
}
