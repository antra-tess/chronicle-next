// Imports a store of the first chronicle: node import.mjs <its @animalabs/chronicle folder> <old store> <new store> [rest]
// With `rest`, brings over what the old store got since it was imported to the new one.
// Stop whatever uses the old store first. Its records and blobs aren't changed; its own library opens it once.
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import url from 'node:url';

const [library, from, to, rest = ''] = process.argv.slice(2);
if (!to) throw Error('node import.mjs <@animalabs/chronicle folder> <old store> <new store>');
const { JsStore } = createRequire(import.meta.url)(path.resolve(library, 'index.js'));
const old = JsStore.open({ path: from });
const current = old.currentBranch().name, branches = old.listBranches(), states = old.listStates(), heads = [];
for (const b of branches) {
  const view = old.view(b.name);
  for (const s of states) {
    const at = view.stateHeadOffset(s.id);
    if (at !== null) heads.push([Number(b.id), s.id, at]);
  }
}
old.close();
const catalog = `${path.resolve(to)}.catalog.json`;
fs.writeFileSync(catalog, JSON.stringify({ current, branches, states: states.map(({ id, strategy }) => ({ id, strategy })), heads }));
const here = path.dirname(url.fileURLToPath(import.meta.url));
const run = spawnSync(path.join(here, 'target/release/chronicle-import'), [from, to, catalog, rest], { stdio: 'inherit' });
fs.unlinkSync(catalog);
process.exitCode = run.status ?? 1;
