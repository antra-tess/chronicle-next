// The newest version of every state on the branch in use, compared to the letter through each store's own library:
// node current.mjs <first chronicle's folder> <this engine's folder> <old store> <new store> [quick]
// With `quick`, only the length and the newest 20,000 items of long lists.
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import url from 'node:url';

const [first, second, a, b, how] = process.argv.slice(2);
// Of a state nobody registered only the log has the name.
const tool = path.join(path.dirname(url.fileURLToPath(import.meta.url)), 'target/release/chronicle-import');
const named = spawnSync(tool, ['names', a, b], { encoding: 'utf8', maxBuffer: 1 << 30, stdio: ['ignore', 'pipe', 'inherit'] });
if (named.status !== 0) process.exit(1);
const load = (dir) => createRequire(import.meta.url)(path.resolve(dir, 'index.js')).JsStore;
const old = load(first).open({ path: a }), now = load(second).open({ path: b });
let states = 0, items = 0;
const bad = [];
const [x, y] = [old.currentBranch(), now.currentBranch()];
if (x.name !== y.name || Number(x.head) !== Number(y.head)) bad.push('the branch in use');
const names = (s) => JSON.stringify(s.listBranches().map((b) => [Number(b.id), b.name, Number(b.head)]).sort((p, q) => p[0] - q[0]));
if (names(old) !== names(now)) bad.push('the branches');
const registered = old.listStates();
const others = JSON.parse(named.stdout).filter((n) => !registered.some((s) => s.id === n)).map((id) => ({ id, strategy: null }));
for (const { id, strategy } of [...registered, ...others]) {
  const len = old.getStateLen(id);
  states++;
  if (strategy !== 'append_log' || !(len > 5000)) { if (JSON.stringify(old.getStateJson(id)) !== JSON.stringify(now.getStateJson(id))) bad.push(id); continue; }
  if (now.getStateLen(id) !== len) bad.push(`${id}: length`);
  for (let i = how === 'quick' ? Math.max(0, len - 20000) : 0; i < len; i += 5000) {
    items += Math.min(5000, len - i);
    if (JSON.stringify(JSON.parse(old.getStateSlice(id, i, 5000))) !== JSON.stringify(JSON.parse(now.getStateSlice(id, i, 5000)))) { bad.push(`${id} from ${i}`); break; }
  }
}
console.log(`compared ${states} states and ${items} items of long lists on "${y.name}": ${bad.length ? 'DIFFERENT: ' + bad.join(', ') : 'all the same'}`);
old.close(); now.close();
process.exitCode = bad.length ? 1 : 0;
