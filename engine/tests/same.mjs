// Compares an imported store with the one it came from, each through its own library:
// node tests/same.mjs <first chronicle's folder> <this engine's folder> <old store> <new store> [moments] [records]
// TIMES=no leaves out records' times, which a store written back into gives its own.
import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import path from 'node:path';

const [first, second, from, to, moments = '1200', records = '40000'] = process.argv.slice(2);
const load = (dir) => createRequire(import.meta.url)(path.resolve(dir, 'index.js')).JsStore;
const old = load(first).open({ path: from }), now = load(second).open({ path: to });
const t0 = performance.now(), say = (...a) => console.log(`${((performance.now() - t0) / 1e3).toFixed(0)}s`, ...a);
// To the letter, field order too: a reader may send what it reads on as it is.
// But the first chronicle reads some decimals off in their last digit, which are counted apart.
let decimals = 0;
const near = (x) => JSON.stringify(x, (_, v) => (typeof v === 'number' && !Number.isInteger(v) ? Number(v.toPrecision(15)) : v));
const alike = (x, y) => JSON.stringify(x) === JSON.stringify(y) || (near(x) === near(y) && ++decimals > 0);
const same = (x, y) => {
  if (Array.isArray(x) && Array.isArray(y)) { if (x.length !== y.length) return `${x.length} items there, ${y.length} here`; for (let i = 0; i < x.length; i++) if (!alike(x[i], y[i])) return `item ${i}`; return ''; }
  return alike(x, y) ? '' : 'value';
};
const read = (f) => { try { return [f(), null]; } catch (e) { return [null, String(e.message).slice(0, 120)]; } };
const compare = (f, g, what, bad) => { const [a, e] = read(f), [b, h] = read(g); const d = e || h ? (e && h ? '' : `there: ${e ?? 'reads'}; here: ${h ?? 'reads'}`) : same(a, b); if (d) bad.push([what, d]); };
const parts = (v, s) => { if (v.getStateLen(s) <= 20000) return null; return (a) => JSON.parse(v.getStateSlice(s, a, 20000)); };

const B = old.listBranches(), S = old.listStates().map((s) => s.id), key = (b) => JSON.stringify(b);
const N = new Map(now.listBranches().map((b) => [b.name, b]));
say('branches', B.length, 'of', N.size, 'different', B.filter((b) => key(b) !== key(N.get(b.name))).length, '| current', old.currentBranch().name === now.currentBranch().name);
const done = new Map(); let n = 0; const bad = [];
for (const b of B) { const [o, k] = [old.view(b.name), now.view(b.name)]; for (const s of S) { const at = o.stateHeadOffset(s); if (at === null) { if (k.stateHeadOffset(s) !== null) bad.push([`${b.name} ${s}`, 'only here']); continue; } n++; const id = k.stateHeadOffset(s); if (done.has(at)) { if (done.get(at) !== id) bad.push([`${b.name} ${s}`, 'another version']); continue; } done.set(at, id); const [x, y] = [parts(o, s), parts(k, s)]; if (x) { const len = o.getStateLen(s); if (k.getStateLen(s) !== len) bad.push([`${b.name} ${s}`, 'length']); for (let a = 0; a < len; a += 20000) compare(() => x(a), () => y(a), `${b.name} ${s} from ${a}`, bad); } else compare(() => o.getStateJson(s), () => k.getStateJson(s), `${b.name} ${s}`, bad); } }
say('newest versions', n, 'distinct', done.size, 'different', bad.length, JSON.stringify(bad.slice(0, 12)));
let r = 4242; const rand = (m) => ((r = (Math.imul(r, 1103515245) + 12345) >>> 0), (r >>> 4) % m);
const big = new Set(S.filter((s) => (old.getStateLen(s) ?? 0) > 20000 || s.endsWith(':summaries'))); let large = 0, t = 0; const past = [];
for (let i = 0; t < Number(moments) && i < 20 * Number(moments); i++) { const b = B[rand(B.length)], s = S[rand(S.length)]; if (big.has(s) && ++large > 25) continue; if (old.view(b.name).stateHeadOffset(s) === null) continue; const at = 1 + rand(b.head); t++; compare(() => old.view(b.name).getStateJsonAt(s, at), () => now.view(b.name).getStateJsonAt(s, at), `${b.name} ${s} at ${at}`, past); }
say('past moments', t, 'different', past.length, JSON.stringify(past.slice(0, 12)));
const total = old.stats().recordCount, wrong = []; let kinds = {};
for (let i = 0; i < Number(records); i++) { const id = String(i % 2 ? total - rand(Math.min(total, 20000)) : 1 + rand(total)); const [a, b] = [old.getRecord(id), now.getRecord(id)]; const f = (x) => x && [x.id, x.sequence, x.branch ?? x.branchId, x.recordType ?? x.type, process.env.TIMES === 'no' ? '' : x.timestamp].join(); const kind = a?.recordType ?? a?.type ?? 'none'; kinds[kind] = (kinds[kind] ?? 0) + 1; if (f(a) !== f(b) || (a && kind !== 'state_update' && !a.payload.equals(b.payload))) wrong.push([id, f(a), f(b)]); }
say('records', records, JSON.stringify(kinds), 'different', wrong.length, JSON.stringify(wrong.slice(0, 5)));
const [os, ns] = [old.stats(), now.stats()]; say('stats', JSON.stringify(os), JSON.stringify(ns));
const names = new Set(); for (const s of S) { const b = old.getState(s); if (b && b.length < 700e6) for (let i = 0; i < b.length; i += 50e6) for (const m of b.subarray(i, i + 50e6 + 200).toString('latin1').matchAll(/"hash":"([0-9a-f]{64})"/g)) names.add(m[1]); }
let blobs = 0; const lost = []; for (const h of names) { const [a] = read(() => old.getBlob(h)), [b] = read(() => now.getBlob(h)); if (!a) { if (b) lost.push([h, 'only here']); continue; } blobs++; if (!b || createHash('sha256').update(b).digest('hex') !== h || !a.equals(b)) lost.push(h); }
say('blobs the current branch names', blobs, 'different', lost.length); old.close(); now.close();
say('read alike but for the last digit of a decimal', decimals);
process.exitCode = bad.length + past.length + wrong.length + lost.length ? 1 : 0;
