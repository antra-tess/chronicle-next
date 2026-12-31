// A random history, written through either library, and the comparison of two stores that should hold the same.
import assert from 'node:assert/strict';

/** A history of `dir`'s store; `write` goes on with it through a library for `steps` steps. */
export function history(seed, dir) {
  let r = seed * 7919, n = 0, started = false;
  const rand = (n) => ((r = (Math.imul(r, 1103515245) + 12345) >>> 0), (r >>> 8) % n);
  const moments = [], blobs = [], rec = [];
  const item = () => ({ z: n++, text: 'é'.repeat(rand(30)) + 'x'.repeat(rand(9) ? rand(80) : 5000), a: { y: rand(5) / 4, b: [1, null, true] }, big: rand(3) ? undefined : 2 ** 40 + n });
  const write = (Lib, steps, to = dir, round = '') => {
    dir = to;
    let s = Lib.openOrCreate({ path: dir });
    if (!started) {
      const every = { deltaSnapshotEvery: 3 + rand(12), fullSnapshotEvery: 2 + rand(4) };
      s.registerState({ id: 'list', strategy: 'append_log', ...every });
      s.registerState({ id: 'other', strategy: 'append_log' });
      s.registerState({ id: 'value', strategy: 'snapshot' });
      s.registerState({ id: 'tree', strategy: 'tree', ...every });
      started = true;
    }
    for (let i = 0; i < steps; i++) {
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
      else if (x < 92) { const name = `b${round}${i}`; if (rand(2) && s.currentSequence() > 5) s.createBranchAt(name, s.currentBranch().name, 1 + rand(s.currentSequence())); else s.createBranch(name); if (rand(3)) s.switchBranch(name); }
      else if (x < 95) { const all = s.listBranches(); s.switchBranch(all[rand(all.length)].name); }
      else if (x < 96) { const all = s.listBranches().filter((b) => b.name !== 'main' && b.id !== s.currentBranch().id); if (all.length > 2) s.deleteBranch(all[rand(all.length)].name); }
      else if (x < 97) { s.close(); s = Lib.open({ path: dir }); }
      else if (x < 98) s.compactState(st);
      // Names nobody registered hold values too.
      else if (x < 99) s.setStateJson('loose', { v: n++ });
      else s.appendToStateJson('loose list', item());
      if (rand(12) === 0) moments.push([s.currentBranch().name, s.currentSequence()]);
    }
    s.close();
  };
  return { write, moments, blobs, rand };
}

const said = (r, times) => r && { id: r.id, sequence: r.sequence, branch: r.branch ?? r.branchId, type: r.recordType ?? r.type, causedBy: r.causedBy, linkedTo: r.linkedTo, ...(times ? { timestamp: r.timestamp } : {}) };
const branches = (s, times) => s.listBranches().map((b) => ({ ...b, ...(times ? {} : { created: 0, createdAt: 0 }) })).sort((a, b) => a.id - b.id);

/** Everything two stores say, compared; without `times` for what was written at another time. */
export function compare(old, now, what, { moments, blobs }, times = true) {
  const states = ['list', 'other', 'value', 'tree', 'loose', 'loose list'];
  assert.equal(now.currentBranch().name, old.currentBranch().name, what);
  assert.deepEqual(branches(now, times), branches(old, times), `${what}: branches`);
  for (const b of old.listBranches()) {
    const [o, k] = [old.view(b.name), now.view(b.name)];
    const mine = (s) => s.query({}).map((r) => [Number(r.id), Number(r.sequence), r.recordType]);
    assert.deepEqual(mine(k), mine(o), `${what}: the records of ${b.name}`);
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
    assert.deepEqual(said(z, times), said(a, times), `${what}: record ${id}`);
    if (a && a.recordType === 'note') assert.ok(a.payload.equals(z.payload), `${what}: payload ${id}`);
  }
}
