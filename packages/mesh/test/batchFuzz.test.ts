/**
 * Random batches over the documents of two homes, by a tab and both servers,
 * with refusals here and at the homes, and undo and redo. Of each batch, a home
 * takes all of its part or nothing; in the end all peers hold the same.
 *
 * BATCH_FUZZ_FROM / _SEEDS / _STEPS: other runs than the default ones.
 */
import { afterEach, expect, it, vi } from 'vitest';
import type { WriteHandle, WriteOutcome } from '../src/collection.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

const FROM = Number(process.env.BATCH_FUZZ_FROM ?? 1001);
const SEEDS = Number(process.env.BATCH_FUZZ_SEEDS ?? 60);
const STEPS = Number(process.env.BATCH_FUZZ_STEPS ?? 25);

interface Doc {
  id: string;
  x?: number;
}
/** 13 is refused by the home, 14 by whoever writes it. */
const validate = (raw: unknown, ctx: { decides: boolean }) => {
  const d = raw as Doc;
  if (d.x === 14 || (d.x === 13 && ctx.decides)) throw new Error('unlucky');
  return d;
};
const MODELS = declare({
  node: { parents: ['home', 'node'], validate },
  mark: { parents: ['node'], channels: ['runtime'] },
} as never);
const HOMES = ['A', 'B'];

function random(seed: number) {
  let s = seed >>> 0;
  return (n: number): number => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = Math.imul(s ^ (s >>> 15), s | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

const open: MeshPeer[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
  vi.restoreAllMocks();
});

async function run(seed: number): Promise<void> {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  const r = random(seed);
  const pairs = [createLoopbackPair('A', 'B'), createLoopbackPair('B', 'B#t')];
  const [ab, bt] = pairs;
  // (Not the real time: a seed would end one way or another.)
  let ms = 1_000_000;
  const peer = (id: string, ...transports: (typeof ab.a)[]) => {
    const p = createMeshPeer({
      models: MODELS,
      identity: { peerId: id },
      transports,
      now: () => ms,
    });
    open.push(p);
    return p;
  };
  const peers = [peer('A', ab.a), peer('B', ab.b, bt.a), peer('B#t', bt.b)];
  const [a, b] = peers;
  const types = ['node', 'mark'];
  const flush = async (n = 10) => {
    for (let i = 0; i < n; i++) for (const p of pairs) await p.flush();
  };
  a.grants.grant(atHome('A', 'B', types, RUCD));
  b.grants.grant(atHome('B', 'A', types, RUCD));
  b.grants.grant(atHome('B', 'B', types, RUCD));
  b.grants.grant({ ...atHome('A', 'B', types, RUCD), via: 'A' } as never);
  for (const [p, h] of [[a, 'A'], [b, 'B']] as const)
    for (const i of [1, 2]) colOf<Doc>(p, 'node').create({ id: `${h}${i}`, x: 0 });
  await flush();
  for (const [p, h] of [[a, 'B'], [b, 'A'], [peers[2], 'A'], [peers[2], 'B']] as const)
    void p.subscribe({ types, root: home(h) });
  await flush();
  for (const p of peers) p.clearUndoHistory();
  expect(colOf<Doc>(peers[2], 'node').all()).toHaveLength(4);

  let n = 0;
  const homeOf = (p: MeshPeer, id: string) => HOMES.find((h) => p.tree.isDescendant(id, h))!;
  const batches: Promise<{ home: string; o: WriteOutcome }[]>[] = [];
  for (let i = 0; i < STEPS; i++) {
    ms += r(2);
    const p = peers[r(3)];
    const nodes = colOf<Doc>(p, 'node');
    const k = r(10);
    if (k === 0) p.undo();
    else if (k === 1) p.redo();
    else {
      const parts: { home: string; h: WriteHandle }[] = [];
      p.batch(() => {
        for (let j = 1 + r(5); j; j--) {
          const all = nodes.all().map((d) => d.id);
          const id = all[r(all.length)];
          const h = HOMES[r(2)];
          const x = r(20) || 13;
          const op = r(9);
          if (op < 3 || !id) {
            const at = id && r(2) ? { rtype: 'node', id } : home(h);
            const where = at.rtype === 'home' ? h : homeOf(p, at.id);
            parts.push({ home: where, h: nodes.create({ id: `n${n++}`, x }, { parent: at }) });
          } else if (op < 6) parts.push({ home: homeOf(p, id), h: nodes.set(id, 'x', x) });
          else if (op < 7) parts.push({ home: homeOf(p, id), h: nodes.remove(id) });
          else if (op < 8) {
            const to = all[r(all.length)];
            // (Below itself is another refusal, to another home another.)
            parts.push({ home: homeOf(p, id), h: nodes.move(id, { parent: { rtype: 'node', id: to } }) });
          } else colOf<Doc>(p, 'mark').create({ id: `m${n++}` }, { parent: { rtype: 'node', id } });
        }
      });
      batches.push(Promise.all(parts.map(async ({ home, h }) => ({ home, o: await h.ack }))));
    }
    if (r(3) === 0) await pairs[r(2)].flush();
    if (r(5) === 0) await flush();
  }
  await flush();
  for (const done of await Promise.all(batches))
    for (const h of HOMES) {
      const ok = done.filter((d) => d.home === h).map((d) => d.o.status !== 'rejected');
      expect(new Set(ok).size, `one set of ${h}`).toBeLessThan(2);
    }
  const view = (p: MeshPeer, h: string) =>
    types
      .flatMap((t) => colOf<Doc>(p, t).all())
      .filter((d) => p.tree.isDescendant(d.id, h))
      .map((d) => `${d.id} ${d.x} ${p.tree.parentOf(d.id)?.id}`)
      .sort();
  for (const h of HOMES)
    for (const p of peers) expect(view(p, h), `${p.id} of ${h}`).toEqual(view(h === 'A' ? a : b, h));
  for (const p of peers)
    expect(types.flatMap((t) => colOf<Doc>(p, t).all()), `${p.id}: below nothing`).toHaveLength(
      view(p, 'A').length + view(p, 'B').length
    );
}

it.each(Array.from({ length: SEEDS }, (_, i) => FROM + i))('seed %i', run, 20_000);
