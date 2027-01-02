/**
 * Random tree edits from several peers over links that deliver late: once
 * everything has arrived, every peer holds what the home holds — documents,
 * places, sibling order — and no two peers disagree on what was refused.
 * Not covered: a second server, lost links, ack timeouts, rooted subscriptions.
 * Seeded: a failure names its seed. To look at one, or run many:
 *   TREE_FUZZ_FROM=<seed> TREE_FUZZ_SEEDS=1 TREE_FUZZ_TRACE=1 vitest run treeFuzz
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { WriteHandle } from '../src/collection.js';
import { watchParents } from './parents.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { declare, colOf } from './declare.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}
const MODELS = {
  node: { parents: ['home', 'node'] },
  part: { parents: ['node'] },
  status: { channels: ['runtime'], parents: ['node'] },
};
const TYPES = Object.keys(MODELS);
const SEEDS = Number(process.env.TREE_FUZZ_SEEDS ?? 40);
const FROM = Number(process.env.TREE_FUZZ_FROM ?? 1);
const STEPS = Number(process.env.TREE_FUZZ_STEPS ?? 90);
const TRACE = !!process.env.TREE_FUZZ_TRACE;

function rng(seed: number) {
  let a = seed * 0x9e3779b1;
  return (n: number): number => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

/** What `p` holds: every document with its value and place, and the index. */
function state(p: MeshPeer) {
  const out: Record<string, unknown> = {};
  for (const t of TYPES)
    for (const d of colOf<Doc>(p, t).all()) {
      const at = colOf<Doc>(p, t).replica.placeOf(d.id);
      out[d.id] = [t, d, at?.parent, at?.order, p.tree.parentOf(d.id)];
    }
  const order = Object.fromEntries(
    ['S', ...Object.keys(out)].map((id) => [
      id,
      p.tree
        .children(id)
        .filter((c) => TYPES.includes(c.rtype))
        .map((c) => c.id),
    ])
  );
  return { out, order };
}

async function run(seed: number) {
  const r = rng(seed);
  const links: LoopbackPair[] = [];
  let ms = 1_000_000;
  const mk = (peerId: string, transports: LoopbackPair['a'][]) => {
    const p = createMeshPeer({
      identity: { peerId },
      models: declare(MODELS),
      transports,
      ackTimeoutMs: 60_000,
      now: () => ms,
    });
    for (const t of TYPES) p.collection(t);
    return p;
  };
  const tabs = ['S#a', 'S#b', 'S#c'];
  for (const t of tabs) links.push(createLoopbackPair('S', t));
  const s = mk('S', links.map((l) => l.a));
  const peers = [s, ...tabs.map((t, i) => mk(t, [links[i].b]))];
  s.grants.grant(atHome('S', 'S', TYPES, RUCD));
  const flush = async () => {
    for (let i = 0; i < 10; i++) for (const l of links) await l.flush();
  };
  await flush();
  for (const p of peers.slice(1)) void p.subscribe({ types: TYPES });
  await flush();
  // Some seeds have a home that refuses now and then.
  if (seed % 3 === 0)
    colOf<Doc>(s, 'part').onCommitted((c) => {
      if (c.op !== 'upsert' && r(4) === 0) throw new Error('store says no');
    });

  // Peers name only what they hold; what they hold is often out of date.
  let n = 0;
  const pick = (p: MeshPeer, t?: string) => {
    const c = (t ? [t] : TYPES).flatMap((t) =>
      colOf<Doc>(p, t)
        .all()
        .map((d) => ({ t, id: d.id }))
    );
    return c.length ? c[r(c.length)] : undefined;
  };
  const place = (w: MeshPeer) => {
    const sib = pick(w);
    if (sib && r(3) === 0)
      return r(2) ? { before: sib.id } : { after: sib.id };
    const p = pick(w, 'node');
    return {
      parent: p && r(6) ? { rtype: 'node', id: p.id } : home('S'),
      at: r(6) ? undefined : ('start' as const),
    };
  };
  const step = (p: MeshPeer, batched?: boolean): WriteHandle | undefined => {
    const k = r(batched ? 17 : 20);
    const x = pick(p);
    if (k < 6 || !x) {
      const t = k === 0 ? 'status' : k < 3 ? 'part' : 'node';
      const id = `${t[0]}${n++}`;
      return colOf<Doc>(p, t).create({ id, v: 0 }, place(p));
    }
    const col = colOf<Doc>(p, x.t);
    if (k < 11) return col.move(x.id, place(p));
    if (k < 13) return col.remove(x.id);
    if (k < 16) return col.set(x.id, ['v', 'w', 'o.x'][r(3)], r(100));
    if (k < 17) return col.create({ id: x.id, again: r(9) });
    if (k < 19) note(`${p.id} undo ${p.undo()}`);
    else note(`${p.id} redo ${p.redo()}`);
    return undefined;
  };
  const watched = peers.map((p) => watchParents(p, TYPES));
  const trace: string[] = [];
  const note = (s: string) => TRACE && trace.push(s);
  if (TRACE)
    for (const p of peers)
      for (const m of ['create', 'move', 'remove', 'set'] as const)
        for (const t of TYPES) {
          const c = colOf<Doc>(p, t) as unknown as Record<string, any>;
          const orig = c[m].bind(c);
          c[m] = (...a: unknown[]) => {
            const h = orig(...a);
            const line = `${p.id} ${m} ${JSON.stringify(a)}`;
            const i = trace.push(line) - 1;
            void h.ack.then((o: { status: string; reason?: string }) => {
              trace[i] += ` => ${o.status} ${o.reason ?? ''}`;
            });
            return h;
          };
        }
  const check = (when: string) => {
    if (!TRACE) return;
    for (const t of TYPES)
      for (const d of colOf<Doc>(s, t).all())
        if (!s.tree.isDescendant(d.id, 'S')) {
          note(`!! ${d.id} loose at S after ${when}`);
          return;
        }
  };
  const handles: WriteHandle[] = [];
  for (let i = 0; i < STEPS; i++) {
    ms += r(3);
    const p = peers[r(peers.length)];
    if (r(5) === 0)
      p.batch(() => {
        for (let j = 0; j <= r(4); j++) {
          const h = step(p, true);
          if (h) handles.push(h);
        }
      });
    else {
      const h = step(p);
      if (h) handles.push(h);
    }
    check('step');
    if (r(3) === 0) {
      const l = r(links.length);
      note(`-- flush ${tabs[l]}`);
      await links[l].flush();
      check('flush');
    }
    if (r(12) === 0) {
      note('-- flush all');
      await flush();
      check('flush all');
    }
  }
  await flush();
  await flush();
  await Promise.all(handles.map((h) => h.ack));
  await flush();
  try {
    const want = state(s);
    // The home's own tree is whole: every document hangs off it.
    for (const id of Object.keys(want.out))
      expect(s.tree.isDescendant(id, 'S'), `${id} is loose`).toBe(true);
    for (const p of peers.slice(1)) expect(state(p), p.id).toEqual(want);
    expect(watched.flatMap((w) => w())).toEqual([]);
  } catch (e) {
    if (TRACE) console.log(trace.join('\n'));
    throw e;
  } finally {
    for (const p of peers) p.close();
  }
}

describe('random tree edits converge', () => {
  beforeAll(() => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
  });
  afterAll(() => vi.restoreAllMocks());
  for (let seed = FROM; seed < FROM + SEEDS; seed++)
    it(`seed ${seed}`, () => run(seed), 20_000);
});
