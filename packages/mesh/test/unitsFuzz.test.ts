/**
 * Random reads, writes, moves, idle times and link drops by two tabs over
 * lazy projects ⊃ folders ⊃ scenes ⊃ nodes. Once all is quiet, each tab holds
 * of every unit it subscribes exactly what the server has there, and nothing
 * else.
 *
 *   UNITS_FUZZ_FROM=<seed> UNITS_FUZZ_SEEDS=1 UNITS_FUZZ_TRACE=1 vitest run unitsFuzz
 */
import { expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { watchParents } from './parents.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

const SEEDS = Number(process.env.UNITS_FUZZ_SEEDS ?? 40);
const FROM = Number(process.env.UNITS_FUZZ_FROM ?? 1);
const STEPS = Number(process.env.UNITS_FUZZ_STEPS ?? 60);
const TRACE = !!process.env.UNITS_FUZZ_TRACE;

const decls = {
  project: { lazy: true },
  folder: { parents: ['project', 'folder'] },
  scene: { lazy: true, parents: ['project', 'folder'] },
  node: { parents: ['scene', 'node'] },
};
type Type = keyof typeof decls;
const TYPES = Object.keys(decls) as Type[];
const PARENTS: Record<Type, readonly string[]> = {
  project: ['home'],
  folder: decls.folder.parents,
  scene: decls.scene.parents,
  node: decls.node.parents,
};
const LAZY = ['project', 'scene'];
const models = declare(decls as never);
interface Doc {
  id: string;
  x?: number;
}

const random = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};

async function run(seed: number) {
  const rnd = random(seed);
  const pick = <T>(l: readonly T[]): T => l[Math.floor(rnd() * l.length)];
  const time = { now: 1_000_000 };
  const peer = (id: string) =>
    createMeshPeer({
      identity: { peerId: id },
      models,
      unitIdleMs: 1000,
      ackTimeoutMs: 60_000,
      compareAfterMs: 6,
      now: () => time.now,
    });
  const s = peer('S');
  const tabs = [peer('S#a'), peer('S#b')];
  const all = [s, ...tabs];
  const links = tabs.map((t) => {
    const l = createLoopbackPair('S', t.id);
    s.addTransport(l.a);
    t.addTransport(l.b);
    return l;
  });
  const up = links.map(() => true);
  const flush = async (n: number) => {
    for (let i = 0; i < n; i++) {
      for (const l of links) await l.flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  const col = (p: MeshPeer, t: string) => colOf<Doc>(p, t);
  const say = (...a: unknown[]) => TRACE && console.log(...a);
  const ids: { rtype: Type; id: string }[] = [];
  let n = 0;
  const create = (p: MeshPeer, rtype: Type) => {
    const above = PARENTS[rtype].includes('home')
      ? home('S')
      : pick(
          ids.filter((d) => PARENTS[rtype].includes(d.rtype) && p.tree.parentOf(d.id))
        );
    if (!above) return;
    const id = `${rtype[0]}${n++}`;
    ids.push({ rtype, id });
    say(p.id, 'create', id, 'under', above.id);
    void col(p, rtype).create({ id, x: 0 }, { parent: { rtype: above.rtype, id: above.id } });
  };
  try {
    s.grants.grant(atHome('S', 'S', TYPES, RUCD));
    for (const t of [...TYPES, ...TYPES, ...TYPES, 'node', 'node', 'node'] as Type[])
      create(s, t);
    await flush(3);
    const watched = all.map((p) => watchParents(p, TYPES));
    for (let i = 0; i < STEPS; i++) {
      time.now += Math.floor(rnd() * 3);
      const p = pick([s, ...tabs, ...tabs]);
      const d = pick(ids);
      const c = col(p, d.rtype);
      const what = rnd();
      if (what < 0.12) create(p, pick(TYPES));
      else if (what < 0.34) {
        say(p.id, 'get', d.id);
        c.get(d.id);
      } else if (what < 0.46) {
        say(p.id, 'list', d.id);
        col(p, pick(TYPES)).children(d.id);
      } else if (what < 0.6 && c.get(d.id)) {
        say(p.id, 'set', d.id, i);
        c.set(d.id, 'x', i);
      } else if (what < 0.72 && c.get(d.id)) {
        const to = pick(ids.filter((x) => PARENTS[d.rtype].includes(x.rtype)));
        if (to && p.tree.parentOf(to.id) && !p.tree.isDescendant(to.id, d.id) && to.id !== d.id) {
          say(p.id, 'move', d.id, 'under', to.id);
          c.move(d.id, { parent: to });
        }
      } else if (what < 0.77 && c.get(d.id)) {
        say(p.id, 'remove', d.id);
        c.remove(d.id);
      } else if (what < 0.8) {
        say(p.id, 'undo');
        p.undo();
      } else if (what < 0.88 && p !== s) {
        say(p.id, 'idles');
        time.now += 400;
        p['core'].units['sweep']();
      } else if (what < 0.92 && p !== s) {
        const k = tabs.indexOf(p);
        say(p.id, up[k] ? 'link drops' : 'link is back');
        await flush(1);
        if (up[k]) links[k].disconnect();
        else links[k].connect();
        up[k] = !up[k];
        await flush(1);
      }
      if (rnd() < 0.4) await flush(1);
    }
    for (const [k, l] of links.entries()) if (!up[k]) l.connect();
    await flush(12);
    // What crossed a dropped link they find by comparing (repair.ts).
    for (let calm = 0, n = 0; calm < 3 && n < 300; n++) {
      await new Promise((r) => setTimeout(r, 7));
      await flush(3);
      calm = all.some((p) => p.comparisons.due) ? 0 : calm + 1;
    }
    // What nothing covers (made or moved by the tab itself) goes with time or
    // is subscribed; units still read stay.
    const state = (p: MeshPeer, unit?: string) =>
      TYPES.flatMap((t) =>
        col(p, t)
          .all()
          .filter((d) => unit === undefined || s['core'].unitLegs.unitOf(d.id)?.id === unit)
          .map((d) => `${d.id}<${p.tree.parentOf(d.id)?.id} x${d.x}`)
      ).sort();
    for (const t of tabs) {
      const units = [...t['core'].subs.interests.values()].flatMap((i) =>
        i.sub.root ? [i.sub.root.id] : []
      );
      expect(new Set(units).size, `${t.id}: one subscription a unit`).toBe(units.length);
      const want = [...new Set(units)].flatMap((u) => state(s, u)).sort();
      expect(state(t), `${t.id} with ${units}`).toEqual(want);
      for (const line of state(t)) {
        const id = line.split('<')[0];
        expect(LAZY.includes(t['core'].index.rtypeOf(id)!) || !!t.tree.parentOf(id)).toBe(true);
      }
    }
    expect(watched.flatMap((w) => w())).toEqual([]);
  } finally {
    for (const p of all) p.close();
  }
}

// 80741: units that a tab lost with its link, found only by comparing.
const seeds = process.env.UNITS_FUZZ_FROM ? [] : [80741];
for (let seed = FROM; seed < FROM + SEEDS; seed++) seeds.push(seed);
for (const seed of seeds)
  it(`seed ${seed}`, () => run(seed), 20_000);
