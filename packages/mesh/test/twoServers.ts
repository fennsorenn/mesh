/**
 * Two servers and their tabs, for tests of what a server passes on to
 * another's home: A is the home and shares node R with B; tab A#a, tabs B#t
 * and B#u. Edits come as a script (plain data), so a failing random run can be
 * replayed and cut down. `difference` names the first way in which a peer
 * ended up unlike the home.
 */
import { watchParents } from './parents.js';
import type { ModelDecl, WriteHandle } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { deepEqual } from '../src/paths.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Digest } from '../src/replica.js';
import { SHARE_RTYPE } from '../src/share.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { declare, colOf } from './declare.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}
const MODELS: Record<string, ModelDecl<any>> = {
  node: { parents: ['home', 'node'] },
  part: { parents: ['node'] },
  status: { channels: ['runtime'], parents: ['node'] },
};
const TYPES = Object.keys(MODELS);
/** The same types with layers, and documents on any base channel. */
const ALL = ['committed', 'runtime', 'preview'];
const LAYERED: typeof MODELS = Object.fromEntries(
  Object.entries(MODELS).map(([t, m]) => [t, { ...m, channels: ALL }])
);

export type PeerName = 'A' | 'A#a' | 'B' | 'B#t' | 'B#u';
/** The links, by their ends' last letters. */
export type LinkName = 'ab' | 'aa' | 'bt' | 'bu';
export type Edit = {
  p: PeerName;
  m: 'create' | 'move' | 'remove' | 'set' | 'save' | 'cancelPreview';
  t: string;
  a: unknown[];
};
export type Step =
  | Edit
  | { p: PeerName; m: 'undo' | 'redo' }
  | { p: PeerName; m: 'batch'; edits: Edit[] }
  | { m: 'flush'; l: LinkName | 'all' }
  | { m: 'drop' | 'connect'; l: LinkName }
  /** The clock goes on by one. */
  | { m: 'tick' };

export const under = (id: string) => ({ parent: { rtype: 'node', id } });
export const edit = (
  p: PeerName,
  m: Edit['m'],
  id: string,
  ...a: unknown[]
): Edit => ({
  p,
  m,
  t: { p: 'part', s: 'status' }[id[0]] ?? 'node',
  a: [m === 'create' ? { id, v: 0 } : id, ...a],
});
export const make = (p: PeerName, id: string, at: object = under('R')): Edit =>
  edit(p, 'create', id, at);
/** Create an id again without naming a place. */
export const again = (p: PeerName, id: string, v = 1): Edit => ({
  ...edit(p, 'create', id),
  a: [{ id, v }],
});
export const flush = (l: LinkName | 'all' = 'all'): Step => ({ m: 'flush', l });
export const tick: Step = { m: 'tick' };
export const batch = (...edits: Edit[]): Step => ({
  p: edits[0].p,
  m: 'batch',
  edits,
});

export interface WorldOptions {
  /** Ack timeout; the world waits it out before it is compared. Without one
   *  nothing times out. */
  ackMs?: number;
  /** A#a subscribes to R only, and A holds a node X outside of it. */
  outside?: boolean;
  /** B and its tabs get no parts: they place documents among siblings they
   *  don't all see. */
  hidden?: boolean;
  /** Documents have layers, and are created on any channel. */
  layers?: boolean;
  /** How long a document has to be quiet to be compared (0: never on a link
   *  that is up). The world waits until all has been. */
  compareAfterMs?: number;
}

export async function twoServers({
  ackMs,
  outside,
  hidden,
  layers,
  compareAfterMs = 6,
}: WorldOptions = {}) {
  let ms = 1_000_000;
  const links: Record<LinkName, LoopbackPair> = {
    ab: createLoopbackPair('A', 'B'),
    aa: createLoopbackPair('A', 'A#a'),
    bt: createLoopbackPair('B', 'B#t'),
    bu: createLoopbackPair('B', 'B#u'),
  };
  const mk = (peerId: string, ...transports: LoopbackPair['a'][]) => {
    const p = createMeshPeer({
      identity: { peerId },
      models: declare(layers ? LAYERED : MODELS),
      transports,
      ackTimeoutMs: ackMs ?? 60_000,
      now: () => ms,
      compareAfterMs,
    });
    for (const t of TYPES) p.collection(t);
    return p;
  };
  const peers: Record<PeerName, MeshPeer> = {
    A: mk('A', links.ab.a, links.aa.a),
    B: mk('B', links.ab.b, links.bt.a, links.bu.a),
    'A#a': mk('A#a', links.aa.b),
    'B#t': mk('B#t', links.bt.b),
    'B#u': mk('B#u', links.bu.b),
  };
  const { A, B } = peers;
  const flushAll = async () => {
    for (let i = 0; i < 9; i++)
      for (const l of Object.values(links)) await l.flush();
  };
  const R = { rtype: 'node', id: 'R' };
  A.grants.grant(atHome('A', 'A', TYPES, RUCD));
  B.grants.grant(atHome('B', 'B', [...TYPES, SHARE_RTYPE], RUCD));
  colOf<Doc>(A, 'node').create({ id: 'R' }, { parent: home('A') });
  if (outside)
    colOf<Doc>(A, 'node').create({ id: 'X' }, { parent: home('A') });
  const shared = TYPES.filter((t) => !hidden || t !== 'part');
  A.grants.grant({ grantee: 'B', root: R, types: shared, rights: RUCD });
  await flushAll();
  void B.subscribe({ types: shared, root: R });
  void peers['A#a'].subscribe({ types: TYPES, root: outside ? R : undefined });
  for (const t of ['B#t', 'B#u'] as const)
    void peers[t].subscribe({ types: [...TYPES, SHARE_RTYPE] });
  await flushAll();
  for (const p of Object.values(peers)) p.clearUndoHistory();

  const watched = Object.values(peers).map((p) => watchParents(p, TYPES));
  const writes: { edit: Edit; outcome?: string }[] = [];
  const holds = (p: MeshPeer, id: string) =>
    TYPES.some((t) => colOf<Doc>(p, t).get(id));
  const run = (e: Edit): void => {
    const p = peers[e.p];
    const [what, at] = e.a as [any, any];
    const named = [at?.parent?.id, at?.before, at?.after];
    if (e.m !== 'create') named.push(what);
    else if (!at) named.push(what.id);
    // A step whose document is gone by now is left out.
    if (named.some((id) => id && id !== 'A' && id !== 'B' && !holds(p, id)))
      return;
    const h: WriteHandle = (p.collection(e.t) as any)[e.m](
      ...structuredClone(e.a)
    );
    if (!h) return; // cancelPreview
    const w: (typeof writes)[number] = { edit: e };
    writes.push(w);
    void h.ack.then(
      (o) => (w.outcome = 'reason' in o ? `${o.status} ${o.reason}` : o.status)
    );
  };
  const step = async (s: Step): Promise<void> => {
    if (s.m === 'flush')
      return s.l === 'all' ? flushAll() : links[s.l].flush();
    if (s.m === 'drop') {
      links[s.l].disconnect();
      return links[s.l].flush();
    }
    if (s.m === 'connect') return links[s.l].connect();
    if (s.m === 'tick') return void ms++;
    if (s.m === 'undo' || s.m === 'redo') return void peers[s.p][s.m]();
    if (s.m === 'batch')
      return void peers[s.p].batch(() => s.edits.forEach(run));
    run(s as Edit);
  };

  /** What `p` holds below `root`: values, places and sibling order. */
  const view = (p: MeshPeer, root: string, types: string[]) => {
    const docs: Record<string, unknown> = {};
    for (const t of types)
      for (const d of colOf<Doc>(p, t).all()) {
        if (d.id !== root && !p.tree.isDescendant(d.id, root)) continue;
        const at = colOf<Doc>(p, t).replica.placeOf(d.id);
        docs[d.id] = { t, d, under: at?.parent?.id, order: at?.order };
        if (layers)
          Object.assign(docs[d.id] as object, {
            base: colOf<Doc>(p, t).baseOf(d.id),
            saved: colOf<Doc>(p, t).saved(d.id),
          });
      }
    const order = Object.fromEntries(
      Object.keys(docs).map((id) => [
        id,
        p.tree
          .children(id)
          .filter((c) => types.includes(c.rtype))
          .map((c) => c.id),
      ])
    );
    return { docs, order };
  };
  /** The peers compare what they hold until nothing is found any more. */
  const repaired = async (): Promise<void> => {
    const until = Date.now() + 3000;
    for (let calm = 0; calm < 3 && Date.now() < until; ) {
      await new Promise((r) => setTimeout(r, compareAfterMs + 1));
      await flushAll();
      const due = Object.values(peers).some((p) => p.comparisons.due);
      calm = due ? 0 : calm + 1;
    }
  };
  /** Once all is settled: how a peer differs from the home, if one does. */
  const difference = async (): Promise<string | undefined> => {
    for (const l of Object.values(links)) l.connect();
    await flushAll();
    await flushAll();
    if (ackMs) {
      await new Promise((r) => setTimeout(r, 2 * ackMs + 25));
      await flushAll();
    }
    await new Promise((r) => setTimeout(r));
    if (compareAfterMs) await repaired();
    const open = writes.find((w) => w.outcome === undefined);
    if (open) return `unanswered: ${JSON.stringify(open.edit)}`;
    const same = (n: PeerName, root: string, like: MeshPeer) => {
      const types = root === 'R' && n !== 'A#a' ? shared : TYPES;
      const [got, want] = [
        view(peers[n], root, types),
        view(like, root, types),
      ];
      if (deepEqual(got, want)) return undefined;
      return `${n} below ${root}:\n${JSON.stringify(got)}\nnot\n${JSON.stringify(want)}`;
    };
    const loose = (Object.keys(peers) as PeerName[]).flatMap((n) =>
      TYPES.flatMap((t) => colOf<Doc>(peers[n], t).all())
        .filter(({ id }) => {
          const { tree } = peers[n];
          return !tree.isDescendant(id, 'A') && !tree.isDescendant(id, 'B');
        })
        .map((d) => `${n} holds ${d.id} below nothing`)
    );
    // The hashes they compare are kept: no change may leave one behind.
    for (const [n, p] of Object.entries(peers))
      for (const t of TYPES) {
        const { replica } = colOf<Doc>(p, t);
        for (const id of replica.ids())
          if (!deepEqual(shown(replica.digest(id)!), shown(replica.freshDigest(id))))
            return `${n} has an old hash of ${id}`;
      }
    return (
      same('A#a', outside ? 'R' : 'A', A) ??
      same('B', 'R', A) ??
      same('B#t', 'R', A) ??
      same('B#u', 'R', A) ??
      same('B#t', 'B', B) ??
      same('B#u', 'B', B) ??
      loose[0] ??
      watched.flatMap((w) => w())[0]
    );
  };
  /** What the peers took again from their source, and why. */
  const repairs = (): string[] =>
    Object.entries(peers).flatMap(([n, p]) =>
      p.comparisons.last
        .map((r) => `${n} ${r.took ? 'took' : 'sent'} ${r.id}: ${r.what.join(', ')}`)
    );
  return {
    peers,
    repaired: repairs,
    step,
    flush: flushAll,
    difference,
    writes,
    holds,
    close: () => Object.values(peers).forEach((p) => p.close()),
  };
}

const shown = (d: Digest) => [d.doc, Object.fromEntries(d.layers)];

/** Run a script: how a peer differs from the home at the end (undefined: all
 *  agree), and what became of each write. */
export async function play(steps: readonly Step[], opts?: WorldOptions) {
  const w = await twoServers(opts);
  try {
    for (const s of steps) await w.step(s);
    const difference = await w.difference();
    return {
      difference,
      outcomes: w.writes.map((x) => x.outcome),
      repaired: w.repaired(),
    };
  } finally {
    w.close();
  }
}

function random(seed: number): (n: number) => number {
  let a = seed * 0x9e3779b1;
  return (n) => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

/** `count` random steps by all peers, their links drained at random (and
 *  those in `drops` cut and restored). Returns the script, to replay. */
export async function playRandom(
  seed: number,
  count: number,
  { drops = [], ...opts }: WorldOptions & { drops?: LinkName[] } = {}
): Promise<{ steps: Step[]; difference?: string; repaired: string[] }> {
  const r = random(seed);
  const w = await twoServers(opts);
  const names = Object.keys(w.peers) as PeerName[];
  const steps: Step[] = [];
  const act = async (s: Step) => {
    steps.push(s);
    await w.step(s);
  };
  let n = 0;
  const pick = (p: MeshPeer, types = TYPES) => {
    const all = types
      .flatMap((t) => colOf<Doc>(p, t).all().map((d) => ({ t, id: d.id })))
      .filter((d) => types !== TYPES || !['R', 'X'].includes(d.id))
      .filter((d) => opts.outside || p.tree.isDescendant(d.id, 'R') || d.id === 'R');
    return all.length ? all[r(all.length)] : undefined;
  };
  const place = (p: MeshPeer) => {
    const sib = pick(p);
    if (sib && r(3) === 0) return r(2) ? { before: sib.id } : { after: sib.id };
    const into = pick(p, ['node']);
    const to = under(into && r(5) ? into.id : 'R');
    return r(6) ? to : { ...to, at: 'start' as const };
  };
  const some = (name: PeerName, batched: boolean): Step => {
    const p = w.peers[name];
    const k = r(batched ? 17 : 20);
    const x = pick(p);
    if (opts.layers && x && r(3) === 0) {
      const channel = ALL[1 + r(2)];
      const j = r(8);
      if (j < 1) return edit(name, 'save', x.id);
      if (j < 2) return edit(name, 'cancelPreview', x.id);
      return edit(name, 'set', x.id, ['v', 'w', 'o.x'][r(3)], r(100), {
        channel,
      });
    }
    if (k < 6 || !x) {
      const t = k === 0 ? 's' : k < 3 ? 'p' : 'n';
      const at = place(p);
      return make(
        name,
        `${t}${n++}`,
        opts.layers && r(3) === 0 ? { ...at, channel: ALL[1 + r(2)] } : at
      );
    }
    if (k < 11) return edit(name, 'move', x.id, place(p));
    if (k < 13) return edit(name, 'remove', x.id);
    if (k < 16) return edit(name, 'set', x.id, ['v', 'w', 'o.x'][r(3)], r(100));
    if (k < 17) return again(name, x.id, r(9));
    return { p: name, m: k < 19 ? 'undo' : 'redo' };
  };
  const all = Object.keys({ ab: 1, aa: 1, bt: 1, bu: 1 }) as LinkName[];
  try {
    for (let i = 0; i < count; i++) {
      if (r(2)) await act(tick);
      const name = names[r(names.length)];
      if (r(5) === 0)
        await act(
          batch(
            ...Array.from({ length: 1 + r(4) }, () => some(name, true) as Edit)
          )
        );
      else await act(some(name, false));
      if (r(3) === 0) await act(flush(all[r(4)]));
      if (r(12) === 0) await act(flush());
      if (drops.length && r(6) === 0)
        await act({ m: r(2) ? 'drop' : 'connect', l: drops[r(drops.length)] });
    }
    return { steps, difference: await w.difference(), repaired: w.repaired() };
  } finally {
    w.close();
  }
}
