/**
 * The mesh-managed tree: a document's parent and order live outside its
 * fields (`Place`), are set at create, read through `peer.tree`, and travel
 * with their own stamp. Allowed parents are plain data; ids are unique across
 * types.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { ModelDecl } from '../src/collection.js';
import type { AppliedChange } from '../src/replica.js';
import { keyAfter, keyBefore, keyBetween } from '../src/fracIndex.js';
import { atHome, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  name?: string;
  [k: string]: unknown;
}

const MODELS: Record<string, ModelDecl<any>> = {
  scene: {},
  node: { parents: ['scene', 'node'] },
  part: { parents: ['node'] },
  status: { channels: ['runtime'], parents: ['node'] },
  loose: { parents: ['home', 'node'], ordered: false },
};
const TYPES = Object.keys(MODELS);
const scene = (id: string) => ({ parent: { rtype: 'scene', id } });
const node = (id: string) => ({ parent: { rtype: 'node', id } });
const ids = (refs: { id: string }[]) => refs.map((r) => r.id);

function open(peerId: string, transports = [] as LoopbackPair['a'][]) {
  const peer = createMeshPeer({
    identity: { peerId },
    models: MODELS,
    transports,
    ackTimeoutMs: 500,
  });
  const col = (t: string) => peer.collection<Doc>(t);
  return {
    peer,
    scenes: col('scene'),
    nodes: col('node'),
    parts: col('part'),
    status: col('status'),
    loose: col('loose'),
  };
}

/** Server S and its tabs a and b, which may do everything and read it all. */
async function star() {
  const la = createLoopbackPair('S', 'S#a');
  const lb = createLoopbackPair('S', 'S#b');
  const s = open('S', [la.a, lb.a]);
  const a = open('S#a', [la.b]);
  const b = open('S#b', [lb.b]);
  s.peer.grants.grant(atHome('S', 'S', TYPES, RUCD));
  const flush = async () => {
    for (let i = 0; i < 8; i++) for (const l of [la, lb]) await l.flush();
  };
  await flush();
  void a.peer.subscribe({ types: TYPES });
  void b.peer.subscribe({ types: TYPES });
  await flush();
  /** Wait for an outcome while the links carry it. */
  const out = async (h: { ack: Promise<unknown> }) => {
    await flush();
    return h.ack;
  };
  return { s, a, b, la, lb, flush, out, all: [s, a, b] };
}

let errors: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  errors = vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => errors.mockRestore());

describe('the parent is the mesh’s', () => {
  it('is set at create, on every peer, and never a field', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1', name: 'n' }, scene('s1'));
    await x.flush();
    expect(
      await x.out(x.a.parts.create({ id: 'p1' }, node('n1')))
    ).toMatchObject({ status: 'acked' });
    for (const { peer, nodes } of x.all) {
      expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'n' });
      expect(peer.tree.parentOf('p1')).toEqual({ rtype: 'node', id: 'n1' });
      expect(peer.tree.parentOf('S')).toBeNull();
      expect(peer.tree.children('s1')).toEqual([{ rtype: 'node', id: 'n1' }]);
      expect(ids(peer.tree.subtree('s1'))).toEqual(['s1', 'n1', 'p1']);
      expect(ids(peer.tree.ancestors('p1'))).toEqual(['n1', 's1', 'S']);
      expect(peer.tree.isDescendant('p1', 's1')).toBe(true);
      expect(peer.homeOf('part', 'p1')).toBe('S');
    }
  });

  it('defaults to the writing peer’s home, a tab’s own for a tab', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.a.scenes.create({ id: 's2' });
    await x.flush();
    expect(x.s.peer.tree.parentOf('s1')).toEqual(home('S'));
    expect(x.a.peer.tree.parentOf('s2')).toEqual(home('S#a'));
    // The server caches the tab's home while it is linked; the tab decides.
    expect(x.s.peer.homeOf('scene', 's2')).toBe('S#a');
  });

  it('replacing a document, or writing a field of it, leaves it where it is', () => {
    const { peer, scenes, nodes } = open('S');
    scenes.create({ id: 's1' });
    nodes.create({ id: 'n1' }, scene('s1'));
    nodes.create({ id: 'n2' }, scene('s1'));
    nodes.create({ id: 'n1', name: 'again' });
    nodes.set('n1', '', { id: 'n1', name: 'whole' });
    nodes.set('n1', 'name', 'field');
    expect(ids(peer.tree.children('s1'))).toEqual(['n1', 'n2']);
  });

  it('checks see it: ctx.parent and ctx.store.parentOf', () => {
    const seen: unknown[] = [];
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: {
        node: { parents: ['home', 'node'] },
        part: {
          parents: ['node'],
          validate: (d, ctx) => {
            seen.push(ctx.parent, ctx.store.parentOf('node', ctx.parent!.id));
            return d as Doc;
          },
        },
      },
    });
    p.collection<Doc>('node').create({ id: 'n1' });
    p.collection<Doc>('part').create({ id: 'p1' }, node('n1'));
    expect(seen).toEqual([{ rtype: 'node', id: 'n1' }, home('S')]);
  });

  it('is reported to a store and hydrates back, with order and stamp', () => {
    const one = open('S');
    const rows: AppliedChange<Doc>[] = [];
    for (const c of [one.scenes, one.nodes]) c.onCommitted((x) => rows.push(x));
    one.scenes.create({ id: 's1' });
    one.nodes.create({ id: 'n2' }, scene('s1'));
    one.nodes.create({ id: 'n1' }, { before: 'n2' });
    const two = open('S');
    for (const r of rows)
      two.peer
        .collection<Doc>(r.id === 's1' ? 'scene' : 'node')
        .put(r.doc!, { v: r.v!, place: r.place });
    expect(ids(two.peer.tree.children('s1'))).toEqual(['n1', 'n2']);
    expect(two.nodes.replica.placeOf('n1')).toEqual(
      one.nodes.replica.placeOf('n1')
    );
  });
});

describe('refusals', () => {
  it('a type sits only where it may; the home is no exception', async () => {
    const { scenes, nodes, parts } = open('S');
    scenes.create({ id: 's1' });
    for (const h of [
      nodes.create({ id: 'x' }), // a forgotten parent
      parts.create({ id: 'x' }, scene('s1')),
      nodes.create({ id: 'x' }, { parent: { rtype: 'node', id: 's1' } }),
    ])
      expect(await h.ack).toMatchObject({
        status: 'rejected',
        reason: expect.stringMatching(/^parent-(not-allowed|mismatch)/),
      });
    expect(nodes.all()).toEqual([]);
    expect(errors).toHaveBeenCalledTimes(3);
  });

  it('the home refuses it too, from a tab that thinks otherwise', async () => {
    const link = createLoopbackPair('S', 'S#t');
    const s = open('S', [link.a]);
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      models: { ...MODELS, part: { parents: ['scene'] } },
      transports: [link.b],
    });
    s.peer.grants.grant(atHome('S', 'S', TYPES, RUCD));
    s.scenes.create({ id: 's1' });
    t.collection('scene');
    await t.subscribe({ types: ['scene'] });
    const h = t.collection<Doc>('part').create({ id: 'x' }, scene('s1'));
    expect(await h.ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^parent-not-allowed/),
    });
    expect(t.collection('part').get('x')).toBeUndefined();
    expect(t.tree.parentOf('x')).toBeNull();
  });

  it('an id another type uses, here or at the home', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1' }, scene('s1'));
    const why = {
      status: 'rejected',
      reason: expect.stringMatching(/^id-in-use: scene 'n1'.* a node/),
    };
    expect(await x.s.scenes.create({ id: 'n1' }).ack).toMatchObject(why);
    // Before the tab hears of n1: the home tells it.
    const h = x.a.scenes.create({ id: 'n1' }, { parent: home('S') });
    expect(await x.out(h)).toMatchObject(why);
    await x.flush();
    for (const { peer } of x.all)
      expect(peer.tree.parentOf('n1')).toEqual({ rtype: 'scene', id: 's1' });
    for (const { nodes, scenes } of x.all) {
      expect(nodes.get('n1')).toBeDefined();
      expect(scenes.get('n1')).toBeUndefined();
    }
    // A removed document gives its id back.
    x.s.nodes.remove('n1');
    expect(await x.s.scenes.create({ id: 'n1' }).ack).toMatchObject({
      status: 'acked',
    });
  });

  it('a refused place refuses its whole batch', async () => {
    const { peer, scenes, nodes } = open('S');
    const [a, b] = peer.batch(() => [
      scenes.create({ id: 's1' }),
      nodes.create({ id: 'n1' }),
    ]);
    expect((await a.ack).status).toBe('rejected');
    expect((await b.ack).status).toBe('rejected');
    expect(scenes.get('s1')).toBeUndefined();
  });
});

describe('sibling order', () => {
  it('is one order across types; create appends or takes a position', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1' }, scene('s1'));
    x.s.nodes.create({ id: 'b' }, node('n1'));
    x.s.parts.create({ id: 'd' }, node('n1'));
    await x.flush();
    await x.out(x.a.parts.create({ id: 'c' }, { after: 'b' }));
    await x.out(x.b.nodes.create({ id: 'a' }, { before: 'b' }));
    await x.out(x.b.nodes.create({ id: 'e' }, node('n1')));
    for (const { peer, nodes } of x.all) {
      expect(ids(peer.tree.children('n1'))).toEqual(['a', 'b', 'c', 'd', 'e']);
      expect(ids(peer.tree.children('n1', 'part'))).toEqual(['c', 'd']);
      expect(ids(nodes.children('n1'))).toEqual(['a', 'b', 'e']);
    }
  });

  it('a position needs a sibling: held, and under the named parent', async () => {
    const { scenes, nodes } = open('S');
    scenes.create({ id: 's1' });
    scenes.create({ id: 's2' });
    nodes.create({ id: 'n1' }, scene('s1'));
    for (const at of [
      { before: 'nope' },
      { ...scene('s2'), after: 'n1' },
    ])
      expect(await nodes.create({ id: 'n2' }, at).ack).toMatchObject({
        reason: expect.stringMatching(/^not-a-sibling/),
      });
  });

  it('is off for a type that opts out, and for one that stores nothing', () => {
    const { scenes, loose } = open('S');
    loose.create({ id: 'l1' });
    scenes.create({ id: 's1' });
    expect(loose.replica.placeOf('l1')?.order).toBe('');
    expect(scenes.replica.placeOf('s1')?.order).not.toBe('');
  });

  it('two peers inserting at one spot agree', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1' }, scene('s1'));
    await x.flush();
    x.a.nodes.create({ id: 'a' }, scene('s1'));
    x.b.nodes.create({ id: 'b' }, scene('s1'));
    await x.flush();
    for (const { peer } of x.all)
      expect(ids(peer.tree.children('s1'))).toEqual(['n1', 'a', 'b']);
  });
});

describe('order keys', () => {
  it('appends and prepends stay short; every key sorts where it was put', () => {
    let up: string | null = null;
    let down: string | null = null;
    for (let i = 0; i < 5000; i++) {
      const u = keyAfter(up);
      const d = keyBefore(down);
      if (up !== null && !(u > up)) throw new Error(`${u} <= ${up}`);
      if (down !== null && !(d < down)) throw new Error(`${d} >= ${down}`);
      if (u.endsWith('0') || d.endsWith('0')) throw new Error('ends in 0');
      [up, down] = [u, d];
    }
    expect(up!.length).toBeLessThanOrEqual(4);
    expect(down!.length).toBeLessThanOrEqual(4);
  });

  it('at the ends of the range and after long keys', () => {
    for (const k of ['zzzz', 'zzzzV', 'V', 'Vabcdefg', '0001', '00001']) {
      expect(keyAfter(k) > k).toBe(true);
      expect(keyBefore(k) < k).toBe(true);
      expect(keyBetween(keyBefore(k), k) < k).toBe(true);
    }
  });
});
