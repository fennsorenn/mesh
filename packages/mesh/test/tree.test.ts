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
import { linked } from './collabShape.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { colOf, declare, pretending } from './declare.js';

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
    models: declare(MODELS),
    transports,
    ackTimeoutMs: 500,
  });
  const col = (t: string) => colOf<Doc>(peer, t);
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
      expect(peer['core'].homes.homeOf('part', 'p1')).toBe('S');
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
    expect(x.s.peer['core'].homes.homeOf('scene', 's2')).toBe('S#a');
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
      models: declare({
        node: { parents: ['home', 'node'] },
        part: {
          parents: ['node'],
          validate: (d, ctx) => {
            seen.push(ctx.parent, ctx.store.parentOf('node', ctx.parent!.id));
            return d as Doc;
          },
        },
      }),
    });
    colOf<Doc>(p, 'node').create({ id: 'n1' });
    colOf<Doc>(p, 'part').create({ id: 'p1' }, node('n1'));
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
      colOf<Doc>(two.peer, r.id === 's1' ? 'scene' : 'node')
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
    const other = declare({ ...MODELS, part: { parents: ['scene'] } });
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      models: other,
      transports: [pretending(link.b, other, declare(MODELS))],
    });
    s.peer.grants.grant(atHome('S', 'S', TYPES, RUCD));
    s.scenes.create({ id: 's1' });
    t.collection('scene');
    await t.subscribe({ types: ['scene'] });
    const h = colOf<Doc>(t, 'part').create({ id: 'x' }, scene('s1'));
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

describe('move', () => {
  /** s1 ⊃ n1 ⊃ (p1, st1), n2, n3; s2. */
  async function scenes() {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.scenes.create({ id: 's2' });
    for (const n of ['n1', 'n2', 'n3'])
      x.s.nodes.create({ id: n, name: n }, scene('s1'));
    x.s.parts.create({ id: 'p1' }, node('n1'));
    x.s.status.create({ id: 'st1' }, node('n1'));
    await x.flush();
    return x;
  }

  it('goes last, next to a sibling, or under another parent, subtree and all', async () => {
    const x = await scenes();
    const order = () =>
      x.all.map(({ peer }) => ids(peer.tree.children('s1')).join());
    await x.out(x.a.nodes.move('n1', {}));
    expect(order()).toEqual(Array(3).fill('n2,n3,n1'));
    await x.out(x.a.nodes.move('n1', { before: 'n3' }));
    expect(order()).toEqual(Array(3).fill('n2,n1,n3'));
    await x.out(x.b.nodes.move('n2', { after: 'n3' }));
    expect(order()).toEqual(Array(3).fill('n1,n3,n2'));
    expect(await x.out(x.a.nodes.move('n1', scene('s2')))).toEqual({
      status: 'acked',
    });
    expect(order()).toEqual(Array(3).fill('n3,n2'));
    for (const { peer, nodes } of x.all) {
      expect(ids(peer.tree.subtree('s2')).sort()).toEqual([
        'n1',
        'p1',
        's2',
        'st1',
      ]);
      expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'n1' });
    }
    // `before` alone names the parent too.
    await x.out(x.a.nodes.move('n3', { before: 'n1' }));
    expect(ids(x.b.peer.tree.children('s2'))).toEqual(['n3', 'n1']);
  });

  it('leaves a field written meanwhile alone, and the reverse', async () => {
    const x = await scenes();
    x.a.nodes.set('n1', 'name', 'renamed');
    x.b.nodes.move('n1', scene('s2'));
    x.b.nodes.set('n2', '', { id: 'n2', name: 'whole' });
    x.a.nodes.move('n2', scene('s2'));
    await x.flush();
    for (const { peer, nodes } of x.all) {
      expect(nodes.get('n1')?.name).toBe('renamed');
      expect(nodes.get('n2')?.name).toBe('whole');
      expect(ids(peer.tree.children('s2')).sort()).toEqual(['n1', 'n2']);
    }
  });

  it('two peers move one document: everyone ends at one place', async () => {
    const x = await scenes();
    x.a.nodes.move('n1', scene('s2'));
    x.b.nodes.move('n1', node('n2'));
    await x.flush();
    const at = x.s.peer.tree.parentOf('n1');
    for (const { peer } of x.all)
      expect(peer.tree.parentOf('n1')).toEqual(at);
  });

  it('two moves that would close a circle: the second is refused', async () => {
    const x = await scenes();
    const h1 = x.a.nodes.move('n1', node('n2'));
    const h2 = x.b.nodes.move('n2', node('n1'));
    await x.flush();
    const outs = [await h1.ack, await h2.ack];
    expect(outs.map((o) => o.status).sort()).toEqual(['acked', 'rejected']);
    expect(outs.find((o) => o.status === 'rejected')).toMatchObject({
      reason: expect.stringMatching(/^cycle/),
    });
    const tree = ids(x.s.peer.tree.subtree('s1'));
    expect(tree).toContain('n1');
    for (const { peer } of x.all)
      expect(ids(peer.tree.subtree('s1'))).toEqual(tree);
  });

  it('a circle inside one set is refused, here and at the home', async () => {
    const x = await scenes();
    for (const p of [x.s, x.a]) {
      const hs = p.peer.batch(() => [
        p.nodes.move('n1', node('n2')),
        p.nodes.move('n2', node('n1')),
      ]);
      await x.flush();
      for (const h of hs) expect((await h.ack).status).toBe('rejected');
      expect(ids(x.b.peer.tree.children('s1'))).toEqual(['n1', 'n2', 'n3']);
    }
  });

  it('is refused: unknown document, disallowed or removed parent, another home', async () => {
    const x = await scenes();
    x.a.scenes.create({ id: 'mine' }); // under a's own home
    await x.flush();
    const no = async (h: { ack: Promise<unknown> }, why: RegExp) =>
      expect(await x.out(h)).toMatchObject({
        status: 'rejected',
        reason: expect.stringMatching(why),
      });
    await no(x.a.nodes.move('nope', scene('s1')), /^not-found/);
    await no(x.a.parts.move('p1', scene('s1')), /^parent-not-allowed/);
    await no(x.s.nodes.move('n1', scene('gone')), /^parent-unknown/);
    await no(x.a.nodes.move('n1', scene('gone')), /^denied/); // no grant there
    await no(x.a.nodes.move('n1', scene('mine')), /^cross-home/);
    await no(x.s.nodes.move('n1', scene('mine')), /^cross-home/);
    // The scene goes while the move is on its way.
    x.s.scenes.remove('s2');
    await no(x.a.nodes.move('n1', scene('s2')), /^parent-removed/);
    await x.flush();
    for (const { peer } of x.all)
      expect(peer.tree.parentOf('n1')?.id).toBe('s1');
  });

  it('a refused move goes back even when a field was written after it', async () => {
    const x = await scenes();
    x.s.scenes.remove('s2');
    const h = x.a.nodes.move('n1', scene('s2'));
    x.a.nodes.set('n1', 'name', 'later');
    expect((await x.out(h) as { status: string }).status).toBe('rejected');
    for (const { peer, nodes } of x.all) {
      expect(peer.tree.parentOf('n1')?.id).toBe('s1');
      expect(nodes.get('n1')?.name).toBe('later');
    }
  });

  it('checks see the new parent and may refuse or correct', async () => {
    const seen: unknown[] = [];
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: declare({
        node: {
          parents: ['home', 'node'],
          validate: (d, ctx) => {
            seen.push(ctx.parent?.id);
            if (ctx.parent?.id === 'locked') throw new Error('locked');
            return { ...(d as Doc), under: ctx.parent!.id } as Doc;
          },
        },
      }),
    });
    const n = colOf<Doc>(p, 'node');
    for (const id of ['a', 'locked', 'x']) n.create({ id });
    expect(await n.move('x', node('locked')).ack).toMatchObject({
      reason: 'locked',
    });
    expect(p.tree.parentOf('x')?.id).toBe('S');
    expect(await n.move('x', node('a')).ack).toMatchObject({
      status: 'corrected',
    });
    expect(n.get('x')).toEqual({ id: 'x', under: 'a' });
    expect(p.tree.parentOf('x')?.id).toBe('a');
    expect(seen.slice(-2)).toEqual(['locked', 'a']);
  });

  it('observers of both subtrees hear it, for what it carries along too', async () => {
    const x = await scenes();
    const heard: string[] = [];
    for (const root of ['s1', 's2', 'n1'])
      for (const t of ['nodes', 'parts'] as const)
        x.b[t].observe({ subtree: root }, (c) =>
          heard.push(`${root}:${c.op}:${c.id}`)
        );
    await x.out(x.a.nodes.move('n1', scene('s2')));
    expect(heard.sort()).toEqual([
      'n1:move:n1',
      's1:move:n1',
      's1:move:p1',
      's2:move:n1',
      's2:move:p1',
    ]);
  });

  it('is persisted: the tap reports the new place', async () => {
    const x = await scenes();
    const rows: AppliedChange<Doc>[] = [];
    x.s.nodes.onCommitted((c) => rows.push(c));
    await x.out(x.a.nodes.move('n1', scene('s2')));
    expect(rows).toMatchObject([
      {
        op: 'move',
        id: 'n1',
        doc: { id: 'n1', name: 'n1' },
        place: { parent: { rtype: 'scene', id: 's2' } },
      },
    ]);
  });

  it('missed while offline, it arrives with the next snapshot', async () => {
    const x = await scenes();
    x.lb.disconnect();
    await x.flush();
    await x.out(x.a.nodes.move('n1', scene('s2')));
    expect(x.b.peer.tree.parentOf('n1')?.id).toBe('s1');
    x.lb.connect();
    for (let i = 0; i < 20 && x.b.peer.tree.parentOf('n1')?.id === 's1'; i++) {
      await x.flush();
      await new Promise((r) => setTimeout(r, 5));
    }
    expect(x.b.peer.tree.parentOf('n1')?.id).toBe('s2');
  });

  describe('across what is shared', () => {
    /** Tab `t` of S subscribes to s1 only; the other tab moves things. */
    async function partial(rights = RUCD) {
      const lt = createLoopbackPair('S', 'S#t');
      const la = createLoopbackPair('S', 'S#a');
      const s = open('S', [lt.a, la.a]);
      const t = open('S#t', [lt.b]);
      const a = open('S#a', [la.b]);
      s.peer.grants.grant(atHome('S', 'S', TYPES, rights));
      for (const id of ['s1', 's2']) s.scenes.create({ id });
      s.nodes.create({ id: 'in' }, scene('s1'));
      s.parts.create({ id: 'pin' }, node('in'));
      s.nodes.create({ id: 'out', name: 'o' }, scene('s2'));
      s.parts.create({ id: 'pout' }, node('out'));
      const flush = async () => {
        for (let i = 0; i < 8; i++) {
          await lt.flush();
          await la.flush();
        }
      };
      await flush();
      const root = { rtype: 'scene', id: 's1' };
      void t.peer.subscribe({ types: TYPES, root });
      void a.peer.subscribe({ types: TYPES });
      await flush();
      s.nodes.set('out', 'name', 'o2');
      return { s, t, a, flush };
    }

    it('out of a subscription it is forgotten with its subtree, into one it arrives whole', async () => {
      const x = await partial();
      const dropped: unknown[] = [];
      x.t.nodes.onCommitted((c) => dropped.push([c.id, c.op, c.dropped]));
      x.a.nodes.move('in', scene('s2'));
      x.a.nodes.move('out', scene('s1'));
      await x.flush();
      expect(dropped).toContainEqual(['in', 'remove', true]);
      expect(x.t.nodes.all()).toEqual([{ id: 'out', name: 'o2' }]);
      expect(x.t.parts.all()).toEqual([{ id: 'pout' }]);
      expect(x.t.nodes.replica.isTombstoned('in')).toBe(false);
      expect(ids(x.t.peer.tree.subtree('s1'))).toEqual(['s1', 'out', 'pout']);
      expect(x.t.nodes.replica.placeOf('out')).toEqual(
        x.s.nodes.replica.placeOf('out')
      );
      // Live from here on, and back again.
      x.a.parts.set('pout', 'name', 'p');
      x.a.nodes.move('in', scene('s1'));
      await x.flush();
      expect(x.t.parts.get('pout')?.name).toBe('p');
      expect(x.t.parts.get('pin')).toBeDefined();
    });

    it('the mover, too, stops holding what it moved out of its subscription', async () => {
      const x = await partial();
      const h = x.t.nodes.move('in', scene('s2'));
      await x.flush();
      expect((await h.ack).status).toBe('acked');
      await x.flush();
      expect(x.t.nodes.get('in')).toBeUndefined();
      expect(x.t.parts.get('pin')).toBeUndefined();
      expect(x.a.peer.tree.parentOf('in')?.id).toBe('s2');
    });
  });

  it('needs update on it, and create where it goes when that is another parent', async () => {
    for (const [rights, reorder, away] of [
      [{ read: true, update: true }, 'acked', 'rejected'],
      [{ read: true, update: true, create: true }, 'acked', 'acked'],
      [{ read: true, create: true, delete: true }, 'rejected', 'rejected'],
    ] as const) {
      const link = createLoopbackPair('S', 'S#t');
      const s = open('S', [link.a]);
      const t = open('S#t', [link.b]);
      s.peer.grants.grant(atHome('S', 'S', TYPES, rights));
      for (const id of ['s1', 's2']) s.scenes.create({ id });
      for (const id of ['n1', 'n2']) s.nodes.create({ id }, scene('s1'));
      await t.peer.subscribe({ types: TYPES });
      const r = await t.nodes.move('n1', { after: 'n2' }).ack;
      const m = await t.nodes.move('n1', scene('s2')).ack;
      expect([r.status, m.status]).toEqual([reorder, away]);
    }
  });

  it('is undone and redone as one step, fields untouched', async () => {
    const x = await scenes();
    await x.out(x.a.nodes.move('n1', scene('s2')));
    x.b.nodes.set('n1', 'name', 'by b');
    await x.flush();
    x.a.peer.undo();
    await x.flush();
    const s1 = () => ids(x.b.peer.tree.children('s1'));
    expect(s1()).toEqual(['n1', 'n2', 'n3']);
    expect(x.a.nodes.get('n1')?.name).toBe('by b');
    x.a.peer.redo();
    await x.flush();
    expect(s1()).toEqual(['n2', 'n3']);
    // Moved on by somebody else: left alone.
    await x.out(x.b.nodes.move('n1', node('n2')));
    expect(x.a.peer.undo()).toBe(false);
  });
});

describe('remove takes the subtree', () => {
  /** s1 ⊃ n1 ⊃ (n2 ⊃ p1, st1), n3. */
  async function forest() {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1', name: 'one' }, scene('s1'));
    x.s.nodes.create({ id: 'n2', name: 'two' }, node('n1'));
    x.s.parts.create({ id: 'p1', name: 'part' }, node('n2'));
    x.s.status.create({ id: 'st1', up: true }, node('n1'));
    x.s.nodes.create({ id: 'n3' }, scene('s1'));
    await x.flush();
    const everything = (o: (typeof x)['s']) =>
      [o.scenes, o.nodes, o.parts, o.status]
        .flatMap((c) => c.all().map((d) => d.id))
        .sort()
        .join();
    return { ...x, everything };
  }
  const ALL = 'n1,n2,n3,p1,s1,st1';

  it('of every type and channel, on every peer, as one write', async () => {
    const x = await forest();
    const heard: string[] = [];
    for (const c of [x.b.nodes, x.b.parts, x.b.status])
      c.observe('**', (ch) => heard.push(`${ch.op}:${ch.id}`));
    const own: string[] = [];
    for (const c of [x.a.nodes, x.a.parts, x.a.status])
      c.observe('**', (ch) => own.push(`${ch.op}:${ch.id}`));
    expect(await x.out(x.a.nodes.remove('n1'))).toEqual({ status: 'acked' });
    for (const o of x.all) {
      expect(x.everything(o)).toBe('n3,s1');
      expect(ids(o.peer.tree.subtree('s1'))).toEqual(['s1', 'n3']);
    }
    const once = ['remove:n1', 'remove:n2', 'remove:p1', 'remove:st1'];
    expect(heard.slice().sort()).toEqual(once);
    expect(heard.at(-1)).toBe('remove:n1'); // children first
    expect(own.sort()).toEqual(once); // not told twice
  });

  it('what the remover can’t see or may not delete, too; undo brings it back', async () => {
    const x = await forest();
    const link = createLoopbackPair('S', 'G');
    x.s.peer.addTransport(link.a);
    const g = open('G', [link.b]);
    x.s.peer.grants.grant({
      grantee: 'G',
      root: { rtype: 'scene', id: 's1' },
      types: ['scene', 'node'],
      rights: RUCD,
    });
    const flush = async () => {
      for (let i = 0; i < 6; i++) {
        await link.flush();
        await x.flush();
      }
    };
    await flush();
    void g.peer.subscribe({ types: ['scene', 'node'] });
    await flush();
    expect(x.everything(g)).toBe('n1,n2,n3,s1');
    g.nodes.remove('n1');
    await flush();
    for (const o of x.all) expect(x.everything(o)).toBe('n3,s1');
    expect(x.everything(g)).toBe('n3,s1');

    expect(g.peer.undo()).toBe(true);
    expect(g.nodes.get('n2')?.name).toBe('two'); // at once
    await flush();
    // The part G never saw is back; the status waits for its writer.
    for (const o of x.all) {
      expect(x.everything(o)).toBe('n1,n2,n3,p1,s1');
      expect(ids(o.peer.tree.children('s1'))).toEqual(['n1', 'n3']);
      expect(o.parts.get('p1')).toEqual({ id: 'p1', name: 'part' });
      expect(o.peer.tree.parentOf('p1')?.id).toBe('n2');
    }
    x.s.status.create({ id: 'st1', up: false }, node('n1'));
    await flush();
    expect(x.b.status.get('st1')).toEqual({ id: 'st1', up: false });

    expect(g.peer.redo()).toBe(true);
    await flush();
    for (const o of x.all) expect(x.everything(o)).toBe('n3,s1');
    expect(g.peer.undo()).toBe(true);
    await flush();
    expect(x.everything(x.b)).toBe('n1,n2,n3,p1,s1');
  });

  it('undo restores what the home had, not what the remover had', async () => {
    const x = await forest();
    x.b.nodes.set('n2', 'name', 'by b'); // reaches the home first
    await x.lb.flush();
    const h = x.a.nodes.remove('n1');
    expect(x.a.peer.canUndo()).toBe(false);
    await x.flush();
    await h.ack;
    x.a.peer.undo();
    await x.flush();
    for (const { nodes } of x.all) expect(nodes.get('n2')?.name).toBe('by b');
  });

  it('writes on their way to a removed parent are dropped', async () => {
    const x = await forest();
    x.s.nodes.remove('n1');
    const late = [
      x.a.parts.create({ id: 'late' }, node('n2')),
      x.a.nodes.move('n3', node('n2')),
      x.a.nodes.set('n2', 'name', 'late'),
    ];
    x.a.status.create({ id: 'lateStatus' }, node('n1'));
    await x.flush();
    for (const h of late.slice(0, 2))
      expect(await h.ack).toMatchObject({
        status: 'rejected',
        reason: expect.stringMatching(/^parent-removed/),
      });
    await late[2].ack;
    await x.flush();
    for (const o of x.all) {
      expect(x.everything(o)).toBe('n3,s1');
      expect(o.peer.tree.parentOf('n3')?.id).toBe('s1');
    }
  });

  it('refused, all of it comes back, what only has unpersisted values included', async () => {
    const x = await forest();
    x.s.parts.onCommitted((c) => {
      if (c.op === 'remove') throw new Error('store says no');
    });
    for (const o of [x.a, x.s]) {
      const h = o.nodes.remove('n1');
      if (o === x.a) expect(x.everything(o)).toBe('n3,s1');
      expect(await x.out(h)).toMatchObject({ status: 'rejected' });
      await x.flush();
      for (const p of x.all) {
        expect(x.everything(p)).toBe(ALL);
        expect(ids(p.peer.tree.subtree('s1')).sort().join()).toBe(ALL);
      }
      expect(o.peer.canUndo()).toBe(o === x.s); // s's creates only
    }
  });

  it('spares what the same batch moved out first; undo puts it back in', async () => {
    const x = await forest();
    const hs = x.a.peer.batch(() => [
      x.a.nodes.move('n2', { after: 'n1' }),
      x.a.nodes.set('n1', 'name', 'renamed'),
      x.a.nodes.remove('n1'),
    ]);
    await x.flush();
    for (const h of hs) expect((await h.ack).status).toBe('acked');
    for (const o of x.all) {
      expect(x.everything(o)).toBe('n2,n3,p1,s1');
      expect(ids(o.peer.tree.children('s1'))).toEqual(['n2', 'n3']);
    }
    expect(x.a.peer.undo()).toBe(true);
    await x.flush();
    for (const o of x.all) {
      expect(ids(o.peer.tree.children('s1'))).toEqual(['n1', 'n3']);
      expect(ids(o.peer.tree.children('n1'))).toEqual(['n2']);
      expect(o.nodes.get('n1')?.name).toBe('one');
    }
  });

  it('undo is refused where the parent is gone, or the home forgot the subtree', async () => {
    const x = await forest();
    await x.out(x.a.nodes.remove('n1'));
    x.s.scenes.remove('s1');
    await x.flush();
    x.a.peer.undo();
    await x.flush();
    for (const o of x.all) expect(x.everything(o)).toBe('');

    const link = createLoopbackPair('S', 'S#t');
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      models: declare(MODELS),
      transports: [link.a],
      undo: { keepRemoved: 1 },
    });
    const t = open('S#t', [link.b]);
    for (const r of TYPES) s.collection(r);
    s.grants.grant(atHome('S', 'S', TYPES, RUCD));
    for (const id of ['s1', 's2']) colOf<Doc>(s, 'scene').create({ id });
    await t.peer.subscribe({ types: TYPES });
    await t.scenes.remove('s1').ack;
    await t.scenes.remove('s2').ack;
    t.peer.undo();
    for (let i = 0; i < 5; i++) await link.flush();
    expect(t.scenes.get('s2')).toBeDefined();
    t.peer.undo();
    expect(t.scenes.get('s1')).toBeDefined(); // its own copy, until the answer
    for (let i = 0; i < 5; i++) await link.flush();
    expect(t.scenes.get('s1')).toBeUndefined();
    expect(s.collection('scene').get('s1')).toBeUndefined();
  });

  it('across servers: the home decides, those on the way follow', async () => {
    const x = await linked();
    try {
      const names = (p: MeshPeer) =>
        ['space', 'inner', 'leaf'].filter((id) =>
          colOf<Doc>(p, 'doc').get(id)
        );
      const docs = colOf<Doc>(x.t, 'doc');
      // Refused at first.
      let no = true;
      colOf<Doc>(x.a, 'doc').onCommitted((c) => {
        if (no && c.op === 'remove') throw new Error('no');
      });
      let h = docs.remove('inner');
      expect(names(x.t)).toEqual(['space']);
      await x.flush();
      expect((await h.ack).status).toBe('rejected');
      await x.flush();
      for (const p of [x.a, x.s, x.t]) {
        expect(names(p)).toEqual(['space', 'inner', 'leaf']);
        expect(p.tree.parentOf('leaf')?.id).toBe('inner');
        expect(p.tree.parentOf('inner')?.id).toBe('space');
      }
      no = false;
      h = docs.remove('inner');
      await x.flush();
      expect((await h.ack).status).toBe('acked');
      for (const p of [x.a, x.s, x.t]) expect(names(p)).toEqual(['space']);
      expect(x.t.undo()).toBe(true);
      await x.flush();
      await x.flush();
      for (const p of [x.a, x.s, x.t])
        expect(names(p)).toEqual(['space', 'inner', 'leaf']);
      expect(x.s['core'].homes.deciderFor(x.s.collection('doc'), 'leaf')).toBe('A');
    } finally {
      x.close();
    }
  });
});

describe('peers agree again', () => {
  /** s1 ⊃ n1 ⊃ (n2 ⊃ p1, st1), n3; the home refuses what `no` names. */
  async function pair(no: (c: AppliedChange<Doc>) => boolean = () => false) {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    x.s.nodes.create({ id: 'n1', name: 'one' }, scene('s1'));
    x.s.nodes.create({ id: 'n2' }, node('n1'));
    x.s.parts.create({ id: 'p1' }, node('n2'));
    x.s.status.create({ id: 'st1' }, node('n1'));
    x.s.nodes.create({ id: 'n3' }, scene('s1'));
    await x.flush();
    x.s.nodes.onCommitted((c) => {
      if (no(c)) throw new Error('store says no');
    });
    /** Every peer holds the same documents at the same places. */
    const same = () => {
      const of = (o: (typeof x)['s']) =>
        [o.scenes, o.nodes, o.parts, o.status].map((c) =>
          c
            .all()
            .map((d) => [d, o.peer.tree.parentOf(d.id)?.id])
            .sort((p, q) => (JSON.stringify(p) < JSON.stringify(q) ? -1 : 1))
        );
      for (const o of [x.a, x.b]) expect(of(o)).toEqual(of(x.s));
    };
    return { ...x, same };
  }

  it('an older write of an object keeps a newer value inside it', async () => {
    const x = await pair();
    x.s.nodes.set('n1', 'o', { x: 1, y: 1 });
    x.a.nodes.set('n1', 'o.x', 2);
    await x.flush();
    expect(x.a.nodes.get('n1')?.o).toEqual({ x: 2, y: 1 });
    x.same();
  });

  it('a refused write goes, the ones after it stay', async () => {
    const x = await pair((c) => c.doc?.name === 'bad');
    const bad = x.a.nodes.set('n1', 'name', 'bad');
    x.a.nodes.set('n1', 'tag', 'ok');
    expect(await x.out(bad)).toMatchObject({ status: 'rejected' });
    await x.flush();
    expect(x.a.nodes.get('n1')).toMatchObject({ name: 'one' });
    x.same();
  });

  it('a move into a circle makes way, so news from below still comes', async () => {
    const x = await pair();
    const mine = x.a.nodes.move('n1', node('n3'));
    x.s.nodes.move('n3', node('n1'));
    x.s.parts.create({ id: 'q' }, node('n3'));
    expect(await x.out(mine)).toMatchObject({ status: 'rejected' });
    expect(x.a.parts.get('q')).toBeDefined();
    x.same();
  });

  it('a move below a document whose create was refused does too', async () => {
    const x = await pair((c) => c.id === 'new');
    x.a.nodes.create({ id: 'new' }, scene('s1'));
    const mine = x.a.nodes.move('n1', node('new'));
    x.s.parts.create({ id: 'q' }, node('n1'));
    expect(await x.out(mine)).toMatchObject({ status: 'rejected' });
    expect(x.a.parts.get('q')).toBeDefined();
    x.same();
  });

  it('a batch arrives in its order: moved out first, a document stays', async () => {
    const x = await pair();
    x.a.peer.batch(() => {
      x.a.status.move('st1', node('n3'));
      x.a.nodes.remove('n1');
    });
    await x.flush();
    for (const o of x.all) expect(o.peer.tree.parentOf('st1')?.id).toBe('n3');
    x.same();
  });

  it('a batch can’t write below what it took along at the home', async () => {
    const x = await pair();
    x.s.nodes.move('n1', node('n3'));
    const [, , last] = x.a.peer.batch(() => [
      x.a.nodes.remove('n3'),
      x.a.nodes.set('n1', 'name', 'late'),
      x.a.parts.create({ id: 'q' }, node('n1')),
    ]);
    expect(await x.out(last)).toMatchObject({
      status: 'rejected',
      reason: "not-found: node 'n1'",
    });
    for (const o of x.all) expect(o.nodes.get('n1')?.name).toBe('one');
    x.same();
  });

  it('two removals, the second refused: it brings back what is below it now', async () => {
    const x = await pair((c) => c.op === 'remove' && c.id === 'n3');
    x.s.nodes.move('n2', node('n3'));
    x.a.nodes.remove('n1');
    const no = x.a.nodes.remove('n3');
    expect(await x.out(no)).toMatchObject({ status: 'rejected' });
    await x.flush();
    for (const o of x.all) expect(o.peer.tree.parentOf('p1')?.id).toBe('n2');
    x.same();
  });

  it('writes without acks survive their parent’s removal and return', async () => {
    const x = await pair();
    x.a.status.create({ id: 'st2', up: false }, node('n1'));
    x.a.status.set('st2', 'up', true);
    x.s.nodes.remove('n1');
    expect(x.s.peer.undo()).toBe(true);
    await x.flush();
    for (const o of x.all) expect(o.status.get('st2')?.up).toBe(true);
    x.same();
  });

  it('a field write to a document the home removed is refused', async () => {
    const x = await pair();
    x.s.nodes.remove('n2');
    const t = Date.now();
    while (Date.now() < t + 2); // newer than the removal, which is on its way
    expect(await x.out(x.a.nodes.set('n2', 'name', 'late'))).toMatchObject({
      status: 'rejected',
      reason: "not-found: node 'n2'",
    });
    x.same();
  });
});

describe('order keys that grow or collide', () => {
  it('the home spreads them, keeping the order; undo still finds its place', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    for (const n of ['first', 'x', 'last']) x.s.nodes.create({ id: n }, scene('s1'));
    await x.flush();
    await x.out(x.a.nodes.move('x', { before: 'first' })); // to be undone
    let longest = 0;
    for (let i = 0; i < 300; i++) {
      x.s.nodes.create({ id: `i${i}` }, { after: 'first' });
      const o = x.s.nodes.replica.placeOf(`i${i}`)!.order;
      longest = Math.max(longest, o.length);
    }
    await x.flush();
    const want = [
      'x',
      'first',
      ...Array.from({ length: 300 }, (_, i) => `i${299 - i}`),
      'last',
    ];
    expect(longest).toBeLessThanOrEqual(40);
    for (const { peer } of x.all)
      expect(ids(peer.tree.children('s1'))).toEqual(want);
    expect(x.s.peer.canUndo()).toBe(true);
    x.s.peer.undo(); // the last insert, not the spreading
    await x.flush();
    expect(x.a.nodes.get('i299')).toBeUndefined();
    expect(x.a.nodes.get('i298')).toBeDefined();
  });

  it('two inserts at one spot get different keys', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    for (const n of ['n1', 'n2']) x.s.nodes.create({ id: n }, scene('s1'));
    await x.flush();
    x.a.nodes.create({ id: 'a' }, { after: 'n1' });
    x.b.nodes.create({ id: 'b' }, { after: 'n1' });
    await x.flush();
    for (const { peer, nodes } of x.all) {
      const kids = ids(peer.tree.children('s1'));
      // The later one goes right after n1, as it says.
      expect(kids).toEqual(['n1', 'b', 'a', 'n2']);
      expect(new Set(kids.map((k) => nodes.replica.placeOf(k)!.order)).size).toBe(4);
    }
    await x.out(x.a.nodes.create({ id: 'c' }, { before: 'a' }));
    expect(ids(x.b.peer.tree.children('s1'))).toEqual(['n1', 'b', 'c', 'a', 'n2']);
  });

  it('a run of appends that meets another’s stays together at the end', async () => {
    const x = await star();
    x.s.scenes.create({ id: 's1' });
    for (const n of ['n1', 'n2']) x.s.nodes.create({ id: n }, scene('s1'));
    await x.flush();
    let moves = 0;
    x.s.nodes.onCommitted((c) => void (moves += c.op === 'move' ? 1 : 0));
    const mine = ['q9', 'c3', 'z1', 'b0', 'x5'];
    x.b.nodes.create({ id: 'k4' }, scene('s1'));
    for (const id of mine) x.a.nodes.create({ id }, scene('s1'));
    await x.flush();
    for (const { peer } of x.all) {
      const kids = ids(peer.tree.children('s1'));
      expect(kids.slice(0, 2)).toEqual(['n1', 'n2']);
      expect(kids.filter((k) => mine.includes(k))).toEqual(mine);
    }
    // The home put each where it goes at once.
    expect(moves).toBe(0);
  });
});

describe('a server’s write another home refuses', () => {
  it('is taken back at its tabs as well', async () => {
    const x = await linked();
    try {
      const sees = () => [x.s, x.t].map((p) => p.tree.parentOf('leaf')?.id);
      await x.flush();
      expect(sees()).toEqual(['inner', 'inner']);
      colOf<Doc>(x.a, 'doc').onCommitted((c) => {
        if (c.origin === 'S') throw new Error('no');
      });
      const m = colOf<Doc>(x.s, 'doc').move('leaf', { parent: { rtype: 'doc', id: 'space' } });
      await x.flush();
      expect((await m.ack).status).toBe('rejected');
      await x.flush();
      expect(sees()).toEqual(['inner', 'inner']);
      const h = colOf<Doc>(x.s, 'doc').set('leaf', 'name', 'refused');
      await x.flush();
      expect((await h.ack).status).toBe('rejected');
      await x.flush();
      expect(colOf<Doc>(x.s, 'doc').get('leaf')?.name).toBe('leaf');
      expect(colOf<Doc>(x.t, 'doc').get('leaf')?.name).toBe('leaf');
      // A refused create and a refused removal, too.
      const c = colOf<Doc>(x.s, 'doc')
        .create({ id: 'new' }, { parent: { rtype: 'doc', id: 'space' } });
      const r = colOf<Doc>(x.s, 'doc').remove('leaf');
      await x.flush();
      expect((await c.ack).status).toBe('rejected');
      expect((await r.ack).status).toBe('rejected');
      await x.flush();
      expect(colOf<Doc>(x.t, 'doc').get('new')).toBeUndefined();
      expect(colOf<Doc>(x.t, 'doc').get('leaf')?.name).toBe('leaf');
      expect(sees()).toEqual(['inner', 'inner']);
    } finally {
      x.close();
    }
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

  it('says so where nothing fits between two keys', () => {
    expect(() => keyBetween('A', 'A0')).toThrow(/no key between/);
    expect(() => keyBetween(null, '0')).toThrow(/no key between/);
  });

  it('at the ends of the range and after long keys', () => {
    for (const k of ['zzzz', 'zzzzV', 'V', 'Vabcdefg', '0001', '00001']) {
      expect(keyAfter(k) > k).toBe(true);
      expect(keyBefore(k) < k).toBe(true);
      expect(keyBetween(keyBefore(k), k) < k).toBe(true);
    }
  });
});
