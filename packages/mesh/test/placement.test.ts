/**
 * Placement by intent: a writer says where among its siblings a document goes
 * (start, end, before or after one); the home of the tree picks the order key,
 * from siblings the writer may not see. And what the home takes no create of.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ModelDecl } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { SHARE_RTYPE } from '../src/share.js';
import type { Rights } from '../src/sync.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { colOf, declare } from './declare.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}
const MODELS: Record<string, ModelDecl<any>> = {
  scene: {},
  node: { parents: ['scene', 'node'] },
  part: { parents: ['scene', 'node'] },
  status: { channels: ['runtime'], parents: ['scene', 'node'] },
};
const SEEN = ['scene', 'node', 'status'];
const under = (id: string, rtype = 'scene') => ({ parent: { rtype, id } });

let errors: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  errors = vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => errors.mockRestore());

/** `ids`, linked as `links` say; nobody but A sees parts. The scene s1 is
 *  A's: part p0, node n1, part p1, node n2, part p2. */
async function setup(links: [string, string][], rights: Rights = RUCD) {
  const pairs: LoopbackPair[] = links.map(([a, b]) => createLoopbackPair(a, b));
  const names = [...new Set(links.flat())];
  const peers = Object.fromEntries(
    names.map((n) => [
      n,
      createMeshPeer({
        identity: { peerId: n },
        models: declare(MODELS),
        ackTimeoutMs: 500,
        transports: links.flatMap(([a, b], i) =>
          a === n ? [pairs[i].a] : b === n ? [pairs[i].b] : []
        ),
      }),
    ])
  ) as Record<string, MeshPeer>;
  for (const p of Object.values(peers))
    for (const t of Object.keys(MODELS)) p.collection(t);
  const col = (n: string, t: string) => colOf<Doc>(peers[n], t);
  const flush = async (n = 10) => {
    for (let i = 0; i < n; i++) for (const l of pairs) await l.flush();
  };
  col('A', 'scene').create({ id: 's1' });
  for (const [t, id] of [
    ['part', 'p0'],
    ['node', 'n1'],
    ['part', 'p1'],
    ['node', 'n2'],
    ['part', 'p2'],
  ])
    col('A', t).create({ id }, under('s1'));
  const root = { rtype: 'scene', id: 's1' };
  const all = [...SEEN, SHARE_RTYPE];
  /** What A lets its tabs, and the other servers, do. */
  const allow = (r: Rights) => {
    for (const g of peers.A.grants.list()) peers.A.grants.revoke(g.id);
    for (const grantee of names.filter((n) => !n.includes('#')))
      peers.A.grants.grant({ grantee, root, types: SEEN, rights: r });
  };
  allow(rights);
  peers.B?.grants.grant(atHome('B', 'B', all, RUCD));
  await flush();
  for (const n of names)
    if (n !== 'A')
      void peers[n].subscribe(
        n.startsWith('B#') ? { types: all } : { types: SEEN, root }
      );
  await flush();
  for (const p of Object.values(peers)) p.clearUndoHistory();
  const kids = (n: string) =>
    peers[n].tree.children('s1').map((c) => c.id).join(' ');
  /** The order at A; every other peer has it too, but for the parts. */
  const order = () => {
    for (const n of names) {
      if (n === 'A') continue;
      expect(`${n}: ${kids(n)}`).toBe(
        `${n}: ${kids('A').replace(/p\d ?/g, '').trim()}`
      );
      for (const { rtype, id } of peers[n].tree.children('s1'))
        expect(col(n, rtype).replica.placeOf(id)?.order).toBe(
          col('A', rtype).replica.placeOf(id)?.order
        );
    }
    return kids('A');
  };
  return { peers, col, flush, order, kids, allow };
}
const STAR: [string, string][] = [['A', 'A#t'], ['A', 'A#u']];
const TWO: [string, string][] = [['A', 'B'], ['B', 'B#t'], ['B', 'B#u']];

describe('placement by intent', () => {
  for (const [name, links, t] of [
    ['a tab of the home', STAR, 'A#t'],
    ['a tab of another server', TWO, 'B#t'],
  ] as const) {
    it(`${name} lands where it meant, past siblings it can’t see`, async () => {
      const x = await setup([...links]);
      const nodes = x.col(t, 'node');
      const acks = [
        nodes.create({ id: 'end' }, under('s1')),
        nodes.create({ id: 'start' }, { ...under('s1'), at: 'start' }),
        nodes.create({ id: 'before' }, { before: 'n2' }),
        nodes.create({ id: 'after' }, { after: 'n1' }),
      ].map((h) => h.ack);
      expect(x.kids(t)).toBe('start n1 after before n2 end');
      await x.flush();
      expect(x.order()).toBe('start p0 n1 after p1 before n2 p2 end');
      for (const a of await Promise.all(acks)) expect(a.status).toBe('acked');

      nodes.move('n1', { at: 'end' });
      nodes.move('end', { at: 'start' });
      nodes.move('start', { before: 'n2' });
      await x.flush();
      expect(x.order()).toBe('end p0 after p1 before start n2 p2 n1');
    });

    it(`${name}: so does a write without an ack`, async () => {
      const x = await setup([...links]);
      const st = x.col(t, 'status');
      st.create({ id: 'a' }, under('s1'));
      st.create({ id: 'b' }, { before: 'n2' });
      await x.flush();
      expect(x.order()).toBe('p0 n1 p1 b n2 p2 a');
      st.move('a', { at: 'start' });
      await x.flush();
      expect(x.order()).toBe('a p0 n1 p1 b n2 p2');
    });

    it(`${name}: a second move, made before the home corrected the first, wins`, async () => {
      const x = await setup([...links]);
      const nodes = x.col(t, 'node');
      nodes.move('n1', { at: 'end' });
      nodes.move('n1', { before: 'n2' });
      nodes.move('n2', { at: 'end' });
      nodes.move('n2', { at: 'start' });
      await x.flush();
      expect(x.order()).toBe('n2 p0 p1 n1 p2');
    });

    it(`${name}: undo goes back to where the home had it`, async () => {
      const x = await setup([...links]);
      const nodes = x.col(t, 'node');
      nodes.move('n1', { at: 'end' }); // corrected: past p2
      nodes.move('n1', { at: 'start' });
      await x.flush();
      expect(x.order()).toBe('n1 p0 p1 n2 p2');
      expect(x.peers[t].undo()).toBe(true);
      await x.flush();
      expect(x.order()).toBe('p0 p1 n2 p2 n1');
      expect(x.peers[t].undo()).toBe(true);
      await x.flush();
      expect(x.order()).toBe('p0 n1 p1 n2 p2');
      expect(x.peers[t].redo()).toBe(true);
      await x.flush();
      expect(x.order()).toBe('p0 p1 n2 p2 n1');
    });
  }

  it('a batch keeps its order, one placed by another of it included', async () => {
    const x = await setup(TWO);
    const nodes = x.col('B#t', 'node');
    x.peers['B#t'].batch(() => {
      nodes.create({ id: 'a' }, under('s1'));
      nodes.create({ id: 'b' }, under('s1'));
      nodes.create({ id: 'c' }, { before: 'b' });
      nodes.move('n1', { after: 'a' });
    });
    await x.flush();
    expect(x.order()).toBe('p0 p1 n2 p2 a n1 c b');
  });

  it('two writers at one position both land there', async () => {
    const x = await setup(TWO);
    x.col('B#t', 'node').create({ id: 't' }, { after: 'n1' });
    x.col('B#u', 'node').create({ id: 'u' }, { after: 'n1' });
    x.col('B#t', 'node').create({ id: 't2' }, under('s1'));
    x.col('B#u', 'node').create({ id: 'u2' }, under('s1'));
    await x.flush();
    expect(x.order()).toMatch(/^p0 n1 (t u|u t) p1 n2 p2 (t2 u2|u2 t2)$/);
  });

  it('next to a sibling that is gone by then, the writer’s key stands', async () => {
    const x = await setup(STAR);
    x.col('A', 'node').remove('n2');
    const h = x.col('A#t', 'node').create({ id: 'a' }, { before: 'n2' });
    await x.flush();
    expect((await h.ack).status).toBe('acked');
    expect(x.order()).toMatch(/^p0 n1 .*a.*$/);
  });

  it('takes one position, from an app and off the wire', async () => {
    const x = await setup(STAR);
    const nodes = x.col('A#t', 'node');
    for (const to of [
      { before: 'n1', after: 'n2' },
      { at: 'end' as const, before: 'n1' },
    ]) {
      expect(await nodes.move('n1', to).ack).toMatchObject({
        status: 'rejected',
        reason: expect.stringMatching(/^two-positions/),
      });
      expect(
        (await nodes.create({ id: 'x' }, { ...under('s1'), ...to }).ack).status
      ).toBe('rejected');
    }
    await x.flush();
    expect(x.order()).toBe('p0 n1 p1 n2 p2');
  });
});

describe('a create below a parent the home never saw', () => {
  it('is refused, with an ack or without; at the home itself too', async () => {
    const x = await setup(TWO);
    const no = {
      status: 'rejected',
      reason: expect.stringMatching(/^parent-unknown/),
    };
    expect(
      await x.col('A', 'node').create({ id: 'a' }, under('nope', 'node')).ack
    ).toMatchObject(no);
    // Known to the tab only: its create was refused at the home.
    x.col('A', 'node').onCommitted((c) => {
      if (c.id === 'up') throw new Error('no');
    });
    const t = x.col('B#t', 'node');
    void t.create({ id: 'up' }, under('s1'));
    const h = t.create({ id: 'low' }, under('up', 'node'));
    x.col('B#t', 'status').create({ id: 'st' }, under('up', 'node'));
    await x.flush();
    expect((await h.ack).status).toBe('rejected');
    for (const p of Object.values(x.peers))
      for (const [type, id] of [['node', 'up'], ['node', 'low'], ['status', 'st']])
        expect(colOf<Doc>(p, type).get(id)).toBeUndefined();
    expect(x.order()).toBe('p0 n1 p1 n2 p2');
  });

  it('but not one whose parent the same batch created', async () => {
    const x = await setup(TWO);
    const t = x.col('B#t', 'node');
    const h = x.peers['B#t'].batch(() => {
      t.create({ id: 'up' }, under('s1'));
      return t.create({ id: 'low' }, under('up', 'node'));
    });
    await x.flush();
    expect((await h.ack).status).toBe('acked');
    expect(x.peers.A.tree.parentOf('low')?.id).toBe('up');
  });

  it('a subscriber takes what sits below a granted root it isn’t shown', async () => {
    const x = await setup([['A', 'C']]);
    const root = { rtype: 'node', id: 'n1' };
    const { grants } = x.peers.A;
    for (const g of grants.list()) grants.revoke(g.id);
    grants.grant({ grantee: 'C', root, types: ['part', 'status'], rights: RUCD });
    void x.peers.C.subscribe({ types: ['part', 'status'], root });
    await x.flush();
    expect(x.peers.C.tree.parentOf('n1')).toBeNull();
    x.col('A', 'part').create({ id: 'late' }, under('n1', 'node'));
    x.col('A', 'status').create({ id: 'st' }, under('n1', 'node'));
    await x.flush();
    expect(x.col('C', 'part').get('late')).toBeTruthy();
    expect(x.col('C', 'status').get('st')).toBeTruthy();
  });
});

describe('undoing a removal', () => {
  const NO_CREATE = { read: true, update: true, delete: true };

  it('without the right to create is refused at once, and says so', async () => {
    for (const [links, t] of [[STAR, 'A#t'], [TWO, 'B#t']] as const) {
      const x = await setup(links, NO_CREATE);
      x.col(t, 'node').remove('n1');
      await x.flush();
      errors.mockClear();
      expect(x.peers[t].undo()).toBe(false);
      await x.flush();
      expect(errors).toHaveBeenCalledWith(
      expect.stringContaining('[mesh] undo refused: denied (')
    );
      expect(x.peers[t].canRedo()).toBe(false);
      await x.flush();
      expect(x.order()).toBe('p0 p1 n2 p2');
    }
  });

  it('that the home refuses is reported when it answers', async () => {
    const x = await setup(STAR);
    x.col('A#t', 'node').remove('n1');
    await x.flush();
    x.allow(NO_CREATE);
    errors.mockClear();
    expect(x.peers['A#t'].undo()).toBe(true); // it hasn't heard yet
    expect(x.peers['A#t'].canRedo()).toBe(true);
    await x.flush();
    expect(errors).toHaveBeenCalledWith(
      expect.stringContaining('[mesh] undo refused: denied (')
    );
    expect(x.peers['A#t'].canRedo()).toBe(false);
    expect(x.order()).toBe('p0 p1 n2 p2');
  });
});

it('a document is an object', async () => {
  const x = await setup(STAR);
  const nodes = x.col('A', 'node');
  for (const bad of [null, 5, 'x', [], undefined]) {
    expect(await nodes.set('n1', '', bad).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^malformed/),
    });
    expect(nodes.get('n1')).toEqual({ id: 'n1' });
  }
  const p = createMeshPeer({ identity: { peerId: 'P' },
    models: declare({ doc: { validate: () => 5 as never } }),
  });
  const col = colOf<Doc>(p, 'doc');
  expect(
    await col.create({ id: 'd' }, { parent: home('P') }).ack
  ).toMatchObject({ status: 'rejected' });
});
