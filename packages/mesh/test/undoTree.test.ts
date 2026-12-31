/** Undo of actions that remove, move and create in the tree. */
import { describe, expect, it } from 'vitest';
import type { ModelDecl } from '../src/collection.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { declare, colOf } from './declare.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}
const GROUPS: Record<string, ModelDecl<any>> = {
  group: { parents: ['home', 'group'] },
  item: { parents: ['group'] },
};
const group = (id: string) => ({ parent: { rtype: 'group', id } });
const cols = (p: MeshPeer) => ({
  groups: colOf<Doc>(p, 'group'),
  items: colOf<Doc>(p, 'item'),
});
const under = (p: MeshPeer, id: string) =>
  p.tree
    .children(id)
    .filter((c) => c.rtype in GROUPS)
    .map((c) => c.id);

function solo() {
  const p = createMeshPeer({ identity: { peerId: 'S' }, models: declare(GROUPS) });
  return { p, ...cols(p) };
}

/** Home S and its tab, which may do everything. */
async function pair(models = GROUPS) {
  const l = createLoopbackPair('S', 'S#t');
  const mk = (peerId: string, end: typeof l.a) =>
    createMeshPeer({ identity: { peerId }, models: declare(models), transports: [end] });
  const s = mk('S', l.a);
  const t = mk('S#t', l.b);
  const at = { s: cols(s), t: cols(t) };
  s.grants.grant(atHome('S', 'S', Object.keys(models), RUCD));
  const flush = async () => {
    for (let i = 0; i < 12; i++) await l.flush();
  };
  await flush();
  void t.subscribe({ types: Object.keys(models) });
  await flush();
  return { s, t, at, flush };
}

describe('undo in the tree', () => {
  it('takes back an edit and the removal of its parent, made as one', () => {
    const { p, groups, items } = solo();
    groups.create({ id: 'a' });
    items.create({ id: 'x', v: 1 }, group('a'));
    p.batch(() => {
      items.set('x', 'v', 2);
      groups.remove('a');
    });
    expect(p.undo()).toBe(true);
    expect(items.get('x')).toEqual({ id: 'x', v: 1 });
    expect(p.redo()).toBe(true);
    expect(groups.get('a')).toBeUndefined();
    expect(items.get('x')).toBeUndefined();
  });

  it('takes back a move into a group and that group’s removal', () => {
    const { p, groups, items } = solo();
    groups.create({ id: 'a' });
    groups.create({ id: 'b' });
    items.create({ id: 'x' }, group('a'));
    p.batch(() => {
      items.move('x', group('b'));
      groups.remove('b');
    });
    p.undo();
    expect(p.tree.parentOf('x')?.id).toBe('a');
    expect(groups.get('b')).toBeDefined();
  });

  it('takes back a create below a group and the group’s removal', () => {
    const { p, groups, items } = solo();
    groups.create({ id: 'b' });
    p.batch(() => {
      items.create({ id: 'x' }, group('b'));
      groups.remove('b');
    });
    p.undo();
    expect(groups.get('b')).toBeDefined();
    expect(items.get('x')).toBeUndefined();
  });

  it('brings back what that removal took, though the id was used again', async () => {
    const x = await pair();
    const { groups, items } = x.at.t;
    groups.create({ id: 'x', v: 'old' }, { parent: home('S') });
    items.create({ id: 'c' }, group('x'));
    await x.flush();
    groups.remove('x');
    await x.flush();
    groups.create({ id: 'x', v: 'new' }, { parent: home('S') });
    await x.flush();
    // Somebody else removes it, too: a later removal of the same id.
    x.at.s.groups.remove('x');
    await x.flush();
    x.t.undo(); // the create: gone already, so nothing to do
    x.t.undo();
    await x.flush();
    for (const { groups: g, items: i } of [x.at.s, x.at.t]) {
      expect(g.get('x')).toEqual({ id: 'x', v: 'old' });
      expect(i.get('c')).toBeDefined();
    }
  });

  it('a tab takes back a move out of a removed group within it', async () => {
    const x = await pair();
    const { groups, items } = x.at.t;
    groups.create({ id: 'outer' }, { parent: home('S') });
    groups.create({ id: 'inner' }, group('outer'));
    groups.create({ id: 'z' }, { parent: home('S') });
    items.create({ id: 'x' }, group('inner'));
    await x.flush();
    x.t.batch(() => {
      items.move('x', group('z'));
      groups.remove('outer');
    });
    await x.flush();
    // One set: the group back first, then the document into it.
    expect(x.t.undo()).toBe(true);
    await x.flush();
    for (const p of [x.s, x.t]) expect(p.tree.parentOf('x')?.id).toBe('inner');
  });

  it('goes back past each move of an action, not only the last', () => {
    const { p, groups, items } = solo();
    groups.create({ id: 'a' });
    groups.create({ id: 'b' });
    items.create({ id: 'x' }, group('a'));
    p.batch(() => {
      items.move('x', group('b'));
      items.remove('x');
    });
    p.undo();
    expect(p.tree.parentOf('x')?.id).toBe('a');
    p.batch(() => {
      items.move('x', group('b'));
      items.move('x', group('a'));
    });
    p.undo();
    expect(p.tree.parentOf('x')?.id).toBe('a');
  });

  it('puts a removed document back between its siblings as they are then', async () => {
    const x = await pair();
    const { groups } = x.at.t;
    for (const id of ['a', 'x', 'b'])
      groups.create({ id }, { parent: home('S') });
    await x.flush();
    x.t.batch(() => {
      groups.remove('x');
      groups.move('a', { after: 'b' });
    });
    await x.flush();
    expect(under(x.s, 'S')).toEqual(['b', 'a']);
    x.t.undo();
    await x.flush();
    for (const p of [x.s, x.t]) expect(under(p, 'S')).toEqual(['a', 'x', 'b']);
  });

  it('restores the order where a neighbour came back with another key', () => {
    const { p, groups } = solo();
    groups.create({ id: 'd1' });
    groups.create({ id: 'd3' });
    groups.create({ id: 'd4' }, { before: 'd3' });
    groups.move('d4', { after: 'd3' });
    groups.remove('d3');
    groups.create({ id: 'd3' }, { after: 'd1' });
    groups.move('d4', { before: 'd3' });
    const orders = [
      ['d1', 'd3', 'd4'],
      ['d1', 'd4'],
      ['d1', 'd3', 'd4'],
      ['d1', 'd4', 'd3'],
      ['d1', 'd3'],
    ];
    for (const order of orders) {
      expect(p.undo()).toBe(true);
      expect(under(p, 'S')).toEqual(order);
    }
  });
});

describe('what the parts of a set see', () => {
  it('a validator sees the tree as the set’s earlier writes leave it', async () => {
    const seen: Record<string, string[][]> = {};
    const x = await pair({
      ...GROUPS,
      group: {
        ...GROUPS.group,
        validate: (d: any, ctx: any) => {
          if (d.look)
            seen[ctx.decides ? 'home' : 'tab'] = ['a', 'b'].map((g) =>
              ctx.store.descendants(g)
            );
          return d;
        },
      },
    });
    x.at.s.groups.create({ id: 'a' });
    x.at.s.groups.create({ id: 'b' });
    x.at.s.items.create({ id: 'x' }, group('a'));
    await x.flush();
    x.t.batch(() => {
      x.at.t.items.move('x', group('b'));
      x.at.t.groups.set('b', 'look', 1);
    });
    await x.flush();
    expect(seen).toEqual({ tab: [[], ['x']], home: [[], ['x']] });
  });

  it('a tap gets the stored document, not a preview shown over it', () => {
    const { groups, items } = solo();
    groups.create({ id: 'a' });
    groups.create({ id: 'b' });
    items.create({ id: 'x', v: 1 }, group('a'));
    let stored: unknown;
    items.onCommitted((c) => void (stored = c.doc));
    items.set('x', 'v', 99, { channel: 'preview' });
    items.move('x', group('b'));
    expect(stored).toEqual({ id: 'x', v: 1 });
  });
});
