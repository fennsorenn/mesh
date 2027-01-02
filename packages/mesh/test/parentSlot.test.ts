/** The parent on the document (parentSlot.ts): on everything handed out, in
 *  nothing that is kept, stored or sent. */
import { afterEach, describe, expect, it } from 'vitest';
import {
  createMeshPeer,
  model,
  parentOf,
  withParent,
  type AppliedChange,
  type MeshPeer,
  type NodeRef,
  type StoreView,
  type ValidateContext,
} from '../src/index.js';
import { createLoopbackPair, encode } from '../src/integration.js';
import type { MeshMessage } from '../src/wire.js';
import { colOf, declare } from './declare.js';
import { home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  name?: string;
  [k: string]: unknown;
}

const open: MeshPeer[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
});
const KEY = Symbol.for('mesh.parent');
const at = (id: string): NodeRef => ({ rtype: 'node', id });

/** Is the key anywhere in `x`? */
const inside = (x: unknown): boolean =>
  typeof x === 'object' &&
  x !== null &&
  (Object.hasOwn(x, KEY) || Object.values(x).some(inside));

function mk(
  over: Parameters<typeof declare>[0][string] = {},
  config: Partial<Parameters<typeof createMeshPeer>[0]> = {}
) {
  const peer = createMeshPeer({
    identity: { peerId: 'S' },
    models: declare({
      node: {
        parents: ['home', 'node'],
        channels: ['committed', 'preview'],
        ...over,
      },
    }),
    ...config,
  });
  open.push(peer);
  const nodes = colOf<Doc>(peer, 'node');
  return { peer, nodes };
}
const tree = (over?: Parameters<typeof mk>[0]) => {
  const x = mk(over);
  for (const id of ['a', 'b']) x.nodes.create({ id });
  x.nodes.create({ id: 'x', name: 'x' }, { parent: at('a') });
  return x;
};
const raw = (p: MeshPeer, id: string) =>
  p['core'].collections.get('node')!.replica.raw(id);

describe('every read carries the parent', () => {
  it('get, load, lists, whole-document reads', async () => {
    const { nodes, peer } = tree();
    nodes.set('x', 'name', 'shown', { channel: 'preview' });
    const all: unknown[] = [
      nodes.get('x'),
      await nodes.load('x'),
      nodes.all().find((d) => d.id === 'x'),
      nodes.children('a')[0],
      nodes.subtree('a')[1],
      nodes.effective('x', ''),
      nodes.saved('x'),
      nodes.layers('x').at(-1)!.value,
      peer.store().get('node', 'x'),
    ];
    for (const d of all) {
      expect(d).toMatchObject({ id: 'x' });
      expect(parentOf(d as Doc)).toEqual(at('a'));
    }
    expect(parentOf(nodes.get('a'))).toEqual(home('S'));
    expect(parentOf(peer.home())).toBeNull();
    // A layer's value is no document, and neither is a field.
    expect(parentOf(nodes.layers('x')[0].value as Doc)).toBeUndefined();
  });

  it('observers, those of a base model too, and carried documents', () => {
    const { nodes, peer } = tree();
    const seen: [string, string, unknown][] = [];
    const note = (c: AppliedChange<Doc>) =>
      seen.push([c.op, c.id, c.doc && parentOf(c.doc)?.id]);
    nodes.observe('**', note);
    nodes.set('x', 'name', 'y');
    nodes.set('x', 'name', 'z', { channel: 'preview' });
    nodes.move('x', { parent: at('b') });
    nodes.remove('x');
    expect(seen).toEqual([
      ['patch', 'x', 'a'],
      ['layer', 'x', 'a'],
      ['move', 'x', 'b'],
      ['remove', 'x', undefined],
    ]);
    nodes.create({ id: 'x' }, { parent: at('a') });
    const carried: unknown[] = [];
    nodes.observe({ subtree: 'b' }, (c) =>
      carried.push([c.id, c.doc && parentOf(c.doc)])
    );
    nodes.move('a', { parent: at('b') });
    expect(carried).toContainEqual(['x', at('a')]);
    expect(peer.tree.parentOf('a')).toEqual(at('b'));
  });

  it('taps get what is saved, with its parent', () => {
    const { nodes } = tree();
    const seen: unknown[] = [];
    nodes.onCommitted((c) => seen.push(c.doc));
    nodes.set('x', 'name', 'shown', { channel: 'preview' });
    nodes.set('x', 'n', 1);
    nodes.move('x', { parent: at('b') });
    expect(seen).toEqual([
      withParent({ id: 'x', name: 'x', n: 1 }, at('a')),
      withParent({ id: 'x', name: 'x', n: 1 }, at('b')),
    ]);
  });

  it('what a refusal or a correction gives back', async () => {
    const link = createLoopbackPair('S', 'S#t');
    const check = {
      validate: (d: unknown, ctx: ValidateContext<any>) => {
        const doc = d as Doc;
        if (!ctx.decides) return doc;
        if (doc.name === 'bad') throw new Error('bad');
        return { ...doc, name: doc.name?.trim() };
      },
    };
    const s = mk(check, { transports: [link.a] });
    const t = mk(check, { identity: { peerId: 'S#t' }, transports: [link.b] });
    s.peer.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: RUCD,
    });
    s.nodes.create({ id: 'a', name: 'a' });
    s.nodes.create({ id: 'x', name: 'x' }, { parent: at('a') });
    void t.peer.subscribe({ types: ['node'] });
    await link.flush();
    for (const { nodes, peer } of [s, t]) {
      const told: unknown[] = [];
      peer.onOutcome((o) => told.push(o));
      const bad = nodes.set('x', 'name', 'bad');
      const padded = nodes.set('x', 'name', ' p ');
      await link.flush();
      const [b, p] = [await bad.ack, await padded.ack];
      expect(p).toEqual({
        status: 'corrected',
        value: withParent({ id: 'x', name: 'p' }, at('a')),
      });
      expect(b).toMatchObject({ status: 'rejected' });
      const { current } = b as { current?: Doc };
      if (peer === t.peer) expect(parentOf(current)).toEqual(at('a'));
      expect(told).toEqual([b, p]);
    }
  });

  it('checks: the document under its new parent, prev under its old, the store', () => {
    const seen: unknown[] = [];
    const views: unknown[] = [];
    const { nodes, peer } = tree({
      validate: (d, ctx) => {
        const doc = d as Doc;
        const store: StoreView = ctx.store;
        if (doc.id === 'x')
          seen.push([parentOf(ctx.prev as Doc)?.id, parentOf(doc)?.id]);
        views.push(parentOf(store.get('node', 'x')));
        return doc as never;
      },
    });
    nodes.move('x', { parent: at('b') });
    nodes.set('x', 'name', 'n');
    expect(seen).toEqual([
      [undefined, 'a'],
      ['a', 'b'],
      ['b', 'b'],
    ]);
    expect(views.slice(-2)).toEqual([at('a'), at('b')]);
    expect(inside(raw(peer, 'x'))).toBe(false);
  });

  it('a set decided for another peer: prev as its earlier ops leave it', async () => {
    const link = createLoopbackPair('S', 'S#t');
    const seen: unknown[] = [];
    const s = mk(
      {
        validate: (d, ctx) => {
          if ((d as Doc).id === 'x' && ctx.prev)
            seen.push([parentOf(ctx.prev as Doc)?.id, parentOf(d as Doc)?.id]);
          return d as never;
        },
      },
      { transports: [link.a] }
    );
    const t = mk({}, { identity: { peerId: 'S#t' }, transports: [link.b] });
    s.peer.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: RUCD,
    });
    for (const id of ['a', 'b', 'c']) s.nodes.create({ id });
    s.nodes.create({ id: 'x' }, { parent: at('a') });
    void t.peer.subscribe({ types: ['node'] });
    await link.flush();
    t.peer.batch(() => {
      t.nodes.move('x', { parent: at('b') });
      t.nodes.set('x', 'name', 'n');
      t.nodes.move('x', { parent: at('c') });
    });
    await link.flush();
    expect(seen).toEqual([
      ['a', 'b'],
      ['b', 'b'],
      ['b', 'c'],
    ]);
  });

  it('instances of the model class', () => {
    @model('thing', { parents: ['home', 'thing'] })
    class Thing {
      id!: string;
      hello() {
        return `I am ${this.id}`;
      }
    }
    const peer = createMeshPeer({
      identity: { peerId: 'S' },
      models: [Thing],
      instances: true,
    });
    open.push(peer);
    const things = peer.collection(Thing);
    things.create({ id: 't' } as Thing);
    things.create({ id: 'u' } as Thing, { parent: { rtype: 'thing', id: 't' } });
    const u = things.get('u') as Thing;
    expect(u.hello()).toBe('I am u');
    expect(parentOf(u)).toEqual({ rtype: 'thing', id: 't' });
    expect(things.get('u')).toBe(u);
    things.set('u', '', u as never);
    expect(
      inside(peer['core'].collections.get('thing')!.replica.raw('u'))
    ).toBe(false);
    expect(withParent(u, null).hello()).toBe('I am u');
  });
});

describe('when it is another object', () => {
  it('a new parent is, and nothing else that leaves the document alone', () => {
    const { nodes } = tree();
    nodes.create({ id: 'y' }, { parent: at('a') });
    const was = nodes.get('x')!;
    expect(nodes.get('x')).toBe(was);
    expect(nodes.children('a')[0]).toBe(was);
    // Another place among its siblings shows in the lists, not on it.
    nodes.move('x', { after: 'y' });
    expect(nodes.children('a').map((d) => d.id)).toEqual(['y', 'x']);
    expect(nodes.get('x')).toBe(was);
    nodes.move('x', { parent: at('b') });
    const now = nodes.get('x')!;
    expect(now).not.toBe(was);
    expect(parentOf(now)).toEqual(at('b'));
    // What was handed out before says what was so then.
    expect(parentOf(was)).toEqual(at('a'));
    nodes.move('a', { parent: at('b') });
    expect(nodes.get('x')).toBe(now);
  });

  it('a refused move shows the old parent again', async () => {
    const { nodes } = tree();
    const was = nodes.get('x')!;
    expect(await nodes.move('x', { parent: at('gone') }).ack).toMatchObject({
      status: 'rejected',
    });
    expect(nodes.get('x')).toBe(was);
  });
});

describe('it is never written', () => {
  it('no write keeps it, at any depth, and none obeys it', () => {
    const { nodes, peer } = tree();
    const x = nodes.get('x')!;
    const stale = withParent({ ...x, name: 'later' }, at('b'));
    nodes.set('x', '', stale);
    nodes.create(stale);
    nodes.update('x', stale);
    nodes.set('x', 'copy', { list: [x, { deep: x }] });
    nodes.update('x', { other: [x] });
    nodes.set('x', 'shown', [x], { channel: 'preview' });
    nodes.create({ ...x, id: 'twin' });
    expect(peer.tree.parentOf('x')).toEqual(at('a'));
    expect(parentOf(nodes.get('x'))).toEqual(at('a'));
    expect(nodes.get('x')).toMatchObject({ name: 'later' });
    // A copy goes where a create without a parent goes.
    expect(peer.tree.parentOf('twin')).toEqual(home('S'));
    for (const id of ['x', 'twin']) expect(inside(raw(peer, id))).toBe(false);
    const { [KEY as never]: _, ...fields } = nodes.get('x')!;
    expect(inside(fields)).toBe(false);
    peer.undo();
    peer.redo();
    expect(inside(raw(peer, 'x'))).toBe(false);
  });

  it('what is written is left as it was given', () => {
    const { nodes } = tree();
    const x = nodes.get('x')!;
    const given = { ...x, list: [x] };
    nodes.set('x', '', given);
    expect(parentOf(given)).toEqual(at('a'));
    expect(given.list[0]).toBe(x);
  });

  it('a check may return, keep or change in place what it was given', () => {
    const { nodes, peer } = tree({
      validate: (d, ctx) => {
        const doc = d as Doc;
        if (doc.name === 'mutate') doc.name = 'mutated';
        if (doc.name === 'keep') return { ...doc, prev: ctx.prev } as never;
        return doc as never;
      },
    });
    nodes.set('x', 'name', 'mutate');
    expect(raw(peer, 'x')).toMatchObject({ name: 'mutated' });
    nodes.set('x', 'name', 'keep');
    expect(raw(peer, 'x')).toMatchObject({ prev: { name: 'mutated' } });
    expect(inside(raw(peer, 'x'))).toBe(false);
  });

  it('no message has it, and the receiver puts on its own', async () => {
    const link = createLoopbackPair('S', 'S#t');
    const sent: MeshMessage[] = [];
    const listen = link.b.start.bind(link.b);
    link.b.start = (h) =>
      listen({
        ...h,
        message: (p, m) => {
          sent.push(m);
          h.message(p, m);
        },
      });
    const s = mk({}, { transports: [link.a] });
    const t = mk({}, { identity: { peerId: 'S#t' }, transports: [link.b] });
    s.peer.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: RUCD,
    });
    s.nodes.create({ id: 'a' });
    s.nodes.create({ id: 'x' }, { parent: at('a') });
    void t.peer.subscribe({ types: ['node'] });
    await link.flush();
    s.nodes.set('x', 'copy', { of: s.nodes.get('a') });
    s.nodes.set('x', '', s.nodes.get('x')!);
    await link.flush();
    expect(sent.some((m) => JSON.stringify(m).includes('copy'))).toBe(true);
    expect(sent.some(inside)).toBe(false);
    expect(sent.some((m) => String(encode(m)).includes('mesh.parent'))).toBe(
      false
    );
    expect(t.nodes.get('x')).toEqual(s.nodes.get('x'));
    expect(parentOf(t.nodes.get('x'))).toEqual(at('a'));
    expect(t.nodes.get('x')).not.toBe(s.nodes.get('x'));
  });
});

describe('the helpers', () => {
  it('a spread keeps it, JSON does not see it, other objects have none', () => {
    const doc = { id: 'x', name: 'n' };
    const placed = withParent(doc, at('a'));
    expect(parentOf({ ...placed, name: 'm' })).toEqual(at('a'));
    expect(JSON.stringify(placed)).toBe(JSON.stringify(doc));
    expect(Object.keys(placed)).toEqual(['id', 'name']);
    expect(parentOf(JSON.parse(JSON.stringify(placed)))).toBeUndefined();
    expect(parentOf(structuredClone(placed))).toBeUndefined();
    expect(parentOf(doc)).toBeUndefined();
    expect(parentOf(undefined)).toBeUndefined();
    expect(parentOf(null)).toBeUndefined();
    expect(parentOf(withParent(doc, null))).toBeNull();
  });

  it('a field named __proto__ stays a field', () => {
    const { nodes } = mk();
    nodes.create(JSON.parse('{"id":"p","__proto__":{"evil":1}}'));
    const p = nodes.get('p')!;
    expect(Object.getPrototypeOf(p)).toBe(Object.prototype);
    expect(p.evil).toBeUndefined();
    expect(Object.hasOwn(p, '__proto__')).toBe(true);
  });
});
