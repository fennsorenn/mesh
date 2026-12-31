/**
 * Models that extend each other (0.4 decision 8): one collection per model
 * class, a base's showing its own documents and those of the models that
 * extend it. A document's type is the class it was created as; there is one
 * replica entry, and a write through any collection that shows it happens
 * once.
 */
import { describe, expect, it, onTestFinished } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeerConfig } from '../src/peer.js';
import type { Collection, LoadRequest } from '../src/collection.js';
import {
  field,
  model,
  modelOf,
  type ModelClass,
  type ModelFields,
} from '../src/model.js';
import type { AppliedChange } from '../src/replica.js';
import type { MeshMessage } from '../src/wire.js';
import { declare, pretending } from './declare.js';
import { atHome, home, READ, RUCD } from './grantShapes.js';

const parents = ['home', 'thing', 'box', 'crate', 'lamp'];

/** A base that has documents of its own. */
@model('thing', { parents })
class Thing {
  @field('uuid') id!: string;
  @field('string') name!: string;

  static validate(d: ModelFields<Thing>) {
    if (!d.name) throw new Error('nameless');
    return d;
  }
}

@model('box')
class Box extends Thing {
  @field('number') size?: number;
}

/** Two levels down. */
@model('crate')
class Crate extends Box {
  @field('boolean') nailed?: boolean;
}

@model('lamp')
class Lamp extends Thing {
  @field('number') power?: number;

  static validate(d: ModelFields<Lamp>) {
    super.validate(d);
    if ((d.power ?? 0) > 100) throw new Error('too bright');
    return d;
  }
}

const ALL = [Thing, Box, Crate, Lamp];
const TYPES = ['thing', 'box', 'crate', 'lamp'];
const ids = (l: { id: string }[]) => l.map((d) => d.id);

function solo(cfg: Partial<MeshPeerConfig> = {}) {
  const p = createMeshPeer({ identity: { peerId: 'S' }, models: ALL, ...cfg });
  onTestFinished(() => p.close());
  return {
    p,
    get things() {
      return p.collection(Thing);
    },
    get boxes() {
      return p.collection(Box);
    },
    get crates() {
      return p.collection(Crate);
    },
    get lamps() {
      return p.collection(Lamp);
    },
  };
}

/** One of each type, all under the home. */
function filled(cfg?: Partial<MeshPeerConfig>) {
  const x = solo(cfg);
  x.lamps.create({ id: 'l', name: 'l', power: 40 });
  x.things.create({ id: 't', name: 't' });
  x.crates.create({ id: 'c', name: 'c', size: 3, nailed: true });
  x.boxes.create({ id: 'b', name: 'b', size: 2 });
  return x;
}

describe('declaring', () => {
  it('a type inherits fields and options, and names what it extends', () => {
    const { rtype, decl } = modelOf(Crate);
    expect(rtype).toBe('crate');
    expect(decl.base).toBe('box');
    expect(modelOf(Thing).decl.base).toBeUndefined();
    expect(decl.parents).toEqual(parents);
    expect(decl.fields!.map((f) => f.name)).toEqual([
      'id',
      'name',
      'size',
      'nailed',
    ]);
    expect(modelOf(Box).decl.fields).toHaveLength(3);
  });

  it('a base is declared with what extends it, listed or not', () => {
    const { p } = solo({ models: [Crate] });
    expect(p.collection(Thing).rtype).toBe('thing');
    expect(p.collection(Box).rtype).toBe('box');
    expect(() => p.collection(Lamp)).toThrow(/not declared/);
  });

  it('refuses a base that is not the one listed', () => {
    @model('thing')
    class Impostor {}
    expect(() => solo({ models: [Impostor, Box] })).toThrow(
      /'box' extends another 'thing'/
    );
  });
});

describe('reading a base class’s collection', () => {
  it('shows its own documents and those of every class below it', () => {
    const { things, boxes, crates, lamps } = filled();
    expect(ids(things.all()).sort()).toEqual(['b', 'c', 'l', 't']);
    expect(ids(boxes.all()).sort()).toEqual(['b', 'c']);
    expect(ids(crates.all())).toEqual(['c']);
    expect(ids(lamps.all())).toEqual(['l']);
    expect(things.get('c')).toEqual({
      id: 'c',
      name: 'c',
      size: 3,
      nailed: true,
    });
    // The same document, not a copy.
    expect(things.get('c')).toBe(crates.get('c'));
    expect(lamps.get('c')).toBeUndefined();
    expect(boxes.get('t')).toBeUndefined();
  });

  it('children and subtree keep the order across types', () => {
    const { p, things, boxes, crates } = filled();
    expect(ids(things.children('S'))).toEqual(['l', 't', 'c', 'b']);
    things.move('b', { before: 'l' });
    expect(ids(things.children('S'))).toEqual(['b', 'l', 't', 'c']);
    expect(ids(boxes.children('S'))).toEqual(['b', 'c']);
    crates.move('c', { parent: { rtype: 'thing', id: 't' } });
    expect(ids(things.subtree('t'))).toEqual(['t', 'c']);
    expect(ids(boxes.subtree('t'))).toEqual(['c']);
    // The type a document was created as is the tree's to say.
    expect(p.tree.children('t')).toEqual([{ rtype: 'crate', id: 'c' }]);
  });

  it('hands out instances of each document’s own class', () => {
    const { things } = filled({ instances: true });
    expect(things.get('c')).toBeInstanceOf(Crate);
    expect(things.get('l')).toBeInstanceOf(Lamp);
    expect(things.get('t')).not.toBeInstanceOf(Box);
  });
});

describe('writing through a base class’s collection', () => {
  it('goes to the document’s own type, once', async () => {
    const x = filled();
    const saved: string[] = [];
    const seen: string[] = [];
    for (const [n, c] of Object.entries({
      things: x.things,
      boxes: x.boxes,
      crates: x.crates,
      lamps: x.lamps,
    }) as [string, Collection<any>][]) {
      c.onCommitted((ch) => saved.push(`${n}:${ch.rtype}:${ch.op}`));
      c.observe('c', (ch) => seen.push(`${n}:${ch.rtype}:${ch.doc?.name}`));
    }
    x.things.update('c', { name: 'one' });
    expect(saved).toEqual([
      'crates:crate:patch',
      'boxes:crate:patch',
      'things:crate:patch',
    ]);
    expect(seen).toEqual([
      'crates:crate:one',
      'boxes:crate:one',
      'things:crate:one',
    ]);
    expect(x.crates.get('c')?.name).toBe('one');
    // One step on the undo stack.
    x.p.undo();
    expect(x.things.get('c')?.name).toBe('c');
    x.p.redo();
    expect(x.crates.get('c')?.name).toBe('one');

    x.boxes.set('c', 'size', 9);
    expect(x.crates.get('c')?.size).toBe(9);
    x.things.set('c', '', { id: 'c', name: 'whole' });
    expect(x.crates.get('c')).toEqual({ id: 'c', name: 'whole' });
    x.things.set('c', 'name', 'seen', { channel: 'preview' });
    expect(x.crates.get('c')?.name).toBe('seen');
    x.things.remove('c');
    expect(x.crates.get('c')).toBeUndefined();
    expect(x.crates.replica.isTombstoned('c')).toBe(true);
    expect(x.things.replica.isTombstoned('c')).toBe(false);
    x.p.undo();
    expect(x.p.tree.subtree('c')).toEqual([{ rtype: 'crate', id: 'c' }]);
  });

  it('is checked by the document’s own class', async () => {
    const { things } = filled();
    // Fine for a Thing; not for the Lamp it is.
    expect(await things.set('l', 'power', 200).ack).toMatchObject({
      status: 'rejected',
      reason: 'too bright',
    });
    expect((await things.set('t', 'power', 200).ack).status).toBe('acked');
  });

  it('create makes its own type; an instance, that of its class', async () => {
    const { p, things, boxes, lamps } = solo();
    things.create({ id: 't', name: 't' });
    const crate = Object.assign(new Crate(), { id: 'c', name: 'c' });
    things.create(crate);
    expect(p.tree.children('S')).toEqual([
      { rtype: 'thing', id: 't' },
      { rtype: 'crate', id: 'c' },
    ]);
    // A peer's own subclass of a type changes nothing about it.
    class LocalLamp extends Lamp {}
    things.create(Object.assign(new LocalLamp(), { id: 'l', name: 'l' }));
    expect(ids(lamps.all())).toEqual(['l']);
    const lamp = Object.assign(new Lamp(), { id: 'l2', name: 'l2' });
    expect(() => boxes.create(lamp)).toThrow("box: a 'lamp' does not go here");
  });

  it('a document doesn’t change its type: its id stays taken', async () => {
    const { things } = filled();
    const again = await things.create({ id: 'c', name: 'as a thing' }).ack;
    expect(again).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^id-in-use/),
    });
  });

  it('follows ids that were removed and used again as another type', () => {
    const { things, boxes, lamps } = filled();
    things.remove('b');
    lamps.create({ id: 'b', name: 'now a lamp' });
    expect(things.get('b')?.name).toBe('now a lamp');
    expect(boxes.get('b')).toBeUndefined();
    things.update('b', { name: 'still' });
    expect(lamps.get('b')?.name).toBe('still');
  });

  it('observers of a subtree hear of documents moving in and out', () => {
    const { things, crates } = filled();
    const seen: string[] = [];
    things.observe({ subtree: 't' }, (c: AppliedChange<any>) =>
      seen.push(`${c.op}:${c.rtype}:${c.id}`)
    );
    crates.move('c', { parent: { rtype: 'thing', id: 't' } });
    things.remove('t');
    expect(seen).toEqual(['move:crate:c', 'remove:crate:c', 'remove:thing:t']);
  });
});

describe('abstract models', () => {
  @model('shape', { abstract: true, parents: ['home', 'round'] })
  abstract class Shape {
    @field('uuid') id!: string;
  }
  @model('round')
  class Round extends Shape {
    @field('number') r?: number;
  }

  it('have a collection, but no documents of their own', async () => {
    const { p } = solo({ models: [Shape, Round] });
    const shapes = p.collection(Shape);
    expect(await shapes.create({ id: 's' }).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^abstract/),
    });
    // What extends one is not abstract itself.
    p.collection(Round).create({ id: 'r', r: 1 });
    expect(ids(shapes.all())).toEqual(['r']);
    shapes.move('r', { at: 'start' });
    shapes.remove('r');
    expect(shapes.all()).toEqual([]);
  });

  it('are refused by the home too', async () => {
    // A tab that has it concrete, and hides that.
    const lb = createLoopbackPair('S', 'S#t');
    const mine = declare({ shape: { parents: ['home'] } });
    const { p } = solo({ models: [Shape], transports: [lb.a] });
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      models: mine,
      transports: [pretending(lb.b, mine, [Shape])],
    });
    onTestFinished(() => t.close());
    p.grants.grant(atHome('S', 'S', ['shape'], RUCD));
    for (let i = 0; i < 4; i++) await lb.flush();
    const h = t.collection('shape').create({ id: 'x' }, { parent: home('S') });
    for (let i = 0; i < 4; i++) await lb.flush();
    expect(await h.ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^abstract/),
    });
    expect(p.collection(Shape).all()).toEqual([]);
  });
});

describe('across a link', () => {
  async function linked(types: string[], rights = RUCD) {
    const lb = createLoopbackPair('S', 'S#t');
    const seen: MeshMessage[] = [];
    const s = filled({ transports: [lb.a] });
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      models: ALL,
      transports: [
        {
          start: (h) =>
            lb.b.start({
              ...h,
              peerConnected: (id, link) =>
                h.peerConnected(id, {
                  ...link,
                  send: (m) => (seen.push(m), link.send(m)),
                }),
            }),
          stop: () => lb.b.stop(),
        },
      ],
    });
    onTestFinished(() => t.close());
    s.p.grants.grant(atHome('S', 'S', types, rights));
    const flush = async () => {
      for (let i = 0; i < 6; i++) await lb.flush();
    };
    await flush();
    void t.subscribe({ types });
    await flush();
    return { s, t, flush, seen };
  }

  it('a write through the base goes out once, as the document’s type', async () => {
    const { s, t, flush, seen } = await linked(TYPES);
    const things = t.collection(Thing);
    expect(ids(things.children('S'))).toEqual(['l', 't', 'c', 'b']);
    seen.length = 0;
    const h = things.update('c', { name: 'from the tab' });
    await flush();
    expect((await h.ack).status).toBe('acked');
    expect(seen.filter((m) => m.t === 'op' || m.t === 'tx')).toMatchObject([
      { t: 'op', rtype: 'crate', id: 'c', op: 'patch' },
    ]);
    expect(s.crates.get('c')?.name).toBe('from the tab');
  });

  it('types in subscriptions and grants stay exact: a base covers only its own', async () => {
    const { t } = await linked(['thing'], READ);
    expect(ids(t.collection(Thing).all())).toEqual(['t']);
  });
});

describe('on a peer that loads (lazy.ts)', () => {
  // Boxes are load boundaries; things are always in memory.
  @model('item', { parents: ['home'] })
  class Item {
    @field('uuid') id!: string;
    @field('string') name!: string;
  }
  @model('chest', { lazy: true })
  class Chest extends Item {}
  @model('bag', { lazy: true })
  class Bag extends Item {}

  function stored(rows: Record<string, 'chest' | 'bag'>, fail = false) {
    const asked: string[] = [];
    const { p } = solo({
      models: [Item, Chest, Bag] as ModelClass[],
      loader: {
        async load(req: LoadRequest) {
          asked.push(`${req.rtype}:${req.id}`);
          await Promise.resolve();
          if (fail) throw new Error('disk');
          if (rows[req.id] !== req.rtype) return null;
          p.collection(req.rtype).put(
            { id: req.id, name: req.id },
            { v: { t: 1, c: 0, n: 'S' }, place: { parent: home('S'), order: 'a' } }
          );
        },
      },
    });
    return { p, asked, items: p.collection(Item) };
  }

  it('load finds a document whatever its type, and remembers what is absent', async () => {
    const { items, asked, p } = stored({ x: 'bag' });
    expect((await items.load('x'))?.name).toBe('x');
    expect(p.tree.subtree('x')).toEqual([{ rtype: 'bag', id: 'x' }]);
    expect(await items.load('none')).toBeUndefined();
    asked.length = 0;
    expect(await items.load('none')).toBeUndefined();
    expect(asked).toEqual([]);
  });

  it('get starts loading it, and observers hear', async () => {
    const { items } = stored({ x: 'bag' });
    const seen: string[] = [];
    items.observe('x', (c) => seen.push(c.rtype));
    expect(items.get('x')).toBeUndefined();
    expect(items.isLoading('x')).toBe(true);
    await expect.poll(() => items.get('x')?.name).toBe('x');
    expect(seen).toEqual(['bag']);
    expect(items.isLoading('x')).toBe(false);
  });

  it('a read of the right type is not answered by a load as another', async () => {
    const { items, p } = stored({ x: 'bag' });
    const [viaBase, own] = await Promise.all([
      items.load('x'),
      p.collection(Bag).load('x'),
    ]);
    expect(viaBase?.name).toBe('x');
    expect(own?.name).toBe('x');
  });

  it('a write waits for it; in a batch, which can’t, it is refused', async () => {
    const { items, p } = stored({ x: 'bag', y: 'bag' });
    expect((await items.update('x', { name: 'new' }).ack).status).toBe('acked');
    expect(p.collection(Bag).get('x')?.name).toBe('new');
    const h = p.batch(() => items.update('y', { name: 'new' }));
    expect(await h.ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^incomplete/),
    });
  });

  it('a write is refused when loading fails', async () => {
    const { items } = stored({ x: 'bag' }, true);
    expect(await items.update('x', { name: 'new' }).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^load-failed/),
    });
  });
});
