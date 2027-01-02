/**
 * Channels as layers of a document (channels.ts): what lies on top, what
 * clears it, what goes with its writer, what is never sent, and who may write
 * or see which layer.
 *
 * Topology: server S with tabs S#a and S#b, and server H, whose tree S and its
 * tabs may write.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { defineChannel, type ChannelRef } from '../src/channels.js';
import type { Collection } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { model } from '../src/model.js';
import { path, REMOVE } from '../src/paths.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { AppliedChange } from '../src/replica.js';
import type { Rights } from '../src/sync.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage, OpEnvelope } from '../src/wire.js';
import { declare, colOf, type Decls } from './declare.js';
import { home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}
const ALL = ['committed', 'runtime', 'local', 'preview'];
const parents = ['home', 'node'];
const NODE: Decls = { node: { parents, channels: ALL } };
const under = (id: string) => ({ parent: { rtype: 'node', id } });

const open: { close(): void }[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
});

/** Every message a side sends, and whether it may get lost. */
interface Sent {
  from: string;
  to: string;
  msg: MeshMessage;
  lossy: boolean;
}

/** What gets lost: values that may, or answers. */
interface Lose {
  on: boolean;
  acks?: boolean;
}

function spied(
  t: MeshTransport,
  from: string,
  sent: Sent[],
  lose: Lose
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        peerConnected: (to, link) =>
          h.peerConnected(to, {
            ...link,
            send: (msg) => {
              sent.push({ from, to, msg, lossy: false });
              if (!lose.acks || msg.t !== 'ack') link.send(msg);
            },
            sendLossy: (msg) => {
              sent.push({ from, to, msg, lossy: true });
              if (!lose.on) link.send(msg);
            },
          }),
      }),
    stop: () => t.stop(),
  };
}

interface Side {
  peer: MeshPeer;
  nodes: Collection<Doc>;
}

async function world(
  opts: {
    types?: Decls;
    tabs?: Rights;
    onH?: Rights;
    subscribe?: boolean;
    now?: () => number;
  } = {}
) {
  const types = opts.types ?? NODE;
  const names = Object.keys(types);
  const sent: Sent[] = [];
  const lose: Lose = { on: false };
  const links: Record<string, LoopbackPair> = {};
  const make = (id: string): Side => {
    const peer = createMeshPeer({
      identity: { peerId: id },
      models: declare(types),
      ackTimeoutMs: 300,
      now: opts.now,
    });
    open.push(peer);
    return { peer, nodes: colOf<Doc>(peer, names[0]) };
  };
  const join = (x: string, y: string, [px, py]: [MeshPeer, MeshPeer]) => {
    const l = (links[`${x}-${y}`] = createLoopbackPair(x, y));
    px.addTransport(spied(l.a, x, sent, lose));
    py.addTransport(spied(l.b, y, sent, lose));
  };
  const flush = async () => {
    for (let i = 0; i < 12; i++)
      for (const l of Object.values(links)) await l.flush();
  };
  const [h, s, a, b] = ['H', 'S', 'S#a', 'S#b'].map(make);
  const root = (id: string) => home(id);
  h.peer.grants.grant({
    grantee: 'S',
    root: root('H'),
    types: names,
    rights: opts.onH ?? RUCD,
  });
  s.peer.grants.grant({
    grantee: 'S',
    root: root('S'),
    types: names,
    rights: opts.tabs ?? RUCD,
  });
  join('H', 'S', [h.peer, s.peer]);
  join('S', 'S#a', [s.peer, a.peer]);
  join('S', 'S#b', [s.peer, b.peer]);
  if (opts.subscribe !== false)
    for (const p of [s, a, b]) void p.peer.subscribe({ types: names });
  await flush();
  return { h, s, a, b, all: [h, s, a, b], links, flush, sent, lose };
}

/** What each peer reads. */
const read = (sides: Side[], id: string, p = 'x') =>
  sides.map((x) => x.nodes.effective(id, p));
const held = (sides: Side[], id: string) =>
  sides.map((x) => x.nodes.get(id) !== undefined);

/** One peer of its own. */
function solo(types: Decls = NODE, now?: () => number) {
  const peer = createMeshPeer({
    identity: { peerId: 'S' },
    models: declare(types),
    now,
  });
  open.push(peer);
  return { peer, nodes: colOf<Doc>(peer, Object.keys(types)[0]) };
}

describe('layers: what a reader sees (decision 17)', () => {
  it('the topmost value wins, field by field, whoever wrote it when', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1, y: 1, pos: { a: 1, b: 1 } });
    await w.flush();
    w.a.nodes.set('n', 'x', 3, { channel: 'preview' });
    w.b.nodes.set('n', 'x', 2, { channel: 'runtime' });
    w.b.nodes.update('n', { pos: { a: 2 } }, { channel: 'runtime' });
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b]) {
      expect(nodes.get('n')).toEqual({ id: 'n', x: 3, y: 1, pos: { a: 2, b: 1 } });
      expect(nodes.layers('n', 'x').map((l) => [l.channel, l.value, l.v?.n])).toEqual([
        ['preview', 3, 'S#a'],
        ['runtime', 2, 'S#b'],
        ['committed', 1, 'S'],
      ]);
      expect(nodes.effective('n', 'x')).toBe(3);
      expect(nodes.saved('n', 'x')).toBe(1);
      expect(nodes.isLive('n', 'x')).toBe(true);
      expect(nodes.isLive('n', 'y')).toBe(false);
      expect(nodes.isLive('n')).toBe(true);
    }
  });

  it('a resolver sees all of them', () => {
    const { nodes } = solo();
    nodes.create({ id: 'n', x: 1 });
    nodes.set('n', 'x', 10, { channel: 'runtime' });
    nodes.set('n', 'x', 100, { channel: 'preview' });
    expect(
      nodes.resolve<number, number>('n', 'x', (l) =>
        l.reduce((sum, e) => sum + e.value, 0)
      )
    ).toBe(111);
  });

  it('a read can leave out the layers above a channel', () => {
    const { nodes } = solo({
      node: { parents, channels: ['committed', 'preview', 'runtime'] },
    });
    nodes.create({ id: 'n', x: 1, y: 1 });
    nodes.create({ id: 'm' }, under('n'));
    const edit = { upTo: 'preview' };
    nodes.set('n', 'x', 10, { channel: 'runtime' });
    const plain = nodes.get('n', edit);
    expect(plain).toEqual({ id: 'n', x: 1, y: 1 });
    // The same object while only the layers above change.
    nodes.set('n', 'x', 11, { channel: 'runtime' });
    expect(nodes.get('n', edit)).toBe(plain);
    nodes.set('n', 'y', 2, { channel: 'preview' });
    expect(nodes.get('n', edit)).toEqual({ id: 'n', x: 1, y: 2 });
    expect(nodes.get('n')).toEqual({ id: 'n', x: 11, y: 2 });
    nodes.set('n', 'y', 3, { channel: 'preview' });
    expect(nodes.get('n', edit)?.y).toBe(3);
    nodes.set('m', 'x', 5, { channel: 'runtime' });
    expect(nodes.all(edit).map((d) => d.x)).toEqual([1, undefined]);
    expect(nodes.children('n', edit)).toEqual([{ id: 'm' }]);
    expect(nodes.subtree('n', edit).map((d) => d.x)).toEqual([1, undefined]);
    nodes.set('n', 'y', 4);
    expect(nodes.get('n', edit)).toEqual({ id: 'n', x: 1, y: 4 });
    expect(nodes.get('gone', edit)).toBeUndefined();
    expect(() => nodes.get('n', { upTo: 'local' })).toThrow(/no channel/);
  });

  it('observers hear of a layer, persistence does not', async () => {
    const w = await world();
    const saved: AppliedChange<Doc>[] = [];
    const seen: AppliedChange<Doc>[] = [];
    w.s.nodes.onCommitted((c) => saved.push(c));
    w.b.nodes.observe('n', (c) => seen.push(c));
    w.s.nodes.create({ id: 'n', x: 1 });
    w.s.nodes.create({ id: 'r', x: 1 }, { channel: 'runtime' });
    await w.flush();
    w.a.nodes.set('n', 'x', 2, { channel: 'runtime' });
    await w.flush();
    expect(saved.map((c) => c.id)).toEqual(['n']);
    expect(seen.map((c) => c.op)).toEqual(['upsert', 'layer']);
    expect(seen[1]).toMatchObject({
      channel: 'runtime',
      origin: 'S#a',
      paths: ['x'],
      doc: { x: 2 },
    });
    // What a tap stores never has a layer in it.
    w.a.nodes.set('n', 'y', 5);
    await w.flush();
    expect(saved.at(-1)?.doc).toEqual({ id: 'n', x: 1, y: 5 });
  });

  it('a subscriber gets the layers with the documents', async () => {
    const w = await world({ subscribe: false });
    w.s.nodes.create({ id: 'n', x: 1 });
    w.s.nodes.set('n', 'x', 2, { channel: 'runtime' });
    w.s.nodes.set('n', 'x', 3, { channel: 'preview' });
    void w.a.peer.subscribe({ types: ['node'] });
    void w.b.peer.subscribe({ types: ['node'], channels: ['runtime'] });
    await w.flush();
    expect(w.a.nodes.layers('n', 'x').map((l) => l.value)).toEqual([3, 2, 1]);
    // Selecting channels leaves out other layers, never documents.
    expect(w.b.nodes.layers('n', 'x').map((l) => l.value)).toEqual([2, 1]);
    w.s.nodes.create({ id: 'p', x: 1 }, { channel: 'preview' });
    await w.flush();
    expect(w.b.nodes.get('p')).toEqual({ id: 'p', x: 1 });
  });

  it('a layer on a document that is not there is refused', async () => {
    const { nodes } = solo();
    for (const channel of ['runtime', 'preview', 'local'])
      expect(await nodes.set('no', 'x', 1, { channel }).ack).toMatchObject({
        status: 'rejected',
        reason: expect.stringMatching(/^not-found/),
      });
    expect(nodes.get('no')).toBeUndefined();
  });
});

describe('layers: declaring channels (decision 18)', () => {
  const top = defineChannel('top', { type: 'runtime', priority: 5 });
  const clip = defineChannel('clip', { type: 'local' });

  it('lie in the order the model lists them, unless a priority says otherwise', () => {
    const { nodes } = solo({
      node: { channels: ['committed', top, clip, 'runtime'] },
    });
    nodes.create({ id: 'n', x: 0 });
    nodes.set('n', 'x', 1, { channel: 'runtime' });
    nodes.set('n', 'x', 2, { channel: clip });
    nodes.set('n', 'x', 3, { channel: top });
    expect(nodes.layers('n', 'x').map((l) => l.channel)).toEqual([
      'top',
      'runtime',
      'clip',
      'committed',
    ]);
  });

  it('refuses a declaration that makes no sense', () => {
    const bad = (channels: ChannelRef[]) => () => solo({ node: { channels } });
    expect(bad(['nope'])).toThrow(/unknown channel 'nope'/);
    expect(bad(['runtime', 'committed'])).toThrow(/persisted channel.*lowest/);
    const two = defineChannel('store2', { type: 'committed' });
    expect(bad(['committed', two])).toThrow(/at most one persisted/);
    const other = defineChannel('top', { type: 'preview' });
    expect(() =>
      solo({ a: { channels: [top] }, b: { channels: [other] } })
    ).toThrow(/'top' is declared twice/);
    expect(() => defineChannel('preview', { type: 'local' })).toThrow(/built in/);
    expect(() =>
      defineChannel('x', { type: 'committed', endsWithWriter: true })
    ).toThrow(/persisted/);
  });

  it('an extending type keeps the inherited channels in their order', () => {
    @model('base', { channels: ['committed', 'runtime', 'preview'] })
    class Base {}
    @model('more', { channels: ['committed', clip, 'runtime', 'preview', top] })
    class More extends Base {}
    @model('same')
    class Same extends Base {}
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: [Base, More, Same],
    });
    open.push(p);
    expect(p.collection('same').order.names).toEqual([
      'committed',
      'runtime',
      'preview',
    ]);
    expect(p.collection('more').order.names).toHaveLength(5);
    const extend = (channels: ChannelRef[]) => () => {
      @model('bad', { channels })
      class Bad extends Base {}
      return Bad;
    };
    expect(extend(['committed', 'preview', 'runtime'])).toThrow(/in that order/);
    expect(extend(['committed', 'preview'])).toThrow(/list them all/);
  });
});

describe('layers: a base channel per document', () => {
  it('a document lives on the channel it was created on, and is written there', async () => {
    const w = await world();
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: 'runtime' });
    w.a.nodes.create({ id: 'below', x: 1 }, { channel: 'runtime', ...under('v') });
    await w.flush();
    w.b.nodes.set('v', 'x', 2);
    w.b.nodes.move('below', { parent: home('S#a') });
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b]) {
      expect(nodes.baseOf('v')).toBe('runtime');
      expect(nodes.get('v')).toEqual({ id: 'v', x: 2 });
      expect(nodes.saved('v')).toBeUndefined();
    }
    expect(w.b.peer.undoStatus().canUndo).toBe(false);
    w.b.nodes.remove('v');
    await w.flush();
    expect(held([w.s, w.a, w.b], 'v')).toEqual([false, false, false]);
    expect(held([w.s, w.a, w.b], 'below')).toEqual([true, true, true]);
  });

  it('saving makes the persisted channel its base: same id, layers above stay', async () => {
    const w = await world();
    const saved: AppliedChange<Doc>[] = [];
    w.h.nodes.onCommitted((c) => saved.push(c));
    w.a.nodes.create(
      { id: 'v', x: 1 },
      { channel: 'runtime', parent: home('H') }
    );
    w.a.nodes.set('v', 'y', 9, { channel: 'preview' });
    await w.flush();
    expect(saved).toEqual([]);
    expect((await settle(w, w.a.nodes.save('v'))).status).toBe('acked');
    for (const { nodes } of w.all) {
      expect(nodes.baseOf('v')).toBe('committed');
      expect(nodes.saved('v')).toEqual({ id: 'v', x: 1 });
    }
    expect(saved.map((c) => [c.op, c.doc])).toEqual([
      ['upsert', { id: 'v', x: 1 }],
    ]);
    // The old base is a layer from now on.
    w.b.nodes.set('v', 'x', 2, { channel: 'runtime' });
    await w.flush();
    expect(read(w.all, 'v')).toEqual([2, 2, 2, 2]);
    expect(w.h.nodes.saved('v', 'x')).toBe(1);
  });

  it('what the old base got after the save lies on top of it', async () => {
    let now = Date.now();
    const w = await world({ now: () => now });
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: 'runtime' });
    await w.flush();
    // Tab b saves while tab a, who doesn't know yet, goes on writing.
    w.b.nodes.save('v');
    now += 3;
    w.a.nodes.set('v', 'x', 2);
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b])
      expect(nodes.layers('v', 'x').map((l) => [l.channel, l.value])).toEqual([
        ['runtime', 2],
        ['committed', 1],
      ]);
  });

  it('committing a field saves the whole document', async () => {
    const w = await world();
    w.a.nodes.create({ id: 'v', x: 1, y: 1 }, { channel: 'preview' });
    await w.flush();
    w.a.nodes.set('v', 'x', 2, { channel: 'committed' });
    await w.flush();
    expect(w.s.nodes.saved('v')).toEqual({ id: 'v', x: 2, y: 1 });
  });

  it('saving needs the right to create', async () => {
    const w = await world({ tabs: { read: true, update: true } });
    w.s.nodes.create({ id: 'v', x: 1 }, { channel: 'runtime' });
    await w.flush();
    const out = await settle(w, w.a.nodes.save('v'));
    expect(out).toMatchObject({ status: 'rejected', reason: 'denied' });
    for (const { nodes } of [w.s, w.a, w.b]) {
      expect(nodes.baseOf('v')).toBe('runtime');
      expect(nodes.get('v')).toEqual({ id: 'v', x: 1 });
    }
  });

  it('a preview of a whole document becomes the saved one, or goes', async () => {
    const w = await world();
    for (const id of ['kept', 'left'])
      w.a.nodes.create({ id, x: 1 }, { channel: 'preview' });
    await w.flush();
    expect(held([w.s, w.b], 'left')).toEqual([true, true]);
    w.a.nodes.create({ id: 'kept', x: 2 });
    w.a.nodes.cancelPreview('left');
    await w.flush();
    expect(held([w.s, w.a, w.b], 'left')).toEqual([false, false, false]);
    expect(w.s.nodes.saved('kept')).toEqual({ id: 'kept', x: 2 });
  });
});

describe('layers: undoing a save (decision 50)', () => {
  /** Tab a creates 'v' in H's tree, on `channel`; `who` saves it. */
  async function savedBy(who: 'a' | 'b', channel = 'runtime') {
    const w = await world();
    const stored: string[] = [];
    w.h.nodes.onCommitted((c) =>
      stored.push(c.dropped ? 'dropped' : c.op)
    );
    w.a.nodes.create(
      { id: 'v', x: 1, y: 1 },
      { channel, parent: home('H') }
    );
    await w.flush();
    w[who].nodes.set('v', 'x', 2, { channel: 'committed' });
    await w.flush();
    expect(w.all.map((p) => p.nodes.baseOf('v'))).toEqual(
      Array(4).fill('committed')
    );
    return { ...w, stored };
  }
  const bases = (w: { all: Side[] }) => w.all.map((p) => p.nodes.baseOf('v'));

  it.each(['a', 'b'] as const)(
    'it is unsaved again, as it was (saved by %s)',
    async (who) => {
      const w = await savedBy(who);
      w[who].peer.undo();
      await w.flush();
      expect(bases(w)).toEqual(Array(4).fill('runtime'));
      for (const p of w.all) expect(p.nodes.get('v')).toEqual({ id: 'v', x: 1, y: 1 });
      expect(w.stored).toEqual(['upsert', 'dropped']);
      // It is its creator's again: everyone takes its writes, and it goes with
      // its link.
      w.a.nodes.set('v', 'y', 5);
      await w.flush();
      expect(read(w.all, 'v', 'y')).toEqual([5, 5, 5, 5]);
      w[who].peer.redo();
      await w.flush();
      expect(bases(w)).toEqual(Array(4).fill('committed'));
      for (const p of w.all) expect(p.nodes.get('v')).toEqual({ id: 'v', x: 2, y: 5 });
      w[who].peer.undo();
      await w.flush();
      expect(bases(w)).toEqual(Array(4).fill('runtime'));
      w.links['S-S#a'].disconnect();
      await w.flush();
      expect(held(w.all, 'v')).toEqual([false, false, true, false]);
      w.links['S-S#a'].connect();
      await w.flush();
      expect(held(w.all, 'v')).toEqual([true, true, true, true]);
    }
  );

  it.each(['a', 'b'] as const)(
    'one that was a preview is removed (saved by %s)',
    async (who) => {
      const w = await savedBy(who, 'preview');
      w[who].peer.undo();
      await w.flush();
      expect(held(w.all, 'v')).toEqual([false, false, false, false]);
      expect(w.stored).toEqual(['upsert', 'remove']);
      w[who].peer.redo();
      await w.flush();
      expect(bases(w)).toEqual(Array(4).fill('committed'));
      for (const p of w.all) expect(p.nodes.get('v')).toEqual({ id: 'v', x: 2, y: 1 });
    }
  );

  it('what was put on it since stays, and so do unsaved documents below', async () => {
    const w = await savedBy('b');
    w.b.nodes.set('v', 'z', 7, { channel: 'preview' });
    w.a.nodes.create({ id: 'c' }, { channel: 'runtime', ...under('v') });
    await w.flush();
    w.b.peer.undo();
    await w.flush();
    expect(read(w.all, 'v', 'z')).toEqual([7, 7, 7, 7]);
    expect(w.h.nodes.replica.raw('v')).toEqual({ id: 'v', x: 1, y: 1 });
    expect(held(w.all, 'c')).toEqual([true, true, true, true]);
  });

  it('with its creator gone, it is removed', async () => {
    const w = await savedBy('b');
    w.links['S-S#a'].disconnect();
    await w.flush();
    expect(held([w.h, w.s, w.b], 'v')).toEqual([true, true, true]);
    w.b.peer.undo();
    await w.flush();
    expect(held([w.h, w.s, w.b], 'v')).toEqual([false, false, false]);
    w.links['S-S#a'].connect();
    await w.flush();
    expect(held(w.all, 'v')).toEqual([false, false, false, false]);
    w.b.peer.redo();
    await w.flush();
    expect(bases(w)).toEqual(Array(4).fill('committed'));
  });

  it('its creator undoing it is there, whatever happened to its link', async () => {
    const w = await savedBy('a');
    w.links['S-S#a'].disconnect();
    await w.flush();
    w.links['S-S#a'].connect();
    await w.flush();
    w.a.peer.undo();
    await w.flush();
    expect(bases(w)).toEqual(Array(4).fill('runtime'));
  });

  it('on a channel that outlives its creator, it stays', async () => {
    const stays = defineChannel('stays', { type: 'runtime', endsWithWriter: false });
    const w = await world({
      types: { node: { parents, channels: ['committed', stays] } },
    });
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: stays, parent: home('H') });
    await w.flush();
    w.b.nodes.save('v');
    await w.flush();
    w.links['S-S#a'].disconnect();
    await w.flush();
    w.b.peer.undo();
    await w.flush();
    expect(w.h.nodes.baseOf('v')).toBe('stays');
    expect(held([w.h, w.s, w.b], 'v')).toEqual([true, true, true]);
  });

  it('one that only this peer had is only this peer’s again', async () => {
    const w = await world();
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: 'local', parent: home('S') });
    w.a.nodes.save('v');
    await w.flush();
    expect(held([w.s, w.a, w.b], 'v')).toEqual([true, true, true]);
    w.a.peer.undo();
    await w.flush();
    expect(held([w.s, w.a, w.b], 'v')).toEqual([false, true, false]);
    expect(w.a.nodes.baseOf('v')).toBe('local');
  });

  it('a home that can’t store that refuses, and it stays saved', async () => {
    const w = await savedBy('b');
    w.h.nodes.onCommitted((c) => {
      if (c.dropped) throw new Error('disk full');
    });
    const said = vi.spyOn(console, 'error').mockImplementation(() => {});
    w.b.peer.undo();
    await w.flush();
    expect(said).toHaveBeenCalledWith(
      expect.stringContaining('[mesh] undo refused: disk full (')
    );
    said.mockRestore();
    expect(bases(w)).toEqual(Array(4).fill('committed'));
    expect(read(w.all, 'v')).toEqual([2, 2, 2, 2]);
    expect(w.b.peer.canRedo()).toBe(false);
  });

  it('not while saved documents lie below: they can’t go with a creator', async () => {
    const w = await savedBy('b');
    w.b.nodes.create({ id: 'c' }, { ...under('v'), undo: false });
    await w.flush();
    const said = vi.spyOn(console, 'error').mockImplementation(() => {});
    w.b.peer.undo();
    await w.flush();
    expect(said.mock.calls.flat().join()).toMatch(/parent-ends/);
    said.mockRestore();
    expect(bases(w)).toEqual(Array(4).fill('committed'));
  });

  it('needs the right to delete, as undoing a create does', async () => {
    const w = await world({ tabs: { read: true, update: true, create: true } });
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: 'runtime', parent: home('S') });
    w.a.nodes.save('v');
    await w.flush();
    const said = vi.spyOn(console, 'error').mockImplementation(() => {});
    w.a.peer.undo();
    await w.flush();
    expect(said).toHaveBeenCalledWith(
      expect.stringContaining('[mesh] undo refused: denied (')
    );
    said.mockRestore();
    expect(w.s.nodes.baseOf('v')).toBe('committed');
  });
});

describe('layers: values are checked (decision 51)', () => {
  const free = defineChannel('free', { type: 'preview', validated: false });
  const types: Decls = {
    node: {
      parents,
      channels: ['committed', 'runtime', 'preview', free],
      validate: (d) => {
        const doc = d as Doc;
        if (Number(doc.x) < 0) throw new Error('negative');
        return Number(doc.x) > 10 ? { ...doc, x: 10, capped: true } : doc;
      },
    },
  };

  it.each(['runtime', 'preview'])('of a layer on %s', async (channel) => {
    const { nodes } = solo(types);
    nodes.create({ id: 'n', x: 1 });
    const out = nodes.set('n', 'x', -1, { channel });
    expect(await out.ack).toMatchObject({ status: 'rejected', reason: 'negative' });
    expect(nodes.get('n')).toEqual({ id: 'n', x: 1 });
    nodes.set('n', 'x', 99, { channel });
    expect(nodes.get('n')).toEqual({ id: 'n', x: 10, capped: true });
    expect(nodes.saved('n')).toEqual({ id: 'n', x: 1 });
  });

  it('the check knows the channel: a field can refuse a passing value', async () => {
    const seen: string[] = [];
    const w = await world({
      types: {
        node: {
          parents,
          channels: ['committed', 'runtime', 'preview'],
          validate: (d, ctx) => {
            seen.push(ctx.channel);
            const was = (ctx.prev as Doc | undefined)?.kind;
            if (ctx.channel === 'runtime' && (d as Doc).kind !== was)
              throw new Error('never live');
            return d as Doc;
          },
        },
      },
    });
    w.s.nodes.create({ id: 'n', kind: 'a', x: 1 });
    await w.flush();
    const bad = w.a.nodes.set('n', 'kind', 'b', { channel: 'runtime' });
    expect(await bad.ack).toMatchObject({ status: 'rejected', reason: 'never live' });
    w.a.nodes.set('n', 'x', 2, { channel: 'runtime' });
    await w.flush();
    expect(read([w.s, w.b], 'n')).toEqual([2, 2]);
    const saved = w.a.nodes.set('n', 'kind', 'b');
    await w.flush();
    expect(await saved.ack).toMatchObject({ status: 'acked' });
    expect(w.s.nodes.get('n')?.kind).toBe('b');
    expect([...new Set(seen)].sort()).toEqual(['committed', 'runtime']);
  });

  it('of a document that is a preview', async () => {
    const { nodes } = solo(types);
    const bad = nodes.create({ id: 'v', x: -1 }, { channel: 'preview' });
    expect(await bad.ack).toMatchObject({ status: 'rejected' });
    expect(nodes.get('v')).toBeUndefined();
    nodes.create({ id: 'v', x: 99 }, { channel: 'preview' });
    expect(nodes.get('v')).toMatchObject({ x: 10 });
  });

  it('a channel can opt out', () => {
    const { nodes } = solo(types);
    nodes.create({ id: 'n', x: 1 });
    nodes.set('n', 'x', -1, { channel: free });
    nodes.create({ id: 'v', x: -1 }, { channel: free });
    expect([nodes.get('n')!.x, nodes.get('v')!.x]).toEqual([-1, -1]);
    expect(() =>
      defineChannel('c', { type: 'committed', validated: false })
    ).toThrow(/checked/);
  });

  it('by whoever receives them, not only their writer', async () => {
    const w = await world({ types });
    // A tab whose own check says nothing.
    delete (w.a.nodes as unknown as { cfg: { validate?: unknown } }).cfg.validate;
    w.s.nodes.create({ id: 'n', x: 1 });
    w.a.nodes.create({ id: 'v', x: 1 }, { channel: 'preview' });
    await w.flush();
    for (const id of ['n', 'v']) {
      w.a.nodes.set(id, 'x', -1, { channel: 'preview' });
      await w.flush();
      expect(read([w.s, w.b], id)).toEqual([1, 1]);
      w.a.nodes.set(id, 'x', 99, { channel: 'preview' });
      await w.flush();
      expect(read([w.s, w.b], id)).toEqual([10, 10]);
      expect(read([w.s, w.b], id, 'capped')).toEqual([true, true]);
    }
    // One that doesn't get lost is answered: its writer drops it, too.
    w.a.nodes.set('n', 'y', 1, { channel: 'runtime' });
    w.a.nodes.set('n', 'x', -5, { channel: 'runtime' });
    w.a.nodes.cancelPreview('n');
    await w.flush();
    expect(read([w.s, w.a, w.b], 'n')).toEqual([1, 1, 1]);
  });
});

/** The outcome of `h`, with everything delivered. */
async function settle(
  w: { flush(): Promise<void> },
  h: { ack: Promise<{ status: string }> }
) {
  await w.flush();
  return h.ack;
}

describe('layers: what ends with its writer (decision 18, 20)', () => {
  it('goes everywhere when the writer’s link drops, and is back with it', async () => {
    const w = await world();
    w.h.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.a.nodes.set('n', 'x', 2, { channel: 'runtime' });
    w.a.nodes.set('n', 'y', 3, { channel: 'preview' });
    w.b.nodes.set('n', 'z', 4, { channel: 'runtime' });
    w.a.nodes.create({ id: 'v' }, { channel: 'runtime', parent: home('H') });
    w.a.nodes.create({ id: 'v2' }, { channel: 'preview', ...under('v') });
    w.b.nodes.create({ id: 'v3' }, { channel: 'runtime', ...under('v') });
    await w.flush();
    expect(w.h.nodes.get('n')).toEqual({ id: 'n', x: 2, y: 3, z: 4 });
    expect(held(w.all, 'v3')).toEqual([true, true, true, true]);

    w.links['S-S#a'].disconnect();
    await w.flush();
    for (const { nodes } of [w.h, w.s, w.b]) {
      expect(nodes.get('n')).toEqual({ id: 'n', x: 1, z: 4 });
      for (const id of ['v', 'v2', 'v3']) expect(nodes.get(id)).toBeUndefined();
    }
    // Its writer keeps it (what others wrote is gone there, too)…
    expect(w.a.nodes.get('n')).toEqual({ id: 'n', x: 2, y: 3 });
    w.a.nodes.set('n', 'x', 5, { channel: 'runtime' });

    // … and sends it again.
    w.links['S-S#a'].connect();
    await w.flush();
    for (const { nodes } of w.all) {
      expect(nodes.get('n')).toEqual({ id: 'n', x: 5, y: 3, z: 4 });
      expect(nodes.get('v')).toBeDefined();
      expect(nodes.get('v2')).toBeDefined();
    }
    expect(w.h.nodes.replica.creatorOf('v')?.by).toBe('S#a');
  });

  it('a link between servers: each side keeps its own, and both meet again', async () => {
    const w = await world();
    w.h.nodes.create({ id: 'n', x: 1 });
    w.h.nodes.set('n', 'h', 1, { channel: 'runtime' });
    w.h.nodes.create({ id: 'vh' }, { channel: 'runtime' });
    await w.flush();
    w.a.nodes.set('n', 'a', 1, { channel: 'runtime' });
    w.a.nodes.create({ id: 'va' }, { channel: 'runtime', parent: home('H') });
    await w.flush();
    w.links['H-S'].disconnect();
    await w.flush();
    expect(w.h.nodes.get('n')).toEqual({ id: 'n', x: 1, h: 1 });
    expect(held(w.all, 'va')).toEqual([false, true, true, true]);
    for (const { nodes } of [w.s, w.a, w.b])
      expect(nodes.get('n')).toEqual({ id: 'n', x: 1, a: 1 });
    expect(held(w.all, 'vh')).toEqual([true, false, false, false]);
    w.links['H-S'].connect();
    await w.flush();
    for (const { nodes } of w.all)
      expect(nodes.get('n')).toEqual({ id: 'n', x: 1, h: 1, a: 1 });
    expect(held(w.all, 'va')).toEqual([true, true, true, true]);
    expect(held(w.all, 'vh')).toEqual([true, true, true, true]);
  });

  it('a channel without the flag keeps its values and documents', async () => {
    const kept = defineChannel('kept', { type: 'runtime', endsWithWriter: false });
    const w = await world({
      types: { node: { parents, channels: ['committed', kept] } },
    });
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.a.nodes.set('n', 'x', 2, { channel: kept });
    w.a.nodes.create({ id: 'v' }, { channel: kept, parent: home('S') });
    await w.flush();
    w.links['S-S#a'].disconnect();
    await w.flush();
    expect(read([w.s, w.b], 'n')).toEqual([2, 2]);
    expect(held([w.s, w.b], 'v')).toEqual([true, true]);
  });

  it('a saved document can’t be put below one that goes with its creator', async () => {
    const w = await world();
    w.a.nodes.create({ id: 'v' }, { channel: 'runtime', parent: home('S') });
    w.a.nodes.create({ id: 'mid' }, { channel: 'runtime', ...under('v') });
    w.b.nodes.create({ id: 'n' }, { parent: home('S') });
    await w.flush();
    const why = { status: 'rejected', reason: expect.stringMatching(/^parent-ends/) };
    expect(await w.b.nodes.create({ id: 'x' }, under('mid')).ack).toMatchObject(why);
    expect(await w.b.nodes.move('n', under('v')).ack).toMatchObject(why);
    expect(await w.s.nodes.save('mid').ack).toMatchObject(why);
    // Together with what it sits below, it can.
    const [, mid] = w.s.peer.batch(() => [w.s.nodes.save('v'), w.s.nodes.save('mid')]);
    expect(await mid.ack).toMatchObject({ status: 'acked' });
    await w.flush();
    expect(w.b.nodes.baseOf('mid')).toBe('committed');
  });

  it('who created an unsaved document may remove it, without the right to delete', async () => {
    const w = await world({ tabs: { read: true, update: true, create: true } });
    w.a.nodes.create({ id: 'v' }, { channel: 'preview', parent: home('S') });
    w.b.nodes.create({ id: 'u' }, { channel: 'runtime', parent: home('S') });
    await w.flush();
    w.a.nodes.cancelPreview('v');
    w.a.nodes.remove('u');
    await w.flush();
    expect(held([w.s, w.a, w.b], 'v')).toEqual([false, false, false]);
    expect(held([w.s, w.b], 'u')).toEqual([true, true]);
  });
});

describe('layers: previews (decisions 20, 21)', () => {
  it('a commit clears what it lands on, and only that; runtime stays', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1, pos: { a: 1, b: 1 } });
    await w.flush();
    w.a.nodes.update('n', { x: 2, pos: { a: 2, b: 2 } }, { channel: 'preview' });
    w.a.nodes.set('n', 'x', 7, { channel: 'runtime' });
    await w.flush();
    w.a.nodes.set('n', 'pos.a', 3);
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b])
      expect(nodes.get('n')).toEqual({ id: 'n', x: 2, pos: { a: 3, b: 2 } });
    w.a.nodes.set('n', 'x', 4);
    await w.flush();
    expect(read([w.s, w.a, w.b], 'n')).toEqual([7, 7, 7]);
    expect(w.b.nodes.saved('n', 'x')).toBe(4);
  });

  it('one that arrives after the commit that ended it is ignored', () => {
    const { nodes } = solo();
    nodes.create({ id: 'n', x: 1 });
    const late = { t: Date.now() + 5, c: 0, n: 'X' };
    nodes.replica.patch('n', 'x', 2, { ...late, c: 1 }, {
      origin: 'X',
      channel: 'committed',
    });
    expect(
      nodes.applyLayer('n', 'preview', [{ path: 'x', value: 9 }], late, {
        origin: 'X',
      })
    ).toBeNull();
    expect(nodes.get('n')?.x).toBe(2);
  });

  it('cancelPreview ends this peer’s own, at and below a path', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1, pos: { a: 1, b: 1 } });
    await w.flush();
    w.a.nodes.update('n', { x: 2, pos: { a: 2 } }, { channel: 'preview' });
    w.b.nodes.set('n', 'pos.b', 3, { channel: 'preview' });
    await w.flush();
    w.a.nodes.cancelPreview('n', 'pos');
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b])
      expect(nodes.get('n')).toEqual({ id: 'n', x: 2, pos: { a: 1, b: 3 } });
    w.a.nodes.cancelPreview('n');
    await w.flush();
    expect(read([w.s, w.a, w.b], 'n')).toEqual([1, 1, 1]);
    // It may not get lost on the way, as a value may.
    const cancels = w.sent.filter(
      ({ msg }) =>
        msg.t === 'op' &&
        msg.op === 'layer' &&
        (msg.data as { gone?: true }[]).some((d) => d.gone)
    );
    expect(cancels.length).toBeGreaterThan(0);
    expect(cancels.every((c) => !c.lossy)).toBe(true);
  });

  it('a refused commit ends the preview everywhere, too', async () => {
    const w = await world({
      types: {
        node: {
          parents,
          channels: ALL,
          validate: (d, ctx) => {
            if (ctx.decides && (d as Doc).x === 13) throw new Error('unlucky');
            return d as Doc;
          },
        },
      },
    });
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.a.nodes.set('n', 'x', 13, { channel: 'preview' });
    await w.flush();
    expect(read([w.s, w.b], 'n')).toEqual([13, 13]);
    expect(await settle(w, w.a.nodes.set('n', 'x', 13))).toMatchObject({
      status: 'rejected',
    });
    await w.flush();
    expect(read([w.s, w.a, w.b], 'n')).toEqual([1, 1, 1]);
  });

  it('a held one is renewed; one nobody renews goes', async () => {
    let now = Date.now();
    const quick = defineChannel('quick', { type: 'preview', timeoutMs: 300 });
    const w = await world({
      types: { node: { parents, channels: ['committed', quick] } },
      now: () => now,
    });
    const wait = async (ms: number) => {
      for (let t = 0; t < ms; t += 50) {
        now += 50;
        await new Promise((r) => setTimeout(r, 50));
      }
      await w.flush();
    };
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    // The first try is lost.
    w.lose.on = true;
    w.a.nodes.set('n', 'x', 2, { channel: quick });
    w.a.nodes.create({ id: 'v' }, { channel: quick });
    await w.flush();
    expect(read([w.s, w.b], 'n')).toEqual([1, 1]);
    // A new document is not left to luck.
    expect(held([w.s, w.b], 'v')).toEqual([true, true]);
    w.lose.on = false;
    await wait(700);
    expect(read([w.s, w.b], 'n')).toEqual([2, 2]);
    expect(held([w.s, w.b], 'v')).toEqual([true, true]);
    // Its writer hangs, its link still up.
    w.a.peer.close = () => {};
    w.a.peer['core'].endings.onBeat = () => {};
    await wait(700);
    expect(read([w.s, w.b], 'n')).toEqual([1, 1]);
    expect(held([w.s, w.b], 'v')).toEqual([false, false]);
  });

  it('one without a path is a value per field; with the document as unit, one value', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1, pos: { a: 1, b: 1 } });
    await w.flush();
    w.a.nodes.set('n', '', { id: 'n', x: 2, pos: { a: 2 } }, { channel: 'preview' });
    await w.flush();
    w.b.nodes.set('n', 'pos.a', 5);
    await w.flush();
    // The commit ends only the part it wrote.
    expect(w.s.nodes.get('n')).toEqual({ id: 'n', x: 2, pos: { a: 5, b: 1 } });

    const f = solo({ node: { channels: ALL, unit: 'document' } });
    f.nodes.create({ id: 'n', x: 1, y: 1 });
    f.nodes.set('n', '', { id: 'n', x: 2 }, { channel: 'preview' });
    expect(f.nodes.get('n')).toEqual({ id: 'n', x: 2 });
    f.nodes.set('n', '', { id: 'n', z: 3 }, { channel: 'preview' });
    expect(f.nodes.get('n')).toEqual({ id: 'n', z: 3 });
  });
});

describe('layers: when the document comes and goes', () => {
  it('of one created again, only what was written after its removal counts', () => {
    const t = Date.now() + 1000;
    const at = (c: number) => ({ t, c, n: 'X' });
    const ops = {
      old: (n: Collection<Doc>) =>
        n.applyLayer('n', 'runtime', [{ path: 'a', value: 1 }], at(1), { origin: 'X' }),
      gone: (n: Collection<Doc>) =>
        n.applyOp('remove', 'n', undefined, undefined, at(2), {
          origin: 'X',
          channel: 'committed',
        }),
      new: (n: Collection<Doc>) =>
        n.applyLayer('n', 'runtime', [{ path: 'b', value: 1 }], at(3), { origin: 'X' }),
      again: (n: Collection<Doc>) =>
        n.applyOp(
          'upsert',
          'n',
          undefined,
          { id: 'n' },
          at(4),
          { origin: 'X', channel: 'committed' },
          { parent: home('S'), order: 'V' }
        ),
    };
    for (const order of [
      ['old', 'gone', 'new', 'again'],
      ['gone', 'old', 'new', 'again'],
      ['gone', 'again', 'old', 'new'],
      ['new', 'gone', 'again', 'old'],
    ] as const) {
      const { nodes } = solo();
      nodes.create({ id: 'n' });
      nodes.replica.forgetStamps('n');
      for (const o of order) ops[o](nodes);
      expect([order, nodes.get('n')]).toEqual([order, { id: 'n', b: 1 }]);
    }
  });

  it('a refused set puts back the layers it cleared, and keeps those written in it', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.b.nodes.set('n', 'x', 2, { channel: 'preview' });
    await w.flush();
    const [set] = w.a.peer.batch(() => [
      w.a.nodes.set('n', 'x', 3),
      w.a.nodes.set('n', 'y', 4, { channel: 'runtime' }),
      w.a.nodes.move('n', under('n')), // can't be
    ]);
    expect(await set.ack).toMatchObject({ status: 'rejected' });
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b])
      expect(nodes.get('n')).toEqual({ id: 'n', x: 2, y: 4 });
  });

  it.each(['before', 'after'])(
    'values stamped %s a removal they cross outlive its refusal',
    async (when) => {
      const rights = { read: true, update: true, create: true };
      const w = await world({ tabs: RUCD, onH: rights, now: () => 1e12 });
      w.h.nodes.create({ id: 'n', x: 1 });
      await w.flush();
      // The clocks of the two are apart, so the values' stamps lie on either
      // side of the removal's; the messages cross.
      const ahead = when === 'after' ? w.h : w.a;
      for (let i = 0; i < 50; i++) ahead.peer.clock.tick();
      const removal = w.a.nodes.remove('n').ack;
      w.h.nodes.set('n', 'x', 2, { channel: 'runtime' });
      w.h.nodes.set('n', 'y', 3, { channel: 'preview' });
      await w.flush();
      expect(await removal).toMatchObject({ status: 'rejected' });
      await w.flush();
      for (const { nodes } of w.all)
        expect(nodes.get('n')).toEqual({ id: 'n', x: 2, y: 3 });
    }
  );

  it('nor does one whose refusal is lost take them', async () => {
    const onH = { read: true, update: true, create: true };
    const w = await world({ onH, tabs: RUCD, now: () => 1e12 });
    w.h.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.lose.acks = true;
    const removal = w.a.nodes.remove('n').ack;
    for (let i = 0; i < 50; i++) w.h.peer.clock.tick();
    w.h.nodes.set('n', 'x', 2, { channel: 'runtime' });
    await w.flush();
    expect(await removal).toMatchObject({ status: 'reverted' });
    await w.flush();
    expect(read(w.all, 'n')).toEqual([2, 2, 2, 2]);
  });

  it('a commit the home refuses puts back the previews it cleared on its way', async () => {
    const w = await world({
      types: {
        node: {
          parents,
          channels: ALL,
          validate: (d, ctx) => {
            if (ctx.decides && (d as Doc).x === 13) throw new Error('unlucky');
            return d as Doc;
          },
        },
      },
    });
    w.h.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.b.nodes.set('n', 'x', 2, { channel: 'preview' });
    await w.flush();
    const commit = w.a.nodes.set('n', 'x', 13);
    expect(await settle(w, commit)).toMatchObject({ status: 'rejected' });
    await w.flush();
    expect(read(w.all, 'n')).toEqual([2, 2, 2, 2]);
    // It is still b's to end.
    w.b.nodes.cancelPreview('n');
    await w.flush();
    expect(read(w.all, 'n')).toEqual([1, 1, 1, 1]);
  });
});

describe('layers: local channels (decision 19)', () => {
  it('nothing on one ever leaves', async () => {
    const w = await world();
    w.h.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.sent.length = 0;
    w.s.nodes.set('n', 'secret', 2, { channel: 'local' });
    w.s.nodes.create({ id: 'l', secret: 1 }, { channel: 'local' });
    w.s.nodes.create({ id: 'l2', secret: 1 }, { channel: 'local', ...under('n') });
    w.s.nodes.set('l', 'secret', 3);
    w.s.nodes.move('l2', under('l'));
    w.s.nodes.move('l2', under('n'));
    await w.flush();
    expect(w.sent).toEqual([]);
    // Not with a snapshot, a change beside it, or a removal either.
    void w.a.peer.subscribe({ types: ['node'] });
    w.h.nodes.set('n', 'x', 2);
    await w.flush();
    expect(w.s.nodes.get('n')).toEqual({ id: 'n', x: 2, secret: 2 });
    expect(w.s.nodes.get('l2')).toBeDefined();
    w.s.nodes.remove('l');
    w.links['H-S'].disconnect();
    w.links['H-S'].connect();
    await w.flush();
    // It outlasts a complete snapshot that knows nothing of it.
    expect(w.s.nodes.get('l2')).toBeDefined();
    expect(w.s.nodes.get('n')).toMatchObject({ secret: 2 });
    w.h.nodes.remove('n');
    await w.flush();
    expect(w.s.nodes.get('l2')).toBeUndefined();
    expect(JSON.stringify(w.sent)).not.toMatch(/secret|"l2?"/);
  });

  it('nothing that is sent can sit below a local document', async () => {
    const { nodes } = solo();
    nodes.create({ id: 'l' }, { channel: 'local' });
    nodes.create({ id: 'n' });
    for (const channel of ['committed', 'runtime'])
      expect(await nodes.create({ id: 'x' }, { channel, ...under('l') }).ack)
        .toMatchObject({ reason: expect.stringMatching(/^parent-local/) });
    expect(await nodes.move('n', under('l')).ack).toMatchObject({
      reason: expect.stringMatching(/^parent-local/),
    });
  });

  it('one from another peer is not taken', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    const s = w.s.peer['core'].linking as unknown as {
      onMessage(from: string, m: unknown): void;
    };
    s.onMessage('S#a', {
      t: 'op',
      rtype: 'node',
      op: 'layer',
      id: 'n',
      data: [{ path: 'x', value: 2 }],
      v: { t: Date.now() + 5, c: 0, n: 'S#a' },
      origin: 'S#a',
      ch: 'local',
    });
    expect(w.s.nodes.get('n')?.x).toBe(1);
  });
});

describe('layers: removing a key, and keys with dots (decision 22)', () => {
  it('REMOVE and removeKey take a key away, for good, on every peer', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1, y: 1, pos: { a: 1, b: 1 } });
    await w.flush();
    w.a.nodes.update('n', { x: REMOVE, pos: { a: REMOVE, b: 2 } });
    await w.flush();
    for (const { nodes } of [w.s, w.a, w.b]) {
      expect(nodes.get('n')).toEqual({ id: 'n', y: 1, pos: { b: 2 } });
      expect('x' in nodes.get('n')!).toBe(false);
    }
    w.a.peer.undo();
    await w.flush();
    expect(w.b.nodes.get('n')).toEqual({ id: 'n', x: 1, y: 1, pos: { a: 1, b: 1 } });
    w.a.peer.redo();
    await w.flush();
    w.b.nodes.removeKey('n', 'y');
    w.b.nodes.set('n', 'pos.b', REMOVE);
    await w.flush();
    expect(w.a.nodes.get('n')).toEqual({ id: 'n', pos: {} });
  });

  it('beats an older write that arrives after it', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    const older = w.a.peer.clock.tick();
    w.a.nodes.removeKey('n', 'x');
    await w.flush();
    for (const { nodes } of [w.s, w.b])
      expect(
        nodes.replica.patch('n', 'x', 5, older, {
          origin: 'S#a',
          channel: 'committed',
        })
      ).toBeNull();
    // The trace goes in time, like that of a removed document.
    expect(w.s.nodes.replica.stampAt('n', 'x')).toBeDefined();
    w.s.nodes.replica.pruneTombstones(-1000);
    expect(w.s.nodes.replica.stampAt('n', 'x')).toBeUndefined();
  });

  it('in a layer, what lies below shows again', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    w.a.nodes.set('n', 'x', 2, { channel: 'runtime' });
    await w.flush();
    w.b.nodes.removeKey('n', 'x', { channel: 'runtime' });
    await w.flush();
    expect(read([w.s, w.a, w.b], 'n')).toEqual([1, 1, 1]);
  });

  it('undefined throws', () => {
    const { nodes } = solo();
    nodes.create({ id: 'n', x: 1 });
    expect(() => nodes.set('n', 'x', undefined)).toThrow(/REMOVE/);
    expect(() => nodes.update('n', { x: undefined })).toThrow(/REMOVE/);
    expect(() => nodes.set('n', 'x', { a: { b: undefined } })).toThrow(/REMOVE/);
    expect(() => nodes.set('n', 'x', { a: REMOVE })).toThrow(/its own path/);
    expect(nodes.get('n')).toEqual({ id: 'n', x: 1 });
  });

  it('a key with a dot in it is one key', async () => {
    const w = await world();
    w.s.nodes.create({ id: 'n', labels: { 'v1.2': 1, 'a\\b': 1 }, v1: { 2: 0 } });
    await w.flush();
    w.a.nodes.set('n', path('labels', 'v1.2'), 2);
    w.b.nodes.update('n', { labels: { 'c.d': { 'e.f': 3 }, 'a\\b': 4 } });
    await w.flush();
    const labels = { 'v1.2': 2, 'a\\b': 4, 'c.d': { 'e.f': 3 } };
    for (const { nodes } of [w.s, w.a, w.b]) {
      expect(nodes.get('n')?.labels).toEqual(labels);
      expect(nodes.effective('n', path('labels', 'c.d', 'e.f'))).toBe(3);
    }
    w.b.peer.undo();
    await w.flush();
    expect(w.s.nodes.get('n')?.labels).toEqual({ 'v1.2': 2, 'a\\b': 1 });
    w.b.nodes.removeKey('n', path('labels', 'v1.2'));
    await w.flush();
    expect(w.a.nodes.get('n')?.labels).toEqual({ 'a\\b': 1 });
  });
});

describe('layers: rights by channel (decision 15)', () => {
  it('update on some channels only', async () => {
    const w = await world({ tabs: { read: true, update: ['runtime'] } });
    w.s.nodes.create({ id: 'n', x: 1 });
    w.s.nodes.create({ id: 'v', x: 1 }, { channel: 'runtime' });
    await w.flush();
    expect(await settle(w, w.a.nodes.set('n', 'x', 2))).toMatchObject({
      status: 'rejected',
      reason: 'denied',
    });
    expect(
      await w.a.nodes.set('n', 'x', 2, { channel: 'preview' }).ack
    ).toMatchObject({ status: 'rejected', reason: 'denied' });
    w.a.nodes.set('n', 'x', 3, { channel: 'runtime' });
    w.a.nodes.set('v', 'x', 3);
    await w.flush();
    expect(read([w.s, w.b], 'n')).toEqual([3, 3]);
    expect(read([w.s, w.b], 'v')).toEqual([3, 3]);
    expect(w.s.nodes.saved('n', 'x')).toBe(1);
    // Nor by saying the write is on a channel it isn't.
    const say = (m: object) =>
      (
        w.s.peer['core'].linking as unknown as { onMessage(from: string, m: unknown): void }
      ).onMessage('S#a', {
        t: 'op',
        rtype: 'node',
        id: 'n',
        v: { t: Date.now() + 5, c: 0, n: 'S#a' },
        origin: 'S#a',
        ch: 'runtime',
        ...m,
      });
    say({ op: 'move', at: { parent: { rtype: 'node', id: 'v' }, order: 'a0' } });
    say({ op: 'patch', path: 'x', data: 9 });
    say({ op: 'remove' });
    expect(w.s.peer.tree.parentOf('n')?.id).toBe('S');
    expect(w.s.nodes.saved('n', 'x')).toBe(1);
  });

  it('read on some channels only: the document always, other layers never', async () => {
    const w = await world({ tabs: { read: ['runtime'], update: true } });
    w.s.nodes.create({ id: 'n', x: 1 });
    w.s.nodes.create({ id: 'p', x: 1 }, { channel: 'preview' });
    w.s.nodes.set('n', 'x', 2, { channel: 'preview' });
    await w.flush();
    expect(read([w.a, w.b], 'n')).toEqual([1, 1]);
    expect(read([w.a, w.b], 'p')).toEqual([1, 1]);
    w.s.nodes.set('n', 'x', 3, { channel: 'runtime' });
    w.s.nodes.set('n', 'x', 4, { channel: 'preview' });
    await w.flush();
    expect(read([w.a, w.b], 'n')).toEqual([3, 3]);
    expect(w.a.nodes.layers('n', 'x')).toHaveLength(2);
  });

  it('a layer that may no longer be read goes', async () => {
    const w = await world({ tabs: {} });
    const id = w.s.peer.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: { read: true },
    });
    w.s.nodes.create({ id: 'n', x: 1 });
    w.s.nodes.set('n', 'x', 2, { channel: 'runtime' });
    await w.flush();
    expect(read([w.a, w.b], 'n')).toEqual([2, 2]);
    w.s.peer.grants.grant({
      id,
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: { read: ['preview'] },
    });
    await w.flush();
    expect(read([w.a, w.b], 'n')).toEqual([1, 1]);
  });

  it('a grant that names channels only narrows to those', async () => {
    const w = await world({ onH: { read: true, update: ['runtime'] } });
    w.h.nodes.create({ id: 'n', x: 1 });
    await w.flush();
    // S passes on to its tabs what it has, no more.
    expect(
      await settle(w, w.a.nodes.set('n', 'x', 2, { channel: 'committed' }))
    ).toMatchObject({ status: 'rejected' });
    w.a.nodes.set('n', 'x', 3, { channel: 'runtime' });
    await w.flush();
    expect(read(w.all, 'n')).toEqual([3, 3, 3, 3]);
    expect(w.h.nodes.saved('n', 'x')).toBe(1);
  });

  it('a peer that may write but not read: its update counts, and tells it nothing', async () => {
    const w = await world({ tabs: { update: true } });
    w.s.nodes.create({ id: 'n', x: 1, secret: 's3cret' });
    await w.flush();
    expect(w.a.nodes.get('n')).toBeUndefined();
    w.sent.length = 0;
    const s = w.s.peer['core'].linking as unknown as {
      onMessage(from: string, m: unknown): void;
    };
    const signed = (op: object) => {
      w.a.peer['core'].signer.signWrites([op as OpEnvelope]);
      return op;
    };
    const say = (m: object) =>
      s.onMessage('S#a', signed({
        t: 'op',
        rtype: 'node',
        id: 'n',
        v: { ...w.a.peer.clock.tick(), t: Date.now() + 5 },
        origin: 'S#a',
        ...m,
      }));
    say({ op: 'patch', path: 'x', data: 2, ch: 'committed', ack: 'one' });
    say({ op: 'layer', data: [{ path: 'y', value: 3 }], ch: 'runtime' });
    say({ op: 'remove', ch: 'committed', ack: 'two' });
    await w.flush();
    expect(w.s.nodes.get('n')).toEqual({ id: 'n', x: 2, y: 3, secret: 's3cret' });
    const acks = w.sent.flatMap(({ to, msg }) =>
      to === 'S#a' && msg.t === 'ack' ? [[msg.opId, msg.status]] : []
    );
    expect(acks).toEqual([
      ['one', 'acked'],
      ['two', 'rejected'],
    ]);
    expect(
      JSON.stringify(w.sent.filter((m) => m.to === 'S#a'))
    ).not.toContain('s3cret');
  });
});
