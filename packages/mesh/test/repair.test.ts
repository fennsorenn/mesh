/** Comparing and repairing what linked peers hold (repair.ts), and the cases
 *  found while building it. */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer, type MeshPeerConfig } from '../src/peer.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
}
const MODELS = declare({
  node: { parents: ['home', 'node'], channels: ['committed', 'preview'] },
  part: { parents: ['home', 'node'] },
} as never);
const TYPES = ['node', 'part'];
const open: MeshPeer[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
  vi.restoreAllMocks();
});

/** A, home of node n1, and B, a home of its own that holds A's. */
async function two(cfg: Partial<MeshPeerConfig> = {}, types = TYPES) {
  const link = createLoopbackPair('A', 'B');
  const peer = (id: string, t: typeof link.a) => {
    const p = createMeshPeer({
      models: MODELS,
      identity: { peerId: id },
      transports: [t],
      compareAfterMs: 0,
      ...cfg,
    });
    open.push(p);
    return p;
  };
  const a = peer('A', link.a);
  const b = peer('B', link.b);
  const flush = async () => {
    for (let i = 0; i < 6; i++) await link.flush();
  };
  const grant = a.grants.grant(atHome('A', 'B', types, RUCD));
  colOf<Doc>(a, 'node').create({ id: 'n1', x: 0 });
  await flush();
  void b.subscribe({ types, root: home('A') });
  await flush();
  return { link, a, b, flush, grant };
}

const node = (p: MeshPeer) => colOf<Doc>(p, 'node');
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** What `p` gets from now on, without the clock's pings; `lose` says what
 *  doesn't arrive. */
function listen(p: MeshPeer, lose: (m: any) => boolean = () => false) {
  const got: any[] = [];
  const inner = p as never as { onMessage(from: string, m: any): void };
  const take = inner.onMessage.bind(p);
  inner.onMessage = (from, m) => {
    if (lose(m)) return;
    if (m.t !== 'ping' && m.t !== 'pong') got.push(m);
    take(from, m);
  };
  return {
    got,
    types: () => got.map((m) => m.t),
    sent: () => got.filter((m) => m.t === 'sub_ok').flatMap((m) => m.docs.map((d: any) => d.id)),
    restore: () => (inner.onMessage = take),
  };
}
const quiet = () => vi.spyOn(console, 'debug').mockImplementation(() => {});

describe('on a live link', () => {
  it('a change that got lost is found once it is quiet, repaired and reported, and then nothing more is sent', async () => {
    const debug = quiet();
    const { a, b, flush } = await two({ compareAfterMs: 20 });
    for (let i = 2; i < 30; i++) node(a).create({ id: `n${i}` });
    await flush();
    await vi.waitFor(() => expect(a.comparisons.due || b.comparisons.due).toBe(false));
    expect(a.comparisons).toMatchObject({ sent: 0, stuck: 0 });
    expect(b.comparisons).toMatchObject({ unequal: 0, taken: 0, last: [] });

    const atB = listen(b, (m) => m.t === 'op' && m.id === 'n1');
    const told: string[] = [];
    node(b).observe('**', (c) => void told.push(c.id));
    node(a).set('n1', 'x', 5);
    await flush();
    expect(node(b).get('n1')?.x).toBe(0);
    await vi.waitFor(() => expect(node(b).get('n1')?.x).toBe(5));
    expect(atB.sent()).toEqual(['n1']);
    expect(told).toEqual(['n1']);
    expect(a.comparisons).toMatchObject({ sent: 1, stuck: 0 });
    expect(a.comparisons.last).toEqual([
      { peer: 'B', took: false, id: 'n1', what: ['differs'] },
    ]);
    expect(b.comparisons).toMatchObject({ unequal: 1, taken: 1 });
    expect(b.comparisons.last).toEqual([
      { peer: 'A', took: true, id: 'n1', what: ['document'] },
    ]);
    expect(debug.mock.calls.flat().join()).toMatch(/repair: took 'n1' from A again \(document\)/);

    await vi.waitFor(() => expect(a.comparisons.due || b.comparisons.due).toBe(false));
    const [n, m] = [atB, listen(a)].map((l) => l.got.length);
    await wait(100);
    expect(atB.got.length).toBe(n);
    expect(m).toBe(0);
  });

  it('a removal and a create that got lost', async () => {
    quiet();
    const { a, b, flush } = await two({ compareAfterMs: 20 });
    node(a).create({ id: 'n2' }, { parent: { rtype: 'node', id: 'n1' } });
    await flush();
    const atB = listen(b, (m) => m.t === 'op' || m.t === 'tx');
    node(a).remove('n2');
    node(a).create({ id: 'n3' });
    await flush();
    await vi.waitFor(() => expect(node(b).all().map((d) => d.id)).toEqual(['n1', 'n3']));
    expect(atB.sent()).toEqual(['n3']);
    expect(b.comparisons.last.map((r) => `${r.id} ${r.what}`).sort()).toEqual(['n2 extra', 'n3 missing']);
  });

  it('a value that streams does not keep the others from being compared', async () => {
    quiet();
    const { a, b, flush } = await two({ compareAfterMs: 30 });
    node(a).create({ id: 'n2', x: 0 });
    await flush();
    listen(b, (m) => m.t === 'op' && m.id === 'n1');
    node(a).set('n1', 'x', 5);
    let x = 0;
    const stream = setInterval(() => node(a).set('n2', 'x', ++x), 3);
    try {
      await vi.waitFor(() => expect(node(b).get('n1')?.x).toBe(5));
      expect(b.comparisons.last.map((r) => r.id)).toEqual(['n1']);
    } finally {
      clearInterval(stream);
    }
  });

  it('what still differs after it was sent again is tried ever more rarely, and counted as stuck', async () => {
    quiet();
    const { a, b, flush } = await two({ compareAfterMs: 3 });
    const atB = listen(b, (m) => m.t === 'op' || m.t === 'sub_ok');
    node(a).set('n1', 'x', 5);
    await flush();
    await vi.waitFor(() => expect(a.comparisons.stuck).toBe(1), 3000);
    expect(a.comparisons.sent).toBe(7);
    expect(a.comparisons.last.at(-1)).toMatchObject({ id: 'n1', stuck: true });
    expect(a.comparisons.due).toBe(true);
    atB.restore();
    await vi.waitFor(() => expect(node(b).get('n1')?.x).toBe(5), 3000);
  });

  it('compareAfterMs: 0 compares only when a link comes back', async () => {
    quiet();
    const { a, b, link, flush } = await two({ compareAfterMs: 0 });
    const atB = listen(b, (m) => m.t === 'op');
    node(a).set('n1', 'x', 5);
    await flush();
    await wait(60);
    expect(atB.types()).toEqual([]);
    expect(a.comparisons.due).toBe(false);
    link.disconnect();
    link.connect();
    await flush();
    expect(node(b).get('n1')?.x).toBe(5);
  });

  it('only what the subscriber may see is compared, and named', async () => {
    quiet();
    const { a, b, flush } = await two({ compareAfterMs: 20 }, ['node']);
    const atB = listen(b);
    colOf<Doc>(a, 'part').create({ id: 'secret' }, { parent: { rtype: 'node', id: 'n1' } });
    node(a).set('n1', 'x', 5);
    await flush();
    await vi.waitFor(() => expect(atB.types()).toContain('sum'));
    await vi.waitFor(() => expect(a.comparisons.due || b.comparisons.due).toBe(false));
    expect(b.comparisons).toMatchObject({ unequal: 0 });
    // Nor while it changes, which leaves it out of the comparison.
    let x = 0;
    const stream = setInterval(() => colOf<Doc>(a, 'part').set('secret', 'x', ++x), 3);
    try {
      const before = atB.got.length;
      node(a).set('n1', 'x', 6);
      await vi.waitFor(() =>
        expect(atB.got.slice(before).map((m) => m.t)).toContain('sum')
      );
    } finally {
      clearInterval(stream);
    }
    expect(JSON.stringify(atB.got)).not.toMatch(/secret/);
  });

  it('messages that make no sense change nothing', async () => {
    quiet();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const { a, b, flush } = await two({ compareAfterMs: 20 });
    const sub = [...(b as never as { outSubs: Map<string, unknown> }).outSubs.keys()][0];
    const take = (p: MeshPeer, from: string, m: object) =>
      (p as never as { onMessage(f: string, m: object): void }).onMessage(from, m);
    for (const bad of [undefined, null, 5, 'x', {}, [5], [null]]) {
      for (const subId of [sub, 'none', bad]) {
        take(b, 'A', { t: 'sum', subId, hash: bad, complete: bad, except: bad });
        take(a, 'B', { t: 'sums', subId, docs: bad, except: bad });
        take(a, 'B', { t: 'sum_ask', subId, except: bad });
      }
    }
    await flush();
    await vi.waitFor(() => expect(a.comparisons.due || b.comparisons.due).toBe(false));
    expect(node(b).all()).toEqual([{ id: 'n1', x: 0 }]);
    expect(node(a).all()).toEqual([{ id: 'n1', x: 0 }]);
  });
});

describe('when a link comes back', () => {
  it('nothing changed: one hash, and no document is sent', async () => {
    const { a, b, link, flush } = await two();
    for (let i = 2; i < 200; i++) node(a).create({ id: `n${i}` });
    await flush();
    const [atA, atB] = [listen(a), listen(b)];
    link.disconnect();
    link.connect();
    await flush();
    const about = (l: typeof atA) => l.got.filter((m) => /^s/.test(m.t));
    expect(about(atA).map((m) => m.t)).toEqual(['sub']);
    expect(about(atB).map((m) => m.t)).toEqual(['sum']);
    expect(JSON.stringify(about(atB)).length).toBeLessThan(300);
    expect(b.comparisons).toMatchObject({ compared: 1, unequal: 0 });
  });

  it('only what changed is sent', async () => {
    quiet();
    const { a, b, link, flush } = await two();
    for (let i = 2; i < 50; i++) node(a).create({ id: `n${i}`, x: 0 });
    await flush();
    const atB = listen(b);
    link.disconnect();
    await flush();
    node(a).set('n7', 'x', 1);
    node(a).remove('n8');
    node(a).create({ id: 'new' });
    const told: string[] = [];
    node(b).observe('**', (c) => void told.push(c.id));
    link.connect();
    await flush();
    expect(atB.sent().sort()).toEqual(['n7', 'new']);
    expect(told.sort()).toEqual(['n7', 'n8', 'new']);
    expect(node(b).all()).toEqual(expect.arrayContaining(node(a).all()));
    expect(node(b).all()).toHaveLength(node(a).all().length);
    expect(b.comparisons.last.every((r) => r.back)).toBe(true);
  });

  it.each([20, 0])('an unsaved value its writer set or cleared while away is sent again; one that is refused goes (compareAfterMs: %i)', async (compareAfterMs) => {
    quiet();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const { a, b, link, flush, grant } = await two({ compareAfterMs });
    const live = (p: MeshPeer, id: string) => node(p).get(id)?.x;
    node(a).create({ id: 'n2', x: 0 });
    await flush();
    node(b).set('n2', 'x', 7, { channel: 'preview' });
    await flush();
    expect(live(a, 'n2')).toBe(7);
    link.disconnect();
    await flush();
    node(b).set('n1', 'x', 8, { channel: 'preview' });
    node(b).cancelPreview('n2', 'x');
    link.connect();
    await flush();
    for (const p of [a, b]) expect([live(p, 'n1'), live(p, 'n2')]).toEqual([8, 0]);

    link.disconnect();
    await flush();
    a.grants.revoke(grant);
    a.grants.grant(atHome('A', 'B', TYPES, { read: true }));
    node(b).set('n1', 'x', 9, { channel: 'preview' });
    link.connect();
    await flush();
    // (A preview ends with its writer's link, and one that is refused gets no
    // answer: the next comparison says so.)
    expect(live(a, 'n1')).toBe(0);
    await vi.waitFor(() => expect(live(b, 'n1')).toBe(0));
    await vi.waitFor(() => expect(b.comparisons.due).toBe(false));
    expect([live(a, 'n1'), live(b, 'n1')]).toEqual([0, 0]);
  });
});

describe('found on the way', () => {
  it('a refused removal whose id went to another type since is not undone here, and its ack comes', async () => {
    const said = vi.spyOn(console, 'error').mockImplementation(() => {});
    const { a, b, flush, grant } = await two();
    a.grants.revoke(grant);
    a.grants.grant(atHome('A', 'B', TYPES, { read: true }));
    const gone = colOf<Doc>(b, 'node').remove('n1').ack;
    const made = colOf<Doc>(b, 'part').create({ id: 'n1', x: 7 }, { parent: home('B') });
    expect(await made.ack).toMatchObject({ status: 'acked' });
    await flush();
    expect(await gone).toMatchObject({ status: 'rejected' });
    expect(colOf<Doc>(b, 'node').get('n1')).toBeUndefined();
    expect(colOf<Doc>(b, 'part').get('n1')).toEqual({ id: 'n1', x: 7 });
    expect(b.tree.parentOf('n1')).toMatchObject({ rtype: 'home', id: 'B' });
    expect(said.mock.calls.flat().join()).toMatch(/id-in-use: node 'n1'/);
  });

  it('an undo that times out keeps no redo step', async () => {
    const { b, flush } = await two({ ackTimeoutMs: 60 });
    vi.spyOn(console, 'error').mockImplementation(() => {});
    void colOf<Doc>(b, 'node').set('n1', 'x', 1);
    await flush();
    // No answer comes any more.
    vi.spyOn(b as never as { handleAck(): void }, 'handleAck').mockImplementation(() => {});
    expect(b.undo()).toBe(true);
    expect(b.undoStatus()).toEqual({ canUndo: false, canRedo: true });
    expect(colOf<Doc>(b, 'node').get('n1')?.x).toBe(0);
    await vi.waitFor(() => expect(colOf<Doc>(b, 'node').get('n1')?.x).toBe(1));
    expect(b.undoStatus()).toEqual({ canUndo: false, canRedo: false });
  });
});
