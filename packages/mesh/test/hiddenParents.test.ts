/**
 * Documents below a parent the subscriber isn't shown (0.4 decision 68): the
 * source says what that parent sits below, so they arrive like any other. H's
 * tree is n1 ⊃ f1 ⊃ f2 ⊃ n2; `folder` is what S (and T) aren't shown.
 */
import { describe, expect, it, onTestFinished } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Rights } from '../src/sync.js';
import type { MeshMessage } from '../src/wire.js';
import { colOf, declare } from './declare.js';
import { atHome, atNode, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
}
const models = declare({
  node: { parents: ['home', 'folder', 'node'], channels: ['committed', 'runtime', 'preview'] },
  folder: { parents: ['home', 'folder', 'node'] },
} as never);
const col = (p: MeshPeer, t: string) => colOf<Doc>(p, t);
const nodes = (p: MeshPeer) => col(p, 'node');
const under = (rtype: string, id: string) => ({ parent: { rtype, id } });
const ids = (p: MeshPeer) => nodes(p).all().map((d) => d.id).sort().join(' ');

function net() {
  const links: LoopbackPair[] = [];
  const got: Record<string, MeshMessage[]> = {};
  const peer = (id: string) => {
    const p = createMeshPeer({ identity: { peerId: id }, models, ackTimeoutMs: 500 });
    onTestFinished(() => p.close());
    got[id] = [];
    return p;
  };
  const join = (x: MeshPeer, y: MeshPeer) => {
    const l = createLoopbackPair(x.id, y.id);
    links.push(l);
    x.addTransport(l.a);
    y.addTransport({
      start: (h) =>
        l.b.start({ ...h, message: (f, m) => (got[y.id].push(m), h.message(f, m)) }),
      stop: () => l.b.stop(),
    });
    return l;
  };
  const flush = async () => {
    for (let i = 0; i < 10; i++) for (const l of links) await l.flush();
  };
  const told = (id: string) =>
    got[id].flatMap((m) => (m.t === 'above' ? m.docs.map((d) => [d.of.id, ...d.up.map((u) => u.id)].join(' ')) : []));
  return { peer, join, flush, got, told };
}
const fill = (h: MeshPeer) => {
  nodes(h).create({ id: 'n1', x: 0 });
  col(h, 'folder').create({ id: 'f1' }, under('node', 'n1'));
  col(h, 'folder').create({ id: 'f2' }, under('folder', 'f1'));
  nodes(h).create({ id: 'n2', x: 0 }, under('folder', 'f2'));
};
/** H shares with S what `grant` says; S's tab has what S has of it. */
async function world(grant: 'home' | 'node' = 'home', types = ['node'], rights: Rights = RUCD) {
  const w = net();
  const [h, s, a] = ['H', 'S', 'S#a'].map(w.peer);
  fill(h);
  h.grants.grant(
    grant === 'home'
      ? atHome('H', 'S', types, rights, { id: 'g' })
      : atNode('n1', 'S', types, rights, 'node', { id: 'g' } as never)
  );
  const hs = w.join(h, s);
  w.join(s, a);
  for (const p of [s, a]) void p.subscribe({ types: ['node'] });
  await w.flush();
  return { ...w, h, s, a, hs };
}

describe('below a parent the subscriber isn’t shown', () => {
  it.each(['home', 'node'] as const)('what is created, edited, moved and removed arrives at once (granted: %s)', async (g) => {
    const w = await world(g);
    const both = [w.s, w.a];
    for (const p of both) expect(ids(p)).toBe('n1 n2');
    nodes(w.h).set('n2', 'x', 1);
    nodes(w.h).set('n2', 'x', 2, { channel: 'runtime' });
    nodes(w.h).create({ id: 'n3' }, under('folder', 'f2'));
    col(w.h, 'folder').create({ id: 'f3' }, under('folder', 'f2'));
    nodes(w.h).create({ id: 'n4' }, under('folder', 'f3'));
    await w.flush();
    for (const p of both) {
      expect(ids(p)).toBe('n1 n2 n3 n4');
      expect(nodes(p).get('n2')?.x).toBe(2);
      expect(p.collection('folder').all()).toEqual([]);
    }
    nodes(w.h).move('n4', under('node', 'n3'));
    nodes(w.h).move('n3', under('folder', 'f1'));
    nodes(w.h).remove('n2');
    await w.flush();
    for (const p of both) {
      expect(ids(p)).toBe('n1 n3 n4');
      expect(p.tree.parentOf('n4')?.id).toBe('n3');
      expect(p.tree.parentOf('n3')?.id).toBe('f1');
    }
  });

  it('created in one batch with the parent', async () => {
    const w = await world();
    w.h.batch(() => {
      col(w.h, 'folder').create({ id: 'f3' }, under('folder', 'f2'));
      nodes(w.h).create({ id: 'n3', x: 1 }, under('folder', 'f3'));
      nodes(w.h).set('n1', 'x', 1);
    });
    await w.flush();
    for (const p of [w.s, w.a]) expect(ids(p)).toBe('n1 n2 n3');
  });

  it('writes there from below: a tab edits and creates beside it', async () => {
    const w = await world();
    expect(await Promise.all([
      nodes(w.a).set('n2', 'x', 5).ack,
      nodes(w.a).create({ id: 'n3', x: 1 }, under('node', 'n2')).ack,
      w.flush(),
    ])).toMatchObject([{ status: 'acked' }, { status: 'acked' }, undefined]);
    for (const p of [w.h, w.s, w.a]) {
      expect(nodes(p).get('n2')?.x).toBe(5);
      expect(ids(p)).toBe('n1 n2 n3');
    }
  });

  it('also if the parent is granted, but not subscribed', async () => {
    const w = await world('home', ['node', 'folder']);
    nodes(w.h).create({ id: 'n3' }, under('folder', 'f2'));
    nodes(w.h).set('n2', 'x', 1);
    await w.flush();
    for (const p of [w.s, w.a]) {
      expect(ids(p)).toBe('n1 n2 n3');
      expect(nodes(p).get('n2')?.x).toBe(1);
    }
  });

  it('is told once, and again when something above it moves', async () => {
    const w = await world();
    expect(w.told('S')).toEqual(['f2 f1 n1 H']);
    expect(w.told('S#a')).toEqual(['f2 f1 n1 H']);
    nodes(w.h).create({ id: 'n3' }, under('folder', 'f2'));
    nodes(w.h).set('n2', 'x', 1);
    await w.flush();
    expect(w.told('S').length).toBe(1);
    col(w.h, 'folder').move('f1', { parent: home('H') });
    await w.flush();
    expect(w.told('S').slice(1)).toEqual(['f2 f1 H']);
    expect(w.told('S#a').slice(1)).toEqual(['f2 f1 H']);
    for (const p of [w.s, w.a]) {
      expect(ids(p)).toBe('n1 n2 n3');
      // n1 isn't above them any more.
      expect(p.tree.isDescendant('n2', 'n1')).toBe(false);
    }
    nodes(w.h).remove('n1');
    await w.flush();
    for (const p of [w.s, w.a]) expect(ids(p)).toBe('n2 n3');
  });

  it.each(['f1', 'f2'])('out of what is granted it goes, and comes back (with %s)', async (f) => {
    const w = await world('node');
    col(w.h, 'folder').move(f, { parent: home('H') });
    await w.flush();
    for (const p of [w.s, w.a]) expect(ids(p)).toBe('n1');
    col(w.h, 'folder').move(f, under('node', 'n1'));
    nodes(w.h).set('n2', 'x', 3);
    await w.flush();
    for (const p of [w.s, w.a]) expect(nodes(p).get('n2')?.x).toBe(3);
  });

  it('out of what a tab subscribes to, and back, while its server has it all along', async () => {
    const w = await world();
    const b = w.peer('S#b');
    w.join(w.s, b);
    nodes(w.h).create({ id: 'n9' });
    void b.subscribe({ types: ['node'], root: { rtype: 'node', id: 'n1' } });
    await w.flush();
    expect(ids(b)).toBe('n1 n2');
    col(w.h, 'folder').move('f1', under('node', 'n9'));
    await w.flush();
    expect(ids(b)).toBe('n1');
    expect(ids(w.a)).toBe('n1 n2 n9');
    nodes(w.h).set('n2', 'x', 8);
    col(w.h, 'folder').move('f1', under('node', 'n1'));
    await w.flush();
    expect(ids(b)).toBe('n1 n2');
    expect(nodes(b).get('n2')?.x).toBe(8);
  });

  it('removed with the parent, and brought back with it', async () => {
    const w = await world();
    col(w.h, 'folder').remove('f1');
    await w.flush();
    for (const p of [w.s, w.a]) expect(ids(p)).toBe('n1');
    w.h.undo();
    await w.flush();
    nodes(w.h).set('n2', 'x', 4);
    await w.flush();
    for (const p of [w.s, w.a]) expect(nodes(p).get('n2')?.x).toBe(4);
  });

  it('after a gap in the link', async () => {
    const w = await world();
    w.hs.disconnect();
    await w.flush();
    col(w.h, 'folder').move('f2', { parent: home('H') });
    nodes(w.h).create({ id: 'n3' }, under('folder', 'f2'));
    w.hs.connect();
    await w.flush();
    nodes(w.h).set('n3', 'x', 1);
    nodes(w.h).set('n2', 'x', 1);
    await w.flush();
    for (const p of [w.s, w.a]) {
      expect(ids(p)).toBe('n1 n2 n3');
      expect(nodes(p).all().filter((d) => d.x === 1).length).toBe(2);
      expect(p.tree.isDescendant('n2', 'n1')).toBe(false);
    }
  });

  it('ids no grant covers aren’t told, only whose home it is', async () => {
    const w = net();
    const [h, s] = ['H', 'S'].map(w.peer);
    fill(h);
    h.grants.grant(atNode('n2', 'S', ['node'], RUCD, 'node'));
    w.join(h, s);
    void s.subscribe({ types: ['node'] });
    await w.flush();
    nodes(h).create({ id: 'n3' }, under('node', 'n2'));
    await w.flush();
    expect(ids(s)).toBe('n2 n3');
    // (Its own parent is part of the document.)
    expect(w.told('S')).toEqual(['f2 H']);
    expect(JSON.stringify(w.got.S)).not.toContain('"f1"');
  });

  it('only who speaks for the home can say it', async () => {
    const w = await world();
    const t = w.peer('T');
    t.grants.grant(atHome('T', 'S', ['node'], RUCD));
    t.grants.grant(atHome('H', 'S', ['node'], RUCD));
    w.join(t, w.s);
    await w.flush();
    const say = (of: string, ...up: [string, string][]) =>
      w.s['core'].linking.onMessage('T', {
        t: 'above',
        docs: [{ of: { rtype: 'folder', id: of }, up: up.map(([rtype, id]) => ({ rtype, id })) }],
      });
    const op = (id: string, parent: string, x: number) =>
      w.s['core'].linking.onMessage('T', {
        t: 'op', op: 'upsert', rtype: 'node', id, data: { id, x }, ch: 'committed', origin: 'T',
        v: { t: Date.now() + 50, c: 0, n: 'T' }, at: { parent: { rtype: 'folder', id: parent }, order: 'V' },
      });
    say('f2', ['home', 'T']);
    say('f1', ['home', 'S']);
    say('f9', ['home', 'H']);
    say('f8', ['folder', 'f7']);
    say('f8');
    // A tab's own home is the tab's to know.
    w.a['core'].linking.onMessage('S', {
      t: 'above',
      docs: [{ of: { rtype: 'folder', id: 'f8' }, up: [{ rtype: 'home', id: 'S#a' }] }],
    });
    for (const p of [w.s, w.a])
      expect([...p['core'].unitLegs.hiddenAbove.keys()].sort()).toEqual(['f1', 'f2', 'n1']);
    op('n2', 'f2', 9);
    for (const f of ['f9', 'f8', 'f6']) op(`in ${f}`, f, 9);
    await w.flush();
    expect(ids(w.s)).toBe('n1 n2');
    expect(nodes(w.s).get('n2')?.x).toBe(0);
    // Its own.
    say('t1', ['home', 'T']);
    op('nt', 't1', 1);
    await w.flush();
    expect(ids(w.s)).toBe('n1 n2 nt');
  });
});
