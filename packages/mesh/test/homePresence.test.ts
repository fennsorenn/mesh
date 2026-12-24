/**
 * Presence is the home document (dev-notes/plans/mesh-home-tree.md, design
 * point 5): a page's presence hangs off its own home, which the page (a tab)
 * decides. The tab grants its server read on its home tree; the server
 * caches it while the tab is linked and serves it on to its other
 * subscribers; the cache goes when the link drops (a short-lived home).
 * Nothing republishes: after a server restart the tab's snapshot brings the
 * presence back.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { ModelDecl } from '../src/collection.js';
import type { AppliedChange } from '../src/replica.js';
import type { MeshTransport, TransportHandlers } from '../src/transport.js';
import { HOME_RTYPE } from '../src/home.js';
import { home } from './grantShapes.js';

interface Vp {
  id: string;
  scene?: string;
}

/** `vp:<page address>` hangs off that page's home. */
const MODELS: Record<string, ModelDecl<any>> = {
  vp: {
    channels: ['runtime'],
    parent: (d: Vp) => home(d.id.slice(3)),
  },
};
const T = 'S#t';
const U = 'S#u';

async function topology(opts: { tabNow?: () => number } = {}) {
  const pairs: LoopbackPair[] = [];
  const pair = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const st1 = pair('S', T);
  const st2 = pair('S', T); // the restarted server's link to T
  const su1 = pair('S', U);
  const su2 = pair('S', U);
  const flush = async () => {
    for (let i = 0; i < 4; i++) {
      for (const p of pairs) await p.flush();
      await new Promise((r) => setTimeout(r, 20));
    }
  };
  const cfg = { models: MODELS, clockHandshakeTimeoutMs: 50 };
  const startS = (links: LoopbackPair[]) => {
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: links.map((l) => l.a),
      ...cfg,
    });
    s.collection('vp');
    // Every tab may read every page's presence (tab homes count as below
    // the server's home).
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['vp'],
      rights: { read: true },
    });
    return s;
  };
  let s = startS([st1, su1]);
  const t = createMeshPeer({
    identity: { peerId: T },
    transports: [st1.b, st2.b],
    ...cfg,
    ...(opts.tabNow ? { now: opts.tabNow } : {}),
  });
  const u = createMeshPeer({
    identity: { peerId: U },
    transports: [su1.b, su2.b],
    ...cfg,
  });
  for (const p of [t, u]) p.collection('vp');
  await flush();
  await Promise.all([t, u].map((p) => p.subscribe({ types: ['vp'] })));
  await flush();
  return {
    get s() {
      return s;
    },
    t,
    u,
    st1,
    flush,
    vp: (p: MeshPeer) => p.collection<Vp>('vp'),
    /** The server restarts: a fresh peer, nothing hydrated (runtime). */
    async restartS() {
      st1.disconnect();
      su1.disconnect();
      s.close();
      s = startS([st2, su2]);
      await flush();
    },
    close() {
      for (const p of [s, t, u]) p.close();
    },
  };
}

describe('presence on the home document', () => {
  it('a tab decides its own presence', async () => {
    const x = await topology();
    try {
      const vps = x.vp(x.t);
      vps.set(
        'vp:' + T,
        '',
        { id: 'vp:' + T, scene: 'A' },
        { channel: 'runtime' }
      );
      expect(vps.get('vp:' + T)).toMatchObject({ scene: 'A' });
      await x.flush();
      expect(x.t.deciderFor(vps, 'vp:' + T)).toBe('self');
      expect(x.s.deciderFor(x.vp(x.s), 'vp:' + T)).toBe(T);
      expect(x.t.undoStatus().canUndo).toBe(false);
    } finally {
      x.close();
    }
  });

  it('the server holds it through its cache of the tab home; a sibling sees it through the server', async () => {
    const x = await topology();
    try {
      x.vp(x.t).set(
        'vp:' + T,
        '',
        { id: 'vp:' + T, scene: 'A' },
        { channel: 'runtime' }
      );
      await x.flush();
      expect(x.vp(x.s).get('vp:' + T)).toMatchObject({ scene: 'A' });
      expect(x.vp(x.u).get('vp:' + T)).toMatchObject({ scene: 'A' });
      x.vp(x.t).set('vp:' + T, 'scene', 'B', { channel: 'runtime' });
      await x.flush();
      expect(x.vp(x.u).get('vp:' + T)).toMatchObject({ scene: 'B' });
      // The tab's home document reaches the server too.
      expect(x.s.collection(HOME_RTYPE).get(T)).toMatchObject({
        id: T,
        kind: 'client',
      });
      // The mesh's own interest is not one of the server's subscriptions.
      expect(x.s.status().subscriptions).toEqual([]);
    } finally {
      x.close();
    }
  });

  it('when the tab’s link drops, the server and the sibling forget it, with no tombstones', async () => {
    const x = await topology();
    try {
      x.vp(x.t).set(
        'vp:' + T,
        '',
        { id: 'vp:' + T, scene: 'A' },
        { channel: 'runtime' }
      );
      await x.flush();
      const seen: AppliedChange<Vp>[] = [];
      x.vp(x.u).observe('**', (c) => seen.push(c));
      x.st1.disconnect();
      await x.flush();
      for (const p of [x.s, x.u]) {
        expect(x.vp(p).get('vp:' + T)).toBeUndefined();
        expect(x.vp(p).replica.isTombstoned('vp:' + T)).toBe(false);
      }
      expect(x.s.collection(HOME_RTYPE).get(T)).toBeUndefined();
      expect(seen.map((c) => [c.op, c.dropped])).toEqual([['remove', true]]);
      // The tab still holds its own.
      expect(x.vp(x.t).get('vp:' + T)).toMatchObject({ scene: 'A' });
      // Back: the server subscribes again and the tab's snapshot brings it.
      x.st1.connect();
      await x.flush();
      expect(x.vp(x.u).get('vp:' + T)).toMatchObject({ scene: 'A' });
    } finally {
      x.close();
    }
  });

  it('after a server restart the presence comes back from the tab’s snapshot, also with the tab’s clock behind', async () => {
    const x = await topology({ tabNow: () => Date.now() - 60_000 });
    try {
      x.vp(x.t).set(
        'vp:' + T,
        '',
        { id: 'vp:' + T, scene: 'A' },
        { channel: 'runtime' }
      );
      await x.flush();
      expect(x.vp(x.u).get('vp:' + T)).toMatchObject({ scene: 'A' });
      await x.restartS();
      expect(x.vp(x.s).get('vp:' + T)).toMatchObject({ scene: 'A' });
      expect(x.vp(x.u).get('vp:' + T)).toMatchObject({ scene: 'A' });
    } finally {
      x.close();
    }
  });

  it('a new leg of the server’s cache of a tab home drops what the tab removed in the gap', async () => {
    // The server's interest in T's home gets a new leg while T stays
    // linked (the server opens another retained type the home grant names:
    // unsubscribe, then subscribe again). T removes its presence between
    // the two: no op reaches the server, so only T's complete snapshot can
    // say it is gone: the document's own home's snapshot decides.
    const models: Record<string, ModelDecl<any>> = {
      ...MODELS,
      vq: { channels: ['runtime'], parent: (d: Vp) => home(d.id.slice(3)) },
    };
    const lb = createLoopbackPair('S', T);
    let beforeSub: (() => void) | null = null;
    const tabSide: MeshTransport = {
      start: (h) =>
        lb.b.start(
          h && {
            ...h,
            message: (
              from: string,
              msg: Parameters<TransportHandlers['message']>[1]
            ) => {
              if (beforeSub && msg.t === 'sub') {
                const f = beforeSub;
                beforeSub = null;
                f();
              }
              h.message(from, msg);
            },
          }
        ),
      stop: () => lb.b.stop(),
    };
    const flush = async () => {
      for (let i = 0; i < 4; i++) {
        await lb.flush();
        await new Promise((r) => setTimeout(r, 20));
      }
    };
    const cfg = { models, clockHandshakeTimeoutMs: 50 };
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: [lb.a],
      ...cfg,
    });
    const t = createMeshPeer({
      identity: { peerId: T },
      transports: [tabSide],
      ...cfg,
    });
    try {
      s.collection('vp');
      t.collection('vp');
      t.collection('vq');
      await flush();
      t.collection<Vp>('vp').set(
        'vp:' + T,
        '',
        { id: 'vp:' + T, scene: 'A' },
        { channel: 'runtime' }
      );
      await flush();
      expect(s.collection<Vp>('vp').get('vp:' + T)).toMatchObject({
        scene: 'A',
      });
      beforeSub = () =>
        t.collection<Vp>('vp').remove('vp:' + T, { channel: 'runtime' });
      s.collection('vq');
      await flush();
      expect(beforeSub).toBeNull();
      expect(t.collection<Vp>('vp').get('vp:' + T)).toBeUndefined();
      expect(s.collection<Vp>('vp').get('vp:' + T)).toBeUndefined();
    } finally {
      s.close();
      t.close();
    }
  });
});
