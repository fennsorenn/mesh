/**
 * Two-peer integration over the loopback transport: A is the durable
 * authority (with a fake-DB persistence tap), B a subscriber with a write
 * grant — the symmetric collab case from the design doc.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Collection } from '../src/collection.js';
import type { AppliedChange } from '../src/replica.js';
import type { MeshTransport } from '../src/transport.js';
import { home, homeParent, RUCD, placed, placedModels } from './grantShapes.js';
import { colOf, type Decls } from './declare.js';

const TYPES: Decls = {
  node: {},
  stream: { channels: ['preview'], parents: ['node'] },
};
const MODELS = placedModels(TYPES);

interface Node {
  id: string;
  name: string;
  parentId?: string | null;
  pos?: { x: number; y: number };
  val?: number;
  [k: string]: unknown;
}

interface Rig {
  a: MeshPeer;
  b: MeshPeer;
  na: Collection<Node>;
  nb: Collection<Node>;
  db: Map<string, Node>; // A's fake persistence
  flush: () => Promise<void>;
  disconnect: () => void;
  connect: () => void;
}

/** Delay the acks A sends (a slow decider), everything else unchanged. */
function delayAcks(t: MeshTransport, ms: number): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        peerConnected: (peerId, link) =>
          h.peerConnected(peerId, {
            ...link,
            send: (msg) =>
              msg.t === 'ack'
                ? void setTimeout(() => link.send(msg), ms)
                : link.send(msg),
          }),
      }),
    stop: () => t.stop(),
  };
}

function rig(opts?: {
  validateA?: (data: unknown) => Node;
  subChannels?: string[];
  ackDelayMs?: number;
}): Rig {
  const lb = createLoopbackPair('A', 'B');
  const a = createMeshPeer({
    models: placedModels({ ...TYPES, node: { validate: opts?.validateA } }),
    identity: { peerId: 'A' },
    transports: [opts?.ackDelayMs ? delayAcks(lb.a, opts.ackDelayMs) : lb.a],
    ackTimeoutMs: 60,
  });
  const b = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'B' },
    transports: [lb.b],
    ackTimeoutMs: 60,
  });
  const parent = (n: Node) =>
    n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
  const na = placed<Node>(a, 'node', { parent });
  const nb = placed<Node>(b, 'node', { parent });

  const db = new Map<string, Node>();
  na.onCommitted((c: AppliedChange<Node>) => {
    if (c.op === 'remove') db.delete(c.id);
    else db.set(c.id, c.doc as Node);
  });

  a.grants.grant({
    grantee: 'B',
    root: home('A'),
    types: ['node'],
    rights: RUCD,
  });

  return {
    a,
    b,
    na,
    nb,
    db,
    flush: lb.flush,
    disconnect: lb.disconnect,
    connect: lb.connect,
  };
}

const subAll = (channels?: string[]) => ({ types: ['node'], channels });

describe('mesh peer pair', () => {
  it('subscribe delivers a snapshot, then live ops', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'first' });
    await r.b.subscribe(subAll());
    expect(r.nb.get('n1')?.name).toBe('first');

    r.na.set('n1', 'name', 'renamed');
    r.na.create({ id: 'n2', name: 'second' });
    await r.flush();
    expect(r.nb.get('n1')?.name).toBe('renamed');
    expect(r.nb.get('n2')?.name).toBe('second');
  });

  it('snapshot carries tombstones (deletions survive late join)', async () => {
    const r = rig();
    r.na.create({ id: 'gone', name: 'x' });
    r.na.remove('gone');
    // B has a stale copy from an out-of-band path; the snapshot must kill it.
    await r.b.subscribe(subAll());
    expect(r.nb.get('gone')).toBeUndefined();
  });

  it('granted subscriber writes converge AND persist on the authority', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'orig', pos: { x: 0, y: 0 } });
    await r.b.subscribe(subAll());

    const h = r.nb.update('n1', { name: 'edited-by-B' });
    expect(r.nb.get('n1')?.name).toBe('edited-by-B'); // optimistic
    const outcome = await h.ack;
    expect(outcome.status).toBe('acked');
    await r.flush();
    expect(r.na.get('n1')?.name).toBe('edited-by-B');
    expect(r.db.get('n1')?.name).toBe('edited-by-B'); // tap ran
  });

  it('REST-style local write on the authority resolves synchronously-ish and persists', async () => {
    const r = rig();
    const h = r.na.create({ id: 'n1', name: 'via-rest' });
    expect((await h.ack).status).toBe('acked');
    expect(r.db.get('n1')?.name).toBe('via-rest');
  });

  it("authority corrections supersede the writer's optimistic value", async () => {
    const r = rig({
      validateA: (data) => {
        const d = data as Node;
        return { ...d, val: Math.min(d.val ?? 0, 1) }; // clamp
      },
    });
    await r.b.subscribe(subAll());

    const h = r.nb.create({ id: 'n1', name: 'n', val: 5 });
    expect(r.nb.get('n1')?.val).toBe(5); // optimistic
    const outcome = await h.ack;
    expect(outcome.status).toBe('corrected');
    await r.flush();
    expect(r.nb.get('n1')?.val).toBe(1); // converged on the clamp
    expect(r.na.get('n1')?.val).toBe(1);
    expect(r.db.get('n1')?.val).toBe(1);
  });

  it('rejections roll back and converge on the authority value', async () => {
    const r = rig({
      validateA: (data) => {
        const d = data as Node;
        if (d.name === 'bad') throw new Error('name not allowed');
        return d;
      },
    });
    r.na.create({ id: 'n1', name: 'good' });
    await r.b.subscribe(subAll());

    const h = r.nb.set('n1', '', { id: 'n1', name: 'bad' });
    expect(r.nb.get('n1')?.name).toBe('bad'); // optimistic
    const outcome = await h.ack;
    expect(outcome.status).toBe('rejected');
    expect(r.nb.get('n1')?.name).toBe('good'); // rolled back + converged
    expect(r.na.get('n1')?.name).toBe('good');
  });

  it('gates guarded writes while the authority is down', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'x' });
    await r.b.subscribe(subAll());
    r.disconnect();
    // n1 hangs off A's home, so A decides it; with no peer-wide upstream,
    // only the per-document question can say A is out of reach.
    expect(r.nb.canWrite('n1')).toBe(false);
    const outcome = await r.nb.update('n1', { name: 'nope' }).ack;
    expect(outcome).toMatchObject({
      status: 'rejected',
      reason: 'authority-offline',
    });
    expect(r.nb.get('n1')?.name).toBe('x'); // never applied
  });

  it('ack timeout reverts the optimistic write (recency-gated)', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'before' });
    await r.b.subscribe(subAll());

    const h = r.nb.update('n1', { name: 'lost' }); // passes the gate…
    r.disconnect(); // …but the op dies on the wire
    expect(r.nb.get('n1')?.name).toBe('lost'); // optimistic
    const outcome = await h.ack;
    expect(outcome.status).toBe('reverted');
    expect(r.nb.get('n1')?.name).toBe('before');
  });

  it('a late ack converges a write the timeout already reverted', async () => {
    const r = rig({ ackDelayMs: 150 }); // acks take longer than B's 60 ms timeout
    r.na.create({ id: 'n1', name: 'before' });
    await r.b.subscribe(subAll());

    const h = r.nb.update('n1', { name: 'slow' });
    expect((await h.ack).status).toBe('reverted');
    expect(r.nb.get('n1')?.name).toBe('before'); // rolled back…
    expect(r.na.get('n1')?.name).toBe('slow'); // …but the decider took it
    await new Promise((res) => setTimeout(res, 200));
    expect(r.nb.get('n1')?.name).toBe('slow'); // the late ack converged B
  });

  it('a late correction converges on the corrected document', async () => {
    const r = rig({
      ackDelayMs: 150,
      validateA: (data) => {
        const d = data as Node;
        return (d.val ?? 0) > 1 ? { ...d, val: 1 } : d;
      },
    });
    r.na.create({ id: 'n1', name: 'x', val: 0 });
    await r.b.subscribe(subAll());

    const h = r.nb.update('n1', { val: 5 });
    expect((await h.ack).status).toBe('reverted');
    expect(r.na.get('n1')?.val).toBe(1);
    await new Promise((res) => setTimeout(res, 200));
    expect(r.nb.get('n1')?.val).toBe(1);
  });

  it('a late ack keeps a newer write made on top', async () => {
    const r = rig({ ackDelayMs: 150 });
    r.na.create({ id: 'n1', name: 'before' });
    await r.b.subscribe(subAll());

    const h = r.nb.update('n1', { name: 'slow' });
    expect((await h.ack).status).toBe('reverted');
    r.na.update('n1', { name: 'newer' });
    await new Promise((res) => setTimeout(res, 200));
    expect(r.na.get('n1')?.name).toBe('newer');
    expect(r.nb.get('n1')?.name).toBe('newer');
  });

  it('ephemeral channel: overlays flow, nothing persists, committed clears', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'x', pos: { x: 0, y: 0 } });
    await r.b.subscribe(subAll());

    r.nb.set('n1', 'pos', { x: 9, y: 9 }, { channel: 'preview' });
    await r.flush();
    expect(r.na.get('n1')?.pos).toEqual({ x: 9, y: 9 }); // overlay visible
    expect(r.na.replica.raw('n1')?.pos).toEqual({ x: 0, y: 0 }); // not retained
    expect(r.db.get('n1')?.pos).toEqual({ x: 0, y: 0 }); // tap never ran

    const h = r.nb.set('n1', 'pos', { x: 5, y: 5 }); // landing write
    await h.ack;
    await r.flush();
    expect(r.na.replica.raw('n1')?.pos).toEqual({ x: 5, y: 5 });
    expect(r.db.get('n1')?.pos).toEqual({ x: 5, y: 5 });
  });

  it('committed-only subscriptions never see preview traffic', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'x', pos: { x: 0, y: 0 } });
    await r.b.subscribe(subAll(['committed']));

    r.na.set('n1', 'pos', { x: 7, y: 7 }, { channel: 'preview' });
    await r.flush();
    expect(r.nb.get('n1')?.pos).toEqual({ x: 0, y: 0 }); // preview filtered

    r.na.set('n1', 'pos', { x: 2, y: 2 }); // committed still arrives
    await r.flush();
    expect(r.nb.get('n1')?.pos).toEqual({ x: 2, y: 2 });
  });

  it('removes propagate and tombstone the subscriber replica', async () => {
    const r = rig();
    r.na.create({ id: 'n1', name: 'x' });
    await r.b.subscribe(subAll());
    expect(r.nb.get('n1')).toBeDefined();

    await r.nb.remove('n1').ack;
    await r.flush();
    expect(r.nb.get('n1')).toBeUndefined();
    expect(r.na.get('n1')).toBeUndefined();
    expect(r.db.has('n1')).toBe(false);
  });

  it('tree reads work over the containment feed', async () => {
    const r = rig();
    r.na.create({ id: 'root', name: 'root', parentId: null });
    r.na.create({ id: 'c1', name: 'child1', parentId: 'root' });
    r.na.create({ id: 'g1', name: 'grandchild', parentId: 'c1' });
    expect(r.na.children('root').map((n) => n.id)).toEqual(['c1']);
    expect(
      r.na
        .subtree('root')
        .map((n) => n.id)
        .sort()
    ).toEqual(['c1', 'g1', 'root']);
  });

  it('ungranted peers get nothing: no source, no data', async () => {
    const lb = createLoopbackPair('A', 'C');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const c = createMeshPeer({ models: MODELS, identity: { peerId: 'C' }, transports: [lb.b] });
    // Both hang off A's home: C's write is A's to decide.
    const na = placed<Node>(a, 'node', { parent: homeParent('A') });
    const nc = placed<Node>(c, 'node', { parent: homeParent('A') });
    na.create({ id: 'n1', name: 'secret' });
    let resolved = false;
    void c.subscribe(subAll()).then(() => (resolved = true));
    await lb.flush();
    expect(resolved).toBe(false);
    expect(nc.get('n1')).toBeUndefined();
    // Not even asked: C knows of no grant, so A is no source for it.
    expect((await nc.create({ id: 'n2', name: 'x' }).ack).status).toBe(
      'rejected'
    );
    expect(na.get('n2')).toBeUndefined();
  });

  it('hydration puts restore stamps and skip the tap', async () => {
    const r = rig();
    r.na.put({ id: 'h1', name: 'from-db' }, { v: { t: 100, c: 0, n: 'A' } });
    expect(r.na.get('h1')?.name).toBe('from-db');
    expect(r.db.has('h1')).toBe(false); // tap skipped: data came FROM the db
    // A stale remote write older than the restored stamp must lose.
    expect(
      r.na.replica.upsert(
        'h1',
        { id: 'h1', name: 'stale' },
        { t: 50, c: 0, n: 'B' },
        { origin: 'B', channel: 'committed' }
      )
    ).toBeNull();
  });
});

describe('one-way place (read grant + subscribe, no write rights)', () => {
  function placeRig() {
    const lb = createLoopbackPair('O', 'R');
    const o = createMeshPeer({ models: MODELS, identity: { peerId: 'O' }, transports: [lb.a] });
    const r = createMeshPeer({ models: MODELS, identity: { peerId: 'R' }, transports: [lb.b] });
    const parent = (n: Node) =>
      n.parentId ? { rtype: 'node', id: n.parentId } : home('O');
    const no = placed<Node>(o, 'node', { parent });
    const nr = placed<Node>(r, 'node', { parent });
    no.create({ id: 'obj', name: 'avatar', parentId: null });
    no.create({ id: 'limb', name: 'arm', parentId: 'obj' });
    o.grants.grant({
      grantee: 'R',
      root: { rtype: 'node', id: 'obj' },
      types: ['node', 'stream'],
      rights: { read: true },
    });
    return { o, r, no, nr, flush: lb.flush };
  }

  it("owner's docs + live edits flow; the receiver's writes never reach back", async () => {
    const t = placeRig();
    await t.r.subscribe({
      types: ['node', 'stream'],
      root: { rtype: 'node', id: 'obj' },
    });
    expect(t.nr.get('limb')?.name).toBe('arm'); // snapshot

    t.no.set('limb', 'name', 'leg'); // live op rides the subscription
    await t.flush();
    expect(t.nr.get('limb')?.name).toBe('leg');

    // Receiver-local write: applies locally (its own replica is its business)
    // but the owner has no subscription to R and R holds no write grant — the
    // op must not land on O.
    t.nr.set('limb', 'name', 'rogue');
    await t.flush();
    expect(t.no.get('limb')?.name).toBe('leg');
  });
});

describe('pure-stream collections (preview-only, routed by containment)', () => {
  it("frames under a node ride subtree subscriptions", async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ models: MODELS, identity: { peerId: 'B' }, transports: [lb.b] });
    const parent = (n: Node) =>
      n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
    const na = placed<Node>(a, 'node', { parent });
    placed<Node>(b, 'node', { parent });
    interface Frame {
      id: string;
      kind: string;
      [k: string]: unknown;
    }
    const sa = colOf<Frame>(a, 'stream');
    const sb = colOf<Frame>(b, 'stream');
    const under = (id: string) => ({
      channel: 'preview',
      parent: { rtype: 'node', id },
    });
    const seen: Frame[] = [];
    sb.observe('**', (c) => {
      if (c.doc) seen.push(c.doc);
    });

    na.create({ id: 'root', name: 'scene', parentId: null });
    na.create({ id: 'avatar', name: 'av', parentId: 'root' });
    a.grants.grant({
      grantee: 'B',
      root: { rtype: 'node', id: 'root' },
      types: ['node', 'stream'],
      rights: { read: true },
    });
    await b.subscribe({
      types: ['node', 'stream'],
      root: { rtype: 'node', id: 'root' },
    });

    // A frame has its own id and names its node as parent: containment
    // routes it through the subtree subscription; nothing is retained.
    sa.create({ id: 'stream:avatar', kind: 'pose' }, under('avatar'));
    await lb.flush();
    expect(seen.map((f) => f.kind)).toEqual(['pose']);
    // Delivered to observers, not kept: with no retained channel there is no
    // document for an overlay to preview.
    expect(sb.get('stream:avatar')).toBeUndefined();
    expect(sb.replica.raw('stream:avatar')).toBeUndefined();

    // A frame OUTSIDE the granted subtree never crosses.
    na.create({ id: 'elsewhere', name: 'e', parentId: null });
    sa.create({ id: 'stream:elsewhere', kind: 'x' }, under('elsewhere'));
    await lb.flush();
    expect(seen).toHaveLength(1);
  });
});

describe('relay carries the validated (localized) doc to subscribers', () => {
  it('a re-scoped field reaches a plain subscriber, not the raw sender value', async () => {
    // B mounts A's content (re-scoping projectId on receive — the collab
    // localization), and T (B's "tab") subscribes to B. T must see B's
    // re-scoped projectId, not A's.
    const ab = createLoopbackPair('A', 'B');
    const bt = createLoopbackPair('B', 'T');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [ab.a] });
    const b = createMeshPeer({
      models: placedModels({
        ...TYPES,
        node: {
          validate: (data) => ({ ...(data as Doc), projectId: 'B-proj' }),
        },
      }),
      identity: { peerId: 'B' },
      transports: [ab.b],
    });
    const t = createMeshPeer({ models: MODELS, identity: { peerId: 'T' }, transports: [bt.b] });
    b.addTransport(bt.a);

    interface Doc {
      id: string;
      projectId: string;
      parentId?: string | null;
      [k: string]: unknown;
    }
    const parent = (d: Doc) =>
      d.parentId ? { rtype: 'node', id: d.parentId } : home('A');
    const na = placed<Doc>(a, 'node', { parent });
    // B re-scopes every incoming doc's projectId to 'B-proj' (the collab localize).
    const nb = placed<Doc>(b, 'node', { parent });
    const nt = placed<Doc>(t, 'node', { parent });

    // A grants B (collab subtree), B grants T (its tab — full rights).
    a.grants.grant({
      grantee: 'B',
      root: home('A'),
      types: ['node', 'stream'],
      rights: { read: true },
    });
    // B lets T do everything with what it holds of A's tree.
    b.grants.grant({
      grantee: 'T',
      root: home('A'),
      types: ['node'],
      rights: RUCD,
    });
    await t.subscribe({ types: ['node'] });
    await b.subscribe({ types: ['node'] });

    // A creates a node with A's project id; it flows A → B (re-scope) → T.
    na.create({ id: 'n1', projectId: 'A-proj', parentId: null });
    await ab.flush();
    await bt.flush();

    expect(nb.get('n1')?.projectId).toBe('B-proj'); // B localized
    // The bug: T received A-proj (raw env) and a projectId-gating consumer
    // dropped it. The fix relays B's validated doc, so T sees B-proj.
    expect(nt.get('n1')?.projectId).toBe('B-proj');

    a.close();
    b.close();
    t.close();
  });
});

describe('peer clock sync', () => {
  it('converges on an injected skew and translates timestamps both ways', async () => {
    const lb = createLoopbackPair('A', 'B');
    const SKEW = 5000; // B's wall clock runs 5s ahead of A's
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'B' },
      transports: [lb.b],
      now: () => Date.now() + SKEW,
    });
    await lb.flush(); // connect handshake + first ping/pong exchange
    try {
      // Loopback rtt is ~0, so a single sample is already tight.
      expect(Math.abs(a.clockOffset('B') - SKEW)).toBeLessThan(50);
      expect(Math.abs(b.clockOffset('A') + SKEW)).toBeLessThan(50); // symmetric
      // A timestamp taken on B maps back into A's frame (and round-trips).
      const tOnB = Date.now() + SKEW;
      expect(Math.abs(a.toLocalTime('B', tOnB) - Date.now())).toBeLessThan(50);
      expect(a.toPeerTime('B', a.toLocalTime('B', tOnB))).toBe(tOnB);
      expect(a.clockRtt('B')).toBeGreaterThanOrEqual(0);
    } finally {
      a.close();
      b.close();
    }
  });

  it('falls back to offset 0 for unknown peers', () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    expect(a.clockOffset('nobody')).toBe(0);
    expect(a.toLocalTime('nobody', 123)).toBe(123);
    a.close();
  });
});

describe('tombstone scoping + epoch reset', () => {
  const parent = (n: Node) =>
    n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
  const subtreeSub = (rootId: string) => ({
    types: ['node', 'stream'],
    root: { rtype: 'node', id: rootId },
  });
  const subtreeGrant = (grantee: string, rootId: string) => ({
    grantee,
    root: { rtype: 'node', id: rootId },
    types: ['node'],
    rights: RUCD,
  });

  it("a snapshot's out-of-scope tombstones can't kill docs of another subtree", async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ models: MODELS, identity: { peerId: 'B' }, transports: [lb.b] });
    const na = placed<Node>(a, 'node', { parent });
    const nb = placed<Node>(b, 'node', { parent });

    // B independently holds scene X (e.g. a preserved copy of a dissolved
    // collaboration) with the SAME ids A once had and has since deleted.
    nb.put(
      { id: 'x-root', name: 'X', parentId: null },
      { v: { t: 10, c: 0, n: 'B' } }
    );
    nb.put(
      { id: 'x-child', name: 'xc', parentId: 'x-root' },
      { v: { t: 10, c: 0, n: 'B' } }
    );
    // A's tombstones for those ids are NEWER than B's docs.
    na.putTombstone('x-root', { t: 99, c: 0, n: 'A' });
    na.putTombstone('x-child', { t: 99, c: 0, n: 'A' });
    // A also serves an unrelated scene Y that B now subscribes to.
    na.create({ id: 'y-root', name: 'Y', parentId: null });
    na.create({ id: 'y-child', name: 'yc', parentId: 'y-root' });
    a.grants.grant(subtreeGrant('B', 'y-root'));

    await b.subscribe(subtreeSub('y-root'));
    expect(nb.get('y-child')?.name).toBe('yc'); // snapshot delivered Y
    // The coarse tombstone set for X rode the snapshot but is OUT of the
    // subscription's scope — B's X docs must survive.
    expect(nb.get('x-root')?.name).toBe('X');
    expect(nb.get('x-child')?.name).toBe('xc');
  });

  it('in-scope snapshot tombstones still propagate (offline-delete reconcile)', async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ models: MODELS, identity: { peerId: 'B' }, transports: [lb.b] });
    const na = placed<Node>(a, 'node', { parent });
    const nb = placed<Node>(b, 'node', { parent });

    // Shared scene S on both sides; A deleted a child while B was offline.
    na.create({ id: 's-root', name: 'S', parentId: null });
    nb.put(
      { id: 's-root', name: 'S', parentId: null },
      { v: { t: 10, c: 0, n: 'A' } }
    );
    nb.put(
      { id: 's-gone', name: 'dead', parentId: 's-root' },
      { v: { t: 10, c: 0, n: 'A' } }
    );
    // Hydrated with the ancestry a durable peer persists next to the stamp —
    // the subtree grant can only be checked against where the entity WAS.
    na.putTombstone('s-gone', { t: 99, c: 0, n: 'A' }, ['s-root']);
    a.grants.grant(subtreeGrant('B', 's-root'));

    await b.subscribe(subtreeSub('s-root'));
    expect(nb.get('s-gone')).toBeUndefined(); // in-scope tombstone applied
    expect(nb.get('s-root')?.name).toBe('S');
  });

  it('clearTombstone voids a deletion so older-stamped state applies again', () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const na = placed<Node>(a, 'node', { parent });

    na.put(
      { id: 'n1', name: 'v1', parentId: null },
      { v: { t: 10, c: 0, n: 'A' } }
    );
    na.remove('n1'); // fresh-stamped tombstone — re-put with the old stamp loses
    na.put(
      { id: 'n1', name: 'v1', parentId: null },
      { v: { t: 10, c: 0, n: 'A' } }
    );
    expect(na.get('n1')).toBeUndefined();
    expect(na.replica.tombstones().some((t) => t.id === 'n1')).toBe(true);

    expect(na.clearTombstone('n1')).toBe(true); // epoch reset
    na.put(
      { id: 'n1', name: 'v1', parentId: null },
      { v: { t: 10, c: 0, n: 'A' } }
    );
    expect(na.get('n1')?.name).toBe('v1');
    expect(na.replica.tombstones().some((t) => t.id === 'n1')).toBe(false); // not re-exported
  });
});

describe('snapshot relay (subscribe-through topology)', () => {
  it("a server's tabs receive docs the server itself got via snapshot", async () => {
    // T(tab) — S(server) — O(owner): T subscribes to S first; S then
    // subscribes to O. O's snapshot must flow through to T.
    const st = createLoopbackPair('S', 'S#t');
    const so = createLoopbackPair('S', 'O');
    const s = createMeshPeer({ models: MODELS, identity: { peerId: 'S' }, transports: [st.a] });
    const t = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S#t' },
      transports: [st.b],
    });
    const o = createMeshPeer({ models: MODELS, identity: { peerId: 'O' }, transports: [so.b] });
    s.addTransport(so.a);

    const parent = (n: Node) =>
      n.parentId ? { rtype: 'node', id: n.parentId } : home('O');
    const ns = placed<Node>(s, 'node', { parent });
    const nt = placed<Node>(t, 'node', { parent });
    const no = placed<Node>(o, 'node', { parent });

    no.create({ id: 'obj', name: 'shared', parentId: null });
    // S lets its tabs do everything with what it holds: what O shares with
    // S sits under S's share document for it, in S's home.
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: RUCD,
    });
    o.grants.grant({
      grantee: 'S',
      root: { rtype: 'node', id: 'obj' },
      types: ['node', 'stream'],
      rights: { read: true },
    });

    await t.subscribe(subAll()); // tab first — replica empty
    expect(nt.get('obj')).toBeUndefined();

    await s.subscribe({
      types: ['node', 'stream'],
      root: { rtype: 'node', id: 'obj' },
    });
    expect(ns.get('obj')?.name).toBe('shared');
    await st.flush();
    await so.flush();
    expect(nt.get('obj')?.name).toBe('shared'); // snapshot relayed onward
  });
});

describe('subtree-scoped collab (grant on a root, not the rtype)', () => {
  it('admits creates of brand-new children under the granted subtree', async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ models: MODELS, identity: { peerId: 'B' }, transports: [lb.b] });
    const parent = (n: Node) =>
      n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
    const na = placed<Node>(a, 'node', { parent });
    const nb = placed<Node>(b, 'node', { parent });
    const db = new Map<string, Node>();
    na.onCommitted((c) => {
      if (c.op === 'remove') db.delete(c.id);
      else db.set(c.id, c.doc as Node);
    });

    na.create({ id: 'root', name: 'scene', parentId: null });
    na.create({ id: 'child', name: 'existing', parentId: 'root' });
    // Subtree grant — like a collab-scene link, NOT an entityId '*' grant.
    a.grants.grant({
      grantee: 'B',
      root: { rtype: 'node', id: 'root' },
      types: ['node', 'stream'],
      rights: RUCD,
    });
    await b.subscribe({
      types: ['node', 'stream'],
      root: { rtype: 'node', id: 'root' },
    });
    expect(nb.get('child')?.name).toBe('existing'); // snapshot covered subtree

    // The bug-3 case: a brand-new id, unknown to A's containment index, is
    // admitted because its parent reference places it inside the grant.
    const h = nb.create({ id: 'c-new', name: 'made-by-B', parentId: 'child' });
    expect((await h.ack).status).toBe('acked');
    expect(na.get('c-new')?.name).toBe('made-by-B');
    expect(db.get('c-new')?.name).toBe('made-by-B');

    // …and a create OUTSIDE the subtree is still denied.
    const h2 = nb.create({ id: 'rogue', name: 'nope', parentId: null });
    const outcome = await h2.ack;
    expect(outcome.status).not.toBe('acked');
    expect(na.get('rogue')).toBeUndefined();
    expect(db.has('rogue')).toBe(false);
  });
});
