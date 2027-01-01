/**
 * The collab shape for tests: author A holds `space` (with `inner` and
 * `leaf` under it) and grants server S one grant on it with every right,
 * which by the root rule leaves out deleting the space itself. S holds a
 * share document for it and mounts it; its tab T reads what S holds. C is
 * another server S may be linked to.
 */
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { shareIdFor } from '../src/sync.js';
import { createMeshPeer } from '../src/peer.js';
import type { WriteOutcome } from '../src/collection.js';
import { SHARE_RTYPE, type ShareDoc } from '../src/share.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage } from '../src/wire.js';
import { home, placed } from './grantShapes.js';
import { declare } from './declare.js';

export interface Doc {
  id: string;
  p?: string;
  name?: string;
  [k: string]: unknown;
}

const ALL = { read: true, update: true, create: true, delete: true };
/** Top-level documents hang off the home named in `home` (A's by default). */
const parent = (d: Doc) =>
  d.p ? { rtype: 'doc', id: d.p } : home(String(d.home ?? 'A'));
export const space = { types: ['doc'], root: { rtype: 'doc', id: 'space' } };
/** A document with `components.remoteRef` mounts the doc it names (as
 *  vspark's scene_node model does). */
const mountOf = (d: Doc) => {
  const r = (d.components as { remoteRef?: Record<string, string> })?.remoteRef;
  return r
    ? { home: r.ownerPeerId, root: { rtype: 'doc', id: r.remoteObjectId } }
    : null;
};

export function recording(t: MeshTransport, log: MeshMessage[]): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          log.push(msg);
          h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

export const writes = (log: MeshMessage[]) =>
  log.filter((m) => m.t === 'op' || m.t === 'tx');

export async function settle(
  handles: { ack: Promise<WriteOutcome> }[],
  flush: () => Promise<void>
): Promise<WriteOutcome[]> {
  const all = Promise.all(handles.map((h) => h.ack));
  await flush();
  return all;
}

/** The share document server S holds for A's space. */
export const SHARE_ID = shareIdFor('A', 'space');

/** Author A holds `space` (with `inner` and `leaf` under it) and grants
 *  server S the collab shape: one grant on the space with every right, which
 *  by the root rule leaves out deleting the space itself. The delivery makes
 *  S a share document for it; S mounts it with a document of its own home
 *  (`mountId`, see `mount`), which subscribes the share. S's tab T reads
 *  what S holds under S's ordinary grant on its home (the share documents
 *  included), the space through its share. `mount: false` leaves the space
 *  unmounted. */
export async function linked(opts: { mount?: boolean; withC?: boolean } = {}) {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const as = link('A', 'S');
  const st = link('S', 'S#t');
  const sc = link('S', 'C');
  const atA: MeshMessage[] = [];
  const atT: MeshMessage[] = [];
  const models = declare({
    note: {},
    doc: { mountOf, parents: ['home', 'doc', 'scene'] },
  });
  const a = createMeshPeer({
    models,
    identity: { peerId: 'A' },
    transports: [recording(as.a, atA)],
    ackTimeoutMs: 500,
  });
  const s = createMeshPeer({
    models,
    identity: { peerId: 'S' },
    transports: [as.b, st.a, ...(opts.withC ? [sc.a] : [])],
    ackTimeoutMs: 500,
  });
  const t = createMeshPeer({
    models,
    identity: { peerId: 'S#t' },
    transports: [recording(st.b, atT)],
    ackTimeoutMs: 500,
  });
  const c = createMeshPeer({
    models,
    identity: { peerId: 'C' },
    transports: opts.withC ? [sc.b] : [],
    ackTimeoutMs: 500,
  });
  const aDocs = placed<Doc>(a, 'doc', { parent });
  const sDocs = placed<Doc>(s, 'doc', { parent });
  const tDocs = placed<Doc>(t, 'doc', { parent });
  const cDocs = placed<Doc>(c, 'doc', { parent });
  aDocs.create({ id: 'space', name: 'space' });
  aDocs.create({ id: 'inner', p: 'space', name: 'inner' });
  aDocs.create({ id: 'leaf', p: 'inner', name: 'leaf' });
  a.grants.grant({
    id: 'collab',
    grantee: 'S',
    ...space,
    rights: ALL,
    offer: { name: 'space', kind: 'scene' },
  });
  // S's own tabs: everything in S's home, its share documents included.
  s.grants.grant({
    grantee: 'S',
    root: home('S'),
    types: ['doc', SHARE_RTYPE],
    rights: ALL,
  });
  const flush = async () => {
    for (let i = 0; i < 10; i++) for (const p of pairs) await p.flush();
  };
  await flush();
  /** A mount document of S's home pointing at A's space. */
  const mount = (id = 'mount') => {
    const h = sDocs.create({
      id,
      home: 'S',
      name: id,
      components: { remoteRef: { ownerPeerId: 'A', remoteObjectId: 'space' } },
    });
    return h;
  };
  if (opts.mount !== false) mount();
  await flush();
  void t.subscribe({ types: ['doc', SHARE_RTYPE] });
  await flush();
  atA.length = 0;
  atT.length = 0;
  return {
    a,
    s,
    t,
    c,
    aDocs,
    sDocs,
    tDocs,
    cDocs,
    atA,
    atT,
    flush,
    mount,
    mountId: 'mount',
    shares: s.collection(SHARE_RTYPE),
    as,
    st,
    sc,
    close() {
      for (const p of [a, s, t, c]) p.close();
    },
  };
}
