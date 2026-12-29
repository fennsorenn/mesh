/**
 * Compatibility check on link setup (VersionMsg). Each side sends its mesh
 * protocol and models version first; a link is used only once both match.
 * Peers upgrade together — there is no feature negotiation.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import { MESH_PROTOCOL, type MeshMessage } from '../src/wire.js';
import { home, homeParent } from './grantShapes.js';

const ALL = { read: true, update: true, create: true, delete: true };
const subAll = { types: ['doc'] };

/** Rewrites what the wrapped side SENDS (to fake an older or newer peer). */
function rewriting(
  t: MeshTransport,
  map: (m: MeshMessage) => MeshMessage | null
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        peerConnected: (peer, link) =>
          h.peerConnected(peer, {
            ...link,
            send: (m) => {
              const out = map(m);
              if (out) link.send(out);
            },
          }),
      }),
    stop: () => t.stop(),
  };
}

async function pair(
  opts: {
    aModels?: string | number;
    bModels?: string | number;
    bSends?: (m: MeshMessage) => MeshMessage | null;
  } = {}
) {
  const lb = createLoopbackPair('A', 'B');
  const a = createMeshPeer({
    identity: { peerId: 'A' },
    modelsVersion: opts.aModels,
    transports: [lb.a],
  });
  const b = createMeshPeer({
    identity: { peerId: 'B' },
    modelsVersion: opts.bModels,
    transports: [opts.bSends ? rewriting(lb.b, opts.bSends) : lb.b],
  });
  const parent = homeParent('A');
  const aDocs = a.collection<{ id: string; n?: number }>('doc', { parent });
  const bDocs = b.collection<{ id: string; n?: number }>('doc', { parent });
  a.grants.grant({
    grantee: 'B',
    root: home('A'),
    types: ['doc'],
    rights: ALL,
  });
  const flush = async () => {
    for (let i = 0; i < 8; i++) await lb.flush();
  };
  await flush();
  return { a, b, aDocs, bDocs, flush, lb };
}

describe('compatibility check (version message)', () => {
  it('this mesh speaks protocol 6 (share documents)', () => {
    expect(MESH_PROTOCOL).toBe(6);
  });

  it('matching versions open the link', async () => {
    const t = await pair({ aModels: 3, bModels: '3' });
    expect(t.a.status().peers.map((p) => p.id)).toEqual(['B']);
    expect(t.a.status().incompatible).toEqual([]);
    t.aDocs.create({ id: 'd', n: 1 });
    void t.b.subscribe(subAll);
    await t.flush();
    expect(t.bDocs.get('d')).toEqual({ id: 'd', n: 1 });
  });

  it('a models mismatch keeps the link unused and reports it on both sides', async () => {
    const t = await pair({ aModels: 3, bModels: 4 });
    expect(t.a.status().peers).toEqual([]);
    expect(t.a.status().incompatible).toEqual([
      {
        id: 'B',
        reason: 'models',
        theirs: { protocol: MESH_PROTOCOL, models: '4' },
      },
    ]);
    expect(t.b.status().incompatible.map((i) => i.reason)).toEqual(['models']);
    t.aDocs.create({ id: 'd', n: 1 });
    let settled = false;
    void t.b.subscribe(subAll).then(() => (settled = true));
    await t.flush();
    expect(t.bDocs.get('d')).toBeUndefined();
    expect(settled).toBe(false);
  });

  it('another protocol version is refused', async () => {
    const t = await pair({
      bSends: (m) =>
        m.t === 'version' ? { ...m, protocol: MESH_PROTOCOL + 1 } : m,
    });
    expect(t.a.status().peers).toEqual([]);
    expect(t.a.status().incompatible[0]).toMatchObject({
      id: 'B',
      reason: 'protocol',
      theirs: { protocol: MESH_PROTOCOL + 1 },
    });
  });

  it('a peer from before the version message (talks without one) is refused', async () => {
    // An older mesh opens with `caps` and never sends a version message.
    const t = await pair({
      bSends: (m) =>
        m.t === 'version'
          ? ({ t: 'caps', caps: ['tx'] } as unknown as MeshMessage)
          : m,
    });
    expect(t.a.status().peers).toEqual([]);
    expect(t.a.status().incompatible).toEqual([
      { id: 'B', reason: 'protocol' },
    ]);
  });

  it('a reconnect after the other side upgraded opens the link', async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({
      identity: { peerId: 'A' },
      modelsVersion: 3,
      transports: [lb.a],
    });
    const bCfg = {
      identity: { peerId: 'B' },
      modelsVersion: 2,
      transports: [lb.b],
    };
    const b = createMeshPeer(bCfg);
    const flush = async () => {
      for (let i = 0; i < 8; i++) await lb.flush();
    };
    await flush();
    expect(a.status().incompatible.map((i) => i.id)).toEqual(['B']);
    lb.disconnect();
    await flush();
    expect(a.status().incompatible).toEqual([]);
    bCfg.modelsVersion = 3; // B came back upgraded
    lb.connect();
    await flush();
    expect(a.status().peers.map((p) => p.id)).toEqual(['B']);
    expect(b.status().peers.map((p) => p.id)).toEqual(['A']);
  });
});
