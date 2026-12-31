/**
 * Compatibility check on link setup (VersionMsg). Each side sends its mesh
 * protocol and a hash of its declarations first (model.ts `declarationHash`,
 * 0.4 decision 9); a link is used only once both match.
 * Peers upgrade together — there is no feature negotiation.
 */
import { describe, expect, it } from 'vitest';
import { defineChannel } from '../src/channels.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeerConfig } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import {
  field,
  model,
  type ModelClass,
  type ModelFields,
} from '../src/model.js';
import { MESH_PROTOCOL, type MeshMessage } from '../src/wire.js';
import { declare, hashOf, type Decls } from './declare.js';
import { home, homeParent, placed, placedModels } from './grantShapes.js';

const MODELS = placedModels({ doc: {} });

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
    models: MODELS,
    identity: { peerId: 'A' },
    modelsVersion: opts.aModels,
    transports: [lb.a],
  });
  const b = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'B' },
    modelsVersion: opts.bModels,
    transports: [opts.bSends ? rewriting(lb.b, opts.bSends) : lb.b],
  });
  const parent = homeParent('A');
  const aDocs = placed<{ id: string; n?: number }>(a, 'doc', { parent });
  const bDocs = placed<{ id: string; n?: number }>(b, 'doc', { parent });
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
  it('this mesh speaks protocol 7 (places)', () => {
    expect(MESH_PROTOCOL).toBe(7);
  });

  it('matching declarations and versions open the link', async () => {
    const t = await pair({ aModels: 3, bModels: '3' });
    expect(t.a.status().peers.map((p) => p.id)).toEqual(['B']);
    expect(t.a.status().incompatible).toEqual([]);
    t.aDocs.create({ id: 'd', n: 1 });
    void t.b.subscribe(subAll);
    await t.flush();
    expect(t.bDocs.get('d')).toEqual({ id: 'd', n: 1 });
  });

  it('another app version keeps the link unused and reports it on both sides', async () => {
    const t = await pair({ aModels: 3, bModels: 4 });
    expect(t.a.status().peers).toEqual([]);
    expect(t.a.status().incompatible).toEqual([
      {
        id: 'B',
        reason: 'models',
        theirs: { protocol: MESH_PROTOCOL, models: hashOf(MODELS, '4') },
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
      models: MODELS,
      identity: { peerId: 'A' },
      modelsVersion: 3,
      transports: [lb.a],
    });
    const open = (link: typeof lb, modelsVersion: number) =>
      createMeshPeer({
        models: MODELS,
        identity: { peerId: 'B' },
        modelsVersion,
        transports: [link.b],
      });
    const old = open(lb, 2);
    const again = createLoopbackPair('A', 'B');
    const flush = async () => {
      for (let i = 0; i < 8; i++) for (const l of [lb, again]) await l.flush();
    };
    await flush();
    expect(a.status().incompatible.map((i) => i.id)).toEqual(['B']);
    lb.disconnect();
    await flush();
    expect(a.status().incompatible).toEqual([]);
    old.close();
    const b = open(again, 3); // B came back upgraded
    a.addTransport(again.a);
    await flush();
    expect(a.status().peers.map((p) => p.id)).toEqual(['B']);
    expect(b.status().peers.map((p) => p.id)).toEqual(['A']);
  });
});

describe('the declaration hash', () => {
  /** Do two peers with these declarations talk? */
  async function talk(
    a: Partial<MeshPeerConfig>,
    b: Partial<MeshPeerConfig>
  ): Promise<boolean> {
    const lb = createLoopbackPair('A', 'B');
    const open = (
      peerId: string,
      t: MeshTransport,
      cfg: Partial<MeshPeerConfig>
    ) => createMeshPeer({ identity: { peerId }, transports: [t], ...cfg });
    const pa = open('A', lb.a, a);
    const pb = open('B', lb.b, b);
    for (let i = 0; i < 4; i++) await lb.flush();
    const up = pa.status().peers.length === 1;
    expect(pb.status().peers.length === 1).toBe(up);
    expect(pa.status().incompatible.map((i) => i.reason)).toEqual(
      up ? [] : ['models']
    );
    pa.close();
    pb.close();
    return up;
  }
  const base: Decls = { a: { parents: ['home', 'b'] }, b: {} };
  const models = (more: Decls) => ({ models: declare({ ...base, ...more }) });

  it.each<[string, Decls]>([
    ['another type', { c: {} }],
    ['another allowed parent', { b: { parents: ['home', 'a'] } }],
    ['another channel', { b: { channels: ['committed'] } }],
    ['no sibling order', { b: { ordered: false } }],
    ['a load boundary', { b: { lazy: true } }],
    ['a clock field', { b: { clockFields: ['at'] } }],
    ['an abstract type', { b: { abstract: true } }],
  ])('differs for %s', async (_what, more) => {
    expect(await talk(models({}), models(more))).toBe(false);
  });

  it('differs for a field added, or of another kind', async () => {
    const plain = () => {
      @model('note')
      class Note {
        @field('uuid') id!: string;
      }
      return { models: [Note] };
    };
    const more = (kind: 'string' | 'number') => {
      @model('note')
      class Note {
        @field('uuid') id!: string;
        @field(kind) n!: unknown;
      }
      return { models: [Note] };
    };
    expect(await talk(plain(), plain())).toBe(true);
    expect(await talk(plain(), more('string'))).toBe(false);
    expect(await talk(more('number'), more('string'))).toBe(false);
  });

  it('differs for what a type extends', async () => {
    const list = (extend: boolean) => {
      @model('base')
      class Base {}
      @model('sub')
      class Sub extends (extend ? Base : Object) {}
      return { models: [Base, Sub] as ModelClass[] };
    };
    expect(await talk(list(true), list(true))).toBe(true);
    expect(await talk(list(true), list(false))).toBe(false);
  });

  it('differs for the channels an app defines', async () => {
    const pose = (transport: 'reliable' | 'lossy') => {
      const channel = defineChannel('pose', { type: 'runtime', transport });
      return {
        models: declare({ a: { channels: ['committed', channel] } }),
      };
    };
    expect(await talk(pose('lossy'), pose('lossy'))).toBe(true);
    expect(await talk(pose('lossy'), pose('reliable'))).toBe(false);
    expect(await talk(pose('lossy'), {})).toBe(false);
  });

  it('does not depend on order, nor on defaults spelled out', async () => {
    const { models: list } = models({});
    const turned = { models: [...list].reverse() };
    expect(await talk({ models: list }, turned)).toBe(true);
    const spelled = models({
      a: { parents: ['b', 'home'] },
      b: {
        parents: ['home'],
        channels: ['committed', 'preview'],
        ordered: true,
        lazy: false,
      },
    });
    expect(await talk(models({}), spelled)).toBe(true);
  });

  it('leaves out what one peer adds: its checks, its loader', async () => {
    @model('note')
    class Note {
      @field('uuid') id!: string;
    }
    class StoredNote extends Note {
      static validate(d: ModelFields<Note>) {
        return d;
      }
      static load() {
        return null;
      }
    }
    expect(await talk({ models: [Note] }, { models: [StoredNote] })).toBe(true);
  });
});
