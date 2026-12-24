/**
 * The built-in `home` document type: every peer holds its own home, named by
 * its address (dev-notes/plans/mesh-home-tree.md, phase 1).
 */
import { describe, expect, it } from 'vitest';
import { HOME_RTYPE, type HomeDoc } from '../src/home.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage } from '../src/wire.js';

/** Passes what the wrapped side SENDS through `map` (log or rewrite it). */
function tapping(
  t: MeshTransport,
  map: (m: MeshMessage) => MeshMessage
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        peerConnected: (peer, link) =>
          h.peerConnected(peer, { ...link, send: (m) => link.send(map(m)) }),
      }),
    stop: () => t.stop(),
  };
}

describe('home documents', () => {
  it('a server and one of its tabs each hold their own home, with the right kind', () => {
    const server = createMeshPeer({ identity: { peerId: 'S' } });
    const tab = createMeshPeer({ identity: { peerId: 'S#t1' } });
    expect(server.homeId).toBe('S');
    expect(server.home()).toEqual({ id: 'S', kind: 'server' });
    expect(tab.homeId).toBe('S#t1');
    expect(tab.home()).toEqual({ id: 'S#t1', kind: 'client' });
    // Its own home only.
    expect(
      tab
        .collection<HomeDoc>(HOME_RTYPE)
        .all()
        .map((h) => h.id)
    ).toEqual(['S#t1']);
    // A root of the tree.
    expect(server.parentIdOf('S')).toBeNull();
  });

  it('carries the identity’s display name', () => {
    const p = createMeshPeer({
      identity: { peerId: 'S', displayName: 'Studio' },
    });
    expect(p.home()).toEqual({
      id: 'S',
      kind: 'server',
      displayName: 'Studio',
    });
  });

  it('an app cannot declare its own home type', () => {
    expect(() =>
      createMeshPeer({ identity: { peerId: 'S' }, models: { home: {} } })
    ).toThrow(/built-in/);
  });

  it('a document of an app type can hang off the home', () => {
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: {
        thing: { parent: () => ({ rtype: HOME_RTYPE, id: 'S' }) },
      },
    });
    p.collection<{ id: string }>('thing').create({ id: 'x' });
    expect(p.parentIdOf('x')).toBe('S');
    expect(p.isDescendant('x', p.homeId)).toBe(true);
  });

  it('a dependent swept after its parent is removed still names the home in its ancestry', () => {
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: {
        thing: { parent: () => ({ rtype: HOME_RTYPE, id: 'S' }) },
        part: {
          parent: (d: { thing: string }) => ({ rtype: 'thing', id: d.thing }),
        },
      },
    });
    const things = p.collection<{ id: string }>('thing');
    const parts = p.collection<{ id: string; thing: string }>('part');
    things.create({ id: 'x' });
    parts.create({ id: 'y', thing: 'x' });
    const seen: string[][] = [];
    parts.onCommitted((c) => {
      if (c.op === 'remove') seen.push(c.ancestors ?? []);
    });
    // The parent goes first; its dependents are swept afterwards (as the
    // backend's persistence tap does).
    things.remove('x');
    p.removeTree('x');
    expect(parts.get('y')).toBeUndefined();
    expect(seen).toEqual([['x', 'S']]);
  });

  it('a peer writes only its own home', () => {
    const p = createMeshPeer({ identity: { peerId: 'S' } });
    const homes = p.collection<HomeDoc>(HOME_RTYPE);
    expect(() =>
      homes.put({ id: 'other', kind: 'server' }, { v: p.clock.tick() })
    ).not.toThrow();
    expect(homes.get('other')).toBeUndefined();
    homes.update('S', { kind: 'nope' as HomeDoc['kind'] });
    expect(p.home().kind).toBe('server');
  });

  it('an incoming home op for another peer’s address is refused', async () => {
    const lb = createLoopbackPair('A', 'B');
    let forge = false;
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({
      identity: { peerId: 'B' },
      transports: [
        tapping(lb.b, (m) =>
          forge && m.t === 'op' && m.rtype === HOME_RTYPE
            ? {
                ...m,
                op: 'upsert',
                path: undefined,
                id: 'X',
                data: { id: 'X', kind: 'server' },
              }
            : m
        ),
      ],
    });
    const sel = { types: [HOME_RTYPE] };
    // Rooted at B's home: read covers the root itself.
    b.grants.grant({
      grantee: 'A',
      root: { rtype: HOME_RTYPE, id: 'B' },
      ...sel,
      rights: { read: true },
    });
    const flush = async () => {
      for (let i = 0; i < 8; i++) await lb.flush();
    };
    await flush();
    const sub = a.subscribe(sel);
    await flush();
    await sub;
    const aHomes = a.collection<HomeDoc>(HOME_RTYPE);
    expect(aHomes.get('B')).toEqual({ id: 'B', kind: 'server' });
    const bHomes = b.collection<HomeDoc>(HOME_RTYPE);
    // An honest update arrives...
    bHomes.update('B', { displayName: 'Bee' });
    await flush();
    expect(aHomes.get('B')?.displayName).toBe('Bee');
    // ...a forged one, naming another address, does not.
    forge = true;
    bHomes.update('B', { displayName: 'Again' });
    await flush();
    expect(aHomes.get('X')).toBeUndefined();
  });

  it("a tab's home document reaches its server, and no other tab", async () => {
    const lt = createLoopbackPair('A', 'A#t');
    const lu = createLoopbackPair('A', 'A#u');
    // What each peer receives, by receiver.
    const got: Record<string, MeshMessage[]> = { A: [], 'A#t': [], 'A#u': [] };
    const logTo = (to: string) => (m: MeshMessage) => {
      got[to].push(m);
      return m;
    };
    // A home document travels as an op or a snapshot doc of the home type
    // (a grant names a home as its root; that is no home document).
    const homeDocs = (m: MeshMessage): string[] =>
      m.t === 'op' && m.rtype === HOME_RTYPE
        ? [m.id]
        : m.t === 'tx'
          ? m.ops.flatMap(homeDocs)
          : m.t === 'sub_ok'
            ? m.docs.filter((d) => d.rtype === HOME_RTYPE).map((d) => d.id)
            : [];
    const a = createMeshPeer({
      identity: { peerId: 'A' },
      models: { doc: {} },
      transports: [tapping(lt.a, logTo('A#t')), tapping(lu.a, logTo('A#u'))],
      clockHandshakeTimeoutMs: 50,
    });
    const t = createMeshPeer({
      identity: { peerId: 'A#t' },
      models: { doc: {} },
      transports: [tapping(lt.b, logTo('A'))],
      clockHandshakeTimeoutMs: 50,
    });
    const u = createMeshPeer({
      identity: { peerId: 'A#u' },
      models: { doc: {} },
      transports: [tapping(lu.b, logTo('A'))],
      clockHandshakeTimeoutMs: 50,
    });
    for (const p of [a, t, u]) p.collection('doc');
    const all = { types: ['doc'] };
    a.grants.grant({
      grantee: 'A',
      root: { rtype: HOME_RTYPE, id: 'A' },
      ...all,
      rights: { read: true },
    });
    const flush = async () => {
      for (let i = 0; i < 4; i++) {
        await lt.flush();
        await lu.flush();
        await new Promise((r) => setTimeout(r, 30));
      }
    };
    await flush();
    await Promise.all([t.subscribe(all), u.subscribe(all)]);
    await flush();
    // The server caches each linked tab's home (the tab's home grant).
    expect(got.A.flatMap(homeDocs).sort()).toEqual(['A#t', 'A#u']);
    expect(
      a
        .collection<HomeDoc>(HOME_RTYPE)
        .all()
        .map((h) => h.id)
        .sort()
    ).toEqual(['A', 'A#t', 'A#u']);
    // No tab gets a home document: not the server's, not a sibling's.
    expect(got['A#t'].flatMap(homeDocs)).toEqual([]);
    expect(got['A#u'].flatMap(homeDocs)).toEqual([]);
    for (const p of [a, t, u]) p.close();
  });
});
