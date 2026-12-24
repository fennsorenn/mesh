/**
 * Whitelist grants as (root, types, rights) (principle 9).
 *
 * Unit tests for the pure functions (subscription overlap, delegation chains,
 * the grant store), then a matrix over a real peer pair: the root rule, what
 * a subscriber receives — a document whole or not at all — through each
 * message type (snapshot, live op, ack/nack, tombstone), and how writers are
 * admitted (the right on the whole document).
 */
import { describe, expect, it } from 'vitest';
import type { Grant, Subscription } from '../src/sync.js';
import type { DeliveredGrant } from '../src/wire.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import {
  applyChains,
  GrantStore,
  grantOverlapsSubscription,
} from '../src/grants.js';
import { home, RUCD } from './grantShapes.js';

/** Tree: home A ⊃ root ⊃ kid; other sits elsewhere. */
const parents: Record<string, string> = { root: 'A', kid: 'root' };
const tree = (_rt: string, child: string, anc: string): boolean => {
  for (let cur = parents[child]; cur; cur = parents[cur])
    if (cur === anc) return true;
  return false;
};

const grant = (over: Partial<Grant> = {}): Grant => ({
  id: 'g',
  issuer: 'A',
  grantee: 'B',
  root: { rtype: 'node', id: 'root' },
  types: ['node'],
  rights: { read: true },
  ...over,
});

describe('grantOverlapsSubscription', () => {
  const sub = (root?: string, types = ['node']): Subscription => ({
    types,
    ...(root ? { root: { rtype: 'node', id: root } } : {}),
  });

  it('types must intersect, and a read right is needed', () => {
    expect(grantOverlapsSubscription(grant(), sub(), tree)).toBe(true);
    expect(
      grantOverlapsSubscription(grant(), sub(undefined, ['other']), tree)
    ).toBe(false);
    expect(
      grantOverlapsSubscription(
        grant(),
        sub(undefined, ['other', 'node']),
        tree
      )
    ).toBe(true);
    expect(
      grantOverlapsSubscription(
        grant({ rights: { update: true } }),
        sub(),
        tree
      )
    ).toBe(false);
  });

  it('roots overlap when one is at or below the other', () => {
    expect(grantOverlapsSubscription(grant(), sub('root'), tree)).toBe(true);
    expect(grantOverlapsSubscription(grant(), sub('kid'), tree)).toBe(true);
    // A subscription above the grant's root still overlaps it.
    expect(grantOverlapsSubscription(grant(), sub('A'), tree)).toBe(true);
    expect(grantOverlapsSubscription(grant(), sub('other'), tree)).toBe(false);
  });
});

describe('applyChains', () => {
  // A issued B the grant `g`; B narrows it for its tabs.
  const g = grant({ id: 'g', grantee: 'B', rights: RUCD });
  const chain = (over: Partial<Grant>): Grant =>
    grant({
      id: 'n',
      issuer: 'B',
      grantee: 'B#t',
      narrows: 'g',
      rights: { read: true },
      ...over,
    });

  it("a valid chain grant replaces the grant to the participant's server", () => {
    const n = chain({});
    expect(applyChains([g], [n], 'B#t', tree)).toEqual([n]);
    // Without one, the grant to the server does not reach its participant.
    expect(applyChains([g], [], 'B#t', tree)).toEqual([]);
    expect(applyChains([g], [chain({ grantee: 'B#u' })], 'B#t', tree)).toEqual(
      []
    );
  });

  it('a chain grant to the server covers all its participants', () => {
    const n = chain({ grantee: 'B' });
    expect(applyChains([g], [n], 'B#t', tree)).toEqual([n]);
    expect(applyChains([g], [n], 'B#u', tree)).toEqual([n]);
  });

  it('invalid chain grants are ignored', () => {
    for (const bad of [
      chain({ narrows: 'unknown' }),
      chain({ types: ['node', 'other'] }),
      chain({ root: { rtype: 'home', id: 'A' } }),
      chain({ rights: { read: true, delete: true }, root: g.root }),
      // Issued by a server that isn't the participant's: no re-sharing.
      chain({ issuer: 'C' }),
    ])
      expect(
        applyChains(
          [grant({ ...g, rights: { read: true } })],
          [bad],
          'B#t',
          tree
        )
      ).toEqual([]);
  });

  it("other grants stay, and a server's own grants are applied as they are", () => {
    const direct = grant({ id: 'd', grantee: 'B#t' });
    const own = grant({ id: 'o', issuer: 'B', grantee: 'B' });
    expect(applyChains([g, direct, own], [chain({})], 'B#t', tree)).toEqual([
      chain({}),
      direct,
      own,
    ]);
    // A server itself: no chains apply.
    expect(applyChains([g], [chain({ grantee: 'B' })], 'B', tree)).toEqual([g]);
  });
});

describe('GrantStore', () => {
  it('issues with its issuer, replaces by id, removes, and serves per participant', () => {
    let changes = 0;
    const store = new GrantStore('S', () => changes++);
    const id = store.add({
      grantee: 'S',
      root: home('S'),
      types: ['doc'],
      rights: { read: true },
    });
    expect(store.list()).toEqual([
      {
        id,
        issuer: 'S',
        grantee: 'S',
        root: home('S'),
        types: ['doc'],
        rights: { read: true },
      },
    ]);
    store.add({
      id: 'tabs',
      grantee: 'S',
      root: home('S'),
      types: ['doc'],
      rights: { read: true },
    });
    store.add({
      id: 'tabs',
      grantee: 'S',
      root: home('S'),
      types: ['doc'],
      rights: RUCD,
    });
    expect(store.list()).toHaveLength(2);
    expect(store.list().find((g) => g.id === 'tabs')?.rights).toEqual(RUCD);
    expect(store.for('S#t').map((g) => g.id)).toEqual([id, 'tabs']);
    expect(store.for('X#t')).toEqual([]);
    expect(store.remove('tabs')).toBe(true);
    expect(store.remove('tabs')).toBe(false);
    expect(store.for('S#t').map((g) => g.id)).toEqual([id]);
    expect(changes).toBe(4);
  });
});

// --- peer-level matrix --------------------------------------------------------

interface Node {
  id: string;
  parentId?: string | null;
  label?: string;
  secret?: string;
  [k: string]: unknown;
}

/** A: the server holding the data, a tree under its home. B: a participant
 *  with whatever grants the test issues. */
function pair() {
  const lb = createLoopbackPair('A', 'B');
  const a = createMeshPeer({
    identity: { peerId: 'A' },
    transports: [lb.a],
    ackTimeoutMs: 60,
  });
  const b = createMeshPeer({
    identity: { peerId: 'B' },
    transports: [lb.b],
    ackTimeoutMs: 60,
  });
  const parent = (n: Node) =>
    n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
  const na = a.collection<Node>('node', { parent });
  const nb = b.collection<Node>('node', { parent });
  na.create({ id: 'root', label: 'Root', secret: 'r' });
  na.create({ id: 'kid', parentId: 'root', label: 'Kid', secret: 'k' });
  na.create({ id: 'other', label: 'Other', secret: 'pw' });
  const flush = async () => {
    for (let i = 0; i < 4; i++) await lb.flush();
  };
  return { a, b, na, nb, flush };
}

const atRoot = (rights: Record<string, boolean>, types = ['node']) => ({
  grantee: 'B',
  root: { rtype: 'node', id: 'root' },
  types,
  rights,
});
const subNodes = { types: ['node'] };

describe('peer: the root rule', () => {
  it('read and update the root, create and delete inside, never delete the root', async () => {
    const { a, b, na, nb, flush } = pair();
    a.grants.grant(atRoot(RUCD));
    await b.subscribe(subNodes);
    expect(nb.get('root')?.label).toBe('Root');
    expect(nb.get('kid')?.label).toBe('Kid');

    expect((await nb.set('root', 'label', 'R2').ack).status).toBe('acked');
    expect(
      (await nb.create({ id: 'new', parentId: 'root', label: 'N' }).ack).status
    ).toBe('acked');
    expect((await nb.remove('kid').ack).status).toBe('acked');
    expect((await nb.remove('root').ack).status).toBe('rejected');
    await flush();
    expect(na.get('root')?.label).toBe('R2');
    expect(na.get('new')).toBeDefined();
    expect(na.get('kid')).toBeUndefined();
    expect(na.get('root')).toBeDefined();
    // Outside the root: neither a create beside it nor a write elsewhere.
    expect((await nb.create({ id: 'beside', label: 'x' }).ack).status).toBe(
      'rejected'
    );
    expect(na.get('beside')).toBeUndefined();
  });

  it('the types list filters, the root included', async () => {
    const { a, b, na, nb } = pair();
    a.grants.grant(atRoot({ read: true }));
    a.grants.grant(atRoot(RUCD, ['mark']));
    await b.subscribe(subNodes);
    expect((await nb.set('kid', 'label', 'K2').ack).status).toBe('rejected');
    expect(na.get('kid')?.label).toBe('Kid');
  });

  it('a document sharing the root id is readable and updatable, not deletable', async () => {
    // Like node_stream: a document of another type keyed by its node's id,
    // with no parent of its own; the index entry is the node's.
    const { a, b, flush } = pair();
    // No parent of its own: the walk starts at the node's index entry, so
    // the mark is decided by the node's home, A.
    const ma = a.collection<Node>('mark', {});
    const mb = b.collection<Node>('mark', {});
    ma.create({ id: 'root', label: 'm' });
    a.grants.grant(atRoot(RUCD, ['node', 'mark']));
    await b.subscribe({ types: ['node', 'mark'] });
    expect(mb.get('root')?.label).toBe('m');
    expect((await mb.set('root', 'label', 'm2').ack).status).toBe('acked');
    expect((await mb.remove('root').ack).status).toBe('rejected');
    await flush();
    expect(ma.get('root')?.label).toBe('m2');
  });
});

describe('peer: per-document reads', () => {
  it('a document is delivered whole or not at all', async () => {
    const { a, b, na, nb, flush } = pair();
    a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    expect(nb.get('root')).toEqual({ id: 'root', label: 'Root', secret: 'r' });
    expect(nb.get('other')).toBeUndefined();
    na.set('kid', 'secret', 'k2');
    na.set('other', 'secret', 'changed');
    na.set('other', '', { id: 'other', label: 'Swapped' });
    await flush();
    expect(nb.get('kid')?.secret).toBe('k2');
    expect(nb.get('other')).toBeUndefined();
  });

  it('a subscription without any read grant gets nothing, and waits', async () => {
    const { a, b, nb, flush } = pair();
    a.grants.grant(atRoot({ update: true }));
    let resolved = false;
    void b.subscribe(subNodes).then(() => (resolved = true));
    await flush();
    expect(resolved).toBe(false);
    expect(nb.get('root')).toBeUndefined();
    a.grants.grant(atRoot({ read: true }));
    await flush();
    expect(resolved).toBe(true);
    expect(nb.get('kid')?.label).toBe('Kid');
  });

  it('revoking a grant stops delivery immediately, and the reader forgets what it covered', async () => {
    const { a, b, na, nb, flush } = pair();
    const id = a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    expect(nb.get('root')?.label).toBe('Root');
    a.grants.revoke(id);
    na.set('root', 'label', 'After revoke');
    await flush();
    // The grant was B's reason to hold it (a cache): gone, no tombstone.
    expect(nb.get('root')).toBeUndefined();
    expect(nb.replica.isTombstoned('root')).toBe(false);
  });
});

describe('peer: grant changes on a live subscription', () => {
  it('a new grant delivers what it covers without anyone writing to it', async () => {
    const { a, b, nb, flush } = pair();
    a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    expect(nb.get('other')).toBeUndefined();
    a.grants.grant({
      grantee: 'B',
      root: { rtype: 'node', id: 'other' },
      types: ['node'],
      rights: { read: true },
    });
    await flush();
    expect(nb.get('other')?.label).toBe('Other');
    expect(nb.get('kid')?.label).toBe('Kid'); // the first grant still serves
  });

  it('widening a grant from read to read and update lets the writer write', async () => {
    const { a, b, na, nb, flush } = pair();
    const id = a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    expect((await nb.set('kid', 'label', 'K2').ack).status).toBe('rejected');
    a.grants.revoke(id);
    a.grants.grant(atRoot(RUCD));
    await flush();
    expect(nb.get('kid')?.label).toBe('Kid');
    expect((await nb.set('kid', 'label', 'K3').ack).status).toBe('acked');
    await flush();
    expect(na.get('kid')?.label).toBe('K3');
  });

  it('moving a document out of the granted root is refused at once', async () => {
    const { a, b, na, nb, flush } = pair();
    a.grants.grant(atRoot(RUCD));
    await b.subscribe(subNodes);
    const started = Date.now();
    const outcome = await nb.update('kid', { parentId: null }).ack;
    expect(outcome.status).toBe('rejected');
    expect(Date.now() - started).toBeLessThan(50); // not the 60 ms timeout
    await flush();
    expect(na.get('kid')?.parentId).toBe('root');
    expect(nb.get('kid')?.parentId).toBe('root');
  });
});

describe('peer: grants.batch', () => {
  it('a revoke and a new grant in one batch never drop what both cover', async () => {
    const { a, b, nb, flush } = pair();
    const id = a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    const removed: string[] = [];
    nb.observe('**', (c) => {
      if (c.op === 'remove') removed.push(c.id);
    });
    const out = a.grants.batch(() => {
      a.grants.revoke(id);
      a.grants.grant(atRoot(RUCD));
      return 'done';
    });
    expect(out).toBe('done');
    await flush();
    expect(removed).toEqual([]);
    expect(nb.get('kid')?.label).toBe('Kid');
    expect((await nb.set('kid', 'label', 'K2').ack).status).toBe('acked');
  });

  it('without the batch the same change drops the copy in between', async () => {
    const { a, b, nb, flush } = pair();
    const id = a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    const removed: string[] = [];
    nb.observe('**', (c) => {
      if (c.op === 'remove') removed.push(c.id);
    });
    a.grants.revoke(id);
    await flush();
    a.grants.grant(atRoot(RUCD));
    await flush();
    expect(removed).toContain('kid');
    expect(nb.get('kid')?.label).toBe('Kid'); // back once the grant is
  });
});

describe('peer: delegateGrants', () => {
  /** Server S with tabs x and y; S grants x read at home. What does y hear? */
  async function grantsAtY(delegateGrants?: boolean) {
    const sx = createLoopbackPair('S', 'S#x');
    const sy = createLoopbackPair('S', 'S#y');
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: [sx.a, sy.a],
      ...(delegateGrants === undefined ? {} : { delegateGrants }),
    });
    createMeshPeer({ identity: { peerId: 'S#x' }, transports: [sx.b] });
    const heard: DeliveredGrant[][] = [];
    const y = createMeshPeer({
      identity: { peerId: 'S#y' },
      transports: [
        {
          start: (h) =>
            sy.b.start({
              ...h,
              message: (peer, msg) => {
                if (msg.t === 'grants') heard.push(msg.grants);
                h.message(peer, msg);
              },
            }),
          stop: () => sy.b.stop(),
        },
      ],
    });
    s.collection('node', { parent: () => home('S') });
    y.collection('node', { parent: () => home('S') });
    s.grants.grant({ grantee: 'S#x', root: home('S'), types: ['node'], rights: { read: true } });
    s.grants.grant({ grantee: 'S#y', root: home('S'), types: ['node'], rights: { read: true } });
    for (let i = 0; i < 4; i++) {
      await sx.flush();
      await sy.flush();
    }
    return heard.at(-1) ?? [];
  }

  it("a server tells its tabs the grants it issued to the others by default", async () => {
    const last = await grantsAtY();
    expect(last.map((g) => [g.grantee, g.kind])).toEqual(
      expect.arrayContaining([
        ['S#x', 'delegated'],
        ['S#y', 'yours'],
      ])
    );
  });

  it('with delegateGrants: false each tab hears only its own', async () => {
    const last = await grantsAtY(false);
    expect(last.map((g) => [g.grantee, g.kind])).toEqual([['S#y', 'yours']]);
  });
});

describe('peer: whole-document writes', () => {
  it('a whole upsert from a writer without update is refused', async () => {
    const { a, b, na, nb, flush } = pair();
    a.grants.grant(atRoot({ read: true, create: true }));
    await b.subscribe(subNodes);
    const view = nb.get('kid')!;
    const res = await nb.set('kid', '', { ...view, label: 'Replaced' }).ack;
    expect(res.status).toBe('rejected');
    await flush();
    expect(na.get('kid')?.label).toBe('Kid');
    // Creating inside is what it may do.
    expect(
      (await nb.create({ id: 'new', parentId: 'kid', label: 'N' }).ack).status
    ).toBe('acked');
  });
});

describe('peer: the nack leak', () => {
  it('a rejected write carries the current document only to a reader', async () => {
    const { a, b, nb } = pair();
    a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    const res = await nb.set('kid', 'label', 'Nope').ack;
    expect(res.status).toBe('rejected');
    expect((res as { current?: Node }).current?.label).toBe('Kid');
  });

  it('a writer that may not read the document learns nothing of it', async () => {
    const { a, b, nb } = pair();
    a.grants.grant(atRoot({ read: true }));
    await b.subscribe(subNodes);
    // `other` is outside B's grant: the refusal carries no value. B holds no
    // copy, so it writes the whole document — placed under A's home, which
    // makes the write A's to decide (a path write to a document B doesn't
    // hold has no tree, and is applied nowhere).
    const res = await nb.set('other', '', { id: 'other', label: 'x' }).ack;
    expect(res.status).toBe('rejected');
    expect(JSON.stringify(res)).not.toContain('"pw"');
    expect((res as { current?: Node }).current).toBeUndefined();
  });
});

describe('peer: tombstone scoping', () => {
  const parent = (n: { parentId?: string | null }) =>
    n.parentId ? { rtype: 'node', id: n.parentId } : home('A');
  const subtree = (root: string) => ({
    grantee: 'B',
    root: { rtype: 'node', id: root },
    types: ['node'],
    rights: { read: true },
  });

  it("a snapshot carries only the tombstones inside the subscriber's grants", async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb.b] });
    type N = { id: string; parentId?: string | null };
    const na = a.collection<N>('node', { parent });
    b.collection<N>('node', { parent });
    na.create({ id: 'mine', parentId: null });
    na.create({ id: 'mine-child', parentId: 'mine' });
    na.create({ id: 'theirs', parentId: null });
    na.create({ id: 'theirs-child', parentId: 'theirs' });
    na.remove('mine-child');
    na.remove('theirs-child');
    a.grants.grant(subtree('mine'));

    let seen: string[] = [];
    // Tap B's link to observe what A actually sends.
    const original = (
      a as unknown as { egress: (p: string, m: unknown) => unknown }
    ).egress.bind(a);
    (a as unknown as { egress: (p: string, m: unknown) => unknown }).egress = (
      p,
      m
    ) => {
      const out = original(p, m) as {
        t?: string;
        tombstones?: { id: string }[];
      } | null;
      if (out?.t === 'sub_ok') seen = (out.tombstones ?? []).map((t) => t.id);
      return out;
    };
    await b.subscribe({ types: ['node'], root: { rtype: 'node', id: 'mine' } });
    // Both lie in A's own home, where A's snapshot is complete: a
    // document's absence says it is gone, so no tombstone goes out — and
    // none outside B's grant leaks either.
    expect(seen).toEqual([]);
  });

  it("outside a complete scope, a snapshot's tombstones are filtered by the subscriber's grants", async () => {
    // A holds documents of another home (H) it caches with no current
    // subscription to H: its snapshot is not complete there, so its
    // tombstones go out — only those inside B's grant.
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb.b] });
    type N = { id: string; parentId?: string | null };
    const atH = (n: N) =>
      n.parentId ? { rtype: 'node', id: n.parentId } : home('H');
    const na = a.collection<N>('node', { parent: atH });
    b.collection<N>('node', { parent: atH });
    const v = (t: number) => ({ t, c: 0, n: 'H' });
    na.put({ id: 'mine', parentId: null }, { v: v(1) });
    na.put({ id: 'theirs', parentId: null }, { v: v(1) });
    na.putTombstone('mine-child', v(2), ['mine', home('H').id]);
    na.putTombstone('theirs-child', v(2), ['theirs', home('H').id]);
    a.grants.grant(subtree('mine'));

    let seen: string[] | undefined;
    const original = (
      a as unknown as { egress: (p: string, m: unknown) => unknown }
    ).egress.bind(a);
    (a as unknown as { egress: (p: string, m: unknown) => unknown }).egress = (
      p,
      m
    ) => {
      const out = original(p, m) as {
        t?: string;
        tombstones?: { id: string }[];
      } | null;
      if (out?.t === 'sub_ok') seen = (out.tombstones ?? []).map((t) => t.id);
      return out;
    };
    await b.subscribe({ types: ['node'] });
    expect(seen).toEqual(['mine-child']);
  });

  it('a tombstone without known ancestry reaches no rooted grant', async () => {
    const lb = createLoopbackPair('A', 'B');
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a] });
    const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb.b] });
    type N = { id: string; parentId?: string | null };
    const na = a.collection<N>('node', { parent });
    const nb = b.collection<N>('node', { parent });
    na.create({ id: 'root', parentId: null });
    nb.put({ id: 'orphan', parentId: 'root' }, { v: { t: 1, c: 0, n: 'A' } });
    na.putTombstone('orphan', { t: 99, c: 0, n: 'A' }); // no ancestry
    a.grants.grant(subtree('root'));
    let seen: string[] | undefined;
    const original = (
      a as unknown as { egress: (p: string, m: unknown) => unknown }
    ).egress.bind(a);
    (a as unknown as { egress: (p: string, m: unknown) => unknown }).egress = (
      p,
      m
    ) => {
      const out = original(p, m) as {
        t?: string;
        tombstones?: { id: string }[];
      } | null;
      if (out?.t === 'sub_ok') seen = (out.tombstones ?? []).map((t) => t.id);
      return out;
    };
    await b.subscribe({ types: ['node'], root: { rtype: 'node', id: 'root' } });
    expect(seen).toEqual([]);
    // The tombstone is withheld (A can't prove it is inside B's subtree
    // grant), but A's snapshot is complete for A's home, where B places the
    // orphan: B forgets its copy, and holds no tombstone for it.
    expect(nb.get('orphan')).toBeUndefined();
    expect(nb.replica.isTombstoned('orphan')).toBe(false);
  });
});

describe("peer: a participant's home sits under its server's home", () => {
  it('a grant rooted at the server home covers documents under a tab home', async () => {
    // Like viewer_presence: each tab's document hangs off its own home.
    const pairs = ['S#t1', 'S#t2'].map((id) => createLoopbackPair('S', id));
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: pairs.map((p) => p.a),
    });
    const tabs = ['S#t1', 'S#t2'].map((id, i) =>
      createMeshPeer({ identity: { peerId: id }, transports: [pairs[i].b] })
    );
    type P = { id: string; tab: string };
    const parent = (d: P) => home(d.tab);
    s.collection<P>('presence', { parent });
    const cols = tabs.map((t) => t.collection<P>('presence', { parent }));
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['presence'],
      rights: RUCD,
    });
    const flush = async () => {
      for (let i = 0; i < 4; i++) for (const p of pairs) await p.flush();
    };
    await flush();
    await Promise.all(tabs.map((t) => t.subscribe({ types: ['presence'] })));
    const h = cols[0].create({ id: 'p1', tab: 'S#t1' });
    await flush();
    expect((await h.ack).status).toBe('acked');
    expect(cols[1].get('p1')).toEqual({ id: 'p1', tab: 'S#t1' });
    // A document under another server's tab home is not covered.
    const h2 = cols[0].create({ id: 'p2', tab: 'X#t' });
    await flush();
    expect((await h2.ack).status).toBe('rejected');
  });
});
