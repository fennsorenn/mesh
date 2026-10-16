/**
 * Grant changes re-project live subscriptions: a subscriber whose grants change
 * gets a resync snapshot — what became visible arrives without a write, and
 * what it may no longer see (documents, fields) is retracted from its replica.
 * Plus grant batching and the `delegateGrants` switch.
 */
import { describe, expect, it } from 'vitest';
import type { Grant, Subscription } from '../src/sync.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { AppliedChange } from '../src/replica.js';

interface Doc {
  id: string;
  label?: string;
  secret?: string;
  parent?: string;
  [k: string]: unknown;
}

const grant = (over: Partial<Grant>): Grant => ({
  grantee: 'B',
  entityRtype: 'doc',
  entityId: '*',
  includeDescendants: false,
  pathPrefix: '',
  rights: { read: true },
  ...over,
});
const allSub: Subscription = {
  entityRtype: 'doc',
  entityId: '*',
  includeDescendants: false,
  pathPrefix: '',
};

function pair() {
  const lb = createLoopbackPair('A', 'B');
  const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a] });
  const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb.b] });
  const ca = a.collection<Doc>('doc');
  const cb = b.collection<Doc>('doc', { authority: 'A' });
  return { a, b, ca, cb, flush: lb.flush };
}

describe('re-projection on grant change', () => {
  it('a newly granted document arrives without being written', async () => {
    const { a, b, ca, cb, flush } = pair();
    ca.create({ id: 'd1', label: 'one' });
    ca.create({ id: 'd2', label: 'two' });
    a.grants.grant(grant({ entityId: 'd1' }));
    await b.subscribe(allSub);
    expect(cb.get('d2')).toBeUndefined();
    a.grants.grant(grant({ entityId: 'd2' }));
    await flush();
    expect(cb.get('d2')?.label).toBe('two');
    expect(cb.get('d1')?.label).toBe('one');
  });

  it('a revoked document is retracted; observers see a retracted remove', async () => {
    const { a, b, ca, cb, flush } = pair();
    ca.create({ id: 'd1', label: 'one' });
    ca.create({ id: 'd2', label: 'two' });
    a.grants.grant(grant({ entityId: 'd1' }));
    const g2 = a.grants.grant(grant({ entityId: 'd2' }));
    await b.subscribe(allSub);
    const seen: AppliedChange<Doc>[] = [];
    cb.observe('**', (c) => seen.push(c));
    a.grants.revoke(g2);
    await flush();
    expect(cb.get('d2')).toBeUndefined();
    expect(cb.replica.isTombstoned('d2')).toBe(false); // not a deletion
    expect(cb.get('d1')?.label).toBe('one');
    expect(seen).toEqual([
      expect.objectContaining({ op: 'remove', id: 'd2', retracted: true }),
    ]);
    // A later write to d2 still doesn't reach B.
    ca.set('d2', 'label', 'changed');
    await flush();
    expect(cb.get('d2')).toBeUndefined();
  });

  it('narrowing to some fields retracts the others; widening brings them back', async () => {
    const { a, b, ca, cb, flush } = pair();
    ca.create({ id: 'd1', label: 'one', secret: 'xyz' });
    const whole = a.grants.grant(grant({ entityId: 'd1' }));
    await b.subscribe(allSub);
    expect(cb.get('d1')?.secret).toBe('xyz');

    let labelOnly = '';
    a.grants.batch(() => {
      a.grants.revoke(whole);
      labelOnly = a.grants.grant(grant({ entityId: 'd1', pathPrefix: 'label' }));
    });
    await flush();
    expect(cb.get('d1')).toEqual({ label: 'one' });

    ca.set('d1', 'label', 'uno');
    ca.set('d1', 'secret', 'abc');
    await flush();
    expect(cb.get('d1')).toEqual({ label: 'uno' });

    a.grants.batch(() => {
      a.grants.revoke(labelOnly);
      a.grants.grant(grant({ entityId: 'd1' }));
    });
    await flush();
    expect(cb.get('d1')).toEqual({ id: 'd1', label: 'uno', secret: 'abc' });
  });

  it('a subscriber whose grants did not change gets no resync', async () => {
    const lb1 = createLoopbackPair('A', 'B');
    const lb2 = createLoopbackPair('A', 'C');
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb1.a, lb2.a] });
    const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb1.b] });
    const c = createMeshPeer({ identity: { peerId: 'C' }, transports: [lb2.b] });
    const ca = a.collection<Doc>('doc');
    b.collection<Doc>('doc', { authority: 'A' });
    const cc = c.collection<Doc>('doc', { authority: 'A' });
    ca.create({ id: 'd1', label: 'one' });
    a.grants.grant(grant({ grantee: 'B' }));
    a.grants.grant(grant({ grantee: 'C' }));
    await b.subscribe(allSub);
    await c.subscribe(allSub);
    let snapshots = 0;
    cc.observe('**', () => snapshots++);
    a.grants.grant(grant({ grantee: 'B', entityId: 'd1', rights: { read: true, update: true } }));
    await lb1.flush();
    await lb2.flush();
    expect(snapshots).toBe(0);
  });
});

describe('grants.batch', () => {
  it('applies several changes as one', () => {
    const { a } = pair();
    let notified = 0;
    a.grants.observe(() => notified++);
    a.grants.batch(() => {
      const g = a.grants.grant(grant({ entityId: 'x' }));
      a.grants.grant(grant({ entityId: 'y' }));
      a.grants.revoke(g);
      a.grants.batch(() => a.grants.grant(grant({ entityId: 'z' }))); // nested
    });
    expect(notified).toBe(1);
    expect(a.grants.list().map((g) => g.entityId)).toEqual(['y', 'z']);
  });
});

describe('delegateGrants', () => {
  async function server(delegateGrants?: boolean) {
    const l1 = createLoopbackPair('S', 'S#1');
    const l2 = createLoopbackPair('S', 'S#2');
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: [l1.a, l2.a],
      delegateGrants,
    });
    const t2 = createMeshPeer({ identity: { peerId: 'S#2' }, transports: [l2.b] });
    createMeshPeer({ identity: { peerId: 'S#1' }, transports: [l1.b] });
    s.grants.grant(grant({ grantee: 'S#1', entityId: 'secret-doc' }));
    await l1.flush();
    await l2.flush();
    const received = (t2 as unknown as { received: Map<string, Grant[]> }).received;
    return received.get('S') ?? [];
  }

  it('by default, tabs hear the grants issued to other tabs (delegated)', async () => {
    expect((await server()).map((g) => g.entityId)).toEqual(['secret-doc']);
  });

  it('off: a tab hears only its own grants', async () => {
    expect(await server(false)).toEqual([]);
  });
});

describe('retraction of a subtree', () => {
  it('retracts children whose parent is retracted in the same resync', async () => {
    const lb = createLoopbackPair('A', 'B');
    const parentOf = (d: Doc) => (d.parent ? { rtype: 'doc', id: d.parent } : null);
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a], models: { doc: { parent: parentOf } } });
    const b = createMeshPeer({ identity: { peerId: 'B' }, transports: [lb.b], models: { doc: { parent: parentOf } } });
    const ca = a.collection<Doc>('doc');
    const cb = b.collection<Doc>('doc', { authority: 'A' });
    ca.create({ id: 'root' });
    ca.create({ id: 'folder', parent: 'root' });
    ca.create({ id: 'leaf', parent: 'folder' });
    a.grants.grant(grant({ entityId: 'root', pathPrefix: 'id' }));
    const gf = a.grants.grant(grant({ entityId: 'folder' }));
    const gl = a.grants.grant(grant({ entityId: 'leaf' }));
    await b.subscribe({ entityRtype: 'doc', entityId: 'root', includeDescendants: true, pathPrefix: '' });
    expect(cb.get('leaf')).toBeDefined();
    a.grants.batch(() => {
      a.grants.revoke(gf);
      a.grants.revoke(gl);
    });
    await lb.flush();
    expect(cb.get('folder')).toBeUndefined();
    expect(cb.get('leaf')).toBeUndefined();
  });
});

describe('a write that moves a document out of the granted subtree', () => {
  it("reaches the authority and gets its verdict (no silent drop → revert)", async () => {
    const lb = createLoopbackPair('A', 'B');
    const parentOf = (d: Doc) => (d.parent ? { rtype: 'doc', id: d.parent } : null);
    const a = createMeshPeer({ identity: { peerId: 'A' }, transports: [lb.a], models: { doc: { parent: parentOf } } });
    const b = createMeshPeer({
      identity: { peerId: 'B' },
      transports: [lb.b],
      ackTimeoutMs: 5_000,
      models: { doc: { parent: parentOf } },
    });
    let allowMove = false;
    const ca = a.collection<Doc>('doc', {
      validate: (doc) => {
        const d = doc as Doc;
        if (d.parent === 'elsewhere' && !allowMove) throw new Error('not there');
        return d;
      },
    });
    const cb = b.collection<Doc>('doc', { authority: 'A' });
    ca.create({ id: 'mine' });
    ca.create({ id: 'elsewhere' });
    ca.create({ id: 'd', parent: 'mine' });
    a.grants.grant(
      grant({ entityId: 'mine', includeDescendants: true, rights: { read: true, update: true, create: true, delete: true } })
    );
    await b.subscribe({ entityRtype: 'doc', entityId: 'mine', includeDescendants: true, pathPrefix: '' });
    const started = Date.now();
    const refused = await cb.set('d', 'parent', 'elsewhere').ack;
    expect(refused).toMatchObject({ status: 'rejected', reason: 'not there' });
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(cb.get('d')?.parent).toBe('mine');
    allowMove = true;
    const moved = await cb.set('d', 'parent', 'elsewhere').ack;
    expect(moved.status).toBe('acked');
    expect(ca.get('d')?.parent).toBe('elsewhere');
  });
});
