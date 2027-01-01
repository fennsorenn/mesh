/**
 * Grants as documents (0.4 decisions 12–16): writing one issues it, changing
 * it narrows or widens it, removing it revokes it.
 */
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import type { AppliedChange } from '../src/replica.js';
import type { Collection, WriteOutcome } from '../src/collection.js';
import { GRANT_RTYPE, type GrantDoc } from '../src/grant.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { field, model } from '../src/model.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { HLC } from '../src/sync.js';
import { colOf, declare } from './declare.js';
import { atHome, atNode, home, READ, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
  to?: { home: string; id: string };
}

const parents = ['home', 'node'];
const TYPES = {
  node: { parents },
  secret: { parents },
  mount: {
    parents,
    mountOf: (d: Doc) =>
      d.to ? { home: d.to.home, root: { rtype: 'node', id: d.to.id } } : null,
  },
};
const models = declare(TYPES as never);

const make = (id: string, now?: () => number): MeshPeer => {
  const p = createMeshPeer({
    identity: { peerId: id },
    models,
    now,
    ackTimeoutMs: 300,
  });
  onTestFinished(() => p.close());
  return p;
};
const grantsOf = (p: MeshPeer) => p.collection(GRANT_RTYPE);
const idsOf = (c: Collection<never> | Collection<Doc> | Collection<GrantDoc>) =>
  (c as Collection<{ id: string }>).all().map((d) => d.id);
const nodes = (p: MeshPeer) => colOf<Doc>(p, 'node');
const mine = (p: MeshPeer) =>
  p.grants
    .list()
    .filter((g) => !/^(via|home):/.test(g.id))
    .map((g) => g.id)
    .sort();

/** A, whose tab is A#t and who may share with B; `root` ⊃ `kid`, and `other`. */
async function world(tab = RUCD, tabTypes = ['node', 'secret', GRANT_RTYPE]) {
  const links: LoopbackPair[] = [];
  const [a, t, u, b] = ['A', 'A#t', 'A#u', 'B'].map((id) => make(id));
  const join = (x: MeshPeer, y: MeshPeer) => {
    const l = createLoopbackPair(x.id, y.id);
    links.push(l);
    x.addTransport(l.a);
    y.addTransport(l.b);
    return l;
  };
  const flush = async () => {
    for (let i = 0; i < 8; i++) for (const l of links) await l.flush();
  };
  nodes(a).create({ id: 'root', x: 1 });
  nodes(a).create({ id: 'kid', x: 1 }, { parent: { rtype: 'node', id: 'root' } });
  nodes(a).create({ id: 'other', x: 1 });
  a.grants.grant(atHome('A', 'A#t', tabTypes, tab, { id: 'tab' }));
  join(a, t);
  join(a, u);
  const ab = join(a, b);
  for (const p of [t, u, b])
    void p.subscribe({ types: ['node', 'secret', GRANT_RTYPE] });
  await flush();
  return { a, t, u, b, ab, join, flush };
}
const shared = (extra: Partial<GrantDoc> = {}): GrantDoc => ({
  id: 'toB',
  issuer: 'A',
  grantee: 'B',
  root: { rtype: 'node', id: 'root' },
  types: ['node'],
  rights: READ,
  ...extra,
});
const reason = async (h: { ack: Promise<WriteOutcome> }, flush: () => Promise<void>) => {
  await flush();
  const o = await h.ack;
  return o.status === 'rejected' ? o.reason : o.status;
};

describe('a grant is a document (decision 13)', () => {
  it('writing one issues it, changing it narrows and widens, removing it revokes', async () => {
    const { a, b, flush } = await world();
    const col = grantsOf(a);
    col.create(shared());
    await flush();
    expect(nodes(b).get('kid')?.x).toBe(1);
    expect(b.collection('share').all().map((s) => s.root.id)).toEqual(['root']);
    expect((await nodes(b).set('kid', 'x', 2).ack).status).toBe('rejected');

    col.set('toB', 'rights.update', true);
    await flush();
    expect(await reason(nodes(b).set('kid', 'x', 3), flush)).toBe('acked');

    col.set('toB', 'root', { rtype: 'node', id: 'kid' });
    await flush();
    expect(idsOf(nodes(b))).toEqual(['kid']);

    col.remove('toB');
    await flush();
    expect(idsOf(nodes(b))).toEqual([]);
    expect(b.collection('share').all()).toEqual([]);
    expect(mine(a)).toEqual(['tab']);
  });

  it('`grants` writes the same documents, and only when something changes', async () => {
    const a = make('A');
    const stored: string[] = [];
    grantsOf(a).onCommitted((c) => stored.push(`${c.op} ${c.id}`));
    const g = atHome('A', 'B', ['node'], READ, { id: 'g', offer: { name: 'N' } });
    expect(a.grants.grant(g)).toBe('g');
    a.grants.grant(g);
    expect(grantsOf(a).get('g')).toEqual({ ...g, issuer: 'A' });
    expect(a.grants.list()).toEqual([{ ...g, issuer: 'A' }]);
    a.grants.grant({ ...g, rights: RUCD });
    expect(a.grants.list()[0].rights).toEqual(RUCD);
    a.grants.revoke('g');
    a.grants.revoke('g');
    expect(stored).toEqual(['upsert g', 'upsert g', 'remove g']);
    expect(a.grants.list()).toEqual([]);
  });

  it('several grants on one root count together, each revoked on its own', async () => {
    const { a, b, flush } = await world();
    grantsOf(a).create(shared());
    grantsOf(a).create(
      shared({ id: 'write', types: ['secret'], rights: { create: true } })
    );
    await flush();
    const parent = { rtype: 'node', id: 'root' };
    const secrets = colOf<Doc>(b, 'secret');
    expect(await reason(secrets.create({ id: 's1' }, { parent }), flush)).toBe('acked');
    expect(colOf<Doc>(a, 'secret').get('s1')).toBeDefined();
    grantsOf(a).remove('write');
    await flush();
    expect(await reason(secrets.create({ id: 's2' }, { parent }), flush)).toBe('denied');
    expect(nodes(b).get('kid')).toBeDefined();
  });

  it('nobody hears of a set that was refused', async () => {
    const { a, b, flush } = await world();
    grantsOf(a).create(shared());
    await flush();
    const heard = vi.fn();
    b.collection('share').observe('**', heard);
    const off = nodes(a).onCommitted(() => {
      throw new Error('disk full');
    });
    a.batch(() => {
      grantsOf(a).remove('toB');
      grantsOf(a).create(shared({ id: 'more', grantee: '*', rights: RUCD }));
      nodes(a).set('root', 'x', 5);
    });
    off();
    await flush();
    expect(mine(a)).toEqual(['tab', 'toB']);
    expect(heard).not.toHaveBeenCalled();
    expect(nodes(b).get('kid')?.x).toBe(1);
    expect((await nodes(b).set('kid', 'x', 2).ack).status).toBe('rejected');
  });

  it('is never on the undo stack', async () => {
    const a = make('A');
    grantsOf(a).create(shared({ root: home('A') }));
    grantsOf(a).set('toB', 'rights', RUCD);
    grantsOf(a).remove('toB');
    expect(a.canUndo()).toBe(false);
    a.batch(() => {
      grantsOf(a).create(shared({ root: home('A') }));
      nodes(a).create({ id: 'n' });
    });
    a.undo();
    expect(!!nodes(a).get('n')).toBe(false);
    expect(mine(a)).toEqual(['toB']);
  });

  it('an app’s own fields stay on the document', async () => {
    const { a, b, flush } = await world();
    grantsOf(a).create(shared({ purpose: 'collab' }));
    await flush();
    expect(grantsOf(a).get('toB')?.purpose).toBe('collab');
    expect(b.collection('share').all()[0].grants[0]).not.toHaveProperty('purpose');
  });

  it.each([
    [{ types: [] }, /lists the types/],
    [{ types: ['node', 'odd'] }, /unknown-type: 'odd'/],
    [{ root: { rtype: 'odd', id: 'x' } }, /unknown-type: 'odd'/],
    [{ rights: { write: true } }, /unknown right/],
    [{ rights: { create: ['committed'] } }, /true or false/],
    [{ grantee: '' }, /grantee/],
    [{ issuer: 'B' }, /issuer's home/],
  ])('no grant: %j', async (bad, why) => {
    const a = make('A');
    const h = grantsOf(a).create(shared(bad as never));
    expect(await h.ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(why),
    });
    expect(a.grants.list()).toEqual([]);
    if (!('issuer' in bad))
      expect(() => a.grants.grant(shared(bad as never))).toThrow(why);
  });
});

describe('who sees grant documents, and who writes them', () => {
  it('the type filter decides, also for a contact', async () => {
    const { a, t, u, b, flush } = await world();
    grantsOf(a).create(shared());
    await flush();
    expect(idsOf(grantsOf(t)).sort()).toEqual(['tab', 'toB']);
    expect(idsOf(grantsOf(u))).toEqual([]);
    expect(idsOf(grantsOf(b))).toEqual([]);
    a.grants.grant(atHome('A', 'B', [GRANT_RTYPE], RUCD, { id: 'see' }));
    await flush();
    expect(idsOf(grantsOf(b)).sort()).toEqual(['see', 'tab', 'toB']);
    // What it holds of them isn't issued by it.
    expect(mine(b)).toEqual([]);
    // Changing one goes by the issuing rule: nobody shares on.
    expect(
      await reason(grantsOf(b).set('toB', 'rights', RUCD), flush)
    ).toBe('denied');
    expect(await reason(grantsOf(b).remove('toB'), flush)).toBe('denied');
    expect(
      await reason(
        grantsOf(b).create(shared({ id: 'on', grantee: 'C' }), {
          parent: home('A'),
        }),
        flush
      )
    ).toBe('denied');
    expect(grantsOf(a).get('toB')?.rights).toEqual(READ);
  });

  it('a tab issues for its server what it holds itself, no more', async () => {
    const { a, t, b, flush } = await world({ read: true, update: ['committed'] }, [
      'node',
    ]);
    const issue = (g: Partial<GrantDoc>) =>
      reason(grantsOf(t).create(shared(g), { parent: home('A') }), flush);
    // It needs no right to create in the server's home.
    expect(await issue({ rights: { read: true, update: ['committed'] } })).toBe(
      'acked'
    );
    expect(mine(a)).toEqual(['tab', 'toB']);
    expect(nodes(b).get('kid')?.x).toBe(1);
    expect(await issue({ id: 'g1', rights: { delete: true } })).toBe('denied');
    expect(await issue({ id: 'g2', rights: { update: true } })).toBe('denied');
    expect(await issue({ id: 'g3', types: ['node', 'secret'] })).toBe('denied');
    expect(await issue({ id: 'g4', narrows: 'x' })).toBe('denied');
    expect(mine(a)).toEqual(['tab', 'toB']);
  });

  it('rights held in several grants count together; below their root only', async () => {
    const { a, t, flush } = await world(READ, [GRANT_RTYPE]);
    a.grants.grant(atNode('root', 'A#t', ['node'], READ));
    a.grants.grant(atNode('root', 'A#t', ['node'], { update: true }));
    a.grants.grant(atNode('root', 'A#t', ['secret'], { read: true, update: true }));
    await flush();
    const issue = (g: Partial<GrantDoc>) =>
      reason(grantsOf(t).create(shared(g), { parent: home('A') }), flush);
    const rights = { read: true, update: true };
    const kid = { rtype: 'node', id: 'kid' };
    expect(await issue({ types: ['node', 'secret'], rights })).toBe('acked');
    expect(await issue({ id: 'low', root: kid, rights })).toBe('acked');
    expect(
      await issue({ id: 'g1', root: { rtype: 'node', id: 'other' } })
    ).toBe('denied');
    expect(await issue({ id: 'g2', root: home('A') })).toBe('denied');
  });

  it('changing or revoking one takes the right on it, and holding what it gives', async () => {
    const { a, t, flush } = await world(RUCD, ['node', GRANT_RTYPE]);
    a.grants.grant(shared());
    a.grants.grant(shared({ id: 'more', types: ['secret'] }));
    await flush();
    const col = grantsOf(t);
    expect(await reason(col.set('toB', 'rights', RUCD), flush)).toBe('acked');
    expect(a.grants.list().find((g) => g.id === 'toB')?.rights).toEqual(RUCD);
    expect(await reason(col.set('toB', 'types', ['node', 'secret']), flush)).toBe(
      'denied'
    );
    expect(await reason(col.set('more', 'types', ['node']), flush)).toBe('denied');
    expect(await reason(col.remove('more'), flush)).toBe('denied');
    expect(await reason(col.remove('toB'), flush)).toBe('acked');
    expect(mine(a)).toEqual(['more', 'tab']);
    // One that only reads grants changes none.
    a.grants.grant(
      atHome('A', 'A#t', ['node', 'secret', GRANT_RTYPE], READ, { id: 'tab' })
    );
    await flush();
    expect(await reason(col.remove('more'), flush)).toBe('denied');
  });

  it('a tab has nothing its server didn’t grant it (decision 12)', async () => {
    const { u, flush } = await world();
    expect(idsOf(nodes(u))).toEqual([]);
    const h = nodes(u).create({ id: 'n' }, { parent: home('A') });
    expect(await reason(h, flush)).toBe('denied');
  });
});

describe('types are exact (decision 14)', () => {
  @model('shape')
  class Shape {
    @field('uuid') id!: string;
  }
  @model('disc')
  class Disc extends Shape {}
  @model('dot')
  class Dot extends Disc {}
  @model('part', { abstract: true })
  class Part {
    @field('uuid') id!: string;
  }
  @model('wheel')
  class Wheel extends Part {}

  const pair = async () => {
    const l = createLoopbackPair('A', 'B');
    const [a, b] = ['A', 'B'].map((peerId) =>
      createMeshPeer({ identity: { peerId }, models: [Dot, Wheel] })
    );
    onTestFinished(() => (a.close(), b.close()));
    a.addTransport(l.a);
    b.addTransport(l.b);
    a.collection(Shape).create({ id: 's' });
    a.collection(Disc).create({ id: 'd' });
    a.collection(Dot).create({ id: 'o' });
    void b.subscribe({ types: ['shape', 'disc', 'dot'] });
    const flush = async () => {
      for (let i = 0; i < 6; i++) await l.flush();
    };
    return { a, b, flush };
  };

  it('a base class covers only the documents created as it', async () => {
    const { a, b, flush } = await pair();
    a.grants.grant(atHome('A', 'B', ['shape'], READ));
    await flush();
    expect(idsOf(b.collection(Shape) as never)).toEqual(['s']);
  });

  it('`grants.types` lists a class with what extends it', async () => {
    const { a, b, flush } = await pair();
    expect(a.grants.types().sort()).toEqual(['disc', 'dot', 'shape', 'wheel']);
    expect(a.grants.types(Part)).toEqual(['wheel']);
    expect(a.grants.types(Disc, 'wheel').sort()).toEqual(['disc', 'dot', 'wheel']);
    expect(() => a.grants.types('odd')).toThrow(/not declared/);
    a.grants.grant(atHome('A', 'B', a.grants.types(Disc), READ));
    await flush();
    expect(idsOf(b.collection(Shape) as never).sort()).toEqual(['d', 'o']);
  });
});

type Row = { doc: never; v: HLC; mountedAt?: number };
/** Keeps what a peer stores, and puts it into the next one. */
function store() {
  const rows = new Map<string, Map<string, Row>>();
  const keep = (p: MeshPeer, rtype: string) => {
    const t = rows.get(rtype) ?? new Map<string, Row>();
    rows.set(rtype, t);
    colOf<Doc>(p, rtype).onCommitted((c: AppliedChange<Doc>) => {
      if (c.op === 'remove') t.delete(c.id);
      else
        t.set(c.id, {
          doc: structuredClone(c.doc) as never,
          v: c.v!,
          ...(c.mountedAt !== undefined ? { mountedAt: c.mountedAt } : {}),
        });
    });
  };
  const load = (p: MeshPeer) => {
    for (const [rtype, t] of rows)
      for (const { doc, ...r } of t.values()) colOf(p, rtype).put(doc, r);
  };
  return { keep, load, rows };
}

describe('stored grants', () => {
  it('a restarted issuer serves by them, with nobody issuing again', async () => {
    const db = store();
    const first = make('A');
    for (const t of ['node', GRANT_RTYPE]) db.keep(first, t);
    nodes(first).create({ id: 'n', x: 1 });
    first.grants.grant(atHome('A', 'B', ['node'], { read: true, update: true }, { id: 'g' }));
    first.grants.grant(atHome('A', 'B', ['node'], RUCD, { id: 'gone' }));
    first.grants.revoke('gone');
    first.close();

    const a = make('A');
    db.load(a);
    db.keep(a, GRANT_RTYPE);
    expect(mine(a)).toEqual(['g']);
    const l = createLoopbackPair('A', 'B');
    const b = make('B');
    a.addTransport(l.a);
    b.addTransport(l.b);
    void b.subscribe({ types: ['node'] });
    const flush = async () => {
      for (let i = 0; i < 6; i++) await l.flush();
    };
    await flush();
    expect(nodes(b).get('n')?.x).toBe(1);
    expect(await reason(nodes(b).set('n', 'x', 2), flush)).toBe('acked');
    a.grants.revoke('g');
    await flush();
    expect(nodes(b).get('n')).toBeUndefined();
    expect(db.rows.get(GRANT_RTYPE)!.size).toBe(0);
  });

  it('one that names a type the app dropped still counts for the rest', () => {
    const a = make('A');
    grantsOf(a).put(shared({ root: home('A'), types: ['old', 'node'] }), {
      v: { t: 1, c: 0, n: 'A' },
      place: { parent: home('A'), order: '' },
    });
    expect(mine(a)).toEqual(['toB']);
  });

  it('what the mesh derives is no document', async () => {
    const { a, t, b, flush } = await world();
    grantsOf(a).create(shared());
    await flush();
    expect(b.grants.list().map((g) => g.id)).toEqual(['via:A:toB']);
    expect(idsOf(grantsOf(b))).toEqual([]);
    expect(t.grants.list().map((g) => g.id)).toEqual(['home:A#t']);
    expect(() =>
      b.grants.grant(atHome('B', 'C', ['node'], READ, { id: 'via:A:toB' }))
    ).toThrow(/the mesh's/);
  });
});

describe('when a mount was made (decision 16)', () => {
  it('is kept beside the document, over writes and restarts', async () => {
    let t = 1000;
    const now = () => t;
    const db = store();
    const first = make('B', now);
    db.keep(first, 'mount');
    const mounts = colOf<Doc>(first, 'mount');
    const at = (p: MeshPeer) => p['core'].sharing.mountedAt('mount', 'm');
    mounts.create({ id: 'm' });
    expect(at(first)).toBeUndefined();
    t = 2000;
    mounts.set('m', 'to', { home: 'A', id: 'root' });
    expect(at(first)).toBe(2000);
    t = 3000;
    mounts.set('m', 'x', 4);
    mounts.set('m', '', { id: 'm', x: 5, to: { home: 'A', id: 'root' } });
    expect(at(first)).toBe(2000);
    expect(mounts.get('m')).toEqual({ id: 'm', x: 5, to: { home: 'A', id: 'root' } });
    // A write that is taken back changes nothing.
    const off = mounts.onCommitted(() => {
      throw new Error('disk full');
    });
    mounts.set('m', 'to', { home: 'A', id: 'kid' });
    off();
    expect(at(first)).toBe(2000);
    // (This store has no transactions: it is told what stands.)
    mounts.set('m', 'x', 6);
    first.close();

    t = 9000;
    const next = make('B', now);
    db.load(next);
    expect(at(next)).toBe(2000);
    colOf<Doc>(next, 'mount').set('m', 'to', { home: 'A', id: 'kid' });
    expect(at(next)).toBe(9000);
    colOf<Doc>(next, 'mount').remove('m');
    expect(at(next)).toBeUndefined();
  });
});
