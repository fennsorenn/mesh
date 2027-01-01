/** What a home takes from a peer that writes to it by hand: rights inside a
 *  set, stamps, order keys, and who may answer or speak for what. */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import { atNode, home, RUCD } from './grantShapes.js';
import { colOf, declare } from './declare.js';
import { rawSigner } from './raw.js';

const MODELS = {
  folder: { parents: ['home', 'folder'] },
  note: { parents: ['home', 'folder'] },
  secret: { parents: ['folder'] },
};
const at = (id: string, order = 'V', v?: object) => ({
  parent: { rtype: 'folder', id },
  order,
  ...(v ? { v } : {}),
});
const CREATE = { create: true, update: true };

/** Home S with folders R (shared) and P (private), and a bare link as E. */
async function setup() {
  const l = createLoopbackPair('S', 'E');
  const s = createMeshPeer({
    identity: { peerId: 'S' },
    models: declare(MODELS),
    transports: [l.a],
  });
  const got: any[] = [];
  const raw = rawSigner(declare(MODELS));
  let send!: (m: any) => void;
  l.b.start({
    peerConnected: (_id: string, link: any) => {
      send = (m) => link.send(raw.signed(m));
      send(raw.version);
    },
    peerDisconnected: () => {},
    message: (_from: string, m: any) => {
      got.push(m);
      if (m.t === 'ping')
        send({ t: 'pong', seq: m.seq, tSent: m.tSent, tRemote: Date.now() });
    },
    directory: {
      self: 'E',
      wanted: () => [],
      onWanted: () => () => {},
      signal: () => {},
      onSignal: () => () => {},
    },
  } as any);
  const folders = colOf<any>(s, 'folder');
  const notes = colOf<any>(s, 'note');
  folders.create({ id: 'R' });
  folders.create({ id: 'P' });
  notes.create({ id: 'priv', x: 'original' }, at('P'));
  let n = 0;
  const op = (o: object) => ({
    t: 'op',
    rtype: 'note',
    op: 'upsert',
    origin: 'E',
    ch: 'committed',
    v: { t: Date.now(), c: n++, n: 'E' },
    ...o,
  });
  await l.flush();
  return {
    s,
    l,
    got,
    folders,
    notes,
    op,
    say: async (...ms: object[]) => {
      for (const m of ms) send(m);
      await l.flush();
    },
    grant: async (rights: object) => {
      s.grants.grant(atNode('R', 'E', ['note'], rights, 'folder'));
      await l.flush();
    },
    /** E shares its folder ER with S. */
    share: async (rights: object) => {
      send({
        t: 'grants',
        grants: [
          {
            id: 'g',
            issuer: 'E',
            grantee: 'S',
            root: { rtype: 'folder', id: 'ER' },
            types: ['note', 'folder'],
            rights,
            kind: 'yours',
          },
        ],
      });
      await l.flush();
      send(
        op({
          rtype: 'folder',
          id: 'ER',
          data: { id: 'ER' },
          at: { parent: home('E'), order: 'V' },
        })
      );
      send(op({ id: 'en', data: { id: 'en' }, at: at('ER') }));
      await l.flush();
    },
    acks: () =>
      got.filter((m) => m.t === 'ack').map((m) => [m.status, m.reason]),
  };
}

beforeEach(() => {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
});
afterEach(() => vi.restoreAllMocks());

describe('the rights of a set', () => {
  it.each([
    [
      'create, then move out of the granted folder',
      CREATE,
      (op: any) => [
        op({ id: 'n', data: { id: 'n' }, at: at('R'), ack: '1' }),
        op({ op: 'move', id: 'n', at: at('P'), ack: '2' }),
      ],
    ],
    [
      'remove, then create elsewhere',
      { create: true, delete: true },
      (op: any) => [
        op({ op: 'remove', id: 'old', ack: '1' }),
        op({ id: 'old', data: { id: 'old' }, at: at('P'), ack: '2' }),
      ],
    ],
    [
      'two creates of one id, the older at the granted place',
      CREATE,
      (op: any) => {
        const older = op({ id: 'n', data: { id: 'n' }, at: at('R'), ack: '1' });
        return [op({ ...older, v: op({}).v, at: at('P'), ack: '2' }), older];
      },
    ],
  ])('%s', async (_name, rights, ops) => {
    const x = await setup();
    x.notes.create({ id: 'old' }, at('R'));
    await x.grant(rights);
    await x.say({ t: 'tx', ops: ops(x.op) });
    expect(new Set(x.acks().map(([, why]) => why))).toEqual(
      new Set(['denied'])
    );
    expect(x.s.tree.children('P').map((c) => c.id)).toEqual(['priv']);
  });

  it('a used id is told only to who may create there', async () => {
    const x = await setup();
    colOf<any>(x.s, 'secret').create({ id: 'hidden' }, at('P'));
    await x.grant(CREATE);
    const make = (id: string, where: string, ack: string) =>
      x.op({ id, data: { id }, at: at(where), ack });
    await x.say(make('hidden', 'P', '1'), make('free', 'P', '2'));
    expect(x.acks()).toEqual([
      ['rejected', 'denied'],
      ['rejected', 'denied'],
    ]);
    await x.say(make('hidden', 'R', '3'));
    expect(x.acks()[2][1]).toMatch(/^id-in-use/);
  });
});

describe('stamps and keys off the wire', () => {
  it('a stamp no clock can count on from is dropped with its message', async () => {
    const x = await setup();
    for (const t of [1e300, Number.MAX_SAFE_INTEGER, NaN, 'soon', -1])
      await x.say(
        x.op({ op: 'patch', id: 'priv', path: 'x', data: 1, v: { t, c: 0, n: 'E' } })
      );
    x.notes.set('priv', 'x', 'first');
    x.notes.set('priv', 'x', 'second');
    expect(x.notes.get('priv').x).toBe('second');
    expect(x.s.clock.tick().t).toBeLessThan(Date.now() + 1000);
  });

  it('a refused write from the far future doesn’t set the home’s clock', async () => {
    const x = await setup();
    const v = { t: Date.now() + 1e9, c: 0, n: 'E' };
    await x.say(x.op({ op: 'patch', id: 'priv', path: 'x', data: 1, v }));
    expect(x.notes.get('priv').x).toBe('original');
    expect(x.s.clock.tick().t).toBeLessThan(Date.now() + 1000);
  });

  it('a place stamped ahead can still be changed here', async () => {
    const x = await setup();
    await x.grant(RUCD);
    const v = { t: Date.now() + 5000, c: 0, n: 'E' };
    await x.say(x.op({ id: 'n', data: { id: 'n' }, at: at('R', 'V', v), ack: '1' }));
    x.notes.move('n', { parent: home('S') });
    expect(x.s.tree.parentOf('n')?.id).toBe('S');
  });

  it('refused writes to unknown ids leave nothing behind', async () => {
    const x = await setup();
    for (let i = 0; i < 20; i++)
      await x.say(x.op({ op: 'patch', id: `ghost${i}`, path: 'x', data: 1 }));
    expect(x.notes.replica.tombstones()).toEqual([]);
  });

  it('an order key nothing fits next to is refused', async () => {
    const x = await setup();
    await x.grant(RUCD);
    for (const [i, key] of ['A', 'A0', '-', 'é', 'z'.repeat(5000)].entries())
      await x.say(
        x.op({ id: `n${i}`, data: { id: `n${i}` }, at: at('R', key), ack: `${i}` })
      );
    expect(x.acks().map(([s]) => s)).toEqual([
      'acked',
      ...Array(4).fill('rejected'),
    ]);
    x.notes.create({ id: 'mine' }, { before: 'n0' });
    expect(x.s.tree.children('R').map((c) => c.id)).toEqual(['mine', 'n0']);
  });
});

describe('who speaks for what', () => {
  it('a grant on our own home makes nobody a source for it', async () => {
    const x = await setup();
    await x.say(
      {
        t: 'grants',
        grants: [
          {
            id: 'g',
            issuer: 'E',
            grantee: 'S',
            root: home('S'),
            types: ['note'],
            rights: RUCD,
            kind: 'yours',
          },
        ],
      },
      x.op({ op: 'patch', id: 'priv', path: 'x', data: 'theirs', ack: '1' })
    );
    expect(x.acks()).toEqual([['rejected', 'denied']]);
    expect(x.notes.get('priv').x).toBe('original');
  });

  it('who shares a document can’t put it into our own tree', async () => {
    const x = await setup();
    await x.share({ read: true });
    await x.say(x.op({ op: 'move', id: 'en', at: at('P', 'W') }));
    expect(x.s.tree.parentOf('en')?.id).toBe('ER');
    await x.say(x.op({ id: 'new', data: { id: 'new' }, at: at('P', 'W') }));
    expect(x.notes.get('new')).toBeUndefined();
  });

  it('a snapshot changes nothing of our own', async () => {
    const x = await setup();
    void x.s.subscribe({ types: ['note', 'folder'] });
    await x.share({ read: true });
    const sub = x.got.find((m) => m.t === 'sub');
    const v = { t: Date.now() + 1000, c: 0, n: 'E' };
    const doc = (id: string, parent: string) => ({
      rtype: 'note',
      id,
      doc: { id, x: 'theirs' },
      ch: 'committed',
      v,
      at: at(parent, 'W'),
    });
    await x.say({
      t: 'sub_ok',
      subId: sub.subId,
      docs: [doc('priv', 'P'), doc('priv2', 'P'), doc('en', 'ER')],
      tombstones: [],
      complete: [],
      watermark: v,
    });
    expect(x.notes.get('en').x).toBe('theirs');
    expect(x.notes.get('priv').x).toBe('original');
    expect(x.notes.get('priv2')).toBeUndefined();
  });

  it('a correction counts for the document written, not another', async () => {
    const x = await setup();
    await x.share(RUCD);
    const lt = createLoopbackPair('S', 'S#t');
    x.s.addTransport(lt.a);
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      models: declare(MODELS),
      transports: [lt.b],
    });
    const types = ['note', 'folder'];
    x.s.grants.grant({ grantee: 'S', root: home('S'), types, rights: RUCD });
    const both = async () => {
      for (let i = 0; i < 6; i++) {
        await x.l.flush();
        await lt.flush();
      }
    };
    await both();
    void t.subscribe({ types });
    await both();
    t.collection('note');
    // The tab writes the shared document by hand, through its server.
    (t as any).core.links.get('S').send({
      ...x.op({ op: 'patch', id: 'en', path: 'x', data: 1, ack: 'w' }),
      origin: 'S#t',
    });
    await both();
    const sent = x.got
      .flatMap((m) => (m.t === 'tx' ? m.ops : [m]))
      .find((m) => m.t === 'op' && m.ack);
    expect(sent.id).toBe('en');
    await x.say({
      t: 'ack',
      opId: sent.ack,
      status: 'corrected',
      rtype: 'note',
      id: 'priv',
      value: { id: 'priv', x: 'theirs' },
      v: { t: Date.now() + 1000, c: 0, n: 'E' },
      at: at('P'),
    });
    expect(x.notes.get('priv').x).toBe('original');
  });
});

describe('who a write says it is from', () => {
  // What S lets its own participants do, a peer elsewhere may not.
  const forged = async (origin: string, o: object = {}) => {
    const x = await setup();
    x.s.grants.grant(atNode('R', 'S', ['note'], RUCD, 'folder'));
    x.s.grants.grant(atNode('R', 'S#t', ['note'], RUCD, 'folder'));
    await x.grant({ read: true, update: true, create: true });
    await x.say(
      x.op({ id: 'n', data: { id: 'n' }, at: at('R'), origin, ...o })
    );
    return x;
  };

  it.each(['S', 'S#t'])('not from the receiver: %s', async (origin) => {
    const x = await forged(origin, { ack: '1' });
    // (Of a tab's writes, S knows the signature, and it isn't theirs.)
    expect(x.acks()).toEqual([
      ['rejected', origin === 'S' ? 'denied' : "unknown-key: 'S#t'"],
    ]);
    expect(x.notes.get('n')).toBeUndefined();
    // It refuses the set it is in.
    const y = await setup();
    await y.grant(CREATE);
    await y.say({
      t: 'tx',
      ops: [
        y.op({ id: 'a', data: { id: 'a' }, at: at('R'), ack: '1' }),
        y.op({ id: 'b', data: { id: 'b' }, at: at('R'), ack: '2', origin }),
      ],
    });
    const why = origin === 'S' ? 'denied' : 'bad-signature';
    expect(y.acks()).toEqual([
      ['rejected', why],
      ['rejected', why],
    ]);
    expect(y.notes.get('a')).toBeUndefined();
    // Nor without an ack.
    expect((await forged(origin)).notes.get('n')).toBeUndefined();
  });

  it('its own, and what it says is its participant’s, count as before', async () => {
    for (const origin of ['E', 'E#t']) {
      const x = await forged(origin, { ack: '1' });
      if (origin === 'E') expect(x.acks()).toEqual([['acked', undefined]]);
      else expect(x.acks().length).toBe(1); // by the grants of E#t
    }
  });
});

it('a write that leaves no object is refused', async () => {
  const x = await setup();
  await x.grant({ ...CREATE, read: true });
  await x.say(x.op({ id: 'n', data: { id: 'n' }, at: at('R'), ack: '0' }));
  const bad: object[] = [null, 5, 'x', [], undefined].flatMap((data) => [
    { data, at: at('R') },
    { op: 'patch', data },
    { op: 'patch', path: '', data },
    { op: 'fields', data: [{ path: '', value: data }] },
  ]);
  bad.push({ op: 'fields', data: [{ path: '', gone: true }] });
  for (const id of ['n', 'fresh'])
    for (const [i, o] of bad.entries())
      await x.say(x.op({ id, ack: `${id}${i}`, ...o }));
  expect(x.acks().length).toBe(1 + 2 * bad.length);
  expect(x.acks().slice(1).every(([s]) => s === 'rejected')).toBe(true);
  expect(x.notes.get('n')).toEqual({ id: 'n' });
  expect(x.notes.get('fresh')).toBeUndefined();
});

it('a position that is none is refused', async () => {
  const x = await setup();
  await x.grant(CREATE);
  const bad = ['top', 5, null, {}, { before: 1 }, { before: 'a', after: 'b' }];
  for (const [i, where] of bad.entries())
    await x.say(
      x.op({ id: 'n', data: { id: 'n' }, at: { ...at('R'), where }, ack: `${i}` })
    );
  expect(x.acks()).toEqual(bad.map(() => ['rejected', 'no-place']));
  await x.say(
    x.op({ id: 'n', data: { id: 'n' }, at: { ...at('R'), where: 'end' }, ack: 'y' })
  );
  expect(x.acks().at(-1)).toEqual(['acked', undefined]);
  // The position is for the home only.
  expect(x.notes.replica.placeOf('n')).not.toHaveProperty('where');
});
