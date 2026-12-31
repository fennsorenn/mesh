/** Write outcomes, peer-wide (0.4 decision 27): every write that doesn't end
 *  as it was made is told to `onOutcome`, or logged. */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ReportedOutcome, WriteInfo } from '../src/collection.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { colOf, declare } from './declare.js';
import { home } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
  name?: string;
}

let logged: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  logged = vi.spyOn(console, 'error').mockImplementation(() => {});
});
const open: MeshPeer[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
  vi.restoreAllMocks();
});

/** The home refuses a name `bad` and trims the others. */
const rule = (raw: unknown, ctx: { decides: boolean }) => {
  const d = raw as Doc;
  if (d.name === 'wrong') throw new Error('wrong');
  if (!ctx.decides || d.name === undefined) return d;
  if (d.name === 'bad') throw new Error('bad name');
  return { ...d, name: d.name.trim() };
};
const MODELS = declare({
  doc: { parents: ['home', 'doc'], channels: ['committed', 'runtime', 'preview'], validate: rule },
  cmd: { message: true, validate: rule },
} as never);

/** Server S with doc `d`, and its tab. */
async function world() {
  const lb = createLoopbackPair('S', 'S#a');
  let deaf = false;
  const peer = (id: string, transport: typeof lb.a) => {
    const p = createMeshPeer({
      models: MODELS,
      identity: { peerId: id },
      ackTimeoutMs: 40,
      transports: [
        {
          start: (h) =>
            transport.start({
              ...h,
              message: (from, m) => {
                if (!(deaf && m.t === 'ack')) h.message(from, m);
              },
            }),
          stop: () => transport.stop(),
        },
      ],
    });
    open.push(p);
    return p;
  };
  const s = peer('S', lb.a);
  const a = peer('S#a', lb.b);
  colOf<Doc>(s, 'doc').create({ id: 'd', x: 0, name: 'n' });
  s.mailboxes.create('cmd', { id: 'box' });
  s.grants.grant({
    grantee: 'S',
    root: home('S'),
    types: ['doc', 'cmd', 'mailbox'],
    rights: { read: true, update: true, create: true },
  });
  const flush = async () => {
    for (let i = 0; i < 6; i++) await lb.flush();
  };
  await flush();
  await a.subscribe({ types: ['doc', 'mailbox'] });
  await flush();
  const seen: [ReportedOutcome, WriteInfo][] = [];
  return {
    s,
    a,
    docs: colOf<Doc>(a, 'doc'),
    flush,
    seen,
    watch: () => a.onOutcome((...o) => void seen.push(o)),
    deafen: () => (deaf = true),
  };
}

describe('onOutcome', () => {
  it('hears of every write that is refused or corrected, here or at its home', async () => {
    const w = await world();
    w.watch();
    w.docs.set('d', 'name', 'wrong');
    w.docs.set('d', 'name', 'bad');
    w.docs.set('d', 'name', ' padded ');
    w.docs.remove('d');
    w.docs.move('gone', { at: 'start' });
    w.docs.update('d', { x: 1, name: 'bad' });
    w.docs.create({ id: 'e', name: 'bad' }, { parent: home('S') });
    w.docs.save('none');
    await w.flush();
    const doc = { rtype: 'doc', id: 'd', channel: 'committed' };
    const by = (f: (x: WriteInfo) => boolean) => w.seen.filter(([, i]) => f(i));
    expect(by((i) => i.path === 'name')).toEqual([
      [{ status: 'rejected', reason: 'wrong' }, { ...doc, op: 'patch', path: 'name' }],
      [expect.objectContaining({ status: 'rejected', reason: 'bad name' }), { ...doc, op: 'patch', path: 'name' }],
      [expect.objectContaining({ status: 'corrected', value: { id: 'd', x: 0, name: 'padded' } }), { ...doc, op: 'patch', path: 'name' }],
    ]);
    expect(by((i) => i.path !== 'name').map(([o, i]) => `${i.op} ${i.id} ${o.status}`).sort()).toEqual([
      'move gone rejected',
      'patch d rejected',
      'remove d rejected',
      'upsert e rejected',
      'upsert none rejected',
    ]);
    expect(logged).not.toHaveBeenCalled();
  });

  it('and of none that ends as it was made', async () => {
    const w = await world();
    w.watch();
    w.docs.set('d', 'x', 1);
    w.docs.set('d', 'x', 2, { channel: 'preview' });
    w.docs.create({ id: 'r' }, { channel: 'runtime', parent: home('S') });
    void w.a.mailboxes.open('cmd', 'box').send({ name: 'go' });
    await w.flush();
    expect(w.seen).toEqual([]);
    expect(logged).not.toHaveBeenCalled();
  });

  it('once of a removal, whatever it takes along', async () => {
    const w = await world();
    const docs = colOf<Doc>(w.s, 'doc');
    docs.create({ id: 'c' }, { parent: { rtype: 'doc', id: 'd' } });
    docs.onCommitted((c) => {
      if (c.op === 'remove' && c.id === 'd') throw new Error('disk full');
    });
    w.s.onOutcome((...o) => void w.seen.push(o));
    docs.remove('d');
    await w.flush();
    expect(w.seen).toMatchObject([[{ reason: 'disk full' }, { op: 'remove', id: 'd' }]]);
    expect(docs.get('c')).toBeDefined();
  });

  it('of one nobody answered', async () => {
    const w = await world();
    w.watch();
    w.deafen();
    w.docs.set('d', 'x', 1);
    await vi.waitFor(() => expect(w.seen).toHaveLength(1));
    expect(w.seen[0]).toMatchObject([{ status: 'reverted' }, { id: 'd', path: 'x' }]);
  });

  it('of a change to a document that is not here: it is lost', async () => {
    const w = await world();
    w.watch();
    w.docs.set('gone', 'x', 1);
    w.s.onOutcome((...o) => void w.seen.push(o));
    colOf<Doc>(w.s, 'doc').update('gone', { x: 1 });
    await w.flush();
    const lost = { status: 'rejected', reason: "not-found: doc 'gone'" };
    expect(w.seen).toMatchObject([
      [lost, { id: 'gone', path: 'x' }],
      [lost, { id: 'gone' }],
    ]);
  });

  it('of a layer that is refused, on its channel', async () => {
    const w = await world();
    w.watch();
    w.docs.set('d', 'name', 'wrong', { channel: 'runtime' });
    await w.flush();
    expect(w.seen).toEqual([
      [
        { status: 'rejected', reason: 'wrong' },
        { rtype: 'doc', id: 'd', op: 'patch', path: 'name', channel: 'runtime' },
      ],
    ]);
  });

  it('of a removed key', async () => {
    const w = await world();
    w.watch();
    w.s.grants.list().forEach((g) => w.s.grants.revoke(g.id));
    w.docs.removeKey('d', 'x');
    await w.flush();
    expect(w.seen).toMatchObject([[{ status: 'rejected' }, { op: 'patch', path: 'x' }]]);
  });

  it('of a message its mailbox refuses; a request tells its sender', async () => {
    const w = await world();
    w.watch();
    const box = w.a.mailboxes.open('cmd', 'box');
    box.send({ id: 'm', name: 'bad' });
    box.send({ id: 'q', name: 'bad' }, { quiet: true });
    const asked = box.request({ name: 'bad' });
    await w.flush();
    expect(await asked).toEqual({ status: 'error', reason: 'bad name' });
    expect(w.seen).toEqual([
      [
        { status: 'rejected', reason: 'bad name' },
        { rtype: 'cmd', id: 'm', op: 'send', channel: 'runtime', mailbox: 'box' },
      ],
    ]);
  });

  it('of what is undone, as such', async () => {
    const w = await world();
    w.docs.set('d', 'x', 1);
    await w.flush();
    w.watch();
    w.s.grants.list().forEach((g) => w.s.grants.revoke(g.id));
    w.a.undo();
    await w.flush();
    expect(w.seen).toMatchObject([[{ status: 'rejected' }, { id: 'd', replay: 'undo' }]]);
    expect(w.a.canRedo()).toBe(false);
  });

  it('nothing about a `quiet` write, whose caller looks itself', async () => {
    const w = await world();
    const quiet = { quiet: true };
    const all = () => [
      w.docs.set('d', 'name', 'bad', quiet),
      w.docs.update('d', { name: 'bad' }, quiet),
      w.docs.create({ id: 'e', name: 'bad' }, { parent: home('S'), ...quiet }),
      w.docs.removeKey('gone', 'x', quiet),
      w.docs.remove('d', quiet),
      w.docs.move('gone', { at: 'end' }, quiet),
      w.docs.save('none', quiet),
      w.a.mailboxes.create('cmd', { parent: { rtype: 'doc', id: 'd' }, ...quiet }),
    ];
    const first = Promise.all(all().map((h) => h.ack));
    await w.flush();
    for (const o of await first) expect(o.status).toBe('rejected');
    expect(logged).not.toHaveBeenCalled();
    w.watch();
    const second = Promise.all(all().map((h) => h.ack));
    await w.flush();
    await second;
    expect(w.seen).toEqual([]);
  });

  it('several hear it, one that throws stops none, one that left hears nothing', async () => {
    const w = await world();
    const off = w.watch();
    w.a.onOutcome(() => {
      throw new Error('oops');
    });
    w.watch();
    w.docs.set('d', 'name', 'wrong');
    await w.flush();
    expect(w.seen).toHaveLength(2);
    off();
    w.docs.set('d', 'name', 'wrong');
    await w.flush();
    expect(w.seen).toHaveLength(3);
  });
});

describe('without an observer', () => {
  it('refused writes are logged, corrected ones are not', async () => {
    const w = await world();
    w.docs.set('d', 'name', ' padded ');
    await w.flush();
    expect(logged).not.toHaveBeenCalled();
    w.docs.set('d', 'name', 'bad');
    void w.a.mailboxes.open('cmd', 'box').send({ id: 'm', name: 'bad' });
    await w.flush();
    expect(logged.mock.calls).toEqual([
      ["[mesh] write refused: bad name (patch doc 'd' name)"],
      ["[mesh] write refused: bad name (send cmd 'm' to 'box')"],
    ]);
    w.watch()();
    w.docs.set('d', 'name', 'wrong');
    await w.flush();
    expect(logged).toHaveBeenCalledTimes(3);
  });

  it('so is one nobody answered', async () => {
    const w = await world();
    w.deafen();
    w.docs.set('d', 'x', 1);
    await vi.waitFor(() =>
      expect(logged).toHaveBeenCalledWith(
        "[mesh] write refused: no answer from its home (patch doc 'd' x)"
      )
    );
  });
});

describe('a batch that waits', () => {
  it('what it writes after an await is not part of it, which is logged once', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const w = await world();
    const docs = colOf<Doc>(w.s, 'doc');
    const said = () => warn.mock.calls.filter(([m]) => String(m).includes('async batch()'));
    const out = w.s.batch(async () => {
      docs.set('d', 'x', 1);
      await null;
      docs.set('d', 'x', 9, { channel: 'preview' });
      expect(said()).toEqual([]);
      docs.set('d', 'x', 2);
      docs.set('d', 'x', 3);
      return 'done';
    });
    expect(await out).toBe('done');
    expect(said()).toHaveLength(1);
    expect(said()[0][0]).toContain("doc 'd' was written while");
    // An undo step each.
    w.s.undo();
    w.s.undo();
    expect(docs.get('d')?.x).toBe(1);
    // It is over.
    docs.set('d', 'x', 4);
    expect(said()).toHaveLength(1);
  });

  it('one that returns a promise and writes no more is fine; its failure is passed on', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const w = await world();
    const acks = w.a.batch(() =>
      Promise.all([w.docs.set('d', 'x', 1).ack, w.docs.set('d', 'name', 'y').ack])
    );
    await w.flush();
    expect((await acks).map((o) => o.status)).toEqual(['acked', 'acked']);
    await expect(w.s.batch(() => Promise.reject(new Error('mine')))).rejects.toThrow('mine');
    colOf<Doc>(w.s, 'doc').set('d', 'x', 5);
    expect(warn).not.toHaveBeenCalled();
  });
});
