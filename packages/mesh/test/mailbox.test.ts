/**
 * Mailboxes (0.4 decision 23): a message is taken once by every subscriber, and
 * kept by the mailbox's home as its channel and timeout say. Requests and
 * routing between tabs: control.test.ts.
 *
 * Topology: server S with the tabs S#a, S#b (and S#c), linked over loopbacks
 * that can drop; where a second server matters, H with the mailbox and S beside
 * it.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { defineChannel, type ChannelRef } from '../src/channels.js';
import { createLoopbackPair } from '../src/loopback.js';
import type { Mail, MailStore, StoredMail } from '../src/mailbox.js';
import { clockField, field, model, type ModelClass } from '../src/model.js';
import { createMeshPeer, type MeshPeer, type MeshPeerConfig } from '../src/peer.js';
import { Signer } from '../src/signing.js';
import type { GrantInput, Rights } from '../src/sync.js';
import type { MailMsg, MeshMessage } from '../src/wire.js';
import { MemoryMailStore } from './mailStore.js';

const quick = defineChannel('quick', { type: 'preview' });
const unsigned = defineChannel('open', { type: 'preview', signed: false });

@model('room', { parents: ['home', 'room'] })
class Room {
  @field('string') id!: string;
}
@model('cmd', {
  message: true,
  parents: ['home', 'room'],
  channels: ['runtime', 'committed', quick, unsigned],
})
class Cmd {
  @field('string') id!: string;
  @field('number') n!: number;
  @clockField() @field('timestamp') due?: number;
  static validate(c: Cmd): Cmd {
    if (typeof c.n !== 'number') throw new Error('n is a number');
    return c.n < 0 ? { ...c, n: 0 } : c;
  }
}
@model('other', { message: true })
class Other {
  @field('string') id!: string;
}
const MODELS: ModelClass[] = [Room, Cmd, Other];

interface World {
  peers: Map<string, MeshPeer>;
  sent: { from: string; to: string; msg: MeshMessage; lossy: boolean }[];
  add(id: string, cfg?: Partial<MeshPeerConfig>): MeshPeer;
  link(a: string, b: string): Promise<void>;
  cut(a: string, b: string): Promise<void>;
  settle(): Promise<void>;
  /** Lose what `drop` says; undefined: nothing. */
  drop?: (m: MailMsg, to: string) => boolean;
}

const open: MeshPeer[] = [];
afterEach(() => {
  for (const p of open.splice(0)) p.close();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

function world(): World {
  const peers = new Map<string, MeshPeer>();
  const pairs = new Map<string, ReturnType<typeof createLoopbackPair>>();
  const key = (a: string, b: string) => [a, b].sort().join('|');
  const w: World = {
    peers,
    sent: [],
    add(id, cfg = {}) {
      const p = createMeshPeer({
        models: MODELS,
        transports: [],
        ...cfg,
        identity: { peerId: id, ...cfg.identity },
      });
      open.push(p);
      peers.set(id, p);
      return p;
    },
    async link(a, b) {
      const pair = createLoopbackPair(a, b);
      pairs.set(key(a, b), pair);
      for (const [end, me, other] of [
        [pair.a, a, b],
        [pair.b, b, a],
      ] as const)
        peers.get(me)!.addTransport({
          start: (h) =>
            end.start({
              ...h,
              peerConnected: (peer, l) =>
                h.peerConnected(peer, {
                  ...l,
                  send: (m) => {
                    if (m.t === 'mail' && w.drop?.(m, other)) return;
                    w.sent.push({ from: me, to: other, msg: m, lossy: false });
                    l.send(m);
                  },
                  sendLossy: (m) => {
                    if (m.t === 'mail' && w.drop?.(m, other)) return;
                    w.sent.push({ from: me, to: other, msg: m, lossy: true });
                    l.send(m);
                  },
                }),
            }),
          stop: () => end.stop(),
        });
      await w.settle();
    },
    async cut(a, b) {
      const pair = pairs.get(key(a, b))!;
      pair.disconnect();
      pairs.delete(key(a, b));
      await w.settle();
    },
    async settle() {
      for (let i = 0; i < 8; i++) {
        if (vi.isFakeTimers()) await vi.advanceTimersByTimeAsync(1);
        else for (const p of pairs.values()) await p.flush();
        await Promise.resolve();
      }
    },
  };
  return w;
}

const ALL: Rights = { read: true, create: true };
const grant = (over: Partial<GrantInput> = {}): GrantInput => ({
  grantee: 'S',
  root: { rtype: 'home', id: 'S' },
  types: ['cmd', 'mailbox', 'room'],
  rights: ALL,
  ...over,
});

/** S with a mailbox `box`, and its tabs a and b. */
async function star(opts: Parameters<MeshPeer['mailboxes']['create']>[1] = {}, store?: MailStore) {
  const w = world();
  const s = w.add('S', { mailStore: store });
  s.grants.grant(grant());
  const made = s.mailboxes.create(Cmd, { id: 'box', ...opts });
  expect(await made.ack).toEqual({ status: 'acked' });
  const a = w.add('S#a');
  const b = w.add('S#b');
  await w.link('S', 'S#a');
  await w.link('S', 'S#b');
  return { w, s, a, b, box: made };
}

/** Subscribe `p` and collect the `n` of what comes. */
function collect(
  p: MeshPeer,
  opts?: Parameters<ReturnType<MeshPeer['mailboxes']['open']>['subscribe']>[1],
  id = 'box'
) {
  const got: number[] = [];
  const mails: Mail<any>[] = [];
  const sub = p.mailboxes.open(Cmd, id).subscribe((m) => {
    got.push(m.data.n);
    mails.push(m);
  }, opts);
  return { got, mails, sub };
}

const send = (p: MeshPeer, n: number, id = 'box') =>
  p.mailboxes.open(Cmd, id).send({ id: `m${n}`, n }).ack;

describe('a mailbox', () => {
  it('is a document in the tree: listed, moved and removed like any other', async () => {
    const { w, s, a } = await star();
    s.collection(Room).create({ id: 'r' });
    expect(s.collection('mailbox').get('box')).toEqual({
      id: 'box',
      type: 'cmd',
      channel: 'runtime',
      timeoutMs: 60_000,
    });
    await a.subscribe({ types: ['mailbox'] });
    await w.settle();
    expect(a.collection('mailbox').get('box')).toBeDefined();
    const room = { rtype: 'room', id: 'r' };
    expect(await s.collection('mailbox').move('box', { parent: room }).ack).toEqual({
      status: 'acked',
    });
    expect(s.tree.parentOf('box')).toEqual(room);
  });

  it('sits only where its message type may', async () => {
    const { s } = await star();
    s.collection(Room).create({ id: 'r' });
    const parent = { rtype: 'room', id: 'r' };
    expect(await s.mailboxes.create(Cmd, { parent }).ack).toEqual({ status: 'acked' });
    expect(await s.mailboxes.create(Other, { parent }).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringContaining('parent-not-allowed'),
    });
  });

  it('takes a type of messages and one of its channels, for good', async () => {
    const { s } = await star();
    const col = s.collection('mailbox');
    const doc = { id: 'x', type: 'cmd', channel: 'runtime', timeoutMs: null };
    for (const bad of [{ type: 'room' }, { type: 'nope' }, { channel: 'preview' }, { timeoutMs: 0 }])
      expect(await col.create({ ...doc, ...bad }).ack).toMatchObject({ status: 'rejected' });
    expect(await col.set('box', 'channel', 'quick').ack).toMatchObject({ status: 'rejected' });
    expect(await s.mailboxes.create(Cmd, { id: 'box', channel: quick }).ack).toMatchObject({
      status: 'rejected',
    });
    // Made again with another timeout: that is how it is set.
    expect(await s.mailboxes.create(Cmd, { id: 'box', timeoutMs: 5 }).ack).toEqual({
      status: 'acked',
    });
    expect(col.get('box')).toMatchObject({ timeoutMs: 5 });
  });

  it('is what messages go to: there are no documents of their type', async () => {
    const { s } = await star();
    expect(() => s.collection(Cmd)).toThrow(/type of messages/);
    expect(() => s.mailboxes.open('room', 'box')).toThrow(/no type of messages/);
    expect(s.grants.types(Cmd)).toEqual(['cmd']);
  });
});

describe('delivery', () => {
  it('every subscriber gets every message once, in order', async () => {
    const { w, s, a, b } = await star();
    const at = [collect(s), collect(a), collect(b)];
    await w.settle();
    expect(at.map((x) => x.sub.state)).toEqual(['active', 'active', 'active']);
    const acks = [send(s, 1), send(a, 2), send(a, 3), send(b, 4)];
    await w.settle();
    expect(await Promise.all(acks)).toEqual(Array(4).fill({ status: 'acked' }));
    expect([...at[0].got].sort()).toEqual([1, 2, 3, 4]);
    for (const x of at) expect(x.got).toEqual(at[0].got);
    expect(at[0].got.indexOf(2)).toBeLessThan(at[0].got.indexOf(3));
    const m = at[2].mails.find((x) => x.data.n === 2)!;
    expect(m).toMatchObject({ id: 'm2', from: 'S#a', data: { id: 'm2', n: 2 } });
    expect(m.reply).toBeUndefined();
  });

  it('one sent again because nobody said it had come is queued once', async () => {
    const { w, a, b } = await star();
    const at = collect(b);
    await w.settle();
    w.drop = (m) => m.body.k === 'sent';
    void send(a, 1);
    await w.settle();
    w.drop = undefined;
    const again = send(a, 1);
    // Another one's id is no way in.
    const other = b.mailboxes.open(Cmd, 'box').send({ id: 'm1', n: 7 }).ack;
    await w.settle();
    expect(await again).toEqual({ status: 'acked' });
    expect(await other).toMatchObject({ reason: "id-in-use: 'm1'" });
    expect(at.got).toEqual([1]);
  });

  it('two subscriptions of one peer each get every message', async () => {
    const { w, a, b } = await star();
    const one = collect(a);
    const two = collect(a);
    await w.settle();
    void send(b, 1);
    await w.settle();
    expect([one.got, two.got]).toEqual([[1], [1]]);
  });

  it('is checked and corrected by the model, where it is sent and at the home', async () => {
    const { w, s, a, b } = await star();
    const at = collect(b);
    await w.settle();
    expect(await a.mailboxes.open(Cmd, 'box').send({ n: 'x' } as never).ack).toEqual({
      status: 'rejected',
      reason: 'n is a number',
    });
    void send(a, -3);
    await w.settle();
    expect(at.got).toEqual([0]);
    // One whose sender didn't check.
    const raw: MailMsg = {
      t: 'mail',
      to: 'S',
      from: 'S#a',
      box: 'box',
      body: { k: 'send', type: 'cmd', id: 'bad', data: { n: 'x' }, v: { t: 1, c: 0, n: 'S#a' } },
    };
    (a as any).core.signer.signMail(raw);
    (a as any).core.routing.transmit('S', raw);
    await w.settle();
    expect(at.got).toEqual([0]);
    expect((s as any).core.mail.boxes.get('box').queue).toHaveLength(1);
  });

  it('moves the position once the callback is done, also when it fails', async () => {
    const { w, s, a, b } = await star({ timeoutMs: Infinity });
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const held: (() => void)[] = [];
    a.mailboxes.open(Cmd, 'box').subscribe((m) => {
      if (m.data.n === 3) throw new Error('no');
      return new Promise<void>((r) => held.push(r));
    });
    await w.settle();
    for (const n of [1, 2, 3]) void send(b, n);
    await w.settle();
    const left = () => (s as any).core.mail.boxes.get('box').queue.map((m: StoredMail) => m.id);
    expect(left()).toEqual(['m1', 'm2', 'm3']);
    // The second is done, the first isn't: nothing is.
    held[1]();
    await w.settle();
    expect(left()).toEqual(['m1', 'm2', 'm3']);
    held[0]();
    await w.settle();
    expect(left()).toEqual([]);
    expect(error).toHaveBeenCalledTimes(1);
  });

  it('puts the times in it on the clock of who gets it', async () => {
    let ahead = 0;
    const w = world();
    const s = w.add('S');
    s.grants.grant(grant());
    s.mailboxes.create(Cmd, { id: 'box' });
    ahead = 5_000;
    const a = w.add('S#a', { now: () => Date.now() + ahead });
    const b = w.add('S#b', { now: () => Date.now() - ahead });
    await w.link('S', 'S#a');
    await w.link('S', 'S#b');
    const at = collect(b);
    await w.settle();
    const due = a.now();
    void a.mailboxes.open(Cmd, 'box').send({ id: 'x', n: 1, due });
    await w.settle();
    expect(Math.abs(at.mails[0].data.due - b.now())).toBeLessThan(500);
    expect(Math.abs(at.mails[0].at - b.now())).toBeLessThan(500);
  });

  it('puts them there too when a server passes it on', async () => {
    const w = world();
    const h = w.add('H');
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' } }));
    h.mailboxes.create(Cmd, { id: 'box' });
    w.add('S', { now: () => Date.now() + 40_000 });
    const a = w.add('S#a', { now: () => Date.now() - 5_000 });
    await w.link('H', 'S');
    await w.link('S', 'S#a');
    const [there, here] = [collect(h), [] as Mail<any>[]];
    const box = a.mailboxes.open(Cmd, 'box', { home: 'H' });
    box.subscribe((m) => void here.push(m));
    await w.settle();
    void box.send({ id: 'x', n: 1, due: a.now() });
    await w.settle();
    expect(Math.abs(there.mails[0].data.due - h.now())).toBeLessThan(500);
    expect(Math.abs(here[0].data.due - a.now())).toBeLessThan(500);
    expect(Math.abs(here[0].at - a.now())).toBeLessThan(500);
  });

  it('puts those in a reply on the clock of who asked', async () => {
    const w = world();
    const h = w.add('H', { now: () => Date.now() + 90_000 });
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' } }));
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' }, grantee: 'T' }));
    h.mailboxes.create(Cmd, { id: 'box' });
    w.add('S', { now: () => Date.now() + 40_000 });
    const a = w.add('S#a', { now: () => Date.now() - 5_000 });
    const t = w.add('T', { now: () => Date.now() - 70_000 });
    await w.link('H', 'S');
    await w.link('S', 'S#a');
    await w.link('H', 'T');
    let give: unknown;
    t.mailboxes.open(Cmd, 'box', { home: 'H' }).subscribe((m) => m.reply!(give));
    await w.settle();
    const ask = async () => {
      const o = a.mailboxes.open(Cmd, 'box', { home: 'H' }).request({ n: 1 });
      await w.settle();
      return ((await o) as { data: any }).data;
    };
    give = { due: t.now(), other: 5 };
    const got = await ask();
    expect(Math.abs(got.due - a.now())).toBeLessThan(500);
    expect(got.other).toBe(5);
    for (give of [[1, 2], 'text', 7, null]) expect(await ask()).toEqual(give);
  });

  it('drops a malformed one', async () => {
    const { w, s, a } = await star();
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const m = { t: 'mail', to: 'S', from: 'S#a', box: 'box' };
    for (const body of [null, { k: 'send', type: 'cmd', id: 'x', data: 3 }, { k: 'sub', name: 'x' }, { k: 'zzz' }])
      (a as any).core.links.get('S').send({ ...m, body });
    await w.settle();
    expect(warn).toHaveBeenCalledTimes(4);
    expect((s as any).core.mail.boxes.size).toBe(0);
  });
});

describe('how long a message is kept', () => {
  it('with a timeout: that long, for whoever subscribes by then', async () => {
    vi.useFakeTimers();
    const { w, s, a, b } = await star({ timeoutMs: 1_000 });
    const first = collect(a);
    await w.settle();
    void send(s, 1);
    await w.settle();
    expect(first.got).toEqual([1]);
    await vi.advanceTimersByTimeAsync(600);
    void send(s, 2);
    await w.settle();
    const late = collect(b);
    await w.settle();
    expect(late.got).toEqual([1, 2]);
    await vi.advanceTimersByTimeAsync(600);
    const later = collect(b);
    await w.settle();
    expect(later.got).toEqual([2]);
    await vi.advanceTimersByTimeAsync(600);
    expect((s as any).core.mail.boxes.get('box').queue).toEqual([]);
  });

  it('without: until every subscriber there is, and one at least, has it', async () => {
    vi.useFakeTimers();
    const { w, s, a, b } = await star({ timeoutMs: Infinity });
    void send(s, 1);
    await w.settle();
    await vi.advanceTimersByTimeAsync(60 * 60_000);
    // b is slow with the first.
    let done!: () => void;
    b.mailboxes
      .open(Cmd, 'box')
      .subscribe((m) => (m.data.n === 1 ? new Promise<void>((r) => (done = r)) : undefined));
    const one = collect(a);
    await w.settle();
    expect(one.got).toEqual([1]);
    expect((s as any).core.mail.boxes.get('box').queue).toHaveLength(1);
    done();
    await w.settle();
    expect((s as any).core.mail.boxes.get('box').queue).toHaveLength(0);
    const late = collect(a);
    await w.settle();
    expect(late.got).toEqual([]);
  });

  it('one that nobody empties is reported once it is long, and keeps all', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const w = world();
    const s = w.add('S', { mailWarnAt: 2 });
    s.mailboxes.create(Cmd, { id: 'box', timeoutMs: Infinity });
    s.mailboxes.create(Cmd, { id: 'short', timeoutMs: 50_000 });
    const fill = async (from: number, id = 'box') => {
      for (let n = from; n < from + 4; n++) void send(s, n, id);
      await w.settle();
    };
    await fill(1, 'short');
    expect(warn).not.toHaveBeenCalled();
    await fill(1);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toMatch(/mailbox 'box' holds 3 messages/);
    const at = collect(s);
    await w.settle();
    expect(at.got).toEqual([1, 2, 3, 4]);
    await fill(5); // Someone empties it.
    expect(warn).toHaveBeenCalledTimes(1);
    at.sub.unsubscribe();
    await w.settle();
    await fill(9);
    expect(warn).toHaveBeenCalledTimes(2);
  });

  it('follows the timeout of the mailbox as it changes', async () => {
    vi.useFakeTimers();
    const { w, s, a } = await star({ timeoutMs: Infinity });
    void send(s, 1);
    await w.settle();
    await vi.advanceTimersByTimeAsync(2_000);
    s.mailboxes.create(Cmd, { id: 'box', timeoutMs: 1_000 });
    await w.settle();
    const at = collect(a);
    await w.settle();
    expect(at.got).toEqual([]);
  });

  it('a lossy one keeps nothing: who is there gets it, on the lossy way', async () => {
    const { w, s, a, b } = await star({ channel: quick });
    const at = collect(a);
    await w.settle();
    w.sent.length = 0;
    void send(s, 1);
    await w.settle();
    // One is lost on its way, and doesn't come again.
    w.drop = (m) => m.body.k === 'mail' && (m.body.data as Cmd).n === 2;
    void send(s, 2);
    await w.settle();
    w.drop = undefined;
    void send(s, 3);
    await w.settle();
    expect(at.got).toEqual([1, 3]);
    expect(w.sent.filter((x) => x.msg.t === 'mail').every((x) => x.lossy)).toBe(true);
    const late = collect(b);
    await w.settle();
    expect(late.got).toEqual([]);
    expect((s as any).core.mail.boxes.get('box').queue).toEqual([]);
  });

  it('a sender that holds the lossy mailbox sends on the lossy way too', async () => {
    const { w, s, a } = await star({ channel: quick });
    const at = collect(s);
    await a.subscribe({ types: ['mailbox'] });
    await w.settle();
    w.sent.length = 0;
    expect(await send(a, 1)).toEqual({ status: 'unguarded' });
    await w.settle();
    expect(w.sent.filter((x) => x.msg.t === 'mail').map((x) => x.lossy)).toEqual([true]);
    expect(at.got).toEqual([1]);
  });
});

describe('who sent a message is proven, unless its channel says otherwise', () => {
  /** What a's message with n: 1 becomes on its way. */
  const sentAs = async (
    channel: ChannelRef,
    change: object,
    holds = true
  ) => {
    const { w, s, a } = await star({ channel }, new MemoryMailStore());
    const at = collect(s);
    if (holds) await a.subscribe({ types: ['mailbox'] });
    await w.settle();
    let signed: boolean | undefined;
    w.drop = (m) => {
      if (m.body.k === 'send') {
        signed = m.body.sig !== undefined;
        Object.assign(m.body, change);
      }
      return false;
    };
    void send(a, 1);
    await w.settle();
    return { got: at.got, signed };
  };
  const other = { data: { id: 'm1', n: 9 } };

  it.each<[string, ChannelRef]>([
    ['saved', 'committed'],
    ['runtime', 'runtime'],
    ['lossy', quick],
  ])('%s', async (_, channel) => {
    for (const holds of [true, false]) {
      expect(await sentAs(channel, {}, holds)).toEqual({ got: [1], signed: true });
      expect((await sentAs(channel, other, holds)).got).toEqual([]);
      // Nor by saying that it may get lost.
      for (const noAck of [true, undefined])
        expect((await sentAs(channel, { sig: undefined, noAck }, holds)).got).toEqual([]);
    }
  });

  it('on a channel that isn’t signed, it is taken at its word', async () => {
    expect(await sentAs(unsigned, {})).toEqual({ got: [1], signed: false });
    expect(await sentAs(unsigned, other)).toEqual({ got: [9], signed: false });
    // Not holding the mailbox, the sender can't know that it needn't sign.
    expect(await sentAs(unsigned, {}, false)).toEqual({ got: [1], signed: true });
  });
});

describe('the position of a subscription', () => {
  it('lasts through a gap: what came in it follows, and only that', async () => {
    const { w, s, a } = await star({ timeoutMs: Infinity });
    const at = collect(a);
    await w.settle();
    void send(s, 1);
    await w.settle();
    await w.cut('S', 'S#a');
    expect(at.sub.state).toBe('offline');
    void send(s, 2);
    void send(s, 3);
    await w.link('S', 'S#a');
    expect(at.sub.state).toBe('active');
    expect(at.got).toEqual([1, 2, 3]);
  });

  it('brings again what was lost on the way or not finished', async () => {
    const { w, s, a } = await star({ timeoutMs: Infinity });
    const at = collect(a, { name: 'x' });
    await w.settle();
    w.drop = (m) => m.body.k === 'mail';
    void send(s, 1);
    await w.settle();
    w.drop = undefined;
    await w.cut('S', 'S#a');
    await w.link('S', 'S#a');
    expect(at.got).toEqual([1]);

    // A tab that dies while it handles one, and comes back under its name.
    const b = w.peers.get('S#b')!;
    b.mailboxes.open(Cmd, 'box').subscribe(() => new Promise(() => {}), { name: 'y' });
    await w.settle();
    void send(s, 2);
    await w.settle();
    await w.cut('S', 'S#b');
    b.close();
    const again = w.add('S#b');
    await w.link('S', 'S#b');
    const back = collect(again, { name: 'y' });
    await w.settle();
    expect(back.got).toEqual([2]);
  });

  it('is kept for `keepMs` once the link is gone', async () => {
    vi.useFakeTimers();
    const { w, s, a, b } = await star({ timeoutMs: Infinity });
    collect(a, { keepMs: 1_000 });
    const stays = collect(b);
    await w.settle();
    const queue = () => (s as any).core.mail.boxes.get('box').queue.length;
    await w.cut('S', 'S#a');
    void send(s, 1);
    await w.settle();
    expect(stays.got).toEqual([1]);
    await vi.advanceTimersByTimeAsync(900);
    expect(queue()).toBe(1);
    await vi.advanceTimersByTimeAsync(200);
    expect(queue()).toBe(0);
  });

  it('is kept 60 s unless it says so', async () => {
    vi.useFakeTimers();
    const { w, s, a } = await star({ timeoutMs: Infinity });
    collect(a);
    await w.settle();
    await w.cut('S', 'S#a');
    const positions = () => (s as any).core.mail.boxes.get('box').positions.size;
    await vi.advanceTimersByTimeAsync(59_000);
    expect(positions()).toBe(1);
    await vi.advanceTimersByTimeAsync(2_000);
    expect(positions()).toBe(0);
  });

  it('ends with `unsubscribe`, also one said while the link was gone', async () => {
    const { w, s, a, b } = await star({ timeoutMs: Infinity });
    const one = collect(a, { keepMs: Infinity, name: 'one' });
    const two = collect(b, { keepMs: Infinity, name: 'two' });
    await w.settle();
    const positions = () => (s as any).core.mail.boxes.get('box').positions.size;
    one.sub.unsubscribe();
    await w.settle();
    expect(positions()).toBe(1);
    await w.cut('S', 'S#b');
    two.sub.unsubscribe();
    void send(s, 1);
    await w.settle();
    expect(positions()).toBe(1);
    await w.link('S', 'S#b');
    expect(positions()).toBe(0);
    expect([one.got, two.got]).toEqual([[], []]);
  });

  it('ends with one that a server between could not pass on', async () => {
    const w = world();
    const store = new MemoryMailStore();
    const h = w.add('H', { mailStore: store });
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' }, grantee: 'S#a' }));
    h.mailboxes.create(Cmd, { id: 'box', channel: 'committed' });
    const s = w.add('S');
    // (S has something of H's, so that they tell each other their keys.)
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' } }));
    const a = w.add('S#a');
    await w.link('H', 'S');
    await w.link('S', 'S#a');
    const box = a.mailboxes.open(Cmd, 'box', { home: 'H' });
    const got: number[] = [];
    const sub = box.subscribe((m) => void got.push(m.data.n), { keepMs: Infinity, name: 'x' });
    await w.settle();
    expect(sub.state).toBe('active');
    expect(store.boxes.get('box')!.positions).toHaveLength(1);
    await w.cut('H', 'S');
    sub.unsubscribe();
    await w.settle();
    void send(h, 1);
    await w.settle();
    expect(store.boxes.get('box')!.positions).toHaveLength(1);
    await w.link('H', 'S');
    expect(store.boxes.get('box')!.positions).toEqual([]);
    expect((a as any).core.mail.ending.size).toBe(0);
    // The name is free, and starts over.
    box.subscribe((m) => void got.push(m.data.n), { name: 'x' });
    await w.settle();
    expect(got).toEqual([1]);
    expect(s.id).toBe('S');
  });

  it('ends with its signal', async () => {
    const { w, s, a } = await star();
    const stop = new AbortController();
    const at = collect(a, { signal: stop.signal });
    await w.settle();
    stop.abort();
    void send(s, 1);
    await w.settle();
    expect(at.got).toEqual([]);
    expect(collect(a, { signal: stop.signal }).sub.state).toBe('offline');
  });

  it('for good needs a name, and a name is used once', async () => {
    const { a } = await star();
    expect(() => collect(a, { keepMs: Infinity })).toThrow(/name/);
    collect(a, { name: 'x' });
    expect(() => collect(a, { name: 'x' })).toThrow(/already subscribed/);
  });
});

describe('order', () => {
  /** H with the mailbox, its subscriber S#a behind S and linked directly too. */
  async function two() {
    const w = world();
    const h = w.add('H');
    const s = w.add('S');
    const a = w.add('S#a');
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' }, grantee: 'S#a' }));
    h.mailboxes.create(Cmd, { id: 'box' });
    await w.link('H', 'S');
    await w.link('S', 'S#a');
    const got: number[] = [];
    a.mailboxes.open(Cmd, 'box', { home: 'H' }).subscribe((m) => void got.push(m.data.n));
    await w.settle();
    return { w, h, s, a, got };
  }

  it('one that overtakes another on a new, shorter way waits for it', async () => {
    const { w, h, s, got } = await two();
    void send(h, 1);
    await w.settle();
    // S holds the next one back as the direct link comes up.
    const late: [string, MailMsg][] = [];
    const pass = (s as any).core.mailing.handleMail.bind((s as any).core.mailing);
    (s as any).core.mailing.handleMail = (from: string, m: MailMsg) =>
      m.body.k === 'mail' ? void late.push([from, m]) : pass(from, m);
    void send(h, 2);
    await w.settle();
    expect(late).toHaveLength(1);
    // The subscriber's word that it is linked comes last.
    w.drop = (m) => m.body.k === 'sub';
    await w.link('H', 'S#a');
    void send(h, 3);
    await w.settle();
    expect(got).toEqual([1]);
    w.drop = undefined;
    await w.cut('H', 'S#a');
    await w.link('H', 'S#a');
    expect(got).toEqual([1, 2, 3]);
    pass(...late[0]);
    await w.settle();
    expect(got).toEqual([1, 2, 3]);
  });

  it('one lost on the way is asked for by the next', async () => {
    const { w, s, a } = await star();
    const at = collect(a);
    await w.settle();
    w.drop = (m) => m.body.k === 'mail';
    void send(s, 1);
    await w.settle();
    w.drop = undefined;
    void send(s, 2);
    void send(s, 3);
    await w.settle();
    expect(at.got).toEqual([1, 2, 3]);
    // Asked once.
    expect(w.sent.filter((x) => x.msg.t === 'mail' && x.msg.body.k === 'sub')).toHaveLength(2);
  });
});

describe('a mailbox that is loaded on demand', () => {
  it('is loaded by what is sent to it, and stays while anything is in it', async () => {
    @model('area', { lazy: true })
    class Area {
      @field('string') id!: string;
    }
    @model('task', { message: true, parents: ['area'], channels: ['committed'] })
    class Task {
      @field('string') id!: string;
    }
    const w = world();
    const store = new MemoryMailStore();
    const rows: [string, object, { rtype: string; id: string }][] = [
      ['area', { id: 'r' }, { rtype: 'home', id: 'S' }],
      [
        'mailbox',
        { id: 'box', type: 'task', channel: 'committed', timeoutMs: null },
        { rtype: 'area', id: 'r' },
      ],
    ];
    let loads = 0;
    const s: MeshPeer = w.add('S', {
      models: [Area, Task],
      mailStore: store,
      loader: {
        async load(req) {
          if (!rows.some(([, d]) => (d as { id: string }).id === req.id)) return null;
          loads++;
          for (const [rtype, doc, parent] of rows)
            s.collection(rtype).put(doc as never, {
              v: { t: 1, c: 0, n: 'S' },
              place: { parent, order: '' },
            });
        },
      },
    });
    const box = s.mailboxes.open(Task, 'box');
    expect(await box.send({ id: 'one' }).ack).toEqual({ status: 'acked' });
    expect(loads).toBe(1);
    const unload = () => s.lazy.unload({ rtype: 'area', id: 'r' });
    expect(unload()).toMatchObject({ unloaded: false, reason: 'held' });
    const got: string[] = [];
    const sub = box.subscribe((m) => void got.push(m.id));
    await w.settle();
    expect(got).toEqual(['one']);
    expect(unload().unloaded).toBe(false);
    sub.unsubscribe();
    await w.settle();
    expect(unload().unloaded).toBe(true);
    // One that is stored, and ends while the mailbox isn't in memory.
    store.setPosition('box', { peer: 'S#a', name: 'x', seq: 1 });
    (s as any).core.mail.receive(
      { t: 'mail', to: 'S', from: 'S#a', box: 'box', body: { k: 'unsub', name: 'x' } },
      (t: number) => t
    );
    await w.settle();
    expect(store.boxes.get('box')!.positions).toEqual([]);
    expect(unload().unloaded).toBe(true);
    await w.settle();
    // Out of memory is not removed.
    expect(store.boxes.has('box')).toBe(true);
    void box.send({ id: 'two' });
    await w.settle();
    expect(loads).toBe(3);
    expect(await s.mailboxes.open(Task, 'none').send({}).ack).toMatchObject({
      reason: expect.stringContaining('not-found'),
    });
  });
});

describe('streams are state (decision 24)', () => {
  const frames = defineChannel('frames', { type: 'preview', validated: false });
  @model('pose', { channels: ['committed', frames], unit: 'document' })
  class Pose {
    @field('string') id!: string;
    @field('json') bones?: Record<string, number>;
  }

  it('a document with its values on a lossy layer: only the latest frame counts, and none is stored', async () => {
    const w = world();
    const cfg = { models: [Pose] };
    const s = w.add('S', cfg);
    s.grants.grant(grant({ types: ['pose'], rights: { read: true, update: ['frames'] } }));
    const stored: unknown[] = [];
    s.collection(Pose).create({ id: 'p' });
    s.collection(Pose).onCommitted((c) => void stored.push(c));
    const a = w.add('S#a', cfg);
    const b = w.add('S#b', cfg);
    await w.link('S', 'S#a');
    await w.link('S', 'S#b');
    await a.subscribe({ types: ['pose'] });
    await w.settle();
    for (const n of [1, 2, 3])
      a.collection(Pose).set('p', '', { id: 'p', bones: { [`b${n}`]: n } }, { channel: frames });
    await w.settle();
    // Who comes later gets the last one whole, and nothing of those before.
    const seen: unknown[] = [];
    b.collection(Pose).observe('**', (c) => seen.push(c.doc));
    await b.subscribe({ types: ['pose'] });
    await w.settle();
    expect(b.collection(Pose).get('p')).toEqual({ id: 'p', bones: { b3: 3 } });
    expect(seen).toEqual([{ id: 'p' }, { id: 'p', bones: { b3: 3 } }]);
    expect(stored).toEqual([]);
    const ops = w.sent.filter((x) => x.msg.t === 'op' || x.msg.t === 'tx');
    expect(ops.length).toBeGreaterThan(0);
    expect(ops.every((x) => x.lossy)).toBe(true);
    // They end with who sends them.
    await w.cut('S', 'S#a');
    expect(b.collection(Pose).get('p')).toEqual({ id: 'p' });
  });
});

describe('a mailbox on a persisted channel', () => {
  const COMMITTED = { channel: 'committed' } as const;

  it('needs a store', async () => {
    const w = world();
    const s = w.add('S');
    expect(await s.mailboxes.create(Cmd, { id: 'box', ...COMMITTED }).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringContaining('mailStore'),
    });
  });

  /** S goes, and another one with its store and documents takes its place. */
  async function restart(w: World, s: MeshPeer, store: MailStore, links: string[]) {
    const doc = s.collection('mailbox').get('box')!;
    for (const l of links) await w.cut('S', l);
    s.close();
    const next = w.add('S', { mailStore: store });
    next.grants.grant(grant());
    next.collection('mailbox').put(doc, { parent: { rtype: 'home', id: 'S' } } as never);
    for (const l of links) await w.link('S', l);
    return next;
  }

  it('has its messages after a restart, without a timeout by default', async () => {
    const store = new MemoryMailStore();
    const { w, s, a, b } = await star(COMMITTED, store);
    expect(s.collection('mailbox').get('box')).toMatchObject({ timeoutMs: null });
    expect(await Promise.all([send(s, 1), send(s, 2)])).toHaveLength(2);
    await restart(w, s, store, ['S#a', 'S#b']);
    const at = collect(a);
    await w.settle();
    expect(at.got).toEqual([1, 2]);
    expect(store.boxes.get('box')!.messages).toEqual([]);
    const late = collect(b);
    await w.settle();
    expect(late.got).toEqual([]);
  });

  it('has the positions that are kept for good, and no others', async () => {
    const store = new MemoryMailStore();
    const { w, s, a, b } = await star(COMMITTED, store);
    const one = collect(a, { keepMs: Infinity, name: 'one' });
    const two = collect(b);
    await w.settle();
    void send(s, 1);
    await w.settle();
    expect(store.boxes.get('box')!.positions).toMatchObject([{ peer: 'S#a', name: 'one' }]);
    await w.cut('S', 'S#a');
    void send(s, 2);
    await w.settle();
    const next = await restart(w, s, store, ['S#b']);
    void send(next, 3);
    await w.settle();
    expect(two.got).toEqual([1, 2, 3]);
    // Everyone linked has them; `one` hasn't.
    expect(store.boxes.get('box')!.messages.map((m) => m.id)).toEqual(['m2', 'm3']);
    await w.link('S', 'S#a');
    expect(one.got).toEqual([1, 2, 3]);
    expect(store.boxes.get('box')!.messages).toEqual([]);
    one.sub.unsubscribe();
    await w.settle();
    expect(store.boxes.get('box')!.positions).toEqual([]);
  });

  it('refuses a message its store can not take', async () => {
    const store = new MemoryMailStore();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const { w, s, a } = await star(COMMITTED, store);
    const at = collect(a);
    await w.settle();
    store.failing = true;
    expect(await send(s, 1)).toEqual({ status: 'rejected', reason: 'store-failed' });
    await w.settle();
    expect(at.got).toEqual([]);
  });

  it('takes its queue with it when it is removed', async () => {
    const store = new MemoryMailStore();
    const { w, s, a } = await star(COMMITTED, store);
    const at = collect(a);
    await w.settle();
    s.collection('mailbox').remove('box');
    await w.settle();
    expect(store.boxes.has('box')).toBe(false);
    expect(at.sub.state).toBe('waiting');
    expect(await send(s, 1)).toMatchObject({ reason: expect.stringContaining('not-found') });
    // Another one with its id: who waited is subscribed.
    s.mailboxes.create(Cmd, { id: 'box', ...COMMITTED });
    await w.settle();
    expect(at.sub.state).toBe('active');
    void send(s, 2);
    await w.settle();
    expect(at.got).toEqual([2]);
  });

  it('one made anew in the same instant loses nobody its first message', async () => {
    const now = Date.now();
    const w = world();
    const s = w.add('S', { now: () => now });
    const make = () => s.mailboxes.create(Cmd, { id: 'box' });
    make();
    const at = collect(s);
    await w.settle();
    void send(s, 1);
    await w.settle();
    s.collection('mailbox').remove('box');
    make();
    await w.settle();
    void send(s, 2);
    await w.settle();
    expect(at.got).toEqual([1, 2]);
  });

  it('one made anew has nothing of the old one', async () => {
    const { w, s, a } = await star({ timeoutMs: Infinity });
    void send(s, 1);
    await w.settle();
    s.collection('mailbox').remove('box');
    s.mailboxes.create(Cmd, { id: 'box' });
    const at = collect(a);
    await w.settle();
    void send(s, 2);
    await w.settle();
    expect(at.got).toEqual([2]);
  });

  it.each([0, -60_000])(
    'what came in before a subscriber was back is not lost after a restart (clock %i ms)',
    async (shift) => {
      const { w, s, a } = await star();
      const at = collect(a);
      await w.settle();
      void send(s, 1);
      await w.settle();
      await w.cut('S', 'S#a');
      await w.cut('S', 'S#b');
      s.close();
      const next = w.add('S', { now: () => Date.now() + shift });
      next.grants.grant(grant());
      next.mailboxes.create(Cmd, { id: 'box' });
      void send(next, 2);
      await w.settle();
      await w.link('S', 'S#a');
      void send(next, 3);
      await w.settle();
      expect(at.got).toEqual([1, 2, 3]);
    }
  );

  it('a queue that was not kept starts over without losing anyone', async () => {
    const { w, s, a } = await star();
    const at = collect(a);
    await w.settle();
    for (let n = 0; n < 50; n++) void send(s, n);
    await w.settle();
    expect(at.got).toHaveLength(50);
    const next = await restart(w, s, new MemoryMailStore(), ['S#a']);
    void send(next, 100);
    void send(next, 101);
    await w.settle();
    expect(at.got.slice(50)).toEqual([100, 101]);
  });
});

describe('where a mailbox is', () => {
  it('its document says, as soon as it is here', async () => {
    const w = world();
    const h = w.add('H');
    h.mailboxes.create(Cmd, { id: 'box' });
    const s = w.add('S');
    await w.link('H', 'S');
    // Nobody here knows it: it could come to be one of S's own.
    const at = collect(s);
    await w.settle();
    expect(at.sub.state).toBe('waiting');
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' } }));
    await s.subscribe({ types: ['mailbox'] });
    await w.settle();
    expect(at.sub.state).toBe('active');
    const ack = send(s, 1);
    await w.settle();
    expect(await ack).toEqual({ status: 'acked' });
    expect(at.got).toEqual([1]);
  });
});

describe('grants', () => {
  it('sending needs `create` on the message type, subscribing `read`', async () => {
    const { w, s, a, b } = await star();
    s.grants.revoke(s.grants.list().find((g) => g.grantee === 'S')!.id);
    const mine = collect(s);
    const at = collect(a);
    await w.settle();
    expect(at.sub.state).toBe('waiting');
    const only = (id: string, types: string[], rights: Rights) =>
      s.grants.grant(grant({ id, grantee: 'S#a', types, rights }));
    const tried = async (n: number) => {
      const ack = send(a, n);
      await w.settle();
      return (await ack).status;
    };
    // The mailbox itself, and all rights on it, say nothing about its messages.
    only('g', ['mailbox'], { ...ALL, update: true, delete: true });
    expect(await tried(1)).toBe('rejected');
    only('g', ['cmd'], { read: true });
    await w.settle();
    expect(at.sub.state).toBe('active');
    expect(await tried(2)).toBe('rejected');
    only('g', ['cmd'], { create: true });
    await w.settle();
    expect(at.sub.state).toBe('waiting');
    expect(await tried(3)).toBe('acked');
    expect(mine.got).toEqual([3]);
    expect(at.got).toEqual([]);
    expect(await (async () => (await Promise.all([send(b, 4), w.settle()]))[0])()).toEqual({
      status: 'rejected',
      reason: 'denied',
    });
  });

  it('count when rooted at or above the mailbox, wherever it goes', async () => {
    const { w, s, a } = await star();
    s.grants.revoke(s.grants.list().find((g) => g.grantee === 'S')!.id);
    for (const id of ['r1', 'r2']) s.collection(Room).create({ id });
    const at = collect(a);
    const move = async (id: string) => {
      s.collection('mailbox').move('box', { parent: { rtype: 'room', id } });
      await w.settle();
      return at.sub.state;
    };
    s.grants.grant(
      grant({ id: 'g', grantee: 'S#a', root: { rtype: 'room', id: 'r1' }, types: ['cmd'] })
    );
    expect(await move('r1')).toBe('active');
    void send(s, 1);
    await w.settle();
    expect(await move('r2')).toBe('waiting');
    void send(s, 2);
    await w.settle();
    expect(at.got).toEqual([1]);
    // So does moving what it is in.
    const room = (parent: string) => s.collection(Room).move('r2', { parent: { rtype: 'room', id: parent } });
    room('r1');
    await w.settle();
    expect(at.sub.state).toBe('active');
    s.collection(Room).move('r2', { parent: { rtype: 'home', id: 'S' } });
    await w.settle();
    expect(at.sub.state).toBe('waiting');
    s.grants.grant(
      grant({ id: 'g', grantee: 'S#a', root: { rtype: 'mailbox', id: 'box' }, types: ['cmd'] })
    );
    await w.settle();
    expect(at.sub.state).toBe('active');
    expect(at.got).toEqual([1, 2]);
  });

  it('a position outlasts a grant that is gone for a moment', async () => {
    vi.useFakeTimers();
    const { w, s, a } = await star({ timeoutMs: Infinity });
    const at = collect(a, { name: 'x', keepMs: Infinity });
    await w.settle();
    const box = (s as any).core.mail.boxes.get('box');
    const g = s.grants.list().find((x) => x.grantee === 'S')!;
    s.grants.revoke(g.id);
    void send(s, 1);
    await w.settle();
    expect(at.got).toEqual([]);
    s.grants.grant(grant());
    await w.settle();
    expect(at.got).toEqual([1]);
    s.grants.revoke(s.grants.list().find((x) => x.grantee === 'S')!.id);
    void send(s, 2);
    await vi.advanceTimersByTimeAsync(59_000);
    expect([box.positions.size, box.queue.length]).toEqual([1, 1]);
    await vi.advanceTimersByTimeAsync(2_000);
    expect(box.positions.size).toBe(0);
    expect(at.got).toEqual([1]);
  });

  it('a tab whose server is away keeps its position, unless the server has lost its grant', async () => {
    vi.useFakeTimers();
    const w = world();
    const store = new MemoryMailStore();
    const start = () => {
      const h = w.add('H', { mailStore: store });
      const root = { rtype: 'home', id: 'H' };
      h.grants.grant(grant({ id: 'g', root }));
      h.mailboxes.create(Cmd, { id: 'box', channel: 'committed' });
      return h;
    };
    store.setPosition('box', { peer: 'S#a', name: 'x', seq: 1 });
    const h = start();
    void send(h, 1);
    const minutes = (n: number) => vi.advanceTimersByTimeAsync(n * 60_000);
    await minutes(10);
    h.grants.grant(grant({ root: { rtype: 'home', id: 'H' }, grantee: 'S2' }));
    await minutes(10);
    expect(store.boxes.get('box')).toMatchObject({ messages: [{}], positions: [{}] });
    h.grants.revoke('g');
    await minutes(2);
    expect(store.boxes.get('box')!.positions).toEqual([]);
  });

  it('one of another server counts, once it has signed what it sends', async () => {
    const w = world();
    const h = w.add('H');
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const mine = new Signer();
    h.grants.grant(
      grant({ grantee: 'S', root: { rtype: 'home', id: 'H' }, key: mine.keys.public })
    );
    h.mailboxes.create(Cmd, { id: 'box' });
    const got = collect(h).got;
    const s = w.add('S', { identity: { peerId: 'S', keys: mine.keys } });
    await w.link('H', 'S');
    const box = s.mailboxes.open(Cmd, 'box', { home: 'H' });
    const first = box.send({ n: 1 });
    await w.settle();
    expect(await first.ack).toEqual({ status: 'acked' });
    // Someone else under its name.
    await w.cut('H', 'S');
    s.close();
    const fake = w.add('S');
    await w.link('H', 'S');
    const second = fake.mailboxes.open(Cmd, 'box', { home: 'H' }).send({ n: 2 });
    await w.settle();
    expect(await second.ack).toMatchObject({ status: 'rejected', reason: 'bad-signature' });
    expect(got).toEqual([1]);
    expect(warn).toHaveBeenCalled();
  });
});
