/**
 * Commands over mailboxes (mailbox.ts): requests and their replies, and the way
 * they take between peers. What a mailbox keeps, for whom and how long:
 * mailbox.test.ts.
 *
 * Topology: one server S with tabs T1, T2, T3 (`S#t1` …), and where a mailbox is
 * another server's, H beside S.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import type { Mail, MailSubscribeOptions } from '../src/mailbox.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Rights } from '../src/sync.js';
import type { MeshTransport } from '../src/transport.js';
import { home } from './grantShapes.js';
import { declare } from './declare.js';

const MODELS = declare({ cmd: { message: true }, doc: {} });

/** Wraps a transport so every message it delivers arrives twice — the
 *  situation two delivery paths create. */
function doubled(t: MeshTransport): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          h.message(peer, msg);
          h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
  vi.restoreAllMocks();
});

/** `owner` ('S', or 'H' beside it) has the mailbox `box`; everyone sends to it
 *  there. */
function star(
  opts: { rights?: Rights; double?: string; owner?: 'S' | 'H' | 'S#t3' } = {}
) {
  const owner = opts.owner ?? 'S';
  const links = new Map<string, LoopbackPair>();
  const link = (a: MeshPeer, b: MeshPeer) => {
    const lb = createLoopbackPair(a.id, b.id);
    links.set(b.id, lb);
    a.addTransport(lb.a);
    b.addTransport(opts.double === b.id ? doubled(lb.b) : lb.b);
  };
  const peer = (id: string) => {
    const p = createMeshPeer({ models: MODELS, identity: { peerId: id }, transports: [] });
    peers.push(p);
    return p;
  };
  const s = peer('S');
  const h = peer('H');
  const [t1, t2, t3] = ['S#t1', 'S#t2', 'S#t3'].map(peer);
  const at = { S: s, H: h, 'S#t3': t3 }[owner];
  // A grant to S covers its tabs; one of a tab's names them.
  for (const grantee of owner === 'S#t3' ? ['S#t1', 'S#t2'] : ['S'])
    at.grants.grant({
      grantee,
      root: home(owner),
      types: ['cmd'],
      rights: opts.rights ?? { read: true, create: true },
    });
  at.mailboxes.create('cmd', { id: 'box' });
  for (const t of [t1, t2, t3]) link(s, t);
  link(s, h);
  const flush = async () => {
    for (let i = 0; i < 8; i++) {
      for (const l of links.values()) await l.flush();
      await Promise.resolve();
    }
  };
  const box = (p: MeshPeer) =>
    p.mailboxes.open('cmd', 'box', owner === 'S' ? {} : { home: owner });
  const record = (p: MeshPeer, opts?: MailSubscribeOptions) => {
    const seen: string[] = [];
    const sub = box(p).subscribe((m) => void seen.push(m.id), opts);
    return { seen, sub };
  };
  const answer = (p: MeshPeer, fn: (m: Mail<any>) => unknown) =>
    box(p).subscribe((m) => m.reply?.(fn(m)));
  return { s, h, t1, t2, t3, at, link: (id: string) => links.get(id)!, flush, box, record, answer };
}

describe('commands', () => {
  it('one that arrives twice is taken once', async () => {
    const { s, t1, flush, box, record } = star({ double: 'S#t1' });
    const { seen } = record(t1);
    await flush();
    void box(s).send({ id: 'open' });
    void box(s).send({ id: 'close' });
    await flush();
    expect(seen).toEqual(['open', 'close']);
  });

  it('leave no document behind', async () => {
    const { s, t1, flush, box, record } = star();
    record(t1);
    await flush();
    void box(s).send({ id: 'open' });
    await flush();
    for (const p of [s, t1]) expect(p.tree.parentOf('open')).toBeNull();
  });
});

describe('request / reply', () => {
  it('a tab asks, another tab answers', async () => {
    const { t1, t2, flush, box, answer } = star();
    answer(t2, (m) => ({ n: m.data.n * 2, from: m.from }));
    await flush();
    const pending = box(t1).request({ id: 'calc', n: 21 });
    await flush();
    expect(await pending).toEqual({ status: 'replied', data: { n: 42, from: 'S#t1' } });
  });

  it('the server asks its tab, and itself', async () => {
    const { s, t1, flush, box, answer } = star();
    const sub = answer(t1, () => 'pong');
    await flush();
    const one = box(s).request({});
    await flush();
    expect(await one).toEqual({ status: 'replied', data: 'pong' });
    sub.unsubscribe();
    answer(s, () => 'me');
    await flush();
    expect(await box(s).request({})).toEqual({ status: 'replied', data: 'me' });
  });

  it('the reply reaches one who may only send', async () => {
    const { s, t1, flush, box, answer } = star({ rights: { create: true } });
    answer(s, () => 'done');
    await flush();
    const pending = box(t1).request({ id: 'job' });
    await flush();
    expect(await pending).toEqual({ status: 'replied', data: 'done' });
  });

  it('every subscriber gets it, the first answer counts', async () => {
    const { t1, t2, t3, flush, box, record } = star();
    const replies: (() => void)[] = [];
    for (const [t, name] of [[t2, 'two'], [t3, 'three']] as const)
      box(t).subscribe((m) => void replies.push(() => m.reply!(name)));
    const { seen } = record(t1);
    await flush();
    const pending = box(t1).request({ id: 'q' });
    await flush();
    expect(replies).toHaveLength(2);
    expect(seen).toEqual(['q']);
    replies[1]();
    await flush();
    replies[0]();
    await flush();
    expect(await pending).toEqual({ status: 'replied', data: 'three' });
  });

  it('a subscriber that fails answers with its error', async () => {
    const { t1, t2, flush, box } = star();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    box(t2).subscribe(async () => {
      throw new Error('no such scene');
    });
    await flush();
    const pending = box(t1).request({ id: 'q' });
    await flush();
    expect(await pending).toEqual({ status: 'error', reason: 'no such scene' });
  });

  it('one the mailbox refuses ends with the reason', async () => {
    const { t1, flush, box } = star({ rights: { read: true } });
    await flush();
    const pending = box(t1).request({ id: 'q' });
    await flush();
    expect(await pending).toEqual({ status: 'error', reason: 'denied' });
  });

  it('one nobody answers times out, and is not kept longer', async () => {
    const { t1, t2, flush, box, record } = star();
    await flush();
    const pending = box(t1).request({ id: 'q' }, { timeoutMs: 40 });
    await flush();
    expect(await pending).toEqual({ status: 'timeout' });
    await new Promise((r) => setTimeout(r, 30));
    const { seen } = record(t2);
    await flush();
    expect(seen).toEqual([]);
  });

  it('one that subscribes while the sender waits can still answer', async () => {
    const { t1, t2, flush, box, answer } = star();
    await flush();
    const pending = box(t1).request({ id: 'q' });
    await flush();
    answer(t2, () => 'late');
    await flush();
    expect(await pending).toEqual({ status: 'replied', data: 'late' });
  });

  it('only a subscriber answers', async () => {
    const { t1, t2, t3, flush, box, record } = star();
    record(t2);
    await flush();
    const pending = box(t1).request({ id: 'q' }, { timeoutMs: 60 });
    await flush();
    // T3 forges an answer, as itself and as T2.
    const reply = { k: 'reply' as const, name: 'x', id: 'q', data: 'forged' };
    for (const from of ['S#t3', 'S#t2'])
      t3['core'].routing.transmit('S', { t: 'mail', to: 'S', from, box: 'box', body: reply });
    t3['core'].routing.transmit('S', {
      t: 'mail',
      to: 'S#t1',
      from: 'S',
      box: 'box',
      body: { k: 'answer', id: 'q', data: 'forged' },
    });
    await flush();
    expect(await pending).toEqual({ status: 'timeout' });
  });
});

describe('a mailbox somewhere else', () => {
  it.each(['H', 'S#t3'] as const)('at %s: sent, taken and answered by way of the server', async (owner) => {
    const { t1, t2, flush, box, answer, record } = star({ owner });
    answer(t2, () => 'ok');
    const { seen, sub } = record(t1);
    await flush();
    expect(sub.state).toBe('active');
    const pending = box(t1).request({ id: 'q' });
    await flush();
    expect(await pending).toEqual({ status: 'replied', data: 'ok' });
    expect(seen).toEqual(['q']);
  });

  it.each(['H', 'S#t3'] as const)('at %s: nothing goes there while its link is down, and all goes on after', async (owner) => {
    const { t1, t2, at, flush, box, record, link } = star({ owner });
    const { seen, sub } = record(t1);
    await flush();
    link(owner).disconnect();
    await flush();
    expect(sub.state).toBe('offline');
    const late = record(t2);
    const [sent, asked] = [box(t1).send({ id: 'x' }).ack, box(t1).request({ id: 'y' })];
    void box(at).send({ id: 'one' });
    await flush();
    expect(late.sub.state).toBe('offline');
    expect(await sent).toEqual({ status: 'rejected', reason: 'unreachable' });
    expect(await asked).toEqual({ status: 'unreachable' });
    link(owner).connect();
    await flush();
    expect(sub.state).toBe('active');
    expect(late.sub.state).toBe('active');
    void box(at).send({ id: 'two' });
    await flush();
    expect(seen).toEqual(['one', 'two']);
    expect(late.seen).toEqual(['one', 'two']);
  });

  it.each(['H', 'S#t3'] as const)('at %s: its home hears that a subscriber behind the server is away', async (owner) => {
    const { t1, at, flush, box, record, link } = star({ owner });
    const { seen } = record(t1, { keepMs: 40 });
    await flush();
    const positions = () => at['core'].mail['boxes'].get('box')!.positions.size;
    link('S#t1').disconnect();
    await flush();
    void box(at).send({ id: 'one' });
    await flush();
    expect(positions()).toBe(1);
    await new Promise((r) => setTimeout(r, 60));
    expect(positions()).toBe(0);
    link('S#t1').connect();
    await flush();
    expect(seen).toEqual(['one']);
  });

  it('nobody reachable: said at once', async () => {
    const { s, t1, flush } = star();
    const to = (p: MeshPeer, home: string) =>
      p.mailboxes.open('cmd', 'x', { home }).request({});
    expect(await to(s, 'nobody')).toEqual({ status: 'unreachable' });
    const pending = to(t1, 'S#gone');
    await flush();
    expect(await pending).toEqual({ status: 'unreachable' });
  });

  it('a server passes on for its own participants only', async () => {
    const { s, h, t1, flush, record } = star();
    const { seen } = record(t1);
    await flush();
    const relay = vi.spyOn(s['core'].mailing, 'sendMail');
    h['core'].routing.transmit('S', {
      t: 'mail',
      to: 'nobody',
      from: 'H',
      box: 'box',
      body: { k: 'unsub', name: 'x' },
    });
    // Nor does it take a word for someone who isn't behind the sender.
    h['core'].routing.transmit('S', {
      t: 'mail',
      to: 'S#t1',
      from: 'S#t2',
      box: 'box',
      body: { k: 'wait', name: 'x' },
    });
    await flush();
    expect(relay).not.toHaveBeenCalled();
    expect(seen).toEqual([]);
  });
});
