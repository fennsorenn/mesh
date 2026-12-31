/**
 * Direct links between tabs of one server (siblings.ts).
 *
 * One server S with tabs S#a, S#b (and S#c). The tab↔server loopbacks carry a
 * one-way delay, so the relay round trip a→S→b is measurable; `DirectNet`
 * stands in for WebRTC: it links two tabs (with its own delay) while each has
 * the other in `directory.wanted()`, and drops the link when either stops.
 *
 * Ported from the pre-redesign mesh, plus the rules decided for the
 * redesign (user, 2026-12-25): off unless the server turns it on, and a
 * sibling link carries unretained traffic only, checked against the grants.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import {
  createMeshPeer,
  type MeshPeer,
  type MeshPeerConfig,
} from '../src/peer.js';
import type {
  MeshTransport,
  PeerDirectory,
  PeerLink,
  TransportHandlers,
} from '../src/transport.js';
import type { MeshMessage } from '../src/wire.js';
import { home, homeParent, RUCD } from './grantShapes.js';
import { declare, colOf } from './declare.js';

interface Doc {
  id: string;
  n?: number;
  [k: string]: unknown;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Fake WebRTC: links tabs that want each other. */
class DirectNet {
  private readonly tabs = new Map<
    string,
    { h: TransportHandlers; dir: PeerDirectory }
  >();
  private readonly up = new Set<string>();
  private inFlight = 0;
  /** Every message delivered over a direct link: [from, to, msg]. */
  readonly seen: { from: string; to: string; msg: MeshMessage }[] = [];

  constructor(private readonly delayMs: number) {}

  transport(): MeshTransport {
    let self = '';
    return {
      start: (h) => {
        self = h.directory.self;
        this.tabs.set(self, { h, dir: h.directory });
        h.directory.onWanted(() => this.reconcile());
        this.reconcile();
      },
      stop: () => {
        this.tabs.delete(self);
        this.reconcile();
      },
    };
  }

  linked(a: string, b: string): boolean {
    return this.up.has(a < b ? `${a}\n${b}` : `${b}\n${a}`);
  }

  async flush(): Promise<void> {
    while (this.inFlight > 0) await sleep(1);
  }

  private reconcile(): void {
    const ids = [...this.tabs.keys()];
    for (const a of ids)
      for (const b of ids) {
        if (a >= b) continue;
        const k = `${a}\n${b}`;
        const want =
          this.tabs.get(a)!.dir.wanted().includes(b) &&
          this.tabs.get(b)!.dir.wanted().includes(a);
        if (want && !this.up.has(k)) {
          this.up.add(k);
          this.tabs.get(a)!.h.peerConnected(b, this.link(a, b, k));
          this.tabs.get(b)!.h.peerConnected(a, this.link(b, a, k));
        } else if (!want && this.up.has(k)) {
          this.up.delete(k);
          this.tabs.get(a)?.h.peerDisconnected(b);
          this.tabs.get(b)?.h.peerDisconnected(a);
        }
      }
    for (const k of [...this.up]) {
      const [a, b] = k.split('\n');
      if (this.tabs.has(a) && this.tabs.has(b)) continue;
      this.up.delete(k);
      this.tabs.get(a)?.h.peerDisconnected(b);
      this.tabs.get(b)?.h.peerDisconnected(a);
    }
  }

  private link(from: string, to: string, k: string): PeerLink {
    return {
      send: (msg) => {
        if (!this.up.has(k)) return;
        this.inFlight++;
        setTimeout(() => {
          this.inFlight--;
          if (!this.up.has(k)) return;
          this.seen.push({ from, to, msg });
          this.tabs.get(to)?.h.message(from, msg);
        }, this.delayMs);
      },
    };
  }
}

const parent = homeParent('S');
const models = {
  doc: { channels: ['committed', 'runtime', 'preview', 'control'], parent },
  locked: { channels: ['committed', 'preview', 'control'], parent },
};
const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
});

function world(
  opts: {
    legMs?: number;
    directMs?: number;
    server?: Partial<MeshPeerConfig>;
    tab?: Partial<MeshPeerConfig>;
  } = {}
) {
  const legs: LoopbackPair[] = [];
  const net = new DirectNet(opts.directMs ?? 2);
  const s = createMeshPeer({
    identity: { peerId: 'S' },
    models: declare(models),
    transports: [],
    directSiblings: true,
    ...opts.server,
  });
  peers.push(s);
  // As volleyball does: the server grants itself, which covers its tabs.
  s.grants.grant({
    grantee: 'S',
    root: home('S'),
    types: ['doc'],
    rights: RUCD,
  });
  // `locked`: every tab may read it, none may write it.
  s.grants.grant({
    grantee: 'S',
    root: home('S'),
    types: ['locked'],
    rights: { read: true },
  });
  colOf<Doc>(s, 'doc');
  colOf<Doc>(s, 'locked');
  const tab = (name: string) => {
    const id = `S#${name}`;
    const lb = createLoopbackPair('S', id, { delayMs: opts.legMs ?? 15 });
    legs.push(lb);
    s.addTransport(lb.a);
    const p = createMeshPeer({
      identity: { peerId: id },
      models: declare(models),
      transports: [lb.b, net.transport()],
      ...opts.tab,
    });
    peers.push(p);
    return {
      peer: p,
      docs: colOf<Doc>(p, 'doc'),
      locked: colOf<Doc>(p, 'locked'),
    };
  };
  const a = tab('a');
  const b = tab('b');
  const ready = Promise.all(
    [a, b].map((t) =>
      t.peer.subscribe({
        types: ['doc', 'locked'],
        channels: ['runtime', 'preview', 'control'],
      })
    )
  );
  const flush = async () => {
    for (let i = 0; i < 4; i++) {
      for (const l of legs) await l.flush();
      await net.flush();
    }
  };
  /** A sends `n` addressed control messages to B; resolves with how many B
   *  got and how many took the direct link. */
  const stream = async (n: number) => {
    const got: string[] = [];
    const off = b.docs.observe('**', (c) => {
      if (c.channel === 'control') got.push(c.origin);
    });
    const before = net.seen.length;
    for (let i = 0; i < n; i++)
      a.docs.set('m', '', { id: 'm', n: i }, { channel: 'control', to: 'S#b' });
    await flush();
    off();
    const direct = net.seen
      .slice(before)
      .filter(
        (x) => x.from === 'S#a' && x.to === 'S#b' && x.msg.t === 'op'
      ).length;
    return { got: got.length, direct };
  };
  /** Wait until both tabs subscribed and the clock samplers have RTTs. */
  const measured = async () => {
    await ready;
    await sleep(120);
  };
  return { s, a, b, net, flush, stream, tab, measured };
}

/** Long enough for the connect burst (pings 250 ms apart) on a new link. */
const settled = () => sleep(1_300);

describe('sibling direct links', () => {
  it('a cheap relay never links siblings, however much traffic', async () => {
    // No added delay, and a gate well above what a busy test machine adds
    // to a loopback round trip.
    const t = world({ legMs: 0, server: { directSiblings: { minGainMs: 200 } } });
    await t.measured();
    expect((await t.stream(20)).got).toBe(20);
    await sleep(50);
    expect(t.a.peer['wanted']()).toEqual([]);
    expect(t.net.linked('S#a', 'S#b')).toBe(false);
  });

  it('a costly relay with a stream links the pair; addressed traffic then goes direct', async () => {
    const t = world();
    await t.measured();
    const first = await t.stream(10);
    expect(first.got).toBe(10);
    expect(first.direct).toBe(0);
    await t.flush();
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    await settled();
    const next = await t.stream(5);
    expect(next.got).toBe(5);
    expect(next.direct).toBe(5);
  });

  it('a one-off command or a shared collection links nobody', async () => {
    const t = world();
    await t.measured();
    await t.stream(2);
    // Both subscribe to the same retained documents and write them.
    await t.a.peer.subscribe({ types: ['doc'] });
    await t.b.peer.subscribe({ types: ['doc'] });
    for (let i = 0; i < 20; i++)
      t.a.docs.set('x', '', { id: 'x', n: i });
    await t.flush();
    await sleep(50);
    expect(t.net.linked('S#a', 'S#b')).toBe(false);
  });

  it("a subscriber gets its sibling's previews directly, and the server stops relaying them", async () => {
    const t = world();
    await t.measured();
    // A streams previews; the server relays them to B and notices.
    for (let i = 0; i < 10; i++)
      t.a.docs.set('p', '', { id: 'p', n: i }, { channel: 'preview' });
    await t.flush();
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    await settled();
    await t.flush();
    const sources = t.b.peer.status().subscriptions[0].sources;
    expect(sources).toContain('S#a');
    expect(t.s.status().direct['S#b']).toContain('S#a');
    const before = t.net.seen.length;
    const got: number[] = [];
    t.b.docs.observe('**', (c) => {
      if (c.channel === 'preview') got.push(c.doc?.n as number);
    });
    for (let i = 0; i < 5; i++)
      t.a.docs.set('p', '', { id: 'p', n: 100 + i }, { channel: 'preview' });
    await t.flush();
    // Once each: the server no longer relays what B gets first-hand.
    expect(got).toEqual([100, 101, 102, 103, 104]);
    expect(
      t.net.seen
        .slice(before)
        .filter((x) => x.from === 'S#a' && x.msg.t === 'op').length
    ).toBe(5);
  });

  it('documents never take a sibling link', async () => {
    const t = world();
    await t.measured();
    await t.stream(10);
    await settled();
    await t.flush();
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    // B subscribes to the documents too: the sibling is a source of the
    // subscription's unretained traffic only.
    await t.b.peer.subscribe({ types: ['doc'] });
    await t.a.peer.subscribe({ types: ['doc'] });
    const h = t.a.docs.create({ id: 'd1', n: 1 });
    await t.flush();
    expect((await h.ack).status).toBe('acked');
    t.a.docs.set('d1', 'n', 2);
    await t.flush();
    expect(t.b.docs.get('d1')?.n).toBe(2);
    const docTraffic = t.net.seen.filter(
      (x) =>
        (x.msg.t === 'op' && x.msg.ch === 'committed') ||
        x.msg.t === 'tx' ||
        (x.msg.t === 'sub_ok' &&
          (x.msg.docs.length > 0 || x.msg.complete.length > 0))
    );
    expect(docTraffic).toEqual([]);
  });

  it("a sibling's op its grants don't allow is refused, as the server would", async () => {
    const t = world();
    await t.measured();
    await t.stream(10);
    await settled();
    await t.flush();
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    colOf<Doc>(t.s, 'locked').create({ id: 'l' });
    await t.flush();
    const got: string[] = [];
    t.b.locked.observe('**', (c) => got.push(c.id));
    t.b.docs.observe('**', (c) => got.push(c.id));
    // No tab may write `locked`: neither path delivers it.
    for (let i = 0; i < 3; i++)
      t.a.locked.set('l', 'n', i, { channel: 'preview' });
    // A `doc` preview is allowed and arrives.
    t.a.docs.set('ok', '', { id: 'ok', n: 1 }, { channel: 'preview' });
    await t.flush();
    expect(got).toEqual(['ok']);
  });

  it('only values that may get lost take the link: a runtime layer goes by the server', async () => {
    const t = world();
    await t.measured();
    await t.stream(10);
    await settled();
    t.a.docs.create({ id: 'd', n: 0 });
    await t.flush();
    const took = async (channel: string) => {
      const before = t.net.seen.length;
      t.a.docs.set('d', 'n', 1, { channel });
      await t.flush();
      return t.net.seen
        .slice(before)
        .filter((x) => x.msg.t === 'op' && x.msg.ch === channel).length;
    };
    expect(await took('preview')).toBe(1);
    expect(await took('runtime')).toBe(0);
    expect(t.b.docs.layers('d', 'n').map((l) => l.channel)).toEqual([
      'preview',
      'runtime',
      'committed',
    ]);
  });

  it('an idle link is dropped once the server has stopped relaying for the pair', async () => {
    const t = world({ tab: { directSiblings: { idleMs: 400 } } });
    await t.measured();
    await t.stream(10);
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    // Stream window (5 s) + idle (0.4 s) + a roster tick.
    await sleep(7_000);
    expect(t.net.linked('S#a', 'S#b')).toBe(false);
  }, 10_000);

  it('traffic keeps the link while it lasts', async () => {
    const t = world({ tab: { directSiblings: { idleMs: 1_500 } } });
    await t.measured();
    await t.stream(10);
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    for (let i = 0; i < 7; i++) {
      await sleep(1_000);
      await t.stream(1);
    }
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
  }, 12_000);

  it('off by default: without directSiblings every sibling stays on the relay', async () => {
    const t = world({ server: { directSiblings: undefined } });
    await t.measured();
    expect((await t.stream(10)).got).toBe(10);
    await sleep(50);
    expect(t.net.linked('S#a', 'S#b')).toBe(false);
  });

  it('only the pair that streams links; a third tab stays on the relay', async () => {
    const t = world();
    const c = t.tab('c');
    await t.measured();
    await t.stream(10);
    c.docs.set('m', '', { id: 'm' }, { channel: 'control', to: 'S#a' });
    await t.flush();
    expect(t.net.linked('S#a', 'S#b')).toBe(true);
    expect(t.net.linked('S#a', 'S#c')).toBe(false);
    expect(t.net.linked('S#b', 'S#c')).toBe(false);
  });
});
