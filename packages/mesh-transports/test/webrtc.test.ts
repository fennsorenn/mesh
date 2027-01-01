/**
 * Direct links between tabs of two servers that share, over WebRtcTransport.
 *
 * Node has no WebRTC, so a fake RTCPeerConnection stands in: an offer and its
 * answer pair two fakes, and the data channels the dialer created open on both
 * sides. Everything else is real — the servers' rosters tell each tab whom to
 * dial, and the offer/answer travel through the mesh (tab → server → server →
 * tab) as signals.
 */
import { describe, expect, it, onTestFinished } from 'vitest';
import { createMeshPeer, field, model } from '@fennsorenn/mesh';
import {
  createLoopbackPair,
  type LoopbackPair,
} from '@fennsorenn/mesh/integration';
import { WebRtcTransport } from '../src/webrtc.js';

// --- a minimal in-memory RTCPeerConnection ------------------------------------

@model('doc')
class Doc {
  @field('string') id!: string;
  @field('number') x!: number;
}

const tick = () => new Promise((r) => setTimeout(r, 0));

class FakeChannel {
  readyState: RTCDataChannelState = 'connecting';
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onmessage: ((e: { data: string | ArrayBuffer }) => void) | null = null;
  other: FakeChannel | null = null;
  binaryType = 'blob';
  bufferedAmount = 0;
  /** Binary frames sent over any fake channel (to see the direct path used). */
  static binarySent = 0;
  constructor(readonly label: string) {}
  send(data: string | Uint8Array): void {
    const o = this.other;
    if (this.readyState !== 'open' || !o) return;
    let payload: string | ArrayBuffer;
    if (typeof data === 'string') payload = data;
    else {
      FakeChannel.binarySent++;
      payload = data.slice().buffer;
    }
    setTimeout(
      () => o.readyState === 'open' && o.onmessage?.({ data: payload }),
      0
    );
  }
  open(): void {
    this.readyState = 'open';
    this.onopen?.();
  }
  close(): void {
    if (this.readyState === 'closed') return;
    this.readyState = 'closed';
    this.onclose?.();
    this.other?.close();
  }
}

const offers = new Map<string, FakePC>();
let nextSdp = 0;

/** The ICE servers each connection was created with. */
const configs: RTCIceServer[][] = [];

class FakePC {
  constructor(cfg: RTCConfiguration) {
    configs.push(cfg.iceServers ?? []);
  }
  connectionState: RTCPeerConnectionState = 'new';
  localDescription: RTCSessionDescriptionInit | null = null;
  onicecandidate: ((e: { candidate: null }) => void) | null = null;
  onconnectionstatechange: (() => void) | null = null;
  ondatachannel: ((e: { channel: FakeChannel }) => void) | null = null;
  private readonly channels: FakeChannel[] = [];
  private peer: FakePC | null = null;

  createDataChannel(label: string): FakeChannel {
    const ch = new FakeChannel(label);
    this.channels.push(ch);
    return ch;
  }
  async createOffer() {
    return { type: 'offer' as const, sdp: `sdp-${nextSdp++}` };
  }
  async createAnswer() {
    return { type: 'answer' as const, sdp: `sdp-${nextSdp++}` };
  }
  async setLocalDescription(d: RTCSessionDescriptionInit) {
    this.localDescription = d;
    if (d.type === 'offer') offers.set(d.sdp!, this);
  }
  async setRemoteDescription(d: RTCSessionDescriptionInit) {
    if (d.type === 'offer') {
      this.peer = offers.get(d.sdp!) ?? null;
      if (this.peer) this.peer.peer = this;
      return;
    }
    // The answer arrived at the dialer: connect.
    const remote = this.peer;
    if (!remote) return;
    await tick();
    for (const mine of this.channels) {
      const theirs = new FakeChannel(mine.label);
      mine.other = theirs;
      theirs.other = mine;
      remote.channels.push(theirs);
      remote.ondatachannel?.({ channel: theirs });
    }
    this.connectionState = remote.connectionState = 'connected';
    for (const ch of [...this.channels, ...remote.channels]) ch.open();
  }
  async addIceCandidate() {}
  close(): void {
    if (this.connectionState === 'closed') return;
    this.connectionState = 'closed';
    for (const ch of this.channels) ch.close();
    this.peer?.close();
  }
}

// --- the world: two servers that share, a tab on each -------------------------

const ALL = { read: true, update: true, create: true, delete: true };
/** Every document hangs off S1's home; a grant covers all of it. */
const S1_HOME = { rtype: 'home', id: 'S1' };
const under = { parent: S1_HOME };
const grant = (grantee: string) => ({
  grantee,
  root: S1_HOME,
  types: ['doc'],
  rights: ALL,
});
const sub = { types: ['doc'] };

function world() {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const s1s2 = link('S1', 'S2');
  const s1a = link('S1', 'S1#a');
  const s2b = link('S2', 'S2#b');
  const ice = { current: [{ urls: 'stun:one' }] as RTCIceServer[] };
  const rtc = () =>
    new WebRtcTransport({
      RTCPeerConnection: FakePC as unknown as typeof RTCPeerConnection,
      iceServers: () => ice.current,
    });
  const s1 = createMeshPeer({
    identity: { peerId: 'S1' },
    models: [Doc],
    transports: [s1s2.a, s1a.a],
  });
  const s2 = createMeshPeer({
    identity: { peerId: 'S2' },
    models: [Doc],
    transports: [s1s2.b, s2b.a],
  });
  const a = createMeshPeer({
    identity: { peerId: 'S1#a' },
    models: [Doc],
    transports: [s1a.b, rtc()],
  });
  const b = createMeshPeer({
    identity: { peerId: 'S2#b' },
    models: [Doc],
    transports: [s2b.b, rtc()],
  });
  const s1Docs = s1.collection(Doc);
  const bDocs = b.collection(Doc);
  s1.grants.grant(grant('S1'));
  s2.grants.grant(grant('S2'));
  const share = s1.grants.grant(grant('S2'));
  const settle = async () => {
    for (let i = 0; i < 12; i++) {
      for (const p of pairs) await p.flush();
      await tick();
    }
  };
  return { s1, s2, a, b, s1Docs, bDocs, share, settle, ice };
}

describe('WebRtcTransport', () => {
  it('tabs of servers that share link directly and serve each other', async () => {
    const t = world();
    t.s1Docs.create({ id: 'd1', x: 1 }, under);
    await t.settle();
    await t.s2.subscribe(sub);
    await t.a.subscribe(sub);
    const subB = await t.b.subscribe(sub);
    await t.settle();

    expect(t.a.status().peers.map((p) => p.id)).toContain('S2#b');
    expect(subB.sources().sort()).toEqual(['S1#a', 'S2']);
    expect(t.bDocs.get('d1')?.x).toBe(1);
    // B's server learns that B gets A's traffic first-hand.
    expect(t.s2.status().direct['S2#b']).toEqual(['S1#a']);
  });

  it('a blob reaches the tab of the other server over the direct link', async () => {
    const t = world();
    const bytes = new Uint8Array(70_000).map((_, i) => (i * 5) & 0xff);
    const ref = await t.s1.blobs.put(bytes, 'audio/wav');
    t.s1Docs.create({ id: 'd2', x: 2, audio: ref } as never);
    await t.settle();
    await t.s2.subscribe(sub);
    await t.a.subscribe(sub);
    await t.b.subscribe(sub);
    await t.settle();
    expect(t.b.status().peers.map((p) => p.id)).toContain('S1#a');
    const before = FakeChannel.binarySent;
    const p = t.b.blobs.fetch(ref);
    for (let i = 0; i < 20; i++) await t.settle();
    const got = await p;
    expect(got.bytes).toEqual(bytes);
    expect(FakeChannel.binarySent).toBeGreaterThan(before);
  });

  it('values that keep their keys go as binary frames, on the lossy channel', async () => {
    const t = world();
    t.s1Docs.create({ id: 'd1', x: 1 }, under);
    await t.settle();
    await t.s2.subscribe(sub);
    await t.a.subscribe(sub);
    await t.b.subscribe(sub);
    await t.settle();
    const sent: string[] = [];
    const send = FakeChannel.prototype.send;
    FakeChannel.prototype.send = function (data) {
      if (typeof data !== 'string') sent.push(this.label);
      send.call(this, data);
    };
    onTestFinished(() => void (FakeChannel.prototype.send = send));
    const pose = (i: number) => ({ a: i, b: i / 3, c: [i, 'x'] });
    for (let i = 0; i < 6; i++)
      t.a.collection(Doc).set('d1', 'pose', pose(i), { channel: 'preview' });
    await t.settle();
    expect((t.bDocs.get('d1') as any)?.pose).toEqual(pose(5));
    expect(sent).toEqual(['mesh-lossy', 'mesh-lossy', 'mesh-lossy', 'mesh-lossy']);
  });

  it('the link goes when the share does', async () => {
    const t = world();
    await t.settle();
    expect(t.b.status().peers.map((p) => p.id)).toContain('S1#a');
    t.s1.grants.revoke(t.share);
    await t.settle();
    expect(t.b.status().peers.map((p) => p.id)).toEqual(['S2']);
    expect(t.a.status().peers.map((p) => p.id)).toEqual(['S1']);
  });

  it('each new connection reads the current ICE servers', async () => {
    const t = world();
    await t.settle();
    expect(configs.at(-1)).toEqual([{ urls: 'stun:one' }]);
    // Credentials refreshed; the share is withdrawn and restored.
    t.ice.current = [{ urls: 'turn:two', username: 'u', credential: 'c' }];
    t.s1.grants.revoke(t.share);
    await t.settle();
    t.s1.grants.grant(grant('S2'));
    await t.settle();
    expect(t.b.status().peers.map((p) => p.id)).toContain('S1#a');
    expect(configs.at(-1)).toEqual(t.ice.current);
  });
});

// --- the transport on its own: redial backoff ---------------------------------

/** Two WebRTC transports wanting each other, signaling through each other
 *  directly. */
function duo(opts: { PC: unknown; redialMs: number; maxRedialMs?: number }) {
  const sig = new Map<string, (from: string, data: unknown) => void>();
  const make = (self: string, other: string) => {
    const t = new WebRtcTransport({
      RTCPeerConnection: opts.PC as unknown as typeof RTCPeerConnection,
      redialMs: opts.redialMs,
      maxRedialMs: opts.maxRedialMs,
    });
    t.start({
      peerConnected: () => {},
      peerDisconnected: () => {},
      message: () => {},
      directory: {
        self,
        wanted: () => [other],
        onWanted: () => () => {},
        signal: (to, data) => setTimeout(() => sig.get(to)?.(self, data), 0),
        onSignal: (cb) => {
          sig.set(self, cb);
          return () => sig.delete(self);
        },
      },
    });
    return t;
  };
  return { a: make('A', 'B'), b: make('B', 'A') };
}

/** A connection that fails as soon as it dials; records when it dialed. */
function failingPC(dials: number[]) {
  return class Failing extends FakePC {
    async createOffer() {
      dials.push(Date.now());
      setTimeout(() => {
        this.connectionState = 'failed';
        this.onconnectionstatechange?.();
      }, 0);
      return super.createOffer();
    }
  };
}

describe('WebRtcTransport redial', () => {
  it('waits twice as long after each failed dial', async () => {
    const dials: number[] = [];
    const { a, b } = duo({ PC: failingPC(dials), redialMs: 20 });
    await new Promise((r) => setTimeout(r, 330));
    a.stop();
    b.stop();
    // Dials at ~0, 20, 60, 140, 300 ms: the gaps double.
    const gaps = dials.slice(1).map((t, i) => t - dials[i]);
    expect(dials.length).toBe(5);
    for (let i = 1; i < gaps.length; i++)
      expect(gaps[i]).toBeGreaterThanOrEqual(gaps[i - 1] * 1.6);
  });

  it('never waits longer than maxRedialMs', async () => {
    const dials: number[] = [];
    const { a, b } = duo({
      PC: failingPC(dials),
      redialMs: 20,
      maxRedialMs: 40,
    });
    await new Promise((r) => setTimeout(r, 300));
    a.stop();
    b.stop();
    // 0, 20, 60, then every 40 ms.
    const gaps = dials.slice(1).map((t, i) => t - dials[i]);
    expect(dials.length).toBeGreaterThanOrEqual(7);
    for (const g of gaps.slice(2)) expect(g).toBeLessThan(70);
  });
});

describe('browserTransports', () => {
  it('adds WebRTC only where the platform has it', async () => {
    const { browserTransports } = await import('../src/browser.js');
    const base = {
      url: 'ws://x/mesh',
      participantId: 'S#a',
      serverPeerId: 'S',
      token: () => 't',
    };
    expect(browserTransports(base)).toHaveLength(1);
    const both = browserTransports({
      ...base,
      webrtc: {
        RTCPeerConnection: FakePC as unknown as typeof RTCPeerConnection,
      },
    });
    expect(both).toHaveLength(2);
    expect(both[1]).toBeInstanceOf(WebRtcTransport);
    expect(browserTransports({ ...base, webrtc: false })).toHaveLength(1);
  });
});
