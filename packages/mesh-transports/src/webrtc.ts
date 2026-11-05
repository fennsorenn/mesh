/**
 * Direct links over WebRTC data channels (principle 8: most direct path).
 *
 * Dials whoever the mesh says this peer may link to (`directory.wanted()`,
 * from its server's roster) and accepts offers only from them. Offers, answers
 * and ICE candidates travel through the mesh itself (`directory.signal`),
 * routed over the servers in between; the bytes then flow peer to peer.
 *
 * Two channels per link: `mesh` (reliable, ordered) for everything, and
 * `mesh-lossy` (unordered, no retransmits) for `sendLossy`, so a preview
 * frame never waits behind a lost one.
 *
 * Glare: the smaller id dials, the larger only answers. A dialer whose link
 * fails while the peer is still wanted dials again after `redialMs`, doubling
 * the wait for each failure in a row (up to `maxRedialMs`), so a pair whose
 * NATs never connect stops re-signaling through the servers every 2 s.
 *
 * `PeerLink.info()` reports whether the selected ICE candidate pair goes
 * through a TURN relay (refreshed from `getStats()`), so the mesh can keep
 * bulk traffic off TURN.
 */
import {
  encode,
  type MeshMessage,
  type MeshTransport,
  type PeerDirectory,
  type TransportHandlers,
} from '@fennsorenn/mesh';

type Signal =
  | { kind: 'offer' | 'answer'; sdp: RTCSessionDescriptionInit }
  | { kind: 'ice'; candidate: RTCIceCandidateInit };

export interface WebRtcTransportOptions {
  /** Read on every new connection, so short-lived TURN credentials can be
   *  replaced as they are refreshed. */
  iceServers?: RTCIceServer[] | (() => RTCIceServer[]);
  /** The platform's RTCPeerConnection (injectable for tests). */
  RTCPeerConnection?: typeof RTCPeerConnection;
  redialMs?: number;
  /** Cap for the doubling redial wait (default 60 000). */
  maxRedialMs?: number;
}

/** How often a link re-reads which candidate pair it uses. */
const INFO_REFRESH_MS = 10_000;

interface Link {
  pc: RTCPeerConnection;
  reliable: RTCDataChannel | null;
  lossy: RTCDataChannel | null;
  announced: boolean;
  remoteSet: boolean;
  pendingIce: RTCIceCandidateInit[];
  /** The selected candidate pair goes through TURN (undefined: unknown). */
  relayed?: boolean;
  infoTimer?: ReturnType<typeof setInterval>;
}

export class WebRtcTransport implements MeshTransport {
  private handlers: TransportHandlers | null = null;
  private dir: PeerDirectory | null = null;
  private readonly links = new Map<string, Link>();
  private readonly redials = new Map<string, ReturnType<typeof setTimeout>>();
  /** Failed links in a row, per peer (reset when one comes up). */
  private readonly failures = new Map<string, number>();
  private readonly offs: (() => void)[] = [];

  constructor(private readonly opts: WebRtcTransportOptions = {}) {}

  start(h: TransportHandlers): void {
    this.handlers = h;
    this.dir = h.directory;
    this.offs.push(h.directory.onWanted((peers) => this.reconcile(peers)));
    this.offs.push(
      h.directory.onSignal(
        (from, data) => void this.onSignal(from, data as Signal)
      )
    );
    this.reconcile(h.directory.wanted());
  }

  stop(): void {
    for (const off of this.offs.splice(0)) off();
    for (const t of this.redials.values()) clearTimeout(t);
    this.redials.clear();
    for (const id of [...this.links.keys()]) this.drop(id);
    this.handlers = null;
    this.dir = null;
  }

  private wanted(id: string): boolean {
    return this.dir?.wanted().includes(id) ?? false;
  }

  private reconcile(peers: string[]): void {
    const self = this.dir?.self;
    if (!self) return;
    const want = new Set(peers);
    for (const id of want)
      if (!this.links.has(id) && self < id) void this.dial(id);
    for (const id of [...this.links.keys()]) if (!want.has(id)) this.drop(id);
  }

  private newLink(id: string): Link {
    const PC = this.opts.RTCPeerConnection ?? RTCPeerConnection;
    const ice = this.opts.iceServers;
    const pc = new PC({
      iceServers: (typeof ice === 'function' ? ice() : ice) ?? [],
    });
    const link: Link = {
      pc,
      reliable: null,
      lossy: null,
      announced: false,
      remoteSet: false,
      pendingIce: [],
    };
    this.links.set(id, link);
    pc.onicecandidate = (e) => {
      if (e.candidate)
        this.signal(id, { kind: 'ice', candidate: e.candidate.toJSON() });
    };
    pc.onconnectionstatechange = () => {
      const s = pc.connectionState;
      if (s === 'failed' || s === 'closed' || s === 'disconnected') {
        if (this.links.get(id) !== link) return;
        this.drop(id);
        this.scheduleRedial(id);
      }
    };
    pc.ondatachannel = (e) => this.wire(id, link, e.channel);
    return link;
  }

  private async dial(id: string): Promise<void> {
    const link = this.newLink(id);
    this.wire(id, link, link.pc.createDataChannel('mesh', { ordered: true }));
    this.wire(
      id,
      link,
      link.pc.createDataChannel('mesh-lossy', {
        ordered: false,
        maxRetransmits: 0,
      })
    );
    const offer = await link.pc.createOffer();
    await link.pc.setLocalDescription(offer);
    this.signal(id, { kind: 'offer', sdp: link.pc.localDescription! });
  }

  private scheduleRedial(id: string): void {
    const self = this.dir?.self;
    if (!self || self >= id || this.redials.has(id)) return;
    const n = this.failures.get(id) ?? 0;
    this.failures.set(id, n + 1);
    const wait = Math.min(
      (this.opts.redialMs ?? 2000) * 2 ** n,
      this.opts.maxRedialMs ?? 60_000
    );
    this.redials.set(
      id,
      setTimeout(() => {
        this.redials.delete(id);
        if (this.wanted(id) && !this.links.has(id)) void this.dial(id);
      }, wait)
    );
  }

  /** Read from the ICE stats whether the link goes through TURN. */
  private async refreshInfo(link: Link): Promise<void> {
    if (typeof link.pc.getStats !== 'function') return;
    try {
      const stats = await link.pc.getStats();
      const byId = new Map<string, any>();
      stats.forEach((r: any) => byId.set(r.id, r));
      let pair: any;
      for (const r of byId.values())
        if (r.type === 'transport' && r.selectedCandidatePairId)
          pair = byId.get(r.selectedCandidatePairId);
      if (!pair)
        for (const r of byId.values())
          if (r.type === 'candidate-pair' && r.state === 'succeeded' && r.nominated)
            pair = r;
      if (!pair) return;
      const local = byId.get(pair.localCandidateId);
      const remote = byId.get(pair.remoteCandidateId);
      link.relayed =
        local?.candidateType === 'relay' || remote?.candidateType === 'relay';
    } catch {
      /* closed meanwhile */
    }
  }

  private async onSignal(from: string, data: Signal): Promise<void> {
    if (!this.wanted(from)) return;
    if (data.kind === 'offer') {
      // A fresh offer replaces whatever link we had (the dialer restarted).
      if (this.links.has(from)) this.drop(from);
      const link = this.newLink(from);
      await link.pc.setRemoteDescription(data.sdp);
      link.remoteSet = true;
      this.flushIce(link);
      const answer = await link.pc.createAnswer();
      await link.pc.setLocalDescription(answer);
      this.signal(from, { kind: 'answer', sdp: link.pc.localDescription! });
    } else if (data.kind === 'answer') {
      const link = this.links.get(from);
      if (!link || link.remoteSet) return;
      await link.pc.setRemoteDescription(data.sdp);
      link.remoteSet = true;
      this.flushIce(link);
    } else if (data.kind === 'ice') {
      const link = this.links.get(from);
      if (!link) return;
      if (link.remoteSet)
        await link.pc.addIceCandidate(data.candidate).catch(() => {});
      else link.pendingIce.push(data.candidate);
    }
  }

  private flushIce(link: Link): void {
    for (const c of link.pendingIce.splice(0))
      void link.pc.addIceCandidate(c).catch(() => {});
  }

  private wire(id: string, link: Link, dc: RTCDataChannel): void {
    if (dc.label === 'mesh-lossy') link.lossy = dc;
    else link.reliable = dc;
    dc.onopen = () => {
      if (dc !== link.reliable || link.announced) return;
      if (this.links.get(id) !== link) return;
      link.announced = true;
      this.failures.delete(id);
      void this.refreshInfo(link);
      link.infoTimer = setInterval(
        () => void this.refreshInfo(link),
        INFO_REFRESH_MS
      );
      this.handlers?.peerConnected(id, {
        send: (m: MeshMessage) => {
          if (dc.readyState === 'open') dc.send(encode(m));
        },
        sendLossy: (m: MeshMessage) => {
          const ch = link.lossy?.readyState === 'open' ? link.lossy : dc;
          if (ch.readyState === 'open') ch.send(encode(m));
        },
        info: () => ({ relayed: link.relayed }),
      });
    };
    dc.onclose = () => {
      if (dc === link.reliable && this.links.get(id) === link) {
        this.drop(id);
        this.scheduleRedial(id);
      }
    };
    dc.onmessage = (e) => {
      if (!link.announced) return;
      let msg: MeshMessage;
      try {
        msg = JSON.parse(String(e.data));
      } catch {
        return;
      }
      if (typeof (msg as { t?: unknown }).t === 'string')
        this.handlers?.message(id, msg);
    };
  }

  private drop(id: string): void {
    const link = this.links.get(id);
    if (!link) return;
    this.links.delete(id);
    clearInterval(link.infoTimer);
    try {
      link.reliable?.close();
      link.lossy?.close();
      link.pc.close();
    } catch {
      /* already closed */
    }
    if (link.announced) this.handlers?.peerDisconnected(id);
  }

  private signal(to: string, data: Signal): void {
    this.dir?.signal(to, data);
  }
}
