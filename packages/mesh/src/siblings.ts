/**
 * Direct links between tabs of the same server (siblings).
 *
 * Tabs of one server reach each other through it. When that server is local
 * (vspark: one per user, ~1 ms a hop) a WebRTC link between them is pure
 * overhead; when it is remote (a public rendezvous) every relayed message
 * pays two internet legs. So siblings link **lazily and by cost**, when the
 * server turns it on (`MeshPeerConfig.directSiblings`, off by default):
 *
 * - The server ({@link SiblingPairs}) notices traffic it relays between two of
 *   its tabs: messages and lossy values (preview, control) it fans out from one to the
 *   other, and addressed ops and replies either way. It offers the pair to
 *   each other (their rosters) once the traffic is a stream and the relay
 *   round trip `rtt(S,A) + rtt(S,B)` is at least `minGainMs`. A shared
 *   collection alone never links anyone.
 * - A tab ({@link DirectRoutes}) uses a sibling link only while it measures
 *   faster than the relay (hysteresis over several clock samples). A slower
 *   link stays open, unused.
 * - Idle close is tab-side: the server can't see traffic that went direct, so
 *   tabs report the siblings they still exchange traffic with (`keep`); a pair
 *   nobody keeps and the server no longer relays for drops out of the rosters
 *   and the transports close it.
 *
 * **Decided** (user, 2026-12-25): a sibling link carries what isn't kept
 * only (preview values, control ops, replies, blobs referenced in them);
 * documents keep going through the server. Each side enforces it: a tab
 * sends a sibling nothing but messages and values on a lossy channel for a
 * document both hold (no create, removal or snapshot), and ignores the rest
 * from one. A tab checks a sibling's ops against the grants
 * its server holds for that sibling (delivered to it as delegated grants),
 * so nothing reaches a tab directly that the server would not have passed on.
 *
 * Ported from the pre-redesign mesh (dev: packages/mesh/src/siblings.ts);
 * cross-server direct links are unchanged.
 */

export interface DirectSiblingsConfig {
  /** Least relay round trip (ms) for which siblings link (default 10; 0:
   *  whenever two tabs stream through the server). */
  minGainMs?: number;
  /** A tab drops a sibling link after this long without traffic between the
   *  two (default 120 000). */
  idleMs?: number;
}

export const SIBLING_DEFAULTS: Required<DirectSiblingsConfig> = {
  minGainMs: 10,
  idleMs: 120_000,
};

/** A pair streams when the server relayed at least this many messages
 *  between them within the window: a stream, not a one-off command. */
const STREAM_MIN = 8;
const STREAM_WINDOW_MS = 5_000;
/** Routing hysteresis: margin (ms) and consecutive samples to flip. */
const PREFER_MARGIN_MS = 2;
const PREFER_STREAK = 3;

const pairKey = (a: string, b: string): string =>
  a < b ? `${a}\n${b}` : `${b}\n${a}`;

/** Server side: which pairs of our own participants should link. */
export class SiblingPairs {
  private readonly traffic = new Map<
    string,
    { start: number; count: number; streaming: boolean; last: number }
  >();
  /** Per participant: siblings it reported it still has traffic with. */
  private readonly kept = new Map<string, Set<string>>();
  /** Pairs currently in each other's rosters: once offered, a pair stays
   *  while either side keeps it. Being kept alone never offers a pair — one
   *  command between two tabs is no reason to link them. */
  private readonly offered = new Set<string>();

  constructor(
    private readonly cfg: Required<DirectSiblingsConfig>,
    private readonly rtt: (peer: string) => number | undefined,
    private readonly now: () => number
  ) {}

  /** We relayed a message between `a` and `b`. True when the pair just
   *  started streaming (rosters need resending). */
  noteRelay(a: string, b: string): boolean {
    if (a === b) return false;
    const k = pairKey(a, b);
    const t = this.now();
    let s = this.traffic.get(k);
    if (!s) {
      s = { start: t, count: 0, streaming: false, last: t };
      this.traffic.set(k, s);
    } else if (t - s.start > STREAM_WINDOW_MS) {
      if (t - s.last >= STREAM_WINDOW_MS) s.streaming = false;
      s.start = t;
      s.count = 0;
    }
    s.count++;
    s.last = t;
    if (s.streaming || s.count < STREAM_MIN) return false;
    s.streaming = true;
    return this.gateOpen(a, b);
  }

  setKept(participant: string, peers: string[] | undefined): boolean {
    const before = [...(this.kept.get(participant) ?? [])].sort().join('\n');
    if (peers?.length) this.kept.set(participant, new Set(peers));
    else this.kept.delete(participant);
    return before !== [...(peers ?? [])].sort().join('\n');
  }

  forget(participant: string): void {
    this.kept.delete(participant);
    for (const set of [this.traffic, this.offered] as const)
      for (const k of [...set.keys()])
        if (k.split('\n').includes(participant)) set.delete(k);
  }

  /** Relay cost through us to `peer` (one leg's round trip), if measured. */
  legCost(peer: string): number | undefined {
    const r = this.rtt(peer);
    return r === undefined ? undefined : Math.round(r);
  }

  /** Siblings `p` should be offered now, out of `siblings` (our other
   *  connected participants that take direct links). */
  wantedFor(p: string, siblings: Iterable<string>): string[] {
    const out: string[] = [];
    const t = this.now();
    for (const q of siblings) {
      if (q === p) continue;
      if (!this.gateOpen(p, q)) continue;
      const k = pairKey(p, q);
      const s = this.traffic.get(k);
      const streaming = !!s && s.streaming && t - s.last < STREAM_WINDOW_MS;
      const kept = !!(this.kept.get(p)?.has(q) || this.kept.get(q)?.has(p));
      if (streaming || (kept && this.offered.has(k))) {
        this.offered.add(k);
        out.push(q);
      } else this.offered.delete(k);
    }
    return out;
  }

  /** Is anything streaming or kept (worth re-checking rosters on a timer)? */
  active(): boolean {
    return (
      this.offered.size > 0 ||
      [...this.traffic.values()].some((s) => s.streaming)
    );
  }

  private gateOpen(a: string, b: string): boolean {
    const ra = this.rtt(a);
    const rb = this.rtt(b);
    if (ra === undefined || rb === undefined) return false;
    return ra + rb >= this.cfg.minGainMs;
  }
}

/** Tab side: which direct links carry traffic. */
export class DirectRoutes {
  /** Sibling → its server's leg cost (ms), from the roster. A sibling
   *  without one (no longer offered) is not preferred; cross-server direct
   *  links always are. */
  private readonly cost = new Map<string, number>();
  private readonly preferred = new Set<string>();
  private readonly streak = new Map<string, number>();
  private readonly lastTraffic = new Map<string, number>();

  constructor(
    readonly isSibling: (peer: string) => boolean,
    private readonly idleMs: number,
    private readonly now: () => number
  ) {}

  setCosts(cost: Record<string, number> | undefined): void {
    this.cost.clear();
    for (const [p, c] of Object.entries(cost ?? {})) this.cost.set(p, c);
  }

  /** Should traffic to/from `peer` take its direct link? */
  prefers(peer: string): boolean {
    return !this.isSibling(peer) || this.preferred.has(peer);
  }

  /** Re-check a sibling with the current RTTs; true when the choice flipped. */
  evaluate(
    peer: string,
    direct: number | undefined,
    upstream: number | undefined
  ): boolean {
    if (!this.isSibling(peer)) return false;
    const c = this.cost.get(peer);
    const was = this.preferred.has(peer);
    let want = was;
    if (c === undefined || direct === undefined || upstream === undefined)
      want = false;
    else {
      const relay = upstream + c;
      if (!was && direct + PREFER_MARGIN_MS < relay) want = true;
      else if (was && direct > relay + PREFER_MARGIN_MS) want = false;
    }
    if (want === was) {
      this.streak.delete(peer);
      return false;
    }
    // Losing the link's RTT (it went away) flips at once; a measured change
    // must hold for a few samples.
    const n = direct === undefined || c === undefined ? PREFER_STREAK : (this.streak.get(peer) ?? 0) + 1;
    if (n < PREFER_STREAK) {
      this.streak.set(peer, n);
      return false;
    }
    this.streak.delete(peer);
    if (want) this.preferred.add(peer);
    else this.preferred.delete(peer);
    return true;
  }

  drop(peer: string): boolean {
    this.streak.delete(peer);
    return this.preferred.delete(peer);
  }

  noteTraffic(peer: string): void {
    this.lastTraffic.set(peer, this.now());
  }

  /** Siblings with traffic within `idleMs`. */
  kept(): string[] {
    const t = this.now();
    const out: string[] = [];
    for (const [p, at] of this.lastTraffic) {
      if (t - at < this.idleMs) out.push(p);
      else this.lastTraffic.delete(p);
    }
    return out.sort();
  }
}
