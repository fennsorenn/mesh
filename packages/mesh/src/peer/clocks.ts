import type { FieldWrite } from '../paths.js';
import type { PongMsg } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection, ClockState } from './types.js';
import {
  CLOCK_BURST,
  CLOCK_BURST_MS,
  CLOCK_HANDSHAKE_TIMEOUT_MS,
  CLOCK_INTERVAL_MS,
  CLOCK_WINDOW,
} from './util.js';

/** How far the clocks of linked peers are off, and values told in their time. */
export class PeerClocks {
  constructor(private readonly core: Core) {}

  /** Per-link clock-sync state (offset/rtt estimates + sampler timers). */
  readonly clocks = new Map<string, ClockState>();

  //
  // NTP-style per-link sampler: a ping carries our send time; the pong echoes
  // it plus the peer's receive-time clock reading. Each sample estimates
  // `offset = tRemote + rtt/2 − now`; the estimate used is the sample with
  // the LOWEST rtt in a sliding window (minimum-delay filter — low-rtt
  // samples have the tightest asymmetry error bound). A short burst on
  // connect converges fast; a slow steady-state cadence tracks drift.
  // Consumers translate timestamps HOP-WISE: each relay rewrites a remote
  // timestamp into its own clock before forwarding, so only per-link offsets
  // are ever needed (no offset composition).

  /** Estimated `peerClock − localClock` for a connected peer (ms). Falls back
   *  to 0 (synchronized-clocks assumption) until the first sample lands or
   *  for unknown peers. */
  clockOffset(peerId: string): number {
    return this.clocks.get(peerId)?.offset ?? 0;
  }

  /** Best-sample round-trip time to a peer (ms), if measured. */
  clockRtt(peerId: string): number | undefined {
    return this.clocks.get(peerId)?.rtt;
  }

  /** Translate a timestamp taken on `peerId`'s clock into this peer's clock. */
  toLocalTime(peerId: string, remoteTs: number): number {
    return remoteTs - this.clockOffset(peerId);
  }

  /** Translate a local timestamp into `peerId`'s clock. */
  toPeerTime(peerId: string, localTs: number): number {
    return localTs + this.clockOffset(peerId);
  }

  startClockSync(peerId: string): void {
    this.stopClockSync(peerId);
    const state: ClockState = {
      seq: 0,
      samples: [],
      offset: 0,
      rtt: undefined,
      ready: false,
      ended: new Map(),
      timers: [],
    };
    this.clocks.set(peerId, state);
    const ping = (): void => void this.ping(peerId, state);
    ping();
    // Convergence burst, then steady-state drift tracking.
    for (let i = 1; i <= CLOCK_BURST; i++)
      state.timers.push(setTimeout(ping, i * CLOCK_BURST_MS));
    state.timers.push(
      setTimeout(
        () => this.clockReady(peerId, state),
        this.core.cfg.clockHandshakeTimeoutMs ?? CLOCK_HANDSHAKE_TIMEOUT_MS
      )
    );
    const interval = setInterval(ping, CLOCK_INTERVAL_MS);
    state.timers.push(interval);
    // Don't hold a Node process open for drift tracking (no-op in browsers).
    for (const t of state.timers) (t as { unref?: () => void }).unref?.();
  }

  ping(peerId: string, state: ClockState): number {
    const seq = ++state.seq;
    this.core.routing.sendTo(peerId, {
      t: 'ping',
      seq,
      tSent: this.core.now(),
    });
    return seq;
  }

  stopClockSync(peerId: string): void {
    const state = this.clocks.get(peerId);
    if (!state) return;
    for (const t of state.timers)
      clearTimeout(t as ReturnType<typeof setTimeout>);
    this.clocks.delete(peerId);
  }

  handlePong(senderId: string, msg: PongMsg): void {
    const state = this.clocks.get(senderId);
    if (!state) return;
    const ended = state.ended.get(msg.seq);
    if (state.ended.delete(msg.seq)) {
      // (What waits to be loaded came before this, too.)
      const queued = this.core.loading.lazyQueues.get(senderId);
      const forget = () =>
        void (this.core.closed || this.core.subs.forgetLate(ended!));
      if (queued) void queued.then(forget, forget);
      else forget();
    }
    const now = this.core.now();
    const rtt = now - msg.tSent;
    if (rtt < 0) return; // clock stepped mid-flight — discard
    state.samples.push({ offset: msg.tRemote + rtt / 2 - now, rtt });
    if (state.samples.length > CLOCK_WINDOW) state.samples.shift();
    let best = state.samples[0];
    for (const s of state.samples) if (s.rtt < best.rtt) best = s;
    state.offset = best.offset;
    state.rtt = best.rtt;
    this.clockReady(senderId, state);
    // A new RTT for a sibling link (or for the relay leg) may flip routing.
    if (senderId === this.core.upstream) this.core.linking.reevaluateRoutes();
    else if (this.core.routes.isSibling(senderId))
      this.core.linking.reevaluateRoutes(senderId);
  }

  /** The handshake's clock step is done for a link: subscribe over it. */
  private clockReady(peerId: string, state: ClockState): void {
    if (state.ready || this.clocks.get(peerId) !== state) return;
    state.ready = true;
    this.core.subs.reconcileInterests();
  }

  /** Translate the collection's declared clock fields in incoming data from
   *  the sender's clock onto ours. Applied per hop, so data on a link is
   *  always in its sender's clock. */
  localizeClocks(
    col: AnyCollection,
    path: string | undefined,
    data: unknown,
    senderId: string,
    /** Puts them on the sender's clock first (`OpEnvelope.skew`). */
    skew = 0
  ): unknown {
    const fields = col.cfg.clockFields;
    if (!fields?.length || data === null || typeof data !== 'object') {
      if (fields?.includes(path ?? '') && typeof data === 'number')
        return Math.round(this.toLocalTime(senderId, data + skew));
      return data;
    }
    if (path) return data; // a nested branch: clock fields are top-level
    if (Array.isArray(data))
      // op 'fields'
      return data.map((w: FieldWrite) => ({
        ...w,
        value: this.localizeClocks(col, w.path, w.value, senderId, skew),
      }));
    let out = data as Record<string, unknown>;
    for (const f of fields) {
      const v = out[f];
      if (typeof v === 'number')
        out = { ...out, [f]: Math.round(this.toLocalTime(senderId, v + skew)) };
    }
    return out;
  }
}
