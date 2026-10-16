/**
 * Residency — which containment subtrees a (durable) peer keeps in memory.
 *
 * A server with many independent spaces (campaigns, projects) need not hold
 * them all. The unit is a ROOT: an id and its containment subtree. A root is
 * loaded by an app callback (which hydrates through `put` / `putTombstone`)
 * when something needs it, held while anything does, and evicted from memory
 * once nothing has for `idleEvictMs` (or on an explicit `evict`).
 *
 * This module is pure bookkeeping — holders, in-flight loads, idle timers. The
 * peer decides what a holder is (an incoming subscription, its own interest, a
 * `retain` handle) and performs the eviction itself.
 *
 * Design: dev-notes/plans/on-demand-loading.md.
 */
import type { SubscriptionRequest } from './wire.js';

export interface LoadContext {
  /** What asked for the root: an incoming subscription, this peer's own
   *  `subscribe()`, or `residency.retain()`. */
  reason: 'subscribe' | 'interest' | 'retain';
  /** The subscribing participant (reason 'subscribe'). */
  from?: string;
  sub?: SubscriptionRequest;
}

export interface ResidencyConfig {
  /** Hydrate everything under `root` from storage via `put` / `putTombstone`
   *  (pass tombstone `ancestors` so they can be evicted later). Called at most
   *  once at a time per root. Re-running it on a partly resident root is safe:
   *  `put` is last-write-wins. A throw / rejection fails the subscription. */
  load(root: string, ctx: LoadContext): void | Promise<void>;
  /** The roots a subscription needs resident. Default: `[sub.entityId]`, or
   *  `[]` for `'*'` (served from whatever is resident). */
  rootsFor?(
    sub: SubscriptionRequest,
    from: string
  ): string[] | Promise<string[]>;
  /** Evict a root this long after its last holder went away. Omit to evict
   *  only through `residency.evict(root)`. */
  idleEvictMs?: number;
}

export interface EvictResult {
  evicted: boolean;
  /** Why not: still held, still loading, or a pending ack concerns it. */
  reason?: 'held' | 'loading' | 'pending';
  /** The ids dropped from memory (docs and tombstones). */
  ids?: string[];
}

/** The public face, `peer.residency`. */
export interface ResidencyApi {
  /** Load `root` (if needed) and hold it until the returned release is called.
   *  For server-side code that reads or writes a root outside any
   *  subscription — writes do not trigger loads. */
  retain(root: string): Promise<() => void>;
  /** Drop `root`'s subtree from memory now, if nothing holds it. */
  evict(root: string): EvictResult;
  /** Loaded and not evicted since. */
  isResident(root: string): boolean;
  /** How many holders keep `root` resident. */
  holders(root: string): number;
  /** Roots currently marked resident. */
  resident(): string[];
  /** Fires after an eviction with the root and the ids dropped. */
  onEvict(cb: (root: string, ids: string[]) => void): () => void;
}

export function defaultRootsFor(sub: SubscriptionRequest): string[] {
  return sub.entityId === '*' ? [] : [sub.entityId];
}

export class ResidencyTracker {
  private readonly holdersOf = new Map<string, Set<string>>();
  private readonly rootsOf = new Map<string, string[]>();
  private readonly residentRoots = new Set<string>();
  private readonly loading = new Map<string, Promise<void>>();
  private readonly timers = new Map<string, ReturnType<typeof setTimeout>>();

  constructor(
    readonly cfg: ResidencyConfig,
    /** Performs the eviction (the peer); called only when nothing holds the
     *  root and no load is in flight. */
    private readonly evictNow: (root: string) => EvictResult
  ) {}

  rootsFor(
    sub: SubscriptionRequest,
    from: string
  ): string[] | Promise<string[]> {
    return this.cfg.rootsFor
      ? this.cfg.rootsFor(sub, from)
      : defaultRootsFor(sub);
  }

  /** Add `holder` to each root (idempotent per holder/root). */
  acquire(holder: string, roots: string[]): void {
    if (!roots.length) return;
    const prev = this.rootsOf.get(holder) ?? [];
    this.rootsOf.set(holder, [...new Set([...prev, ...roots])]);
    for (const r of roots) {
      let set = this.holdersOf.get(r);
      if (!set) this.holdersOf.set(r, (set = new Set()));
      set.add(holder);
      this.cancelTimer(r);
    }
  }

  /** Remove `holder` everywhere; roots left without holders start idling. */
  release(holder: string): void {
    const roots = this.rootsOf.get(holder);
    if (!roots) return;
    this.rootsOf.delete(holder);
    for (const r of roots) {
      const set = this.holdersOf.get(r);
      if (!set) continue;
      set.delete(holder);
      if (set.size === 0) {
        this.holdersOf.delete(r);
        this.armTimer(r);
      }
    }
  }

  /** Release every holder whose key satisfies `pred`. */
  releaseWhere(pred: (holder: string) => boolean): void {
    for (const h of [...this.rootsOf.keys()]) if (pred(h)) this.release(h);
  }

  holders(root: string): number {
    return this.holdersOf.get(root)?.size ?? 0;
  }

  isResident(root: string): boolean {
    return this.residentRoots.has(root);
  }

  resident(): string[] {
    return [...this.residentRoots];
  }

  /** Make `roots` resident. Returns null when they already are (the caller
   *  may proceed synchronously), else a promise for the loads (deduplicated
   *  per root; joins loads already in flight). */
  ensure(roots: string[], ctx: LoadContext): Promise<void> | null {
    const waits: Promise<void>[] = [];
    for (const r of roots) {
      const inFlight = this.loading.get(r);
      if (inFlight) {
        waits.push(inFlight);
        continue;
      }
      if (this.residentRoots.has(r)) continue;
      const p = (async () => {
        try {
          await this.cfg.load(r, ctx);
          this.residentRoots.add(r);
        } finally {
          this.loading.delete(r);
          // Loaded for a holder that has since gone away: idle from now.
          if (this.holders(r) === 0) this.armTimer(r);
        }
      })();
      this.loading.set(r, p);
      waits.push(p);
    }
    return waits.length ? Promise.all(waits).then(() => undefined) : null;
  }

  evict(root: string): EvictResult {
    if (this.holders(root) > 0) return { evicted: false, reason: 'held' };
    if (this.loading.has(root)) return { evicted: false, reason: 'loading' };
    this.cancelTimer(root);
    const res = this.evictNow(root);
    if (res.evicted) this.residentRoots.delete(root);
    return res;
  }

  close(): void {
    for (const t of this.timers.values()) clearTimeout(t);
    this.timers.clear();
  }

  private armTimer(root: string): void {
    const ms = this.cfg.idleEvictMs;
    if (ms === undefined || this.timers.has(root)) return;
    const t = setTimeout(() => {
      this.timers.delete(root);
      const res = this.evict(root);
      // An ack in flight is bounded by the ack timeout: try again later.
      if (res.reason === 'pending') this.armTimer(root);
    }, ms);
    // Never keep a Node process alive just to evict.
    (t as { unref?: () => void }).unref?.();
    this.timers.set(root, t);
  }

  private cancelTimer(root: string): void {
    const t = this.timers.get(root);
    if (t) {
      clearTimeout(t);
      this.timers.delete(root);
    }
  }
}
