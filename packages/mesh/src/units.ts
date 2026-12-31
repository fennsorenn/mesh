/**
 * Subscriptions by unit (0.4 decision 10): what a peer that doesn't load a
 * type itself does when it reads what it doesn't have.
 *
 * A unit is a lazy document (lazy.ts) with the non-lazy ones below it, down to
 * the next lazy ones. A peer with a loader brings units in from storage; any
 * other subscribes them where they are:
 *
 * - `get` of a document that isn't here, and `children` / `subtree` below one,
 *   subscribe its unit, once however many ask. Only for types that are lazy or
 *   can sit below a lazy one, and not where a subscription by type covers what
 *   was asked for: that one would have brought it.
 * - A unit is held by observers of what is in it, by writes awaiting their
 *   answer, and for `idleMs` by any read. One nothing holds is unsubscribed,
 *   and its documents go.
 * - `peer.subscribe({ unit })` holds one until it is unsubscribed; reads in it
 *   ask for nothing.
 *
 * Whoever has the document says which unit it is in (`MeshPeer.unitOf`), so the
 * peer asking doesn't have to know. This module keeps what is asked for and
 * why; the peer subscribes.
 */
import type { NodeRef } from './sync.js';

/** An interest in one unit. */
export interface UnitInterest {
  /** What it was asked for by. */
  ref: string;
  /** Subscribed by the mesh for reads, not by the app. */
  auto: boolean;
  /** Has whoever may have it said what it is, or that there is none? */
  answered(): boolean;
  /** No longer wanted: unsubscribe, forget its documents. */
  end(): void;
}

export interface UnitHost<I extends UnitInterest> {
  now(): number;
  /** Start an interest in the unit of `ref`, which may be of a type in `as`. */
  open(ref: NodeRef, as: readonly string[]): I;
  /** Ask again, if nobody is being asked. */
  retry(i: I): void;
  /** Is document `id`, held or removed here, in what `i` subscribes? */
  contains(i: I, id: string): boolean;
  /** Every interest in a unit, the app's too. */
  interests(): Iterable<I>;
  /** The ids observers watch and writes wait on; `ask` runs for the ones that
   *  are to be subscribed if they aren't. */
  watched(): Iterable<{ id: string; ask: () => void }>;
}

interface Auto {
  /** Ids asked for that aren't here (yet): they count as in it. */
  refs: Set<string>;
  usedAt: number;
}

/** How long a unit stays after its last read, unless configured. */
export const UNIT_IDLE_MS = 30_000;

export class Units<I extends UnitInterest> {
  private readonly autos = new Map<I, Auto>();
  /** What was read since the last sweep. */
  private readonly reads = new Set<string>();
  private readonly waiters = new Map<
    I,
    { resolve: () => void; reject: (e: Error) => void }[]
  >();
  private timer: ReturnType<typeof setInterval> | undefined;

  constructor(
    private readonly host: UnitHost<I>,
    private readonly idleMs: number
  ) {}

  close(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  /** `id` was read, and was here. */
  read(id: string): void {
    if (this.autos.size) this.reads.add(id);
  }

  /** Was `id` asked for since the last sweep? Then there is nothing to do. */
  recent(id: string): boolean {
    return this.reads.has(id);
  }

  /** `id` went, or sits elsewhere: it may be in another unit now. */
  moved(id: string): void {
    this.reads.delete(id);
  }

  /** The interest `id` is in. */
  find(id: string): I | undefined {
    for (const [i, a] of this.autos)
      if (a.refs.has(id) || this.host.contains(i, id)) return i;
    for (const i of this.host.interests())
      if (!i.auto && (i.ref === id || this.host.contains(i, id))) return i;
    return undefined;
  }

  /** `ref`, or what is below it, was asked for: subscribe its unit, unless it
   *  is. */
  want(ref: NodeRef, as: readonly string[]): I {
    this.reads.add(ref.id);
    const had = this.find(ref.id);
    if (had) {
      this.host.retry(had);
      return had;
    }
    const i = this.host.open(ref, as);
    this.autos.set(i, { refs: new Set([ref.id]), usedAt: this.host.now() });
    if (this.timer === undefined) {
      this.timer = setInterval(
        () => this.sweep(),
        Math.max(10, Math.floor(this.idleMs / 4))
      );
      (this.timer as { unref?: () => void }).unref?.();
    }
    return i;
  }

  /** `i` turned out to be the unit `other` is already in: one is enough. */
  merge(i: I, other: I): void {
    const a = this.autos.get(i);
    const b = this.autos.get(other);
    if (!a) return;
    if (b) {
      for (const id of a.refs) b.refs.add(id);
      b.usedAt = Math.max(a.usedAt, b.usedAt);
    }
    for (const w of this.waiters.get(i) ?? []) this.wait(other, w);
    this.waiters.delete(i);
    i.end();
  }

  private wait(
    i: I,
    w: { resolve: () => void; reject: (e: Error) => void }
  ): void {
    if (i.answered()) return w.resolve();
    const list = this.waiters.get(i);
    if (list) list.push(w);
    else this.waiters.set(i, [w]);
  }

  /** Resolves once `i` is here, or is said not to be. */
  settled(i: I): Promise<void> {
    return new Promise((resolve, reject) => this.wait(i, { resolve, reject }));
  }

  /** `i` was answered, or (`failed`) can't be. `here`: is a document here? */
  answered(i: I, here: (id: string) => boolean, failed?: Error): void {
    const a = this.autos.get(i);
    // From here on the tree says what is in it.
    if (a) for (const id of a.refs) if (here(id)) a.refs.delete(id);
    if (!failed && !i.answered()) return;
    const waiting = this.waiters.get(i) ?? [];
    this.waiters.delete(i);
    for (const w of waiting) failed ? w.reject(failed) : w.resolve();
  }

  /** `i` ended, whoever ended it. */
  ended(i: I): void {
    this.autos.delete(i);
    this.reads.clear();
    for (const w of this.waiters.get(i) ?? []) w.resolve();
    this.waiters.delete(i);
    if (!this.autos.size) this.close();
  }

  /** Units held or read since the last sweep start their time over; the ones
   *  idle for too long end. */
  private sweep(): void {
    const now = this.host.now();
    for (const { id, ask } of this.host.watched()) {
      ask();
      this.reads.add(id);
    }
    for (const id of this.reads) {
      const a = this.autos.get(this.find(id)!);
      if (a) a.usedAt = now;
    }
    this.reads.clear();
    for (const [i, a] of [...this.autos])
      if (now - a.usedAt >= this.idleMs) i.end();
  }
}
