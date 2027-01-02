import type { LocalWrite } from '../collection.js';
import type { Position } from '../containment.js';
import { HOME_RTYPE } from '../home.js';
import type { LazyApi } from '../lazy.js';
import { MAILBOX_RTYPE } from '../mailbox.js';
import { handOut } from '../parentSlot.js';
import type { NodeRef } from '../sync.js';
import type { DocOp } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection } from './types.js';

/** Lazy loading (lazy.ts) as the peer uses it: who waits for what. */
export class Loading {
  constructor(private readonly core: Core) {}

  /** By document, the local write that waits for what it needs loaded. */
  readonly writesWaiting = new Map<string, Promise<void>>();
  /** Senders whose incoming sets wait for loads, in arrival order. */
  readonly lazyQueues = new Map<string, Promise<void>>();

  /** Loading on demand: ensure, retain, unload, completeness. */
  get lazy(): LazyApi {
    return this.core.lazyState;
  }

  /** Does this peer decide (ref.rtype, ref.id): is it in our tree? A
   *  document not in memory may be: storage answers (a load that finds
   *  nothing records it absent, and the write is decided as before). */
  lazyDecides(ref: { rtype: string; id: string }): boolean {
    const col = this.core.collections.get(ref.rtype);
    if (!col) return false;
    if (!this.core.index.has(ref.id) && !this.core.upstream) return true;
    return this.core.homes.deciderFor(col, ref.id) === 'self';
  }

  /** What a write we decide waits for before it is decided, or undefined
   *  when nothing: its document, the parent it names, and the reads its
   *  type's check declares (see Lazy.prepare). */
  lazyWait(
    col: AnyCollection,
    w: Pick<LocalWrite, 'id' | 'path' | 'data'> & { op: LocalWrite['op'] },
    /** The parent the write names, if it names one. */
    named: NodeRef | null | undefined,
    /** Where below it, if it says. */
    where: Position | undefined
  ): Promise<() => void> | undefined {
    const { id, path, data } = w;
    if (!this.lazyDecides({ rtype: col.rtype, id })) return undefined;
    const waits: (Promise<(() => void) | void> | undefined)[] = [
      w.op === 'restore'
        ? this.core.removals.recall({ rtype: col.rtype, id }, data)
        : undefined,
      this.lazyLoads(
        col,
        w.op === 'unsave' || w.op === 'restore' ? 'remove' : w.op,
        id,
        path,
        data,
        named
      ),
    ];
    const parent = named ?? this.core.index.parentRefOf(id);
    const places = w.op === 'move' || (w.op === 'upsert' && !path);
    if (
      places &&
      where !== undefined &&
      parent &&
      this.core.ordering.isOrdered(col)
    ) {
      // (The parent may have to be loaded first to know whether it is ours.)
      const before = waits[1];
      const find = () => this.core.ordering.findBeside(parent.id, id, where);
      waits.push(before ? before.then(find) : find());
    }
    const due = waits.filter((p) => p !== undefined);
    if (!due.length) return undefined;
    const all = Promise.all(due).then((done) => () => {
      for (const f of done) f?.();
    });
    // Callers may attach their handler a tick later (behind a sender's queue);
    // the refusal itself is decided by checkWrite.
    all.catch(() => {});
    return all;
  }

  /** The part of `lazyWait` that is about documents. */
  private lazyLoads(
    col: AnyCollection,
    op: DocOp,
    id: string,
    path: string | undefined,
    data: unknown,
    named: NodeRef | null | undefined
  ): Promise<void> | undefined {
    const lazy = this.core.lazyState;
    if (!lazy.active) return undefined;
    const after = (): unknown =>
      op === 'remove'
        ? undefined
        : this.core.writes.composeCandidate(
            col,
            op,
            id,
            path,
            data,
            col.replica.raw(id)
          );
    const parent = () =>
      op === 'remove' ? undefined : (named ?? col.replica.placeOf(id)?.parent);
    const parentOf = () => {
      const p = parent();
      return p && p.rtype !== HOME_RTYPE ? p : undefined;
    };
    const reads = () => {
      const doc = after();
      if (doc === undefined || !col.cfg.reads) return [];
      try {
        return col.cfg.reads(handOut(doc, parent() ?? null) as never, {
          prev: handOut(
            col.replica.raw(id),
            col.replica.placeOf(id)?.parent ?? null
          ) as never,
          op,
          parent: parent(),
        });
      } catch {
        return [];
      }
    };
    const p = parentOf();
    const needed =
      lazy.needsLoad(col.rtype, id) ||
      (p !== undefined && lazy.needsLoad(p.rtype, p.id)) ||
      reads().some((r) =>
        (r.scope ?? 'node') === 'subtree'
          ? !lazy.isComplete(r.id)
          : !lazy.known(r.rtype, r.id)
      );
    if (!needed) return undefined;
    return lazy.prepare({ rtype: col.rtype, id }, parentOf, reads);
  }

  /** Does anything hold `ids` (the unit under `root`) in memory: a
   *  subscription covering it, a write awaiting its ack, a local observer? */
  lazyHeld(root: string, ids: ReadonlySet<string>): boolean {
    // A set that is refused puts back what it changed: beside the rest.
    if (this.core.sets.currentSet) return true;
    // Another home's: this peer's storage isn't asked for those, and what
    // brought them doesn't bring them twice.
    const rtype = this.core.index.rtypeOf(root);
    if (!rtype || this.core.homes.homeKey(rtype, root) !== this.core.id)
      return true;
    for (const list of this.core.serving.inSubs.values())
      for (const { sub } of list) {
        if (sub.bounded) {
          if (ids.has(sub.root!.id)) return true;
        } else if (sub.root) {
          if (
            ids.has(sub.root.id) ||
            this.core.places.tree.isDescendant(root, sub.root.id)
          )
            return true;
        } else
          for (const id of ids) {
            const t = this.core.index.rtypeOf(id);
            if (t && sub.types.includes(t)) return true;
          }
      }
    if (this.core.acks.waiting().some((w) => ids.has(w.id))) return true;
    for (const id of ids) if (this.core.mail.busy(id)) return true;
    // What isn't saved can't be loaded again.
    for (const id of ids) {
      const col = this.core.collections.get(this.core.index.rtypeOf(id) ?? '');
      if (!col?.replica.has(id)) continue;
      if (!col.isSaved(id) || col.replica.layersOf(id).size) return true;
    }
    const above = new Set<string>();
    for (
      let cur = this.core.index.parentOf(root);
      cur;
      cur = this.core.index.parentOf(cur)
    )
      above.add(cur);
    for (const col of this.core.collections.values())
      if (col.observesAny(ids, above)) return true;
    return false;
  }

  /** Drop a document from memory as unloading does: no taps (storage keeps
   *  it), no observers, no peers (nothing holds it). */
  lazyUnloadLocal(rtype: string, id: string): void {
    const col = this.core.collections.get(rtype);
    col?.replica.forget(id, { origin: this.core.id, channel: col.baseOf(id) });
    this.core.places.indexRemove(id, rtype);
    this.core.blobService.noteUnloaded(id);
    if (rtype === MAILBOX_RTYPE) this.core.mail.unloaded(id);
  }

  lazyRead(id: string): void {
    if (this.core.lazyState.active) this.core.lazyState.touch(id);
    this.core.units.read(id);
  }

  /** PeerCore: a read of `id` missed. One we decide starts loading, one of a
   *  type we don't load has its unit subscribed; observers hear when it
   *  arrives. */
  lazyMiss(rtypes: string[], id: string): void {
    if (rtypes.some((t) => this.lazyUnknown(t, id)))
      this.lazyFind(rtypes, id).catch(() => {});
    this.core.unitLegs.wantUnit(rtypes, id, false);
  }

  /** PeerCore: something listed below `id`; an incomplete node we decide
   *  starts loading its subtree, else its unit is subscribed. */
  lazyList(rtypes: string[], id: string): void {
    this.core.unitLegs.wantUnit(rtypes, id, true);
    this.core.units.read(id);
    const lazy = this.core.lazyState;
    if (!lazy.active || lazy.isComplete(id)) return;
    const rtype = this.core.index.rtypeOf(id);
    if (!rtype || !this.lazyDecides({ rtype, id })) return;
    lazy.ensure({ rtype, id }, 'subtree').catch(() => {});
  }

  /** PeerCore: an observer watches `id`, or what is below it. */
  lazyWatch(rtypes: string[], id: string, below: boolean): void {
    if (below || !this.core.index.has(id))
      this.core.unitLegs.wantUnit(rtypes, id, below);
  }

  /** PeerCore: load document `id`, of one of `rtypes`, now (see
   *  Collection.load). */
  async lazyFind(rtypes: string[], id: string): Promise<void> {
    const unit = this.core.unitLegs.wantUnit(rtypes, id, false);
    if (unit) return this.core.units.settled(unit);
    if (!this.core.lazyState.active) return;
    // Asked for as each type in turn: a loader answers for the type it is
    // asked for, but may bring the document in as another.
    for (const rtype of rtypes) {
      if (!this.lazyDecides({ rtype, id })) continue;
      await this.core.lazyState.ensure({ rtype, id }, 'node');
      if (this.core.index.has(id)) return;
    }
  }

  lazyUnknown(rtype: string, id: string): boolean {
    return (
      this.core.lazyState.needsLoad(rtype, id) &&
      this.lazyDecides({ rtype, id })
    );
  }

  lazyIsLoading(id: string): boolean {
    if (this.core.lazyState.isLoading(id)) return true;
    return (
      !this.core.index.has(id) && this.core.units.find(id)?.answered() === false
    );
  }

  lazyIsComplete(rtypes: string[], id: string): boolean {
    if (this.core.unitLegs.toSubscribe(rtypes, id, true).length)
      return this.core.units.find(id)?.answered() ?? false;
    return !this.core.lazyState.active || this.core.lazyState.isComplete(id);
  }
}
