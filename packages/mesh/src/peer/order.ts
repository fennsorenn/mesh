import type { LocalWrite } from '../collection.js';
import type { Place, Position } from '../containment.js';
import { keyAfter, keyBefore, keyBetween, keysBetween } from '../fracIndex.js';
import { HOME_RTYPE } from '../home.js';
import type { StoredSibling } from '../lazy.js';
import { SHARE_RTYPE } from '../share.js';
import { compareHLC, type NodeRef } from '../sync.js';
import type { OpEnvelope } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  OpenSet,
  Spot,
  UndoEntry,
  UndoStep,
} from './types.js';
import { besideKey, isSettled, MAX_ORDER_KEY, settledStamp } from './util.js';

/** Where a document goes among its siblings. */
export class Ordering {
  constructor(private readonly core: Core) {}

  /** Where a local write puts its document, or why it can't go there. A
   *  held document stays where it is unless the write says otherwise. */
  resolvePlace(col: AnyCollection, w: LocalWrite): Place | { refused: string } {
    if (w.place) return w.place;
    const held = col.replica.placeOf(w.id);
    if (held && !w.at) return held;
    const { at: end, before, after } = w.at ?? {};
    if ([end, before, after].filter((x) => x !== undefined).length > 1)
      return { refused: "two-positions: give one of 'at', 'before', 'after'" };
    const sibling = before ?? after;
    let parent: NodeRef | null | undefined = w.at?.parent;
    if (sibling !== undefined) {
      const at = this.core.index.parentRefOf(sibling);
      if (!at || sibling === w.id || (parent && parent.id !== at.id))
        return {
          refused: `not-a-sibling: '${sibling}' is not a child of ${parent ? `${parent.rtype} '${parent.id}'` : 'any document here'}`,
        };
      parent ??= at;
    }
    parent ??= held?.parent ?? this.defaultParent(col.rtype);
    if (!parent) return { parent: null, order: '' };
    const ref = { rtype: parent.rtype, id: parent.id };
    if (!this.isOrdered(col)) return { parent: ref, order: '' };
    const where: Position =
      before !== undefined
        ? { before }
        : after !== undefined
          ? { after }
          : (end ?? 'end');
    return { parent: ref, order: this.orderAt(ref.id, w.id, where), where };
  }

  /** A document that names no parent goes under the writing peer's home
   *  (Decided, user, 2026-12-30: a tab's own home for a tab). */
  defaultParent(rtype: string): NodeRef | null {
    return rtype === HOME_RTYPE
      ? null
      : { rtype: HOME_RTYPE, id: this.core.id };
  }

  isOrdered(col: AnyCollection): boolean {
    return col.cfg.ordered !== false && col.stores;
  }

  /** The order key for `id` at position `where` among the children of
   *  `parentId`: `key`, if it sorts there, else a new one. */
  private orderAt(
    parentId: string,
    id: string,
    where: Position,
    key?: string
  ): string {
    const stored = this.storedBeside(parentId, id, where);
    const keyOf = (sib: string | undefined): string | null =>
      (sib !== undefined &&
        (this.core.index.orderOf(sib) ||
          stored.find((s) => s.id === sib)?.order)) ||
      null;
    let lo: string | null = null;
    let hi: string | null = null;
    if (where === 'start') hi = keyOf(this.core.index.firstChild(parentId, id));
    else if (where === 'end')
      lo = keyOf(this.core.index.lastChild(parentId, id));
    else if ('before' in where) {
      hi = keyOf(where.before);
      lo = keyOf(
        this.core.index.has(where.before) || hi === null
          ? this.core.index.neighbours(where.before, id).prev
          : this.core.index.around(parentId, hi, id).prev
      );
    } else {
      lo = keyOf(where.after);
      hi = keyOf(
        this.core.index.has(where.after) || lo === null
          ? this.core.index.neighbours(where.after, id).next
          : this.core.index.around(parentId, lo, id).next
      );
    }
    // Those that are only stored may be nearer.
    const named =
      typeof where === 'string'
        ? undefined
        : 'before' in where
          ? where.before
          : where.after;
    for (const s of stored) {
      if (s.id === named) continue;
      if (where === 'start' || (named && 'after' in (where as object))) {
        if ((lo === null || s.order > lo) && (hi === null || s.order < hi))
          hi = s.order;
      } else if ((hi === null || s.order < hi) && (lo === null || s.order > lo))
        lo = s.order;
    }
    if (key && (lo === null || lo < key) && (hi === null || key < hi))
      return key;
    if (hi === null) return keyAfter(lo);
    if (lo === null) return keyBefore(hi);
    // Two siblings with one key (concurrent inserts, until the home spreads
    // them): the nearest key there is.
    return lo < hi ? keyBetween(lo, hi) : lo;
  }

  /** The siblings next to `where` below `parentId` that are in storage only,
   *  as far as they are known now: told by the loader at once, or looked up
   *  before the write was decided (`findBeside`). */
  private storedBeside(
    parentId: string,
    id: string,
    where: Position
  ): StoredSibling[] {
    const found = this.lookBeside(parentId, id, where);
    const list = Array.isArray(found)
      ? found
      : (this.beside.get(besideKey(parentId, id, where)) ?? []);
    // What is in memory (or was removed there) is known better.
    return list.filter(
      (s) =>
        s.order !== '' &&
        s.id !== id &&
        !this.core.index.has(s.id) &&
        !this.core.homes.tombChains.has(s.id)
    );
  }

  /** What `findBeside` found, for the write that waited for it. */
  private readonly beside = new Map<string, StoredSibling[]>();

  private lookBeside(
    parentId: string,
    id: string,
    where: Position
  ): StoredSibling[] | Promise<StoredSibling[]> {
    const { loader } = this.core.cfg;
    const rtype = this.core.index.rtypeOf(parentId);
    if (
      !loader?.siblings ||
      !rtype ||
      this.core.lazyState.isComplete(parentId) ||
      !this.mayHideChildren(rtype) ||
      this.core.homes.homeKey(rtype, parentId) !== this.core.id
    )
      return [];
    return loader.siblings({ rtype, id: parentId }, where, id);
  }

  /** Can a document of `rtype` have children that aren't in memory? */
  private mayHideChildren(rtype: string): boolean {
    for (const [t, m] of this.core.models)
      if (
        (m.parents ?? [HOME_RTYPE]).includes(rtype) &&
        this.core.lazyState.affected(t)
      )
        return true;
    return false;
  }

  /** Look the siblings up a write to `id` is to go beside, if that takes time
   *  (see `storedBeside`). They are forgotten with the returned function. */
  findBeside(
    parentId: string,
    id: string,
    where: Position
  ): Promise<() => void> | undefined {
    const found = this.lookBeside(parentId, id, where);
    if (Array.isArray(found)) return undefined;
    const key = besideKey(parentId, id, where);
    return found.then((list) => {
      this.beside.set(key, list);
      return () => {
        if (this.beside.get(key) === list) this.beside.delete(key);
      };
    });
  }

  /** `env`, a create or move this peer decides as the home of the tree, says
   *  where among its siblings the document goes; its order key is what its
   *  writer made of those it sees. Where that key isn't right among all of
   *  them, `env` with one that is (*inferred*: next to a sibling that is gone
   *  from there by now, the writer's key stands).
   *
   *  The new place is stamped a hair above the write: it wins over the
   *  writer's wherever that is shown already (`tellPlace`), and loses to
   *  whatever its writer does next. */
  settlePlace(col: AnyCollection, env: OpEnvelope): OpEnvelope {
    if (!env.at?.where) return env;
    const { parent, order, v, where } = env.at;
    const at: Place = { parent, order, v };
    const stamp = v ?? env.v;
    const sibling =
      typeof where === 'string'
        ? undefined
        : 'before' in where
          ? where.before
          : where.after;
    if (
      parent &&
      stamp &&
      this.isOrdered(col) &&
      this.core.homes.homeKey(parent.rtype, parent.id) === this.core.id &&
      this.core.incoming.placeWins(col, env) &&
      (sibling === undefined ||
        (sibling !== env.id &&
          (this.core.index.parentOf(sibling) === parent.id ||
            this.storedBeside(parent.id, env.id, where).some(
              (s) => s.id === sibling
            ))))
    ) {
      at.order = this.orderAt(parent.id, env.id, where, order);
      if (at.order !== order) at.v = settledStamp(stamp);
    }
    return { ...env, at };
  }

  /** This peer took `env` from `peer` with another order key than it came
   *  with: tell it (everyone else hears of the write only now). */
  tellPlace(peer: string, col: AnyCollection, env: OpEnvelope): void {
    const at = env.at;
    if (!at?.v || !isSettled(at)) return;
    if (compareHLC(col.replica.placeOf(env.id)?.v ?? at.v, at.v) !== 0) return;
    this.core.routing.deliver(
      {
        ...this.core.routing.snapshotEnv(
          col,
          'move',
          env.id,
          undefined,
          at.v,
          this.core.id
        ),
        at,
      },
      new Set([peer])
    );
  }

  /** The home gave a write of ours another order key (settlePlace): what undo
   *  remembers of where that write put the document is that place now. */
  noteSettled({ id, rtype, at }: OpEnvelope): void {
    if (!at || !isSettled(at)) return;
    const place: Place = { parent: at.parent, order: at.order, v: at.v };
    const fix = (e: UndoEntry | UndoStep): void => {
      if (!('id' in e) || e.id !== id || e.rtype !== rtype) return;
      for (const k of ['from', 'to', 'end'] as const) {
        const was = e[k]?.place.v;
        if (was && compareHLC(settledStamp(was), at.v!) === 0)
          e[k] = { ...e[k], place };
      }
    };
    for (const g of [
      ...this.core.history.undoStack,
      ...this.core.history.redoStack,
    ])
      g.entries.forEach(fix);
    for (const p of this.core.acks.pendingAcks.values())
      if (p.undo) fix(p.undo);
  }

  /** Where (rtype, id) sits, by its neighbours too (see Spot). */
  spotOf(rtype: string, id: string): Spot | undefined {
    const place = this.core.collections.get(rtype)?.replica.placeOf(id);
    return place && { place, ...this.core.index.neighbours(id) };
  }

  /** The place that puts `id` back at `spot`: as it was, or, where the
   *  siblings got other keys since, next to the same ones. */
  placeAt(id: string, spot: Spot): Place {
    const { parent, order } = spot.place;
    const key = (sib: string | undefined): string | undefined =>
      sib !== undefined && this.core.index.parentOf(sib) === parent?.id
        ? this.core.index.orderOf(sib)
        : undefined;
    const lo = key(spot.prev);
    const hi = key(spot.next);
    if (
      !parent ||
      order === '' ||
      ((lo === undefined || lo < order) && (hi === undefined || order < hi))
    )
      return { parent, order };
    const where: Position =
      lo !== undefined ? { after: spot.prev! } : { before: spot.next! };
    return { parent, order: this.orderAt(parent.id, id, where), where };
  }

  /** Does (rtype, id) still sit at `spot`: under the same parent, by the
   *  same key or between the same siblings? */
  sitsAt(rtype: string, id: string, spot: Spot): boolean {
    const cur = this.spotOf(rtype, id);
    return (
      cur?.place.parent?.id === spot.place.parent?.id &&
      (cur?.place.order === spot.place.order ||
        (cur?.prev === spot.prev && cur?.next === spot.next))
    );
  }

  /** The set being closed put documents among siblings: where an order key
   *  has grown long, or is a sibling's too, set it right (rebalance) once
   *  the set is out. The home of the tree does it. */
  spreadAfter(set: OpenSet): void {
    const due = new Set<string>();
    for (const { col, id } of set.entries) {
      const parent = this.core.index.parentOf(id);
      if (!parent || due.has(parent) || !this.crowded(id)) continue;
      if (this.core.homes.deciderFor(col, id) === 'self') due.add(parent);
    }
    for (const p of due) set.after.push(() => this.rebalance(p));
  }

  private crowded(id: string): boolean {
    const key = this.core.index.orderOf(id);
    if (!key) return false;
    if (key.length > MAX_ORDER_KEY) return true;
    const { prev, next } = this.core.index.neighbours(id);
    return [prev, next].some(
      (s) => s !== undefined && this.core.index.orderOf(s) === key
    );
  }

  /** Set the order keys right among the children of `parentId`, keeping their
   *  order. Siblings that share a key: all but the first get one right above
   *  it, so appends still on their way, keyed after it, stay last. A key grown
   *  long: all get short, even keys. Not anybody's action: off the undo
   *  stack. */
  private rebalance(parentId: string): void {
    // Keys of siblings that are only in storage can't be seen.
    if (this.core.lazyState.active && !this.core.lazyState.isComplete(parentId))
      return;
    const kids = this.core.places
      .refs(this.core.index.childrenOf(parentId))
      .flatMap((k) => {
        const order = this.core.index.orderOf(k.id);
        return order && k.rtype !== SHARE_RTYPE ? [{ ...k, order }] : [];
      });
    const keys = new Map<string, string>();
    if (kids.some((k) => k.order.length > MAX_ORDER_KEY)) {
      let key: string | null = null;
      for (const { id } of kids) keys.set(id, (key = keyAfter(key)));
    } else
      for (let i = 0, j; i < kids.length; i = j) {
        const { order } = kids[i];
        for (j = i + 1; j < kids.length && kids[j].order === order;) j++;
        if (j === i + 1) continue;
        const next = kids[j]?.order;
        const top = keyAfter(order);
        const room = keysBetween(
          order,
          next !== undefined && next < top ? next : top,
          j - i - 1
        );
        room.forEach((key, n) => keys.set(kids[i + 1 + n].id, key));
      }
    if (!keys.size) return;
    this.core.sets.batch(() => {
      for (const { rtype, id, order } of kids) {
        const key = keys.get(id);
        const col = this.core.collections.get(rtype);
        const parent = col?.replica.placeOf(id)?.parent;
        if (!col || !parent || key === undefined || key === order) continue;
        this.core.writes.localWrite(col, {
          op: 'move',
          id,
          channel: col.baseOf(id),
          place: { parent, order: key },
          undo: false,
        });
      }
    });
  }
}
