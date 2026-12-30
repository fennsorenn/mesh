/**
 * Per-collection in-memory replica.
 *
 * Holds retained documents with hierarchical per-path LWW (HLC-stamped),
 * tombstones, ephemeral overlays (unstamped channels), and orphan parking for
 * patches that arrive before their document. Pure data structure — no IO, no
 * transport, no observers; the Collection layers notification on top.
 *
 * LWW rules:
 *  - a write to `path` applies iff its stamp beats the effective stamp at that
 *    path (max of the root stamp and every ancestor/own path stamp);
 *  - a whole-doc upsert beats older path stamps but PRESERVES path values whose
 *    stamps are newer than it (a concurrent field edit survives a doc replace);
 *  - a remove tombstones the id; only a strictly newer upsert resurrects it.
 *
 * Ephemeral overlays are latest-arrival per (id, path), composed over the
 * retained doc on read, and cleared by any retained write at/above their path
 * (the landing write supersedes the preview).
 */
import { compareHLC, type HLC } from './sync.js';
import {
  deletePath,
  flattenToLeaves,
  getPath,
  hasPath,
  isPlainObject,
  pathAtOrAbove,
  setPath,
  type FieldWrite,
} from './paths.js';
import type { Place } from './containment.js';
import type { DocOp } from './wire.js';

export interface ApplyMeta {
  origin: string;
  channel: string;
  /** restoring already-persisted state (boot) — persistence taps skip it. */
  hydrate?: boolean;
  /** local rollback of an unacked optimistic write — taps skip it too. */
  restored?: boolean;
  /** this op is a request: answer it with `Collection.reply(change, data)`. */
  request?: { mid: string; from: string };
}

export interface AppliedChange<T> {
  op: DocOp | 'ephemeral';
  /** The document's type: in a base class's collection, which one it is. */
  rtype: string;
  id: string;
  /** patch/ephemeral: dotted path ('' = whole doc). */
  path?: string;
  /** composed (overlay-aware) doc after the change; undefined after remove. */
  doc?: T;
  v?: HLC;
  /** Where the document sits after the change (its parent, order key and
   *  their own stamp), on every change that leaves a committed document. A
   *  durable peer stores it and gives it back to `put`. */
  place?: Place;
  origin: string;
  channel: string;
  hydrate?: boolean;
  restored?: boolean;
  /** remove only: the removed doc's ancestor ids, nearest first, as they were
   *  before the removal (a durable peer persists them with the tombstone). */
  ancestors?: string[];
  /** this op is a request: answer it with `Collection.reply(change, data)`. */
  request?: { mid: string; from: string };
  /** remove only: the document was forgotten locally, not removed — no
   *  stamp, no tombstone; it still exists wherever its home holds it. This
   *  peer stopped holding it because nothing covers it any more: an
   *  unsubscribe, a lost grant, a complete snapshot that lacked it, a drop
   *  from the peer it came from, or the link to its short-lived home
   *  dropping (see `Replica.forget`). Persistence taps see it too, so a
   *  durable peer deletes its stored copy and writes no tombstone. */
  dropped?: boolean;
  /** remove only, taps only (observers never see it): this peer did not
   *  hold the document, only its tombstone, and forgot that tombstone (a
   *  complete snapshot for its scope, or a drop). A durable peer deletes
   *  the stored tombstone. No `doc`, no `v`. */
  tombstoneCleared?: boolean;
  /** remove only: the document belongs to another peer's home (its tree
   *  ends at a home that is not this peer's), so this peer held a cached
   *  copy. The in-memory tombstone keeps LWW right against ops still in
   *  flight, but it is not lasting: a durable peer stores no tombstone for
   *  it. */
  cached?: boolean;
}

/** A patch — or a move (`place`) — that came before its document. */
interface ParkedPatch {
  path: string;
  value: unknown;
  v: HLC;
  gone?: true;
  place?: Place;
}

/** Captured pre-write LWW state of one doc (see {@link Replica.captureState}). */
export interface DocState<T> {
  doc: T | undefined;
  root: HLC | undefined;
  paths: Map<string, HLC>;
  place: Place | undefined;
  tomb: { v: HLC; at: number } | undefined;
}

/** `s` without the write stamped `v`, which was made on top of `pre`: what
 *  that write set (the document, single fields, its place, or its removal)
 *  is as in `pre` again; what was written since stands. Null when nothing in
 *  `s` is from that write. */
export function withoutWrite<T extends object>(
  s: DocState<T>,
  pre: DocState<T>,
  v: HLC
): DocState<T> | null {
  const from = (x: HLC | undefined): boolean => !!x && compareHLC(x, v) === 0;
  if (s.doc === undefined) return from(s.tomb?.v) ? pre : null;
  const whole = from(s.root);
  if (whole && pre.doc === undefined) return pre;
  let hit = false;
  const next: DocState<T> = { ...s, paths: new Map(s.paths) };
  if (whole) {
    hit = true;
    next.doc = pre.doc;
    next.root = pre.root;
    next.paths = new Map(pre.paths);
  }
  const put = (doc: T, src: T, path: string): T => {
    if (hasPath(src, path)) return setPath(doc, path, getPath(src, path));
    // With the objects that were made only to hold it.
    let out = deletePath(doc, path);
    for (let i = path.lastIndexOf('.'); i > 0; i = path.lastIndexOf('.', i - 1)) {
      const up = path.slice(0, i);
      const held = getPath(out, up);
      if (hasPath(src, up) || !isPlainObject(held)) break;
      if (Object.keys(held).length) break;
      out = deletePath(out, up);
    }
    return out;
  };
  if (!whole && pre.doc !== undefined)
    for (const [path, pv] of s.paths) {
      if (!from(pv)) continue;
      hit = true;
      next.doc = put(next.doc!, pre.doc, path);
      next.paths.delete(path);
      for (const [p, v0] of pre.paths)
        if (pathAtOrAbove(path, p)) next.paths.set(p, v0);
    }
  if (hit)
    for (const [path, pv] of s.paths)
      if (compareHLC(pv, v) > 0) {
        next.doc = put(next.doc!, s.doc, path);
        next.paths.set(path, pv);
      }
  if (from(s.place?.v) && pre.place) {
    hit = true;
    next.place = pre.place;
  }
  return hit ? next : null;
}

const MAX_PARKED_PER_ID = 256;

export class Replica<T extends object> {
  constructor(private readonly rtype = '') {}

  private readonly docs = new Map<string, T>();
  private readonly rootStamps = new Map<string, HLC>();
  private readonly pathStamps = new Map<string, Map<string, HLC>>();
  /** id → where the document sits, under its own stamp (see `Place`). */
  private readonly places = new Map<string, Place>();
  private readonly tombs = new Map<string, { v: HLC; at: number }>();
  /** id → path → value. Channel identity is routing-only; overlays merge. */
  private readonly overlays = new Map<string, Map<string, unknown>>();
  private readonly parked = new Map<string, ParkedPatch[]>();
  /** Composed-read cache: keeps `get()` referentially stable between changes
   *  (React's useSyncExternalStore requires stable snapshots). Invalidated on
   *  every mutation of the id. */
  private readonly composed = new Map<string, T>();

  // --- reads -----------------------------------------------------------------

  /** Retained doc composed with ephemeral overlays (overlay wins). Stable
   *  reference until the next change to this id. */
  get(id: string): T | undefined {
    const hit = this.composed.get(id);
    if (hit) return hit;
    const ov = this.overlays.get(id);
    let base = this.docs.get(id) as T | undefined;
    let out: T | undefined;
    if (!ov || ov.size === 0) out = base;
    else {
      if (ov.has('')) base = ov.get('') as T;
      if (base === undefined) return undefined;
      out = base;
      const paths = [...ov.keys()]
        .filter((p) => p !== '')
        .sort((a, b) => a.split('.').length - b.split('.').length);
      for (const p of paths) out = setPath(out, p, ov.get(p));
    }
    if (out !== undefined) this.composed.set(id, out);
    return out;
  }

  /** Retained doc only (no overlays). */
  raw(id: string): T | undefined {
    return this.docs.get(id);
  }

  has(id: string): boolean {
    return this.docs.has(id);
  }

  ids(): string[] {
    return [...this.docs.keys()];
  }

  rootStamp(id: string): HLC | undefined {
    return this.rootStamps.get(id);
  }

  /** Effective stamp guarding `path`: max of root + ancestor + own stamps. */
  effectiveStamp(id: string, path: string): HLC | undefined {
    let best = this.rootStamps.get(id);
    const stamps = this.pathStamps.get(id);
    if (stamps && path !== '') {
      const segs = path.split('.');
      for (let i = 1; i <= segs.length; i++) {
        const s = stamps.get(segs.slice(0, i).join('.'));
        if (s && (!best || compareHLC(s, best) > 0)) best = s;
      }
    }
    return best;
  }

  /** Where `id` sits, as its writer placed it. */
  placeOf(id: string): Place | undefined {
    return this.places.get(id);
  }

  /** Every per-path stamp on `id` (fields written after the root). */
  pathStampsOf(id: string): Record<string, HLC> | undefined {
    const m = this.pathStamps.get(id);
    return m && m.size ? Object.fromEntries(m) : undefined;
  }

  /** The stamp recorded exactly at `path` ('' = root) — recency gate for reverts. */
  stampAt(id: string, path: string): HLC | undefined {
    if (path === '') return this.rootStamps.get(id);
    return this.pathStamps.get(id)?.get(path);
  }

  // --- retained writes ---------------------------------------------------------

  /** `place` (stamped `v` unless it says otherwise) counts only if newer
   *  than where the document sits: replacing a document doesn't move it. */
  upsert(
    id: string,
    doc: T,
    v: HLC,
    meta: ApplyMeta,
    place?: Place
  ): AppliedChange<T> | null {
    const tomb = this.tombs.get(id);
    if (tomb && compareHLC(v, tomb.v) <= 0) return null;
    const root = this.rootStamps.get(id);
    // An older document may still say where it was put since.
    if (root && compareHLC(v, root) <= 0)
      return place ? this.move(id, place, place.v ?? v, meta) : null;

    // Preserve concurrent field edits newer than this doc replace.
    const old = this.docs.get(id);
    const stamps = this.pathStamps.get(id);
    let next = doc;
    if (old && stamps) {
      for (const [p, pv] of [...stamps]) {
        if (compareHLC(pv, v) > 0)
          next = hasPath(old, p)
            ? setPath(next, p, getPath(old, p))
            : deletePath(next, p);
        else stamps.delete(p);
      }
      if (stamps.size === 0) this.pathStamps.delete(id);
    }

    this.docs.set(id, next);
    this.composed.delete(id);
    this.rootStamps.set(id, v);
    this.tombs.delete(id);
    this.overlays.delete(id);
    if (place) this.applyPlace(id, place, v);
    this.replayParked(id);
    return {
      op: 'upsert',
      id,
      doc: this.get(id),
      v,
      place: this.places.get(id),
      ...this.about(meta),
    };
  }

  /** Single-path patch. Parks (returns null) if the doc isn't here yet. */
  patch(
    id: string,
    path: string,
    value: unknown,
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    const tomb = this.tombs.get(id);
    if (tomb && compareHLC(v, tomb.v) <= 0) return null;
    if (!this.docs.has(id)) {
      this.park(id, { path, value, v });
      return null;
    }
    if (!this.applyLeaf(id, path, value, v)) return null;
    this.clearOverlaysBelow(id, path);
    return {
      op: 'patch',
      id,
      path,
      doc: this.get(id),
      v,
      place: this.places.get(id),
      ...this.about(meta),
    };
  }

  /** Merge-patch: flatten `partial` to leaves, apply each under one stamp.
   *  See `fields`. */
  mergePatch(
    id: string,
    partial: unknown,
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    const leaves = flattenToLeaves(partial);
    return this.fields(
      id,
      leaves.map(([path, value]) => ({ path, value })),
      v,
      meta
    );
  }

  /** Write (or remove) several paths under one stamp. A removed key keeps
   *  its stamp, so an older write doesn't bring it back.
   *  Null when nothing won LWW (or the doc isn't here — leaves are parked). */
  fields(
    id: string,
    writes: readonly FieldWrite[],
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    const tomb = this.tombs.get(id);
    if (tomb && compareHLC(v, tomb.v) <= 0) return null;
    if (!this.docs.has(id)) {
      for (const { path, value, gone } of writes)
        this.park(id, { path, value, gone, v });
      return null;
    }
    let applied = false;
    for (const { path, value, gone } of writes) {
      if (this.applyLeaf(id, path, value, v, gone)) {
        this.clearOverlaysBelow(id, path);
        applied = true;
      }
    }
    if (!applied) return null;
    return {
      op: 'patch',
      id,
      path: '',
      doc: this.get(id),
      v,
      place: this.places.get(id),
      ...this.about(meta),
    };
  }

  /** Put the document somewhere else. Null when it sits where it does by a
   *  newer write (or isn't here yet: the move is parked). */
  move(
    id: string,
    place: Place,
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    const tomb = this.tombs.get(id);
    if (tomb && compareHLC(v, tomb.v) <= 0) return null;
    if (!this.docs.has(id)) {
      this.park(id, { path: '', value: undefined, v, place });
      return null;
    }
    if (!this.applyPlace(id, place, v)) return null;
    return {
      op: 'move',
      id,
      doc: this.get(id),
      v,
      place: this.places.get(id),
      ...this.about(meta),
    };
  }

  remove(id: string, v: HLC, meta: ApplyMeta): AppliedChange<T> | null {
    const root = this.rootStamps.get(id);
    if (root && compareHLC(v, root) <= 0) return null;
    const tomb = this.tombs.get(id);
    if (tomb && compareHLC(v, tomb.v) <= 0) return null;
    // Newer writes of single fields, or of the place, don't keep the
    // document, but count if it is created again: wherever the create came
    // before them, they apply.
    const doc = this.docs.get(id);
    const place = this.places.get(id);
    const later = [
      ...(this.parked.get(id) ?? []),
      ...[...(this.pathStamps.get(id) ?? [])].map(
        ([path, pv]): ParkedPatch =>
          hasPath(doc, path)
            ? { path, value: getPath(doc, path), v: pv }
            : { path, value: undefined, gone: true, v: pv }
      ),
      ...(place?.v ? [{ path: '', value: undefined, v: place.v, place }] : []),
    ].filter((p) => compareHLC(p.v, v) > 0);
    this.docs.delete(id);
    this.composed.delete(id);
    this.rootStamps.delete(id);
    this.pathStamps.delete(id);
    this.places.delete(id);
    this.overlays.delete(id);
    this.parked.delete(id);
    for (const p of later) this.park(id, p);
    this.tombs.set(id, { v, at: Date.now() });
    return { op: 'remove', id, v, ...this.about(meta) };
  }

  /** Apply one write of whatever kind. */
  apply(
    op: DocOp,
    id: string,
    w: { path?: string; data: unknown; place?: Place },
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    if (op === 'upsert') return this.upsert(id, w.data as T, v, meta, w.place);
    if (op === 'move') return w.place ? this.move(id, w.place, v, meta) : null;
    if (op === 'remove') return this.remove(id, v, meta);
    if (op === 'fields')
      return this.fields(id, w.data as FieldWrite[], v, meta);
    return w.path
      ? this.patch(id, w.path, w.data, v, meta)
      : this.mergePatch(id, w.data, v, meta);
  }

  /** Forget the write stamped `v` where it waits for `id` to be created
   *  again (see `remove`): it was refused. */
  unpark(id: string, v: HLC): void {
    const left = this.parked.get(id)?.filter((p) => compareHLC(p.v, v) !== 0);
    if (left?.length) this.parked.set(id, left);
    else this.parked.delete(id);
  }

  /** Forget the writes that wait for document `id`. */
  unparkAll(id: string): void {
    this.parked.delete(id);
  }

  /** Forget `id` entirely — document, stamps, overlays, parked patches and
   *  tombstone — as if this replica had never held it: nothing records that
   *  it was removed, and any later upsert (of whatever stamp) brings it
   *  back. Returns a `remove` change marked `dropped` when a document was
   *  here; null when there was none (a tombstone alone is cleared too). */
  forget(id: string, meta: ApplyMeta): AppliedChange<T> | null {
    const had = this.docs.has(id);
    this.docs.delete(id);
    this.composed.delete(id);
    this.rootStamps.delete(id);
    this.pathStamps.delete(id);
    this.places.delete(id);
    this.overlays.delete(id);
    this.parked.delete(id);
    this.tombs.delete(id);
    if (!had) return null;
    return { op: 'remove', id, ...this.about(meta), dropped: true };
  }

  /** Hydration: give `id`, just put with root stamp `root`, the per-field
   *  stamps it had when it was stored. Only stamps newer than the root
   *  matter (an older one is covered by the root). */
  restorePathStamps(id: string, root: HLC, paths: Record<string, HLC>): void {
    if (!this.docs.has(id) || this.rootStamps.get(id) !== root) return;
    const m = new Map<string, HLC>();
    for (const [p, v] of Object.entries(paths))
      if (p !== '' && compareHLC(v, root) > 0) m.set(p, v);
    if (m.size) this.pathStamps.set(id, m);
    else this.pathStamps.delete(id);
  }

  /** Forget `id`'s stamps (root, fields) but keep its value, so the next
   *  upsert of any stamp replaces it. Used when a snapshot that is complete
   *  for the document's scope carries a copy stamped older than ours (the
   *  sender's clock restarted behind): its copy is the state there. */
  forgetStamps(id: string): void {
    this.rootStamps.delete(id);
    this.pathStamps.delete(id);
    const at = this.places.get(id);
    if (at) this.places.set(id, { parent: at.parent, order: at.order });
  }

  // --- ephemeral writes --------------------------------------------------------

  ephemeral(
    id: string,
    path: string,
    value: unknown,
    meta: ApplyMeta
  ): AppliedChange<T> {
    let ov = this.overlays.get(id);
    if (!ov) this.overlays.set(id, (ov = new Map()));
    if (path === '') ov.clear(); // root overlay supersedes partial ones
    ov.set(path, value);
    this.composed.delete(id);
    return {
      op: 'ephemeral',
      id,
      path,
      doc: this.get(id),
      ...this.about(meta),
    };
  }

  /** Forget every overlay on `id` (nothing retained underneath to compose). */
  dropOverlays(id: string): void {
    if (this.overlays.delete(id)) this.composed.delete(id);
  }

  // --- reverts (bypass LWW; local rollback of optimistic writes) ----------------

  /** Snapshot one doc's full LWW state before a guarded write, so a nack /
   *  timeout can roll it back wholesale. Docs are immutable in the replica
   *  (writes copy the spine), so holding references is safe. */
  captureState(id: string): DocState<T> {
    const tomb = this.tombs.get(id);
    return {
      doc: this.docs.get(id),
      root: this.rootStamps.get(id),
      paths: new Map(this.pathStamps.get(id) ?? []),
      place: this.places.get(id),
      tomb: tomb ? { ...tomb } : undefined,
    };
  }

  /** The newest stamp anywhere on the doc (root, paths, place, tombstone) — the
   *  recency gate: revert only if our write is still the last one. */
  newestStamp(id: string): HLC | undefined {
    let best = this.rootStamps.get(id);
    for (const s of this.pathStamps.get(id)?.values() ?? [])
      if (!best || compareHLC(s, best) > 0) best = s;
    const at = this.places.get(id)?.v;
    if (at && (!best || compareHLC(at, best) > 0)) best = at;
    const tomb = this.tombs.get(id);
    if (tomb && (!best || compareHLC(tomb.v, best) > 0)) best = tomb.v;
    return best;
  }

  /** Wholesale rollback to a captured state. Bypasses LWW (the caller gated
   *  on `newestStamp`); emits a restored change for observers. */
  restoreState(id: string, s: DocState<T>, meta: ApplyMeta): AppliedChange<T> {
    this.composed.delete(id);
    if (s.doc === undefined) {
      this.docs.delete(id);
      this.rootStamps.delete(id);
      this.pathStamps.delete(id);
    } else {
      this.docs.set(id, s.doc);
      if (s.root) this.rootStamps.set(id, s.root);
      else this.rootStamps.delete(id);
      if (s.paths.size) this.pathStamps.set(id, new Map(s.paths));
      else this.pathStamps.delete(id);
    }
    if (s.doc !== undefined && s.place) this.places.set(id, s.place);
    else this.places.delete(id);
    if (s.tomb) this.tombs.set(id, { ...s.tomb });
    else this.tombs.delete(id);
    return s.doc === undefined
      ? { op: 'remove', id, ...this.about(meta), restored: true }
      : {
          op: 'upsert',
          id,
          doc: this.get(id),
          v: s.root,
          place: s.place,
          ...this.about(meta),
          restored: true,
        };
  }

  /** What every change says of where it came from. */
  private about(meta: ApplyMeta): { rtype: string } & ReturnType<
    typeof metaFields
  > {
    return { rtype: this.rtype, ...metaFields(meta) };
  }

  /** Was `id` removed (and not re-created since)? */
  isTombstoned(id: string): boolean {
    return this.tombs.has(id);
  }

  tombstones(): { id: string; v: HLC }[] {
    return [...this.tombs].map(([id, t]) => ({ id, v: t.v }));
  }

  /** Forget a deletion marker (same class of operation as tombstone GC/prune).
   *  Used when a deletion stops competing in LWW — e.g. a snapshot complete
   *  for its scope answers for the document. Returns whether a tombstone
   *  existed. */
  clearTombstone(id: string): boolean {
    return this.tombs.delete(id);
  }

  applyTombstone(id: string, v: HLC, meta: ApplyMeta): AppliedChange<T> | null {
    return this.remove(id, v, meta);
  }

  pruneTombstones(olderThanMs: number): void {
    const cutoff = Date.now() - olderThanMs;
    for (const [id, t] of [...this.tombs])
      if (t.at < cutoff) this.tombs.delete(id);
  }

  // --- internals -------------------------------------------------------------------

  /** Take `place` if it is newer than where `id` sits (`v`: its stamp when
   *  it carries none). */
  private applyPlace(id: string, place: Place, v: HLC): boolean {
    const at = place.v ?? v;
    const cur = this.places.get(id)?.v;
    if (cur && compareHLC(at, cur) <= 0) return false;
    this.places.set(id, { parent: place.parent, order: place.order, v: at });
    return true;
  }

  private applyLeaf(
    id: string,
    path: string,
    value: unknown,
    v: HLC,
    gone?: boolean
  ): boolean {
    const eff = this.effectiveStamp(id, path);
    if (eff && compareHLC(v, eff) <= 0) return false;
    const doc = this.docs.get(id) as T;
    let next = gone ? deletePath(doc, path) : setPath(doc, path, value);
    this.composed.delete(id);
    let stamps = this.pathStamps.get(id);
    if (!stamps) this.pathStamps.set(id, (stamps = new Map()));
    // This write covers descendants with older stamps; newer ones stand.
    for (const [p, pv] of [...stamps]) {
      if (p === path || !pathAtOrAbove(path, p)) continue;
      if (compareHLC(pv, v) <= 0) stamps.delete(p);
      else
        next = hasPath(doc, p)
          ? setPath(next, p, getPath(doc, p))
          : deletePath(next, p);
    }
    this.docs.set(id, next);
    if (path === '') {
      this.rootStamps.set(id, v);
      stamps.clear();
    } else stamps.set(path, v);
    return true;
  }

  private clearOverlaysBelow(id: string, path: string): void {
    const ov = this.overlays.get(id);
    if (!ov) return;
    for (const p of [...ov.keys()])
      if (pathAtOrAbove(path, p) || pathAtOrAbove(p, path)) ov.delete(p);
    if (ov.size === 0) this.overlays.delete(id);
    this.composed.delete(id);
  }

  private park(id: string, p: ParkedPatch): void {
    let list = this.parked.get(id);
    if (!list) this.parked.set(id, (list = []));
    list.push(p);
    if (list.length > MAX_PARKED_PER_ID) list.shift();
  }

  private replayParked(id: string): void {
    const list = this.parked.get(id);
    if (!list) return;
    this.parked.delete(id);
    for (const p of list) {
      if (!this.docs.has(id)) break;
      if (p.place) this.applyPlace(id, p.place, p.v);
      else this.applyLeaf(id, p.path, p.value, p.v, p.gone);
    }
  }
}

function metaFields(meta: ApplyMeta): {
  origin: string;
  channel: string;
  hydrate?: boolean;
  restored?: boolean;
  request?: { mid: string; from: string };
} {
  return {
    origin: meta.origin,
    channel: meta.channel,
    hydrate: meta.hydrate,
    restored: meta.restored,
    ...(meta.request ? { request: meta.request } : {}),
  };
}
