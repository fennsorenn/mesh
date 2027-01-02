/**
 * Per-collection in-memory replica.
 *
 * Holds documents with hierarchical per-path LWW (HLC-stamped), tombstones,
 * the documents' layers, and orphan parking for patches that arrive before
 * their document. Pure data structure — no IO, no transport, no observers; the
 * Collection does notification on top.
 *
 * LWW rules:
 *  - a write to `path` applies iff its stamp beats the effective stamp at that
 *    path (max of the root stamp and every ancestor/own path stamp);
 *  - a whole-doc upsert beats older path stamps but PRESERVES path values whose
 *    stamps are newer than it (a concurrent field edit survives a doc replace);
 *  - a remove tombstones the id; only a strictly newer upsert resurrects it.
 *
 * A document is based on the channel it was created on (channels.ts). Writing
 * it whole on a lower channel moves it to that one (a spawned document is
 * saved): what was written on the old channel since stays, as a layer. On
 * every other channel a document can have a layer: values by path, each with
 * its own stamp, LWW among themselves and shown over what lies below. A
 * removed layer value leaves its stamp, so an older write doesn't bring it
 * back. A layer goes with its document: of one that is created again, only
 * what was written after the removal counts, wherever that arrives when.
 */
import { compareHLC, type HLC } from './sync.js';
import {
  deletePath,
  flattenToLeaves,
  getPath,
  hasPath,
  isPlainObject,
  parentPath,
  pathAtOrAbove,
  rawKeys,
  setPath,
  type FieldWrite,
} from './paths.js';
import {
  BUILTIN_CHANNELS,
  DEFAULT_CHANNELS,
  LayerOrder,
  type ChannelProps,
} from './channels.js';
import type { Place } from './containment.js';
import type { DocOp } from './wire.js';

export interface ApplyMeta {
  /** A layer's values as they are at who answers for the document: they
   *  count whatever its base was written since. */
  asIs?: boolean;
  origin: string;
  channel: string;
  /** The peer it came from; undefined for what this peer writes itself. */
  via?: string;
  /** Who created the document, where that is not `origin`. */
  by?: string;
  /** restoring already-persisted state (boot) — persistence taps skip it. */
  hydrate?: boolean;
  /** local rollback of an unacked optimistic write — taps skip it too. */
  restored?: boolean;
}

export interface AppliedChange<T> {
  /** `layer`: values on a channel above (or below) the document's base were
   *  written, cleared, or went. */
  op: DocOp;
  /** The document's type: in a base class's collection, which one it is. */
  rtype: string;
  id: string;
  /** patch/layer: dotted path ('' = whole doc, or several paths). */
  path?: string;
  /** layer: the paths that changed. */
  paths?: string[];
  /** The document after the change, with its layers; undefined after remove. */
  doc?: T;
  v?: HLC;
  /** Taps only, on every change that leaves the document: all of its stamps,
   *  the root's and those of fields written since, as `Collection.put` takes
   *  them. (`v` is the stamp of this change alone.) */
  stamps?: { v: HLC; paths?: Record<string, HLC> };
  /** Taps only: the share a `cached` document is held under (its id), if
   *  under one. One of a participant's home (a tab's) is under none. */
  share?: string;
  /** remove only, taps only, on the peer that decided it: the removal this
   *  is part of, by the document that was removed and its stamp. Everything
   *  below goes in the same one, before its root. What `MeshLoader.removed`
   *  is asked for. */
  removal?: { id: string; v: HLC };
  /** Where the document sits after the change (its parent, order key and
   *  their own stamp), on every change that leaves a committed document. A
   *  durable peer stores it and gives it back to `put`. */
  place?: Place;
  /** On the peer whose home a mount document sits in (`mountOf`): when it
   *  started to mount what it mounts (ms). The mesh keeps it beside the
   *  document and compares nothing with it; a durable peer stores it and
   *  gives it back to `put`. */
  mountedAt?: number;
  origin: string;
  channel: string;
  hydrate?: boolean;
  restored?: boolean;
  /** remove only: the removed doc's ancestor ids, nearest first, as they were
   *  before the removal (a durable peer persists them with the tombstone). */
  ancestors?: string[];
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
  /** The document belongs to another peer's home (its tree ends at a home
   *  that is not this peer's, or at none it knows), so this peer holds (held)
   *  a cached copy. On a change that leaves the document, only taps see it. A
   *  removal's in-memory tombstone keeps LWW right against ops still in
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
  /** The channel of a patch, or of a layer's value. */
  ch?: string;
  /** A value of a layer, and who it came from (LayerValue). */
  layer?: true;
  via?: string;
}

/** One path of a layer: a value, or none (it was cleared), and its stamp,
 *  which names its writer. */
export interface LayerWrite extends FieldWrite {
  /** Default: the stamp of the write it is part of. */
  v?: HLC;
}

/** A value held in a layer. */
export interface LayerValue {
  value?: unknown;
  gone?: true;
  v: HLC;
  /** The peer it came from; undefined for this peer's own. */
  via?: string;
  /** When it was last written here (this peer's clock). */
  at: number;
}

/** What one channel has for a path (see {@link Replica.stack}). */
export interface LayerEntry<V = unknown> {
  channel: string;
  value: V;
  /** The newest stamp in it; `v.n` is who wrote that. */
  v?: HLC;
}

/** Who created a document that isn't persisted, and where it came from. */
export interface Creator {
  by: string;
  via?: string;
  /** When its base was last written here (this peer's clock). */
  at: number;
}

/** What a saved document was before it was saved: undoing the save makes it
 *  that again. */
export interface Unsaved {
  base: string;
  creator: Creator;
}

/** Captured pre-write LWW state of one doc (see {@link Replica.captureState}). */
export interface DocState<T> {
  doc: T | undefined;
  root: HLC | undefined;
  paths: Map<string, HLC>;
  place: Place | undefined;
  tomb: { v: HLC; at: number } | undefined;
  /** The last removal before it was created (Replica.removedBefore). */
  removal?: HLC;
  /** The channel the document is based on, if known. */
  base?: string;
  creator?: Creator;
  former?: Unsaved;
  /** Its values on other channels. Put back only with the document itself: on
   *  one that is held, they are left as they are. */
  layers?: ReadonlyMap<string, ReadonlyMap<string, LayerValue>>;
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
    next.base = pre.base;
    next.creator = pre.creator;
    next.former = pre.former;
  }
  const put = (doc: T, src: T, path: string): T => {
    if (hasPath(src, path)) return setPath(doc, path, getPath(src, path));
    // With the objects that were made only to hold it.
    let out = deletePath(doc, path);
    for (let up = parentPath(path); up !== ''; up = parentPath(up)) {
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
  constructor(
    private readonly rtype = '',
    readonly order = new LayerOrder(rtype, DEFAULT_CHANNELS, {
      get: (n) =>
        (BUILTIN_CHANNELS as Record<string, ChannelProps>)[n],
    }),
    private readonly now: () => number = Date.now,
    /** Whose replica this is: its own values are its own whoever sends them
     *  back. */
    private readonly self?: string
  ) {}

  private readonly docs = new Map<string, T>();
  private readonly rootStamps = new Map<string, HLC>();
  private readonly pathStamps = new Map<string, Map<string, HLC>>();
  /** id → where the document sits, under its own stamp (see `Place`). */
  private readonly places = new Map<string, Place>();
  private readonly tombs = new Map<string, { v: HLC; at: number }>();
  /** id → the last removal of a document that was created again: no value of a
   *  layer from before counts. */
  private readonly removals = new Map<string, HLC>();
  /** id → the channel the document is based on. */
  private readonly bases = new Map<string, string>();
  /** id → its creator, for a document that isn't persisted. */
  private readonly creators = new Map<string, Creator>();
  /** id → what it was before it was saved, while its creator is there. */
  private readonly formers = new Map<string, Unsaved>();
  /** id → channel → path → value. */
  private readonly layers = new Map<
    string,
    Map<string, Map<string, LayerValue>>
  >();
  private readonly parked = new Map<string, ParkedPatch[]>();
  /** Composed-read cache: keeps `get()` referentially stable between changes
   *  (React's useSyncExternalStore requires stable snapshots). Invalidated on
   *  every mutation of the id. */
  private readonly composed = new Map<string, T>();
  /** The same by channel, for reads that stop at one (see `upTo`). */
  private readonly composedTo = new Map<string, Map<string, T>>();
  /** id → the hash of its stamps (`digest`), until its next change. */
  private readonly digests = new Map<string, Digest>();
  /** Told of every document that changed in any way (repair.ts). */
  onTouch?: (id: string) => void;

  private touch(id: string): void {
    this.composed.delete(id);
    for (const m of this.composedTo.values()) m.delete(id);
    this.digests.delete(id);
    this.onTouch?.(id);
  }

  /** What says whether two peers hold the same of `id`: hashes over all
   *  stamps, which stand for the values. Kept until the document changes. */
  digest(id: string): Digest | undefined {
    if (!this.docs.has(id)) return undefined;
    let d = this.digests.get(id);
    if (!d) this.digests.set(id, (d = this.freshDigest(id)));
    return d;
  }

  /** `digest`, worked out anew. */
  freshDigest(id: string): Digest {
    const at = this.places.get(id);
    const parts = [
      this.rtype,
      id,
      this.bases.get(id),
      stampKey(this.rootStamps.get(id)),
      at?.parent?.id,
      at?.order,
      stampKey(at?.v),
      ...[...(this.pathStamps.get(id) ?? [])]
        .map(([p, v]) => `${p}\0${stampKey(v)}`)
        .sort(),
    ];
    const layers = new Map<string, number>();
    for (const [ch, l] of this.layers.get(id) ?? []) {
      // What was cleared leaves a mark that isn't the same everywhere.
      const live = [...l].filter(([, e]) => !e.gone);
      if (live.length)
        layers.set(
          ch,
          hash52(
            [
              id,
              ch,
              ...live.map(([p, e]) => `${p}\0${stampKey(e.v)}`).sort(),
            ].join('\u0001')
          )
        );
    }
    return { doc: hash52(parts.join('\u0001')), layers };
  }

  // --- reads -----------------------------------------------------------------

  /** The document with its layers: for each path the topmost value. Stable
   *  reference until the next change to this id. */
  get(id: string): T | undefined {
    const hit = this.composed.get(id);
    if (hit) return hit;
    const out = this.upTo(id);
    if (out !== undefined) this.composed.set(id, out);
    return out;
  }

  /** The document with its layers up to `channel`, that one included. Stable
   *  while nothing in them changes: a document without a layer there is the
   *  base document itself, whatever lies further up. */
  getUpTo(id: string, channel: string): T | undefined {
    let hits = this.composedTo.get(channel);
    const hit = hits?.get(id);
    if (hit) return hit;
    const out = this.upTo(id, channel);
    if (out === undefined || out === this.docs.get(id)) return out;
    if (!hits) this.composedTo.set(channel, (hits = new Map()));
    hits.set(id, out);
    return out;
  }

  /** The document with its layers up to `channel` (default: all). */
  upTo(id: string, channel?: string): T | undefined {
    const base = this.docs.get(id);
    const layers = this.layers.get(id);
    if (base === undefined || !layers) return base;
    let out: T = base;
    const on = this.bases.get(id)!;
    for (const ch of this.order.names) {
      if (channel !== undefined && this.order.above(ch, channel)) break;
      const l = layers.get(ch);
      if (l) out = overlay(out, l, this.order.above(ch, on) ? undefined : base);
    }
    return out;
  }

  /** The document as it is on its base channel, without layers. */
  raw(id: string): T | undefined {
    return this.docs.get(id);
  }

  /** The channel `id` is based on: the one it was created on, or saved to
   *  since. */
  baseOf(id: string): string | undefined {
    return this.bases.get(id);
  }

  /** Is `id` held, and based on a persisted channel? */
  isPersisted(id: string): boolean {
    return this.order.persisted(this.bases.get(id));
  }

  creatorOf(id: string): Creator | undefined {
    return this.creators.get(id);
  }

  /** What `id` was before it was saved, if its creator is still there. */
  formerOf(id: string): Unsaved | undefined {
    return this.formers.get(id);
  }

  /** Its creator is gone: it can't be that again. */
  forgetFormer(id: string): void {
    this.formers.delete(id);
  }

  /** What each channel has at `path` ('' = the document), topmost first. */
  stack(id: string, path = ''): LayerEntry[] {
    const doc = this.docs.get(id);
    if (doc === undefined) return [];
    const base = this.bases.get(id);
    const out: LayerEntry[] = [];
    for (const channel of this.order.names) {
      if (channel === base) {
        const value = getPath(doc, path);
        if (value === undefined) continue;
        out.push({ channel, value, v: this.newestAt(id, path) });
        continue;
      }
      const l = this.layers.get(id)?.get(channel);
      if (!l) continue;
      const value = getPath(overlay({}, l), path);
      const near = [...l].filter(
        ([p, e]) => !e.gone && (pathAtOrAbove(p, path) || pathAtOrAbove(path, p))
      );
      if (value === undefined || !near.length) continue;
      const v = near
        .map(([, e]) => e.v)
        .reduce((a, b) => (compareHLC(a, b) > 0 ? a : b));
      out.push({ channel, value, v });
    }
    return out.reverse();
  }

  /** The newest stamp of the base document at, above or below `path`. */
  private newestAt(id: string, path: string): HLC | undefined {
    let best = this.effectiveStamp(id, path);
    for (const [p, v] of this.pathStamps.get(id) ?? [])
      if (pathAtOrAbove(path, p) && (!best || compareHLC(v, best) > 0)) best = v;
    return best;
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
      const segs = rawKeys(path);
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

  // --- writes to the document ---------------------------------------------------------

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
    const base = this.bases.get(id);
    if (base !== undefined && base !== meta.channel)
      return this.order.above(meta.channel, base)
        ? this.offBase(id, docWrites(doc), v, meta)
        : this.rebase(id, doc, v, meta, place);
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
    this.touch(id);
    this.rootStamps.set(id, v);
    return this.placed(id, v, meta, place);
  }

  /** The document was written whole on `meta.channel`. */
  private placed(
    id: string,
    v: HLC,
    meta: ApplyMeta,
    place: Place | undefined
  ): AppliedChange<T> {
    this.wasRemoved(id, this.tombs.get(id)?.v);
    this.tombs.delete(id);
    const same = this.bases.get(id) === meta.channel;
    const had = same ? this.creators.get(id) : undefined;
    this.noteBase(id, meta.channel);
    const by = meta.by ?? meta.origin;
    this.bases.set(id, meta.channel);
    this.touch(id);
    if (this.order.persisted(meta.channel)) this.creators.delete(id);
    // Whoever replaces it later is not its creator.
    else if (had && !meta.by && had.by !== by) had.at = this.now();
    else
      this.creators.set(id, {
        by,
        via: by === this.self ? undefined : meta.via,
        at: this.now(),
      });
    this.clearLayers(id, '', v);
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

  /** `id` is about to be based on `channel`: what it was, if that saves it. */
  private noteBase(id: string, channel: string): void {
    if (!this.order.persisted(channel)) return void this.formers.delete(id);
    const base = this.bases.get(id);
    const creator = this.creators.get(id);
    if (base !== undefined && creator) this.formers.set(id, { base, creator });
  }

  /** The document, based on another channel, was written whole on a lower
   *  one: that is its base from now on. What the old base got since that
   *  write is a layer on top. */
  private rebase(
    id: string,
    doc: T,
    v: HLC,
    meta: ApplyMeta,
    place?: Place
  ): AppliedChange<T> {
    const old = this.docs.get(id)!;
    const root = this.rootStamps.get(id);
    const from = this.bases.get(id)!;
    const via = this.creators.get(id)?.via;
    const since: LayerWrite[] =
      root && compareHLC(root, v) > 0
        ? docWrites(old).map((w) => ({ ...w, v: root }))
        : [];
    for (const [path, pv] of this.pathStamps.get(id) ?? [])
      if (compareHLC(pv, v) > 0)
        since.push(
          hasPath(old, path)
            ? { path, value: getPath(old, path), v: pv }
            : { path, gone: true, v: pv }
        );
    this.docs.set(id, doc);
    this.touch(id);
    this.rootStamps.set(id, v);
    this.pathStamps.delete(id);
    const change = this.placed(id, v, meta, place);
    if (since.length && this.writeLayer(id, from, since, v, via).length)
      change.doc = this.get(id);
    return change;
  }

  /** A write to the base document, on a channel the document isn't based on
   *  here. */
  private offBase(
    id: string,
    writes: readonly FieldWrite[],
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    if (this.order.persisted(meta.channel)) {
      // It was saved, and we haven't heard yet.
      for (const w of writes) this.park(id, { ...w, value: w.value, v, ch: meta.channel });
      return null;
    }
    // Older than what it is based on: part of what was replaced.
    const root = this.rootStamps.get(id);
    if (root && compareHLC(v, root) <= 0) return null;
    return this.layer(id, meta.channel, writes, v, meta);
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
      this.park(id, { path, value, v, ch: meta.channel });
      return null;
    }
    if (this.bases.get(id) !== meta.channel)
      return this.offBase(id, [{ path, value }], v, meta);
    if (!this.applyLeaf(id, path, value, v)) return null;
    this.baseWritten(id, path, v);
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
        this.park(id, { path, value, gone, v, ch: meta.channel });
      return null;
    }
    if (this.bases.get(id) !== meta.channel)
      return this.offBase(id, writes, v, meta);
    let applied = false;
    for (const { path, value, gone } of writes) {
      if (this.applyLeaf(id, path, value, v, gone)) {
        this.baseWritten(id, path, v);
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
    const base = this.bases.get(id);
    const later = [
      ...(this.parked.get(id) ?? []),
      ...[...(this.pathStamps.get(id) ?? [])].map(
        ([path, pv]): ParkedPatch =>
          hasPath(doc, path)
            ? { path, value: getPath(doc, path), v: pv, ch: base }
            : { path, value: undefined, gone: true, v: pv, ch: base }
      ),
      ...[...this.layersOf(id)].flatMap(([ch, l]) =>
        [...l].map(
          ([path, e]): ParkedPatch => ({ path, ch, layer: true, value: e.value, ...e })
        )
      ),
      ...(place?.v ? [{ path: '', value: undefined, v: place.v, place }] : []),
    ].filter((p) => compareHLC(p.v, v) > 0);
    this.docs.delete(id);
    this.touch(id);
    this.rootStamps.delete(id);
    this.pathStamps.delete(id);
    this.places.delete(id);
    this.bases.delete(id);
    this.creators.delete(id);
    this.formers.delete(id);
    this.layers.delete(id);
    this.parked.delete(id);
    this.removals.delete(id);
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

  /** Forget `id` entirely — document, stamps, layers, parked patches and
   *  tombstone — as if this replica had never held it: nothing records that
   *  it was removed, and any later upsert (of whatever stamp) brings it
   *  back. Returns a `remove` change marked `dropped` when a document was
   *  here; null when there was none (a tombstone alone is cleared too). */
  forget(id: string, meta: ApplyMeta): AppliedChange<T> | null {
    const had = this.docs.has(id);
    this.docs.delete(id);
    this.touch(id);
    this.rootStamps.delete(id);
    this.pathStamps.delete(id);
    this.places.delete(id);
    this.bases.delete(id);
    this.creators.delete(id);
    this.formers.delete(id);
    this.layers.delete(id);
    this.parked.delete(id);
    this.removals.delete(id);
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
    this.touch(id);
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
    this.touch(id);
  }

  // --- layers ------------------------------------------------------------------

  /** Write (or clear) values of `id` on `channel`, which it is not based on.
   *  Null when nothing won, or the document isn't here: a layer needs one.
   *  Of a removed one they wait: it may have been created again, or its
   *  removal be refused. */
  layer(
    id: string,
    channel: string,
    writes: readonly LayerWrite[],
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    if (!this.order.has(channel)) return null;
    if (!this.docs.has(id)) {
      const tomb = this.tombs.get(id);
      if (tomb)
        for (const { path, value, gone, v: own = v } of writes)
          if (compareHLC(own, tomb.v) > 0)
            this.park(id, {
              path,
              value,
              gone,
              v: own,
              ch: channel,
              layer: true,
              via: meta.via,
            });
      return null;
    }
    if (this.bases.get(id) === channel) {
      // Based on it here: its creator, or whoever saves it, is ahead of us.
      return this.fields(id, writes, v, meta);
    }
    const paths = this.writeLayer(id, channel, writes, v, meta.via, meta.asIs);
    return paths.length ? this.layerChange(id, paths, meta, v) : null;
  }

  private layerChange(
    id: string,
    paths: string[],
    meta: ApplyMeta,
    v?: HLC
  ): AppliedChange<T> {
    return {
      op: 'layer',
      id,
      path: paths.length === 1 ? paths[0] : '',
      paths,
      doc: this.get(id),
      v,
      ...this.about(meta),
    };
  }

  /** The paths of `writes` that won. */
  private writeLayer(
    id: string,
    channel: string,
    writes: readonly LayerWrite[],
    stamp: HLC,
    via: string | undefined,
    asIs?: boolean
  ): string[] {
    const props = this.order.props(channel)!;
    let all = this.layers.get(id);
    let l = all?.get(channel);
    const removed = this.removals.get(id);
    const out: string[] = [];
    for (const { path, value, gone, v = stamp } of writes) {
      if (path === 'id' || path.startsWith('id.')) continue;
      if (!asIs && removed && compareHLC(v, removed) <= 0) continue;
      const base = !asIs && props.clearedByBase && this.effectiveStamp(id, path);
      if (base && compareHLC(v, base) <= 0) continue;
      if (
        l &&
        [...l].some(([p, e]) => pathAtOrAbove(p, path) && compareHLC(v, e.v) <= 0)
      )
        continue;
      if (!l) {
        if (!all) this.layers.set(id, (all = new Map()));
        all.set(channel, (l = new Map()));
      }
      for (const [p, e] of l)
        if (pathAtOrAbove(path, p) && compareHLC(e.v, v) <= 0) l.delete(p);
      const e: LayerValue = { v, at: this.now() };
      if (gone) e.gone = true;
      else e.value = value;
      if (via !== undefined && v.n !== this.self) e.via = via;
      l.set(path, e);
      out.push(path);
    }
    if (out.length) this.touch(id);
    return out;
  }

  /** What `id` has on channels it isn't based on. */
  layersOf(id: string): ReadonlyMap<string, ReadonlyMap<string, LayerValue>> {
    return this.layers.get(id) ?? NO_LAYERS;
  }

  /** Every document that isn't persisted. */
  unsaved(): string[] {
    return [...this.creators.keys()];
  }

  /** Every document with layers. */
  layered(): string[] {
    return [...this.layers.keys()];
  }

  /** Forget the layer values that wait for a removed document and that `pick`
   *  picks. */
  dropWaiting(
    pick: (id: string, channel: string, via: string | undefined, w: LayerWrite) => boolean
  ): void {
    for (const [id, list] of [...this.parked]) {
      const left = list.filter((p) => !p.layer || !pick(id, p.ch!, p.via, p));
      if (left.length) this.parked.set(id, left);
      else this.parked.delete(id);
    }
  }

  /** `id` was removed at `v`, before it was created as it is now. Layer
   *  values from before go; returns a change per channel (see dropLayers). */
  removedBefore(
    id: string,
    v: HLC,
    meta: Omit<ApplyMeta, 'channel'>
  ): AppliedChange<T>[] {
    if (!this.docs.has(id)) return [];
    this.wasRemoved(id, v);
    return this.dropLayers(id, (_ch, e) => compareHLC(e.v, v) <= 0, meta);
  }

  private wasRemoved(id: string, v: HLC | undefined): void {
    const last = this.removals.get(id);
    if (v && (!last || compareHLC(v, last) > 0)) this.removals.set(id, v);
  }

  /** Take out the layer values of `id` that `pick` picks, without a trace.
   *  Returns a change per channel. */
  dropLayers(
    id: string,
    pick: (channel: string, e: LayerValue, path: string) => boolean,
    meta: Omit<ApplyMeta, 'channel'>
  ): AppliedChange<T>[] {
    const all = this.layers.get(id);
    if (!all) return [];
    const gone: [string, string[]][] = [];
    for (const [ch, l] of all) {
      const paths: string[] = [];
      for (const [p, e] of l)
        if (pick(ch, e, p)) {
          l.delete(p);
          if (!e.gone) paths.push(p);
        }
      if (!l.size) all.delete(ch);
      if (paths.length) gone.push([ch, paths]);
    }
    if (!all.size) this.layers.delete(id);
    this.touch(id);
    return gone.map(([channel, paths]) =>
      this.layerChange(id, paths, { ...meta, channel })
    );
  }

  /** This peer still holds what it wrote to `id` on `channel`: stamp it anew
   *  (see ChannelProps.timeoutMs). Returns what to send. */
  renewLayer(id: string, channel: string, v: HLC): LayerWrite[] {
    const out: LayerWrite[] = [];
    for (const [path, e] of this.layers.get(id)?.get(channel) ?? []) {
      if (e.via !== undefined || e.gone) continue;
      e.v = v;
      e.at = this.now();
      out.push({ path, value: e.value });
    }
    if (out.length) this.touch(id);
    return out;
  }

  /** The same for a document based on such a channel. */
  renewBase(id: string, v: HLC): T | undefined {
    const c = this.creators.get(id);
    if (!c || !this.docs.has(id)) return undefined;
    c.at = this.now();
    this.rootStamps.set(id, v);
    this.pathStamps.delete(id);
    this.touch(id);
    return this.docs.get(id);
  }

  /** What came from `was` comes from `via` now. */
  revia(id: string, was: string, via: string | undefined, by: string): void {
    for (const c of [this.creators.get(id), this.formers.get(id)?.creator])
      if (c?.via === was && c.by === by) c.via = via;
    for (const l of this.layers.get(id)?.values() ?? [])
      for (const e of l.values())
        if (e.via === was && e.v.n === by) {
          if (via === undefined) delete e.via;
          else e.via = via;
        }
  }

  /** The base document was written at `path`: layers it clears go. */
  private baseWritten(id: string, path: string, v: HLC): void {
    const c = this.creators.get(id);
    if (c) c.at = this.now();
    this.clearLayers(id, path, v);
  }

  private clearLayers(id: string, path: string, v: HLC): void {
    const all = this.layers.get(id);
    if (!all) return;
    for (const [ch, l] of all) {
      if (!this.order.props(ch)?.clearedByBase) continue;
      for (const [p, e] of l)
        if (
          (pathAtOrAbove(path, p) || pathAtOrAbove(p, path)) &&
          compareHLC(e.v, v) <= 0
        )
          l.delete(p);
      if (!l.size) all.delete(ch);
    }
    if (!all.size) this.layers.delete(id);
    this.touch(id);
  }

  /** The save of `id` is undone: it is based on `was.base` again, with
   *  `writes` (what the save changed) put back unless written since. What it
   *  got on that channel since is the document's again. */
  unsave(
    id: string,
    was: Unsaved,
    writes: readonly FieldWrite[],
    v: HLC,
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    if (!this.isPersisted(id)) return null;
    for (const w of writes) this.applyLeaf(id, w.path, w.value, v, w.gone);
    const s = this.captureState(id);
    return this.restoreState(
      id,
      {
        ...s,
        base: was.base,
        creator: { ...was.creator, at: this.now() },
        former: undefined,
      },
      meta
    );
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
      removal: this.removals.get(id),
      base: this.bases.get(id),
      creator: this.creators.get(id),
      former: this.formers.get(id),
      layers: copyLayers(this.layers.get(id)),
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
   *  on `newestStamp`); emits a restored change for observers. `exact`: it
   *  was written just now, so the layers it cleared are put back. */
  restoreState(
    id: string,
    s: DocState<T>,
    meta: ApplyMeta,
    exact = false
  ): AppliedChange<T> {
    this.touch(id);
    const had = this.docs.has(id);
    if (s.doc === undefined) {
      this.docs.delete(id);
      this.rootStamps.delete(id);
      this.pathStamps.delete(id);
      this.bases.delete(id);
      this.creators.delete(id);
      this.formers.delete(id);
      this.layers.delete(id);
    } else {
      this.docs.set(id, s.doc);
      if (s.root) this.rootStamps.set(id, s.root);
      else this.rootStamps.delete(id);
      if (s.paths.size) this.pathStamps.set(id, new Map(s.paths));
      else this.pathStamps.delete(id);
      if (s.layers && !this.layers.has(id) && !had)
        this.layers.set(id, copyLayers(s.layers)!);
      const base = s.base ?? this.bases.get(id) ?? meta.channel;
      if (!had && !s.removal) this.removals.delete(id);
      this.wasRemoved(id, s.removal);
      this.noteBase(id, base);
      if (s.former && this.order.persisted(base)) this.formers.set(id, s.former);
      this.bases.set(id, base);
      if (s.creator && !this.order.persisted(base))
        this.creators.set(id, s.creator);
      else if (this.order.persisted(base)) this.creators.delete(id);
      else if (!this.creators.has(id))
        this.creators.set(id, {
          by: meta.by ?? meta.origin,
          via: meta.via,
          at: this.now(),
        });
      // Based on it again: what was a layer meanwhile is the document's.
      const own = this.layers.get(id)?.get(base);
      if (own) {
        this.layers.get(id)!.delete(base);
        for (const [p, e] of own) this.applyLeaf(id, p, e.value, e.v, e.gone);
      }
      if (!had) this.replayLayers(id);
      else if (exact)
        for (const [ch, l] of s.layers ?? [])
          for (const [path, e] of l)
            if (ch !== base) this.replayLayer(id, { path, ch, value: e.value, ...e });
    }
    if (s.doc !== undefined && s.place) this.places.set(id, s.place);
    else this.places.delete(id);
    if (s.tomb) this.tombs.set(id, { ...s.tomb });
    else this.tombs.delete(id);
    this.touch(id);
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

  /** Forget the traces of what was removed longer ago than this: of
   *  documents, of single keys, and of layer values. */
  pruneTombstones(olderThanMs: number): void {
    const cutoff = Date.now() - olderThanMs;
    for (const [id, t] of [...this.tombs])
      if (t.at < cutoff) {
        this.tombs.delete(id);
        this.parked.delete(id);
      }
    for (const [id, v] of [...this.removals])
      if (v.t < cutoff) this.removals.delete(id);
    for (const [id, stamps] of [...this.pathStamps]) {
      const doc = this.docs.get(id);
      for (const [p, v] of [...stamps])
        if (v.t < cutoff && !hasPath(doc, p)) {
          stamps.delete(p);
          this.digests.delete(id);
        }
      if (!stamps.size) this.pathStamps.delete(id);
    }
    for (const [id, all] of [...this.layers]) {
      for (const [ch, l] of [...all]) {
        for (const [p, e] of [...l]) if (e.gone && e.at < cutoff) l.delete(p);
        if (!l.size) all.delete(ch);
      }
      if (!all.size) this.layers.delete(id);
    }
  }

  // --- internals -------------------------------------------------------------------

  /** Take `place` if it is newer than where `id` sits (`v`: its stamp when
   *  it carries none). */
  private applyPlace(id: string, place: Place, v: HLC): boolean {
    const at = place.v ?? v;
    const cur = this.places.get(id)?.v;
    if (cur && compareHLC(at, cur) <= 0) return false;
    this.places.set(id, { parent: place.parent, order: place.order, v: at });
    this.touch(id);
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
    this.touch(id);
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

  private park(id: string, p: ParkedPatch): void {
    let list = this.parked.get(id);
    if (!list) this.parked.set(id, (list = []));
    list.push(p);
    if (list.length > MAX_PARKED_PER_ID) list.shift();
  }

  /** The removal of `id` that layer values waited out was refused. */
  private replayLayers(id: string): void {
    const list = this.parked.get(id);
    if (!list?.some((p) => p.layer)) return;
    this.parked.delete(id);
    for (const p of list)
      if (p.layer) this.replayLayer(id, p);
      else this.park(id, p);
  }

  private replayLayer(id: string, p: ParkedPatch): void {
    const { path, value, gone, v } = p;
    if (p.ch === this.bases.get(id)) this.applyLeaf(id, path, value, v, gone);
    else this.writeLayer(id, p.ch!, [{ path, value, gone }], v, p.via);
  }

  /** Apply what waited for `id`. */
  private replayParked(id: string): void {
    const list = this.parked.get(id);
    if (!list) return;
    this.parked.delete(id);
    const base = this.bases.get(id);
    for (const p of list) {
      if (!this.docs.has(id)) break;
      if (p.layer) {
        this.replayLayer(id, p);
        continue;
      }
      if (p.ch !== undefined && p.ch !== base) {
        // It may still be saved (see offBase); on a channel above, it is a
        // layer's.
        if (this.order.above(base!, p.ch)) this.park(id, p);
        else this.replayLayer(id, p);
        continue;
      }
      if (p.place) this.applyPlace(id, p.place, p.v);
      else this.applyLeaf(id, p.path, p.value, p.v, p.gone);
    }
  }
}

/** See {@link Replica.digest}. */
export interface Digest {
  /** The document on its base channel, and its place. */
  doc: number;
  /** channel → the values on it. */
  layers: ReadonlyMap<string, number>;
}

function stampKey(v: HLC | undefined): string {
  return v ? `${v.t}.${v.c}.${v.n}` : '';
}

/** 52 bits: two of them add up exactly (see `addHash`). (cyrb53) */
function hash52(s: string): number {
  let a = 0xdeadbeef;
  let b = 0x41c6ce57;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    a = Math.imul(a ^ c, 2654435761);
    b = Math.imul(b ^ c, 1597334677);
  }
  a = Math.imul(a ^ (a >>> 16), 2246822507) ^ Math.imul(b ^ (b >>> 13), 3266489909);
  b = Math.imul(b ^ (b >>> 16), 2246822507) ^ Math.imul(a ^ (a >>> 13), 3266489909);
  return 2 ** 32 * (b & 0xfffff) + (a >>> 0);
}

/** Combine hashes, in any order. */
export function addHash(a: number, b: number): number {
  return (a + b) % 2 ** 52;
}

function copyLayers(
  l: ReadonlyMap<string, ReadonlyMap<string, LayerValue>> | undefined
): Map<string, Map<string, LayerValue>> | undefined {
  return l && new Map([...l].map(([ch, m]) => [ch, new Map(m)]));
}

const NO_LAYERS: ReadonlyMap<string, ReadonlyMap<string, LayerValue>> = new Map();

/** A whole document as the writes of a layer: leaf by leaf. */
export function docWrites(doc: unknown): FieldWrite[] {
  return flattenToLeaves(doc)
    .filter(([path, value]) => path !== '' && path !== 'id' && value !== undefined)
    .map(([path, value]) => ({ path, value }));
}

/** `doc` with the values of one layer put on it; with `under` (the base
 *  document, which lies above the layer), only where that has none. */
function overlay<T>(
  doc: T,
  layer: ReadonlyMap<string, LayerValue>,
  under?: unknown
): T {
  let out = doc;
  const depth = (p: string): number => (p === '' ? 0 : rawKeys(p).length);
  const set: string[] = [];
  for (const [p, e] of [...layer].sort((a, b) => depth(a[0]) - depth(b[0]))) {
    if (e.gone) {
      // Cleared from a value this layer has further up.
      if (set.some((s) => pathAtOrAbove(s, p))) out = deletePath(out, p);
      continue;
    }
    if (under !== undefined && hasPath(under, p)) continue;
    out = setPath(out, p, e.value);
    set.push(p);
  }
  return out;
}

function metaFields(meta: ApplyMeta): {
  origin: string;
  channel: string;
  hydrate?: boolean;
  restored?: boolean;
} {
  return {
    origin: meta.origin,
    channel: meta.channel,
    hydrate: meta.hydrate,
    restored: meta.restored,
  };
}
