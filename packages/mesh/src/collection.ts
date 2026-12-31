/**
 * Collection — the typed, symmetric data API over one rtype's replica.
 *
 * Public surface: id + tree reads, channel-tagged writes (create / update /
 * set / remove), hydration puts, and observation. All wire concerns (routing,
 * acks, grants) live in the peer; the collection owns the replica, validation,
 * and observer notification.
 *
 * Documents must carry a string `id` field — it is the replica key.
 *
 * A model another one extends has a collection that also shows the documents
 * of the models extending it, each as what it was created as. There is one
 * replica per type: a write through any collection that shows a document goes
 * to the one of its own type, and happens once.
 */
import type { HLC, NodeRef } from './sync.js';
import type { HlcClock } from './clock.js';
import type { ChannelRegistry } from './channels.js';
import { Replica, type AppliedChange, type ApplyMeta } from './replica.js';
import type { DocOp } from './wire.js';
import {
  DEFAULT_CHANNELS,
  modelTypeOf,
  type FieldDecl,
} from './model.js';
import type { Place, TreeApi } from './containment.js';

export type WriteOutcome =
  | { status: 'acked' }
  | { status: 'corrected'; value: unknown }
  | { status: 'rejected'; reason: string; current?: unknown }
  | { status: 'reverted' }
  | { status: 'unguarded' };

export interface WriteHandle {
  ack: Promise<WriteOutcome>;
}

/** How a {@link Collection.request} ended. Delivery is at most once, so a
 *  request that is lost or never answered ends in `timeout`. */
export type RequestOutcome =
  | { status: 'replied'; data: unknown }
  | { status: 'timeout' }
  | { status: 'unreachable' }
  | { status: 'error'; reason: string };

export interface WriteOpts {
  channel?: string;
  /** Set `false` to keep a committed write OFF the authoring peer's undo stack.
   *
   *  Undo logs every committed retained-channel write by default, which is right
   *  for document edits and wrong for actions that merely change what the user
   *  is looking at. Transport controls are the motivating case: pressing Play
   *  would otherwise make the next Ctrl+Z un-pause instead of undoing the last
   *  edit. Such a write still replicates, persists and acks exactly as normal —
   *  the only thing it skips is the undo entry. */
  undo?: boolean;
  /** Deliver to this one participant only (unstamped channels: commands are
   *  addressed, state is shared). Routed toward it and applied only there. */
  to?: string;
}

/** Where a document goes: a parent and one position under it (`at`, `before`
 *  or `after`; more than one is refused). The position is what the home of the
 *  tree goes by, also where it has siblings this peer can't see. */
export interface PlaceOpts {
  /** The parent document. Default for a create: the writing peer's own home
   *  (a tab's own, on a tab), if the type may sit there. */
  parent?: NodeRef;
  /** Before the parent's first child or after its last, whatever their type.
   *  Default: `'end'`. */
  at?: 'start' | 'end';
  /** Right before this sibling. */
  before?: string;
  /** Right after this sibling. */
  after?: string;
}

/** What a validator knows about the write it is checking. */
export interface ValidateContext<T> {
  /** The participant the write originated on (this peer's own id for local
   *  writes). */
  origin: string;
  /** The committed document before this write, if this peer held one (inside
   *  a set: as the set's earlier ops leave it). */
  prev: T | undefined;
  /** The parent the write leaves the document under (`null` for a `home`
   *  document; undefined when this peer doesn't know the document). */
  parent: NodeRef | null | undefined;
  /** Does this peer decide the write (it is, or stands for, the home of the
   *  document's tree; see `MeshPeer.deciderFor`)? Checks that only the home
   *  makes test it; corrections every peer applies (e.g. localizing a path)
   *  don't. */
  decides: boolean;
  /** The store as this write finds it: the committed replica plus, inside a
   *  set, what the set's earlier ops leave behind. A check that looks up
   *  another document (say, the node a behavior belongs to) reads it here. */
  store: StoreView;
  /** Run `fn` after this write commits on this peer (for a set: once all of
   *  it is in); dropped if it is refused. Validate only checks and corrects:
   *  its side effects go here. */
  afterCommit(fn: () => void): void;
}

/** A read-only view of the committed documents (see
 *  {@link ValidateContext.store} and `MeshPeer.store`). Previews are left
 *  out. */
export interface StoreView {
  /** The committed document, or undefined if absent or removed. */
  get<D = Record<string, unknown>>(rtype: string, id: string): D | undefined;
  /** Ids of the documents below `rootId` in the containment tree (the root
   *  excluded), of `rtype` when given. Inside a set: its creates included,
   *  its removes left out. */
  descendants(rootId: string, rtype?: string): string[];
  /** The parent of a committed document; undefined if absent or removed. */
  parentOf(rtype: string, id: string): NodeRef | null | undefined;
}

/** What every peer knows about a document type: declared once, shared by all
 *  peers that open the collection (see {@link MeshPeerConfig.models}). */
export interface ModelDecl<T extends object = Record<string, unknown>> {
  /** The type of the model this one extends (model.ts). */
  base?: string;
  /** No document of this type itself: only a base for others. Creating one
   *  is refused, on every peer. */
  abstract?: boolean;
  /** The types a document of this one may sit under. A document's parent
   *  is mesh-managed: given at `create`, read through `peer.tree`, never an
   *  app field. A create or move under any other type is refused. Default:
   *  `['home']`, the built-in root type of each peer's tree (home.ts). Who
   *  decides a write is the home the document's tree ends at. */
  parents?: readonly string[];
  /** Keep a sibling order (default true): every document gets an order key
   *  among all children of its parent, whatever their type. Always off for a
   *  type with no retained channel (commands, stream frames). */
  ordered?: boolean;
  /** Checks — and may correct — the document a committed write would leave
   *  behind. It always receives the whole composed document, whatever shape
   *  the write had (create, whole document, or one path), on every peer: for
   *  local writes, incoming ops and snapshots alike. Throw to reject. Returning
   *  a different document is a correction; on the peer that decides the write
   *  it is issued to the author and every subscriber as the canonical value.
   *  Previews are not checked. */
  validate?: (doc: unknown, ctx: ValidateContext<T>) => T;
  /** Allowed channels (default ['committed', 'preview']). At most one may be
   *  retained; a collection with none is a pure stream. */
  channels?: string[];
  /** Top-level fields holding a wall-clock timestamp (ms) on the WRITER's
   *  clock. Each peer translates them onto its own clock as an op arrives
   *  (using the measured offset to the peer that sent it), so every peer reads
   *  them against its own `Date.now()`. */
  clockFields?: string[];
  /** This document mounts a subtree of another home: `home` is that home,
   *  `root` the subtree's root. While at least one document of this peer's
   *  own home mounts it, the mesh keeps the matching share (see share.ts)
   *  subscribed; with none left, the subscription ends and its cache goes. */
  mountOf?: (
    doc: T
  ) => { home: string; root: { rtype: string; id: string } } | null;
  /** The declared fields, with their storage kinds (class models; see
   *  model.ts). */
  fields?: readonly FieldDecl[];
  /** The model class (class models). Reads return its instances when
   *  `instances` is on; writes given an instance store its fields. */
  ctor?: new (...args: any[]) => T;
  /** Reads return instances of `ctor` (overrides the peer's `instances`). */
  instances?: boolean;
  /** A load boundary on a peer that loads (see lazy.ts). */
  lazy?: boolean;
  /** What a check of this type reads beyond the document, loaded before it
   *  runs on a peer that loads (lazy.ts). */
  reads?: (doc: T, ctx: ReadsContext<T>) => ReadDecl[];
  /** This type's own loader: `undefined` hands the request to the peer's
   *  loader, `null` means the document does not exist (lazy.ts). */
  load?: (
    req: LoadRequest
  ) => Promise<null | undefined | void> | null | undefined | void;
}

/** A document a check reads beyond the one it checks (lazy-types.md). */
export interface ReadDecl {
  rtype: string;
  id: string;
  scope?: 'node' | 'subtree';
}

/** What `ModelDecl.reads` knows about the write. */
export interface ReadsContext<T> {
  prev?: T;
  op: DocOp;
  /** The parent the write leaves the document under. */
  parent?: NodeRef | null;
}

/** What a loader is asked to bring into memory (lazy-types.md). */
export interface LoadRequest {
  rtype: string;
  id: string;
  scope: 'node' | 'subtree';
}

export type CollectionConfig<T extends object> = ModelDecl<T>;

/** Part of a document, at any depth ({@link Collection.update}). */
export type DocPatch<T> = T extends readonly unknown[]
  ? T
  : T extends object
    ? { [K in keyof T]?: DocPatch<T[K]> }
    : T;

export type Selector = string | { subtree: string } | '**';

/** Local write descriptor handed to the peer for orchestration. */
export interface LocalWrite {
  op: DocOp;
  id: string;
  /** single-path patch target; undefined = merge-patch / whole-doc. */
  path?: string;
  data?: unknown;
  channel: string;
  /** Where to put the document (create, move). */
  at?: PlaceOpts;
  /** The exact place (hydration, undo, and what `at` resolved to). */
  place?: Place;
  /** false = do not log an undo entry for this write (see WriteOpts.undo). */
  undo?: boolean;
  /** restore: the subtree as this peer knew it, parents first. */
  docs?: RemovedDoc[];
  /** Part of a write this peer decides (what a remove takes along, what a
   *  restore brings back): joins its set on any channel; with this stamp,
   *  unless the document's tombstone is newer. */
  partOf?: { v?: HLC };
  /** hydration: apply with this restored stamp; never acked; taps skip it. */
  hydrateV?: HLC;
  /** addressed delivery (see WriteOpts.to). */
  to?: string;
  /** request id (set by the peer for Collection.request). */
  mid?: string;
  /** reply to request `re` (Collection.reply). */
  re?: string;
}

/** A document of a removed subtree, as it was. */
export interface RemovedDoc {
  rtype: string;
  id: string;
  doc: unknown;
  place: Place;
}

/** The slice of the peer a collection needs (implemented by MeshPeer). */
export interface PeerCore {
  readonly id: string;
  readonly clock: HlcClock;
  readonly channels: ChannelRegistry;
  localWrite<T extends object>(col: Collection<T>, w: LocalWrite): WriteHandle;
  request<T extends object>(
    col: Collection<T>,
    w: LocalWrite,
    timeoutMs: number
  ): Promise<RequestOutcome>;
  connected(peerId: string): boolean;
  /** Who decides a committed write to (col, id): 'self' or a peer address. */
  deciderFor(col: Collection<any>, id?: string): string;
  /** Can a write to `decider` leave this peer right now (it is 'self', or
   *  there is a link toward it)? */
  reachable(decider: string): boolean;
  readonly tree: TreeApi;
  /** Is this peer the home of document (rtype, id) — its tree ends at this
   *  peer's home, or at no home this peer can find? */
  isOwnHome(rtype: string, id: string): boolean;
  /** A stamped change to (rtype, id) was applied here (see
   *  `MeshPeer` OutSub.touched). */
  noteTouched(rtype: string, id: string): void;
  indexUpsert(rtype: string, id: string, place: Place): void;
  /** Before document (rtype, id) goes to `place`: when that changes its
   *  parent here, what to call once it is there. */
  beginMove(
    rtype: string,
    id: string,
    place: Place
  ): ((change: AppliedChange<any>) => void) | undefined;
  placeUnstored(rtype: string, id: string, place: Place): boolean;
  /** The type whose document already uses `id`, if it isn't `rtype`. */
  idClash(rtype: string, id: string): string | undefined;
  /** Take `id` out of the containment index — with `rtype`, only if the
   *  entry is of that type (an id another type's document holds stays). */
  indexRemove(id: string, rtype?: string): void;
  /** A document was removed; `chain` is its id + ancestors as they were, so a
   *  tombstone can still be scope-checked once its containment entry is gone. */
  noteRemoved(id: string, chain: string[]): void;
  removedChainOf(id: string): readonly string[];
  /** Document (rtype, id) of a collection with `mountOf` now holds `doc`
   *  (undefined: removed or forgotten). */
  noteMount(rtype: string, id: string, doc: unknown): void;
  /** Run an observer notification now, or — while a tx is being applied —
   *  once the whole tx is in, so observers never see half of it. */
  notifyLater(fn: () => void): void;
  /** Lazy loading (lazy.ts): a read found (rtype, id) or missed it. */
  lazyRead?(rtype: string, id: string, hit: boolean): void;
  /** Lazy loading: something listed below `id`. */
  lazyList?(id: string): void;
  /** Lazy loading: is it open whether there is a document `id` of this type
   *  in our tree (not in memory, not known to be absent)? */
  lazyUnknown?(rtype: string, id: string): boolean;
  /** Lazy loading: load the document `id`, which is of one of `rtypes`. */
  lazyFind?(rtypes: string[], id: string): Promise<void>;
  /** Is a set of writes open (`batch`)? */
  readonly inSet?: boolean;
  lazyIsLoading?(id: string): boolean;
  lazyIsComplete?(id: string): boolean;
}

interface Observer<T> {
  sel: Selector;
  cb: (change: AppliedChange<T>) => void;
}

export class Collection<T extends object> {
  /** @internal The documents of this type itself. */
  readonly replica: Replica<T>;
  /** @internal */
  readonly retainedChannel: string | undefined;
  /** @internal */
  readonly allowedChannels: readonly string[];
  private readonly observers: Observer<T>[] = [];
  private readonly taps: ((change: AppliedChange<T>) => void)[] = [];
  /** Instance per composed document. The replica keeps a composed document
   *  until it changes, so an instance is the same object until then. */
  private readonly instances = new WeakMap<object, T>();
  private readonly asInstances: boolean;
  /** The collections whose documents this one shows: itself, and those of
   *  the models that extend its own. */
  private readonly members: Collection<any>[] = [this];
  /** Those that show this one's documents too. */
  private readonly bases: Collection<any>[] = [];

  constructor(
    private readonly peer: PeerCore,
    readonly rtype: string,
    readonly cfg: CollectionConfig<T>
  ) {
    this.replica = new Replica<T>(rtype);
    this.allowedChannels = cfg.channels ?? DEFAULT_CHANNELS;
    this.retainedChannel = peer.channels.retainedOf(this.allowedChannels);
    this.asInstances = !!cfg.instances && !!cfg.ctor;
  }

  /** @internal This one's model extends `base`'s. */
  extend(base: Collection<any>): void {
    this.bases.push(base);
    base.members.push(this);
  }

  /** The collection of the type document `id` is, among those shown here;
   *  undefined when none has (or had) it. */
  private holder(id: string): Collection<any> | undefined {
    if (this.members.length === 1) return this;
    return (
      this.members.find((m) => m.replica.has(id)) ??
      this.members.find((m) => m.replica.isTombstoned(id))
    );
  }

  /** The types shown here. */
  private rtypes(): string[] {
    return this.members.map((m) => m.rtype);
  }

  /** Issue a write to `id` in the collection of its own type. What is not in
   *  memory is loaded first, to know which that is; in a set of writes, which
   *  can't wait, it is refused like any write to what is not loaded. */
  private on(
    id: string,
    write: (col: Collection<any>) => WriteHandle
  ): WriteHandle {
    const held = this.holder(id);
    if (held) return write(held);
    const open = this.members.filter((m) => this.peer.lazyUnknown?.(m.rtype, id));
    if (!open.length) return write(this);
    if (this.peer.inSet) return write(open[0]);
    return {
      ack: this.peer.lazyFind!(this.rtypes(), id).then(
        () => write(this.holder(id) ?? this).ack,
        () => write(open[0]).ack
      ),
    };
  }

  /** Where a new document goes: an instance of a model class is of that
   *  model's type, anything else of this collection's. */
  private memberFor(doc: unknown): Collection<any> {
    const rtype = modelTypeOf(doc);
    if (rtype === undefined) return this;
    const m = this.members.find((x) => x.rtype === rtype);
    if (!m) throw new Error(`${this.rtype}: a '${rtype}' does not go here`);
    return m;
  }

  // --- reads -----------------------------------------------------------------

  /** The document, if it is in memory. On a peer that loads (lazy.ts), a
   *  miss starts loading it, and observers of `id` hear when it arrives;
   *  `isLoading(id)` tells "loading" from "absent", `load(id)` waits. */
  get(id: string): T | undefined {
    const m = this.holder(id);
    if (!m) {
      if (this.members.some((x) => this.peer.lazyUnknown?.(x.rtype, id)))
        this.peer.lazyFind!(this.rtypes(), id).catch(() => {});
      return undefined;
    }
    const doc = m.replica.get(id);
    this.peer.lazyRead?.(m.rtype, id, doc !== undefined);
    return m.out(doc);
  }

  /** Load the document if needed, then read it. */
  async load(id: string): Promise<T | undefined> {
    await this.peer.lazyFind?.(this.rtypes(), id);
    return this.get(id);
  }

  /** Is the document being loaded (lazy.ts)? */
  isLoading(id: string): boolean {
    return this.peer.lazyIsLoading?.(id) ?? false;
  }

  /** Is everything below `id` in memory (lazy.ts)? Always true on a peer
   *  that doesn't load. */
  isComplete(id: string): boolean {
    return this.peer.lazyIsComplete?.(id) ?? true;
  }

  all(): T[] {
    return this.members.flatMap((m) =>
      m.replica.ids().map((id) => m.out(m.replica.get(id)) as T)
    );
  }

  /** Direct children of `id` in this collection, in sibling order. */
  children(id: string): T[] {
    this.peer.lazyList?.(id);
    return this.docsOf(this.peer.tree.children(id));
  }

  /** Docs of THIS collection within the (cross-type) subtree under `rootId`,
   *  including the root itself when it belongs to this collection. */
  subtree(rootId: string): T[] {
    this.peer.lazyList?.(rootId);
    return this.docsOf(this.peer.tree.subtree(rootId));
  }

  /** The documents of `refs` that belong to this collection. */
  private docsOf(refs: NodeRef[]): T[] {
    return refs.flatMap((r) => {
      const m = this.members.find((x) => x.rtype === r.rtype);
      const doc = m?.out(m.replica.get(r.id)) as T | undefined;
      return doc === undefined ? [] : [doc];
    });
  }

  /** What a read hands out: the document, or with instances on, the
   *  instance of the model class made from it. */
  private out(doc: T | undefined): T | undefined {
    if (!this.asInstances || doc === undefined || doc === null) return doc;
    let inst = this.instances.get(doc);
    if (!inst) {
      inst = Object.assign(Object.create(this.cfg.ctor!.prototype), doc) as T;
      this.instances.set(doc, inst);
    }
    return inst;
  }

  /** What a write stores: an instance of the model class becomes a plain
   *  object of its declared fields (all own fields when none are declared).
   *  Anything else passes through. */
  private plain(value: unknown): unknown {
    const ctor = this.cfg.ctor;
    if (!ctor || (!(value instanceof ctor) && modelTypeOf(value) === undefined))
      return value;
    const src = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    const names = this.cfg.fields?.length
      ? this.cfg.fields.map((f) => f.name)
      : Object.keys(src);
    for (const n of names) if (src[n] !== undefined) out[n] = src[n];
    return out;
  }

  // --- writes ----------------------------------------------------------------

  /** Put `doc` into the tree: under `opts.parent` (default: the home), at
   *  the given position (default: last). Creating an id that exists replaces
   *  the document, and moves it only if `opts` says where to. It is of this
   *  collection's own type; an instance of a model that extends it is of
   *  that one's. */
  create(doc: T, opts?: WriteOpts & PlaceOpts): WriteHandle {
    const m = this.memberFor(doc);
    return this.peer.localWrite(m, {
      op: 'upsert',
      id: this.idOf(doc),
      data: m.plain(doc),
      at: placeOpts(opts),
      channel: m.writeChannel(opts),
      undo: opts?.undo,
      to: opts?.to,
    });
  }

  /** Merge-patch: leaves of `partial` are applied under one stamp. */
  update(id: string, partial: DocPatch<T>, opts?: WriteOpts): WriteHandle {
    return this.on(id, (m) =>
      this.peer.localWrite(m, {
        op: 'patch',
        id,
        data: m.plain(partial),
        channel: m.writeChannel(opts),
        undo: opts?.undo,
        to: opts?.to,
      })
    );
  }

  /** Dotted-path write. `path === ''` replaces the whole doc. */
  set(id: string, path: string, value: unknown, opts?: WriteOpts): WriteHandle {
    return this.on(id, (m) =>
      this.peer.localWrite(m, {
        op: path === '' ? 'upsert' : 'patch',
        id,
        path: path === '' ? undefined : path,
        data: path === '' ? m.plain(value) : value,
        channel: m.writeChannel(opts),
        undo: opts?.undo,
        to: opts?.to,
      })
    );
  }

  /** Put `id` somewhere else, with everything below it: under `to.parent`,
   *  next to a sibling (whose parent it then gets), or, with neither, among
   *  its own siblings: last, or as `to.at` says. A write like any other: the home of the
   *  document's tree decides it, `validate` sees the new parent
   *  (`ctx.parent`), and it can be undone. It stays in its home's tree
   *  (`cross-home` otherwise). Fields written meanwhile are untouched. */
  move(id: string, to: PlaceOpts, opts?: { undo?: boolean }): WriteHandle {
    return this.on(id, (m) =>
      this.peer.localWrite(m, {
        op: 'move',
        id,
        at: {
          parent: to.parent,
          at: to.at,
          before: to.before,
          after: to.after,
        },
        channel: m.requireRetained('move'),
        undo: opts?.undo,
      })
    );
  }

  /** Send `data` to one participant on an unstamped channel (default
   *  `control`) and await its answer. The receiver sees the op with
   *  `change.request` set and answers with {@link reply}. */
  request(
    id: string,
    data: unknown,
    opts: { to: string; channel?: string; timeoutMs?: number; parent?: NodeRef }
  ): Promise<RequestOutcome> {
    const channel = opts.channel ?? 'control';
    this.requireUnstamped(channel, 'request');
    return this.peer.request(
      this,
      { op: 'upsert', id, data, channel, to: opts.to, at: placeOpts(opts) },
      opts.timeoutMs ?? 5000
    );
  }

  /** Answer a request (a change carrying `request`) with `data`. */
  reply(change: AppliedChange<T>, data: unknown): void {
    if (!change.request)
      throw new Error(`${this.rtype}: change is not a request`);
    const m = this.members.find((x) => x.rtype === change.rtype) ?? this;
    this.peer.localWrite(m, {
      op: 'upsert',
      id: change.id,
      data,
      channel: change.channel,
      to: change.request.from,
      re: change.request.mid,
    });
  }

  /** Remove `id` and everything below it, of whatever type and channel, on
   *  every peer. One write, one undo step, decided by the home of the tree,
   *  which also takes what this peer can't see; only `delete` on `id` itself
   *  is needed. Undo brings the persisted documents back from the home;
   *  runtime ones stay gone until their writer sets them again. */
  remove(id: string, opts?: WriteOpts): WriteHandle {
    return this.on(id, (m) =>
      this.peer.localWrite(m, {
        op: 'remove',
        id,
        channel: m.writeChannel(opts),
        undo: opts?.undo,
        to: opts?.to,
      })
    );
  }

  /** Hydrate one doc with its restored stamp (durable peers, boot).
   *  `place`: where it sat, as `AppliedChange.place` reported it; without
   *  it the document goes under this peer's home.
   *  `paths`: the per-field stamps it had (`Replica.pathStampsOf`), for a
   *  host that stored them (a persisted cache); without them every field
   *  carries the root stamp. */
  put(
    doc: T,
    opts: { v: HLC; paths?: Record<string, HLC>; place?: Place }
  ): void {
    const id = this.idOf(doc);
    const m = this.memberFor(doc);
    this.peer.localWrite(m, {
      op: 'upsert',
      id,
      data: m.plain(doc),
      channel: m.requireRetained('put'),
      hydrateV: opts.v,
      place: opts.place,
    });
    if (opts.paths) m.replica.restorePathStamps(id, opts.v, opts.paths);
  }

  /** Hydrate one tombstone with its restored stamp. `ancestors` (nearest
   *  first, as persisted from the remove's `AppliedChange.ancestors`) restores
   *  where the entity sat, so subtree-scoped grants can still be checked. */
  putTombstone(id: string, v: HLC, ancestors?: string[]): void {
    this.peer.localWrite(this, {
      op: 'remove',
      id,
      channel: this.requireRetained('putTombstone'),
      hydrateV: v,
    });
    if (ancestors?.length) this.peer.noteRemoved(id, [id, ...ancestors]);
  }

  /** Forget a deletion marker (LOCAL only — nothing fans out, no tap runs).
   *  The counterpart of putTombstone, for a host that drops a stored
   *  tombstone itself (e.g. on a `tombstoneCleared` change). Returns whether
   *  one existed. */
  clearTombstone(id: string): boolean {
    return this.replica.clearTombstone(id);
  }

  // --- observation -------------------------------------------------------------

  observe(sel: Selector, cb: (change: AppliedChange<T>) => void): () => void {
    const o: Observer<T> = { sel, cb };
    this.observers.push(o);
    return () => {
      const i = this.observers.indexOf(o);
      if (i >= 0) this.observers.splice(i, 1);
    };
  }

  /** Retained-channel applies that represent NEW committed state — the
   *  persistence tap. Skips hydration puts (data came FROM the store) and
   *  local reverts. Runs for local AND remote origins: on the peer that
   *  decides a write, a local (e.g. REST-initiated) write persists exactly
   *  like a remote one. There, a throw refuses the whole set the write
   *  belongs to (MeshPeerConfig.commitSet rolls the host's store back); on
   *  any other peer it is logged.
   *
   *  Besides writes, a tap sees what this peer stops holding:
   *  - `op: 'remove', dropped: true` — a document forgotten locally (no
   *    stamp, no tombstone; see `AppliedChange.dropped`), children before
   *    their parents. Delete the stored copy and store no tombstone.
   *  - `op: 'remove', tombstoneCleared: true` — only a tombstone was
   *    forgotten (no document was held). Delete the stored tombstone.
   *  - `op: 'remove', cached: true` — a real removal of a document of
   *    another home: store no tombstone for it.
   *
   *  Like observers, a base model's taps get the documents of the models
   *  that extend it too (`AppliedChange.rtype` tells them apart). */
  onCommitted(cb: (change: AppliedChange<T>) => void): () => void {
    this.taps.push(cb);
    return () => {
      const i = this.taps.indexOf(cb);
      if (i >= 0) this.taps.splice(i, 1);
    };
  }

  /** Can a committed write be decided right now: does this peer decide it,
   *  or is there a link toward the peer that does? */
  canWrite(id?: string): boolean {
    const m = (id !== undefined && this.holder(id)) || this;
    return this.peer.reachable(this.peer.deciderFor(m, id));
  }

  // --- internal (peer-facing) ---------------------------------------------------

  /** @internal Apply one op to the replica; updates containment; notifies
   *  observers (NOT taps — the peer runs those to control ack ordering). */
  applyOp(
    op: DocOp,
    id: string,
    path: string | undefined,
    data: unknown,
    v: HLC | undefined,
    meta: ApplyMeta,
    place?: Place
  ): AppliedChange<T> | null {
    if (v === undefined) {
      // An unstored document (a command, a stream frame) is placed by the
      // parent its op names, so subtree subscriptions and grants match it. A
      // preview over a stored document keeps the stored document's place. In
      // a collection with no retained channel the peer takes the entry out
      // again once the op has been routed.
      if (place && !this.replica.has(id))
        this.peer.placeUnstored(this.rtype, id, place);
      const change = this.replica.ephemeral(id, path ?? '', data, meta);
      // A collection with no retained channel carries commands or stream
      // frames: delivered to observers, never kept. An overlay only means
      // something over a retained document it previews.
      if (!this.retainedChannel) this.replica.dropOverlays(id);
      this.notify(change);
      return change;
    }
    let change: AppliedChange<T> | null;
    let preChain: string[] | undefined;
    const had = this.replica.has(id);
    let moved: ReturnType<PeerCore['beginMove']>;
    if (place && op !== 'remove' && had) {
      moved = this.peer.beginMove(this.rtype, id, place);
      if (moved) preChain = this.ancestorChain(id);
    }
    if (op === 'remove') {
      preChain = this.ancestorChain(id);
      // Whose it is, asked while its place is still known.
      const cached = !this.peer.isOwnHome(this.rtype, id);
      change = this.replica.remove(id, v, meta);
      if (change) {
        change.ancestors = preChain.slice(1);
        if (cached) change.cached = true;
        this.peer.noteRemoved(id, preChain);
        this.peer.indexRemove(id, this.rtype);
      }
    } else if (op === 'upsert') {
      // The last guard: writers are told why before it gets here.
      if (this.peer.idClash(this.rtype, id) !== undefined) return null;
      change = this.replica.upsert(id, data as T, v, meta, place);
    } else if (op === 'move') {
      change = place ? this.replica.move(id, place, v, meta) : null;
    } else if (op === 'fields') {
      change = Array.isArray(data)
        ? this.replica.fields(id, data, v, meta)
        : null;
    } else {
      change =
        path !== undefined && path !== ''
          ? this.replica.patch(id, path, data, v, meta)
          : this.replica.mergePatch(id, data, v, meta);
    }
    if (!change) return null;
    // A field write leaves the document where it is.
    if ((op === 'upsert' || op === 'move') && change.place)
      this.peer.indexUpsert(this.rtype, id, change.place);
    if (this.cfg.mountOf)
      this.peer.noteMount(this.rtype, id, this.replica.raw(id));
    this.peer.noteTouched(this.rtype, id);
    const applied = change;
    // A newer stamp on a document already gone is no news to observers.
    if (op !== 'remove' || had)
      this.peer.notifyLater(() => this.notify(applied, preChain));
    moved?.(applied);
    return change;
  }

  /** @internal Forget `id` locally, without a tombstone (see
   *  `Replica.forget`): the document (if held) and its tombstone go.
   *  Observers see a `remove` with `dropped: true`; the persistence taps see
   *  it too, or a `tombstoneCleared` change when only a tombstone was here.
   *  A tap that throws is logged. The peer relays nothing from here. */
  forgetLocal(id: string, meta: ApplyMeta): AppliedChange<T> | null {
    const preChain = this.ancestorChain(id);
    const hadTomb = this.replica.isTombstoned(id);
    // Marked while its place is still known.
    if (hadTomb || this.replica.has(id)) this.peer.noteTouched(this.rtype, id);
    const change = this.replica.forget(id, meta);
    if (!change) {
      if (hadTomb)
        this.safeTaps({
          op: 'remove',
          rtype: this.rtype,
          id,
          origin: meta.origin,
          channel: meta.channel,
          tombstoneCleared: true,
        });
      return null;
    }
    change.ancestors = preChain.slice(1);
    this.peer.indexRemove(id, this.rtype);
    if (this.cfg.mountOf) this.peer.noteMount(this.rtype, id, undefined);
    this.peer.notifyLater(() => this.notify(change, preChain));
    this.safeTaps(change);
    return change;
  }

  private safeTaps(change: AppliedChange<T>): void {
    try {
      this.runTaps(change);
    } catch (e) {
      console.error(
        `[mesh] tap failed forgetting ${this.rtype}:${change.id}:`,
        e
      );
    }
  }

  /** @internal Run persistence taps; a throw propagates to the caller (the
   *  peer turns it into a nack + rollback for guarded writes). */
  runTaps(change: AppliedChange<T>): void {
    if (
      change.channel !== this.retainedChannel ||
      change.op === 'ephemeral' ||
      change.hydrate ||
      change.restored
    )
      return;
    // What is stored: never a preview shown over it.
    if (change.doc !== undefined)
      change = { ...change, doc: this.replica.raw(change.id) };
    for (const col of [this, ...this.bases])
      for (const tap of col.taps) tap(change);
  }

  /** @internal Validate the composed document a write would leave behind;
   *  returns it, possibly corrected. Throws to reject. */
  validateDoc(
    doc: unknown,
    origin: string,
    prev: T | undefined,
    extras: Pick<
      ValidateContext<T>,
      'parent' | 'decides' | 'store' | 'afterCommit'
    >
  ): T {
    return this.cfg.validate
      ? this.cfg.validate(doc, { origin, prev, ...extras })
      : (doc as T);
  }

  /** @internal Does a local observer watch one of `ids`, or a subtree
   *  rooted at one of them or at one of `above` (their ancestors)? A '**'
   *  observer watches everything and holds nothing (lazy.ts). */
  observesAny(ids: ReadonlySet<string>, above: ReadonlySet<string>): boolean {
    return this.observers.some((o) =>
      typeof o.sel === 'string'
        ? o.sel !== '**' && ids.has(o.sel)
        : ids.has(o.sel.subtree) || above.has(o.sel.subtree)
    );
  }

  /** @internal An ancestor of `id` moved: tell the observers of the subtrees
   *  it left or entered with it (`above`: the ancestors it lost or gained). */
  notifyCarried(
    id: string,
    above: ReadonlySet<string>,
    by: AppliedChange<any>
  ): void {
    const obs = [this, ...this.bases].flatMap((c) =>
      c.observers.filter(
        (o: Observer<any>) =>
          typeof o.sel === 'object' && above.has(o.sel.subtree)
      )
    );
    if (!obs.length) return;
    const change: AppliedChange<T> = {
      op: 'move',
      rtype: this.rtype,
      id,
      doc: this.out(this.replica.get(id)),
      place: this.replica.placeOf(id),
      v: by.v,
      origin: by.origin,
      channel: by.channel,
      restored: by.restored,
    };
    for (const o of obs) o.cb(change);
  }

  /** @internal Notify observers of a (possibly restored) change. `preChain`:
   *  `id` and its ancestors before the change, when it changed them. */
  notify(change: AppliedChange<T>, preChain?: string[]): void {
    if (this.asInstances && change.doc !== undefined)
      change = { ...change, doc: this.out(change.doc) };
    for (const col of [this, ...this.bases]) col.tell(change, preChain);
  }

  private tell(change: AppliedChange<T>, preChain?: string[]): void {
    for (const o of [...this.observers]) {
      if (o.sel === '**') o.cb(change);
      else if (typeof o.sel === 'string') {
        if (o.sel === change.id) o.cb(change);
      } else {
        const root = o.sel.subtree;
        const inSubtree =
          preChain?.includes(root) ||
          (!(preChain && change.op === 'remove') &&
            (change.id === root ||
              this.peer.tree.isDescendant(change.id, root)));
        if (inSubtree) o.cb(change);
      }
    }
  }

  /** @internal `id` + its ancestor chain (for routing/observers of removes,
   *  captured before the containment entry disappears). */
  ancestorChain(id: string): string[] {
    const chain = [id];
    const seen = new Set<string>([id]);
    let cur = this.peer.tree.parentOf(id)?.id;
    while (cur && !seen.has(cur)) {
      chain.push(cur);
      seen.add(cur);
      const up = this.peer.tree.parentOf(cur);
      if (up) {
        cur = up.id;
        continue;
      }
      // An ancestor removed a moment ago (in the same set) has
      // left the index; its recorded chain carries the rest of the way up.
      for (const a of this.peer.removedChainOf(cur).slice(1)) {
        if (seen.has(a)) break;
        chain.push(a);
        seen.add(a);
      }
      break;
    }
    return chain;
  }

  private idOf(doc: T): string {
    const id = (doc as { id?: unknown }).id;
    if (typeof id !== 'string')
      throw new Error(`${this.rtype}: documents must carry a string 'id'`);
    return id;
  }

  private writeChannel(opts?: WriteOpts): string {
    const ch = opts?.channel ?? this.retainedChannel;
    if (!ch)
      throw new Error(
        `${this.rtype}: no retained channel — pass an explicit { channel }`
      );
    if (!this.allowedChannels.includes(ch))
      throw new Error(`${this.rtype}: channel '${ch}' not allowed`);
    if (opts?.to !== undefined) this.requireUnstamped(ch, 'an addressed write');
    return ch;
  }

  /** Addressing belongs to commands: shared state is never per-recipient. */
  private requireUnstamped(ch: string, what: string): void {
    if (!this.allowedChannels.includes(ch))
      throw new Error(`${this.rtype}: channel '${ch}' not allowed`);
    if (this.peer.channels.get(ch)?.stamped)
      throw new Error(
        `${this.rtype}: ${what} needs an unstamped channel; '${ch}' carries state`
      );
  }

  private requireRetained(what: string): string {
    if (!this.retainedChannel)
      throw new Error(`${this.rtype}: ${what} requires a retained channel`);
    return this.retainedChannel;
  }
}

/** The placement part of a write's options, if it has one. */
function placeOpts(o?: PlaceOpts): PlaceOpts | undefined {
  const { parent, at, before, after } = o ?? {};
  if (!parent && !at && before === undefined && after === undefined)
    return undefined;
  return { parent, at, before, after };
}
