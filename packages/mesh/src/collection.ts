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
import {
  channelName,
  DEFAULT_CHANNELS,
  LayerOrder,
  type ChannelDef,
  type ChannelRegistry,
  type ChannelRef,
} from './channels.js';
import { getPath, REMOVE, setPath, toWrites, type Remove } from './paths.js';
import {
  Replica,
  type AppliedChange,
  type ApplyMeta,
  type LayerEntry,
  type LayerWrite,
} from './replica.js';
import type { DocOp } from './wire.js';
import { GRANT_RTYPE } from './grant.js';
import { handOut, withoutParents, withParent } from './parentSlot.js';
import { modelTypeOf, type FieldDecl } from './model.js';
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

export interface WriteOpts {
  /** The channel to write on (channels.ts). Default: the one the document is
   *  based on; for a new document, the lowest its type lists. */
  channel?: string | ChannelDef;
  /** Set `false` to keep a committed write OFF the authoring peer's undo stack.
   *
   *  Undo logs every write to a saved document by default, which is right
   *  for document edits and wrong for actions that merely change what the user
   *  is looking at. Transport controls are the motivating case: pressing Play
   *  would otherwise make the next Ctrl+Z un-pause instead of undoing the last
   *  edit. Such a write still replicates, persists and acks exactly as normal —
   *  the only thing it skips is the undo entry. */
  undo?: boolean;
  /** The caller looks at `ack` itself: `MeshPeer.onOutcome` isn't told how this
   *  write ends, and nothing is logged. */
  quiet?: boolean;
}

/** A write that didn't end as it was made (see `MeshPeer.onOutcome`). */
export type ReportedOutcome = Exclude<
  WriteOutcome,
  { status: 'acked' } | { status: 'unguarded' }
>;

/** Which write an outcome is about. */
export interface WriteInfo {
  rtype: string;
  id: string;
  /** What was written, if it was one field. */
  path?: string;
  /** `restore` and `unsave`: an undone `remove` and `save`. `send`: a message to
   *  a mailbox; `rtype` and `id` are the message's. */
  op: 'upsert' | 'patch' | 'move' | 'remove' | 'restore' | 'unsave' | 'send';
  channel: string;
  /** The mailbox a message was sent to. */
  mailbox?: string;
  /** It was part of an undo or a redo. */
  replay?: 'undo' | 'redo';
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

/** What a read shows. */
export interface ReadOpts {
  /** Leave out the layers above this channel: an editor shows the document
   *  with its previews, say, but without the values a graph or an animation
   *  puts on top. A document without layers up to there is the same object
   *  while only the ones above change. */
  upTo?: string | ChannelDef;
}

/** What a validator knows about the write it is checking. */
export interface ValidateContext<T> {
  /** The participant the write originated on (this peer's own id for local
   *  writes). */
  origin: string;
  /** The channel the write is on. On one above the document's base (a layer)
   *  the check sees the document as it shows with the write, and `prev` as it
   *  did before: refuse here what must never have a passing value. */
  channel: string;
  /** The committed document before this write, if this peer held one (inside
   *  a set: as the set's earlier ops leave it). */
  prev: T | undefined;
  /** The parent the write leaves the document under (`null` for a `home`
   *  document; undefined when this peer doesn't know the document). */
  parent: NodeRef | null | undefined;
  /** Does this peer decide the write (it is, or stands for, the home of the
   *  document's tree; see `MeshPeer.decider`)? Checks that only the home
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
  /** Its instances are messages: sent to a mailbox (mailbox.ts), never documents
   *  in the tree. `parents` says where its mailboxes may sit, `channels` which
   *  they may use (default `['runtime']`). */
  message?: boolean;
  /** The types a document of this one may sit under. A document's parent
   *  is mesh-managed: given at `create`, read through `peer.tree`, never an
   *  app field. A create or move under any other type is refused. Default:
   *  `['home']`, the built-in root type of each peer's tree (home.ts). Who
   *  decides a write is the home the document's tree ends at. */
  parents?: readonly string[];
  /** Keep a sibling order (default true): every document gets an order key
   *  among all children of its parent, whatever their type. Always off for
   *  messages. */
  ordered?: boolean;
  /** Checks — and may correct — the document a committed write would leave
   *  behind. It always receives the whole composed document, whatever shape
   *  the write had (create, whole document, or one path), on every peer: for
   *  local writes, incoming ops and snapshots alike. Throw to reject. Returning
   *  a different document is a correction; on the peer that decides the write
   *  it is issued to the author and every subscriber as the canonical value.
   *  Values on other channels are checked as well, as the document they would
   *  show, unless the channel says `validated: false`. */
  validate?: (doc: unknown, ctx: ValidateContext<T>) => T;
  /** The channels its documents can have values on (channels.ts), bottom to
   *  top (default ['committed', 'preview']). At most one is persisted, and it
   *  is the lowest. */
  channels?: ChannelRef[];
  /** `'document'`: a layer holds a whole document as one value, not field by
   *  field: for frames of a stream, where the last one counts whole. */
  unit?: 'field' | 'document';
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

/** Part of a document, at any depth ({@link Collection.update}); REMOVE in
 *  place of a value removes the key. */
export type DocPatch<T> = T extends readonly unknown[]
  ? T
  : T extends object
    ? { [K in keyof T]?: DocPatch<T[K]> | Remove }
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
  /** See WriteOpts.quiet. */
  quiet?: boolean;
  /** restore: the subtree as this peer knew it, parents first. */
  docs?: RemovedDoc[];
  /** Part of a write this peer decides (what a remove takes along, what a
   *  restore brings back): joins its set on any channel; with this stamp,
   *  unless the document's tombstone is newer. */
  partOf?: { v?: HLC };
  /** hydration: apply with this restored stamp; never acked; taps skip it. */
  hydrateV?: HLC;
  /** Those it had to go behind are in. */
  queued?: boolean;
  /** What it needs to be decided here was loaded. */
  loaded?: boolean;
}

/** A document of a removed subtree, as it was. */
export interface RemovedDoc {
  rtype: string;
  id: string;
  doc: unknown;
  place: Place;
}

/** The slice of the peer a collection needs (`CollectionHost`, peer/host.ts). */
export interface PeerCore {
  readonly id: string;
  readonly clock: HlcClock;
  /** This peer's wall clock. */
  now(): number;
  readonly channels: ChannelRegistry;
  localWrite<T extends object>(col: Collection<T>, w: LocalWrite): WriteHandle;
  /** A write refused before it is one. */
  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle;
  connected(peerId: string): boolean;
  /** Who decides a committed write to (col, id): 'self' or a peer address. */
  deciderFor(col: Collection<any>, id?: string): string;
  /** Can a write to `decider` leave this peer right now (it is 'self', or
   *  there is a link toward it)? */
  reachable(decider: string): boolean;
  readonly tree: TreeApi;
  cancelPreview(col: Collection<any>, id: string, path: string): void;
  /** What a persistence tap is told about `change` beside the change. */
  forTaps(change: AppliedChange<any>): Partial<AppliedChange<any>>;
  /** Is this peer the home of document (rtype, id) — its tree ends at this
   *  peer's home, or at no home this peer can find? */
  isOwnHome(rtype: string, id: string): boolean;
  /** A stamped change to (rtype, id) was applied here (see
   *  `MeshPeer` OutSub.touched). */
  noteTouched(rtype: string, id: string): void;
  /** Document `change.id` changed here, and its observers hear of it now. */
  noteChanged(rtype: string, change: AppliedChange<any>): void;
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
   *  (undefined: removed or forgotten); `at`: when it was written. */
  noteMount(rtype: string, id: string, doc: unknown, at?: number): void;
  /** When (rtype, id) started to mount what it mounts, if known. */
  mountedAt(rtype: string, id: string): number | undefined;
  /** Grant document `id` was written or went (see grant.ts). */
  noteGrant(id: string): void;
  /** Run an observer notification now, or — while a tx is being applied —
   *  once the whole tx is in, so observers never see half of it. */
  notifyLater(fn: () => void): void;
  /** Lazy loading (lazy.ts) and units (units.ts): document `id` was read, and
   *  was here. */
  lazyRead?(id: string): void;
  /** Document `id`, of one of `rtypes`, was read (or is observed) and isn't
   *  here. */
  lazyMiss?(rtypes: string[], id: string): void;
  /** An observer watches document `id`, or (`below`) what is below it. */
  lazyWatch?(rtypes: string[], id: string, below: boolean): void;
  /** Something listed the documents of `rtypes` below `id`. */
  lazyList?(rtypes: string[], id: string): void;
  /** Lazy loading: is it open whether there is a document `id` of this type
   *  in our tree (not in memory, not known to be absent)? */
  lazyUnknown?(rtype: string, id: string): boolean;
  /** Lazy loading: load the document `id`, which is of one of `rtypes`. */
  lazyFind?(rtypes: string[], id: string): Promise<void>;
  /** Is a set of writes open (`batch`)? */
  readonly inSet?: boolean;
  lazyIsLoading?(id: string): boolean;
  lazyIsComplete?(rtypes: string[], id: string): boolean;
}

interface Observer<T> {
  sel: Selector;
  cb: (change: AppliedChange<T>) => void;
}

export class Collection<T extends object> {
  /** The documents by channel, under what is shown. For framework and storage
   *  adapters, to read only (`raw`, `has`, `isTombstoned`): a write goes
   *  through the collection. */
  readonly replica: Replica<T>;
  /** @internal The channels its documents can have values on. */
  readonly order: LayerOrder;
  private readonly allowedChannels: readonly string[];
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
    const channels = cfg.channels ?? DEFAULT_CHANNELS;
    this.allowedChannels = channels.map(channelName);
    this.order = new LayerOrder(rtype, channels, peer.channels);
    this.replica = new Replica<T>(
      rtype,
      this.order,
      () => peer.now(),
      peer.id
    );
    this.asInstances = !!cfg.instances && !!cfg.ctor;
  }

  /** @internal Does it hold documents? Those of a message type go to mailboxes
   *  (mailbox.ts) and are none. */
  get stores(): boolean {
    return !this.cfg.message;
  }

  /** The channel document `id` is based on: the one it was created on, or
   *  saved to since. For one that isn't held, the one a new document gets. */
  baseOf(id: string): string {
    const m = this.holder(id) ?? this;
    return m.replica.baseOf(id) ?? m.order.main;
  }

  /** @internal Is `id` held, and saved: based on a persisted channel? */
  isSaved(id: string): boolean {
    return this.replica.isPersisted(id);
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

  /** The document, if it is in memory. A miss of one that is loaded on demand
   *  loads it (lazy.ts) or, on a peer that can't, subscribes its unit
   *  (units.ts); observers of `id` hear when it arrives. `isLoading(id)` tells
   *  "loading" from "absent", `load(id)` waits. `opts.upTo` leaves out the
   *  layers above a channel. */
  get(id: string, opts?: ReadOpts): T | undefined {
    const m = this.holder(id);
    const doc = m?.replica.get(id);
    if (doc === undefined) this.peer.lazyMiss?.(this.rtypes(), id);
    else this.peer.lazyRead?.(id);
    return m?.shown(id, opts);
  }

  /** What each channel has for `path` ('' = the document), topmost first.
   *  `v.n` says who wrote it. */
  layers<V = unknown>(id: string, path = ''): LayerEntry<V>[] {
    const m = this.holder(id);
    const all = (m?.replica.stack(id, path) ?? []) as LayerEntry<V>[];
    if (path !== '') return all;
    // The document itself, among the layers over it.
    const base = m?.replica.baseOf(id);
    return all.map((e) =>
      e.channel === base ? { ...e, value: m!.handed(id, e.value) } : e
    );
  }

  /** The value readers see at `path`: that of the topmost layer that has one,
   *  field by field. */
  effective<V = unknown>(id: string, path: string): V | undefined {
    return getPath(this.get(id), path) as V | undefined;
  }

  /** The saved value at `path`, whatever is shown over it; undefined for a
   *  document that isn't saved. */
  saved<V = unknown>(id: string, path = ''): V | undefined {
    const m = this.holder(id);
    return m?.replica.isPersisted(id)
      ? (getPath(m.stored(id), path) as V | undefined)
      : undefined;
  }

  /** Does a layer above the document itself have a value at `path`? */
  isLive(id: string, path = ''): boolean {
    const m = this.holder(id);
    const base = m?.replica.baseOf(id);
    return (
      base !== undefined &&
      m!.replica.stack(id, path).some((e) => m!.order.above(e.channel, base))
    );
  }

  /** The value at `path` as `resolver` makes it out of the layers (topmost
   *  first), for a field where the topmost value isn't what counts. */
  resolve<R, V = unknown>(
    id: string,
    path: string,
    resolver: (layers: LayerEntry<V>[]) => R
  ): R {
    return resolver(this.layers<V>(id, path));
  }

  /** Load the document if needed, then read it. */
  async load(id: string): Promise<T | undefined> {
    await this.peer.lazyFind?.(this.rtypes(), id);
    return this.get(id);
  }

  /** Is the document being loaded, or asked for with no answer yet? */
  isLoading(id: string): boolean {
    return this.peer.lazyIsLoading?.(id) ?? false;
  }

  /** Is everything below `id` in memory (lazy.ts)? On a peer that doesn't load
   *  it: is it subscribed and here, as far as its unit goes (units.ts)? */
  isComplete(id: string): boolean {
    return this.peer.lazyIsComplete?.(this.rtypes(), id) ?? true;
  }

  all(opts?: ReadOpts): T[] {
    return this.members.flatMap((m) =>
      m.replica.ids().map((id) => m.shown(id, opts) as T)
    );
  }

  /** Direct children of `id` in this collection, in sibling order. */
  children(id: string, opts?: ReadOpts): T[] {
    this.peer.lazyList?.(this.rtypes(), id);
    return this.docsOf(this.peer.tree.children(id), opts);
  }

  /** Docs of THIS collection within the (cross-type) subtree under `rootId`,
   *  including the root itself when it belongs to this collection. */
  subtree(rootId: string, opts?: ReadOpts): T[] {
    this.peer.lazyList?.(this.rtypes(), rootId);
    return this.docsOf(this.peer.tree.subtree(rootId), opts);
  }

  /** The documents of `refs` that belong to this collection. */
  private docsOf(refs: NodeRef[], opts?: ReadOpts): T[] {
    return refs.flatMap((r) => {
      const m = this.members.find((x) => x.rtype === r.rtype);
      const doc = m?.shown(r.id, opts) as T | undefined;
      return doc === undefined ? [] : [doc];
    });
  }

  /** The parent `id` is handed out with: what `peer.tree` says now. */
  private parentNow(id: string, place?: Place): NodeRef | null {
    return (
      this.peer.tree.parentOf(id) ??
      (place ?? this.replica.placeOf(id))?.parent ??
      null
    );
  }

  /** What a read of `id` hands out. */
  private shown(id: string, opts?: ReadOpts): T | undefined {
    const to = opts?.upTo === undefined ? undefined : channelName(opts.upTo);
    if (to !== undefined && !this.order.has(to))
      throw new Error(`${this.rtype}: has no channel '${to}'`);
    return this.out(
      this.handed(
        id,
        to === undefined ? this.replica.get(id) : this.replica.getUpTo(id, to)
      )
    );
  }

  /** @internal `id` as a tap gets it: without its layers, a plain object. */
  stored(id: string): T | undefined {
    return this.handed(id, this.replica.raw(id));
  }

  /** @internal `doc`, a state of document `id`, with its parent on it
   *  (parentSlot.ts). `place`: where it sits, should it not be held here. */
  handed<D>(id: string, doc: D, place?: Place): D {
    if (doc === undefined) return doc;
    return handOut(doc, this.parentNow(id, place));
  }

  /** `doc` (with its parent on it), or with instances on, the instance of
   *  the model class made from it. */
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
   *  that one's.
   *
   *  The channel it is created on is its base (channels.ts). Created on a
   *  higher channel than an existing document's base, it is a layer of that;
   *  on a lower one it becomes the new base: how a document is saved. */
  create(doc: T, opts?: WriteOpts & PlaceOpts): WriteHandle {
    const m = this.memberFor(doc);
    return this.peer.localWrite(m, {
      op: 'upsert',
      id: this.idOf(doc),
      data: m.plain(doc),
      at: placeOpts(opts),
      channel: m.writeChannel(opts),
      undo: opts?.undo,
      quiet: opts?.quiet,
    });
  }

  /** Save a document that isn't: the lowest channel of its type, the
   *  persisted one, becomes its base, with the values the current base has.
   *  What lies above stays. Needs the right to create it. Undone, the
   *  document goes. */
  save(id: string, opts?: Pick<WriteOpts, 'undo' | 'quiet'>): WriteHandle {
    return this.on(id, (m) => {
      const doc = m.replica.raw(id);
      if (doc === undefined)
        return this.peer.refuseWrite(
          m.rtype,
          { op: 'upsert', id, channel: m.order.main!, quiet: opts?.quiet },
          `not-found: ${m.rtype} '${id}'`
        );
      return this.peer.localWrite(m, {
        op: 'upsert',
        id,
        data: doc,
        channel: m.order.main,
        undo: opts?.undo,
        quiet: opts?.quiet,
      });
    });
  }

  /** Merge-patch: leaves of `partial` are applied under one stamp. REMOVE in
   *  place of a value removes the key; `undefined` throws. */
  update(id: string, partial: DocPatch<T>, opts?: WriteOpts): WriteHandle {
    return this.on(id, (m) => {
      const data = m.plain(partial);
      const channel = m.writeChannel(opts, id);
      const writes = m.order.has(channel) ? toWrites('', data) : [];
      const gone = writes.some((w) => w.gone);
      return this.peer.localWrite(m, {
        op: gone ? 'fields' : 'patch',
        id,
        data: gone ? writes : data,
        channel,
        undo: opts?.undo,
        quiet: opts?.quiet,
      });
    });
  }

  /** Dotted-path write (`path(...keys)` for keys with dots in them).
   *  `path === ''` replaces the whole doc. REMOVE as the value removes the
   *  key; `undefined` throws. */
  set(id: string, path: string, value: unknown, opts?: WriteOpts): WriteHandle {
    return this.on(id, (m) => {
      const whole = path === '';
      const channel = m.writeChannel(opts, whole ? undefined : id);
      const [write] =
        whole || !m.order.has(channel) ? [] : toWrites(path, value);
      return this.peer.localWrite(m, {
        op: whole ? 'upsert' : write?.gone ? 'fields' : 'patch',
        id,
        path: whole || write?.gone ? undefined : path,
        data: whole ? m.plain(value) : write?.gone ? [write] : value,
        channel,
        undo: opts?.undo,
        quiet: opts?.quiet,
      });
    });
  }

  /** Remove the key at `path`. On a channel above the document's base: take
   *  the value there away, so what lies below shows again. */
  removeKey(id: string, path: string, opts?: WriteOpts): WriteHandle {
    if (path === '')
      throw new Error(`${this.rtype}: removeKey needs a path; remove(id) removes the document`);
    return this.set(id, path, REMOVE, opts);
  }

  /** End the previews this peer shows on `id` (at and below `path`, if given)
   *  without a commit: what lies below shows again, on every peer. A document
   *  this peer created as a preview goes, unless a path is given. */
  cancelPreview(id: string, path = ''): void {
    const m = this.holder(id);
    if (m) this.peer.cancelPreview(m, id, path);
  }

  /** Put `id` somewhere else, with everything below it: under `to.parent`,
   *  next to a sibling (whose parent it then gets), or, with neither, among
   *  its own siblings: last, or as `to.at` says. A write like any other: the home of the
   *  document's tree decides it, `validate` sees the new parent
   *  (`ctx.parent`), and it can be undone. It stays in its home's tree
   *  (`cross-home` otherwise). Fields written meanwhile are untouched. */
  move(id: string, to: PlaceOpts, opts?: Pick<WriteOpts, 'undo' | 'quiet'>): WriteHandle {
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
        channel: m.baseOf(id),
        undo: opts?.undo,
        quiet: opts?.quiet,
      })
    );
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
        channel: m.removeChannel(opts, id),
        undo: opts?.undo,
        quiet: opts?.quiet,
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
    opts: {
      v: HLC;
      paths?: Record<string, HLC>;
      place?: Place;
      /** Since when it mounts what it mounts (`AppliedChange.mountedAt`). */
      mountedAt?: number;
    }
  ): void {
    const id = this.idOf(doc);
    const m = this.memberFor(doc);
    this.peer.localWrite(m, {
      op: 'upsert',
      id,
      data: m.plain(doc),
      channel: m.order.main,
      hydrateV: opts.v,
      place: opts.place,
    });
    if (opts.paths) m.replica.restorePathStamps(id, opts.v, opts.paths);
    if (opts.mountedAt !== undefined && m.cfg.mountOf)
      this.peer.noteMount(m.rtype, id, m.replica.raw(id), opts.mountedAt);
  }

  /** Hydrate one tombstone with its restored stamp. `ancestors` (nearest
   *  first, as persisted from the remove's `AppliedChange.ancestors`) restores
   *  where the entity sat, so subtree-scoped grants can still be checked. */
  putTombstone(id: string, v: HLC, ancestors?: string[]): void {
    this.peer.localWrite(this, {
      op: 'remove',
      id,
      channel: this.order.main,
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
    this.askWatched(sel);
    return () => {
      const i = this.observers.indexOf(o);
      if (i >= 0) this.observers.splice(i, 1);
    };
  }

  /** Changes to saved documents (based on a persisted channel) that
   *  represent NEW committed state — the persistence tap. Layers and documents
   *  that aren't saved never get here; saving one is an `upsert`. Skips
   *  hydration puts (data came FROM the store) and what a refused set of this
   *  peer's own home leaves (`commitSet` rolls that back). A write to another
   *  home that is taken back is told like any change. Runs for local AND remote origins: on the peer that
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
    v: HLC,
    meta: ApplyMeta,
    place?: Place
  ): AppliedChange<T> | null {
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
    if (this.cfg.mountOf) {
      // A stored document says itself since when (`put`).
      const at = meta.hydrate ? undefined : v.t;
      this.peer.noteMount(this.rtype, id, this.replica.raw(id), at);
      const since = this.peer.mountedAt(this.rtype, id);
      if (since !== undefined) change.mountedAt = since;
    }
    if (this.rtype === GRANT_RTYPE) this.peer.noteGrant(id);
    this.peer.noteTouched(this.rtype, id);
    const applied = change;
    // A newer stamp on a document already gone is no news to observers.
    if (op !== 'remove' || had)
      this.peer.notifyLater(() => this.notify(applied, preChain));
    moved?.(applied);
    return change;
  }

  /** @internal Write (or clear) values on a channel the document isn't based
   *  on; notifies observers. Null when nothing won, or it isn't held. */
  applyLayer(
    id: string,
    channel: string,
    writes: readonly LayerWrite[],
    v: HLC,
    meta: Omit<ApplyMeta, 'channel'>
  ): AppliedChange<T> | null {
    const change = this.replica.layer(id, channel, writes, v, {
      ...meta,
      channel,
    });
    if (change) this.peer.notifyLater(() => this.notify(change));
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
    if (this.rtype === GRANT_RTYPE) this.peer.noteGrant(id);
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
      !this.order.persisted(change.channel) ||
      change.op === 'layer' ||
      change.hydrate ||
      change.restored
    )
      return;
    // What is stored: never a layer shown over it.
    const cols = [this, ...this.bases].filter((c) => c.taps.length);
    if (!cols.length) return;
    change = { ...change, ...this.peer.forTaps(change) };
    if (change.doc !== undefined) {
      const { id } = change;
      change.doc = this.stored(id);
      change.place = this.replica.placeOf(id);
      const paths = this.replica.pathStampsOf(id);
      change.stamps = {
        v: this.replica.rootStamp(id)!,
        ...(paths ? { paths } : {}),
      };
      change.mountedAt = this.cfg.mountOf && this.peer.mountedAt(this.rtype, id);
    }
    for (const col of cols) for (const tap of col.taps) tap(change);
  }

  /** @internal Validate the composed document a write would leave behind;
   *  returns it, possibly corrected. Throws to reject. */
  validateDoc(
    doc: unknown,
    origin: string,
    prev: T | undefined,
    extras: Pick<
      ValidateContext<T>,
      'channel' | 'parent' | 'decides' | 'store' | 'afterCommit'
    > & {
      /** Where `prev` sat, when that isn't where the document sits here (the
       *  earlier ops of a set moved it). */
      prevParent?: NodeRef | null;
    }
  ): T {
    if (!this.cfg.validate) return doc as T;
    const {
      prevParent = prev && this.replica.placeOf(this.idOf(prev))?.parent,
      ...ctx
    } = extras;
    // A copy of its own: a check may correct it in place.
    return withoutParents(
      this.cfg.validate(withParent(doc as T, ctx.parent ?? null), {
        origin,
        prev: handOut(prev, prevParent ?? null),
        ...ctx,
      })
    );
  }

  /** Have what `sel` watches subscribed, if it is to be (units.ts). */
  private askWatched(sel: Selector): void {
    if (typeof sel !== 'string')
      this.peer.lazyWatch?.(this.rtypes(), sel.subtree, true);
    else if (sel !== '**') this.peer.lazyWatch?.(this.rtypes(), sel, false);
  }

  /** @internal The ids observers name; `ask` as when they started. */
  *watched(): Iterable<{ id: string; ask: () => void }> {
    for (const { sel } of this.observers)
      if (sel !== '**')
        yield {
          id: typeof sel === 'string' ? sel : sel.subtree,
          ask: () => this.askWatched(sel),
        };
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
      doc: this.shown(id),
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
    this.peer.noteChanged(this.rtype, change);
    if (change.doc !== undefined)
      change = {
        ...change,
        doc: this.out(this.handed(change.id, change.doc, change.place)),
      };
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

  /** The channel a write goes on; `id`: of a field write, which by default
   *  goes where the document is. */
  private writeChannel(opts?: WriteOpts, id?: string): string {
    const ch =
      opts?.channel !== undefined
        ? channelName(opts.channel)
        : id !== undefined
          ? this.baseOf(id)
          : this.order.main;
    if (!this.allowedChannels.includes(ch))
      throw new Error(`${this.rtype}: channel '${ch}' not allowed`);
    return ch;
  }

  /** A removal takes the document, on whatever channel it is based. */
  private removeChannel(opts: WriteOpts | undefined, id: string): string {
    const ch = this.writeChannel(opts, id);
    if (!this.order.has(ch) || ch === this.baseOf(id)) return ch;
    if (this.replica.has(id))
      throw new Error(
        `${this.rtype}: remove takes the whole document; to clear its '${ch}' layer use removeKey or cancelPreview`
      );
    return this.baseOf(id);
  }

}

/** The placement part of a write's options, if it has one. */
function placeOpts(o?: PlaceOpts): PlaceOpts | undefined {
  const { parent, at, before, after } = o ?? {};
  if (!parent && !at && before === undefined && after === undefined)
    return undefined;
  return { parent, at, before, after };
}
