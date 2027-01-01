/**
 * MeshPeer — the orchestrator. Owns the collections, the containment index,
 * the grant store, incoming subscriptions (routing), outgoing subscriptions
 * (interest), pending guarded writes (acks), and the transport links.
 *
 * Identical on every peer. Who decides a write is the home of the document's
 * tree (`deciderFor`); durability is app-side hydration/persistence taps.
 * See dev-notes/plans/mesh-sync-refactor.md §8.
 */
import type { MeshBlobs } from './blobs.js';
import type { ChannelRegistry } from './channels.js';
import type { HlcClock } from './clock.js';
import type {
  Collection,
  LocalWrite,
  ReportedOutcome,
  StoreView,
  WriteHandle,
  WriteInfo,
} from './collection.js';
import type { Place, TreeApi } from './containment.js';
import { GRANT_RTYPE, type GrantDoc } from './grant.js';
import { HOME_RTYPE, type HomeDoc } from './home.js';
import type { LazyApi } from './lazy.js';
import type { MailboxApi } from './mailbox.js';
import type { ModelClass, ModelRead } from './model.js';
import { Core } from './peer/core.js';
import type {
  MeshPeerConfig,
  MeshStatus,
  MeshSubscription,
  UndoStatus,
  UndoStep,
} from './peer/types.js';
import type { MeshValue } from './peer/value.js';
import type { ComparisonStats } from './repair.js';
import type { AppliedChange } from './replica.js';
import { SHARE_RTYPE, type ShareDoc } from './share.js';
import type { KeyPair } from './signing.js';
import type { NodeRef } from './sync.js';
import type { MeshTransport } from './transport.js';
import type { SubscriptionRequest } from './wire.js';

export { MeshValue } from './peer/value.js';
export type {
  MeshPeerConfig,
  UndoPolicy,
  UndoOp,
  UndoEntry,
  UndoStep,
  UndoStatus,
  MeshIncompatible,
  MeshStatus,
  MeshSubscription,
} from './peer/types.js';

export class MeshPeer {
  readonly id: string;
  readonly clock: HlcClock;
  /** The built-in channels, and those the models list. */
  readonly channels: ChannelRegistry;
  readonly now: () => number;
  /** The whitelist. Nothing is readable or writable by another participant
   *  without a grant (principle 9). The grants issued here are documents
   *  (grant.ts): writing one through `collection('grant')` does the same. */
  readonly grants: Core['grants'];
  /** Where documents sit (see TreeApi). */
  readonly tree: TreeApi;
  readonly mailboxes: MailboxApi;
  private readonly core: Core;

  constructor(cfg: MeshPeerConfig) {
    this.core = new Core(cfg);
    this.id = this.core.id;
    this.clock = this.core.clock;
    this.channels = this.core.channels;
    this.now = this.core.now;
    this.grants = this.core.grants;
    this.tree = this.core.places.tree;
    this.mailboxes = this.core.mailing.mailboxes;
  }

  /** The id of this peer's home document: its own address. */
  get homeId(): string {
    return this.core.homeId;
  }

  /** What this peer signs its writes with. `keys.public` is what others name in
   *  the grants they issue it (`Grant.key`). */
  get keys(): KeyPair {
    return this.core.keys;
  }

  /** This peer's home document (see home.ts). */
  home(): HomeDoc {
    return this.core.home();
  }

  /** Attach (and start) an additional transport — for links that only come up
   *  after peer creation (e.g. the WebRTC server mesh once signaling is configured). */
  addTransport(t: MeshTransport): void {
    this.core.addTransport(t);
  }

  /** Content-addressed bytes on the mesh links (see blobs.ts). */
  get blobs(): MeshBlobs {
    return this.core.blobs;
  }

  /** The collection of a model: its documents, and those of the models that
   *  extend it. Typed by the class; by name, of untyped documents. The types
   *  are the declared ones (`MeshPeerConfig.models`) and the mesh's own `home`,
   *  `share` and `grant`; any other throws. */
  collection(rtype: typeof HOME_RTYPE): Collection<HomeDoc>;

  collection(rtype: typeof SHARE_RTYPE): Collection<ShareDoc>;

  collection(rtype: typeof GRANT_RTYPE): Collection<GrantDoc>;

  collection(rtype: string): Collection<Record<string, unknown>>;

  collection<C extends ModelClass>(model: C): Collection<ModelRead<C>>;

  collection(which: string | ModelClass): Collection<any> {
    return this.core.collection(which as string);
  }

  /** The declared types that have documents, built-in ones included. */
  types(): string[] {
    return this.core.types();
  }

  /** Single-cell sugar: one document of a model with a `value` field. */
  value<V>(
    model: ModelClass<{ id: string; value: V }>,
    id: string
  ): MeshValue<V> {
    return this.core.value(model, id);
  }

  /** Declare interest in what `sub` selects. The mesh serves it from every
   *  peer that granted us read on it — over the most direct link there is —
   *  and keeps doing so as grants and links change. Resolves once the first
   *  source has sent its snapshot; a subscription no grant covers yet waits.
   *
   *  `opts.signal` ends the interest when aborted, at once, also while it
   *  still waits for its first source (the handle only exists after that):
   *  a snapshot that arrives later is not applied. The promise then resolves
   *  with the ended handle.
   *
   *  `{ unit: ref }` selects the unit document `ref` is in instead of types
   *  (units.ts), and follows `ref` when it moves to another.
   *
   *  Throws for a type nobody declared: it would wait forever; and for a
   *  unit of a type that is never in one. */
  subscribe(
    sub: SubscriptionRequest,
    opts?: { signal?: AbortSignal }
  ): Promise<MeshSubscription> {
    return this.core.subs.subscribe(sub, opts);
  }

  status(): MeshStatus {
    return this.core.status();
  }

  /** Run `fn`, grouping every committed write it issues into ONE action: one
   *  undo step, and one set, decided whole by the home of its documents.
   *
   *  For edits that are conceptually single but structurally several — deleting
   *  a node and its descendants, or reparenting a node's children before
   *  removing it — so the user undoes the action, not its individual writes.
   *  Nested batches join the outer one.
   *
   *  The home of the set's documents decides it whole (see `deciderFor`):
   *  every write of it is accepted, or none is, and the handles settle
   *  together. Any refusal of one of its writes on this peer (a check, a missing
   *  grant, an unreachable home, a tap that throws where this peer
   *  decides) refuses all of it at once: what was applied of it is rolled back
   *  here and none of it is sent. Writes on channels that aren't persisted
   *  are not part of the decision: a refusal doesn't recall them.
   *
   *  Documents of several homes make several sets, one for each home. What one
   *  home refuses doesn't take back what another accepts, so the action can
   *  end half applied; undo then undoes that half.
   *
   *  If `fn` throws, what it issued before the throw is committed as a set,
   *  then the error is rethrown. Only what `fn` issues synchronously is in
   *  the set: a write after an `await` is a set of its own, which is
   *  logged. */
  batch<T>(fn: () => T): T {
    return this.core.sets.batch(fn);
  }

  /** Called for every write of this peer's own that doesn't end `acked` or
   *  `unguarded`, and for every message a mailbox refuses, unless it was made with
   *  `quiet`. While there is no observer, refused writes are logged as errors. */
  onOutcome(
    cb: (outcome: ReportedOutcome, write: WriteInfo) => void
  ): () => void {
    return this.core.sets.onOutcome(cb);
  }

  /** PeerCore: a write refused before it is one. */
  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle {
    return this.core.sets.refuseWrite(rtype, w, reason);
  }

  /** Run `fn` once the set being committed on this peer is in (all of its
   *  taps succeeded); dropped if the set is refused. Outside a set, runs at
   *  once. For side effects of a write that must not happen for a write
   *  that doesn't stand (see ValidateContext.afterCommit). */
  afterCommit(fn: () => void): void {
    this.core.sets.afterCommit(fn);
  }

  /** PeerCore: run an observer notification now, or once the tx being
   *  applied is all in. */
  notifyLater(fn: () => void): void {
    this.core.sets.notifyLater(fn);
  }

  /** Log a step that isn't a document write (see {@link UndoStep}) into the
   *  open batch's action, or as an action of its own. */
  recordUndoStep(step: UndoStep): void {
    this.core.history.recordUndoStep(step);
  }

  canUndo(): boolean {
    return this.core.history.canUndo();
  }

  canRedo(): boolean {
    return this.core.history.canRedo();
  }

  undoStatus(): UndoStatus {
    return this.core.history.undoStatus();
  }

  /** Re-emit the inverse of this peer's last committed action as a fresh
   *  committed write. Returns false when there's nothing to undo, the target
   *  collection is gone, or (guarded policy) a collaborator has since changed
   *  the doc — in which case the action is consumed without applying. True also
   *  when what it changed isn't here any more: then it is brought in first, and
   *  what fails after that is reported (see onOutcome). */
  undo(): boolean {
    return this.core.history.undo();
  }

  /** Re-apply the last undone action (forward direction). Same policy gate as
   *  `undo`, checked against the value the undo restored. */
  redo(): boolean {
    return this.core.history.redo();
  }

  /** Drop the whole undo/redo history (e.g. on project/scene switch). */
  clearUndoHistory(): void {
    this.core.history.clearUndoHistory();
  }

  /** Fire on every change to `canUndo`/`canRedo` (button enablement). */
  onUndoChange(cb: (s: UndoStatus) => void): () => void {
    return this.core.history.onUndoChange(cb);
  }

  /** Estimated `peerClock − localClock` for a connected peer (ms). Falls back
   *  to 0 (synchronized-clocks assumption) until the first sample lands or
   *  for unknown peers. */
  clockOffset(peerId: string): number {
    return this.core.timing.clockOffset(peerId);
  }

  /** Best-sample round-trip time to a peer (ms), if measured. */
  clockRtt(peerId: string): number | undefined {
    return this.core.timing.clockRtt(peerId);
  }

  /** Translate a timestamp taken on `peerId`'s clock into this peer's clock. */
  toLocalTime(peerId: string, remoteTs: number): number {
    return this.core.timing.toLocalTime(peerId, remoteTs);
  }

  /** Translate a local timestamp into `peerId`'s clock. */
  toPeerTime(peerId: string, localTs: number): number {
    return this.core.timing.toPeerTime(peerId, localTs);
  }

  onStatus(cb: (s: MeshStatus) => void): () => void {
    return this.core.onStatus(cb);
  }

  close(): void {
    this.core.close();
  }

  connected(peerId: string): boolean {
    return this.core.connected(peerId);
  }

  idClash(rtype: string, id: string): string | undefined {
    return this.core.places.idClash(rtype, id);
  }

  indexUpsert(rtype: string, id: string, place: Place): void {
    this.core.places.indexUpsert(rtype, id, place);
  }

  /** PeerCore: what taps are told beside a change (see AppliedChange). */
  forTaps(c: AppliedChange<any>): Partial<AppliedChange<any>> {
    return this.core.writes.forTaps(c);
  }

  /** The documents of this peer's home that mount what is shared as `share`
   *  (`mountOf`). */
  mountsOf(share: string): NodeRef[] {
    return this.core.sharing.mountsOf(share);
  }

  /** PeerCore: before (rtype, id) goes to `place`. When that changes its
   *  parent here: what to call once it is there, to tell the observers and
   *  subscribers of what it carries along. */
  beginMove(
    rtype: string,
    id: string,
    place: Place
  ): ((change: AppliedChange<any>) => void) | undefined {
    return this.core.moves.beginMove(rtype, id, place);
  }

  /** PeerCore: a document of a type with `mountOf` changed. On a server,
   *  one of its own home that mounts a subtree of another home counts for
   *  that subtree's share (see reconcileShare). */
  noteMount(rtype: string, id: string, doc: unknown, at?: number): void {
    this.core.sharing.noteMount(rtype, id, doc, at);
  }

  /** PeerCore: since when a document of this peer's home mounts what it
   *  mounts (see `mountOf`), if known. */
  mountedAt(rtype: string, id: string): number | undefined {
    return this.core.sharing.mountedAt(rtype, id);
  }

  /** PeerCore: grant document `id` was written, or went. The ones of this
   *  peer's home are the grants it issued. */
  noteGrant(id: string): void {
    this.core.granting.noteGrant(id);
  }

  noteRemoved(id: string, chain: string[]): void {
    this.core.homes.noteRemoved(id, chain);
  }

  /** @internal The chain (`id` first) a removed document had when it was
   *  removed; empty if none is recorded. */
  removedChainOf(id: string): readonly string[] {
    return this.core.homes.removedChainOf(id);
  }

  indexRemove(id: string, only?: string): void {
    this.core.places.indexRemove(id, only);
  }

  /** PeerCore: is this peer the home of (rtype, id)? Its tree ends at this
   *  peer's home — or at no home this peer can find (an orphan, e.g. a
   *  child applied before its parent), which counts as ours. */
  isOwnHome(rtype: string, id: string): boolean {
    return this.core.homes.isOwnHome(rtype, id);
  }

  /** PeerCore: a stamped change to (rtype, id) was applied here. Each leg
   *  not active yet whose subscription selects it notes it (OutSub.touched). */
  noteTouched(rtype: string, id: string): void {
    this.core.noteTouched(rtype, id);
  }

  /** @internal Place a document the replica does not hold (an unstored one,
   *  or a create not applied yet) where its op puts it. An id another type
   *  uses is left alone. Returns whether this call created the entry: only
   *  then may the caller take it out again. A removed document's recorded
   *  place (tombChains, tombHomes) stays: the write may lose to its
   *  tombstone, and that tombstone must still sit where it was (applying the
   *  write clears it, through indexUpsert). */
  placeUnstored(rtype: string, id: string, place: Place): boolean {
    return this.core.places.placeUnstored(rtype, id, place);
  }

  /** The home of the tree document (rtype, id) sits in: the id of the
   *  `home` document its ancestor chain ends at, or — for a subtree another
   *  home shared with this peer, placed under its share document — that
   *  share's `home` (the walk stops at the share; see share.ts). Undefined
   *  when the chain ends elsewhere: at a parent this peer does not hold that
   *  isn't a home (a shared root whose share document is not here yet), at
   *  a root that isn't a home, or at a document the index doesn't hold. A
   *  participant's home is not walked on to its server here (that hop counts
   *  for grant coverage only). */
  homeOf(rtype: string, id: string): string | undefined {
    return this.core.homes.homeOf(rtype, id);
  }

  /** Who decides a committed write to (col, id): 'self' or a peer address.
   *  It is the home of the document's tree (`homeOf`), a short-lived one (a
   *  tab's) included: a tab decides its own home tree, its presence there;
   *  a subtree another home shared with us is decided by that home. With no
   *  home found, and with no `id` (what `canWrite()` asks): a participant's
   *  server, else this peer. */
  deciderFor(col: Collection<any>, id?: string): string {
    return this.core.homes.deciderFor(col, id);
  }

  /** PeerCore: can a write to `decider` leave this peer right now? */
  reachable(decider: string): boolean {
    return this.core.homes.reachable(decider);
  }

  /** Loading on demand: ensure, retain, unload, completeness. */
  get lazy(): LazyApi {
    return this.core.loading.lazy;
  }

  lazyRead(id: string): void {
    this.core.loading.lazyRead(id);
  }

  /** PeerCore: a read of `id` missed. One we decide starts loading, one of a
   *  type we don't load has its unit subscribed; observers hear when it
   *  arrives. */
  lazyMiss(rtypes: string[], id: string): void {
    this.core.loading.lazyMiss(rtypes, id);
  }

  /** PeerCore: something listed below `id`; an incomplete node we decide
   *  starts loading its subtree, else its unit is subscribed. */
  lazyList(rtypes: string[], id: string): void {
    this.core.loading.lazyList(rtypes, id);
  }

  /** PeerCore: an observer watches `id`, or what is below it. */
  lazyWatch(rtypes: string[], id: string, below: boolean): void {
    this.core.loading.lazyWatch(rtypes, id, below);
  }

  /** PeerCore: load document `id`, of one of `rtypes`, now (see
   *  Collection.load). */
  async lazyFind(rtypes: string[], id: string): Promise<void> {
    return this.core.loading.lazyFind(rtypes, id);
  }

  lazyUnknown(rtype: string, id: string): boolean {
    return this.core.loading.lazyUnknown(rtype, id);
  }

  get inSet(): boolean {
    return this.core.sets.inSet;
  }

  lazyIsLoading(id: string): boolean {
    return this.core.loading.lazyIsLoading(id);
  }

  lazyIsComplete(rtypes: string[], id: string): boolean {
    return this.core.loading.lazyIsComplete(rtypes, id);
  }

  /** The committed documents this peer holds, as `validate` sees them
   *  outside a set (see StoreView). */
  store(): StoreView {
    return this.core.store();
  }

  localWrite<T extends object>(c: Collection<T>, w: LocalWrite): WriteHandle {
    return this.core.writes.localWrite(c, w);
  }

  /** What comparing with other peers found: each document that wasn't the
   *  same on both sides was sent again, and is counted here (repair.ts). */
  get comparisons(): Readonly<ComparisonStats> {
    return this.core.comparing.comparisons;
  }

  /** PeerCore: see Collection.cancelPreview. */
  cancelPreview(c: Collection<any>, id: string, path: string): void {
    this.core.layering.cancelPreview(c, id, path);
  }

  /** PeerCore: keeps the blobs that saved documents of our home refer to. */
  noteChanged(rtype: string, c: AppliedChange<any>): void {
    this.core.mailing.noteChanged(rtype, c);
  }
}

export function createMeshPeer(cfg: MeshPeerConfig): MeshPeer {
  return new MeshPeer(cfg);
}
