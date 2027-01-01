/** What the parts of a peer keep and hand each other, and its public types. */
import type { BlobStore, Hasher } from '../blobs.js';
import type { Collection, RemovedDoc, WriteOutcome } from '../collection.js';
import type { Place } from '../containment.js';
import type { MeshLoader } from '../lazy.js';
import type { MailStore } from '../mailbox.js';
import type { ModelClass } from '../model.js';
import type { ApplyMeta, DocState } from '../replica.js';
import type { DirectSiblingsConfig } from '../siblings.js';
import type { KeyPair, SignatureScheme } from '../signing.js';
import type { Grant, GrantInput, HLC, NodeRef } from '../sync.js';
import type { MeshTransport } from '../transport.js';
import type { UnitInterest } from '../units.js';
import type {
  DocOp,
  OpEnvelope,
  SubScope,
  SubscriptionRequest,
} from '../wire.js';

export interface MeshPeerConfig {
  identity: {
    peerId: string;
    displayName?: string;
    /** What this peer signs its writes with (signing.ts). Default: a new pair
     *  for each instance. That is right for a tab; a server that others name
     *  in grants by its key stores one (`peer.keys`) and gives it here. */
    keys?: KeyPair;
  };
  /** Where the queues of the mailboxes in this peer's home that sit on a
   *  persisted channel are kept (mailbox.ts). Without one, there can't be such a
   *  mailbox here. */
  mailStore?: MailStore;
  /** A mailbox here without a timeout and without a subscriber keeps everything:
   *  a warning is logged once it holds more messages than this (default 1000).
   *  Nothing is dropped. */
  mailWarnAt?: number;
  /** Signature algorithms: one with the name of a built-in one (`ed25519`)
   *  replaces it, e.g. by node:crypto's; another is known beside it. The first
   *  makes this peer's keys when it isn't given any. */
  signatures?: readonly SignatureScheme[];
  /** The document types, declared once and shared by every peer (typically
   *  from app-wide shared code): classes decorated with `@model` (model.ts).
   *  All of them are open from the start; there are no others. What only
   *  this peer adds to a type (its own checks, a loader) it declares in a
   *  subclass without `@model`, listed in place of the shared class. */
  models?: readonly ModelClass[];
  /** Loads what a lazy type's model does not load itself (see lazy.ts and
   *  dev-notes/plans/lazy-types.md). A peer with no loader and no model
   *  `load` never loads: lazy data reaches it through subscriptions. */
  loader?: MeshLoader;
  /** Unload a lazy unit nothing holds after it has been idle this long
   *  (ms). Default: never on a timer (`peer.lazy.unload` still works). */
  unloadIdleMs?: number;
  /** How long a unit subscribed by reading it (units.ts) stays when nothing
   *  observes it, from its last read (ms). Default 30 s. */
  unitIdleMs?: number;
  /** Reads of class-model types return instances of their class (see
   *  model.ts); a model's own `instances` option overrides this. Default
   *  false: plain objects. */
  instances?: boolean;
  transports?: MeshTransport[];
  /** The app's own part of what both ends of a link must agree on. The mesh
   *  compares a hash of the declarations itself (`models`, with their channels), so
   *  this is only for a change the hash can't see: what a value means, what
   *  a check lets through. Default `''`. */
  modelsVersion?: string | number;
  /** Guarded-write ack timeout (ms) before the recency-gated local revert. */
  ackTimeoutMs?: number;
  /** How long a document has to be left alone before the peers that share it
   *  compare what they hold of it, and repair what differs (ms, default 2000;
   *  see `comparisons`). 0: only when a link comes back. */
  compareAfterMs?: number;
  /** Outgoing-subscription handshake timeout (ms). */
  subscribeTimeoutMs?: number;
  /** How long a new link waits for its first clock sample before we
   *  subscribe over it anyway (ms, default 1000). */
  clockHandshakeTimeoutMs?: number;
  /** Wall-clock source for the peer-clock sampler and write stamps (tests
   *  inject skew). */
  now?: () => number;
  /** Undo/redo log config. `depth` caps the per-peer stack (default 100);
   *  `policy` 'guarded' (default) skips an action when a field it wrote (or
   *  the place it moved a document to) was changed since, or when others put
   *  documents below one it created, 'naive' always applies (last-writer-wins).
   *  `keepRemoved`: how many removed subtrees this peer keeps, as the home
   *  that decided their removal, for an undo to bring back (default 1000). */
  undo?: { depth?: number; policy?: UndoPolicy; keepRemoved?: number };
  /** Where this peer keeps blob bytes (default: in memory, 256 MB, LRU). */
  blobStore?: BlobStore;
  /** Largest blob this peer stores or fetches (default 4 GiB). */
  maxBlobBytes?: number;
  /** Incremental SHA-256 for streamed blobs (default: @noble/hashes; a Node
   *  host may pass node:crypto). */
  hasher?: () => Hasher;
  /** Runs the taps of one set this peer decides as a unit: call `apply`
   *  inside a store transaction; if `apply` throws, roll the transaction
   *  back and rethrow. Default: `apply()`. Sets nest (the writes a tap
   *  issues join the set it runs in), so a host uses savepoints, not
   *  BEGIN. */
  commitSet?: (apply: () => void) => void;
  /** Server: deliver the grants it issued to other participants to its own
   *  tabs too (kind `'delegated'`), so a tab can serve them over a direct
   *  link. Default true. `false` when tabs never serve each other: the
   *  delivery also tells every tab which documents the other participants
   *  may see. */
  delegateGrants?: boolean;
  /** Server: let two of its own tabs link to each other directly (WebRTC,
   *  signalled through it) once they exchange a stream of preview
   *  traffic and the relay through it costs at least `minGainMs`
   *  (see siblings.ts). Off by default; `true` uses the defaults. Only
   *  lossy values take such a link: documents keep going through the
   *  server. */
  directSiblings?: boolean | DirectSiblingsConfig;
}

export type UndoPolicy = 'guarded' | 'naive';

/** Kind of committed action recorded in the undo-log. */
export type UndoOp = 'created' | 'removed' | 'modified';

/** One reversible committed action on one document (per-peer undo-log entry).
 *  `before`/`after` are the committed (layer-free) doc
 *  values around the action — `before === undefined` ⇒ created,
 *  `after === undefined` ⇒ removed. */
export interface UndoEntry {
  rtype: string;
  id: string;
  op: UndoOp;
  before: unknown;
  after: unknown;
  /** Where the document sat before and right after the write, and when the
   *  whole action was in. */
  from?: Spot;
  to?: Spot;
  end?: Spot;
  /** A removal: what it took, as this peer knew it, parents first. */
  docs?: RemovedDoc[];
  /** A removal's stamp: which one a restore undoes (an id can be used, and
   *  removed, again). */
  removal?: HLC;
  /** A save of a document that wasn't: what it was before. */
  unsaved?: { base: string; by: string; doc: unknown };
}

/** What a removal took, kept for an undo. */
export interface RemovedTree {
  spot: Spot;
  docs: RemovedDoc[];
  /** Some of it wasn't in memory: only the storage has all. */
  partial?: boolean;
}

/** A place with the siblings around it: a position that holds when the home
 *  gives the siblings new order keys (`rebalance`). */
export interface Spot {
  place: Place;
  prev?: string;
  next?: string;
}

/** A step of an undo action that is not a document write this peer made —
 *  e.g. files a server copied on this peer's request. Undo calls `undo`,
 *  redo calls `redo`; neither is checked against the guarded policy. They
 *  run while the inverse is replayed, so any committed write they make
 *  synchronously is not logged as a new action. */
export interface UndoStep {
  undo: () => void;
  redo: () => void;
}

export interface UndoStatus {
  canUndo: boolean;
  canRedo: boolean;
}

/** One user-level action: the committed writes {@link MeshPeer.batch} grouped
 *  together, undone/redone as a unit. A write made outside a batch is its own
 *  group of one. `placed` flips when the group reaches the undo stack — a batch
 *  whose writes are all rejected never lands there.
 *
 *  Membership is fixed when the write is issued, not when it is logged: with a
 *  remote decider the entry is only pushed on ack, so acks that arrive late
 *  or out of order still land in the right group. */
export interface UndoGroup {
  entries: (UndoEntry | UndoStep)[];
  placed: boolean;
  /** What was confirmed only after the rest had been undone. */
  rest?: UndoGroup;
}

/** One applied write of an open set, kept to roll the set back. */
export interface SetEntry {
  col: AnyCollection;
  id: string;
  pre: DocState<Record<string, unknown>>;
  channel: string;
  /** Pending ack of a write a remote home decides (a local set). */
  opId?: string;
  /** The index had no entry for `id` before this write: a rollback that
   *  leaves no document takes the entry out again. */
  unplace?: boolean;
  /** Where a removed `id` sat before this write (see TombPlace). */
  preTomb?: TombPlace;
  /** Its stamp, for one kept beyond its set (see applyCarried). */
  stamp?: HLC;
  /** What arrived for the document since, under it: applied again if the
   *  write is taken back. */
  under?: OpEnvelope[];
  /** What it goes back to changed since: a write below it was taken back. */
  rebased?: boolean;
  /** On a server: the subscribers that got it. */
  shown?: string[];
}

/** A removed document's recorded place (`tombChains`, `tombHomes`), kept
 *  with a write that may bring it back: applying the write clears it, and a
 *  rollback to the tombstone puts it back. */
export interface TombPlace {
  chain?: string[];
  home?: string;
  hadHome: boolean;
}

/** A set of committed writes decided whole by one home: what one `batch`
 *  issues (also an undo or redo), one incoming `tx`, or a
 *  single write; the writes a tap issues while a set this peer decides
 *  commits join that set (see `batch`). */
export interface OpenSet {
  /** The batch it is a part of. */
  batch: OpenBatch;
  /** Who decides the set: the home of its documents. Not known before its first
   *  write. */
  decider?: string;
  /** What taps wrote to another home, because of what this peer decides in the
   *  batch: refused with that. */
  tap?: boolean;
  /** Why the set was refused, once it was. */
  failed?: string;
  /** Applied writes, in order. */
  entries: SetEntry[];
  /** Local writes this peer decides: their outcomes, given out when the
   *  set closes. */
  settles: {
    resolve: (o: WriteOutcome) => void;
    outcome: WriteOutcome;
    undo?: UndoEntry;
    undoGroup?: UndoGroup | null;
  }[];
  /** The undo entries of its local writes, logged or to be logged. */
  undos: UndoEntry[];
  /** `afterCommit` callbacks: run once the set is in, dropped if refused. */
  after: (() => void)[];
  /** The envelopes of the set's own writes: what a refusal takes back out
   *  of `txOut` (the runtime and hydrate writes queued beside them stay). */
  envs: Set<OpEnvelope>;
  /** The subtrees it removed that are kept for an undo (`removedTrees`). */
  kept: string[];
  /** What of the undone (redone) action its writes undo. */
  replayed: Set<UndoEntry>;
}

/** What one `batch` (or one incoming set, with what its taps write) issues: a set
 *  for each home, each decided whole by itself. */
export interface OpenBatch {
  parts: OpenSet[];
  /** How much of `txOut` was there when it opened (see txMark). */
  mark: Map<string, number> | null;
  /** Why all of it was refused: a write that belongs to no home we know. */
  failed?: string;
}

/** An action being undone or redone, and which part of it a write is for. */
export interface Replayed {
  group: UndoGroup;
  part: OpenSet;
}

/** A linked peer we don't talk to: its mesh protocol or models version
 *  differs from ours (see VersionMsg). */
export interface MeshIncompatible {
  id: string;
  /** `protocol`: another mesh version (or one from before the version message);
   *  `models`: same mesh, other declarations (`models`) or
   *  another `modelsVersion`. */
  reason: 'protocol' | 'models';
  /** What it said, when it said anything. */
  theirs?: { protocol: number; models: string };
}

export interface MeshStatus {
  peers: { id: string }[];
  /** Linked peers whose versions differ from ours: nothing is exchanged with
   *  them until one side upgrades. */
  incompatible: MeshIncompatible[];
  pendingAcks: number;
  /** Each subscription and the peers serving it right now: its path. */
  subscriptions: { sub: SubscriptionRequest; sources: string[] }[];
  /** Per participant whose server we are: who it gets data from directly. */
  direct: Record<string, string[]>;
}

export interface MeshSubscription {
  readonly sub: SubscriptionRequest;
  /** The peers currently serving this subscription. */
  sources(): string[];
  unsubscribe(): void;
}

export type AnyCollection = Collection<Record<string, unknown>>;

/** What the check of a write that places a document sees of the tree: here,
 *  or as the earlier ops of its set leave it. */
export interface LivePlaces {
  /** Does this peer decide the write? */
  decides: boolean;
  removed(p: NodeRef): boolean;
  /** The parent an earlier op of the set gave `id`. */
  parentOf?(id: string): string | undefined;
  /** The channel the document will be based on. */
  base?: string;
  /** The one an earlier op of the set based `id` on. */
  baseOf?(id: string): string | undefined;
}

/** A guarded write applied here ahead of its home's word. */
export interface Waiting {
  col: AnyCollection;
  id: string;
  stamp: HLC;
  /** What the document goes back to if the write is refused. */
  pre: DocState<Record<string, unknown>>;
  /** The index had no entry for `id` before this write (see SetEntry). */
  unplace?: boolean;
  /** Where a removed `id` sat before this write (see TombPlace). */
  preTomb?: TombPlace;
  /** Not shown here for now: the document made way for one of the home's
   *  (see yieldId), or the write can't stand on what is here. */
  yielded?: boolean;
  /** What a removal or a restore applied here beside the document itself. */
  carried?: SetEntry[];
  under?: OpEnvelope[];
  /** On a server: the subscribers that got it. */
  shown?: string[];
  /** On a server: writers refused while this removal hid the document, to be
   *  told if it is gone (tellIfGone) once this is answered. */
  untold?: { to: string; col: AnyCollection; id: string }[];
  /** The write itself, to apply again if the decider takes it after it was
   *  taken back here (yielded, or timed out: see handleLateAck). */
  write: {
    op: DocOp;
    path?: string;
    data: unknown;
    meta: ApplyMeta;
    place?: Place;
  };
}

/** A write passed on toward its home for a subscriber of ours (`to`). */
export interface ForwardedAck extends Waiting {
  to: string;
  /** The link its verdict has to come over. */
  hop: string;
  /** Who decides it. */
  home: string;
  /** Not answered in time, and taken back. */
  expired?: boolean;
  timer: ReturnType<typeof setTimeout>;
}

/** A write of this peer's own that another home decides. */
export interface PendingAck extends Waiting {
  /** The link it went out on: its verdict has to come over that one. */
  hop: string;
  timer: ReturnType<typeof setTimeout>;
  resolve: (o: WriteOutcome) => void;
  /** Pending undo-log entry: pushed onto the undo stack only once the write is
   *  confirmed (acked/corrected), discarded on reject/timeout, so a rolled-back
   *  optimistic write never leaves a bogus undo action. */
  undo?: UndoEntry;
  /** The action this write belongs to (see `MeshPeer.batch`). */
  undoGroup?: UndoGroup | null;
  /** The action it undoes or redoes. */
  replays?: Replayed;
}

/** A timed-out write kept for a while, in case its ack is late, not lost. */
export interface ExpiredAck {
  col: AnyCollection;
  id: string;
  hop: string;
  stamp: HLC;
  write: PendingAck['write'];
  timer: ReturnType<typeof setTimeout>;
}

export interface Interest extends UnitInterest {
  id: string;
  /** What is asked for. */
  request: SubscriptionRequest;
  /** Of a unit: what its root sits below (SubOkMsg.above). */
  above?: readonly NodeRef[];
  /** What that selects. Of a unit it is known once a source has answered;
   *  until then nothing. */
  sub: SubScope;
  legs: Map<string, OutSub>;
  handle: MeshSubscription;
  /** Resolves the `subscribe()` promise once the first source answers. */
  resolve?: (s: MeshSubscription) => void;
  /** The mesh's own interest in the home of this participant (a server
   *  caching its linked tab's home, see `syncTabHome`): served only by that
   *  participant, and not listed in `status()`. */
  tabHome?: string;
  /** The mesh's own interest in a share (see reconcileShare): not listed in
   *  `status()`. */
  share?: string;
}

/** The subscription as sent to one source. `waiting`: the source holds it
 *  until a grant covers it. */
export interface OutSub {
  subId: string;
  peer: string;
  sub: SubScope;
  interest: Interest;
  status: 'pending' | 'waiting' | 'active';
  /** Of a unit: news of it came that we couldn't take (see missedInUnit). */
  missed?: boolean;
  /** Waiting: the source is loading it. */
  loading?: boolean;
  timer?: ReturnType<typeof setTimeout>;
  /** Documents (`rtype\0id`) this subscription selects that changed here
   *  while it was not active yet — a write of ours, an op over another
   *  link, a drop. The snapshot that answers it may predate those changes,
   *  so its completeness does not decide them (see applyCompleteness).
   *  Cleared once the leg is active. */
  touched: Set<string>;
  /** When it was sent (this peer's clock): values that came or were written
   *  since, a first snapshot may not know. Infinity once that is in. */
  since: number;
}

export interface InSub {
  subId: string;
  sub: SubScope;
  /** The subscriber's grants when its last snapshot went out (see
   *  `grantsKey`): a change sends a fresh one (revalidateInSubs). */
  grants: string;
}

export interface ClockState {
  seq: number;
  samples: { offset: number; rtt: number }[];
  offset: number;
  rtt: number | undefined;
  /** The link took part in the connect handshake: its first clock sample
   *  landed (or the wait for it timed out). Only then do we subscribe over
   *  it, so the first snapshot's clock fields are translated with a measured
   *  offset instead of the 0 fallback. */
  ready: boolean;
  /** Subscriptions we ended, by the ping sent after: once it is answered,
   *  nothing for them is on its way any more. */
  ended: Map<number, SubScope>;
  timers: (ReturnType<typeof setTimeout> | ReturnType<typeof setInterval>)[];
}

/** Since when a document mounts share `share`; `was`: what it mounted before
 *  that, for a write that is taken back. */
export interface MountTime {
  share: string;
  at: number;
  was?: { share: string; at: number };
}

/** Classify a committed write by its before/after committed values. */
/** An undo-log entry with what replaying it needs: a document write and its
 *  collection, or a step. */
export interface Resolved {
  e?: UndoEntry;
  col?: AnyCollection;
  step?: UndoStep;
}

/** Who decides about a document (`MeshPeer.decider`): the peer whose home its
 *  tree ends at. Its answer to a write is the last word. */
export interface DeciderApi {
  /** The address of the peer whose home the document is in; undefined if this
   *  peer doesn't know it. */
  of(rtype: string, id: string): string | undefined;
  /** Is it in this peer's own home? Also true for a document whose home this
   *  peer doesn't know. */
  isSelf(rtype: string, id: string): boolean;
  /** Could a write to it get to who decides it right now? If not, it waits
   *  (or is refused, see `WriteOpts`) until there is a link. */
  reachable(rtype: string, id: string): boolean;
}

/** The whitelist (`MeshPeer.grants`). */
export interface GrantsApi {
  /** Issue a grant (issuer: this peer): writes its document. A grant with
   *  the id of one already issued replaces it, but keeps the key of the
   *  same grantee unless it names one; one that says the same writes
   *  nothing. Returns the id. Throws if it is no valid grant (a type nobody
   *  declared, say). */
  grant(g: GrantInput): string;
  /** Take back a grant this peer issued: removes its document. */
  revoke(id: string): void;
  /** The types to name in a grant that is to cover `models` with all that
   *  extend them, or, without any, every type the app declares: a grant
   *  covers exactly the types it lists, so the list is made when it is
   *  issued, and a type declared later isn't in it. */
  types(...models: readonly (ModelClass | string)[]): string[];
  /** Issue and revoke several grants as one change: peers hear the
   *  result once, after `fn`, and subscriptions are revalidated once (no
   *  window where a revoke-then-grant drops and resends what both cover).
   *  Nested calls join the outer one. Returns what `fn` returns. Observers
   *  (`observe`) still hear each grant and revoke. */
  batch<T>(fn: () => T): T;
  /** The grants issued here, those the mesh made itself included. */
  list(): Grant[];
  /** Hear of every change to that list; returns how to stop. */
  observe(cb: (grants: Grant[]) => void): () => void;
}
