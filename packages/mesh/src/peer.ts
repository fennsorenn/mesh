/**
 * MeshPeer — the orchestrator. Owns the collections, the containment index,
 * the grant store, incoming subscriptions (routing), outgoing subscriptions
 * (interest), pending guarded writes (acks), and the transport links.
 *
 * Identical on every peer. Who decides a write is the home of the document's
 * tree (`deciderFor`); durability is app-side hydration/persistence taps.
 * See dev-notes/plans/mesh-sync-refactor.md §8.
 */
import {
  ContainmentIndex,
  idInUse,
  type Place,
  type Position,
  type TreeApi,
} from './containment.js';
import {
  isOrderKey,
  keyAfter,
  keyBefore,
  keyBetween,
  keysBetween,
} from './fracIndex.js';
import {
  isClientParticipant,
  participantServer,
  subscriptionMatches,
  compareHLC,
  grantAllows,
  rightCovers,
  granteeCandidates,
  randomUUID,
  shareIdFor,
  type Grant,
  type GrantInput,
  type HLC,
  type IsDescendant,
  type NodeRef,
  type Right,
} from './sync.js';
import {
  applyChains,
  GrantStore,
  grantOverlapsSubscription,
  grantWithin,
} from './grants.js';
import {
  channelName,
  ChannelRegistry,
  MESSAGE_CHANNELS,
  type ChannelProps,
} from './channels.js';
import { HlcClock } from './clock.js';
import { HOME_MODEL, HOME_RTYPE, type HomeDoc } from './home.js';
import {
  KeyRing,
  Signer,
  STATEMENT_MS,
  type KeyPair,
  type KeyStatement,
  type SignatureScheme,
} from './signing.js';
import {
  GRANT_MODEL,
  GRANT_RTYPE,
  grantOf,
  grantProblem,
  type GrantDoc,
} from './grant.js';
import {
  isLossyMail,
  MAIL_TIMEOUT_MS,
  MAIL_WARN_AT,
  Mailboxes,
  MAILBOX_RTYPE,
  mailboxModel,
  MailRelay,
  soundMail,
  type MailboxApi,
  type MailboxDoc,
  type MailboxOptions,
  type MailStore,
} from './mailbox.js';
import { SHARE_MODEL, SHARE_RTYPE, type ShareDoc } from './share.js';
import {
  Collection,
  type CollectionConfig,
  type ModelDecl,
  type LocalWrite,
  type RemovedDoc,
  type PeerCore,
  type StoreView,
  type ValidateContext,
  type ReportedOutcome,
  type WriteHandle,
  type WriteInfo,
  type WriteOutcome,
} from './collection.js';
import {
  deepEqual,
  deletePath,
  fieldWrites,
  flattenToLeaves,
  getPath,
  hasPath,
  setPath,
  type FieldWrite,
  pathAtOrAbove,
} from './paths.js';
import {
  docWrites,
  withoutWrite,
  type AppliedChange,
  type ApplyMeta,
  type Creator,
  type DocState,
  type LayerValue,
  type LayerWrite,
  addHash,
} from './replica.js';
import { Repair, type ComparisonStats, type Summed } from './repair.js';
import type { MeshTransport, PeerDirectory, PeerLink } from './transport.js';
import type {
  AboveMsg,
  AckMsg,
  DeliveredGrant,
  DocOp,
  DropMsg,
  GoneMsg,
  MailBody,
  MailMsg,
  SnapshotScope,
  VersionMsg,
  MeshMessage,
  OpEnvelope,
  PongMsg,
  RosterMsg,
  LinksMsg,
  SignalMsg,
  SnapshotDoc,
  SnapshotTombstone,
  SubOkMsg,
  SubscribeMsg,
  SubscriptionRequest,
  SubScope,
  UnitRequest,
  UnsaveRequest,
} from './wire.js';
import { decodeFrame, MESH_PROTOCOL } from './wire.js';
import { roundFloats, Shapes } from './shapes.js';
import { UNIT_IDLE_MS, Units, type UnitInterest } from './units.js';
import {
  Lazy,
  LazyRefusal,
  type LazyApi,
  type MeshLoader,
  type StoredSibling,
} from './lazy.js';
import {
  DirectRoutes,
  SIBLING_DEFAULTS,
  SiblingPairs,
  type DirectSiblingsConfig,
} from './siblings.js';
import {
  compileModels,
  declarationHash,
  modelOf,
  sameModel,
  type ModelClass,
  type ModelRead,
} from './model.js';

import {
  BlobService,
  MemoryBlobStore,
  type BlobStore,
  type Hasher,
  type MeshBlobs,
} from './blobs.js';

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
interface RemovedTree {
  spot: Spot;
  docs: RemovedDoc[];
  /** Some of it wasn't in memory: only the storage has all. */
  partial?: boolean;
}

/** A place with the siblings around it: a position that holds when the home
 *  gives the siblings new order keys (`rebalance`). */
interface Spot {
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
interface UndoGroup {
  entries: (UndoEntry | UndoStep)[];
  placed: boolean;
  /** What was confirmed only after the rest had been undone. */
  rest?: UndoGroup;
}

/** One applied write of an open set, kept to roll the set back. */
interface SetEntry {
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

/** How many documents' homes `lastHomes` holds. */
const MAX_LAST_HOMES = 10_000;

/** A removed document's recorded place (`tombChains`, `tombHomes`), kept
 *  with a write that may bring it back: applying the write clears it, and a
 *  rollback to the tombstone puts it back. */
interface TombPlace {
  chain?: string[];
  home?: string;
  hadHome: boolean;
}

/** A set of committed writes decided whole by one home: what one `batch`
 *  issues (also an undo or redo), one incoming `tx`, or a
 *  single write; the writes a tap issues while a set this peer decides
 *  commits join that set (see `batch`). */
interface OpenSet {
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
interface OpenBatch {
  parts: OpenSet[];
  /** How much of `txOut` was there when it opened (see txMark). */
  mark: Map<string, number> | null;
  /** Why all of it was refused: a write that belongs to no home we know. */
  failed?: string;
}

/** An action being undone or redone, and which part of it a write is for. */
interface Replayed {
  group: UndoGroup;
  part: OpenSet;
}

/** Thrown out of `MeshPeerConfig.commitSet`'s `apply` to roll a refused
 *  set back. */
class SetRefused extends Error {}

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

type AnyCollection = Collection<Record<string, unknown>>;

/** What the check of a write that places a document sees of the tree: here,
 *  or as the earlier ops of its set leave it. */
interface LivePlaces {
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
interface Waiting {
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
interface ForwardedAck extends Waiting {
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
interface PendingAck extends Waiting {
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
interface ExpiredAck {
  col: AnyCollection;
  id: string;
  hop: string;
  stamp: HLC;
  write: PendingAck['write'];
  timer: ReturnType<typeof setTimeout>;
}

/** How often sibling rosters and kept links are re-checked. */
const SIBLING_TICK_MS = 1_000;

/** How long, in ack timeouts, a timed-out write waits for a late ack. */
const LATE_ACK_GRACE = 10;

/** One `subscribe()` call: what the caller wants, served by every source
 *  that holds it (see `sourcesFor`). The set of sources follows the grants
 *  and links this peer has; the caller keeps one handle throughout. */
/** What a subscription to a unit selects until a source has placed it. */
const NO_UNIT_YET: SubScope = { types: [], bounded: true };

interface Interest extends UnitInterest {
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
interface OutSub {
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

interface InSub {
  subId: string;
  sub: SubScope;
  /** The subscriber's grants when its last snapshot went out (see
   *  `grantsKey`): a change sends a fresh one (revalidateInSubs). */
  grants: string;
}

interface ClockState {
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

/** Connect-time convergence burst: N extra pings, this many ms apart. */
const CLOCK_BURST = 4;
/** How long a new link waits for its first clock sample before subscribing
 *  anyway (a peer that never answers pings must still get data). */
const CLOCK_HANDSHAKE_TIMEOUT_MS = 1000;
const CLOCK_BURST_MS = 250;
/** Steady-state drift-tracking cadence. */
const CLOCK_INTERVAL_MS = 10_000;
/** Sliding sample window for the minimum-delay filter. */
const CLOCK_WINDOW = 8;

const uuid = (): string => randomUUID();

/** Since when a document mounts share `share`; `was`: what it mounted before
 *  that, for a write that is taken back. */
interface MountTime {
  share: string;
  at: number;
  was?: { share: string; at: number };
}

/** Does `g` let its grantee write document (rtype, id) in any way? The
 *  grantor checks the right a write needs itself; this only says whether
 *  writes to the document are its to decide. */
function writesEntity(
  g: Grant,
  rtype: string,
  id: string,
  isDescendant: (rtype: string, id: string, ancestor: string) => boolean,
  /** Only for a write to this layer. */
  layer?: string
): boolean {
  return (
    (layer !== undefined
      ? rightCovers(g.rights.update, layer)
      : !!g.rights.update ||
      g.rights.create === true ||
      g.rights.delete === true) &&
    g.types.includes(rtype) &&
    (id === g.root.id || isDescendant(rtype, id, g.root.id))
  );
}

/** Do two grants (issued or to issue) say the same? Ids are compared too. */
function sameGrant(a: Grant | GrantInput, b: Grant | GrantInput): boolean {
  return (
    a.id === b.id &&
    a.grantee === b.grantee &&
    a.root.rtype === b.root.rtype &&
    a.root.id === b.root.id &&
    a.narrows === b.narrows &&
    deepEqual(a.offer, b.offer) &&
    a.types.length === b.types.length &&
    a.types.every((t) => b.types.includes(t)) &&
    (['read', 'update', 'create', 'delete'] as Right[]).every(
      (r) => deepEqual(a.rights[r] || false, b.rights[r] || false)
    )
  );
}

export class MeshPeer implements PeerCore {
  readonly id: string;
  readonly clock: HlcClock;
  /** The built-in channels, and those the models list. */
  readonly channels: ChannelRegistry;

  private readonly cfg: MeshPeerConfig;
  private readonly collections = new Map<string, AnyCollection>();
  /** The declared models by type, from `MeshPeerConfig.models` in either
   *  form. */
  /** Of our declarations: what a peer we talk to must have too. */
  private readonly modelsHash: string;
  private readonly models: Map<string, ModelDecl<any>>;
  /** Lazy loading state (lazy.ts); inert without a loader or model load. */
  private readonly lazyState: Lazy;
  /** By document, the local write that waits for what it needs loaded. */
  private readonly writesWaiting = new Map<string, Promise<void>>();
  /** Senders whose incoming sets wait for loads, in arrival order. */
  private readonly lazyQueues = new Map<string, Promise<void>>();
  // A participant's home counts as below its server's home: a walk that
  // reaches a participant address goes on at its server (coverage only).
  private readonly index = new ContainmentIndex({
    outerParent: (id) =>
      this.shareByRoot?.get(id) ??
      (this.unitsAbove?.get(id) ?? this.hiddenAbove?.get(id))?.id ??
      (isClientParticipant(id) ? participantServer(id) : undefined),
  });
  private readonly grantStore: GrantStore;
  private readonly signer: Signer;
  private readonly keyRing: KeyRing;
  /** On a server: what it states about its tabs' keys, by tab; those of tabs
   *  that are gone until they end. */
  private readonly keyStated = new Map<string, KeyStatement>();
  /** Which statements each linked peer was sent, by signature. */
  private readonly keysSent = new Map<string, Set<string>>();
  private keyTimer: ReturnType<typeof setInterval> | undefined;
  /** A write passed on toward its home → as its writer signed it. */
  private readonly asSent = new WeakMap<OpEnvelope, OpEnvelope>();
  /** Removed id → [id, ...ancestors] as they were at removal. The containment
   *  index forgets a removed entity; grants scoped to a subtree still need to
   *  know whether a tombstone falls inside it. */
  private readonly tombChains = new Map<string, string[]>();
  private readonly links = new Map<string, PeerLink>();
  /** participant → admitted incoming subscriptions (what we fan out to them). */
  private readonly inSubs = new Map<string, InSub[]>();
  private readonly units: Units<Interest>;
  /** Subscription legs we sent, by subId. */
  private readonly outSubs = new Map<string, OutSub>();
  private readonly interests = new Map<string, Interest>();
  /** Subscriptions we hold until a grant covers them, by sender. */
  private readonly pendingIn = new Map<string, SubscribeMsg[]>();
  /** Grants delivered to us, by the peer that delivered them. */
  private readonly received = new Map<string, DeliveredGrant[]>();
  /** Acks we wait for on behalf of the writer we forwarded a write for;
   *  `key` is the written document (`rtype\0id`), a pending write here. */
  private readonly forwardedAcks = new Map<string, ForwardedAck>();
  /** Documents (`rtype\0id`) a source told us to forget while a write to them
   *  waited for its answer: forgotten once none does (settleOwed). `gone`:
   *  its home had no such document, until it takes a write to it. */
  private readonly owedDrops = new Map<string, 'gone' | 'unserved'>();
  /** Subtrees whose removal this peer decided, by their root's id and the
   *  removal's stamp (see removalKey): the persisted documents as they were,
   *  for `restore` (undo). In memory only, oldest dropped first. */
  private readonly removedTrees = new Map<
    string,
    RemovedTree
  >();
  /** What `removedTrees` holds, by document. */
  private readonly removedBodies = new Map<string, Set<RemovedDoc>>();
  private readonly pendingAcks = new Map<string, PendingAck>();
  private readonly expiredAcks = new Map<string, ExpiredAck>();
  private readonly statusObservers: ((s: MeshStatus) => void)[] = [];
  private readonly transports: MeshTransport[];
  /** Per-link clock-sync state (offset/rtt estimates + sampler timers). */
  private readonly clocks = new Map<string, ClockState>();
  /** On a server: its interest in each linked participant's home, by
   *  participant (see syncTabHome). */
  private readonly tabHomes = new Map<string, Interest>();
  private readonly repair: Repair;
  /** Legs not active yet (pending or waiting): what `noteTouched` marks. */
  private readonly unsettledLegs = new Set<OutSub>();
  /** Removed id → the home its tree ended at when it was removed (see
   *  homeKey), beside `tombChains`. */
  private readonly tombHomes = new Map<string, string | undefined>();
  /** Whose the documents were that are gone without a tombstone (see
   *  `noteHome`), the last ones. */
  private readonly lastHomes = new Map<string, string>();
  /** Documents that came back from a removal here, or had a move without an
   *  ack refused → when. A writer below one may have let go of what it writes
   *  to (see answerUnacked). */
  private readonly shaken = new Map<string, number>();
  readonly now: () => number;

  /** Per participant whose server we are: who it reaches directly. */
  private readonly directLinks = new Map<string, Set<string>>();
  /** Rosters delivered to us, by sender (see RosterMsg). */
  private readonly rosters = new Map<string, string[]>();
  /** Server: pairs of its own tabs that should link (undefined when
   *  `directSiblings` is off). */
  private readonly pairs: SiblingPairs | undefined;
  /** Tab: which sibling links carry traffic (see siblings.ts). */
  private readonly routes: DirectRoutes;
  private readonly siblingTimer: ReturnType<typeof setInterval> | undefined;
  /** The links message we last sent our server, so it isn't resent. */
  private linksSent = '';
  /** What we last told each peer, so an unchanged roster isn't resent. */
  private readonly rosterSent = new Map<string, string>();
  private readonly wantedObservers = new Set<(peers: string[]) => void>();
  private readonly signalObservers = new Set<
    (from: string, data: unknown) => void
  >();
  /** Both ends of mailboxes (mailbox.ts), and what passes through here. */
  private readonly mail: Mailboxes;
  private readonly mailRelay = new MailRelay((msg) => void this.sendMail(msg));

  /** Per-peer undo/redo log (committed writes only), one entry per action. */
  private readonly undoStack: UndoGroup[] = [];
  private readonly redoStack: UndoGroup[] = [];
  /** The batch currently open on this peer, if any (see `batch`). */
  private currentGroup: UndoGroup | null = null;
  private readonly undoDepth: number;
  private readonly undoPolicy: UndoPolicy;
  /** While replaying an inverse (undo) or forward (redo), local committed
   *  writes are NOT recorded — the stacks are moved explicitly instead. */
  private replayMode: 'none' | 'undo' | 'redo' = 'none';
  /** The action being undone or redone. */
  private replaying: { group: UndoGroup; entry?: UndoEntry } | undefined;
  private readonly undoObservers: ((s: UndoStatus) => void)[] = [];
  private readonly blobService: BlobService;

  /** Links up whose version message we haven't matched yet: ours is sent, theirs not
   *  yet seen (see VersionMsg). Nothing else is sent or accepted on them. */
  private readonly opening = new Map<string, PeerLink>();
  /** A version message that arrived before the transport reported its link. */
  private readonly earlyVersion = new Map<string, VersionMsg>();
  /** Links whose versions differ from ours; kept unused. */
  private readonly incompatible = new Map<string, MeshIncompatible>();
  /** While a tx scope is open (see `txScope`): the stamped ops to send, per
   *  recipient, in issue order. */
  private txOut: Map<string, OpEnvelope[]> | null = null;
  /** What runs once it is closed (see `afterTx`). */
  private readonly txThen: (() => void)[] = [];
  /** While a tx is being applied: observer notifications, held until all of
   *  it is in (see `notifyLater`). */
  private heldNotes: (() => void)[] | null = null;
  /** The set being written or committed on this peer (see OpenSet). */
  private currentSet: OpenSet | null = null;
  /** A tap runs for a write this peer decides. */
  private inTap = false;
  /** The sets of the open tx scope: each goes out as a message of its own. */
  private txParts: OpenSet[] = [];
  /** Batches whose function has returned a promise that isn't settled. */
  private readonly unfinished = new Set<object>();
  private readonly outcomeObservers = new Set<
    (outcome: ReportedOutcome, write: WriteInfo) => void
  >();
  /** While an incoming set this peer doesn't decide is applied: the
   *  `afterCommit` callbacks to run once it is in. */
  private afterQueue: (() => void)[] | null = null;
  /** Shared root id → the share document it is placed under here (see
   *  share.ts): the first share held for that root. */
  private readonly shareByRoot = new Map<string, string>();
  /** Share id → the root it was recorded for in `shareByRoot`. */
  private readonly shareRoots = new Map<string, NodeRef>();
  /** Roots shared by more than one home, already warned about. */
  private readonly warnedShares = new Set<string>();
  /** On a server: mount document (`rtype\0id`) → the share it mounts. */
  private readonly mountShare = new Map<string, string>();
  /** On a server: mount document (`rtype\0id`) → when it started to mount
   *  that share. */
  private readonly mountTimes = new Map<string, MountTime>();
  /** On a server: share id → the mount documents of its own home pointing
   *  at it. */
  private readonly mountsByShare = new Map<string, Set<string>>();
  /** On a server: share id → the mesh's interest in it (see
   *  reconcileShare). */
  private readonly shareInterests = new Map<string, Interest>();
  /** Shares to bring in line once the set being applied is in. */
  private readonly sharesDue = new Set<string>();
  private flushingShares = false;

  constructor(cfg: MeshPeerConfig) {
    this.cfg = cfg;
    this.id = cfg.identity.peerId;
    this.clock = new HlcClock(this.id, () => this.now());
    this.now = cfg.now ?? (() => Date.now());
    this.repair = this.newRepair();
    this.undoDepth = cfg.undo?.depth ?? 100;
    this.undoPolicy = cfg.undo?.policy ?? 'guarded';
    this.grantStore = new GrantStore(
      this.id,
      () => {
        this.grantsDue = true;
        this.flushGrants();
      },
      uuid
    );
    this.signer = new Signer(cfg.identity.keys, cfg.signatures);
    this.keyRing = new KeyRing(
      this.id,
      this.signer,
      (peer) => this.namedKeys(peer),
      () => this.now()
    );
    this.shapes = new Shapes({
      id: this.id,
      fields: (rtype) => this.collections.get(rtype)?.cfg.fields,
    });
    this.blobService = new BlobService(
      {
        id: this.id,
        upstream: () => this.upstream,
        linked: (p) => this.links.has(p),
        send: (p, m) => this.transmit(p, m),
        sendBinary: (p, frame) => {
          const link = this.links.get(p);
          if (!link?.sendBinary) return false;
          link.sendBinary(frame);
          return true;
        },
        // A peer that granted us a write on the document gets our writes whole
        // (see egress), so it may fetch what they reference too.
        canRead: (p, rtype, id) =>
          this.grantorOfWrite(p, rtype, id) || this.readable(p, rtype, id),
        keeps: (p, rtype, id) => {
          const home = this.homeKey(rtype, id);
          return home !== undefined && this.speaksFor(p, home);
        },
        now: () => this.now(),
        uuid,
      },
      cfg.blobStore ?? new MemoryBlobStore(),
      { maxBlobBytes: cfg.maxBlobBytes, hasher: cfg.hasher }
    );
    // This peer's own home: the root of its tree. Put like a hydrate, before
    // any transport starts, so nothing is sent.
    this.models = compileModels(cfg.models);
    this.channels = new ChannelRegistry(
      [HOME_MODEL, SHARE_MODEL, GRANT_MODEL, ...this.models.values()].flatMap(
        (m) => m.channels ?? []
      )
    );
    this.lazyState = new Lazy(
      {
        modelOf: (rtype) => this.collections.get(rtype)?.cfg,
        holds: (rtype, id) => {
          const r = this.collections.get(rtype)?.replica;
          return !!r && (r.has(id) || r.isTombstoned(id));
        },
        parentOf: (id) => this.index.parentOf(id) ?? null,
        rtypeOf: (id) => this.index.rtypeOf(id),
        subtree: (id) => this.index.subtree(id),
        held: (root, ids) => this.lazyHeld(root, ids),
        unloadLocal: (rtype, id) => this.lazyUnloadLocal(rtype, id),
        now: () => this.now(),
        deciding: () => this.currentSet !== null,
      },
      { loader: cfg.loader, unloadIdleMs: cfg.unloadIdleMs },
      {
        load: [...this.models.values()].some((m) => m.load !== undefined),
        lazy: [...this.models.values()].some((m) => m.lazy),
      }
    );
    this.units = new Units<Interest>(
      {
        now: () => this.now(),
        open: (ref, as) => {
          const i = this.newInterest({ unit: ref, ...(as.length ? { as } : {}) });
          i.auto = true;
          this.interests.set(i.id, i);
          this.reconcileInterest(i);
          return i;
        },
        contains: (i, id) =>
          i.sub.root !== undefined &&
          this.selects(
            i.sub,
            this.index.rtypeOf(id) ?? i.sub.root.rtype,
            id,
            true
          ),
        interests: () => this.unitInterests(),
        watched: () => this.watchedDocs(),
      },
      cfg.unitIdleMs ?? UNIT_IDLE_MS
    );
    for (const builtin of [HOME_RTYPE, SHARE_RTYPE, GRANT_RTYPE, MAILBOX_RTYPE])
      if (this.models.has(builtin))
        throw new Error(`'${builtin}' is a built-in mesh type`);
    this.modelsHash = declarationHash(
      this.models,
      this.channels.all(),
      String(cfg.modelsVersion ?? '')
    );
    this.openCollections();
    this.mail = this.openMail();
    const displayName = cfg.identity.displayName;
    this.collection(HOME_RTYPE).put(
      {
        id: this.id,
        kind: participantServer(this.id) === this.id ? 'server' : 'client',
        ...(displayName ? { displayName } : {}),
      },
      { v: this.clock.tick(), place: { parent: null, order: '' } }
    );
    if (this.upstream) this.issueHomeGrant();
    const sib = cfg.directSiblings
      ? {
          ...SIBLING_DEFAULTS,
          ...(typeof cfg.directSiblings === 'object' ? cfg.directSiblings : {}),
        }
      : undefined;
    this.pairs =
      sib && !this.upstream
        ? new SiblingPairs(sib, (p) => this.clockRtt(p), this.now)
        : undefined;
    this.routes = new DirectRoutes(
      (p) =>
        !!this.upstream &&
        p !== this.upstream &&
        participantServer(p) === this.upstream,
      // A tab's own `directSiblings.idleMs`, if it sets one.
      sib?.idleMs ?? SIBLING_DEFAULTS.idleMs,
      this.now
    );
    // Rosters age (streams stop, kept pairs lapse) and a tab's traffic goes
    // idle without any message saying so: re-check both now and then. A tab
    // can't know whether its server links siblings, so it always checks
    // (announceLinks sends only what changed).
    this.siblingTimer =
      this.pairs || this.upstream
        ? setInterval(() => {
            if (this.pairs?.active()) this.sendRosters();
            if (this.upstream) this.announceLinks();
          }, SIBLING_TICK_MS)
        : undefined;
    (this.siblingTimer as { unref?: () => void } | undefined)?.unref?.();
    this.transports = [];
    for (const t of cfg.transports ?? []) this.addTransport(t);
  }

  /** The id of this peer's home document: its own address. */
  get homeId(): string {
    return this.id;
  }

  /** What this peer signs its writes with. `keys.public` is what others name in
   *  the grants they issue it (`Grant.key`). */
  get keys(): KeyPair {
    return this.signer.keys;
  }

  /** This peer's home document (see home.ts). */
  home(): HomeDoc {
    return this.collection(HOME_RTYPE).get(this.id)!;
  }

  /** Attach (and start) an additional transport — for links that only come up
   *  after peer creation (e.g. the WebRTC server mesh once signaling is configured). */
  addTransport(t: MeshTransport): void {
    this.transports.push(t);
    t.start({
      peerConnected: (peerId, link) => this.onPeerConnected(peerId, link),
      peerDisconnected: (peerId) => this.onPeerDisconnected(peerId),
      message: (peerId, msg) => this.onMessage(peerId, msg),
      binary: (peerId, frame) => {
        if (this.links.has(peerId)) this.onFrame(peerId, frame);
      },
      directory: this.directory,
    });
  }

  /** What a dialing transport needs from us (see PeerDirectory). */
  private get directory(): PeerDirectory {
    return {
      self: this.id,
      wanted: () => this.wanted(),
      onWanted: (cb) => {
        this.wantedObservers.add(cb);
        return () => this.wantedObservers.delete(cb);
      },
      signal: (to, data) =>
        this.routeSignal({ t: 'signal', to, from: this.id, data }),
      onSignal: (cb) => {
        this.signalObservers.add(cb);
        return () => this.signalObservers.delete(cb);
      },
    };
  }

  // --- public API ----------------------------------------------------------------

  /** Content-addressed bytes on the mesh links (see blobs.ts). */
  get blobs(): MeshBlobs {
    return this.blobService;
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
    const rtype = typeof which === 'string' ? which : modelOf(which).rtype;
    const col = this.collections.get(rtype);
    if (!col) throw new Error(`type '${rtype}' is not declared in models`);
    if (!col.stores)
      throw new Error(`'${rtype}' is a type of messages: see peer.mailboxes`);
    if (typeof which !== 'string' && !sameModel(which, col.cfg.ctor ?? which))
      throw new Error(`models: '${rtype}' is declared by another class`);
    return col;
  }

  /** The declared types that have documents, built-in ones included. */
  types(): string[] {
    return [...this.collections.values()].filter((c) => c.stores).map((c) => c.rtype);
  }

  /** Open every declared type, before anything can arrive for it. */
  private openCollections(): void {
    const all: [string, ModelDecl<any>][] = [
      // The mesh's own types, never app models (see home.ts, share.ts,
      // grant.ts).
      [HOME_RTYPE, HOME_MODEL],
      [SHARE_RTYPE, SHARE_MODEL],
      [GRANT_RTYPE, GRANT_MODEL],
      [
        MAILBOX_RTYPE,
        mailboxModel(this.models, (ch) =>
          this.channels.get(ch)?.persisted && !this.cfg.mailStore
            ? `this peer has no mailStore to keep messages on '${ch}' in`
            : undefined
        ),
      ],
      ...this.models,
    ];
    for (const [rtype, decl] of all)
      this.collections.set(
        rtype,
        new Collection<any>(this, rtype, {
          ...decl,
          // A message has no layers: its channels are for mailboxes to choose.
          ...(decl.message ? { channels: [...MESSAGE_CHANNELS] } : {}),
          instances: decl.instances ?? this.cfg.instances ?? false,
        })
      );
    for (const [rtype, col] of this.collections)
      if (col.stores)
        col.replica.onTouch = (id) => {
          this.repair.touched(rtype, id);
          // Since we said what we hold: the answer doesn't know it.
          for (const leg of this.unsettledLegs)
            if (leg.status === 'active') leg.touched.add(`${rtype}\0${id}`);
        };
    for (const col of this.collections.values())
      for (
        let base = col.cfg.base;
        base !== undefined;
        base = this.models.get(base)?.base
      )
        col.extend(this.collections.get(base)!);
  }

  /** The id of the grant a participant issues its server on its home. */
  private static homeGrantId(peerId: string): string {
    return 'home:' + peerId;
  }

  /** A participant (a tab) lets its server read its home tree: the home
   *  document and every type that has documents, at and below its home. The
   *  server caches that tree while the tab is linked (see syncTabHome), so
   *  what the tab decides in its home (its presence) reaches the server and
   *  the server's other subscribers. */
  private issueHomeGrant(): void {
    const up = this.upstream;
    if (!up) return;
    const types = [...this.collections]
      .filter(([rtype, c]) => c.stores && rtype !== GRANT_RTYPE)
      .map(([rtype]) => rtype);
    this.grantStore.add({
      id: MeshPeer.homeGrantId(this.id),
      grantee: up,
      root: { rtype: HOME_RTYPE, id: this.id },
      types,
      rights: { read: true },
    });
  }

  /** Single-cell sugar: one document of a model with a `value` field. */
  value<V>(
    model: ModelClass<{ id: string; value: V }>,
    id: string
  ): MeshValue<V> {
    return new MeshValue(
      this.collection(model) as unknown as Collection<{ id: string; value: V }>,
      id
    );
  }

  /** The whitelist. Nothing is readable or writable by another participant
   *  without a grant (principle 9). The grants issued here are documents
   *  (grant.ts): writing one through `collection('grant')` does the same. */
  readonly grants = {
    /** Issue a grant (issuer: this peer): writes its document. A grant with
     *  the id of one already issued replaces it, but keeps the key of the
     *  same grantee unless it names one; one that says the same writes
     *  nothing. Returns the id. Throws if it is no valid grant (a type nobody
     *  declared, say). */
    grant: (g: GrantInput): string => {
      const col = this.collection(GRANT_RTYPE);
      const id = g.id ?? uuid();
      const had = col.replica.raw(id) as GrantDoc | undefined;
      const key = g.key ?? (had?.grantee === g.grantee ? had.key : undefined);
      const doc = Object.fromEntries(
        Object.entries({ ...g, id, issuer: this.id, key }).filter(
          ([, v]) => v !== undefined
        )
      ) as GrantDoc;
      const why = this.grantRefusal(doc);
      if (why) throw new Error(`grant '${id}': ${why}`);
      if (deepEqual(col.replica.raw(id), doc)) return id;
      col.set(id, '', doc, { undo: false });
      // (It may have got its key already: pinKeys.)
      const now = col.replica.raw(id) as GrantDoc | undefined;
      if (doc.key === undefined && now?.key !== undefined) doc.key = now.key;
      if (!deepEqual(now, doc))
        throw new Error(`grant '${id}' could not be written`);
      return id;
    },
    /** Take back a grant this peer issued: removes its document. */
    revoke: (id: string): void => {
      if (this.grantStore.isDerived(id)) this.grantStore.remove(id);
      else if (this.grantStore.list().some((g) => g.id === id))
        this.collection(GRANT_RTYPE).remove(id, { undo: false });
    },
    /** The types to name in a grant that is to cover `models` with all that
     *  extend them, or, without any, every type the app declares: a grant
     *  covers exactly the types it lists, so the list is made when it is
     *  issued, and a type declared later isn't in it. */
    types: (...models: readonly (ModelClass | string)[]): string[] => {
      const of = models.map((m) => {
        const t = typeof m === 'string' ? m : modelOf(m).rtype;
        if (!this.models.has(t))
          throw new Error(`type '${t}' is not declared in models`);
        return t;
      });
      return [...this.models]
        .filter(([rtype, m]) => {
          if (m.abstract) return false;
          for (
            let t: string | undefined = rtype;
            t !== undefined;
            t = this.models.get(t)?.base
          )
            if (!of.length || of.includes(t)) return true;
          return false;
        })
        .map(([rtype]) => rtype);
    },
    /** Issue and revoke several grants as one change: peers hear the
     *  result once, after `fn`, and subscriptions are revalidated once (no
     *  window where a revoke-then-grant drops and resends what both cover).
     *  Nested calls join the outer one. Returns what `fn` returns. Observers
     *  (`observe`) still hear each grant and revoke. */
    batch: <T>(fn: () => T): T => {
      let out!: T;
      this.batchGrants(() => {
        out = fn();
      });
      return out;
    },
    list: (): Grant[] => this.grantStore.list(),
    observe: (cb: (grants: Grant[]) => void): (() => void) =>
      this.grantStore.observe(cb),
  };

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
    const why = this.undeclaredIn(sub);
    if (why) throw new Error(`subscribe: ${why}`);
    return new Promise<MeshSubscription>((resolve) => {
      const interest = this.newInterest(sub, resolve);
      const signal = opts?.signal;
      if (signal) {
        const end = () => {
          interest.handle.unsubscribe();
          interest.resolve = undefined;
          resolve(interest.handle);
        };
        if (signal.aborted) return end();
        signal.addEventListener('abort', end, { once: true });
      }
      this.interests.set(interest.id, interest);
      this.reconcileInterest(interest);
    });
  }

  /** Why `sub` can't be: it names a type nobody declared. */
  private undeclaredIn(sub: SubscriptionRequest): string | undefined {
    const named = sub.unit
      ? [sub.unit.rtype, ...(sub.as ?? [])]
      : [...sub.types, ...(sub.root ? [sub.root.rtype] : [])];
    const bad = named.find((t) => !this.collections.has(t));
    if (bad !== undefined) return `unknown-type: '${bad}'`;
    if (sub.unit && !named.some((t) => this.lazyState.onDemand(t)))
      return `no-unit: '${sub.unit.rtype}' is neither lazy nor below a lazy type`;
    return undefined;
  }

  /** An interest and its handle. Unsubscribing ends its legs and forgets
   *  what it held that nothing else covers (see forgetUncovered). */
  private newInterest(
    request: SubscriptionRequest,
    resolve?: (s: MeshSubscription) => void,
    tabHome?: string
  ): Interest {
    const id = uuid();
    const interest: Interest = {
      id,
      request,
      sub: request.unit ? NO_UNIT_YET : request,
      ref: request.unit?.id ?? '',
      auto: false,
      answered: () => this.isAnswered(interest),
      end: () => interest.handle.unsubscribe(),
      legs: new Map(),
      resolve,
      tabHome,
      handle: {
        sub: request,
        sources: () =>
          [...interest.legs.values()]
            .filter((l) => l.status === 'active')
            .map((l) => l.peer),
        unsubscribe: () => {
          if (this.interests.get(id) !== interest) return;
          this.interests.delete(id);
          for (const leg of [...interest.legs.values()])
            this.dropLeg(leg, true);
          this.units.ended(interest);
          if (interest.above) this.mapAbove();
          this.forgetUncovered(interest.sub);
        },
      },
    };
    return interest;
  }

  /** An interest ended: forget what it selected that this peer holds for no
   *  other reason — not its home, not a pending write of its own, and not
   *  selected by another interest that a received read grant covers. */
  private forgetUncovered(sub: SubScope): void {
    const covered = this.coveredNow();
    const out: { rtype: string; id: string }[] = [];
    this.eachHeld(sub, (col, id) => {
      if (this.isKept(col, id) || covered(col.rtype, id)) return;
      out.push({ rtype: col.rtype, id });
    });
    if (out.length) this.forgetDocs(out);
  }

  /** Is a document selected by one of this peer's interests that a received
   *  read grant covers? */
  private coveredNow(): (rtype: string, id: string) => boolean {
    const grants = this.receivedGrants().filter((g) => g.rights.read);
    const interests = [...this.interests.values(), ...this.tabHomes.values()];
    return (rtype, id) => {
      const by = interests.filter((i) => this.selects(i.sub, rtype, id, true));
      if (!by.length) return false;
      if (grants.some((g) => this.covers(g, rtype, id))) return true;
      // A unit below something we don't hold: moved there a moment ago, and
      // its source hasn't said where that is (SubOkMsg.above).
      return (
        by.some((i) => i.sub.bounded) &&
        this.homeKey(rtype, id) === undefined &&
        grants.some((g) => g.types.includes(rtype))
      );
    };
  }

  /** Every document and tombstone this peer holds that `sub` selects. */
  private eachHeld(
    sub: SubScope,
    fn: (col: AnyCollection, id: string, tombstoned: boolean) => void
  ): void {
    for (const [rtype, col] of this.collections) {
      if (!sub.types.includes(rtype)) continue;
      for (const id of col.replica.ids())
        if (this.selects(sub, rtype, id))
          fn(col, id, false);
      for (const t of col.replica.tombstones())
        if (this.selects(sub, rtype, t.id, true))
          fn(col, t.id, true);
    }
  }

  /** Bring an interest's legs in line with its current sources. */
  private reconcileInterest(interest: Interest): void {
    const want = this.sourcesFor(
      interest.sub === NO_UNIT_YET ? null : interest.sub,
      interest.tabHome
    );
    for (const leg of [...interest.legs.values()])
      if (!want.has(leg.peer)) this.dropLeg(leg, true);
    for (const peer of want) {
      if (interest.legs.has(peer)) continue;
      const leg: OutSub = {
        subId: uuid(),
        peer,
        sub: interest.sub,
        interest,
        status: 'pending',
        touched: new Set(),
        since: this.now(),
      };
      this.unsettledLegs.add(leg);
      leg.timer = setTimeout(
        () => this.dropLeg(leg, true),
        this.cfg.subscribeTimeoutMs ?? 10_000
      );
      interest.legs.set(peer, leg);
      this.outSubs.set(leg.subId, leg);
      this.transmit(peer, {
        t: 'sub',
        subId: leg.subId,
        sub: interest.request,
        ...(this.holdsSome(leg) ? { have: true as const } : {}),
      });
    }
  }

  private reconcileInterests(): void {
    for (const interest of this.interests.values())
      this.reconcileInterest(interest);
    for (const interest of this.tabHomes.values())
      this.reconcileInterest(interest);
  }

  private dropLeg(leg: OutSub, tellSource: boolean): void {
    clearTimeout(leg.timer);
    this.unsettledLegs.delete(leg);
    this.outSubs.delete(leg.subId);
    this.repair.ended(leg.subId);
    leg.interest.legs.delete(leg.peer);
    if (!tellSource) return;
    this.transmit(leg.peer, { t: 'unsub', subId: leg.subId });
    const link = this.clocks.get(leg.peer);
    if (link) link.ended.set(this.ping(leg.peer, link), leg.sub);
  }

  /** What `peer` sent before it knew that subscription `sub` ended has all
   *  come: forget that, too. What it sits below is gone already. */
  private forgetLate(sub: SubScope): void {
    this.forgetUncovered(sub);
    const covered = this.coveredNow();
    const out = this.loose(sub)
      .filter(({ col, id }) => !this.isKept(col, id) && !covered(col.rtype, id))
      .map(({ col, id }) => ({ rtype: col.rtype, id }));
    if (out.length) this.forgetDocs(out);
  }

  /** The linked peers that can serve `sub`: those that granted us read on any
   *  of it, and their own participants (who serve on their server's behalf
   *  over a direct link). Another tab of our own server only while its
   *  direct link beats the relay through that server (siblings.ts), and then
   *  only for its messages and lossy values. A grant one of our own participants
   *  issued us (on its home) serves only the interest in that home
   *  (`tabHome`). `sub` null: a unit nobody has placed yet, which anybody may
   *  have that granted us any of what can be in one. */
  private sourcesFor(sub: SubScope | null, tabHome?: string): Set<string> {
    const out = new Set<string>();
    const ownServer = participantServer(this.id);
    // A root we don't hold yet can't be placed here: see subCovered.
    for (const g of this.receivedGrants()) {
      if (this.isOwnParticipant(g.issuer) && g.issuer !== tabHome) continue;
      if (tabHome !== undefined && g.issuer !== tabHome) continue;
      if (
        sub
          ? !this.subCovered([g], sub)
          : !g.rights.read || !g.types.some((t) => this.lazyState.onDemand(t))
      )
        continue;
      for (const peer of this.links.keys()) {
        if (peer === this.id) continue;
        // Not before the link's first clock sample (see ClockState.ready).
        if (!this.clocks.get(peer)?.ready) continue;
        if (this.routes.isSibling(peer) && !this.routes.prefers(peer)) continue;
        if (peer === g.issuer) out.add(peer);
        else if (
          participantServer(peer) === g.issuer &&
          (participantServer(peer) !== ownServer || this.routes.prefers(peer))
        )
          out.add(peer);
      }
    }
    return out;
  }

  status(): MeshStatus {
    return {
      peers: [...this.links.keys()].map((id) => ({ id })),
      incompatible: [...this.incompatible.values()],
      pendingAcks: this.pendingAcks.size,
      // The mesh's own interests (tab homes, shares, units that were read)
      // are not listed.
      subscriptions: [...this.interests.values()]
        .filter((i) => i.share === undefined && !i.auto)
        .map((i) => ({
          sub: i.request,
          sources: i.handle.sources(),
        })),
      direct: Object.fromEntries(
        [...this.directLinks].map(([p, peers]) => [p, [...peers]])
      ),
    };
  }

  // --- direct links: who may dial whom ----------------------------------------
  //
  // A participant links directly to the participants of servers its server
  // shares with (principle 8). Servers know their own participants (their
  // links); they tell each other, and their own participants, in RosterMsg.

  /** Does a grant connect us with server `peer`, either way? */
  private sharesWith(peer: string): boolean {
    if (this.grantStore.for(peer).length) return true;
    return (this.received.get(peer) ?? []).some((g) => g.kind === 'yours');
  }

  /** The roster `peer` gets from us: our own participants if it is a server
   *  we share with; everyone the servers we share with reported if it is one
   *  of our participants; nothing otherwise. */
  private rosterFor(peer: string): RosterMsg {
    if (peer === this.id || this.upstream) return { t: 'roster', peers: [] };
    if (participantServer(peer) === this.id) {
      const out = new Set<string>();
      for (const [server, list] of this.rosters)
        if (this.links.has(server) && this.sharesWith(server))
          for (const p of list) if (participantServer(p) === server) out.add(p);
      // Siblings, when the relay through us costs enough (siblings.ts),
      // with what the relay leg to each costs: the tab weighs its direct
      // link against it.
      let cost: Record<string, number> | undefined;
      if (this.pairs)
        for (const q of this.pairs.wantedFor(peer, this.ownParticipants())) {
          const c = this.pairs.legCost(q);
          if (c === undefined) continue;
          out.add(q);
          (cost ??= {})[q] = c;
        }
      return { t: 'roster', peers: [...out].sort(), ...(cost && { cost }) };
    }
    if (participantServer(peer) !== peer || !this.sharesWith(peer))
      return { t: 'roster', peers: [] };
    return { t: 'roster', peers: this.ownParticipants().sort() };
  }

  /** Our connected participants. */
  private ownParticipants(): string[] {
    return [...this.links.keys()].filter(
      (p) => p !== this.id && participantServer(p) === this.id
    );
  }

  private sendRosters(): void {
    for (const peer of this.links.keys()) {
      const msg = this.rosterFor(peer);
      const key = `${msg.peers.join('\n')}|${JSON.stringify(msg.cost ?? {})}`;
      if (this.rosterSent.get(peer) === key) continue;
      this.rosterSent.set(peer, key);
      this.transmit(peer, msg);
    }
  }

  private handleRoster(senderId: string, msg: RosterMsg): void {
    this.rosters.set(senderId, msg.peers);
    if (senderId === this.upstream) {
      this.routes.setCosts(msg.cost);
      this.reevaluateRoutes();
      this.notifyWanted();
    } else this.sendRosters();
  }

  /** Re-weigh every sibling link against the relay (after an RTT sample or
   *  a new roster); a flipped choice moves subscriptions and link state. */
  private reevaluateRoutes(only?: string): void {
    const up = this.upstream;
    if (!up) return;
    let changed = false;
    for (const peer of only ? [only] : [...this.links.keys()]) {
      if (peer === up || !this.routes.isSibling(peer)) continue;
      if (this.routes.evaluate(peer, this.clockRtt(peer), this.clockRtt(up)))
        changed = true;
    }
    if (!changed) return;
    this.reconcileInterests();
    this.announceLinks();
    this.notifyStatus();
  }

  /** Server: we passed messages or lossy values from `a` on to `b`; two of our own
   *  participants streaming through us may be worth a direct link. */
  private noteRelay(a: string, b: string): void {
    if (!this.pairs || a === b) return;
    if (a === this.id || b === this.id) return;
    if (participantServer(a) !== this.id || participantServer(b) !== this.id)
      return;
    if (this.pairs.noteRelay(a, b)) this.sendRosters();
  }

  /** Tab: we exchanged traffic with `peer` (any path), which keeps a
   *  sibling link from going idle. */
  private noteSiblingTraffic(peer: string): void {
    if (this.routes.isSibling(peer)) this.routes.noteTraffic(peer);
  }

  /** Who we may link to directly: what our server reported. */
  private wanted(): string[] {
    const up = this.upstream;
    return up ? (this.rosters.get(up) ?? []) : [];
  }

  private notifyWanted(): void {
    const peers = this.wanted();
    for (const cb of [...this.wantedObservers]) cb(peers);
  }

  /** Pass link-setup data toward `msg.to`. Only the participant itself or its
   *  own server vouches for `from`; our own server is trusted to have checked. */
  private routeSignal(msg: SignalMsg, senderId?: string): void {
    if (senderId !== undefined) {
      const vouched =
        senderId === msg.from ||
        senderId === participantServer(msg.from) ||
        senderId === this.upstream;
      if (!vouched) return;
    }
    if (msg.to === this.id) {
      for (const cb of [...this.signalObservers]) cb(msg.from, msg.data);
      return;
    }
    const hop = this.nextHop(msg.to, senderId);
    if (hop) this.transmit(hop, msg);
  }

  // --- undo / redo ------------------------------------------------------------
  //
  // Per-peer, committed-only. Every committed write this peer authors logs a
  // { before, after } entry (see localWrite). `undo()` re-emits the inverse as
  // a fresh committed write — so propagation, persistence, and collaboration-
  // safety fall out of the normal write path + HLC LWW, with no bespoke
  // protocol. Writes to other channels are never logged (the commit is the
  // action boundary), so gizmo-drag coalescing is a non-issue.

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
    const run = (): T => {
      if (this.currentGroup) return fn(); // nested: join the open action
      const group: UndoGroup = { entries: [], placed: false };
      this.currentGroup = group;
      try {
        return fn();
      } finally {
        this.currentGroup = null;
      }
    };
    const out = this.currentSet ? run() : this.runLocalSet(run);
    if (!(out instanceof Promise)) return out;
    const mark = {};
    this.unfinished.add(mark);
    return out.finally(() => this.unfinished.delete(mark)) as T;
  }

  /** `w` is made while the function of a batch goes on: after an `await` in it,
   *  most likely. Said once for each batch. */
  private warnUnbatched(rtype: string, w: LocalWrite): void {
    if (!this.unfinished.size || this.currentSet || w.hydrateV) return;
    if (!this.channels.get(w.channel)?.persisted) return;
    this.unfinished.clear();
    console.warn(
      `[mesh] ${rtype} '${w.id}' was written while an async batch() was waiting: what a batch writes after an await is not part of it (not decided with it, and an undo step of its own)`
    );
  }

  // --- outcomes ---------------------------------------------------------------------

  /** Called for every write of this peer's own that doesn't end `acked` or
   *  `unguarded`, and for every message a mailbox refuses, unless it was made with
   *  `quiet`. While there is no observer, refused writes are logged as errors. */
  onOutcome(
    cb: (outcome: ReportedOutcome, write: WriteInfo) => void
  ): () => void {
    const own = (o: ReportedOutcome, w: WriteInfo) => cb(o, w);
    this.outcomeObservers.add(own);
    return () => {
      this.outcomeObservers.delete(own);
    };
  }

  private reportOutcome(o: WriteOutcome, w: WriteInfo): void {
    if (o.status === 'acked' || o.status === 'unguarded') return;
    for (const cb of [...this.outcomeObservers])
      try {
        cb(o, w);
      } catch (e) {
        console.error('[mesh] onOutcome callback failed:', e);
      }
    if (this.outcomeObservers.size || o.status === 'corrected') return;
    const why = o.status === 'reverted' ? 'no answer from its home' : o.reason;
    const at = w.path ? ` ${w.path}` : w.mailbox ? ` to '${w.mailbox}'` : '';
    console.error(
      `[mesh] ${w.replay ?? 'write'} refused: ${why} (${w.op} ${w.rtype} '${w.id}'${at})`
    );
  }

  private watch(h: WriteHandle, w: WriteInfo): void {
    // (One that throws late is the caller's.)
    h.ack.then(
      (o) => this.reportOutcome(o, w),
      () => {}
    );
  }

  private infoOf(rtype: string, w: LocalWrite): WriteInfo {
    const one =
      w.op === 'fields' && (w.data as FieldWrite[]).length === 1
        ? (w.data as FieldWrite[])[0].path
        : undefined;
    const path = w.path ?? one;
    return {
      rtype,
      id: w.id,
      ...(path ? { path } : {}),
      op: w.op === 'fields' || w.op === 'layer' ? 'patch' : w.op,
      channel: w.channel,
      ...(this.replayMode === 'none' ? {} : { replay: this.replayMode }),
    };
  }

  /** PeerCore: a write refused before it is one. */
  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle {
    const h = done({ status: 'rejected', reason });
    if (!w.quiet) this.watch(h, this.infoOf(rtype, w));
    return h;
  }

  // --- sets -------------------------------------------------------------------------

  private openPart(batch: OpenBatch, after: (() => void)[] = []): OpenSet {
    const part: OpenSet = {
      batch,
      entries: [],
      settles: [],
      undos: [],
      after,
      envs: new Set(),
      kept: [],
      replayed: new Set(),
    };
    batch.parts.push(part);
    this.txParts.push(part);
    return part;
  }

  /** The set of the open batch that `w` is in, by the home of its document: of
   *  where it goes, if it is new. `lost`: no home is known, so whatever refuses
   *  it refuses the batch. Undefined: refused already, with what it belongs to. */
  private partFor(
    batch: OpenBatch,
    col: AnyCollection,
    w: LocalWrite
  ): { part: OpenSet; lost: boolean } | { refused: string } {
    if (batch.failed !== undefined) return { refused: batch.failed };
    let ref: NodeRef = { rtype: col.rtype, id: w.id };
    if (!this.index.has(w.id) && (w.op === 'upsert' || w.op === 'restore')) {
      const { parent, before, after } = w.at ?? {};
      ref = w.place?.parent ??
        parent ??
        this.index.parentRefOf(before ?? after ?? '') ?? {
          rtype: HOME_RTYPE,
          id: this.id,
        };
    }
    const known = this.partHome(ref.rtype, ref.id);
    const lost = known === undefined && !this.index.has(ref.id);
    // Below, or to, what a refused set had created.
    const failed = batch.parts.find((p) => p.failed !== undefined)?.failed;
    if (lost && failed !== undefined) return { refused: failed };
    return {
      part: this.partOfHome(batch, known ?? this.deciderFor(col)),
      lost,
    };
  }

  /** The home of a document as a set's `decider`; of one just removed, the
   *  home it had. */
  private partHome(rtype: string, id: string): string | undefined {
    const home = this.homeOf(rtype, id) ?? this.knownHome(rtype, id);
    return home === this.id ? 'self' : home;
  }

  private partOfHome(batch: OpenBatch, home: string): OpenSet {
    const tap = this.inTap && home !== 'self';
    const part =
      batch.parts.find((p) => p.decider === home && !!p.tap === tap) ??
      batch.parts.find((p) => p.decider === undefined) ??
      this.openPart(batch);
    part.decider = home;
    if (tap) part.tap = true;
    return part;
  }

  /** Run the taps for a write this peer decides, in the open set if there is one. */
  private runSetTaps(
    col: AnyCollection,
    change: Parameters<AnyCollection['runTaps']>[0]
  ): void {
    const outer = this.inTap;
    this.inTap = this.currentSet !== null;
    try {
      col.runTaps(change);
    } finally {
      this.inTap = outer;
    }
  }

  /** Refuse all sets of a batch. */
  private failBatch(batch: OpenBatch, reason: string): void {
    batch.failed ??= reason;
    for (const p of [...batch.parts].reverse()) this.failSet(p, reason);
  }

  /** Why the part this peer decides was refused, if so. */
  private ownRefusal(batch: OpenBatch): string | undefined {
    return (
      batch.failed ?? batch.parts.find((p) => p.decider === 'self')?.failed
    );
  }

  /** Run `fn` with a local set open (see `batch`), inside a tx scope and
   *  `MeshPeerConfig.commitSet`: close it — or roll it back — when `fn`
   *  returns, then run its `afterCommit` callbacks. */
  private runLocalSet<T>(fn: () => T): T {
    let after: (() => void)[] = [];
    try {
      return this.txScope(() => {
        const batch: OpenBatch = { parts: [], mark: this.txMark() };
        const outer = this.currentSet;
        this.currentSet = this.openPart(batch);
        let result: T | undefined;
        let threw = false;
        let error: unknown;
        try {
          this.commitSet(() => {
            try {
              result = fn();
            } catch (e) {
              threw = true;
              error = e;
            }
            const why = this.ownRefusal(batch);
            if (why !== undefined) throw new SetRefused(why);
          });
        } catch (e) {
          if (!(e instanceof SetRefused)) {
            // Only what this peer decides was to be committed here.
            const own = batch.parts.find((p) => p.decider === 'self');
            if (own) this.failSet(own, errMsg(e));
            else this.failBatch(batch, errMsg(e));
          }
        } finally {
          this.currentSet = outer;
        }
        after = this.closeBatch(batch);
        if (threw) throw error;
        return result as T;
      });
    } finally {
      for (const f of after) this.runAfter(f);
      this.flushGrants();
      this.flushShares();
    }
  }

  private commitSet(apply: () => void): void {
    if (this.cfg.commitSet) this.cfg.commitSet(apply);
    else apply();
  }

  /** Close every set of the batch that wasn't refused. */
  private closeBatch({ parts }: OpenBatch): (() => void)[] {
    // A home gets one set, of what the batch and its taps wrote there.
    for (const p of parts) {
      if (!p.tap || p.failed !== undefined) continue;
      const own = parts.find(
        (o) => !o.tap && o.decider === p.decider && o.failed === undefined
      );
      if (!own) continue;
      for (const env of p.envs) own.envs.add(env);
      p.envs.clear();
    }
    return parts.flatMap((p) => (p.failed === undefined ? this.closeSet(p) : []));
  }

  /** A set is in: give out the outcomes of its local writes this peer
   *  decided (logging their undo entries). Returns its `afterCommit`
   *  callbacks. */
  private closeSet(set: OpenSet): (() => void)[] {
    // Where the action left its documents: a later write of the set may have
    // changed who sits beside an earlier one.
    for (const u of set.undos) u.end = this.spotOf(u.rtype, u.id);
    this.spreadAfter(set);
    for (const s of set.settles) {
      if (s.undo) this.pushUndo(s.undo, s.undoGroup);
      s.resolve(s.outcome);
    }
    set.settles = [];
    return set.after;
  }

  /** Refuse an open set: roll back every write of it applied here (newest
   *  first), drop its pending acks, take what it queued in `txOut` back out,
   *  and settle its local writes `rejected` with `reason`. Later writes of
   *  the set are refused as they come. */
  private failSet(set: OpenSet, reason: string): void {
    if (set.failed !== undefined) return;
    set.failed = reason;
    if (set.decider === 'self')
      for (const p of set.batch.parts) if (p.tap) this.failSet(p, reason);
    // Another set of the batch for the same home may have written to the same
    // documents, before or after: that stays.
    const others = set.batch.parts
      .filter((p) => p !== set && p.failed === undefined)
      .flatMap((p) => p.entries);
    // What the set put on other channels isn't part of it, but goes with a
    // document it created. Who has it, asked while it is placed.
    const looseNow = () =>
      set.entries
        .filter((e) => e.pre.doc === undefined)
        .flatMap((e) => this.unackedBelow(e.id).map((d) => ({ ...d, under: e })));
    const had = new Map(
      looseNow().map((d) => [
        d.id,
        this.holders(this.collections.get(d.rtype)!, d.id),
      ])
    );
    const pending: PendingAck[] = [];
    const taken = new Set<SetEntry>();
    for (let i = set.entries.length - 1; i >= 0; i--) {
      const e = set.entries[i];
      if (taken.has(e)) continue;
      if (e.opId !== undefined) {
        const p = this.pendingAcks.get(e.opId);
        if (p) {
          clearTimeout(p.timer);
          this.pendingAcks.delete(e.opId);
          pending.push(p);
          const all = [e, ...(p.carried ?? [])];
          if (others.some((o) => all.some((x) => x.id === o.id))) {
            this.takeOutWrite(p, others);
            for (const x of all) taken.add(x);
            continue;
          }
        }
      }
      this.restoreEntry(e, true);
    }
    for (const { rtype, id, under } of looseNow()) {
      if (under.col.replica.has(under.id)) continue;
      this.forgetDocs([{ rtype, id }]);
      if (!this.upstream)
        for (const p of had.get(id) ??
          [...this.inSubs.keys()].filter((p) => this.isOwnParticipant(p)))
          this.transmit(p, { t: 'drop', docs: [{ rtype, id }], refused: true });
    }
    for (const p of pending.reverse())
      p.resolve({ status: 'rejected', reason, current: p.col.get(p.id) });
    for (const s of set.settles) s.resolve({ status: 'rejected', reason });
    // Nothing went, so nothing is kept for an undo.
    for (const key of set.kept.splice(0)) this.dropRemoved(key);
    set.entries = [];
    set.settles = [];
    set.after = [];
    this.txTruncate(set.batch.mark, set.envs);
    set.envs.clear();
  }

  /** Take back a write of a refused set, with what it carried along, but not
   *  what another set of the batch wrote to the same documents (`others`). */
  private takeOutWrite(p: PendingAck, others: readonly SetEntry[]): void {
    this.revertPending(p);
    this.revertCarried(p.carried ?? []);
    // What those go back to, if they are refused too, has changed.
    for (const o of others) {
      const w = o.opId === undefined ? undefined : this.pendingAcks.get(o.opId);
      if (w)
        Object.assign(o, { pre: w.pre, unplace: w.unplace, preTomb: w.preTomb });
    }
  }

  /** Put a document back as it was before a write of a refused set. */
  private restoreEntry(e: SetEntry, exact = false): void {
    if (e.pre.doc !== undefined && this.idTaken(e.col, e.id, this.id)) return;
    const preChain = e.col.ancestorChain(e.id);
    const moved = e.pre.place && this.beginMove(e.col.rtype, e.id, e.pre.place);
    const restored = e.col.replica.restoreState(
      e.id,
      e.pre,
      { origin: this.id, channel: e.channel },
      exact
    );
    this.replaceRestored(e.col, e.id, e.unplace, e.preTomb);
    this.notifyLater(() => e.col.notify(restored, preChain));
    moved?.(restored);
  }

  /** After a write was taken back (`restoreState`): place the document as
   *  it now is. Back to a tombstone, the index entry the write created goes
   *  (`unplace`) and the tombstone's recorded place comes back (`preTomb`,
   *  which applying the write cleared). */
  private replaceRestored(
    col: AnyCollection,
    id: string,
    unplace: boolean | undefined,
    preTomb: TombPlace | undefined
  ): void {
    const doc = col.replica.raw(id);
    const place = col.replica.placeOf(id);
    if (doc !== undefined && place) this.indexUpsert(col.rtype, id, place);
    else {
      if (unplace && this.index.rtypeOf(id) === col.rtype) this.indexRemove(id);
      if (preTomb && col.replica.isTombstoned(id)) {
        if (preTomb.chain) this.tombChains.set(id, preTomb.chain);
        if (preTomb.hadHome) this.tombHomes.set(id, preTomb.home);
      }
    }
    if (col.cfg.mountOf) this.noteMount(col.rtype, id, doc);
    if (col.rtype === GRANT_RTYPE) this.noteGrant(id);
  }

  /** Where a removed `id` sits now (see TombPlace). */
  private tombPlace(id: string): TombPlace | undefined {
    const chain = this.tombChains.get(id);
    const hadHome = this.tombHomes.has(id);
    if (!chain && !hadHome) return undefined;
    return { chain, home: this.tombHomes.get(id), hadHome };
  }

  /** Run `fn` once the set being committed on this peer is in (all of its
   *  taps succeeded); dropped if the set is refused. Outside a set, runs at
   *  once. For side effects of a write that must not happen for a write
   *  that doesn't stand (see ValidateContext.afterCommit). */
  afterCommit(fn: () => void): void {
    const q = this.currentSet?.after ?? this.afterQueue;
    if (q) q.push(fn);
    else this.runAfter(fn);
  }

  private runAfter(fn: () => void): void {
    try {
      fn();
    } catch (e) {
      console.error('[mesh] afterCommit callback failed:', e);
    }
  }

  /** Run `fn`, holding back every op it sends; when it returns, each
   *  recipient gets its ops in order, as one message for each set (see
   *  byPart). Nested scopes join the outer one. Writes still apply locally as
   *  they are issued. Only what `fn` issues synchronously is held: a write
   *  after an `await` goes on its own. */
  private txScope<T>(fn: () => T): T {
    if (this.txOut) return fn();
    const out = new Map<string, OpEnvelope[]>();
    this.txOut = out;
    try {
      return fn();
    } finally {
      this.txOut = null;
      const parts = this.txParts.splice(0);
      const msgs = [...out].flatMap(([peer, ops]) =>
        this.byPart(ops, parts).map((some) => [peer, some] as const)
      );
      // Signed as they go out: what is one message is one signature.
      for (const [peer, ops] of msgs)
        this.signMine(ops, peer);
      for (const [peer, ops] of msgs)
        if (ops.length > 1) this.transmit(peer, { t: 'tx', ops });
        else for (const op of ops) this.transmit(peer, op);
      for (const fn of this.txThen.splice(0)) fn();
    }
  }

  /** `ops` as the messages they make: one for each set among `parts`. What is in
   *  none goes along with the set of its own home; what belongs to another
   *  home goes apart, since a home that refuses a message takes nothing of it. */
  private byPart(ops: OpEnvelope[], parts: readonly OpenSet[]): OpEnvelope[][] {
    if (ops.length < 2) return [ops];
    const own = ops.map((op) => parts.find((p) => p.envs.has(op)));
    const here = [...new Set(own)].filter((p) => p !== undefined);
    if (!here.length) return [ops];
    const out = new Map<OpenSet | undefined, OpEnvelope[]>();
    ops.forEach((op, i) => {
      let to = own[i];
      if (!to) {
        const home = this.partHome(op.rtype, op.id);
        to = here.find((p) => p.decider === home);
      }
      const list = out.get(to);
      if (list) list.push(op);
      else out.set(to, [op]);
    });
    return [...out.values()];
  }

  /** Run `fn` once what the open tx scope queued is out; without one, now. */
  private afterTx(fn: () => void): void {
    if (this.txOut) this.txThen.push(fn);
    else fn();
  }

  /** How much is queued in the open tx scope, per recipient. */
  private txMark(): Map<string, number> | null {
    if (!this.txOut) return null;
    return new Map([...this.txOut].map(([peer, ops]) => [peer, ops.length]));
  }

  /** Take back out of the open tx scope the envelopes in `envs` that were
   *  queued after `mark`; what else was queued since stays. */
  private txTruncate(
    mark: Map<string, number> | null,
    envs: Set<OpEnvelope>
  ): void {
    if (!this.txOut || !envs.size) return;
    for (const [peer, ops] of [...this.txOut]) {
      const keep = mark?.get(peer) ?? 0;
      const rest = ops.slice(keep).filter((env) => !envs.has(env));
      ops.length = keep;
      ops.push(...rest);
      if (!ops.length) this.txOut.delete(peer);
    }
  }

  /** Take out of the open tx scope what was queued after `mark`. Returns a
   *  function that queues it again, up to a later mark (none: the rest). */
  private txHold(
    mark: Map<string, number> | null
  ): (upTo?: Map<string, number> | null) => void {
    const out = this.txOut;
    if (!out) return () => {};
    const held = [...out].map(([peer, ops]) => {
      const from = mark?.get(peer) ?? 0;
      return { peer, from, ops: ops.splice(from) };
    });
    for (const { peer } of held) if (!out.get(peer)!.length) out.delete(peer);
    return (upTo) => {
      for (const h of held) {
        const n = upTo ? (upTo.get(h.peer) ?? 0) - h.from : h.ops.length;
        if (n <= 0) continue;
        const ops = h.ops.splice(0, n);
        h.from += ops.length;
        if (!ops.length) continue;
        const list = out.get(h.peer);
        if (list) list.push(...ops);
        else out.set(h.peer, ops);
      }
    };
  }

  /** PeerCore: run an observer notification now, or once the tx being
   *  applied is all in. */
  notifyLater(fn: () => void): void {
    if (this.heldNotes) this.heldNotes.push(fn);
    else fn();
  }

  /** `rootId` and everything under it in the (cross-type) containment tree,
   *  children before parents. */
  private postOrder(rootId: string): string[] {
    const order: string[] = [];
    const seen = new Set<string>();
    const walk = (id: string): void => {
      if (seen.has(id)) return;
      seen.add(id);
      for (const c of this.index.childrenOf(id)) walk(c);
      order.push(id);
    };
    walk(rootId);
    return order;
  }

  /** Log a step that isn't a document write (see {@link UndoStep}) into the
   *  open batch's action, or as an action of its own. */
  recordUndoStep(step: UndoStep): void {
    this.pushUndo(step, this.currentGroup);
  }

  canUndo(): boolean {
    return this.undoStack.length > 0;
  }

  canRedo(): boolean {
    return this.redoStack.length > 0;
  }

  undoStatus(): UndoStatus {
    return { canUndo: this.canUndo(), canRedo: this.canRedo() };
  }

  /** Re-emit the inverse of this peer's last committed action as a fresh
   *  committed write. Returns false when there's nothing to undo, the target
   *  collection is gone, or (guarded policy) a collaborator has since changed
   *  the doc — in which case the action is consumed without applying. True also
   *  when what it changed isn't here any more: then it is brought in first, and
   *  what fails after that is reported (see onOutcome). */
  undo(): boolean {
    return this.step('undo');
  }

  /** Re-apply the last undone action (forward direction). Same policy gate as
   *  `undo`, checked against the value the undo restored. */
  redo(): boolean {
    return this.step('redo');
  }

  private step(mode: 'undo' | 'redo'): boolean {
    const [stack, other] =
      mode === 'undo'
        ? [this.undoStack, this.redoStack]
        : [this.redoStack, this.undoStack];
    const group = stack.pop();
    if (!group) return false;
    if (
      this.steps.length ||
      this.awayFor(mode, group).length ||
      this.recallFor(mode, group).length
    ) {
      // (Steps go in the order they were asked for.)
      other.push(group);
      this.steps.push({ mode, group });
      if (this.steps.length === 1) void this.runSteps();
      this.notifyUndoObservers();
      return true;
    }
    const ok =
      this.stepAllowed(mode, group) && this.replay(mode, group) === undefined;
    if (ok) other.push(group);
    this.notifyUndoObservers();
    return ok;
  }

  /** Undos and redos that wait for documents to come in. */
  private readonly steps: { mode: 'undo' | 'redo'; group: UndoGroup }[] = [];

  private async runSteps(): Promise<void> {
    for (let next = this.steps[0]; next; next = this.steps[0]) {
      const { mode, group } = next;
      let why = await this.bringIn([
        ...this.awayFor(mode, group).map((r) => this.lazyFind([r.rtype], r.id)),
        ...this.recallFor(mode, group).map((e) => this.recall(e, e.removal)),
      ]);
      // (The history was cleared meanwhile.)
      if (this.closed || this.steps[0] !== next) return;
      if (why === undefined && !this.stepAllowed(mode, group))
        why = 'changed since';
      if (why !== undefined) this.reportStep(mode, group, why);
      else why = this.replay(mode, group);
      this.steps.shift();
      if (why === undefined) continue;
      // Nor is there anything to take back of it.
      for (let i = this.steps.length - 1; i >= 0; i--)
        if (this.steps[i].group === group) this.steps.splice(i, 1);
      this.dropStep(group);
    }
  }

  /** An undo (redo) that waited came to nothing before it wrote anything: told
   *  as the first write it would have made. */
  private reportStep(
    mode: 'undo' | 'redo',
    { entries }: UndoGroup,
    reason: string
  ): void {
    const all = entries.filter((e): e is UndoEntry => 'rtype' in e);
    const e = mode === 'undo' ? all[all.length - 1] : all[0];
    if (!e) return;
    const back = mode === 'undo';
    const op =
      e.op === 'modified'
        ? 'patch'
        : e.op === 'removed'
          ? back ? 'restore' : 'remove'
          : back ? (e.unsaved ? 'unsave' : 'remove') : 'upsert';
    const channel = this.collections.get(e.rtype)?.order.main ?? '';
    this.reportOutcome(
      { status: 'rejected', reason },
      { rtype: e.rtype, id: e.id, op, channel, replay: mode }
    );
  }

  /** What undoing (redoing) `group` needs here and isn't: documents of units
   *  let go since, or unloaded. */
  private awayFor(mode: 'undo' | 'redo', group: UndoGroup): NodeRef[] {
    const out = new Map<string, NodeRef>();
    const need = (ref: NodeRef | null | undefined): void => {
      if (!ref || this.index.has(ref.id)) return;
      const { rtype, id } = ref;
      if (this.lazyUnknown(rtype, id) || this.toSubscribe([rtype], id, false).length)
        out.set(id, { rtype, id });
    };
    for (const e of group.entries) {
      if ('undo' in e) continue;
      const undo = mode === 'undo';
      const absent = undo ? e.op === 'removed' : e.op === 'created' && !e.unsaved;
      // One that is put back needs what it goes below.
      need(absent ? (undo ? e.from : e.to)?.place.parent : e);
    }
    return [...out.values()];
  }

  /** The removals undoing `group` takes back of which only this peer's storage
   *  has everything. */
  private recallFor(mode: 'undo' | 'redo', group: UndoGroup): UndoEntry[] {
    if (mode === 'redo' || !this.cfg.loader?.removed) return [];
    return group.entries.filter(
      (e): e is UndoEntry =>
        'rtype' in e &&
        e.op === 'removed' &&
        !!this.removedTrees.get(removalKey(e.id, e.removal))?.partial
    );
  }

  /** Wait for `loads`. Why not, if one fails. */
  private async bringIn(
    loads: (Promise<void> | undefined)[]
  ): Promise<string | undefined> {
    if (!loads.length) return undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        Promise.all(loads).then(() => undefined),
        new Promise<string>((resolve) => {
          timer = setTimeout(
            () => resolve('its documents could not be fetched'),
            this.cfg.subscribeTimeoutMs ?? 10_000
          );
        }),
      ]);
    } catch (e) {
      return errMsg(e);
    } finally {
      clearTimeout(timer);
    }
  }

  /** The policy is checked on the action's net effect, not on every write: one
   *  that touched a document twice leaves only its final value there. (Mirrored
   *  for redo: the value before it is the first entry's.) */
  private stepAllowed(mode: 'undo' | 'redo', group: UndoGroup): boolean {
    return this.groupPolicyAllows(
      group.entries.map(resolveEntry(this.collections)),
      mode === 'undo' ? 'last' : 'first'
    );
  }

  /** Drop the whole undo/redo history (e.g. on project/scene switch). */
  clearUndoHistory(): void {
    if (!this.undoStack.length && !this.redoStack.length) return;
    this.steps.length = 0;
    this.undoStack.length = 0;
    this.redoStack.length = 0;
    this.notifyUndoObservers();
  }

  /** Fire on every change to `canUndo`/`canRedo` (button enablement). */
  onUndoChange(cb: (s: UndoStatus) => void): () => void {
    this.undoObservers.push(cb);
    return () => {
      const i = this.undoObservers.indexOf(cb);
      if (i >= 0) this.undoObservers.splice(i, 1);
    };
  }

  /** Log one confirmed write into its action. A group reaches the stack on its
   *  first confirmed write, so a batch whose writes all fail leaves no action;
   *  later writes of the same batch append to the group already in place. */
  private pushUndo(
    entry: UndoEntry | UndoStep,
    group?: UndoGroup | null
  ): void {
    let g: UndoGroup = group ?? { entries: [], placed: false };
    // Undone before another home had confirmed its part of it: that is a step
    // of its own, and what was undone can still be redone.
    if (this.redoStack.includes(g)) {
      if (!g.rest || !this.undoStack.includes(g.rest)) {
        g.rest = { entries: [], placed: true };
        this.undoStack.push(g.rest);
      }
      g = g.rest;
    }
    g.entries.push(entry);
    if (!g.placed) {
      g.placed = true;
      this.undoStack.push(g);
      if (this.undoStack.length > this.undoDepth) this.undoStack.shift();
      // A new action invalidates the redo future — but only when the action
      // starts, not on every write that joins it.
      this.redoStack.length = 0;
    }
    this.notifyUndoObservers();
  }

  /** Issue the writes that undo or redo `group`, for each home all or none: a
   *  partly applied action would leave a state nobody made (half a subtree
   *  restored). Why not, if none was accepted here; what a home refuses comes
   *  later (replayRefused). */
  private replay(
    mode: 'undo' | 'redo',
    group: UndoGroup
  ): string | undefined {
    const resolved = group.entries.map(resolveEntry(this.collections));
    // Children were removed before their parent, which has to be back first.
    if (mode === 'undo') resolved.reverse();
    this.replayMode = mode;
    let batch!: OpenBatch;
    try {
      // An action travels back as it went out: one set for each home.
      this.runLocalSet(() => {
        batch = this.currentSet!.batch;
        for (const r of resolved) {
          this.replaying = { group, entry: r.e };
          if (r.step) r.step[mode]();
          else if (mode === 'undo') this.applyInverse(r.col!, r.e!);
          else this.applyForward(r.col!, r.e!);
        }
      });
    } finally {
      this.replayMode = 'none';
      this.replaying = undefined;
    }
    const refused = batch.parts.filter((p) => p.failed !== undefined);
    if (batch.failed !== undefined || refused.length === batch.parts.length)
      return batch.failed ?? refused[0]?.failed;
    for (const p of refused) this.forgetReplayed(group, p);
    return undefined;
  }

  /** A home refused to undo (or redo) its part of an action: there is nothing
   *  to redo (or undo) of that then. */
  private replayRefused({ group, part }: Replayed): void {
    this.forgetReplayed(group, part);
    if (!group.entries.some((e) => !('undo' in e))) this.dropStep(group);
  }

  private forgetReplayed(group: UndoGroup, { replayed }: OpenSet): void {
    group.entries = group.entries.filter((e) => !replayed.has(e as UndoEntry));
  }

  /** Take `group` off the history. What had put it there? */
  private dropStep(group: UndoGroup): 'undo' | 'redo' | undefined {
    for (const [stack, what] of [
      [this.redoStack, 'undo'],
      [this.undoStack, 'redo'],
    ] as const) {
      const i = stack.indexOf(group);
      if (i < 0) continue;
      stack.splice(i, 1);
      this.notifyUndoObservers();
      return what;
    }
    return undefined;
  }

  /** created → remove; removed/modified → restore the prior committed doc. */
  private applyInverse(col: AnyCollection, e: UndoEntry): void {
    if (e.op === 'created' && e.unsaved) this.undoSave(col, e, e.unsaved);
    else if (e.op === 'created') col.remove(e.id);
    else if (e.op === 'removed')
      this.localWrite(col, {
        op: 'restore',
        id: e.id,
        channel: col.order.main!,
        docs: e.docs,
        data: e.removal,
        place: e.from && this.placeAt(e.id, e.from),
      });
    else this.putBack(col, e.id, e.after, e.before, e.to, e.from);
  }

  /** A saved document goes back to what it was before (see unsave). */
  private undoSave(
    col: AnyCollection,
    e: UndoEntry,
    { base, by, doc }: NonNullable<UndoEntry['unsaved']>
  ): void {
    if (this.channels.get(base)!.local) {
      // Only this peer had it.
      const place = col.replica.placeOf(e.id);
      col.remove(e.id);
      this.localWrite(col, {
        op: 'upsert',
        id: e.id,
        data: doc,
        channel: base,
        place,
      });
      return;
    }
    const data: UnsaveRequest = { base, by, writes: fieldWrites(e.after, doc) };
    this.localWrite(col, {
      op: 'unsave',
      id: e.id,
      channel: col.order.main!,
      data,
    });
  }

  /** created/modified → re-apply the new doc; removed → remove again. */
  private applyForward(col: AnyCollection, e: UndoEntry): void {
    if (e.op === 'removed') {
      e.docs = this.removedDocs(col, e.id);
      col.remove(e.id);
      e.removal = col.replica.captureState(e.id).tomb?.v;
    } else if (e.op === 'created') {
      const now = e.unsaved && col.replica.raw(e.id);
      if (e.unsaved && now) {
        // Saved again as it is by now, with what the save changed.
        let data: unknown = now;
        for (const w of fieldWrites(e.unsaved.doc, e.after))
          data = w.gone ? deletePath(data, w.path) : setPath(data, w.path, w.value);
        e.unsaved = {
          base: col.baseOf(e.id),
          by: col.replica.creatorOf(e.id)?.by ?? e.unsaved.by,
          doc: now,
        };
        e.after = data;
      }
      this.localWrite(col, {
        op: 'upsert',
        id: e.id,
        data: e.after,
        channel: col.order.main!,
        place: e.to && this.placeAt(e.id, e.to),
      });
    } else this.putBack(col, e.id, e.before, e.after, e.from, e.to);
  }

  /** Turn what the replayed write changed back (or forward again): only the
   *  fields it wrote, and the place if it moved the document (`cur` is where
   *  it left it). What others wrote since stays. */
  private putBack(
    col: AnyCollection,
    id: string,
    from: unknown,
    to: unknown,
    cur: Spot | undefined,
    back: Spot | undefined
  ): void {
    const channel = col.order.main!;
    const data = fieldWrites(from, to);
    if (data.length) this.localWrite(col, { op: 'fields', id, data, channel });
    if (
      !back ||
      !cur ||
      (cur.place.parent?.id === back.place.parent?.id &&
        cur.place.order === back.place.order)
    )
      return;
    const place = this.placeAt(id, back);
    const now = col.replica.placeOf(id);
    if (now?.parent?.id !== place.parent?.id || now?.order !== place.order)
      this.localWrite(col, { op: 'move', id, channel, place });
  }

  /** Guarded policy for a whole action: what it wrote must still stand,
   *  field by field, for every document it touched; what others wrote beside
   *  it doesn't matter. `edge` picks which end of the action to compare —
   *  'last' (undo: as the action left it) or 'first' (redo: as it was before
   *  the action) — so the states it passed through never count. 'naive'
   *  always applies. */
  private groupPolicyAllows(
    resolved: Resolved[],
    edge: 'first' | 'last'
  ): boolean {
    const byDoc = new Map<string, UndoEntry[]>();
    const keyOf = (d: NodeRef) => `${d.rtype}\0${d.id}`;
    const touched = new Set(resolved.flatMap(({ e }) => (e ? [keyOf(e)] : [])));
    for (const { e, col } of resolved) {
      if (!e) continue; // a step: never checked
      if (!col) return false;
      // What a removal took along is gone by this action too.
      const along = (e.op === 'removed' ? (e.docs ?? []) : [])
        .filter((d) => d.id !== e.id && touched.has(keyOf(d)))
        .map(({ rtype, id, doc }): UndoEntry => {
          return { rtype, id, op: 'removed', before: doc, after: undefined };
        });
      for (const x of [...along, e]) {
        const list = byDoc.get(keyOf(x));
        if (list) list.push(x);
        else byDoc.set(keyOf(x), [x]);
      }
    }
    if (this.undoPolicy !== 'guarded') return true;
    const mine = new Set([...byDoc.values()].map(([e]) => e.id));
    for (const entries of byDoc.values()) {
      const last = edge === 'last';
      const e = entries[last ? entries.length - 1 : 0];
      const left = last ? e.after : e.before;
      const col = this.collections.get(e.rtype)!;
      // Before its save, a document counts as not there.
      const unsaved = !last && !!e.unsaved && !col.isSaved(e.id);
      const now = unsaved ? undefined : col.replica.raw(e.id);
      if (left === undefined || now === undefined) {
        if (left !== now) return false;
        continue;
      }
      for (const x of entries)
        for (const { path } of fieldWrites(x.before ?? {}, x.after ?? {}))
          if (!deepEqual(getPath(now, path), getPath(left, path))) return false;
      // Somebody else has moved it since.
      const ends = [entries[0].from, entries[entries.length - 1].end];
      const [was, is] = last ? ends : ends.reverse();
      if (was && is && was.place !== is.place && !this.sitsAt(e.rtype, e.id, is))
        return false;
      // Undoing a create would take what others have put below it.
      if (last && entries[0].before === undefined && this.othersBelow(e.id, mine))
        return false;
    }
    return true;
  }

  /** Did another participant put persisted documents below `id`? */
  private othersBelow(id: string, mine: ReadonlySet<string>): boolean {
    return this.below(id).some(
      ({ col, id: d }) =>
        !mine.has(d) &&
        col.isSaved(d) &&
        col.replica.rootStamp(d)?.n !== this.id
    );
  }

  private notifyUndoObservers(): void {
    const s = this.undoStatus();
    for (const cb of [...this.undoObservers]) cb(s);
  }

  // --- peer clock translation ------------------------------------------------------
  //
  // NTP-style per-link sampler: a ping carries our send time; the pong echoes
  // it plus the peer's receive-time clock reading. Each sample estimates
  // `offset = tRemote + rtt/2 − now`; the estimate used is the sample with
  // the LOWEST rtt in a sliding window (minimum-delay filter — low-rtt
  // samples have the tightest asymmetry error bound). A short burst on
  // connect converges fast; a slow steady-state cadence tracks drift.
  // Consumers translate timestamps HOP-WISE: each relay rewrites a remote
  // timestamp into its own clock before forwarding, so only per-link offsets
  // are ever needed (no offset composition).

  /** Estimated `peerClock − localClock` for a connected peer (ms). Falls back
   *  to 0 (synchronized-clocks assumption) until the first sample lands or
   *  for unknown peers. */
  clockOffset(peerId: string): number {
    return this.clocks.get(peerId)?.offset ?? 0;
  }

  /** Best-sample round-trip time to a peer (ms), if measured. */
  clockRtt(peerId: string): number | undefined {
    return this.clocks.get(peerId)?.rtt;
  }

  /** Translate a timestamp taken on `peerId`'s clock into this peer's clock. */
  toLocalTime(peerId: string, remoteTs: number): number {
    return remoteTs - this.clockOffset(peerId);
  }

  /** Translate a local timestamp into `peerId`'s clock. */
  toPeerTime(peerId: string, localTs: number): number {
    return localTs + this.clockOffset(peerId);
  }

  private startClockSync(peerId: string): void {
    this.stopClockSync(peerId);
    const state: ClockState = {
      seq: 0,
      samples: [],
      offset: 0,
      rtt: undefined,
      ready: false,
      ended: new Map(),
      timers: [],
    };
    this.clocks.set(peerId, state);
    const ping = (): void => void this.ping(peerId, state);
    ping();
    // Convergence burst, then steady-state drift tracking.
    for (let i = 1; i <= CLOCK_BURST; i++)
      state.timers.push(setTimeout(ping, i * CLOCK_BURST_MS));
    state.timers.push(
      setTimeout(
        () => this.clockReady(peerId, state),
        this.cfg.clockHandshakeTimeoutMs ?? CLOCK_HANDSHAKE_TIMEOUT_MS
      )
    );
    const interval = setInterval(ping, CLOCK_INTERVAL_MS);
    state.timers.push(interval);
    // Don't hold a Node process open for drift tracking (no-op in browsers).
    for (const t of state.timers) (t as { unref?: () => void }).unref?.();
  }

  private ping(peerId: string, state: ClockState): number {
    const seq = ++state.seq;
    this.sendTo(peerId, { t: 'ping', seq, tSent: this.now() });
    return seq;
  }

  private stopClockSync(peerId: string): void {
    const state = this.clocks.get(peerId);
    if (!state) return;
    for (const t of state.timers)
      clearTimeout(t as ReturnType<typeof setTimeout>);
    this.clocks.delete(peerId);
  }

  private handlePong(senderId: string, msg: PongMsg): void {
    const state = this.clocks.get(senderId);
    if (!state) return;
    const ended = state.ended.get(msg.seq);
    if (state.ended.delete(msg.seq)) {
      // (What waits to be loaded came before this, too.)
      const queued = this.lazyQueues.get(senderId);
      const forget = () => void (this.closed || this.forgetLate(ended!));
      if (queued) void queued.then(forget, forget);
      else forget();
    }
    const now = this.now();
    const rtt = now - msg.tSent;
    if (rtt < 0) return; // clock stepped mid-flight — discard
    state.samples.push({ offset: msg.tRemote + rtt / 2 - now, rtt });
    if (state.samples.length > CLOCK_WINDOW) state.samples.shift();
    let best = state.samples[0];
    for (const s of state.samples) if (s.rtt < best.rtt) best = s;
    state.offset = best.offset;
    state.rtt = best.rtt;
    this.clockReady(senderId, state);
    // A new RTT for a sibling link (or for the relay leg) may flip routing.
    if (senderId === this.upstream) this.reevaluateRoutes();
    else if (this.routes.isSibling(senderId)) this.reevaluateRoutes(senderId);
  }

  /** The handshake's clock step is done for a link: subscribe over it. */
  private clockReady(peerId: string, state: ClockState): void {
    if (state.ready || this.clocks.get(peerId) !== state) return;
    state.ready = true;
    this.reconcileInterests();
  }

  onStatus(cb: (s: MeshStatus) => void): () => void {
    this.statusObservers.push(cb);
    return () => {
      const i = this.statusObservers.indexOf(cb);
      if (i >= 0) this.statusObservers.splice(i, 1);
    };
  }

  close(): void {
    this.closed = true;
    this.repair.close();
    this.lazyState.close();
    this.units.close();
    clearInterval(this.siblingTimer);
    clearInterval(this.keyTimer);
    clearInterval(this.beat);
    for (const t of this.transports) t.stop();
    for (const p of this.pendingAcks.values()) clearTimeout(p.timer);
    this.pendingAcks.clear();
    for (const e of this.expiredAcks.values()) clearTimeout(e.timer);
    this.expiredAcks.clear();
    this.mail.close();
    for (const peerId of [...this.clocks.keys()]) this.stopClockSync(peerId);
    this.blobService.close();
  }

  // --- PeerCore (collection-facing) -------------------------------------------------

  connected(peerId: string): boolean {
    return this.links.has(peerId);
  }

  /** Where documents sit (see TreeApi). */
  readonly tree: TreeApi = {
    parentOf: (id) => this.index.parentRefOf(id) ?? null,
    children: (id, rtype) => this.refs(this.index.childrenOf(id, rtype)),
    subtree: (id) => this.refs(this.index.subtree(id)),
    ancestors: (id) => {
      const out: NodeRef[] = [];
      const seen = new Set([id]);
      for (
        let p = this.index.parentRefOf(id);
        p && !seen.has(p.id);
        p = this.index.parentRefOf(p.id)
      ) {
        seen.add(p.id);
        out.push(p);
      }
      return out;
    },
    isDescendant: (id, ancestorId) =>
      this.index.isDescendant('', id, ancestorId),
  };

  private refs(ids: string[]): NodeRef[] {
    return ids.map((id) => ({ rtype: this.index.rtypeOf(id)!, id }));
  }

  idClash(rtype: string, id: string): string | undefined {
    return this.index.clash(rtype, id);
  }

  /** Document `id` is to come back here (its removal was refused, say), but
   *  one of another type took its id meanwhile, in another home: it stays away,
   *  like any document whose id clashes. */
  private idTaken(col: AnyCollection, id: string, origin: string): boolean {
    const other = this.index.clash(col.rtype, id);
    if (other === undefined) return false;
    console.error(`[mesh] not taken back: ${idInUse(col.rtype, id, other)}`);
    col.forgetLocal(id, { origin, channel: col.baseOf(id) });
    return true;
  }

  /** The home (reached through `senderId`) sent a document whose id one of
   *  another type uses here, in the same tree: its word is that ours is not
   *  there, a create of ours (or one we passed on) it is about to refuse.
   *  Ours makes way at once: dropped, the home's document would be missing
   *  here once the refusal took ours back. A clash with another home's
   *  document stays one. */
  private yieldId(
    senderId: string,
    rtype: string,
    id: string,
    parent: NodeRef | null | undefined
  ): void {
    const other = this.index.clash(rtype, id);
    const col = other === undefined ? undefined : this.collections.get(other);
    if (!col || !parent) return;
    const home = this.homeKey(col.rtype, id);
    if (home === undefined || home === this.id) return;
    if (home !== this.homeKey(parent.rtype, parent.id)) return;
    if (this.hopToward(home) !== senderId) return;
    this.announceDrops([{ col, id }], senderId);
    col.forgetLocal(id, { origin: senderId, channel: col.baseOf(id) });
    // Should the home accept ours after all (it removed its own meanwhile),
    // the ack brings it back.
    for (const p of this.pendingAcks.values())
      if (p.col === col && p.id === id) p.yielded = true;
  }

  /** `id` goes (the home says so, or a write of ours is taken back) below a
   *  document that an unanswered move of ours, or one we passed on, has below
   *  `id`: the home will refuse that move. It makes way at once: in a loop, no
   *  grant covers either document, and what the home sends about them would be
   *  refused here. */
  private yieldMoves(id: string, parent: NodeRef | null | undefined): void {
    const loop = (): Set<string> | undefined => {
      const seen = new Set<string>();
      let cur: string | null | undefined = parent?.id;
      while (cur && !seen.has(cur)) {
        seen.add(cur);
        if (cur === id) return seen;
        cur = this.index.parentOf(cur);
      }
      return undefined;
    };
    const moves = this.waitingMoves();
    // One that goes back may close another loop, with one before it.
    for (let on = loop(); on; on = loop()) {
      const i = moves.findLastIndex((p) => on!.has(p.id));
      if (i < 0) return;
      const [p] = moves.splice(i, 1);
      this.yieldMove(p);
    }
  }

  /** Document `id` was only ever here: its create was refused. Unanswered
   *  moves of ours below it will be too, and make way at once: below nothing,
   *  no grant covers the document they moved. */
  private yieldMovesInto(id: string): void {
    for (const p of this.waitingMoves().reverse())
      if (p.write.place?.parent?.id === id) this.yieldMove(p);
  }

  /** Take an unanswered move back for now, at our subscribers too. */
  private yieldMove(p: Waiting): void {
    const had = this.upstream ? [] : this.holders(p.col, p.id);
    p.yielded = true;
    this.revertPending(p);
    this.restate(p.col, p.id, had);
  }

  /** Moves of ours, or passed on by us, that await their answer and show. */
  private waitingMoves(): Waiting[] {
    return this.waiting().filter((p) => p.write.op === 'move' && !p.yielded);
  }

  /** The writes that wait for their home's answer. */
  private waiting(): Waiting[] {
    if (!this.pendingAcks.size && !this.forwardedAcks.size) return [];
    return [...this.pendingAcks.values(), ...this.forwardedAcks.values()];
  }

  indexUpsert(rtype: string, id: string, place: Place): void {
    const at = this.placement(rtype, id, place);
    // (One that is awaited may have been placed ahead: placeUnstored.)
    if (
      this.unitsAwaited.has(id) ||
      this.index.parentOf(id) !== at.parent?.id
    )
      this.unitsShift(id);
    this.index.set(rtype, id, at.parent, at.order);
    if (this.tombChains.delete(id)) this.shake(id);
    this.tombHomes.delete(id);
    if (rtype === SHARE_RTYPE) this.shareHeld(id);
    this.mail?.changed();
  }

  /** Where this peer places document (rtype, id) whose writer placed it at
   *  `place`: the root of a share this peer holds sits under its share
   *  document (see share.ts); everything else where its writer put it. */
  private placement(rtype: string, id: string, place: Place): Place {
    const shareId = this.shareByRoot.get(id);
    if (shareId !== undefined && this.shareRoots.get(shareId)?.rtype === rtype)
      return { parent: { rtype: SHARE_RTYPE, id: shareId }, order: '' };
    return place;
  }

  /** Where a local write puts its document, or why it can't go there. A
   *  held document stays where it is unless the write says otherwise. */
  private resolvePlace(
    col: AnyCollection,
    w: LocalWrite
  ): Place | { refused: string } {
    if (w.place) return w.place;
    const held = col.replica.placeOf(w.id);
    if (held && !w.at) return held;
    const { at: end, before, after } = w.at ?? {};
    if ([end, before, after].filter((x) => x !== undefined).length > 1)
      return { refused: "two-positions: give one of 'at', 'before', 'after'" };
    const sibling = before ?? after;
    let parent: NodeRef | null | undefined = w.at?.parent;
    if (sibling !== undefined) {
      const at = this.index.parentRefOf(sibling);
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
  private defaultParent(rtype: string): NodeRef | null {
    return rtype === HOME_RTYPE ? null : { rtype: HOME_RTYPE, id: this.id };
  }

  private isOrdered(col: AnyCollection): boolean {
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
        (this.index.orderOf(sib) || stored.find((s) => s.id === sib)?.order)) ||
      null;
    let lo: string | null = null;
    let hi: string | null = null;
    if (where === 'start') hi = keyOf(this.index.firstChild(parentId, id));
    else if (where === 'end') lo = keyOf(this.index.lastChild(parentId, id));
    else if ('before' in where) {
      hi = keyOf(where.before);
      lo = keyOf(
        this.index.has(where.before) || hi === null
          ? this.index.neighbours(where.before, id).prev
          : this.index.around(parentId, hi, id).prev
      );
    } else {
      lo = keyOf(where.after);
      hi = keyOf(
        this.index.has(where.after) || lo === null
          ? this.index.neighbours(where.after, id).next
          : this.index.around(parentId, lo, id).next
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
      (s) => s.order !== '' && s.id !== id && !this.index.has(s.id) &&
        !this.tombChains.has(s.id)
    );
  }

  /** What `findBeside` found, for the write that waited for it. */
  private readonly beside = new Map<string, StoredSibling[]>();

  private lookBeside(
    parentId: string,
    id: string,
    where: Position
  ): StoredSibling[] | Promise<StoredSibling[]> {
    const { loader } = this.cfg;
    const rtype = this.index.rtypeOf(parentId);
    if (
      !loader?.siblings ||
      !rtype ||
      this.lazyState.isComplete(parentId) ||
      !this.mayHideChildren(rtype) ||
      this.homeKey(rtype, parentId) !== this.id
    )
      return [];
    return loader.siblings({ rtype, id: parentId }, where, id);
  }

  /** Can a document of `rtype` have children that aren't in memory? */
  private mayHideChildren(rtype: string): boolean {
    for (const [t, m] of this.models)
      if (
        (m.parents ?? [HOME_RTYPE]).includes(rtype) &&
        this.lazyState.affected(t)
      )
        return true;
    return false;
  }

  /** Look the siblings up a write to `id` is to go beside, if that takes time
   *  (see `storedBeside`). They are forgotten with the returned function. */
  private findBeside(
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
  private settlePlace(col: AnyCollection, env: OpEnvelope): OpEnvelope {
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
      this.homeKey(parent.rtype, parent.id) === this.id &&
      this.placeWins(col, env) &&
      (sibling === undefined ||
        (sibling !== env.id &&
          (this.index.parentOf(sibling) === parent.id ||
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
  private tellPlace(peer: string, col: AnyCollection, env: OpEnvelope): void {
    const at = env.at;
    if (!at?.v || !isSettled(at)) return;
    if (compareHLC(col.replica.placeOf(env.id)?.v ?? at.v, at.v) !== 0) return;
    this.deliver(
      {
        ...this.snapshotEnv(col, 'move', env.id, undefined, at.v, this.id),
        at,
      },
      new Set([peer])
    );
  }

  /** The home gave a write of ours another order key (settlePlace): what undo
   *  remembers of where that write put the document is that place now. */
  private noteSettled({ id, rtype, at }: OpEnvelope): void {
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
    for (const g of [...this.undoStack, ...this.redoStack])
      g.entries.forEach(fix);
    for (const p of this.pendingAcks.values()) if (p.undo) fix(p.undo);
  }

  /** Why (rtype, id) can't be placed at `place`, if it can't: its id is
   *  another type's, or its type may not sit there. With `live` (a write
   *  that puts it there, not a restored or received state) also: the parent
   *  is gone or sits below the document, or a held document would leave its
   *  home's tree. */
  private placeRefusal(
    col: AnyCollection,
    id: string,
    place: Place,
    live?: LivePlaces
  ): string | undefined {
    if (col.cfg.abstract)
      return `abstract: '${id}' has to be of a type that extends '${col.rtype}'`;
    const other = this.index.clash(col.rtype, id);
    if (other !== undefined) return idInUse(col.rtype, id, other);
    const p = place.parent;
    if (col.rtype === HOME_RTYPE)
      return p ? 'parent-not-allowed: a home has no parent' : undefined;
    const allowed = col.cfg.parents ?? [HOME_RTYPE];
    if (!p || !allowed.includes(p.rtype))
      return `parent-not-allowed: ${col.rtype} '${id}' can't sit under ${p ? `a ${p.rtype}` : 'nothing'} (allowed: ${allowed.join(', ')})`;
    const actual = this.index.clash(p.rtype, p.id);
    if (actual !== undefined)
      return `parent-mismatch: '${p.id}' is a ${actual}, not a ${p.rtype}`;
    if (!live) return undefined;
    if (live.removed(p)) return `parent-removed: ${p.rtype} '${p.id}'`;
    // What it takes along sits there too.
    const on = [
      live.base,
      ...(live.base !== undefined && col.replica.has(id)
        ? this.below(id).map((d) => d.col.baseOf(d.id))
        : []),
    ].flatMap((c) => (c === undefined ? [] : [this.channels.get(c)!]));
    const saved = on.some((c) => c.persisted);
    const sent = on.some((c) => !c.local);
    const seen = new Set<string>();
    for (
      let cur: string | null | undefined = p.id;
      cur && !seen.has(cur);
      cur = live.parentOf?.(cur) ?? this.index.parentOf(cur)
    ) {
      if (cur === id)
        return `cycle: ${p.rtype} '${p.id}' is below ${col.rtype} '${id}'`;
      seen.add(cur);
      const base =
        live.baseOf?.(cur) ??
        this.collections.get(this.index.rtypeOf(cur) ?? '')?.replica.baseOf(cur);
      const above = base === undefined ? undefined : this.channels.get(base);
      if (saved && above?.endsWithWriter)
        return `parent-ends: '${cur}' goes with its creator, so a saved document can't be below it (save it first)`;
      if (sent && above?.local)
        return `parent-local: '${cur}' is on this peer only, so only local documents can be below it`;
    }
    // Only the home knows for sure what isn't in its tree. (Placed by an
    // earlier op of the same set counts as held.)
    if (
      live.decides &&
      p.rtype !== HOME_RTYPE &&
      !this.collections.get(p.rtype)?.replica.has(p.id) &&
      !live.parentOf?.(p.id)
    )
      return this.lazyState.needsLoad(p.rtype, p.id)
        ? `incomplete: ${p.rtype} '${p.id}' is not loaded`
        : `parent-unknown: ${p.rtype} '${p.id}'`;
    if (!col.replica.has(id) && !live.parentOf?.(id)) return undefined;
    const own = live.decides ? this.id : undefined;
    const from = this.homeKey(col.rtype, id) ?? own;
    const to = this.homeKey(p.rtype, p.id) ?? own;
    if (from !== undefined && to !== undefined && from !== to)
      return 'cross-home';
    return undefined;
  }

  /** Was the document `p` names removed here? */
  private readonly isRemoved = (p: NodeRef): boolean =>
    this.collections.get(p.rtype)?.replica.isTombstoned(p.id) ?? false;

  // --- removing and restoring subtrees ----------------------------------------------
  //
  // A removal takes everything below the document. The writer sends one op;
  // the home expands it to every document below, whatever its channel and
  // whether or not the remover could see it, children first, and sends each
  // subscriber the removals of what it was served. The writer, and a server
  // that passes the write on, take what they hold at once and put it back if
  // the home refuses. An undo asks the home to bring the subtree back.

  /** What sits below `id`, parents first. Not below a share document: what
   *  another home shares with this peer is only cached here. */
  private below(id: string): { col: AnyCollection; id: string }[] {
    const out: { col: AnyCollection; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string[]): void => {
      const next: string[] = [];
      for (const p of from) {
        if (this.index.rtypeOf(p) === SHARE_RTYPE) continue;
        for (const c of this.index.childrenOf(p)) {
          if (seen.has(c)) continue;
          seen.add(c);
          next.push(c);
          const col = this.collections.get(this.index.rtypeOf(c)!);
          if (col?.replica.has(c)) out.push({ col, id: c });
        }
      }
      if (next.length) walk(next);
    };
    walk([id]);
    return out;
  }

  /** What sits right below `id` that isn't saved. When `id` is gone
   *  at the home, these are writes of ours it dropped without a word. (A
   *  document with acks still there, and what is below it, gets a verdict of
   *  its own.) */
  private unackedBelow(id: string): { rtype: string; id: string }[] {
    const out: { rtype: string; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string): void => {
      for (const c of this.index.childrenOf(from)) {
        const col = this.collections.get(this.index.rtypeOf(c) ?? '');
        if (seen.has(c) || !col?.stores) continue;
        if (this.channels.get(col.baseOf(c))?.persisted) continue;
        seen.add(c);
        if (col.replica.has(c)) out.push({ rtype: col.rtype, id: c });
        walk(c);
      }
    };
    walk(id);
    return out;
  }

  /** What is still held here below `id`, which is gone, and waits for no
   *  answer. */
  private restBelow(id: string): { rtype: string; id: string }[] {
    if (this.index.has(id)) return this.unackedBelow(id);
    const out: { rtype: string; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string): void => {
      for (const c of this.index.childrenOf(from)) {
        const col = this.collections.get(this.index.rtypeOf(c) ?? '');
        // What waits says itself where it and all below it go.
        if (seen.has(c) || !col || this.isWaitedOn(col, c)) continue;
        seen.add(c);
        if (col.replica.has(c)) out.push({ rtype: col.rtype, id: c });
        walk(c);
      }
    };
    walk(id);
    return out;
  }

  /** `id` and what sits below it, as a restore needs it: the persisted
   *  documents (other values come back when their writer sets them). */
  private removedDocs(col: AnyCollection, id: string): RemovedDoc[] {
    return [{ col, id }, ...this.below(id)].flatMap(({ col: c, id: d }) => {
      const doc = c.replica.raw(d);
      const place = c.replica.placeOf(d);
      if (!doc || !place || !c.isSaved(d)) return [];
      return [{ rtype: c.rtype, id: d, doc, place }];
    });
  }

  /** Keep a removed subtree, and the blobs it refers to, for an undo; the
   *  oldest goes. */
  private keepRemoved(key: string, tree: RemovedTree): void {
    const trees = this.removedTrees;
    this.dropRemoved(key);
    trees.set(key, tree);
    this.currentSet?.kept.push(key);
    for (const d of tree.docs) {
      const same = this.removedBodies.get(d.id);
      if (same) same.add(d);
      else this.removedBodies.set(d.id, new Set([d]));
      this.noteBlobs(d.rtype, d.id);
    }
    if (trees.size > (this.cfg.undo?.keepRemoved ?? 1000))
      this.dropRemoved(trees.keys().next().value!);
  }

  private dropRemoved(key: string): void {
    const docs = this.removedTrees.get(key)?.docs ?? [];
    this.removedTrees.delete(key);
    for (const d of docs) {
      const same = this.removedBodies.get(d.id);
      same?.delete(d);
      if (!same?.size) this.removedBodies.delete(d.id);
      this.noteBlobs(d.rtype, d.id);
    }
  }

  /** This peer decided to remove `id`: keep the subtree for an undo, and
   *  remove what sits below, as part of the open set. */
  private takeBelow(col: AnyCollection, id: string, v: HLC): void {
    const docs = this.removedDocs(col, id);
    const spot = this.spotOf(col.rtype, id);
    if (spot && docs[0]?.id === id) {
      const partial = this.lazyState.active && !this.lazyState.isComplete(id);
      this.keepRemoved(removalKey(id, v), { spot, docs, partial });
    }
    const outer = this.removal;
    this.removal = { id, v };
    try {
      for (const d of this.below(id).reverse()) {
        this.localWrite(d.col, {
          op: 'remove',
          id: d.id,
          channel: d.col.baseOf(d.id),
          undo: false,
          partOf: {},
        });
        if (this.currentSet?.failed !== undefined) return;
      }
    } finally {
      this.removal = outer;
    }
  }

  /** The removal whose documents are being removed (`takeBelow`). */
  private removal: { id: string; v: HLC } | undefined;

  /** PeerCore: what taps are told beside a change (see AppliedChange). */
  forTaps(c: AppliedChange<any>): Partial<AppliedChange<any>> {
    if (c.op === 'remove')
      return c.dropped || c.tombstoneCleared || c.cached || !c.v
        ? {}
        : { removal: this.removal ?? { id: c.id, v: c.v } };
    if (this.homeKey(c.rtype, c.id) === this.id) return {};
    const share = [...this.index.chain(c.id)].find(
      (id) => this.index.rtypeOf(id) === SHARE_RTYPE
    );
    return { cached: true, ...(share === undefined ? {} : { share }) };
  }

  /** The documents of this peer's home that mount what is shared as `share`
   *  (`mountOf`). */
  mountsOf(share: string): NodeRef[] {
    return [...(this.mountsByShare.get(share) ?? [])].map((key) => {
      const [rtype, id] = key.split('\0');
      return { rtype, id };
    });
  }

  /** Have the storage say what a removal took, for an undo, if it may know
   *  more than this peer has in memory. */
  private recall(ref: NodeRef, v: unknown): Promise<void> | undefined {
    const { loader } = this.cfg;
    if (!loader?.removed || !isStamp(v)) return undefined;
    const key = removalKey(ref.id, v);
    const had = this.removedTrees.get(key);
    if (had && !had.partial) return undefined;
    const run = async (): Promise<void> => {
      const docs = await loader.removed!(ref, v);
      const root = docs?.[0];
      if (!docs || root?.id !== ref.id || root.rtype !== ref.rtype) return;
      this.keepRemoved(key, { spot: had?.spot ?? { place: root.place }, docs });
      const { parent } = root.place;
      if (parent && parent.rtype !== HOME_RTYPE)
        await this.lazyFind([parent.rtype], parent.id);
    };
    return run();
  }

  /** Bring a removed subtree back, as part of the open set: its root at
   *  `at`. What exists again by now, and what sat below something that can't
   *  come back, stays out. */
  private bringBack(docs: readonly RemovedDoc[], at: Place, v?: HLC): void {
    for (const [i, d] of docs.entries()) {
      const col = this.collections.get(d.rtype);
      if (!col?.stores || col.replica.has(d.id)) continue;
      if (this.index.clash(d.rtype, d.id) !== undefined) continue;
      const place = i === 0 ? at : d.place;
      if (i > 0 && !this.index.has(place.parent?.id ?? '')) continue;
      this.localWrite(col, {
        op: 'upsert',
        id: d.id,
        data: d.doc,
        channel: col.order.main!,
        place: { parent: place.parent, order: place.order },
        undo: false,
        partOf: { v },
      });
      if (this.currentSet?.failed !== undefined) return;
    }
  }

  /** The stamp of a write that is part of another: that one's `v`, unless
   *  the document (or its tombstone) carries a newer one. */
  private partStamp(col: AnyCollection, id: string, v?: HLC): HLC {
    const cur = col.replica.newestStamp(id);
    return v && (!cur || compareHLC(v, cur) > 0) ? v : this.clock.tick();
  }

  /** Apply what a removal takes along (or a restore brings back) ahead of
   *  the home's word, telling our own subscribers. */
  private applyCarried(
    ops: {
      op: 'upsert' | 'remove';
      col: AnyCollection;
      id: string;
      doc?: unknown;
      place?: Place;
    }[],
    v: HLC,
    origin: string,
    opts: { except?: string; envs?: Set<OpEnvelope> } = {}
  ): SetEntry[] {
    return ops.flatMap(({ op, col, id, doc, place }) => {
      const channel = col.baseOf(id);
      const entry: SetEntry = {
        col,
        id,
        pre: col.replica.captureState(id),
        channel,
        unplace: !this.index.has(id),
        preTomb: this.tombPlace(id),
        stamp: v,
      };
      const before = this.holders(col, id);
      const change = col.applyOp(
        op,
        id,
        undefined,
        doc,
        v,
        { origin, channel },
        place
      );
      if (!change) return [];
      entry.shown = before;
      if (!this.upstream) {
        const env = {
          ...this.snapshotEnv(col, op, id, doc, v, origin),
          ch: channel,
          at: place,
        };
        opts.envs?.add(env);
        const to = new Set(op === 'remove' ? before : this.holders(col, id));
        to.delete(origin);
        if (opts.except) to.delete(opts.except);
        this.deliver(env, to);
      }
      return [entry];
    });
  }

  /** The home refused a removal or a restore: undo what `applyCarried` did,
   *  unless something newer was written since. Returns what was put back. */
  private revertCarried(carried: readonly SetEntry[]): SetEntry[] {
    const out: SetEntry[] = [];
    for (const e of [...carried].reverse()) {
      if (!e.stamp) continue;
      const pre = this.takeOut(e, e.stamp);
      if (!pre) continue;
      this.restoreEntry({ ...e, pre });
      for (const u of e.under ?? []) {
        if (u.op === 'layer') {
          this.applyLayerEnv(e.col, u);
          continue;
        }
        const change = e.col.applyOp(
          u.op,
          u.id,
          u.path,
          u.data,
          u.v!,
          { origin: u.origin, channel: u.ch, by: u.by },
          u.at
        );
        if (change) this.safeTaps(e.col, change);
      }
      out.push(e);
    }
    return out;
  }

  /** The write `e`, stamped `stamp`, is taken back: the state the document
   *  goes to, or undefined when nothing of it is left there. Unanswered
   *  writes made on top of it no longer go back to what it wrote. */
  private takeOut(
    e: Pick<SetEntry, 'col' | 'id' | 'pre' | 'unplace' | 'preTomb' | 'under'>,
    stamp: HLC
  ): SetEntry['pre'] | undefined {
    const waiting = this.waiting().flatMap((p) => [p, ...(p.carried ?? [])]);
    for (const o of waiting) {
      if (o === e || o.col !== e.col || o.id !== e.id) continue;
      const pre = withoutWrite(o.pre, e.pre, stamp);
      if (!pre) continue;
      o.pre = pre;
      if (!('write' in o)) o.rebased = true;
      if (pre === e.pre) {
        o.unplace = e.unplace;
        o.preTomb = e.preTomb;
      }
      if (e.under) o.under = [...e.under, ...(o.under ?? [])];
    }
    e.col.replica.unpark(e.id, stamp);
    const now = e.col.replica.captureState(e.id);
    return withoutWrite(now, e.pre, stamp) ?? undefined;
  }

  /** `env` arrived for a document that an unanswered removal (or restore)
   *  took along here: keep it in case that is taken back. */
  private noteUnder(env: OpEnvelope): void {
    const v = env.at?.v ?? env.v;
    for (const w of this.waiting()) {
      for (const e of w.carried ?? [])
        if (e.id === env.id && e.col.rtype === env.rtype)
          (e.under ??= []).push(env);
      // What an unanswered field write goes back to: the document replaced
      // under it (one with fields newer than that is left to the home).
      if (
        isFieldWrite(w) &&
        w.id === env.id &&
        env.op === 'upsert' &&
        !env.path &&
        env.v &&
        env.data &&
        compareHLC(env.v, w.stamp) < 0 &&
        w.pre.root &&
        compareHLC(env.v, w.pre.root) > 0 &&
        ![...w.pre.paths.values()].some((p) => compareHLC(p, env.v!) > 0)
      )
        w.pre = {
          ...w.pre,
          doc: env.data as Record<string, unknown>,
          root: env.v,
          paths: new Map(),
        };
      // Where an unanswered move goes back to.
      if (w.write.op !== 'move' || w.id !== env.id || !env.at || !v) continue;
      const was = w.pre.place?.v;
      if (compareHLC(v, w.stamp) < 0 && (!was || compareHLC(v, was) > 0))
        w.pre = {
          ...w.pre,
          place: { parent: env.at.parent, order: env.at.order, v },
        };
    }
  }

  /** The home took our removal of `id`. What it had moved out from below
   *  before that (we heard, but hid it) is still there: show it. Or, where
   *  another unanswered removal hides what it is below now, leave it to that
   *  one's answer. */
  private showSpared(id: string, carried: readonly SetEntry[]): SetEntry[] {
    const byId = new Map(carried.map((e) => [e.id, e]));
    const nowBelow = (e: SetEntry): NodeRef | null | undefined => {
      let place = e.pre.place;
      for (const u of e.under ?? []) {
        const v = u.at?.v ?? u.v;
        if (u.at && v && (!place?.v || compareHLC(v, place.v) > 0))
          place = { ...u.at, v };
      }
      return place?.parent;
    };
    /** What outside of the removed subtree `e` is in, or below, now. */
    const outside = (e: SetEntry, seen = new Set<string>()): NodeRef | null => {
      const p = nowBelow(e);
      if (!p || p.id === id || seen.has(e.id)) return null;
      const up = byId.get(p.id);
      return up ? outside(up, seen.add(e.id)) : p;
    };
    const show: SetEntry[] = [];
    const leave = new Map<{ carried?: SetEntry[] }, SetEntry[]>();
    for (const e of carried) {
      const p = e.id !== id && outside(e);
      if (!p) continue;
      if (p.rtype === HOME_RTYPE || this.index.has(p.id)) {
        show.push(e);
        continue;
      }
      const other = this.waiting().find(
        (w) =>
          w.carried?.some((c) => c.id === p.id) ||
          (w.write.op === 'remove' && w.id === p.id)
      );
      if (other) leave.set(other, [...(leave.get(other) ?? []), e]);
    }
    // Children first, like the rest.
    for (const [w, es] of leave) w.carried = [...es, ...(w.carried ?? [])];
    return this.revertCarried(show);
  }

  /** Our write was refused, or never answered: put back the document and
   *  what the write carried along. Returns what tells our subscribers, to
   *  call once the document is as the home says. */
  private takeBack(p: Waiting, at?: Place, except?: string): () => void {
    // What a removal took along is listed children first; they are told of a
    // document after the one it sits under.
    const all = [p, ...[...(p.carried ?? [])].reverse()].map((e) => ({
      col: e.col,
      id: e.id,
      had: [...this.holders(e.col, e.id), ...(e.shown ?? [])],
      // Its writer goes back to what it had: not what came since.
      except:
        !('write' in e) && (e.under?.length || e.rebased) ? undefined : except,
    }));
    this.revertPending(p, at);
    this.revertCarried(p.carried ?? []);
    return () => {
      for (const e of all) this.restate(e.col, e.id, e.had, e.except);
      if (p.write.op !== 'remove' || this.upstream) return;
      // What came below them while they were away, nobody has.
      const known = new Set(all.map((e) => e.id));
      for (const { col, id } of this.below(p.id))
        if (!known.has(id)) this.restate(col, id);
    };
  }

  /** A `restore` this peer issues (undo of a removal), its place checked. */
  private writeRestore(
    col: AnyCollection,
    w: LocalWrite,
    set: OpenSet,
    decider: string,
    reject: (reason: string) => WriteHandle,
    unplace: () => void
  ): WriteHandle {
    if (col.replica.has(w.id)) return reject('exists');
    if (decider === 'self') {
      const docs =
        this.removedTrees.get(removalKey(w.id, w.data))?.docs ?? w.docs;
      if (!docs?.length) return reject('not-restorable');
      unplace();
      this.bringBack(docs, w.place!);
      if (set.failed !== undefined)
        return done({ status: 'rejected', reason: set.failed });
      const outcome: WriteOutcome = { status: 'acked' };
      return {
        ack: new Promise((resolve) => set.settles.push({ resolve, outcome })),
      };
    }
    if (!this.hopToward(decider)) return reject('authority-offline');
    const server = participantServer(decider);
    const grants = this.receivedGrants().filter(
      (g) => g.issuer === decider || g.issuer === server
    );
    if (!this.allows(grants, col.rtype, w.id, 'create')) return reject('denied');
    const v = this.clock.tick();
    const opId = uuid();
    const env = this.envelope(col, w, v, opId);
    set.envs.add(env);
    const hop = this.hopToward(decider)!;
    this.towardDecider.set(env, hop);
    this.deliver(env, new Set([hop]));
    unplace();
    // Shown here at once as this peer knew it, a hair older than the home's
    // answer, which stamps the root `v` and may know more.
    const mine = { ...v, n: '' };
    const carried = this.applyCarried(
      (w.docs ?? []).flatMap((d, i) => {
        const c = this.collections.get(d.rtype);
        if (!c || c.replica.has(d.id) || this.index.clash(d.rtype, d.id))
          return [];
        const place = i === 0 ? w.place! : d.place;
        return [{ op: 'upsert' as const, col: c, id: d.id, doc: d.doc, place }];
      }),
      mine,
      this.id,
      { envs: set.envs }
    );
    const [root, ...rest] = carried;
    if (!root) return reject('not-restorable');
    set.entries.push({ ...root, opId }, ...rest);
    return {
      ack: this.awaitAck(opId, {
        col,
        id: w.id,
        hop,
        stamp: mine,
        pre: root.pre,
        unplace: root.unplace,
        preTomb: root.preTomb,
        carried: rest,
        write: {
          op: 'restore',
          data: w.data,
          meta: { origin: this.id, channel: w.channel },
        },
      }),
    };
  }

  /** An `unsave` this peer issues (undo of a save). Its home says what
   *  becomes of the document; until then it stays as it is. */
  private writeUnsave(
    col: AnyCollection,
    w: LocalWrite,
    set: OpenSet,
    decider: string,
    reject: (reason: string) => WriteHandle
  ): WriteHandle {
    const v = this.clock.tick();
    if (decider === 'self') {
      const why = this.unsave(col, w.id, w.data as UnsaveRequest, v, this.id);
      if (why !== undefined) return reject(why);
      const outcome: WriteOutcome = { status: 'acked' };
      return {
        ack: new Promise((resolve) => set.settles.push({ resolve, outcome })),
      };
    }
    const hop = this.hopToward(decider);
    if (!hop) return reject('authority-offline');
    if (!this.grantorOfWrite(decider, col.rtype, w.id)) return reject('denied');
    const opId = uuid();
    const env = this.envelope(col, w, v, opId);
    set.envs.add(env);
    this.towardDecider.set(env, hop);
    this.deliver(env, new Set([hop]));
    const pre = col.replica.captureState(w.id);
    set.entries.push({ col, id: w.id, pre, channel: w.channel, opId });
    return {
      ack: this.awaitAck(opId, {
        col,
        id: w.id,
        hop,
        stamp: v,
        pre,
        yielded: true,
        write: {
          op: 'unsave',
          data: w.data,
          meta: { origin: this.id, channel: w.channel },
        },
      }),
    };
  }

  /** This peer, the home, undoes a save as part of the open set. Returns why
   *  not. `via`: who asked, for `origin`. */
  private unsave(
    col: AnyCollection,
    id: string,
    req: UnsaveRequest,
    v: HLC,
    origin: string,
    via?: string
  ): string | undefined {
    if (!col.isSaved(id)) return `not-saved: ${col.rtype} '${id}'`;
    const main = col.baseOf(id);
    const former = col.replica.formerOf(id);
    const { base, by } = former
      ? { base: former.base, by: former.creator.by }
      : req;
    const props = this.channels.get(base);
    if (!props || props.local || !col.order.above(base, main)) return 'malformed';
    const ends = props.endsWithWriter;
    const direct = this.links.has(by);
    if (ends && !former && by !== this.id && by !== origin && !direct) {
      // Its creator is gone, and it would have gone along.
      this.takeBelow(col, id, v);
      this.localWrite(col, {
        op: 'remove',
        id,
        channel: main,
        undo: false,
        partOf: { v },
      });
      return this.currentSet?.failed;
    }
    if (ends && this.below(id).some((d) => d.col.isSaved(d.id)))
      return `parent-ends: '${id}' would go with its creator, and saved documents lie below it`;
    let writes = req.writes;
    const pre = col.replica.captureState(id);
    try {
      const checked =
        props.validated && writes.length
          ? this.checkWrite(col, 'fields', id, undefined, writes, origin, {
              doc: pre.doc,
              parent: pre.place?.parent,
              decides: true,
              store: this.replicaView,
              afterCommit: (fn) => this.currentSet?.after.push(fn),
            })
          : undefined;
      if (checked?.corrected) writes = fieldWrites(pre.doc, checked.data);
      this.currentSet?.entries.push({ col, id, pre, channel: main });
      this.unstored(col, id, main, origin);
    } catch (e) {
      return errMsg(e);
    }
    const at = this.now();
    const change = col.replica.unsave(
      id,
      former ?? {
        base,
        creator: {
          by,
          via:
            by === this.id ? undefined : by === origin ? via : direct ? by : via,
          at,
        },
      },
      writes,
      v,
      { origin, channel: base }
    );
    if (change) this.notifyLater(() => col.notify(change));
    this.startBeat();
    this.afterCommit(() => {
      // Who asked has it with the answer: again, it would undo what came since.
      for (const p of this.holders(col, id))
        if (p !== via) this.sendState(col, id, p);
    });
    return undefined;
  }

  /** `id` isn't saved any more, but still here: a durable peer deletes what
   *  it stored. */
  private unstored(
    col: AnyCollection,
    id: string,
    channel: string,
    origin: string
  ): void {
    this.runSetTaps(col, {
      op: 'remove',
      rtype: col.rtype,
      id,
      origin,
      channel,
      dropped: true,
    });
  }

  /** The same, told by its home, or because its save was refused. */
  private noteUnsaved(
    col: AnyCollection,
    id: string,
    was: string | undefined,
    origin: string
  ): void {
    if (!col.order.persisted(was) || !col.replica.has(id) || col.isSaved(id))
      return;
    try {
      this.unstored(col, id, was!, origin);
    } catch (e) {
      console.error('[mesh] tap failed:', e);
    }
  }

  /** Register a write awaiting its decider's verdict. */
  private awaitAck(
    opId: string,
    p: Omit<PendingAck, 'timer' | 'resolve' | 'replays'>
  ): Promise<WriteOutcome> {
    if (!this.upstream) p.shown ??= this.holders(p.col, p.id);
    return new Promise<WriteOutcome>((resolve) => {
      const timer = setTimeout(
        () => this.expirePending(opId),
        this.cfg.ackTimeoutMs ?? 4000
      );
      const replays = this.replaying && {
        group: this.replaying.group,
        part: this.currentSet!,
      };
      this.pendingAcks.set(opId, { ...p, replays, timer, resolve });
    });
  }

  // --- moves ----------------------------------------------------------------------
  //
  // A move carries a whole subtree somewhere else, and with it what grants and
  // subscriptions cover. Everyone who was served the moved document and still
  // is gets the move itself; who no longer is, is told to forget the
  // subtree's documents (DropMsg); who newly is, gets them whole. The mover
  // cleans up after itself once the home took the move (forgetLeft).

  /** PeerCore: before (rtype, id) goes to `place`. When that changes its
   *  parent here: what to call once it is there, to tell the observers and
   *  subscribers of what it carries along. */
  beginMove(
    rtype: string,
    id: string,
    place: Place
  ): ((change: AppliedChange<any>) => void) | undefined {
    const from = this.index.parentOf(id);
    const to = this.placement(rtype, id, place).parent;
    if (from === undefined || !to || from === to.id) return undefined;
    const ids = this.index.subtree(id);
    const refs = this.refs(ids);
    const above = new Set(this.tree.ancestors(id).map((a) => a.id));
    const was = this.servedAmong(ids);
    return (change) => {
      if (this.index.parentOf(id) === from) return; // a newer move stands
      this.lazyState.moved(id);
      const now = new Set(this.tree.ancestors(id).map((a) => a.id));
      const changed = new Set(
        [...above, ...now].filter((a) => above.has(a) !== now.has(a))
      );
      this.notifyLater(() => {
        for (const d of ids.slice(1)) {
          const t = this.index.rtypeOf(d);
          if (t) this.collections.get(t)?.notifyCarried(d, changed, change);
        }
      });
      const heard = this.servedAmong([id]);
      const serve = () => this.serveMoved(refs, was, heard);
      // Without an ack it stands even if the set it is in is refused.
      if (this.collections.get(rtype)?.isSaved(id)) this.afterCommit(serve);
      else this.afterTx(serve);
    };
  }

  /** Which of `ids` each subscriber is served: subscribed, and readable. An
   *  endpoint (a tab) serves only its own home. */
  private servedAmong(ids: readonly string[]): Map<string, Set<string>> {
    const out = new Map<string, Set<string>>();
    if (!this.inSubs.size) return out;
    const docs = ids.flatMap((id) => {
      const rtype = this.index.rtypeOf(id);
      const col = rtype ? this.collections.get(rtype) : undefined;
      if (!col?.replica.has(id) || this.isLocal(col, id)) return [];
      if (this.upstream && this.homeKey(col.rtype, id) !== this.id) return [];
      return [{ col, id }];
    });
    for (const [peer, subs] of this.inSubs) {
      if (!this.links.has(peer) || this.routes.isSibling(peer)) continue;
      const mine = docs.filter(
        ({ col, id }) =>
          subs.some(
            (s) =>
              this.selects(s.sub, col.rtype, id)
          ) && this.readable(peer, col.rtype, id)
      );
      out.set(peer, new Set(mine.map((d) => d.id)));
    }
    return out;
  }

  /** The documents `refs` moved: bring each subscriber from what it was
   *  served (`was`) to what it is served now. One removed since, in the same
   *  set, was removed where the move put it: who isn't served there (`heard`:
   *  who is) hears of it here only. */
  private serveMoved(
    refs: readonly NodeRef[],
    was: Map<string, Set<string>>,
    heard: Map<string, Set<string>>
  ): void {
    // And what the same set created below them after the move: it went out
    // before the documents it sits under.
    const seen = new Set(refs.map((r) => r.id));
    const more = this.refs(this.index.subtree(refs[0].id));
    refs = [...refs, ...more.filter((r) => !seen.has(r.id))];
    const ids = refs.map((r) => r.id);
    this.tellAbove(refs);
    const now = this.servedAmong(ids);
    this.txScope(() => {
      for (const [peer, is] of now) {
        const had = was.get(peer) ?? new Set();
        const docs = refs.filter(
          ({ id }) =>
            had.has(id) &&
            !is.has(id) &&
            (this.index.has(id) || !heard.get(peer)?.size)
        );
        if (docs.length) this.transmit(peer, { t: 'drop', docs });
        for (const id of ids)
          if (is.has(id) && !had.has(id)) this.sendWhole(id, peer);
      }
    });
  }

  /** Send `peer` a held document as it is here: value, place and stamps. */
  private sendWhole(id: string, peer: string): void {
    const col = this.collections.get(this.index.rtypeOf(id) ?? '');
    const v = col?.replica.rootStamp(id);
    if (!col || !v) return;
    const doc = col.replica.raw(id);
    const to = new Set([peer]);
    this.deliver(
      {
        ...this.snapshotEnv(col, 'upsert', id, doc, v, this.id),
        at: col.replica.placeOf(id),
      },
      to
    );
    for (const [path, pv] of Object.entries(col.replica.pathStampsOf(id) ?? {}))
      this.deliver(
        this.snapshotEnv(col, 'fields', id, fieldAt(doc, path), pv, this.id),
        to
      );
    this.sendLayers(col, id, peer);
  }

  /** The home took our move of `id` away from `from`: forget what of its
   *  subtree a subscription of ours covered there and none covers now. */
  private forgetLeft(id: string, from: NodeRef | null | undefined): void {
    if (!from || this.index.parentOf(id) === from.id) return;
    const covered = this.coveredNow();
    const pending = this.pendingKeys();
    const roots = [...this.interests.values(), ...this.tabHomes.values()];
    const out = this.refs(this.index.subtree(id)).filter(({ rtype, id: d }) => {
      const col = this.collections.get(rtype);
      if (!col || this.isKept(col, d, pending) || covered(rtype, d))
        return false;
      return roots.some(
        ({ sub }) =>
          sub.types.includes(rtype) &&
          (!sub.root ||
            sub.root.id === from.id ||
            this.isDescendantOrWas(from.rtype, from.id, sub.root.id))
      );
    });
    if (out.length) this.forgetDocs(out);
  }

  /** Where (rtype, id) sits, by its neighbours too (see Spot). */
  private spotOf(rtype: string, id: string): Spot | undefined {
    const place = this.collections.get(rtype)?.replica.placeOf(id);
    return place && { place, ...this.index.neighbours(id) };
  }

  /** The place that puts `id` back at `spot`: as it was, or, where the
   *  siblings got other keys since, next to the same ones. */
  private placeAt(id: string, spot: Spot): Place {
    const { parent, order } = spot.place;
    const key = (sib: string | undefined): string | undefined =>
      sib !== undefined && this.index.parentOf(sib) === parent?.id
        ? this.index.orderOf(sib)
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
  private sitsAt(rtype: string, id: string, spot: Spot): boolean {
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
  private spreadAfter(set: OpenSet): void {
    const due = new Set<string>();
    for (const { col, id } of set.entries) {
      const parent = this.index.parentOf(id);
      if (!parent || due.has(parent) || !this.crowded(id)) continue;
      if (this.deciderFor(col, id) === 'self') due.add(parent);
    }
    for (const p of due) set.after.push(() => this.rebalance(p));
  }

  private crowded(id: string): boolean {
    const key = this.index.orderOf(id);
    if (!key) return false;
    if (key.length > MAX_ORDER_KEY) return true;
    const { prev, next } = this.index.neighbours(id);
    return [prev, next].some(
      (s) => s !== undefined && this.index.orderOf(s) === key
    );
  }

  /** Set the order keys right among the children of `parentId`, keeping their
   *  order. Siblings that share a key: all but the first get one right above
   *  it, so appends still on their way, keyed after it, stay last. A key grown
   *  long: all get short, even keys. Not anybody's action: off the undo
   *  stack. */
  private rebalance(parentId: string): void {
    // Keys of siblings that are only in storage can't be seen.
    if (this.lazyState.active && !this.lazyState.isComplete(parentId)) return;
    const kids = this.refs(this.index.childrenOf(parentId)).flatMap((k) => {
      const order = this.index.orderOf(k.id);
      return order && k.rtype !== SHARE_RTYPE ? [{ ...k, order }] : [];
    });
    const keys = new Map<string, string>();
    if (kids.some((k) => k.order.length > MAX_ORDER_KEY)) {
      let key: string | null = null;
      for (const { id } of kids) keys.set(id, (key = keyAfter(key)));
    } else
      for (let i = 0, j; i < kids.length; i = j) {
        const { order } = kids[i];
        for (j = i + 1; j < kids.length && kids[j].order === order; ) j++;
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
    this.batch(() => {
      for (const { rtype, id, order } of kids) {
        const key = keys.get(id);
        const col = this.collections.get(rtype);
        const parent = col?.replica.placeOf(id)?.parent;
        if (!col || !parent || key === undefined || key === order) continue;
        this.localWrite(col, {
          op: 'move',
          id,
          channel: col.baseOf(id),
          place: { parent, order: key },
          undo: false,
        });
      }
    });
  }

  // --- shares and mounts (share.ts) ----------------------------------------------
  //
  // A share document lists what another home shares with this peer; the
  // shared root is placed under it here. On a server, mount documents of its
  // own home (ModelDecl.mountOf) keep their share subscribed.

  /** The share document `id`, if this peer holds it. */
  private shareDoc(id: string): ShareDoc | undefined {
    return this.collections.get(SHARE_RTYPE)?.replica.raw(id) as
      | ShareDoc
      | undefined;
  }

  /** Share document `id` was applied here: its root goes under it. */
  private shareHeld(id: string): void {
    const share = this.shareDoc(id);
    if (!share) return;
    const was = this.shareRoots.get(id);
    if (was && was.id !== share.root.id) this.shareGone(id);
    if (share.root.rtype !== HOME_RTYPE) {
      const holder = this.shareByRoot.get(share.root.id);
      if (holder === undefined || holder === id) {
        this.shareByRoot.set(share.root.id, id);
        this.shareRoots.set(id, share.root);
        this.replaceRoot(share.root);
      } else if (!this.warnedShares.has(share.root.id)) {
        // *Inferred*: the share held first places the root and so decides
        // who decides it; the other is listed, never placed.
        this.warnedShares.add(share.root.id);
        console.warn(
          `[mesh] ${share.root.rtype}:${share.root.id} is shared by ${this.shareDoc(holder)?.home} and ${share.home}; ${this.shareDoc(holder)?.home} decides it`
        );
      }
    }
    this.shareDue(id);
  }

  /** Share document `id` is no longer held: its root goes back under its
   *  own parent (or under another share of the same root). */
  private shareGone(id: string): void {
    const root = this.shareRoots.get(id);
    this.shareRoots.delete(id);
    if (root && this.shareByRoot.get(root.id) === id) {
      this.shareByRoot.delete(root.id);
      const other = this.collections
        .get(SHARE_RTYPE)
        ?.replica.ids()
        .find((sid) => {
          const s = this.shareDoc(sid);
          return sid !== id && s?.root.id === root.id;
        });
      if (other !== undefined) {
        const s = this.shareDoc(other)!;
        this.shareByRoot.set(root.id, other);
        this.shareRoots.set(other, s.root);
      }
      this.replaceRoot(root);
    }
    this.shareDue(id);
  }

  /** Place a shared root anew (a share for it came or went), if held. Its
   *  content and its recorded tombstone place stay as they are. */
  private replaceRoot(root: NodeRef): void {
    if (this.index.rtypeOf(root.id) !== root.rtype) return;
    const place = this.collections.get(root.rtype)?.replica.placeOf(root.id);
    if (!place) return;
    const at = this.placement(root.rtype, root.id, place);
    this.index.set(root.rtype, root.id, at.parent, at.order);
  }

  /** PeerCore: a document of a type with `mountOf` changed. On a server,
   *  one of its own home that mounts a subtree of another home counts for
   *  that subtree's share (see reconcileShare). */
  noteMount(rtype: string, id: string, doc: unknown, at?: number): void {
    if (this.upstream) return;
    const key = `${rtype}\0${id}`;
    let next: string | undefined;
    const mountOf = this.collections.get(rtype)?.cfg.mountOf;
    if (doc !== undefined && mountOf) {
      let m: { home: string; root: { rtype: string; id: string } } | null =
        null;
      try {
        m = mountOf(doc as never);
      } catch {
        m = null;
      }
      if (m && m.home !== this.id && this.isOwnHome(rtype, id))
        next = shareIdFor(m.home, m.root.id);
    }
    const prev = this.mountShare.get(key);
    const time = this.mountTimes.get(key);
    const was = time && { share: time.share, at: time.at };
    if (next !== undefined && time?.share !== next) {
      // Without a time it is a write taken back: what it mounted before it.
      if (at !== undefined) this.mountTimes.set(key, { share: next, at, was });
      else if (time?.was?.share === next) this.mountTimes.set(key, time.was);
    } else if (at !== undefined && next !== undefined && prev === undefined)
      this.mountTimes.set(key, { share: next, at, was });
    if (prev === next) return;
    if (prev !== undefined) {
      const set = this.mountsByShare.get(prev);
      set?.delete(key);
      if (set && !set.size) this.mountsByShare.delete(prev);
      this.shareDue(prev);
    }
    if (next !== undefined) {
      this.mountShare.set(key, next);
      let set = this.mountsByShare.get(next);
      if (!set) this.mountsByShare.set(next, (set = new Set()));
      set.add(key);
      this.shareDue(next);
    } else this.mountShare.delete(key);
  }

  /** PeerCore: since when a document of this peer's home mounts what it
   *  mounts (see `mountOf`), if known. */
  mountedAt(rtype: string, id: string): number | undefined {
    const key = `${rtype}\0${id}`;
    const time = this.mountTimes.get(key);
    return time?.share === this.mountShare.get(key) ? time?.at : undefined;
  }

  /** Bring share `id` in line (see reconcileShare) — now, or once the set
   *  being applied is in, so a refused set opens and closes nothing. */
  private shareDue(id: string): void {
    if (this.upstream) return;
    this.sharesDue.add(id);
    this.flushShares();
  }

  private flushShares(): void {
    if (this.flushingShares || this.currentSet || this.heldNotes) return;
    this.flushingShares = true;
    try {
      while (this.sharesDue.size) {
        const id = this.sharesDue.values().next().value as string;
        this.sharesDue.delete(id);
        this.reconcileShare(id);
      }
    } finally {
      this.flushingShares = false;
    }
  }

  /** A share subscribes while it is held here, at least one mount of this
   *  peer's own home points at it and its root is not a home (Decided: the
   *  share subscribes lazily). With no mount left the interest ends, which
   *  forgets the cache and tells this peer's subscribers (forgetUncovered).
   *  A share's `link` follows the link to its home. */
  private reconcileShare(id: string): void {
    if (this.upstream) return;
    const share = this.shareDoc(id);
    if (share && share.holder === this.id) {
      const link = this.links.has(share.home) ? 'up' : 'down';
      if (share.link !== link)
        this.collection(SHARE_RTYPE).update(
          id,
          { link },
          { undo: false }
        );
    }
    // (A stored grant may name a type the app has dropped since.)
    const types = (share?.types ?? []).filter((t) => this.collections.has(t));
    const want =
      share !== undefined &&
      share.holder === this.id &&
      share.root.rtype !== HOME_RTYPE &&
      this.collections.has(share.root.rtype) &&
      types.length > 0 &&
      (this.mountsByShare.get(id)?.size ?? 0) > 0;
    const had = this.shareInterests.get(id);
    const same =
      had !== undefined &&
      share !== undefined &&
      had.sub.root?.id === share.root.id &&
      had.sub.types.length === types.length &&
      had.sub.types.every((t) => types.includes(t));
    if (want && !same) {
      // The new interest first, so ending the old one forgets nothing the
      // new one still selects.
      const interest = this.newInterest({
        root: { rtype: share.root.rtype, id: share.root.id },
        types,
      });
      interest.share = id;
      this.interests.set(interest.id, interest);
      this.shareInterests.set(id, interest);
      this.reconcileInterest(interest);
    } else if (!want) this.shareInterests.delete(id);
    if (had && (!want || !same)) had.handle.unsubscribe();
  }

  /** Why this peer can't issue `g`, if it can't. `was`: the grant it changes,
   *  which may name types the app has dropped since. */
  private grantRefusal(
    g: Partial<Record<keyof Grant, unknown>>,
    was?: GrantDoc
  ) {
    if (this.grantStore.isDerived(String(g.id))) return 'the id is the mesh\'s';
    return grantProblem(
      g,
      (t) =>
        this.collections.has(t) ||
        t === was?.root.rtype ||
        !!was?.types.includes(t)
    );
  }

  /** PeerCore: grant document `id` was written, or went. The ones of this
   *  peer's home are the grants it issued. */
  noteGrant(id: string): void {
    const d = this.collections.get(GRANT_RTYPE)!.replica.raw(id) as
      | GrantDoc
      | undefined;
    this.grantStore.put(id, d?.issuer === this.id ? grantOf(d) : undefined);
  }

  /** May `who`, a participant of this peer, change a grant this peer issued
   *  from `was` to `next` (undefined: none)? Who issues one grants only what
   *  it holds, and takes back only that. Narrowing what another server
   *  granted us decides for all of our participants: this peer's own. */
  private mayIssue(
    who: string,
    was: GrantDoc | undefined,
    next: GrantDoc | undefined
  ): boolean {
    const held = this.grantsFor(who);
    return [was, next].every(
      (g) =>
        !g ||
        (g.narrows === undefined &&
          grantWithin(g, held, (h) => this.descFor(h)))
    );
  }

  /** Offers: the grants another server issued us ('yours', to us or to
   *  everyone, narrowing nothing). One share document per (issuer, root),
   *  created, updated and removed to match the delivery (Decided: a grant
   *  delivered from another home is an offer; withdrawn, its share goes).
   *  Local writes, off the undo stack, as one set. */
  private syncShares(sender: string, grants: DeliveredGrant[]): void {
    if (this.upstream || sender === this.id || isClientParticipant(sender))
      return;
    const want = new Map<string, ShareDoc>();
    for (const g of grants) {
      if (g.kind !== 'yours' || g.issuer !== sender) continue;
      if (g.narrows !== undefined) continue;
      if (g.grantee !== this.id && g.grantee !== '*') continue;
      const id = shareIdFor(sender, g.root.id);
      let share = want.get(id);
      if (!share) {
        share = {
          id,
          holder: this.id,
          home: sender,
          root: { rtype: g.root.rtype, id: g.root.id },
          types: [],
          rights: {},
          grants: [],
          link: this.links.has(sender) ? 'up' : 'down',
        };
        want.set(id, share);
      }
      for (const t of g.types)
        if (!share.types.includes(t)) share.types.push(t);
      if (g.rights.create) share.rights.create = true;
      if (g.rights.delete) share.rights.delete = true;
      for (const r of ['read', 'update'] as const) {
        const [had, more] = [share.rights[r], g.rights[r]];
        if (Array.isArray(had) && Array.isArray(more))
          share.rights[r] = [...new Set([...had, ...more])].sort();
        else if (more && had !== true)
          share.rights[r] = Array.isArray(more) ? [...more].sort() : true;
      }
      const { kind: _kind, ...grant } = g;
      share.grants.push(grant);
    }
    for (const share of want.values()) {
      share.grants.sort((x, y) => (x.id < y.id ? -1 : x.id > y.id ? 1 : 0));
      const offer = share.grants.find((g) => g.offer)?.offer;
      if (offer) share.offer = offer;
    }
    const col = this.collection(SHARE_RTYPE);
    const gone = col
      .all()
      .filter(
        (d) => d.home === sender && d.holder === this.id && !want.has(d.id)
      );
    const changed = [...want.values()].filter(
      (d) => !deepEqual(col.get(d.id), d)
    );
    if (!gone.length && !changed.length) return;
    this.batch(() => {
      for (const d of gone) col.remove(d.id, { undo: false });
      for (const d of changed) col.set(d.id, '', d, { undo: false });
    });
  }

  noteRemoved(id: string, chain: string[]): void {
    // The home, worked out while the index still places the document (a
    // hydrated tombstone has no place: homeKey walks its chain instead).
    const rtype = this.index.rtypeOf(id);
    // Removed already: where it sat then is known.
    if (chain.length < 2 && this.tombChains.has(id)) return;
    if (rtype !== undefined) this.tombHomes.set(id, this.homeKey(rtype, id));
    this.tombChains.set(id, chain);
  }

  /** @internal The chain (`id` first) a removed document had when it was
   *  removed; empty if none is recorded. */
  removedChainOf(id: string): readonly string[] {
    return this.tombChains.get(id) ?? [];
  }

  /** Containment check that also places tombstoned ids where they were:
   *  `childId` itself, or the first removed id on its way up (a document
   *  placed under a parent removed a moment ago, in the same set). */
  private readonly isDescendantOrWas = (
    rtype: string,
    childId: string,
    ancestorId: string
  ): boolean => {
    if (this.index.isDescendant(rtype, childId, ancestorId)) return true;
    const seen = new Set<string>();
    let cur: string | null | undefined = childId;
    while (cur && !seen.has(cur)) {
      seen.add(cur);
      const up = this.index.parentOf(cur);
      const chain = up ? undefined : this.tombChains.get(cur);
      if (chain) {
        if (chain.slice(cur === childId ? 1 : 0).includes(ancestorId))
          return true;
        // It goes on at the server of a participant's home, or above a parent
        // this peer isn't shown.
        const top = chain[chain.length - 1];
        return (
          top !== undefined && this.index.isDescendant(rtype, top, ancestorId)
        );
      }
      cur = up;
    }
    return false;
  };

  indexRemove(id: string, only?: string): void {
    // What it leaves below nothing is to be compared, too.
    for (const c of this.index.childrenOf(id)) {
      const t = this.index.rtypeOf(c);
      if (t !== undefined) this.repair.touched(t, c);
    }
    const rtype = this.index.rtypeOf(id);
    if (only !== undefined && rtype !== undefined && rtype !== only) return;
    if (rtype !== undefined) this.noteHome(id, this.homeKey(rtype, id) ?? this.lastHome(id));
    this.unplace(id);
  }

  /** Remember whose `id` was, now that it goes: what is still here below it
   *  is theirs. */
  private noteHome(id: string, home: string | undefined): void {
    if (home === undefined) return;
    this.lastHomes.delete(id);
    this.lastHomes.set(id, home);
    if (this.lastHomes.size > MAX_LAST_HOMES)
      this.lastHomes.delete(this.lastHomes.keys().next().value!);
  }

  /** Take `id` out of the index. */
  private unplace(id: string): void {
    const rtype = this.index.rtypeOf(id);
    if (rtype !== undefined) this.unitsShift(id);
    this.index.remove(id);
    if (rtype === SHARE_RTYPE) this.shareGone(id);
    this.mail?.changed();
  }

  /** PeerCore: is this peer the home of (rtype, id)? Its tree ends at this
   *  peer's home — or at no home this peer can find (an orphan, e.g. a
   *  child applied before its parent), which counts as ours. */
  isOwnHome(rtype: string, id: string): boolean {
    const h = this.homeKey(rtype, id);
    return h === undefined || h === this.id;
  }

  /** PeerCore: a stamped change to (rtype, id) was applied here. Each leg
   *  not active yet whose subscription selects it notes it (OutSub.touched). */
  noteTouched(rtype: string, id: string): void {
    if (this.unsettledLegs.size === 0) return;
    const key = `${rtype}\0${id}`;
    for (const leg of this.unsettledLegs)
      if (leg.sub === NO_UNIT_YET || this.selects(leg.sub, rtype, id, true))
        leg.touched.add(key);
  }

  /** @internal Place a document the replica does not hold (an unstored one,
   *  or a create not applied yet) where its op puts it. An id another type
   *  uses is left alone. Returns whether this call created the entry: only
   *  then may the caller take it out again. A removed document's recorded
   *  place (tombChains, tombHomes) stays: the write may lose to its
   *  tombstone, and that tombstone must still sit where it was (applying the
   *  write clears it, through indexUpsert). */
  placeUnstored(rtype: string, id: string, place: Place): boolean {
    if (this.index.clash(rtype, id) !== undefined) return false;
    const fresh = !this.index.has(id);
    const at = this.placement(rtype, id, place);
    this.index.set(rtype, id, at.parent, at.order);
    return fresh;
  }

  /** The committed document a write would leave behind, or undefined when
   *  there is nothing to compose with: a patch to a document this peer does
   *  not hold yet is parked by the replica, not applied. */
  private composeCandidate(
    col: AnyCollection,
    op: DocOp,
    id: string,
    path: string | undefined,
    data: unknown,
    cur: unknown
  ): unknown {
    if (op === 'upsert') return data;
    if (cur === undefined || op === 'move') return cur;
    if (path) return setPath(cur, path, data);
    let doc: unknown = cur;
    if (op === 'fields') {
      for (const w of data as FieldWrite[])
        doc = w.gone ? deletePath(doc, w.path) : setPath(doc, w.path, w.value);
      return doc;
    }
    for (const [p, v] of flattenToLeaves(data)) doc = setPath(doc, p, v);
    return doc;
  }

  /** Run the collection's validator on the document a write would
   *  leave behind. Returns the data to apply: the write's own data, or — when
   *  the validator corrected the document — the corrected whole document
   *  (`corrected: true`, to be applied as an upsert). Undefined when there is
   *  nothing to check (see composeCandidate). Throws when rejected. */
  private checkWrite(
    col: AnyCollection,
    op: DocOp,
    id: string,
    path: string | undefined,
    data: unknown,
    origin: string,
    /** The document to compose onto (a set checks each op against what the
     *  ops before it leave behind) and the rest of the validate context. */
    base: { doc: unknown; hydrate?: boolean } & Pick<
      ValidateContext<Record<string, unknown>>,
      'parent' | 'decides' | 'store' | 'afterCommit'
    >
  ): { data: unknown; corrected: boolean } | undefined {
    // A write this peer decides is never decided on what isn't loaded (a
    // loader's own puts excepted: they are what loading is).
    if (base.decides && !base.hydrate && this.lazyState.active) {
      const why = this.lazyState.refusal(
        col.rtype,
        id,
        op === 'upsert' && !path
      );
      if (why) throw why;
      base = { ...base, store: this.lazyState.guard(base.store) };
    }
    if (!wholeWrites(op, path, data).every(isObject))
      throw new Error(
        `malformed: ${col.rtype} '${id}' is to be an object`
      );
    if (!col.cfg.validate) return undefined;
    const cur = base.doc;
    const candidate = this.composeCandidate(col, op, id, path, data, cur);
    if (candidate === undefined) return undefined;
    if (col.rtype === GRANT_RTYPE && base.decides && !base.hydrate) {
      const why = this.grantRefusal(
        candidate as Partial<GrantDoc>,
        cur as GrantDoc | undefined
      );
      if (why) throw new Error(why);
    }
    const validated = col.validateDoc(
      candidate,
      origin,
      cur as Record<string, unknown> | undefined,
      {
        parent: base.parent,
        decides: base.decides,
        store: base.store,
        afterCommit: base.afterCommit,
      }
    );
    if (!isObject(validated))
      throw new Error(
        `malformed: the check of ${col.rtype} '${id}' returned no object`
      );
    if (deepEqual(validated, candidate))
      return { data: op === 'upsert' ? validated : data, corrected: false };
    return { data: validated, corrected: true };
  }

  /** Translate the collection's declared clock fields in incoming data from
   *  the sender's clock onto ours. Applied per hop, so data on a link is
   *  always in its sender's clock. */
  private localizeClocks(
    col: AnyCollection,
    path: string | undefined,
    data: unknown,
    senderId: string,
    /** Puts them on the sender's clock first (`OpEnvelope.skew`). */
    skew = 0
  ): unknown {
    const fields = col.cfg.clockFields;
    if (!fields?.length || data === null || typeof data !== 'object') {
      if (fields?.includes(path ?? '') && typeof data === 'number')
        return Math.round(this.toLocalTime(senderId, data + skew));
      return data;
    }
    if (path) return data; // a nested branch: clock fields are top-level
    if (Array.isArray(data)) // op 'fields'
      return data.map((w: FieldWrite) => ({
        ...w,
        value: this.localizeClocks(col, w.path, w.value, senderId, skew),
      }));
    let out = data as Record<string, unknown>;
    for (const f of fields) {
      const v = out[f];
      if (typeof v === 'number')
        out = { ...out, [f]: Math.round(this.toLocalTime(senderId, v + skew)) };
    }
    return out;
  }

  // --- grant knowledge ------------------------------------------------------------------
  //
  // A peer knows the grants it issued (`grantStore`) and the grants delivered
  // to it (`received`), each with its issuer and how it concerns us (`kind`):
  // 'yours' is what others let us do; 'delegated' is what our server let
  // others do (a tab serves them on its server's behalf); 'chain' is what
  // another server let its own tabs do inside a grant we (or our server)
  // issued it, which we check (applyChains).

  /** A participant's own server, if this peer is one (an endpoint: it reaches
   *  everyone else through that server, which decides its writes). */
  private get upstream(): string | undefined {
    const server = participantServer(this.id);
    return server === this.id ? undefined : server;
  }

  /** The 'yours' grants delivered to us: what others let us do. Delegated
   *  and chain grants never count here. */
  private receivedGrants(): DeliveredGrant[] {
    const out: DeliveredGrant[] = [];
    for (const list of this.received.values())
      for (const g of list) if (g.kind === 'yours') out.push(g);
    return out;
  }

  /** The chain grants delivered to us, by the server that issued them or by
   *  our own server, which forwards them: trust comes from the link. */
  private chainGrants(): Grant[] {
    const out: Grant[] = [];
    for (const [sender, list] of this.received)
      for (const g of list)
        if (
          g.kind === 'chain' &&
          (g.issuer === sender || sender === this.upstream)
        )
          out.push(g);
    return out;
  }

  /** What `participant` may do here: the grants we issued that cover it,
   *  plus on a tab those our server issued to others (delegated), with
   *  delegation chains applied: a grant to another server counts for that
   *  server's participants only through the chain grants that server issued
   *  them under it. */
  private grantsFor(participant: string): Grant[] {
    let base = this.grantStore.for(participant);
    const up = this.upstream;
    const delegated = up ? this.received.get(up) : undefined;
    if (delegated?.length) {
      const candidates = granteeCandidates(participant);
      // A sibling is also covered by what was granted to all of our
      // server's participants (grantee: the server or '*'), which reached
      // us as our own grants rather than delegated ones.
      const sibling = this.routes.isSibling(participant);
      const extra = delegated.filter(
        (g) =>
          candidates.includes(g.grantee) &&
          (g.kind === 'delegated' ||
            (sibling && g.kind === 'yours' && g.grantee !== this.id))
      );
      if (extra.length) base = [...base, ...extra];
    }
    return applyChains(
      base,
      this.chainGrants(),
      participant,
      this.isDescendantOrWas
    );
  }

  /** Does `g` cover document (rtype, id) for read or update (the root and
   *  below, in its types)? */
  private covers(g: Grant, rtype: string, id: string): boolean {
    return (
      g.types.includes(rtype) &&
      (id === g.root.id || this.descFor(g)(rtype, id, g.root.id))
    );
  }

  /** Containment as grant `g` sees it: like isDescendantOrWas, except that
   *  a walk through a share document (to the subtree another home shared
   *  with this peer) counts only for a grant to the share's holder itself —
   *  its own participants. What was shared with a server is not shared on
   *  (Decided: no re-sharing). */
  private descFor(g: Grant): IsDescendant {
    if (!this.shareRoots.size) return this.isDescendantOrWas;
    return (rtype, childId, ancestorId) =>
      this.isDescendantOrWas(rtype, childId, ancestorId) &&
      this.sharesBetween(childId, ancestorId).every(
        (holder) => holder === g.grantee
      );
  }

  /** The holders of the share documents strictly between `childId` and its
   *  ancestor `ancestorId`, walking the index (a removed id by its recorded
   *  chain). */
  private sharesBetween(childId: string, ancestorId: string): string[] {
    const out: string[] = [];
    const seen = new Set<string>([childId]);
    const visit = (a: string): boolean => {
      if (a === ancestorId || seen.has(a)) return false;
      seen.add(a);
      if (this.index.rtypeOf(a) === SHARE_RTYPE) {
        const share = this.shareDoc(a);
        if (share) out.push(share.holder);
      }
      return true;
    };
    let cur = childId;
    for (;;) {
      const p = this.index.parentOf(cur) ?? this.aboveUnheld(cur)?.id;
      if (p === undefined) {
        for (const a of (this.tombChains.get(cur) ?? []).slice(1))
          if (!visit(a)) break;
        break;
      }
      if (p === null || !visit(p)) break;
      cur = p;
    }
    return out;
  }

  /** Does some grant in `grants` allow `need` on (rtype, id)? */
  private allows(
    grants: readonly Grant[],
    rtype: string,
    id: string,
    need: Right,
    channel?: string
  ): boolean {
    return grants.some((g) =>
      grantAllows(g, { rtype, id }, need, this.descFor(g), channel)
    );
  }

  /** May `peerId` read document (rtype, id) here, or its layer `layer`? Per
   *  document: it gets the document whole, or nothing; of the layers, those
   *  its grants name. */
  private readable(
    peerId: string,
    rtype: string,
    id: string,
    layer?: string
  ): boolean {
    return this.allows(this.grantsFor(peerId), rtype, id, 'read', layer);
  }

  /** Is `ref` in this peer's own tree, so that only our server may say
   *  anything about it beyond what our grants allow? */
  private ownsAgainst(sender: string, ref?: NodeRef | null): boolean {
    if (!ref || sender === this.upstream) return false;
    return ref.rtype === HOME_RTYPE
      ? ref.id === this.id
      : this.homeKey(ref.rtype, ref.id) === this.id;
  }

  /** Does `sender` speak for `home`: what it says of the documents there counts
   *  as said by it? The home itself does, the server of a tab's home, and our
   *  own server. Nobody else: to take a home's documents from a peer that only
   *  passes them on, each would have to be signed by the home. */
  private speaksFor(sender: string, home: string): boolean {
    return (
      sender === home ||
      sender === participantServer(home) ||
      sender === this.upstream
    );
  }

  /** May `sender` send us `env`, by whose documents it is about: the ones of a
   *  home it speaks for, its own writes if it is a participant of ours (we
   *  pass them on), and its own values that nobody saves (over a direct link). (Those to our own home are to be proven anyway.) */
  private maySay(
    sender: string,
    {
      rtype,
      id,
      origin,
      state,
      ch,
    }: Pick<OpEnvelope, 'rtype' | 'id' | 'origin' | 'state'> & { ch?: string },
    parent?: NodeRef | null
  ): boolean {
    if (
      origin === sender &&
      !state &&
      (this.isOwnParticipant(sender) || !this.channels.get(ch!)?.persisted)
    )
      return true;
    const home =
      rtype === HOME_RTYPE
        ? id
        : (this.homeKey(rtype, id) ??
          (parent?.rtype === HOME_RTYPE
            ? parent.id
            : parent
              ? this.homeKey(parent.rtype, parent.id)
              : undefined) ??
          this.lastHome(id) ??
          (parent ? this.lastHome(parent.id) : undefined));
    // Nobody knows: a tab believes its own server, others nobody.
    if (home === undefined) return sender === this.upstream;
    return home === this.id || this.speaksFor(sender, home);
  }

  /** Does its writer sign `env`? All but the values of a channel that says
   *  otherwise: what moves or goes may have been saved since, whatever
   *  channel its writer had it on. */
  private isSigned(env: OpEnvelope): boolean {
    return (
      env.ack !== undefined ||
      !(this.isValue(env) || env.op === 'layer') ||
      !!this.channels.get(env.ch)?.signed
    );
  }

  /** Does `env`, a write that nobody answers, count from `sender`: is it shown
   *  who wrote it, if it is to our home, or may `sender` say it? */
  private isProven(sender: string, env: OpEnvelope): boolean {
    if (this.routes.isSibling(sender)) return true;
    const mine = this.homeKey(env.rtype, env.id) === this.id;
    if (!mine) return this.maySay(sender, env);
    return !this.isSigned(env) || this.unproven([env]) === undefined;
  }

  /** Is `sender` a source for document (rtype, id): the issuer of a read
   *  grant we hold on it, or one of that issuer's own participants? A source
   *  sends only documents we may read; for our own nobody is one. */
  private isSourceFor(
    sender: string,
    rtype: string,
    id: string,
    /** Asked for a document below this one, not where it is held. */
    parent?: NodeRef
  ): boolean {
    if (this.ownsAgainst(sender, { rtype, id })) return false;
    const server = participantServer(sender);
    return this.receivedGrants().some(
      (g) =>
        !!g.rights.read &&
        (g.issuer === sender || g.issuer === server) &&
        (parent
          ? g.types.includes(rtype) &&
            (parent.id === g.root.id ||
              this.descFor(g)(parent.rtype, parent.id, g.root.id))
          : this.covers(g, rtype, id))
    );
  }

  /** Did `peer` (or the server it belongs to) grant us a write on (rtype,
   *  id)? A write may always travel to whoever lets us make it. */
  private grantorOfWrite(
    peer: string,
    rtype: string,
    id: string,
    layer?: string
  ): boolean {
    const server = participantServer(peer);
    return this.receivedGrants().some(
      (g) =>
        (g.issuer === peer || g.issuer === server) &&
        writesEntity(g, rtype, id, this.descFor(g), layer)
    );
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
    let cur = id;
    let curType: string | undefined = rtype;
    const seen = new Set<string>();
    for (;;) {
      if (curType === HOME_RTYPE) return cur;
      if (seen.has(cur)) return undefined;
      seen.add(cur);
      const p = this.index.has(cur)
        ? this.index.parentRefOf(cur)
        : this.aboveUnheld(cur);
      if (!p) return undefined;
      if (p.rtype === HOME_RTYPE) return p.id;
      if (p.rtype === SHARE_RTYPE) {
        const share = this.shareDoc(p.id);
        if (share) return share.home;
      }
      cur = p.id;
      curType = this.index.rtypeOf(p.id) ?? p.rtype;
    }
  }

  /** Who decides a committed write to (col, id): 'self' or a peer address.
   *  It is the home of the document's tree (`homeOf`), a short-lived one (a
   *  tab's) included: a tab decides its own home tree, its presence there;
   *  a subtree another home shared with us is decided by that home. With no
   *  home found, and with no `id` (what `canWrite()` asks): a participant's
   *  server, else this peer. */
  deciderFor(col: Collection<any>, id?: string): string {
    const fallback = this.upstream ?? 'self';
    if (id === undefined) return fallback;
    const h =
      this.homeOf(col.rtype, id) ??
      (this.upstream ? undefined : this.knownHome(col.rtype, id));
    if (h === undefined) return fallback;
    return h === this.id ? 'self' : h;
  }

  /** The home of a document that is gone here, sits below something that is,
   *  or whose create waits for its home. */
  private knownHome(rtype: string, id: string): string | undefined {
    const home = this.homeKey(rtype, id);
    if (home !== undefined) return home;
    for (const f of this.forwardedAcks.values())
      if (f.id === id && f.col.rtype === rtype) return f.home;
    return undefined;
  }

  /** The home a document this peer holds (or held: a tombstone) belongs to,
   *  for what this peer keeps and drops: the home its tree ends at
   *  (`homeOf`). For a removed document, the home recorded when it was
   *  removed, or found from the ancestors it had: the first one held here
   *  (a share document among them names the home), else the top of the
   *  chain, where a tree ends at its home (*inferred*: a hydrated tombstone
   *  whose home this peer does not hold). Undefined when no home is
   *  known. */
  private homeKey(rtype: string, id: string): string | undefined {
    if (this.index.has(id)) {
      const home = this.homeOf(rtype, id);
      if (home !== undefined) return home;
      // Below something that is gone here: what that was in.
      const seen = new Set<string>();
      let up: NodeRef | null | undefined = { rtype, id };
      while (up && this.index.has(up.id) && !seen.has(up.id)) {
        seen.add(up.id);
        up = this.index.parentRefOf(up.id);
      }
      return up && !this.index.has(up.id) ? this.homeKey(up.rtype, up.id) : undefined;
    }
    if (this.hiddenAbove.has(id)) return this.homeOf(rtype, id);
    if (this.tombHomes.has(id)) return this.tombHomes.get(id);
    const ancestors = (this.tombChains.get(id) ?? []).slice(1);
    for (const a of ancestors) {
      const t = this.index.rtypeOf(a);
      if (t === SHARE_RTYPE) {
        const share = this.shareDoc(a);
        if (share) return share.home;
      }
      if (t !== undefined) return this.homeOf(t, a);
    }
    return ancestors[ancestors.length - 1];
  }

  /** Whose `id` was, by the nearest above it that is gone (see `noteHome`). */
  private lastHome(id: string): string | undefined {
    const seen = new Set<string>();
    let up: string | null | undefined = id;
    while (up && this.index.has(up) && !seen.has(up)) {
      seen.add(up);
      up = this.index.parentRefOf(up)?.id;
    }
    return up ? this.lastHomes.get(up) : undefined;
  }

  /** Is `peer` one of this server's own participants? */
  private isOwnParticipant(peer: string): boolean {
    return peer !== this.id && participantServer(peer) === this.id;
  }

  /** The link a write to `decider` goes out on, or undefined when it can't
   *  be reached (or this peer decides it). Writes travel hop by hop toward
   *  their decider: a tab reaches another server's home through its own. */
  private hopToward(decider: string, exclude?: string): string | undefined {
    return decider === 'self' ? undefined : this.nextHop(decider, exclude);
  }

  /** PeerCore: can a write to `decider` leave this peer right now? */
  reachable(decider: string): boolean {
    return decider === 'self' || this.hopToward(decider) !== undefined;
  }

  // --- lazy loading (lazy.ts) ------------------------------------------------

  /** Loading on demand: ensure, retain, unload, completeness. */
  get lazy(): LazyApi {
    return this.lazyState;
  }

  /** Does this peer decide (ref.rtype, ref.id): is it in our tree? A
   *  document not in memory may be: storage answers (a load that finds
   *  nothing records it absent, and the write is decided as before). */
  private lazyDecides(ref: { rtype: string; id: string }): boolean {
    const col = this.collections.get(ref.rtype);
    if (!col) return false;
    if (!this.index.has(ref.id) && !this.upstream) return true;
    return this.deciderFor(col, ref.id) === 'self';
  }

  /** What a write we decide waits for before it is decided, or undefined
   *  when nothing: its document, the parent it names, and the reads its
   *  type's check declares (see Lazy.prepare). */
  private lazyWait(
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
        ? this.recall({ rtype: col.rtype, id }, data)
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
    const parent = named ?? this.index.parentRefOf(id);
    const places = w.op === 'move' || (w.op === 'upsert' && !path);
    if (places && where !== undefined && parent && this.isOrdered(col)) {
      // (The parent may have to be loaded first to know whether it is ours.)
      const before = waits[1];
      const find = () => this.findBeside(parent.id, id, where);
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
    const lazy = this.lazyState;
    if (!lazy.active) return undefined;
    const after = (): unknown =>
      op === 'remove'
        ? undefined
        : this.composeCandidate(col, op, id, path, data, col.replica.raw(id));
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
        return col.cfg.reads(doc as never, {
          prev: col.replica.raw(id) as never,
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
  private lazyHeld(root: string, ids: ReadonlySet<string>): boolean {
    // A set that is refused puts back what it changed: beside the rest.
    if (this.currentSet) return true;
    // Another home's: this peer's storage isn't asked for those, and what
    // brought them doesn't bring them twice.
    const rtype = this.index.rtypeOf(root);
    if (!rtype || this.homeKey(rtype, root) !== this.id) return true;
    for (const list of this.inSubs.values())
      for (const { sub } of list) {
        if (sub.bounded) {
          if (ids.has(sub.root!.id)) return true;
        } else if (sub.root) {
          if (ids.has(sub.root.id) || this.tree.isDescendant(root, sub.root.id))
            return true;
        } else
          for (const id of ids) {
            const t = this.index.rtypeOf(id);
            if (t && sub.types.includes(t)) return true;
          }
      }
    if (this.waiting().some((w) => ids.has(w.id))) return true;
    for (const id of ids) if (this.mail.busy(id)) return true;
    // What isn't saved can't be loaded again.
    for (const id of ids) {
      const col = this.collections.get(this.index.rtypeOf(id) ?? '');
      if (!col?.replica.has(id)) continue;
      if (!col.isSaved(id) || col.replica.layersOf(id).size) return true;
    }
    const above = new Set<string>();
    for (let cur = this.index.parentOf(root); cur; cur = this.index.parentOf(cur))
      above.add(cur);
    for (const col of this.collections.values())
      if (col.observesAny(ids, above)) return true;
    return false;
  }

  /** Drop a document from memory as unloading does: no taps (storage keeps
   *  it), no observers, no peers (nothing holds it). */
  private lazyUnloadLocal(rtype: string, id: string): void {
    const col = this.collections.get(rtype);
    col?.replica.forget(id, { origin: this.id, channel: col.baseOf(id) });
    this.indexRemove(id, rtype);
    this.blobService.noteUnloaded(id);
    if (rtype === MAILBOX_RTYPE) this.mail.unloaded(id);
  }

  lazyRead(id: string): void {
    if (this.lazyState.active) this.lazyState.touch(id);
    this.units.read(id);
  }

  /** PeerCore: a read of `id` missed. One we decide starts loading, one of a
   *  type we don't load has its unit subscribed; observers hear when it
   *  arrives. */
  lazyMiss(rtypes: string[], id: string): void {
    if (rtypes.some((t) => this.lazyUnknown(t, id)))
      this.lazyFind(rtypes, id).catch(() => {});
    this.wantUnit(rtypes, id, false);
  }

  /** PeerCore: something listed below `id`; an incomplete node we decide
   *  starts loading its subtree, else its unit is subscribed. */
  lazyList(rtypes: string[], id: string): void {
    this.wantUnit(rtypes, id, true);
    this.units.read(id);
    const lazy = this.lazyState;
    if (!lazy.active || lazy.isComplete(id)) return;
    const rtype = this.index.rtypeOf(id);
    if (!rtype || !this.lazyDecides({ rtype, id })) return;
    lazy.ensure({ rtype, id }, 'subtree').catch(() => {});
  }

  /** PeerCore: an observer watches `id`, or what is below it. */
  lazyWatch(rtypes: string[], id: string, below: boolean): void {
    if (below || !this.index.has(id)) this.wantUnit(rtypes, id, below);
  }

  /** PeerCore: load document `id`, of one of `rtypes`, now (see
   *  Collection.load). */
  async lazyFind(rtypes: string[], id: string): Promise<void> {
    const unit = this.wantUnit(rtypes, id, false);
    if (unit) return this.units.settled(unit);
    if (!this.lazyState.active) return;
    // Asked for as each type in turn: a loader answers for the type it is
    // asked for, but may bring the document in as another.
    for (const rtype of rtypes) {
      if (!this.lazyDecides({ rtype, id })) continue;
      await this.lazyState.ensure({ rtype, id }, 'node');
      if (this.index.has(id)) return;
    }
  }

  lazyUnknown(rtype: string, id: string): boolean {
    return (
      this.lazyState.needsLoad(rtype, id) && this.lazyDecides({ rtype, id })
    );
  }

  get inSet(): boolean {
    return this.currentSet !== null;
  }

  lazyIsLoading(id: string): boolean {
    if (this.lazyState.isLoading(id)) return true;
    return !this.index.has(id) && this.units.find(id)?.answered() === false;
  }

  lazyIsComplete(rtypes: string[], id: string): boolean {
    if (this.toSubscribe(rtypes, id, true).length)
      return this.units.find(id)?.answered() ?? false;
    return !this.lazyState.active || this.lazyState.isComplete(id);
  }

  // --- units (units.ts) --------------------------------------------------------------

  private *unitInterests(): Iterable<Interest> {
    for (const i of this.interests.values()) if (i.request.unit) yield i;
  }

  /** What holds a unit here: observers, and writes awaiting their answer. */
  private *watchedDocs(): Iterable<{ id: string; ask: () => void }> {
    for (const col of this.collections.values()) yield* col.watched();
    for (const w of this.waiting()) yield { id: w.id, ask: () => {} };
  }

  private closed = false;
  /** Subscriptions to units held in pendingIn wait for these documents. */
  private readonly unitsAwaited = new Set<string>();
  private unitsDue = false;

  /** Does `sub` select document (rtype, id), as it sits or, with `was`, as it
   *  sat before it was removed? */
  private selects(
    sub: SubScope,
    rtype: string,
    id: string,
    was = false
  ): boolean {
    return (
      subscriptionMatches(
        sub,
        rtype,
        id,
        was ? this.isDescendantOrWas : this.index.isDescendant
      ) &&
      (!sub.bounded || !this.lazyBetween(rtype, id, sub.root!.id))
    );
  }

  /** Is (rtype, id), below `root`, or something between them lazy? Then it is
   *  in another unit. */
  private lazyBetween(rtype: string, id: string, root: string): boolean {
    const isLazy = (t: string | undefined): boolean =>
      t !== undefined && !!this.collections.get(t)?.cfg.lazy;
    if (id === root) return false;
    if (isLazy(rtype)) return true;
    const seen = new Set([id]);
    let cur: string | null | undefined = id;
    for (;;) {
      const up: string | null | undefined =
        this.index.parentOf(cur) ?? this.tombChains.get(cur)?.[1];
      if (!up || up === root || seen.has(up)) return false;
      seen.add(up);
      if (isLazy(this.index.rtypeOf(up) ?? this.removedType(up))) return true;
      cur = up;
    }
  }

  /** The lazy type removed document `id` was of. */
  private removedType(id: string): string | undefined {
    for (const [rtype, col] of this.collections)
      if (col.cfg.lazy && col.replica.isTombstoned(id)) return rtype;
    return undefined;
  }

  /** The root of the unit held document `id` is in: its nearest lazy
   *  ancestor-or-self; without one, the topmost below the home. */
  private unitOf(id: string): NodeRef | undefined {
    const rtype = this.index.rtypeOf(id);
    if (rtype === undefined || !this.lazyState.onDemand(rtype)) return undefined;
    const seen = new Set<string>();
    let cur: NodeRef = { rtype, id };
    while (!seen.has(cur.id)) {
      seen.add(cur.id);
      if (this.collections.get(cur.rtype)?.cfg.lazy) break;
      const up = this.index.parentRefOf(cur.id);
      if (!up || !this.index.has(up.id)) break;
      if (up.rtype === HOME_RTYPE || up.rtype === SHARE_RTYPE) break;
      cur = up;
    }
    return { rtype: cur.rtype, id: cur.id };
  }

  /** What a subscription to the unit under `root` selects: every type that can
   *  sit in one. */
  private unitScope(root: NodeRef, channels?: string[]): SubScope {
    const types = [...this.models]
      .filter(([t, m]) => !m.lazy && this.lazyState.onDemand(t))
      .map(([t]) => t);
    if (!types.includes(root.rtype)) types.push(root.rtype);
    return {
      types,
      root: { rtype: root.rtype, id: root.id },
      bounded: true,
      ...(channels ? { channels } : {}),
    };
  }

  /** What `sub` selects here; undefined for the unit of a document that isn't
   *  here. */
  private scopeOf(sub: SubscriptionRequest): SubScope | undefined {
    if (!sub.unit) return sub;
    const root = this.unitOf(sub.unit.id);
    return root && this.unitScope(root, sub.channels);
  }

  /** The parents of documents this peer doesn't hold, above the units it
   *  subscribes. */
  private readonly unitsAbove = new Map<string, NodeRef>();

  private mapAbove(): void {
    this.unitsAbove.clear();
    for (const { above, sub } of this.interests.values()) {
      if (!above || !sub.root) continue;
      let cur = sub.root;
      for (const up of above) {
        this.unitsAbove.set(cur.id, up);
        cur = up;
      }
    }
  }

  /** What document `id`, which this peer doesn't hold, sits under. */
  private aboveUnheld(id: string): NodeRef | undefined {
    const share = this.shareByRoot.get(id);
    return share !== undefined
      ? { rtype: SHARE_RTYPE, id: share }
      : (this.unitsAbove.get(id) ?? this.hiddenAbove.get(id));
  }

  /** `SubOkMsg.above` for the unit under `root`. */
  private aboveUnit(peer: string, root: NodeRef): NodeRef[] {
    const grants = this.grantsFor(peer);
    const out: NodeRef[] = [];
    let cur = root;
    const seen = new Set<string>();
    while (!seen.has(cur.id)) {
      seen.add(cur.id);
      const up = this.index.parentRefOf(cur.id) ?? this.aboveUnheld(cur.id);
      if (!up) return out;
      // (By their roots alone: a covered folder may be of a type left out.)
      const { rtype, id } = up;
      if (
        rtype !== HOME_RTYPE &&
        !grants.some(
          (g) => id === g.root.id || this.descFor(g)(rtype, id, g.root.id)
        )
      )
        break;
      out.push({ rtype, id });
      cur = up;
    }
    const home = this.homeOf(cur.rtype, cur.id);
    if (home !== undefined) out.push({ rtype: HOME_RTYPE, id: home });
    return out;
  }

  /** What the units under some of `refs` sit below changed: tell who
   *  subscribes one and may not hold what moved. */
  private tellAbove(refs: readonly NodeRef[]): void {
    const moved = new Set(refs.map((r) => r.id));
    this.tellHidden((id) => moved.has(id));
    for (const [peer, subs] of this.inSubs)
      for (const { subId, sub } of subs)
        if (sub.bounded && moved.has(sub.root!.id) && this.links.has(peer))
          this.sendTo(peer, {
            t: 'sub_ok',
            subId,
            docs: [],
            tombstones: [],
            complete: [],
            watermark: this.clock.tick(),
            unit: sub.root,
            above: this.aboveUnit(peer, sub.root!),
            same: subId,
          });
  }

  /** What documents sit below that this peer doesn't hold, but others under
   *  them, as their source said (AboveMsg). */
  private readonly hiddenAbove = new Map<string, NodeRef>();

  /** What we told each peer of that kind: by document, what it sits below. */
  private readonly hiddenTold = new Map<
    string,
    Map<string, { of: NodeRef; said: string }>
  >();

  /** Is `peer` served document `ref`? */
  private isServed(peer: string, { rtype, id }: NodeRef): boolean {
    const col = this.collections.get(rtype);
    return (
      !!col?.replica.has(id) &&
      !this.isLocal(col, id) &&
      !!this.inSubs.get(peer)?.some((s) => this.selects(s.sub, rtype, id)) &&
      this.readable(peer, rtype, id)
    );
  }

  /** Before `msg` goes to `peer`: say what the parents in it that `peer` isn't
   *  served sit below, if it wasn't said. */
  private tellParents(peer: string, msg: MeshMessage): void {
    if (!this.inSubs.get(peer)?.length || this.routes.isSibling(peer)) return;
    const parents = new Map<string, NodeRef>();
    const add = (at?: Place): void => {
      const p = at?.parent;
      if (p && p.rtype !== HOME_RTYPE && p.rtype !== SHARE_RTYPE) parents.set(p.id, p);
    };
    if (msg.t === 'op' || msg.t === 'ack') add(msg.at);
    else if (msg.t === 'tx') for (const op of msg.ops) add(op.at);
    else if (msg.t === 'sub_ok') for (const d of msg.docs) add(d.at);
    if (!parents.size) return;
    this.say(
      peer,
      [...parents.values()].filter((p) => !this.isServed(peer, p))
    );
  }

  private say(peer: string, refs: readonly NodeRef[]): void {
    let told = this.hiddenTold.get(peer);
    const docs: AboveMsg['docs'] = [];
    for (const { rtype, id } of refs) {
      const of = { rtype, id };
      const up = this.aboveUnit(peer, of);
      const said = JSON.stringify(up);
      // (Whose it is, isn't known here either.)
      if (up.at(-1)?.rtype !== HOME_RTYPE || told?.get(id)?.said === said) continue;
      if (!told) this.hiddenTold.set(peer, (told = new Map()));
      told.set(id, { of, said });
      docs.push({ of, up });
    }
    if (docs.length) this.transmit(peer, { t: 'above', docs });
  }

  /** What some of the documents we told of sit below may have changed. */
  private tellHidden(which: (id: string) => boolean): void {
    for (const [peer, told] of this.hiddenTold)
      this.say(
        peer,
        [...told.values()].flatMap(({ of }) => (which(of.id) ? [of] : []))
      );
  }

  private handleAbove(from: string, msg: AboveMsg): void {
    if (!Array.isArray(msg.docs)) return;
    const isRef = (r: NodeRef | undefined): boolean =>
      typeof r?.id === 'string' && this.collections.has(r.rtype);
    const put: [string, NodeRef][] = [];
    for (const { of, up } of msg.docs) {
      if (!isRef(of) || !Array.isArray(up) || !up.every(isRef)) continue;
      const home = up.at(-1);
      if (home?.rtype !== HOME_RTYPE || home.id === this.id) continue;
      if (!this.speaksFor(from, home.id)) continue;
      const chain = [of, ...up];
      // Another home's stay as that says.
      if (
        chain.some(({ rtype, id }) => {
          const is = this.homeKey(rtype, id);
          return is !== undefined && is !== home.id && !this.speaksFor(from, is);
        })
      )
        continue;
      for (let i = 0; i + 1 < chain.length; i++) {
        const had = this.hiddenAbove.get(chain[i].id);
        if (had?.id === chain[i + 1].id) continue;
        put.push([chain[i].id, chain[i + 1]]);
      }
    }
    if (!put.length) return;
    // What is below them moves along.
    const moved = new Set(put.map(([id]) => id));
    for (const id of moved)
      for (const [d, up] of this.hiddenAbove) if (up.id === id) moved.add(d);
    const refs = [...moved].flatMap((id) =>
      this.index.has(id)
        ? []
        : this.index.childrenOf(id).flatMap((c) => this.refs(this.index.subtree(c)))
    );
    const was = this.servedAmong(refs.map((r) => r.id));
    for (const [id, up] of put) this.hiddenAbove.set(id, up);
    this.tellHidden(() => true);
    if (refs.length) this.serveMoved(refs, was, new Map());
  }

  private typesNamed(sub: UnitRequest): string[] {
    return [...new Set([sub.unit.rtype, ...(sub.as ?? [])])];
  }

  /** Has the unit `sub` asks for to be loaded before it can be served? */
  private unitToLoad(sub: UnitRequest): boolean {
    if (!this.lazyState.active) return false;
    const { id } = sub.unit;
    const root = this.unitOf(id);
    return root
      ? !this.lazyState.isWhole(root.id) && this.lazyDecides(root)
      : this.typesNamed(sub).some((t) => this.lazyUnknown(t, id));
  }

  /** Those of `rtypes` whose document `id`, or what of them is `below` it, is
   *  to be subscribed by unit: this peer doesn't load them, and no
   *  subscription of the app's brings them. */
  private toSubscribe(rtypes: string[], id: string, below: boolean): string[] {
    const held = this.index.rtypeOf(id);
    // (Of a removed one, whoever serves it says when it is back.)
    if (held !== undefined ? !below : this.tombChains.has(id)) return [];
    if (held !== undefined && this.homeKey(held, id) === this.id) return [];
    return rtypes.filter(
      (t) =>
        this.lazyState.onDemand(t) &&
        !this.lazyState.loads(t) &&
        (held === undefined || this.lazyState.onDemand(held)) &&
        ![...this.interests.values()].some(
          ({ auto, sub }) =>
            !auto &&
            sub.types.includes(t) &&
            (!sub.root ||
              (held !== undefined &&
                this.selects({ ...sub, types: [held] }, held, id)))
        )
    );
  }

  /** Subscribe the unit of `id`, a document of one of `rtypes` or (`below`) one
   *  they sit below, if it is to be and isn't. Returns the interest in it. */
  private wantUnit(
    rtypes: string[],
    id: string,
    below: boolean
  ): Interest | undefined {
    if (this.closed || this.units.recent(id))
      return this.units.recent(id) ? this.units.find(id) : undefined;
    const due = this.toSubscribe(rtypes, id, below);
    if (!due.length) return undefined;
    const held = this.index.rtypeOf(id);
    // What it may be: of these types or, listed below, whatever they sit under.
    const as = new Set(held !== undefined ? [held] : due);
    if (below && held === undefined)
      for (const t of as)
        for (const p of this.models.get(t)?.parents ?? [])
          if (this.lazyState.onDemand(p)) as.add(p);
    const [rtype, ...more] = as;
    return this.units.want({ rtype, id }, more);
  }

  /** `from` sent a document we don't hold, of a unit we have let go (it hadn't
   *  heard of that): nothing would keep it up to date. */
  private isStray(from: string, env: OpEnvelope): boolean {
    const { rtype, id } = env;
    return (
      this.lazyState.onDemand(rtype) &&
      !this.lazyState.loads(rtype) &&
      !this.isOwnParticipant(from) &&
      env.origin !== this.id &&
      this.homeKey(rtype, id) !== this.id &&
      !this.isSubscribed(rtype, id)
    );
  }

  private isSubscribed(rtype: string, id: string): boolean {
    for (const { sub } of this.interests.values())
      if (this.selects(sub, rtype, id, true)) return true;
    return false;
  }

  /** What a peer makes or puts where it subscribes nothing is no longer kept
   *  up to date, so that counts as reading it. */
  private keepWritten(rtype: string, w: LocalWrite): void {
    const { id } = w;
    if (this.closed || w.hydrateV || !this.lazyState.onDemand(rtype)) return;
    if (this.lazyState.loads(rtype)) return;
    if (!this.index.has(id) && w.op !== 'restore') return;
    if (this.homeKey(rtype, id) === this.id) return;
    if (this.isLocal(this.collections.get(rtype)!, id)) return;
    if (!this.isSubscribed(rtype, id)) this.units.want({ rtype, id }, []);
  }

  /** Has a source that may have the unit said whether it does? A participant
   *  speaks for its own home only: that it hasn't got it says nothing. */
  private isAnswered(interest: Interest): boolean {
    const legs = [...interest.legs.values()].filter(
      (l) => !this.routes.isSibling(l.peer)
    );
    if (legs.some((l) => l.status === 'active')) return true;
    const servers = legs.filter((l) => !isClientParticipant(l.peer));
    return (
      servers.length > 0 &&
      servers.every((l) => l.status === 'waiting' && !l.loading)
    );
  }

  /** `from` moved a document we don't hold into a unit we do: it took us for
   *  still holding the unit it comes from, which we had just let go. Ask for
   *  this one again. */
  private movedInUnheld(from: string, env: OpEnvelope): void {
    const up = env.at?.parent;
    const type = up && this.index.rtypeOf(up.id);
    if (!type || this.collections.get(env.rtype)?.cfg.lazy) return;
    if (this.index.has(env.id) || this.tombChains.has(env.id)) return;
    this.askAgain(from, type, up.id);
  }

  /** We couldn't take news from `from`. If it is of a unit that we just moved
   *  below what we don't hold, we don't know whose it is until `from` says
   *  where that is (tellAbove), or the move is undone: then ask for it again. */
  private missedInUnit(from: string, env: OpEnvelope): void {
    const id = this.index.has(env.id) ? env.id : env.at?.parent?.id;
    const type = id === undefined ? undefined : this.index.rtypeOf(id);
    if (id === undefined || !type || this.homeKey(type, id) !== undefined) return;
    for (const { sub, above, legs } of this.interests.values()) {
      const leg = legs.get(from);
      if (!leg || !sub.bounded || !this.selects(sub, type, id)) continue;
      if (above?.[0]?.id !== this.index.parentOf(sub.root!.id)) leg.missed = true;
    }
  }

  /** Ask for the units again that we missed news of, once we know whose they
   *  are. */
  private askMissed(): void {
    for (const leg of [...this.outSubs.values()]) {
      const { root } = leg.sub;
      if (!leg.missed || !root) continue;
      if (this.homeKey(root.rtype, root.id) === undefined) continue;
      this.dropLeg(leg, true);
      this.reconcileInterest(leg.interest);
    }
  }

  /** Have `from` send the units we hold `id` in once more. */
  private askAgain(from: string, rtype: string, id: string): void {
    for (const interest of [...this.interests.values()]) {
      const leg = interest.legs.get(from);
      if (!interest.request.unit || leg?.status !== 'active') continue;
      if (!this.selects(interest.sub, rtype, id)) continue;
      this.dropLeg(leg, true);
      this.reconcileInterest(interest);
    }
  }

  /** Interest `i` in a unit is in none we know of: let go of what it held. */
  private unplaceUnit(i: Interest): void {
    const left = i.sub;
    i.sub = NO_UNIT_YET;
    for (const l of i.legs.values()) l.sub = i.sub;
    // (Before it is forgotten where that sits.)
    this.forgetUncovered(left);
    i.above = undefined;
    this.mapAbove();
  }

  /** The source of `leg` has nothing for us of the unit it asks for. If that is
   *  its home, there is nothing: it went while we weren't linked, say. */
  private unitGone(leg: OutSub): void {
    const { interest } = leg;
    const { root } = interest.sub;
    if (
      interest.request.unit &&
      root &&
      this.homeKey(root.rtype, root.id) === leg.peer
    )
      this.unplaceUnit(interest);
    this.unitAnswered(interest);
  }

  private unitAnswered(interest: Interest, failed?: Error): void {
    if (interest.request.unit)
      this.units.answered(interest, (id) => this.index.has(id), failed);
  }

  /** A source answered which unit it is that `leg` asked for. False: nothing
   *  more to do with the answer. */
  private settleUnit(leg: OutSub, msg: SubOkMsg): boolean {
    const { interest } = leg;
    const root = msg.unit;
    if (!root || typeof root.id !== 'string' || !this.collections.has(root.rtype))
      return false;
    if (msg.same !== undefined) {
      const other = this.outSubs.get(msg.same);
      if (other?.status !== 'active' || other.sub.root?.id !== root.id) {
        // We have ended that one since: ask for it whole.
        this.dropLeg(leg, true);
        this.reconcileInterest(interest);
        return false;
      }
    }
    interest.above = (Array.isArray(msg.above) ? msg.above : []).filter(
      (r) => typeof r?.id === 'string' && this.collections.has(r.rtype)
    );
    if (interest.sub.root?.id !== root.id) {
      interest.sub = this.unitScope(root, interest.request.channels);
      for (const l of interest.legs.values()) l.sub = interest.sub;
    }
    this.mapAbove();
    if (leg.missed && msg.same === leg.subId) {
      this.askMissed();
      if (!this.outSubs.has(leg.subId)) return false;
    }
    leg.missed = false;
    if (!interest.auto) return true;
    // It is the unit that is held from here on, wherever `ref` goes.
    interest.request = { unit: interest.sub.root! };
    for (const other of this.interests.values())
      if (
        other !== interest &&
        other.auto &&
        other.sub.root?.id === root.id
      ) {
        // (The one that is served stays.)
        if (msg.same === undefined) this.units.merge(other, interest);
        else {
          this.units.merge(interest, other);
          this.unitAnswered(other);
          return false;
        }
      }
    return true;
  }

  /** Document `id` is placed elsewhere, comes or goes: who waits for it is
   *  answered, and the app's subscriptions to a unit follow their document,
   *  once the set it is in is through. */
  private unitsShift(id: string): void {
    this.units.moved(id);
    const awaited = this.unitsAwaited.has(id);
    if (this.unitsDue || (!awaited && !this.unitsFollowed().length)) return;
    this.unitsDue = true;
    queueMicrotask(() => {
      this.unitsDue = false;
      if (this.closed) return;
      if (this.unitsAwaited.size) this.admitPending();
      for (const i of [...this.unitsFollowed()]) {
        const { id: ref } = i.request.unit!;
        const rtype = this.index.rtypeOf(ref);
        if (
          rtype !== undefined
            ? this.selects(i.sub, rtype, ref)
            : this.tombChains.has(ref)
        )
          continue;
        for (const leg of [...i.legs.values()]) this.dropLeg(leg, true);
        this.unplaceUnit(i);
        this.reconcileInterest(i);
      }
    });
  }

  /** The app's subscriptions to units that are served, by a document in the
   *  unit other than its root. */
  private unitsFollowed(): Interest[] {
    return [...this.interests.values()].filter(
      (i) =>
        !i.auto &&
        i.request.unit !== undefined &&
        i.sub.root !== undefined &&
        i.sub.root.id !== i.ref
    );
  }

  /** The committed documents this peer holds, as `validate` sees them
   *  outside a set (see StoreView). */
  store(): StoreView {
    return this.replicaView;
  }

  private readonly replicaView: StoreView = {
    get: <D>(rtype: string, id: string) =>
      this.collections.get(rtype)?.replica.raw(id) as D | undefined,
    descendants: (rootId: string, rtype?: string) =>
      this.index
        .subtree(rootId)
        .slice(1)
        .filter((d) => rtype === undefined || this.index.rtypeOf(d) === rtype),
    parentOf: (rtype: string, id: string) =>
      this.collections.get(rtype)?.replica.placeOf(id)?.parent,
  };

  /** What we deliver to `peer`: the grants we issued that cover it ('yours');
   *  to a server, the grants we issued that narrow one it issued us
   *  ('chain', for it to check); to our own participants also the grants we
   *  issued to others ('delegated'), the grants we received that cover them
   *  ('yours') and the chain grants we received ('chain'), so a tab can
   *  check the peers that write to it directly. */
  private grantsDeliveredTo(peer: string): DeliveredGrant[] {
    const own = participantServer(peer) === this.id && peer !== this.id;
    const candidates = granteeCandidates(peer);
    const fromPeer = new Set(
      (this.received.get(peer) ?? [])
        .filter((g) => g.kind === 'yours' && g.issuer === peer)
        .map((g) => g.id)
    );
    const out: DeliveredGrant[] = [];
    for (const g of this.grantStore.list()) {
      if (candidates.includes(g.grantee)) out.push({ ...g, kind: 'yours' });
      else if (g.narrows !== undefined && fromPeer.has(g.narrows))
        out.push({ ...g, kind: 'chain' });
      else if (own && this.cfg.delegateGrants !== false)
        out.push({ ...g, kind: 'delegated' });
    }
    if (own) {
      // Not a participant's grant on its home: it lets us (its server) cache
      // that home, which concerns none of our other participants.
      for (const g of this.receivedGrants())
        if (candidates.includes(g.grantee) && !this.isOwnParticipant(g.issuer))
          out.push(g);
      for (const g of this.chainGrants()) out.push({ ...g, kind: 'chain' });
    }
    return out;
  }

  private deliverGrants(peer: string): void {
    this.transmit(peer, { t: 'grants', grants: this.grantsDeliveredTo(peer) });
  }

  // --- keys -------------------------------------------------------------------------
  //
  // What proves who wrote something (signing.ts). A server states which keys
  // its tabs have; statements go ahead of what the tabs write, over the same
  // links.

  /** The keys the grants for `peer` name: those issued here, and on a tab its
   *  server's. */
  private namedKeys(peer: string): string[] {
    const delegated = this.upstream
      ? (this.received.get(this.upstream) ?? []).filter(
          (g) => g.kind === 'delegated'
        )
      : [];
    return [
      ...new Set(
        [...this.grantStore.list(), ...delegated].flatMap((g) =>
          g.grantee === peer && g.key !== undefined ? [g.key] : []
        )
      ),
    ];
  }

  /** Write the key a server shows on its link into the grants for it that name
   *  none: from its first direct link on, it is known by that key. One that
   *  another grant for it contradicts isn't taken. */
  private pinKeys(): void {
    for (const g of this.grantStore.list()) {
      const { grantee } = g;
      if (
        g.key !== undefined ||
        this.grantStore.isDerived(g.id) ||
        grantee === this.upstream ||
        isClientParticipant(grantee) ||
        !this.links.has(grantee)
      )
        continue;
      const key = this.keyRing.shownBy(grantee);
      const named = this.namedKeys(grantee);
      if (key === undefined || (named.length && !named.includes(key))) continue;
      this.collection(GRANT_RTYPE).set(g.id, 'key', key, { undo: false });
    }
  }

  /** State which key our tab `tab` has, if that is due: it is new, or the last
   *  statement is half over. Returns whether it did. */
  private stateKey(tab: string): boolean {
    const key = this.keyRing.shownBy(tab);
    if (key === undefined) return false;
    const from = this.now();
    const had = this.keyStated.get(tab);
    if (had?.key === key && had.until - from > STATEMENT_MS / 2)
      return false;
    this.keyStated.set(
      tab,
      this.signer.state({ who: tab, key, from, until: from + STATEMENT_MS })
    );
    if (this.keyTimer === undefined) {
      this.keyTimer = setInterval(
        () => this.renewKeys(),
        STATEMENT_MS / 4
      );
      (this.keyTimer as { unref?: () => void }).unref?.();
    }
    return true;
  }

  private renewKeys(): void {
    for (const tab of this.ownParticipants()) this.stateKey(tab);
    this.sendKeys();
  }

  /** Tell each linked peer the statements it needs and hasn't had. */
  private sendKeys(): void {
    const now = this.now();
    for (const [tab, s] of this.keyStated)
      if (s.until < now) this.keyStated.delete(tab);
    const mine = [...this.keyStated.values()];
    let all: KeyStatement[] | undefined;
    for (const peer of this.links.keys()) {
      if (peer === this.upstream) continue;
      let due: KeyStatement[];
      if (this.upstream)
        due = (all ??= this.keyRing.statements()).filter(
          (s) => s.who === this.id
        );
      else if (this.isOwnParticipant(peer))
        due = [...mine, ...(all ??= this.keyRing.statements())];
      else due = this.sharesWith(peer) ? mine : [];
      let sent = this.keysSent.get(peer);
      if (!sent) this.keysSent.set(peer, (sent = new Set()));
      const keys = due.filter((s) => !sent.has(s.sig));
      if (!keys.length) continue;
      for (const s of keys) sent.add(s.sig);
      this.transmit(peer, { t: 'keys', keys });
    }
  }

  private handleKeys(keys: KeyStatement[]): void {
    if (!Array.isArray(keys)) return;
    let news = false;
    for (const s of keys) if (this.keyRing.take(s)) news = true;
    if (news) this.sendKeys();
  }

  /** Why the writes `ops` of an incoming set can't be from whom they say, if
   *  so: this peer, their home, checks each one's signature with a key it
   *  knows of its writer. */
  private unproven(ops: readonly OpEnvelope[]): string | undefined {
    const sets = new Map<string, OpEnvelope[]>();
    for (const op of ops) {
      if (typeof op.sig !== 'string') return 'unsigned';
      const set = sets.get(op.sig);
      if (set) set.push(op);
      else sets.set(op.sig, [op]);
    }
    for (const set of sets.values()) {
      const { origin } = set[0];
      if (set.some((op) => op.origin !== origin)) return 'bad-signature';
      const last = Math.max(...set.map((op) => op.v!.t));
      const keys = this.keyRing.of(origin, last);
      // For values that aren't saved, a server may sign for its tabs
      // (sendAgain): it is who says which keys they have.
      if (
        set.every(
          (op) =>
            (this.isValue(op) || op.op === 'layer') &&
            !this.channels.get(op.ch)?.persisted
        )
      )
        keys.push(...this.keyRing.of(participantServer(origin), last));
      if (!keys.length) return `unknown-key: '${origin}'`;
      if (!this.signer.verifyWrites(set, keys)) return 'bad-signature';
    }
    return undefined;
  }

  /** How many `batchGrants` are open: a change to our grants waits. */
  private grantBatches = 0;
  /** Our grants changed and nobody has been told. */
  private grantsDue = false;
  private flushingGrants = false;

  /** Our grants changed: tell everyone it concerns, admit what is now covered,
   *  drop what no longer is — now, or once the set or batch that changes them
   *  is in. */
  private flushGrants(): void {
    if (this.flushingGrants || this.grantBatches) return;
    if (this.currentSet || this.heldNotes) return;
    this.flushingGrants = true;
    try {
      while (this.grantsDue) {
        // Which `via:` grants there are depends on the others.
        this.renarrowForTabs();
        this.pinKeys();
        this.grantsDue = false;
        for (const peer of this.links.keys()) this.deliverGrants(peer);
        this.sendKeys();
        this.sendRosters();
        this.admitPending();
        this.revalidateInSubs();
      }
    } finally {
      this.flushingGrants = false;
    }
  }

  /** Run `fn`, handling the grant changes it makes once at the end. Returns
   *  whether there were any. */
  private batchGrants(fn: () => void): boolean {
    this.grantBatches++;
    try {
      fn();
    } finally {
      this.grantBatches--;
    }
    const due = this.grantsDue;
    this.flushGrants();
    return due;
  }

  /** The id of the grant a server issues its own tabs under a grant `g`
   *  another server issued it (see `narrowForTabs`). */
  private static viaId(g: Grant): string {
    return 'via:' + g.issuer + ':' + g.id;
  }

  /** A server keeps, for each grant another server `sender` issued it, a
   *  grant of the same scope to its own tabs that narrows it. That keeps "a
   *  grant to a server covers its participants" true under chain checking:
   *  the issuer applies a grant to us for our tabs only through these, so a
   *  tab's write into a shared subtree is checked by its author through
   *  this chain. (What our tabs may read of the cache here, they reach under
   *  their ordinary grant on our home, through the share document; see
   *  descFor.) The mesh issues and revokes them. App code that issues its
   *  own grant narrowing `g` (naming it in `narrows`) decides for its tabs
   *  itself: no `via:` grant is kept for `g` then. */
  private narrowForTabs(sender: string, grants: DeliveredGrant[]): void {
    if (this.upstream || sender === this.id || isClientParticipant(sender))
      return;
    const prefix = 'via:' + sender + ':';
    const narrowedByApp = new Set(
      this.grantStore
        .list()
        .filter((g) => g.narrows !== undefined && !g.id.startsWith('via:'))
        .map((g) => g.narrows)
    );
    const want = new Map<string, GrantInput>();
    for (const g of grants) {
      if (g.kind !== 'yours' || g.issuer !== sender || g.grantee !== this.id)
        continue;
      if (narrowedByApp.has(g.id)) continue;
      want.set(MeshPeer.viaId(g), {
        id: MeshPeer.viaId(g),
        grantee: this.id,
        root: g.root,
        types: g.types,
        rights: g.rights,
        narrows: g.id,
      });
    }
    for (const g of this.grantStore.list()) {
      if (!g.id.startsWith(prefix)) continue;
      const next = want.get(g.id);
      if (!next) this.grantStore.remove(g.id);
      else if (sameGrant(g, next)) want.delete(g.id);
    }
    for (const g of want.values()) this.grantStore.add(g);
  }

  /** Our own grants changed: whether a `via:` grant is kept depends on them
   *  (see `narrowForTabs`). */
  private renarrowForTabs(): void {
    for (const [sender, list] of this.received)
      this.narrowForTabs(sender, list);
  }

  private handleGrants(senderId: string, grants: DeliveredGrant[]): void {
    // What `senderId`'s grants let us read that its new delivery may not:
    // decided after the delivery is in (see forgetUnreadable).
    const lost = this.lostReads(this.received.get(senderId) ?? [], grants);
    const before = lost.length ? this.heldReadableBy(lost) : [];
    this.received.set(senderId, grants);
    // It may have learned our key only now (`Grant.key`).
    this.keysSent.delete(senderId);
    this.sendKeys();
    // A change of our own grants (the narrowing ones) is told to everyone,
    // `senderId` and our own participants included.
    const changed = this.batchGrants(() =>
      this.narrowForTabs(senderId, grants)
    );
    // Our own participants hear about what we were granted.
    if (!changed)
      for (const peer of this.links.keys())
        if (participantServer(peer) === this.id && peer !== this.id)
          this.deliverGrants(peer);
    this.sendRosters();
    // Chain grants from `senderId` change what its participants may do here;
    // our server's delivery changes what anyone may do here (delegated).
    if (senderId === this.upstream || !this.upstream) {
      this.admitPending();
      this.revalidateInSubs();
      this.mail.recheck();
    }
    if (this.isOwnParticipant(senderId)) this.syncTabHome(senderId);
    this.reconcileInterests();
    // Who gets a snapshot from it first compares with that (handleSubOk).
    if (![...this.outSubs.values()].some((l) => l.peer === senderId))
      this.sendAgain(senderId);
    // Forgotten while the share documents still place what is forgotten,
    // so our tabs are told (DropMsg) before a withdrawn share goes.
    if (before.length) this.forgetUnreadable(before);
    this.syncShares(senderId, grants);
  }

  /** The read grants in `old` that `next` no longer gives in full: gone, or
   *  narrowed (another root, fewer types, no read). Empty when nothing was
   *  lost — a delivery that only adds is the common case. */
  private lostReads(
    old: readonly DeliveredGrant[],
    next: readonly DeliveredGrant[]
  ): DeliveredGrant[] {
    return old.filter((g) => {
      if (g.kind !== 'yours' || !g.rights.read) return false;
      const now = next.find((n) => n.id === g.id && n.issuer === g.issuer);
      return (
        !now ||
        now.kind !== 'yours' ||
        !now.rights.read ||
        now.root.id !== g.root.id ||
        !g.types.every((t) => now.types.includes(t))
      );
    });
  }

  /** The documents (and tombstones) this peer holds that one of `grants`
   *  lets it read. */
  private heldReadableBy(
    grants: readonly Grant[]
  ): { rtype: string; id: string }[] {
    const out: { rtype: string; id: string }[] = [];
    for (const [rtype, col] of this.collections) {
      if (!grants.some((g) => g.types.includes(rtype))) continue;
      const ids = [
        ...col.replica.ids(),
        ...col.replica.tombstones().map((t) => t.id),
      ];
      for (const id of ids)
        if (grants.some((g) => this.covers(g, rtype, id)))
          out.push({ rtype, id });
    }
    return out;
  }

  /** A grant was withdrawn or narrowed: forget the documents in `held` that
   *  no received read grant covers any more, unless this peer keeps them
   *  for itself (its home, its pending writes). Only on a live link: a link
   *  that drops leaves the grants it delivered (and the caches they cover)
   *  in place until its next delivery or snapshot. */
  private forgetUnreadable(held: { rtype: string; id: string }[]): void {
    const grants = this.receivedGrants().filter((g) => g.rights.read);
    const out = held.filter(({ rtype, id }) => {
      const col = this.collections.get(rtype);
      if (!col || this.isKept(col, id)) return false;
      return !grants.some((g) => this.covers(g, rtype, id));
    });
    if (out.length) this.forgetDocs(out);
  }

  /** A server caches the home tree of each linked participant that lets it
   *  read it (the participant's home grant, see issueHomeGrant): one
   *  interest per participant, in the types the grant names that this
   *  server has open. Kept in line with that grant; ended when the grant
   *  goes or the link drops (onPeerDisconnected). */
  private syncTabHome(tab: string): void {
    if (this.upstream) return;
    const g = (this.received.get(tab) ?? []).find(
      (x) =>
        x.kind === 'yours' &&
        x.issuer === tab &&
        !!x.rights.read &&
        x.root.rtype === HOME_RTYPE &&
        x.root.id === tab
    );
    const types = g
      ? g.types.filter((t) => this.collections.get(t)?.stores)
      : [];
    const had = this.tabHomes.get(tab);
    if (
      had &&
      types.length === had.sub.types.length &&
      types.every((t) => had.sub.types.includes(t))
    )
      return;
    if (had) {
      this.tabHomes.delete(tab);
      for (const leg of [...had.legs.values()]) this.dropLeg(leg, true);
    }
    if (!types.length || !this.links.has(tab)) return;
    const interest = this.newInterest(
      { types, root: { rtype: HOME_RTYPE, id: tab } },
      undefined,
      tab
    );
    this.tabHomes.set(tab, interest);
    this.reconcileInterest(interest);
  }

  localWrite<T extends object>(c: Collection<T>, w: LocalWrite): WriteHandle {
    const col = c as unknown as AnyCollection;
    // A commit clears the previews it lands on, here at once. If it is
    // refused, everyone else has to hear that they are over.
    const ends = this.ownPreviews(col, w);
    this.warnUnbatched(col.rtype, w);
    const h = this.write(col, w);
    if (w.op === 'upsert' || w.op === 'move' || w.op === 'restore')
      this.afterTx(() => this.keepWritten(col.rtype, w));
    const out = !ends.length
      ? h
      : {
          ack: h.ack.then((o) => {
            if (o.status === 'rejected' || o.status === 'reverted')
              this.endPreviews(col, w.id, ends);
            return o;
          }),
        };
    if (!w.partOf && !w.quiet) this.watch(out, this.infoOf(col.rtype, w));
    return out;
  }

  private write(col: AnyCollection, w: LocalWrite): WriteHandle {
    let ch = this.channels.get(w.channel);
    if (!ch) throw new Error(`unknown channel '${w.channel}'`);
    if (!w.hydrateV) {
      if (!ch.persisted)
        w = { ...w, data: roundFloats(col.cfg.fields, w.op, w.path, w.data) };
      const base = col.replica.baseOf(w.id);
      const value = w.op === 'upsert' || w.op === 'patch' || w.op === 'fields';
      if (base === undefined) {
        if (value && !ch.persisted && (w.op !== 'upsert' || w.path))
          return done({
            status: 'rejected',
            reason: `not-found: ${col.rtype} '${w.id}'`,
          });
      } else if (!value) {
        // Where it sits and that it goes: said where the document is.
        w = { ...w, channel: base };
        ch = this.channels.get(base)!;
      } else if (col.order.above(w.channel, base)) return this.writeLayer(col, w);
      else if (w.channel !== base && (w.op !== 'upsert' || w.path))
        // A field of a document that isn't saved: saving it saves all of it.
        w = {
          ...w,
          op: 'upsert',
          path: undefined,
          data: this.composeCandidate(
            col,
            w.op,
            w.id,
            w.path,
            w.data,
            col.replica.raw(w.id)
          ),
        };
    }
    const meta = { origin: this.id, channel: w.channel, hydrate: !!w.hydrateV };

    // A guarded write is always part of a set: its own, if none is open.
    const guarded = ch.persisted && !w.hydrateV;
    // A write this peer decides waits for what it needs loaded (lazy.ts).
    // Inside an open set it can't wait: what isn't loaded is refused there
    // (checkWrite), so code writing in a set ensures first.
    if (guarded && !this.currentSet && this.lazyState.active) {
      const { before, after, at = 'end' } = w.at ?? {};
      // Behind one that waits and is about the same documents.
      const { parent } = w.at ?? w.place ?? {};
      const first = [w.id, parent?.id, before, after].flatMap(
        (id) => (id !== undefined && this.writesWaiting.get(id)) || []
      );
      if (first.length && !w.queued)
        return this.waits(
          w.id,
          Promise.all(first).then(() =>
            this.closed ? CLOSED : this.write(col, { ...w, queued: true }).ack
          )
        );
      const wait = w.loaded
        ? undefined
        : this.lazyWait(
            col,
            w,
            (w.at ?? w.place)?.parent ??
              this.index.parentRefOf(before ?? after ?? '') ??
              (w.op === 'upsert' && !w.path && !this.index.has(w.id)
                ? this.defaultParent(col.rtype)
                : undefined),
            w.place
              ? w.place.where
              : before !== undefined
                ? { before }
                : after !== undefined
                  ? { after }
                  : w.at || !this.index.has(w.id)
                    ? at
                    : undefined
          );
      if (wait) {
        const again = async (done?: () => void): Promise<WriteOutcome> => {
          // (Its storage may be closed, too.)
          if (this.closed) return CLOSED;
          try {
            return this.write(col, { ...w, queued: true, loaded: true }).ack;
          } finally {
            done?.();
          }
        };
        return this.waits(w.id, wait.then(again, () => again()));
      }
    }
    if (guarded && !this.currentSet)
      return this.runLocalSet(() => this.writeStamped(col, ch, w, meta));
    return this.writeStamped(col, ch, w, meta);
  }

  /** The write to `id` that `ack` is the end of waits for something: later ones
   *  about the document go behind it. */
  private waits(id: string, ack: Promise<WriteOutcome>): WriteHandle {
    const over = ack.then(
      () => {},
      () => {}
    );
    this.writesWaiting.set(id, over);
    void over.then(() => {
      if (this.writesWaiting.get(id) === over) this.writesWaiting.delete(id);
    });
    return { ack };
  }

  /** A stamped local write (see localWrite); a guarded one inside the open
   *  batch, in the set of its home. */
  private writeStamped(
    col: AnyCollection,
    ch: ChannelProps,
    w: LocalWrite,
    meta: { origin: string; channel: string; hydrate: boolean }
  ): WriteHandle {
    const outer = this.currentSet;
    if (!outer || w.hydrateV || (!ch.persisted && !w.partOf))
      return this.writeInSet(col, ch, w, meta);
    const { batch } = outer;
    // (What a write takes along is part of one this peer decides.)
    const to = w.partOf
      ? { part: this.partOfHome(batch, 'self'), lost: false }
      : this.partFor(batch, col, w);
    if ('refused' in to) return done({ status: 'rejected', reason: to.refused });
    const { part, lost } = to;
    if (this.replaying?.entry) part.replayed.add(this.replaying.entry);
    this.currentSet = part;
    try {
      const h = this.writeInSet(col, ch, w, meta);
      if (lost && part.failed !== undefined) this.failBatch(batch, part.failed);
      return h;
    } finally {
      this.currentSet = outer;
    }
  }

  private writeInSet(
    col: AnyCollection,
    ch: ChannelProps,
    w: LocalWrite,
    meta: { origin: string; channel: string; hydrate: boolean }
  ): WriteHandle {
    const guarded = ch.persisted && !w.hydrateV;
    const set = guarded || w.partOf ? this.currentSet : null;
    if (set?.failed !== undefined)
      return done({ status: 'rejected', reason: set.failed });

    // Where a whole document goes. A create isn't in the containment index
    // yet: placed now, so who decides it and the grant check can see where it
    // sits (applying indexes it for real).
    const fresh = !this.index.has(w.id);
    const base = col.replica.baseOf(w.id);
    // Saves a document that wasn't.
    const promotes =
      w.op === 'upsert' && base !== undefined && base !== w.channel;
    let placed = false;
    if (
      w.op === 'move' ||
      w.op === 'restore' ||
      (w.op === 'upsert' && !w.path)
    ) {
      const held = col.replica.placeOf(w.id);
      const at =
        w.op === 'move' && !held
          ? { refused: `not-found: ${col.rtype} '${w.id}'` }
          : this.resolvePlace(col, w);
      const why =
        'refused' in at
          ? at.refused
          : this.placeRefusal(
              col,
              w.id,
              at,
              w.hydrateV || (at === held && !promotes)
                ? undefined
                : {
                    decides: this.deciderFor(col, w.id) === 'self',
                    removed: this.isRemoved,
                    base: w.channel,
                  }
            );
      if (why !== undefined) {
        // A refused write of a set refuses the set (see batch).
        if (set) this.failSet(set, why);
        return done({ status: 'rejected', reason: why });
      }
      w = { ...w, place: at as Place };
      if (!col.replica.has(w.id))
        placed = this.placeUnstored(col.rtype, w.id, w.place!);
      // Settled here and now, unless another home decides.
      const { parent, order, where } = w.place!;
      if (where && this.deciderFor(col, w.id) === 'self')
        w.place = { parent, order };
    }
    const unplace = () => {
      if (placed) this.indexRemove(w.id);
    };
    // A write that may bring a removed document back clears its recorded
    // place: kept to put back if the write is taken back.
    const preTomb = set ? this.tombPlace(w.id) : undefined;
    const decider = this.deciderFor(col, w.id);
    // A refused write of a set refuses the set (see batch).
    const reject = (reason: string, current?: unknown): WriteHandle => {
      unplace();
      if (set) this.failSet(set, reason);
      return done(
        current === undefined
          ? { status: 'rejected', reason }
          : { status: 'rejected', reason, current }
      );
    };
    if (set) {
      if (set.decider !== decider)
        return reject(
          this.index.has(w.id)
            ? 'cross-home'
            : `not-found: ${col.rtype} '${w.id}'`
        );
    }
    if (w.op === 'restore')
      return this.writeRestore(col, w, set!, decider, reject, unplace);
    if (w.op === 'unsave')
      return this.writeUnsave(col, w, set!, decider, reject);

    // Validate local writes too (fail fast; corrections apply locally). A
    // corrected write becomes a whole-document upsert of the corrected doc.
    const after: (() => void)[] = [];
    let data = w.data;
    let corrected = false;
    if (w.op !== 'remove' && ch.validated) {
      try {
        const checked = this.checkWrite(
          col,
          w.op,
          w.id,
          w.path,
          w.data,
          this.id,
          {
            doc: col.replica.raw(w.id),
            parent: (w.place ?? col.replica.placeOf(w.id))?.parent,
            hydrate: !!w.hydrateV,
            decides: decider === 'self',
            store: this.replicaView,
            afterCommit: (fn) => after.push(fn),
          }
        );
        if (checked) {
          ({ data, corrected } = checked);
          if (corrected)
            w = {
              ...w,
              op: 'upsert',
              path: undefined,
              data,
              place: w.place ?? col.replica.placeOf(w.id),
            };
        }
      } catch (e) {
        return reject(errMsg(e));
      }
    }
    // Kept for when it comes, it would show here and nowhere else.
    if (guarded && (w.op === 'patch' || w.op === 'fields') && !col.replica.has(w.id))
      return reject(`not-found: ${col.rtype} '${w.id}'`);

    if (guarded && decider !== 'self') {
      const had = col.replica.has(w.id);
      if (!this.hopToward(decider)) return reject('authority-offline');
      // Nobody let us make this write: it would never leave this peer.
      // (Who issues a grant of our server, it decides by what we hold.)
      if (
        !this.grantorOfWrite(decider, col.rtype, w.id) &&
        !(col.rtype === GRANT_RTYPE && !had && decider === this.upstream)
      )
        return reject('denied', col.get(w.id));
    }

    // A removal takes what sits below along.
    const takes =
      w.op === 'remove' &&
      !w.hydrateV &&
      !w.partOf &&
      col.replica.has(w.id);
    const docs = takes ? this.removedDocs(col, w.id) : undefined;
    const removedFrom = takes ? this.spotOf(col.rtype, w.id) : undefined;
    const removal = takes ? this.clock.tick() : undefined;
    if (takes && decider === 'self') {
      // An unsaved one is no part of the set, which may be refused already:
      // nor is what goes with it.
      const outer = this.currentSet;
      if (!set) this.currentSet = null;
      try {
        this.takeBelow(col, w.id, removal!);
      } finally {
        this.currentSet = outer;
      }
      if (set?.failed !== undefined)
        return done({ status: 'rejected', reason: set.failed });
    }

    const pre = set ? col.replica.captureState(w.id) : undefined;
    const v =
      w.hydrateV ??
      (w.partOf
        ? this.partStamp(col, w.id, w.partOf.v)
        : (removal ?? this.clock.tick()));
    const carried =
      takes && guarded && decider !== 'self'
        ? this.applyCarried(
            this.below(w.id)
              .reverse()
              .map((d) => ({ op: 'remove' as const, ...d })),
            v,
            this.id,
            { envs: set?.envs }
          )
        : [];
    set?.entries.push(...carried);

    // Undo-log: only genuine committed (persisted, non-hydrate) writes
    // that this peer authors directly — never previews, hydration, or the
    // inverse/forward replays of an undo/redo (those move the stacks by hand).
    //
    // `undo: false` opts a write out explicitly, for changes that are not
    // document edits at all (see WriteOpts.undo). It suppresses the entry only;
    // the write still replicates, persists and acks like any other.
    const loggable =
      w.undo !== false &&
      // Undoing a revoke would grant again, unseen.
      col.rtype !== GRANT_RTYPE &&
      !w.partOf &&
      this.replayMode === 'none' &&
      guarded;
    // Saving a document creates it, as far as undo goes.
    const before =
      loggable && !promotes ? col.replica.raw(w.id) : undefined;
    // Undone, it is unsaved again; one that was only shown until a commit took
    // its place (a preview) goes, like any created document.
    const wasUnsaved = promotes && !this.channels.get(base!)?.clearedByBase
      ? {
          base,
          by: col.replica.creatorOf(w.id)?.by ?? this.id,
          doc: col.replica.raw(w.id),
        }
      : undefined;
    const from = loggable && !promotes
      ? (removedFrom ?? this.spotOf(col.rtype, w.id))
      : undefined;

    // For removes, routing/ancestry must be resolved before the index entry dies.
    const preRecipients =
      w.op === 'remove'
        ? this.recipients(col, w.id)
        : w.op === 'move'
          ? this.holders(col, w.id)
          : undefined;
    const isLocal = ch.local;

    const change = col.applyOp(w.op, w.id, w.path, data, v, meta, w.place);
    if (!change) {
      // LWW no-op (stale hydrate)
      unplace();
      return done({ status: 'unguarded' });
    }
    const undoEntry = loggable
      ? makeUndoEntry(
          col.rtype,
          w.id,
          { doc: before, spot: from },
          { doc: col.replica.raw(w.id), spot: this.spotOf(col.rtype, w.id) }
        )
      : undefined;
    if (undoEntry && wasUnsaved) undoEntry.unsaved = wasUnsaved;
    if (undoEntry && takes) Object.assign(undoEntry, { docs, removal: v });
    // Bound now, not at push time: with a remote decider the entry is logged
    // on ack, by which point the batch has long since closed.
    const undoGroup = undoEntry ? this.currentGroup : null;

    const opId = guarded && decider !== 'self' ? uuid() : undefined;
    const env = this.envelope(col, { ...w, data }, v, opId);
    set?.envs.add(env);
    if (base === undefined && w.op === 'upsert') this.firm.add(env);
    if (!isLocal) this.fanout(col, env, preRecipients, decider);
    this.startBeat();
    if (decider === 'self' && change.op === 'upsert' && pre && !pre.doc) {
      this.layersAfter(col, w.id);
      this.tellParked(col, w.id);
    }

    if (!set) {
      // Hydrate or runtime: in as applied, not part of a set's decision.
      for (const f of after) this.runAfter(f);
      return done({ status: 'unguarded' });
    }
    set.after.push(...after);
    const entry: SetEntry = {
      col,
      id: w.id,
      pre: pre!,
      channel: w.channel,
      opId,
      unplace: fresh,
      preTomb,
    };
    set.entries.push(entry);
    if (undoEntry) set.undos.push(undoEntry);

    if (decider === 'self') {
      // We decide: tap = persistence; a throw refuses the set.
      try {
        this.runSetTaps(col, change);
      } catch (e) {
        this.failSet(set, errMsg(e));
        return done({
          status: 'rejected',
          reason: errMsg(e),
          current: col.get(w.id),
        });
      }
      if (set.failed !== undefined)
        return done({ status: 'rejected', reason: set.failed });
      // Logged (as the corrected value, if corrected) once the set is in.
      if (undoEntry && corrected) undoEntry.after = data;
      const outcome: WriteOutcome = corrected
        ? { status: 'corrected', value: data }
        : { status: 'acked' };
      const ack = new Promise<WriteOutcome>((resolve) =>
        set.settles.push({ resolve, outcome, undo: undoEntry, undoGroup })
      );
      return { ack };
    }

    // Remote decider: register the pending guarded write. The undo entry
    // rides the pending record — pushed only once the decider confirms.
    return {
      ack: this.awaitAck(opId!, {
        col,
        id: w.id,
        hop: this.hopToward(decider)!,
        stamp: v,
        pre: pre!,
        undo: undoEntry,
        undoGroup,
        unplace: fresh,
        preTomb,
        carried,
        write: { op: w.op, path: w.path, data, meta, place: w.place },
      }),
    };
  }

  // --- transport events ---------------------------------------------------------------

  /** A link came up: tell the peer what it may do here. Our subscriptions
   *  reach it once it has told us the same (handleGrants); the snapshot that
   *  answers each reconciles whatever changed while the link was down, so
   *  callers subscribe once and keep their handle. */
  private onPeerConnected(peerId: string, link: PeerLink): void {
    // First on the link, before anything else: which protocol and models we
    // speak. The link is used once the other side's version message matches.
    this.incompatible.delete(peerId);
    this.opening.set(peerId, link);
    const mine: VersionMsg = {
      t: 'version',
      protocol: MESH_PROTOCOL,
      models: this.modelsHash,
      key: this.signer.keys.public,
    };
    link.send(mine);
    const early = this.earlyVersion.get(peerId);
    if (early) {
      this.earlyVersion.delete(peerId);
      this.handleVersion(peerId, early);
    }
  }

  /** The other side's version message: open the link if it speaks our versions, else
   *  keep it unused and report it. */
  private handleVersion(peerId: string, msg: VersionMsg): void {
    const link = this.opening.get(peerId);
    if (!link) {
      // Before the transport told us about the link (or on one already
      // open, which a well-behaved peer never does): keep it for then.
      if (!this.links.has(peerId)) this.earlyVersion.set(peerId, msg);
      return;
    }
    this.opening.delete(peerId);
    const theirs = { protocol: msg.protocol, models: String(msg.models) };
    if (
      theirs.protocol !== MESH_PROTOCOL ||
      theirs.models !== this.modelsHash
    ) {
      this.refuseLink(peerId, {
        id: peerId,
        reason: theirs.protocol !== MESH_PROTOCOL ? 'protocol' : 'models',
        theirs,
      });
      return;
    }
    this.keyRing.show(peerId, msg.key);
    this.openLink(peerId, link);
  }

  private refuseLink(peerId: string, why: MeshIncompatible): void {
    this.opening.delete(peerId);
    this.incompatible.set(peerId, why);
    console.warn(
      `[mesh] not talking to ${peerId}: ${why.reason} version differs` +
        (why.theirs
          ? ` (theirs ${why.theirs.protocol}/${why.theirs.models}, ours ${MESH_PROTOCOL}/${this.modelsHash})`
          : ' (it sent no version message)')
    );
    this.notifyStatus();
  }

  /** Say so when `peer` shows another key than our grants for it name: what it
   *  writes here will be refused. */
  private warnOtherKey(peer: string): void {
    const key = this.keyRing.shownBy(peer);
    const named = this.namedKeys(peer);
    if (named.length && !named.includes(key ?? ''))
      console.warn(
        `[mesh] ${peer} shows another key than its grants name: its writes are refused (a server keeps its key pair in identity.keys)`
      );
  }

  private openLink(peerId: string, link: PeerLink): void {
    this.links.set(peerId, link);
    this.batchGrants(() => this.pinKeys());
    this.warnOtherKey(peerId);
    this.startClockSync(peerId);
    this.keysSent.delete(peerId);
    if (this.isOwnParticipant(peerId)) this.stateKey(peerId);
    this.sendKeys();
    this.deliverGrants(peerId);
    this.rosterSent.delete(peerId);
    this.sendRosters();
    this.announceLinks();
    this.reconcileInterests();
    this.linkChanged(peerId);
    this.mailLink(peerId, true);
    this.blobService.peerLinked(peerId);
    this.notifyStatus();
  }

  /** The link to `peer` came up or dropped: the shares it is the home of
   *  say so (ShareDoc.link). Nothing else about a share changes: a link
   *  drop is not a grant loss. */
  private linkChanged(peer: string): void {
    if (this.upstream) return;
    for (const share of this.collection(SHARE_RTYPE).all())
      if (share.home === peer && share.holder === this.id)
        this.shareDue(share.id);
  }

  /** Tell our server which participants we get data from directly (see
   *  LinksMsg): a link with an ACTIVE subscription over it. A link alone
   *  isn't enough — if the subscription was refused, nothing flows over it,
   *  and our server must keep relaying. */
  private announceLinks(): void {
    const server = this.upstream;
    if (!server || !this.links.has(server)) return;
    const peers = new Set<string>();
    for (const s of this.outSubs.values())
      if (s.peer !== server && s.status === 'active' && this.links.has(s.peer))
        peers.add(s.peer);
    const msg: LinksMsg = { t: 'links', peers: [...peers].sort() };
    const keep = this.routes.kept();
    if (keep.length) msg.keep = keep;
    const key = JSON.stringify(msg);
    if (key === this.linksSent) return;
    this.linksSent = key;
    this.transmit(server, msg);
  }

  private onPeerDisconnected(peerId: string): void {
    this.opening.delete(peerId);
    this.earlyVersion.delete(peerId);
    if (this.incompatible.delete(peerId)) this.notifyStatus();
    if (!this.links.has(peerId)) return; // never opened: nothing to undo
    this.links.delete(peerId);
    this.hiddenTold.delete(peerId);
    this.sentOnce.delete(peerId);
    this.shapes.forget(peerId);
    for (const s of this.inSubs.get(peerId) ?? []) this.repair.ended(s.subId);
    this.inSubs.delete(peerId);
    this.pendingIn.delete(peerId);
    this.directLinks.delete(peerId);
    this.pairs?.forget(peerId);
    this.routes.drop(peerId);
    this.rosterSent.delete(peerId);
    // Our server again (a new link): it has heard nothing from us yet.
    if (peerId === this.upstream) this.linksSent = '';
    if (this.rosters.delete(peerId) && peerId === this.upstream)
      this.notifyWanted();
    this.sendRosters();
    this.stopClockSync(peerId);
    this.blobService.peerGone(peerId);
    for (const leg of [...this.outSubs.values()])
      if (leg.peer === peerId) this.dropLeg(leg, false);
    this.writersGone(peerId);
    if (isClientParticipant(peerId)) this.forgetShortLivedHome(peerId);
    // What it granted us stays known (the next delivery replaces it): a space
    // someone shared with us is still theirs to decide while they are away —
    // read-only, not ours.
    this.announceLinks();
    this.reconcileInterests();
    this.linkChanged(peerId);
    this.mailLink(peerId, false);
    this.notifyStatus();
  }

  /** A binary frame: bytes of a blob, or a document's values (shapes.ts). */
  private onFrame(senderId: string, bytes: Uint8Array): void {
    const frame = decodeFrame(bytes);
    if (frame?.header.t !== 'op')
      return this.blobService.handleFrame(senderId, bytes);
    this.onValues(senderId, () => [this.shapes.decode(senderId, frame) ?? []].flat());
  }

  private onValues(senderId: string, read: () => OpEnvelope[]): void {
    let msgs: OpEnvelope[];
    try {
      msgs = read();
    } catch (e) {
      console.warn(`[mesh] dropped a frame from ${senderId}: ${errMsg(e)}`);
      return;
    }
    for (const msg of msgs) this.onMessage(senderId, msg);
  }

  private onMessage(senderId: string, msg: MeshMessage): void {
    if (msg.t === 'version') return this.handleVersion(senderId, msg);
    if (!this.links.has(senderId)) {
      // A peer that talks before its version message speaks an older protocol.
      if (this.opening.has(senderId))
        this.refuseLink(senderId, { id: senderId, reason: 'protocol' });
      return;
    }
    if (!soundStamps(msg)) {
      console.warn(`[mesh] dropped a malformed '${msg.t}' from ${senderId}`);
      return;
    }
    switch (msg.t) {
      case 'shape':
        return this.onValues(senderId, () => this.shapes.learn(senderId, msg));
      case 'blob_get':
        return this.blobService.handleGet(senderId, msg);
      case 'blob_err':
        return this.blobService.handleErr(senderId, msg);
      case 'blob_more':
        return this.blobService.handleMore(senderId, msg);
      case 'blob_cancel':
        return this.blobService.handleCancel(senderId, msg);
      case 'links':
        this.directLinks.set(senderId, new Set(msg.peers));
        if (this.isOwnParticipant(senderId) && this.pairs?.setKept(senderId, msg.keep))
          this.sendRosters();
        return;
      case 'grants':
        return this.handleGrants(senderId, msg.grants);
      case 'keys':
        return this.handleKeys(msg.keys);
      case 'roster':
        return this.handleRoster(senderId, msg);
      case 'signal':
        return this.routeSignal(msg, senderId);
      case 'sub_wait': {
        const leg = this.outSubs.get(msg.subId);
        if (leg?.peer === senderId && leg.status === 'pending') {
          clearTimeout(leg.timer);
          leg.status = 'waiting';
        }
        if (leg?.peer === senderId) {
          leg.loading = msg.loading;
          if (!msg.loading) this.unitGone(leg);
        }
        return;
      }
      case 'op':
        if (this.isDirect(msg)) this.noteSiblingTraffic(msg.origin);
        this.blobService.noteIngress(senderId, msg);
        return this.handleOp(senderId, msg);
      case 'tx':
        this.blobService.noteIngress(senderId, msg);
        return this.handleTx(senderId, msg.ops);
      case 'above':
        if (this.routes.isSibling(senderId)) return;
        return this.handleAbove(senderId, msg);
      case 'drop':
        if (this.routes.isSibling(senderId)) return;
        return this.handleDrop(senderId, msg);
      case 'gone':
        if (this.routes.isSibling(senderId)) return;
        return this.handleGone(senderId, msg);
      case 'sub':
        return this.handleSub(senderId, msg);
      case 'sum':
        if (this.routes.isSibling(senderId)) return;
        return this.repair.onSum(senderId, msg);
      case 'sums':
        return this.repair.onSums(senderId, msg);
      case 'sum_ask':
        return this.repair.offer(senderId, msg.subId, msg.except);
      case 'sub_ok':
        this.blobService.noteIngress(senderId, msg);
        return this.handleSubOk(senderId, msg);
      case 'sub_err': {
        const leg = this.outSubs.get(msg.subId);
        if (leg?.peer !== senderId) return;
        this.dropLeg(leg, false);
        if (leg.interest.request.unit)
          this.unitAnswered(leg.interest, new Error(msg.reason));
        // The next read asks again.
        if (leg.interest.auto && !leg.interest.legs.size) leg.interest.end();
        return;
      }
      case 'unsub': {
        const list = this.inSubs.get(senderId);
        if (list)
          this.inSubs.set(
            senderId,
            list.filter((s) => s.subId !== msg.subId)
          );
        const waiting = this.pendingIn.get(senderId);
        if (waiting)
          this.pendingIn.set(
            senderId,
            waiting.filter((s) => s.subId !== msg.subId)
          );
        return;
      }
      case 'ack':
        if (this.routes.isSibling(senderId)) return;
        return this.handleAck(senderId, msg);
      case 'mail':
        return this.handleMail(senderId, msg);
      case 'ping':
        // Answer immediately — any handling delay inflates the rtt estimate.
        return this.sendTo(senderId, {
          t: 'pong',
          seq: msg.seq,
          tSent: msg.tSent,
          tRemote: this.now(),
        });
      case 'pong':
        return this.handlePong(senderId, msg);
    }
  }

  // --- incoming ops ----------------------------------------------------------------------

  private handleOp(senderId: string, env: OpEnvelope): void {
    if (this.refuseUnknown(senderId, [env])) return;
    const col = this.collections.get(env.rtype)!;
    const ch = this.channels.get(env.ch)!;
    if (this.routes.isSibling(senderId) && !this.siblingOpOk(senderId, env))
      return;
    if (env.origin === this.id) return void this.refuseOwn(senderId, [env]);
    if (!env.v || ch.local || !col.order.has(env.ch)) return;
    if (env.op === 'layer') return this.handleLayer(senderId, env, col);
    // A write that arrives alone is a set of one; one of a stream is
    // applied and passed on, nothing else.
    if (
      ch.transport === 'lossy' &&
      col.replica.has(env.id) &&
      this.isValue(env)
    )
      return this.handleFrame(senderId, env, col);
    return this.applySet(senderId, [env]);
  }

  /** Refuse one incoming committed op: nack its writer with what stands, and
   *  — when we decide it and a forwarder may already hold it — restate that
   *  to everyone. */
  private refuseOp(
    senderId: string,
    col: AnyCollection,
    env: OpEnvelope,
    reason: string
  ): void {
    if (env.ack)
      this.sendTo(senderId, {
        t: 'ack',
        opId: env.ack,
        status: 'rejected',
        reason,
        ...this.standing(col, env.id),
        rtype: env.rtype,
        id: env.id,
      });
    if (!env.ack && this.deciderFor(col, env.id) === 'self') {
      // Never here, and its writer is told so (tellIfGone): nothing to say.
      if (
        cameFrom(senderId, env) &&
        !col.replica.has(env.id) &&
        !col.replica.isTombstoned(env.id)
      )
        return;
      // To count where the refused write is held, it must be newer.
      if (env.v && env.v.t <= this.now() + FAR_AHEAD) this.clock.observe(env.v);
      if (!env.ack) this.shake(env.id);
      this.issueCanonical(col, env.id);
    }
  }

  /** This peer, the home, took a create of `id` over its removal, by a peer
   *  that still held it, and so where it sat there. Another move, or a
   *  refusal of that one, may have it elsewhere at some peer: say where it
   *  is. */
  private placeAnew(col: AnyCollection, id: string): void {
    const at = col.replica.placeOf(id);
    const v = col.replica.rootStamp(id);
    if (!at?.v || !v || compareHLC(at.v, v) === 0) return;
    this.localWrite(col, {
      op: 'move',
      id,
      channel: col.baseOf(id),
      place: { parent: at.parent, order: at.order },
      undo: false,
    });
  }

  /** This peer, the home, took a create of `id`. Field writes that came
   *  while there was no document count now, and nobody else has them. */
  private tellParked(col: AnyCollection, id: string): void {
    if (this.upstream || !col.replica.pathStampsOf(id)) return;
    for (const p of this.holders(col, id)) this.sendWhole(id, p);
  }

  private shake(id: string): void {
    if (this.upstream) return;
    const old = this.shakenSince();
    for (const [k, at] of this.shaken) {
      if (at > old) break;
      this.shaken.delete(k);
    }
    this.shaken.delete(id); // re-insert: Map order = age
    this.shaken.set(id, this.now());
  }

  private shakenSince(): number {
    return this.now() - (this.cfg.ackTimeoutMs ?? 4000) * 2;
  }

  private isShaken(id: string): boolean {
    return (this.shaken.get(id) ?? -Infinity) > this.shakenSince();
  }

  /** A write without an ack arrived from its writer (or the writer's server).
   *  If its document (or one above) was removed and brought back while it was
   *  on its way, the writer has let go of the document, and of this write with
   *  it: it gets the document back as it is here. If there is none, it is told
   *  so. */
  private answerUnacked(
    peer: string,
    { col, env, guarded, decider }: {
      col: AnyCollection;
      env: OpEnvelope;
      guarded: boolean;
      decider: string;
    }
  ): void {
    if (guarded || !cameFrom(peer, env)) return;
    if (decider !== 'self') {
      if (
        !col.replica.has(env.id)
          ? env.op === 'remove' && this.isShaken(env.id)
          : col.ancestorChain(env.id).some((d) => this.isShaken(d)) &&
            this.holders(col, env.id).includes(peer)
      ) {
        // It may take that for newer than what it wrote on top meanwhile.
        this.shake(env.id);
        this.sendState(col, env.id, peer);
        // After what the open set still sends.
        this.notifyLater(() => this.tellIfGone(peer, col, env.id));
      }
      return;
    }
    if (!col.replica.has(env.id)) {
      if (env.op !== 'remove' || this.isShaken(env.id))
        this.notifyLater(() => this.tellIfGone(peer, col, env.id));
      return;
    }
    // A move that lost to another: where it went may be gone at the writer.
    if (
      env.op === 'move' &&
      col.replica.placeOf(env.id)?.parent?.id !== env.at?.parent?.id
    )
      this.shake(env.id);
    if (
      col.ancestorChain(env.id).some((d) => this.isShaken(d)) &&
      this.holders(col, env.id).includes(peer)
    ) {
      this.shake(env.id);
      this.sendWhole(env.id, peer);
    }
  }

  /** `peer`'s write to `id` was refused. The refusal carries what stands; if
   *  nothing does, or nothing it may read (the same answer for both), it is
   *  to forget the document: what it goes back to may rest on another
   *  refused write, or be gone since. */
  private tellIfGone(peer: string, col: AnyCollection, id: string): void {
    if (!col.stores) return;
    if (!col.replica.has(id) || !this.readable(peer, col.rtype, id))
      this.transmit(peer, {
        t: 'drop',
        docs: [{ rtype: col.rtype, id }],
        refused: true,
      });
  }

  // --- incoming sets ---------------------------------------------------------------------
  //
  // Several committed writes that one batch issued (see TxMsg), or one write
  // that arrived alone. A set has one home, which decides it whole. Checked
  // as a whole before any of it is applied: who decides (one home for its
  // guarded writes), grants and `validate` for every op — each against the
  // documents the earlier ops of the set leave behind. One refusal refuses
  // the set. Then applied in order; observers are
  // notified once all of it is in, and what we pass on goes out as a tx
  // again. Where this peer decides, the set commits as a unit
  // (`MeshPeerConfig.commitSet`): a tap that throws refuses all of it.

  private handleTx(senderId: string, ops: OpEnvelope[]): void {
    if (this.routes.isSibling(senderId)) {
      for (const e of ops) if (e.t === 'op') this.handleOp(senderId, e);
      return;
    }
    if (this.refuseUnknown(senderId, ops)) return;
    // Layers are no part of the set's decision: they go on the documents as it
    // leaves them. Anything else that isn't a write to a document (an older
    // or newer sender) is handled one by one.
    const docs = ops.filter((e) => e.op !== 'layer');
    const together = docs.every((e) => {
      const col = this.collections.get(e.rtype);
      return (
        e.t === 'op' &&
        e.v !== undefined &&
        !!col?.order.has(e.ch) &&
        !this.channels.get(e.ch)?.local
      );
    });
    if (!together) {
      for (const e of ops) if (e.t === 'op') this.handleOp(senderId, e);
      return;
    }
    if (docs.length) this.applySet(senderId, docs);
    for (const e of ops)
      if (e.op === 'layer' && e.t === 'op') this.handleOp(senderId, e);
  }

  /** Our own writes, coming back, are dropped (loop suppression); one that asks
   *  us to decide it isn't ours, and refuses its set. */
  private refuseOwn(senderId: string, ops: OpEnvelope[]): boolean {
    if (!ops.some((e) => e.origin === this.id && e.ack)) return false;
    this.refuseAll(senderId, ops, 'denied');
    return true;
  }

  private refuseAll(senderId: string, ops: OpEnvelope[], reason: string): void {
    for (const { ack, rtype, id } of ops)
      if (ack)
        this.sendTo(senderId, {
          t: 'ack',
          opId: ack,
          status: 'rejected',
          reason,
          rtype,
          id,
        });
  }

  /** Is there an op of a type or on a channel nobody declared here among
   *  `ops`? Peers that talk declare the same (see declarationHash), so this
   *  is an error of the sender: said here and to it, and none of the set is
   *  taken. */
  private refuseUnknown(senderId: string, ops: OpEnvelope[]): boolean {
    const bad = ops.find(
      (e) => !this.collections.get(e.rtype)?.stores || !this.channels.get(e.ch)
    );
    if (!bad) return false;
    const reason = this.collections.get(bad.rtype)?.stores
      ? `unknown-channel: '${bad.ch}'`
      : `unknown-type: '${bad.rtype}'`;
    console.error(
      `[mesh] refused ${bad.op} of ${bad.rtype} '${bad.id}' from ${senderId}: ${reason}`
    );
    this.refuseAll(senderId, ops, reason);
    return true;
  }

  /** Apply an incoming set with observer notifications held until all of it
   *  is in and what we pass on bundled per recipient; then its `afterCommit`
   *  callbacks. */
  private applySet(senderId: string, ops: OpEnvelope[], loaded = false): void {
    if (this.refuseOwn(senderId, ops)) return;
    // Sets this peer decides wait for what they need loaded (lazy.ts); a
    // sender's later sets wait behind them, so its writes keep their order.
    if ((this.lazyState.active || this.cfg.loader?.removed) && !loaded) {
      const queued = this.lazyQueues.get(senderId);
      const waits = ops.flatMap((env) => {
        const col = this.collections.get(env.rtype);
        if (!col || env.origin === this.id) return [];
        const w = this.lazyWait(col, env, env.at?.parent, env.at?.where);
        return w ? [w] : [];
      });
      if (queued || waits.length) {
        const run = async (): Promise<void> => {
          const ready = await Promise.allSettled(waits);
          if (this.closed) return;
          try {
            this.applySet(senderId, ops, true);
          } finally {
            for (const r of ready) if (r.status === 'fulfilled') r.value();
          }
        };
        const next = (queued ?? Promise.resolve()).then(run, run);
        const tail = next.finally(() => {
          if (this.lazyQueues.get(senderId) === tail)
            this.lazyQueues.delete(senderId);
        });
        this.lazyQueues.set(senderId, tail);
        return;
      }
    }
    const notes: (() => void)[] = [];
    const outerNotes = this.heldNotes;
    this.heldNotes = notes;
    let after: (() => void)[] = [];
    try {
      this.txScope(() => {
        try {
          after = this.applyTx(senderId, ops);
        } finally {
          this.heldNotes = outerNotes;
        }
      });
    } finally {
      this.heldNotes = outerNotes;
      for (const note of notes) this.notifyLater(note);
      for (const f of after) this.runAfter(f);
      this.flushGrants();
      this.flushShares();
    }
  }

  /** Check and apply one incoming set (see above). Returns the `afterCommit`
   *  callbacks to run once it is out. */
  private applyTx(senderId: string, ops: OpEnvelope[]): (() => void)[] {
    // Where a restore puts its root is the home's to say, not the sender's.
    const kept = (env: OpEnvelope) => {
      const k =
        env.op === 'restore'
          ? this.removedTrees.get(removalKey(env.id, env.data))
          : undefined;
      return k?.docs[0].rtype === env.rtype ? k : undefined;
    };
    const items = ops
      .filter((e) => e.origin !== this.id) // loop suppression
      .flatMap((env) => {
        const col = this.collections.get(env.rtype);
        const ch = this.channels.get(env.ch);
        if (!col || !ch) return [];
        const arrived = env;
        const back = kept(env);
        if (back) env = { ...env, at: this.placeAt(env.id, back.spot) };
        // Saved here since its writer moved or removed it.
        if ((env.op === 'move' || env.op === 'remove') && col.isSaved(env.id))
          env = { ...env, ch: col.baseOf(env.id) };
        return [
          {
            col,
            ch,
            env,
            /** As it arrived. */
            arrived,
            data: env.data,
            corrected: false,
            provisional: false,
            /** A write in flight to be decided (it carries an ack). */
            guarded: !!env.ack,
            decider: 'self',
            preRecipients: undefined as string[] | undefined,
            change: null as AppliedChange<Record<string, unknown>> | null,
            v: env.v,
            /** It created the document. */
            fresh: false,
            /** What the set had queued to go out when this applied. */
            queued: null as Map<string, number> | null,
            /** A restore: what came back. */
            back: undefined as NodeRef[] | undefined,
            /** Its validate's afterCommit callbacks. */
            after: [] as (() => void)[],
          },
        ];
      });
    if (!items.length) return [];
    type Item = (typeof items)[number];
    // The documents as the ops checked so far leave them (undefined: removed).
    const staged = new Map<string, unknown>();
    /** Where they put the documents they place, by id. */
    const places = new Map<string, Place>();
    const typeOf = new Map<string, string>();
    /** The channel they base a document on, by id. */
    const bases = new Map<string, string>();
    const putPlace = (rtype: string, id: string, place: Place): void => {
      places.set(id, place);
      typeOf.set(id, rtype);
    };
    /** What sits below `rootId` as they leave the tree. */
    const belowNow = (rootId: string): { key: string; id: string; rtype: string }[] => {
      const up = (d: string) =>
        places.get(d)?.parent?.id ?? this.index.parentOf(d);
      const all = new Set(
        [rootId, ...places.keys()].flatMap((d) => [d, ...this.index.subtree(d)])
      );
      all.delete(rootId);
      return [...all].flatMap((id) => {
        const seen = new Set<string>();
        let cur = up(id);
        while (cur && cur !== rootId && !seen.has(cur)) {
          seen.add(cur);
          cur = up(cur);
        }
        const rtype = typeOf.get(id) ?? this.index.rtypeOf(id);
        return cur === rootId && rtype
          ? [{ key: `${rtype}\0${id}`, id, rtype }]
          : [];
      });
    };
    // What checks that look up another document see: the set's earlier ops
    // over the committed replica.
    const store: StoreView = {
      get: <D>(rtype: string, id: string) => {
        const k = `${rtype}\0${id}`;
        return (
          staged.has(k)
            ? staged.get(k)
            : this.collections.get(rtype)?.replica.raw(id)
        ) as D | undefined;
      },
      descendants: (rootId: string, rtype?: string) =>
        belowNow(rootId)
          .filter(
            (d) =>
              (rtype === undefined || d.rtype === rtype) &&
              !(staged.has(d.key) && staged.get(d.key) === undefined)
          )
          .map((d) => d.id),
      parentOf: (rtype: string, id: string) => {
        const k = `${rtype}\0${id}`;
        if (staged.has(k) && staged.get(k) === undefined) return undefined;
        return (
          places.get(id) ?? this.collections.get(rtype)?.replica.placeOf(id)
        )?.parent;
      },
    };
    const provisional: string[] = [];
    // Place a create where it says it goes, so subtree grants match it (and
    // the ops after it that sit under it).
    const place = (it: Item): void => {
      const { col, env } = it;
      if (it.provisional || col.replica.has(env.id)) return;
      if (env.op !== 'upsert' && env.op !== 'restore') return;
      if (isPlace(env.at) && this.placeUnstored(env.rtype, env.id, env.at)) {
        provisional.push(env.id);
        it.provisional = true;
      }
    };
    // What a check of the place of an op sees: the set's earlier ops.
    const live: LivePlaces = {
      decides: true,
      parentOf: (id) => places.get(id)?.parent?.id,
      baseOf: (id) => bases.get(id),
      removed: (p: NodeRef): boolean => {
        const k = `${p.rtype}\0${p.id}`;
        return staged.has(k)
          ? staged.get(k) === undefined
          : this.isRemoved(p);
      },
    };
    // Restated before the provisional places go: a create that a forwarder
    // already applied reaches it as a removal only while it is placed — so
    // the creates after the op that failed are placed too.
    const refuse = (reason: string): (() => void)[] => {
      // Nobody awaits a verdict: news of what was decided elsewhere. What we
      // can't take of it must not cost us the rest.
      if (items.length > 1 && !items.some((it) => it.guarded)) {
        for (const id of provisional) this.unplace(id);
        return items.flatMap((it) => this.applyTx(senderId, [it.arrived]));
      }
      for (const it of items) this.missedInUnit(senderId, it.env);
      for (const it of items) place(it);
      for (const it of items) this.refuseOp(senderId, it.col, it.env, reason);
      for (const { col, env } of items) this.layersAgain(col, env.id, senderId);
      for (const id of provisional) this.unplace(id);
      const told = new Set<string>();
      for (const { col, env, decider: d } of items) {
        if (!env.ack && !cameFrom(senderId, env)) continue;
        if (d !== 'self') {
          // Passed on by nobody: it stays as it is here. A refusal says how
          // that is, and nobody answers the rest.
          if (!env.v || told.has(env.id)) continue;
          told.add(env.id);
          if (
            !col.replica.has(env.id) ||
            !this.holders(col, env.id).includes(senderId)
          )
            this.tellIfGone(senderId, col, env.id);
          else if (!env.ack) {
            // Over what its writer wrote on top meanwhile, too.
            this.shake(env.id);
            this.sendState(col, env.id, senderId);
          }
          continue;
        }
        if (told.has(env.id)) continue;
        told.add(env.id);
        this.tellIfGone(senderId, col, env.id);
      }
      return [];
    };

    // Who decides, worked out before anything is applied (a remove's place
    // is gone afterwards): one home for every guarded write of the set.
    let decider: string | undefined;
    for (const it of items) {
      if (it.env.op === 'upsert' || it.env.op === 'restore')
        this.yieldId(senderId, it.env.rtype, it.env.id, it.env.at?.parent);
      place(it);
      it.decider = this.deciderFor(it.col, it.env.id);
      // Below something forgotten here: the home of where it goes now.
      const to = it.env.at?.parent;
      const toCol = to && this.collections.get(to.rtype);
      if (
        toCol &&
        it.decider === 'self' &&
        this.homeKey(it.env.rtype, it.env.id) === undefined
      )
        it.decider = this.deciderFor(toCol, to.id);
      if (!it.guarded) continue;
      if (decider === undefined) decider = it.decider;
      else if (decider !== it.decider) return refuse('cross-home');
    }
    const decides = decider === 'self';
    if (decides) {
      const why = this.unproven(
        items.filter((it) => it.guarded).map((it) => it.arrived)
      );
      if (why !== undefined) return refuse(why);
    }

    // Another home's documents: from who speaks for it.
    if (items.some((it) => !this.maySay(senderId, it.env, it.env.at?.parent)))
      return refuse('denied');

    // Our home changes by signed writes only.
    for (const it of items) {
      if (
        it.guarded ||
        it.decider !== 'self' ||
        !this.isSigned(it.arrived) ||
        this.homeKey(it.env.rtype, it.env.id) !== this.id
      )
        continue;
      const why = this.unproven([it.arrived]);
      if (why !== undefined) return refuse(why);
    }

    for (const it of items) {
      const { col } = it;
      let env = it.env;
      const key = `${env.rtype}\0${env.id}`;
      const exists = staged.has(key)
        ? staged.get(key) !== undefined
        : col.replica.has(env.id);
      // An id another type uses is why nothing could be placed or granted.
      const clash = this.index.clash(env.rtype, env.id);
      if (clash !== undefined && (env.op === 'upsert' || env.op === 'restore'))
        return refuse(
          // Only who may create there learns of a document it can't see.
          env.at?.parent &&
            !this.isSourceFor(senderId, env.rtype, env.id) &&
            !this.canCreate(env.origin, env.rtype, env.id, env.at.parent.id)
            ? 'denied'
            : idInUse(env.rtype, env.id, clash)
        );
      if (!this.admitOp(senderId, env, col, exists, places)) return refuse('denied');
      if (env.op === 'unsave') {
        if (!it.guarded || !isUnsave(env.data)) return refuse('malformed');
        if (!exists && it.decider === 'self')
          return refuse(`not-found: ${env.rtype} '${env.id}'`);
        const data: UnsaveRequest = {
          ...env.data,
          writes: col.cfg.clockFields
            ? (this.localizeClocks(
                col,
                undefined,
                env.data.writes,
                senderId,
                env.skew
              ) as FieldWrite[])
            : env.data.writes,
        };
        bases.set(env.id, data.base);
        it.env = { ...env, data };
        it.data = data;
        continue;
      }
      const base = exists
        ? (bases.get(env.id) ?? col.replica.baseOf(env.id))
        : undefined;
      // Saves a document that wasn't.
      const promotes = base !== undefined && col.order.above(base, env.ch);
      // On a document that was saved since: a layer of it.
      const layer = base !== undefined && col.order.above(env.ch, base);
      if (promotes && isFieldOp(env) && it.decider === 'self')
        return refuse(`not-saved: ${env.rtype} '${env.id}'`);
      if (env.op === 'upsert' && !env.path && !layer) bases.set(env.id, env.ch);
      if (env.op === 'move' && !exists && it.decider === 'self')
        return refuse(`not-found: ${env.rtype} '${env.id}'`);
      if (env.op === 'restore' && it.decider === 'self') {
        if (!kept(env)) return refuse('not-restorable');
        if (exists) return refuse('exists');
      }
      if (env.op === 'fields' && !isFieldWrites(env.data))
        return refuse('malformed');
      if (env.op === 'upsert' || env.op === 'move' || env.op === 'restore') {
        if (!isPlace(env.at)) return refuse('no-place');
        // Replacing a document doesn't move it. Where its writer had it may
        // rest on a move that was refused.
        if (env.op === 'upsert' && env.at.v && exists && it.decider === 'self')
          env = {
            ...env,
            at: places.get(env.id) ?? col.replica.placeOf(env.id) ?? env.at,
          };
        const to = env.at!;
        // Only a write this peer decides is held to the tree as it is here:
        // another's home may know better (a parent brought back, a move).
        const moves = this.placeWins(col, env);
        const why =
          (moves || (promotes && env.op === 'upsert')) &&
          this.placeRefusal(
            col,
            env.id,
            to,
            it.decider !== 'self'
              ? undefined
              : // From a source, it may sit below something we don't get.
                this.isSourceFor(senderId, env.rtype, env.id) ||
                  this.isSourceFor(senderId, env.rtype, env.id, to.parent!)
                ? { ...live, decides: false }
                : { ...live, base: env.op === 'move' ? base : env.ch }
          );
        if (why) return refuse(why);
        if (moves) putPlace(env.rtype, env.id, to);
      }
      if (env.op === 'restore') {
        for (const d of kept(env)?.docs ?? []) {
          staged.set(`${d.rtype}\0${d.id}`, d.doc);
          if (d.id !== env.id) putPlace(d.rtype, d.id, d.place);
        }
        it.env = env;
        continue;
      }
      if (col.cfg.clockFields && env.data !== undefined)
        env = {
          ...env,
          data: this.localizeClocks(
            col,
            env.path,
            env.data,
            senderId,
            env.skew
          ),
        };
      const cur = staged.has(key) ? staged.get(key) : col.replica.raw(env.id);
      let data = env.data;
      if (layer && env.op !== 'remove' && env.op !== 'move') {
        it.env = env;
        it.data = data;
        continue;
      }
      if (env.op !== 'remove' && it.ch.validated) {
        try {
          const checked = this.checkWrite(
            col,
            env.op,
            env.id,
            env.path,
            env.data,
            env.origin,
            {
              doc: cur,
              parent: store.parentOf(env.rtype, env.id),
              decides: it.decider === 'self',
              store,
              afterCommit: (fn) => it.after.push(fn),
            }
          );
          if (checked) {
            data = checked.data;
            it.corrected = checked.corrected;
            if (checked.corrected)
              env = {
                ...env,
                op: 'upsert',
                path: undefined,
                data,
                at: env.at ?? places.get(env.id) ?? col.replica.placeOf(env.id),
              };
          }
        } catch (e) {
          return refuse(errMsg(e));
        }
      }
      it.env = env;
      it.data = data;
      const issues = (next: unknown): boolean =>
        env.rtype !== GRANT_RTYPE ||
        it.decider !== 'self' ||
        this.mayIssue(
          env.origin,
          cur as GrantDoc | undefined,
          next as GrantDoc | undefined
        );
      if (env.op === 'remove') {
        if (!issues(undefined)) return refuse('denied');
        staged.set(key, undefined);
        // With everything below it, as the set's earlier moves leave that.
        for (const d of belowNow(env.id)) staged.set(d.key, undefined);
      } else {
        const next = this.composeCandidate(
          col,
          env.op,
          env.id,
          env.path,
          data,
          cur
        );
        // One older than the document's removal changes nothing.
        const tomb = col.replica.captureState(env.id).tomb;
        const late = !staged.has(key) && tomb && compareHLC(env.v!, tomb.v) <= 0;
        if (late && it.guarded && it.decider === 'self')
          return refuse(`removed: ${env.rtype} '${env.id}'`);
        if (next === undefined && it.guarded && it.decider === 'self')
          return refuse(`not-found: ${env.rtype} '${env.id}'`);
        if (!issues(next)) return refuse('denied');
        if (next !== undefined && !late) staged.set(key, next);
      }
    }

    const after = items.flatMap((it) => it.after);

    // Not ours to decide: pass the set on toward whoever does. A server that
    // is its own participant's way to the home and can't reach it refuses
    // the set rather than keep a write nobody will decide (inferred: only
    // the writer's chosen hop refuses, so a peer that got the write as a
    // subscriber never nacks it).
    if (decider !== undefined && !decides) {
      const hop = this.hopToward(decider, senderId);
      const origin = items.find((it) => it.guarded)?.env.origin;
      if (
        !hop &&
        origin !== undefined &&
        isClientParticipant(origin) &&
        participantServer(origin) === this.id
      ) {
        return refuse('authority-offline');
      }
    }

    if (!decides) {
      const outerQueue = this.afterQueue;
      this.afterQueue = after;
      try {
        for (const it of items) this.applyOptimistic(senderId, it);
      } finally {
        this.afterQueue = outerQueue;
      }
      return after;
    }

    // We decide: commit the set as a unit.
    const batch: OpenBatch = { parts: [], mark: this.txMark() };
    const set = this.openPart(batch, after);
    set.decider = 'self';
    const outerSet = this.currentSet;
    this.currentSet = set;
    try {
      this.commitSet(() => {
        for (const it of items) {
          const { col, data } = it;
          const env = (it.env =
            it.decider === 'self' ? this.settlePlace(col, it.env) : it.env);
          // Observed op by op, as they apply: a correction's fresh stamp then
          // sits between the op it corrects and the ones after it, as it
          // would had the ops come one by one.
          this.clock.observe(env.v!);
          if (env.at?.v) this.clock.observe(env.at.v);
          if (env.op === 'restore') {
            // Its place is taken by the documents themselves.
            if (it.provisional) this.unplace(env.id);
            it.provisional = false;
            const { docs, spot } = kept(env)!;
            // Beside its siblings as the set's earlier ops left them.
            this.bringBack(docs, this.placeAt(env.id, spot), env.v);
            it.back = docs
              .filter((d) => this.collections.get(d.rtype)?.replica.has(d.id))
              .map((d) => ({ rtype: d.rtype, id: d.id }));
            if (set.failed !== undefined) throw new SetRefused(set.failed);
            continue;
          }
          if (env.op === 'unsave') {
            const why = this.unsave(
              col,
              env.id,
              data as UnsaveRequest,
              env.v!,
              env.origin,
              senderId
            );
            if (why !== undefined) this.failSet(set, why);
            if (set.failed !== undefined) throw new SetRefused(set.failed);
            continue;
          }
          if (env.op === 'remove' && it.decider === 'self') {
            const at = col.replica.rootStamp(env.id);
            // Not when the document was written again since.
            if (at && compareHLC(env.v!, at) > 0)
              this.takeBelow(col, env.id, env.v!);
            if (set.failed !== undefined) throw new SetRefused(set.failed);
          }
          if (env.op === 'remove')
            it.preRecipients = this.recipients(col, env.id);
          else if (env.op === 'move')
            it.preRecipients = this.holders(col, env.id);
          const own = it.guarded && it.corrected;
          // A correction is the deciding peer's own write: fresh stamp, origin.
          it.v = own ? this.clock.tick() : env.v;
          const pre = col.replica.captureState(env.id);
          const preTomb = this.tombPlace(env.id);
          it.queued = this.txMark();
          const change = col.applyOp(
            env.op,
            env.id,
            env.path,
            data,
            it.v!,
            {
              origin: own ? this.id : env.origin,
              channel: env.ch,
              via: senderId,
              by: env.by,
            },
            env.at
          );
          it.change = change;
          it.fresh = change?.op === 'upsert' && pre.doc === undefined;
          if (!change) continue;
          set.entries.push({
            col,
            id: env.id,
            pre,
            channel: env.ch,
            // The provisional place stays until the refusal is restated
            // (see refuse), which takes it out.
            preTomb,
          });
          try {
            this.runSetTaps(col, change);
          } catch (e) {
            if (it.guarded) this.failSet(set, errMsg(e));
            else
              console.error(`[mesh] tap failed for ${env.rtype}:${env.id}:`, e);
          }
          if (set.failed !== undefined) throw new SetRefused(set.failed);
          if (change.op === 'upsert' && pre.tomb) this.placeAnew(col, env.id);
          if (set.failed !== undefined) throw new SetRefused(set.failed);
        }
        if (set.failed !== undefined) throw new SetRefused(set.failed);
      });
    } catch (e) {
      if (!(e instanceof SetRefused)) this.failSet(set, errMsg(e));
    } finally {
      this.currentSet = outerSet;
    }
    if (set.failed !== undefined) {
      // With it goes what its taps wrote elsewhere.
      this.failBatch(batch, set.failed);
      refuse(set.failed);
      return [];
    }

    // What this peer wrote along with the set (what a removal took, a place
    // it set right) goes on between the ops it belongs to: a document moved
    // out before its parent went must not seem to go with it.
    const queue = this.txHold(batch.mark);
    for (const it of items) {
      const { col, env, data, corrected, change } = it;
      const lost =
        env.op === 'remove' && !change && col.replica.has(env.id);
      if (it.guarded)
        this.sendTo(senderId, {
          t: 'ack',
          opId: env.ack!,
          status: corrected ? 'corrected' : 'acked',
          lost: lost || undefined,
          back: it.back,
          value: corrected ? data : undefined,
          v: corrected ? it.v : undefined,
          at: corrected ? col.replica.placeOf(env.id) : undefined,
          rtype: env.rtype,
          id: env.id,
          ...(env.op === 'unsave' && col.replica.has(env.id)
            ? { status: 'corrected' as const, ...this.standing(col, env.id) }
            : {}),
        });
      if (!change) {
        if (it.provisional) this.unplace(env.id);
        if (env.op === 'remove')
          this.layersBefore(senderId, col, env, it.preRecipients);
        else if (env.op === 'upsert') this.layersAgain(col, env.id, senderId);
        // Written again since: its remover let go of all it knew of it,
        // the place too, which may be newer than that write.
        if (lost && this.holders(col, env.id).includes(senderId))
          this.sendWhole(env.id, senderId);
        this.answerUnacked(senderId, it);
        continue;
      }
      queue(it.queued ?? new Map());
      this.startBeat();
      const fwd: OpEnvelope =
        it.guarded && corrected
          ? { ...env, data, v: it.v, origin: this.id, ack: undefined }
          : it.guarded
            ? { ...env, ack: undefined }
            : { ...env, data };
      if (it.fresh) this.firm.add(fwd);
      // An unguarded op of the set (runtime) still goes on toward its own
      // decider.
      if (!it.guarded && it.decider !== 'self' && it.arrived.sig)
        this.passAsSent(senderId, col, fwd, it.arrived);
      this.relay(
        col,
        fwd,
        senderId,
        it.preRecipients,
        it.guarded ? 'self' : it.decider
      );
      if (env.op === 'upsert') this.layersAfter(col, env.id);
      if (it.fresh) this.tellParked(col, env.id);
      this.tellPlace(senderId, col, env);
      this.answerUnacked(senderId, it);
    }
    queue();
    return this.closeBatch(batch);
  }

  /** Apply one op of a set this peer doesn't decide: optimistically, its
   *  ack carried back from the decider, passed on toward it. */
  private applyOptimistic(
    senderId: string,
    it: {
      col: AnyCollection;
      env: OpEnvelope;
      arrived: OpEnvelope;
      data: unknown;
      guarded: boolean;
      decider: string;
      provisional: boolean;
    }
  ): void {
    const { col, data } = it;
    const env =
      it.decider === 'self' ? this.settlePlace(col, it.env) : it.env;
    this.clock.observe(env.v!);
    if (env.at?.v) this.clock.observe(env.at.v);
    this.noteUnder(env);
    this.noteSettled(env);
    if (env.at && !it.guarded) this.yieldMoves(env.id, env.at.parent);
    const hop =
      it.decider === 'self' ? undefined : this.hopToward(it.decider, senderId);
    if (it.guarded && hop) return this.passOn(senderId, it, hop);
    if (hop && it.arrived.sig) this.passAsSent(senderId, col, env, it.arrived);
    if (env.op === 'restore') {
      // Only the home knows what comes back: it sends us the documents.
      if (it.provisional) this.unplace(env.id);
      return;
    }
    if (env.state) {
      const had = this.holders(col, env.id);
      this.takeState(senderId, col, env.id, {
        doc: data as Record<string, unknown>,
        root: env.v,
        paths: new Map(Object.entries(env.state)),
        place: env.at,
        tomb: undefined,
        ...this.baseFrom(col, env.id, senderId, env.ch, env.by ?? env.origin),
      });
      this.owedDrops.delete(`${env.rtype}\0${env.id}`);
      // An unanswered removal of ours still hides it.
      if (it.provisional && !col.replica.has(env.id)) this.unplace(env.id);
      return this.restate(col, env.id, had, senderId);
    }
    if (
      env.op === 'remove' &&
      !it.guarded &&
      this.homeOf(col.rtype, env.id) === this.id
    )
      this.takeBelow(col, env.id, env.v!);
    const preRecipients =
      env.op === 'remove'
        ? this.recipients(col, env.id)
        : env.op === 'move'
          ? this.holders(col, env.id)
          : undefined;
    if (env.op === 'upsert')
      this.owedDrops.delete(`${env.rtype}\0${env.id}`);
    const anew = !it.guarded && col.replica.isTombstoned(env.id);
    const fresh = env.op === 'upsert' && !col.replica.has(env.id);
    if (fresh && this.isStray(senderId, env)) {
      if (it.provisional) this.unplace(env.id);
      return;
    }
    const wasUnder = this.index.parentRefOf(env.id);
    const change = col.applyOp(
      env.op,
      env.id,
      env.path,
      data,
      env.v!,
      { origin: env.origin, channel: env.ch, via: senderId, by: env.by },
      env.at
    );
    if (change) this.startBeat();
    if (!change) {
      if (it.provisional) this.unplace(env.id);
      if (env.op === 'remove') this.layersBefore(senderId, col, env, preRecipients);
      if (env.op === 'move') this.movedInUnheld(senderId, env);
      // Its writer moved it on meanwhile, and still has to hear (noteSettled).
      if (isSettled(env.at) && col.replica.has(env.id))
        this.relay(col, env, senderId, preRecipients, it.decider);
      // Not here (yet, or any more): its home may well have it.
      if (hop && cameFrom(senderId, env) && !col.replica.has(env.id)) {
        this.towardDecider.set(env, hop);
        this.deliver(env, new Set([hop]));
      }
      this.answerUnacked(senderId, it);
      return;
    }
    if (anew) this.shake(env.id);
    // Of one that isn't persisted, its home may not have heard yet, and says
    // what goes along: some of it may have been moved out there.
    if (env.op === 'remove' && !it.guarded && this.channels.get(env.ch)!.persisted)
      this.forgetDocs(this.unackedBelow(env.id), { except: senderId });
    // Non-deciding peers persist remote committed state through taps too
    // (the symmetric-mount case); failures here can't nack, so they log.
    try {
      col.runTaps(change);
    } catch (e) {
      console.error(`[mesh] tap failed for ${env.rtype}:${env.id}:`, e);
    }
    // Relay the VALIDATED data, not the raw env: validate() may correct
    // per-server fields (e.g. a file path localized to this server), and
    // that corrected doc is what our own subscribers — this server's tabs,
    // which trust it — must receive. Downstream peers validate again
    // anyway. data === env.data except for validated upserts, so this is a
    // no-op for patch/remove.
    const fwd = { ...env, data };
    if (fresh) this.firm.add(fwd);
    if (hop && it.arrived.sig) this.passAsSent(senderId, col, fwd, it.arrived);
    this.relay(col, fwd, senderId, preRecipients, it.decider);
    if (env.op === 'upsert') this.layersAfter(col, env.id);
    // Writes that came before the document count now, and nobody else has
    // them.
    if (fresh && (col.replica.pathStampsOf(env.id) || this.placedSince(col, env)))
      this.restate(col, env.id, undefined, senderId);
    // Nor has anyone what sat below it while it was away.
    if (fresh && !this.upstream)
      for (const d of this.below(env.id)) this.restate(d.col, d.id);
    if (anew && change.op === 'upsert' && it.decider === 'self')
      this.placeAnew(col, env.id);
    if (it.decider === 'self') this.tellPlace(senderId, col, env);
    // (Below a parent we aren't shown, we can't tell which unit it is in.)
    const up = env.op === 'move' ? env.at?.parent?.rtype : undefined;
    if (
      up !== undefined &&
      this.receivedGrants().some((g) => g.rights.read && g.types.includes(up)) &&
      this.isStray(senderId, env)
    )
      this.forgetLeft(env.id, wasUnder);
    this.answerUnacked(senderId, it);
  }

  /** Pass a subscriber's guarded write on toward its home, showing it here
   *  and to our other subscribers meanwhile, as its writer does: until the
   *  answer (passAck). One that can't stand on what is here (its parent is
   *  gone, a loop) is only passed on. */
  private passOn(
    senderId: string,
    it: {
      col: AnyCollection;
      env: OpEnvelope;
      arrived: OpEnvelope;
      data: unknown;
      decider: string;
      provisional: boolean;
    },
    hop: string
  ): void {
    const { col } = it;
    const env = { ...it.env, data: it.data };
    const v = env.v!;
    const meta = {
      origin: env.origin,
      channel: env.ch,
      via: senderId,
      by: env.by,
    };
    const w: Omit<ForwardedAck, 'timer'> = {
      to: senderId,
      hop,
      home: it.decider,
      col,
      id: env.id,
      stamp: v,
      pre: col.replica.captureState(env.id),
      unplace: it.provisional || !this.index.has(env.id),
      preTomb: this.tombPlace(env.id),
      write: { op: env.op, path: env.path, data: env.data, place: env.at, meta },
    };
    this.towardDecider.set(env, hop);
    this.passAsSent(senderId, col, env, it.arrived);
    if (
      env.op === 'restore' ||
      env.op === 'unsave' ||
      ((env.op === 'move' || env.op === 'upsert') &&
        this.placeWins(col, env) &&
        !this.standsHere(col, env.id, env.at!))
    ) {
      w.yielded = env.op !== 'restore';
      if (it.provisional) this.unplace(env.id);
      this.forwardAck(env.ack!, w);
      return this.deliver(env, new Set([hop]));
    }
    if (env.op === 'remove') {
      w.carried = this.applyCarried(
        this.below(env.id)
          .reverse()
          .map((d) => ({ op: 'remove' as const, ...d })),
        v,
        env.origin,
        { except: senderId }
      );
      for (const e of w.carried)
        this.safeTaps(e.col, {
          op: 'remove',
          rtype: e.col.rtype,
          id: e.id,
          v,
          origin: env.origin,
          channel: e.channel,
          cached: true,
        });
    }
    const before =
      env.op === 'remove'
        ? this.recipients(col, env.id)
        : env.op === 'move'
          ? this.holders(col, env.id)
          : undefined;
    const change = col.applyOp(
      env.op,
      env.id,
      env.path,
      env.data,
      v,
      meta,
      env.at
    );
    w.shown = [...(before ?? []), ...this.holders(col, env.id)];
    this.forwardAck(env.ack!, w);
    if (!change) {
      if (it.provisional) this.unplace(env.id);
      return this.deliver(env, new Set([hop]));
    }
    this.safeTaps(col, change);
    this.relay(col, env, senderId, before, it.decider);
    if (env.op === 'upsert') this.layersAfter(col, env.id);
  }

  /** Its home gets the write `env` as it was signed (`arrived`): what this
   *  peer makes of it (a correction, times on its own clock) is for its other
   *  subscribers. */
  private passAsSent(
    senderId: string,
    col: AnyCollection,
    env: OpEnvelope,
    arrived: OpEnvelope
  ): void {
    // (After a sleep, the timer that renews it may not have run yet.)
    if (this.isOwnParticipant(env.origin) && this.stateKey(env.origin))
      this.sendKeys();
    this.asSent.set(env, {
      ...arrived,
      skew: col.cfg.clockFields
        ? this.toLocalTime(senderId, arrived.skew ?? 0)
        : undefined,
    });
  }

  /** Could document `id` sit at `place` in the tree as it is here? */
  private standsHere(col: AnyCollection, id: string, place: Place): boolean {
    const p = place.parent;
    return (
      (!p || p.rtype === HOME_RTYPE || this.index.has(p.id)) &&
      this.placeRefusal(col, id, place, {
        decides: false,
        removed: this.isRemoved,
      }) === undefined
    );
  }

  /** Admission for an incoming op: accepted if the sender is a source of
   *  the data (it granted us read on it), or the ORIGIN holds the right the
   *  op needs on the whole document — delete for a remove, create for an
   *  upsert of a new document, update for any other write. A new document is
   *  placed provisionally before this runs, so create covers children of a
   *  grant's root and below. */
  private admitOp(
    senderId: string,
    env: OpEnvelope,
    col: AnyCollection,
    exists = col.replica.has(env.id),
    /** Where the set's earlier ops put documents. */
    places?: ReadonlyMap<string, Place>
  ): boolean {
    // Data from where we may read it: the issuer of our read grant (or one
    // of its own participants) is the source of what it sends. A sibling is
    // checked as our server would check it: by what its grants let it write.
    // What it would put into our own tree needs the right to, as ever.
    const parent = env.at?.parent;
    if (
      !this.routes.isSibling(senderId) &&
      !this.ownsAgainst(senderId, parent) &&
      (this.isSourceFor(senderId, env.rtype, env.id) ||
        // Below something that is gone here, no grant covers it: where the
        // source has it counts.
        (!!parent &&
          this.homeOf(env.rtype, env.id) === undefined &&
          this.isSourceFor(senderId, env.rtype, env.id, parent)))
    )
      return true;
    // It counts by the rights of who wrote it. A write to our home was signed
    // by them (unproven), unless its channel isn't signed: then it is taken at
    // its word, except what claims to be from one of our own participants and
    // came from elsewhere.
    if (
      senderId !== env.origin &&
      this.isOwnParticipant(env.origin) &&
      !(env.ack
        ? this.deciderFor(col, env.id) === 'self'
        : this.isSigned(env) &&
          this.homeKey(env.rtype, env.id) === this.id)
    )
      return false;
    // Grants: only its own participants issue for a home, and by what they hold
    // (applyTx, once what the write leaves is known).
    if (env.rtype === GRANT_RTYPE) {
      const at = exists ? this.homeKey(env.rtype, env.id) : parent?.id;
      if (at !== this.id || participantServer(env.origin) !== this.id)
        return false;
      if (env.op === 'restore' || env.op === 'unsave') return false;
      if (env.op === 'upsert' && !env.path && !exists) return true;
    }
    const grants = this.grantsFor(env.origin);
    const can = (need: Right, channel?: string): boolean =>
      this.allows(grants, env.rtype, env.id, need, channel);
    if (env.op === 'unsave') return can('delete');
    // What isn't saved, its creator may take away again.
    if (env.op === 'remove')
      return (
        can('delete') || col.replica.creatorOf(env.id)?.by === env.origin
      );
    // Where it says it goes: the index may still have it elsewhere (removed,
    // or created twice, in the same set).
    if (env.op === 'upsert' && !env.path && !exists && env.at?.parent)
      return this.canCreate(env.origin, env.rtype, env.id, env.at.parent.id);
    if (env.op === 'restore' || (env.op === 'upsert' && !exists))
      return can('create');
    const base = col.replica.baseOf(env.id);
    if (!can('update', env.op === 'move' ? base : env.ch)) return false;
    // Saving a document puts a new one into the tree.
    if (base !== undefined && col.order.above(base, env.ch) && !can('create'))
      return false;
    if (env.op === 'layer') return true;
    // A move takes the document somewhere else: there it needs create, as
    // a new child would (so nobody moves a document out of the root they
    // were granted, nor the root itself).
    const to = this.movedTo(col, env, places);
    return (
      to === undefined || this.canCreate(env.origin, env.rtype, env.id, to)
    );
  }

  /** May `who` create (rtype, id) below `parentId`? */
  private canCreate(
    who: string,
    rtype: string,
    id: string,
    parentId: string
  ): boolean {
    return this.grantsFor(who).some((g) =>
      grantAllows(g, { rtype, id, parentId }, 'create', this.descFor(g))
    );
  }

  /** Does the place `env` carries take effect: the document isn't held, or
   *  sits there by an older write? */
  private placeWins(col: AnyCollection, env: OpEnvelope): boolean {
    const cur = col.replica.placeOf(env.id)?.v;
    const v = env.at?.v ?? env.v;
    return !!env.at && (!cur || !v || compareHLC(v, cur) > 0);
  }

  /** Does the document sit where another write than `env` put it? */
  private placedSince(col: AnyCollection, env: OpEnvelope): boolean {
    const cur = col.replica.placeOf(env.id)?.v;
    const v = env.at?.v ?? env.v;
    return !!cur && !!v && compareHLC(cur, v) !== 0;
  }

  /** The new parent of a write that moves an existing document under
   *  another one: its id. Undefined when the write leaves it where it is.
   *  Compared with where its writer placed it: a shared root sits under its
   *  share document in the index. */
  private movedTo(
    col: AnyCollection,
    env: OpEnvelope,
    places?: ReadonlyMap<string, Place>
  ): string | undefined {
    const from = (places?.get(env.id) ?? col.replica.placeOf(env.id))?.parent;
    if (!from || !env.at?.parent || !this.placeWins(col, env)) return undefined;
    return env.at.parent.id === from.id ? undefined : env.at.parent.id;
  }

  // --- subscriptions (incoming) ---------------------------------------------------------

  /** Admitted when some read grant overlaps the subscription; what it then
   *  receives — snapshot included — is projected per message at egress. One
   *  no grant covers yet is held, and admitted when one appears. */
  private handleSub(
    senderId: string,
    msg: SubscribeMsg,
    loaded = false
  ): void {
    const { sub } = msg;
    const reason = this.undeclaredIn(sub);
    if (reason) {
      console.error(
        `[mesh] refused a subscription from ${senderId}: ${reason}`
      );
      return void this.sendTo(senderId, {
        t: 'sub_err',
        subId: msg.subId,
        reason,
      });
    }
    // A subscription rooted in our tree is served whole: its subtree is
    // loaded first, while the subscriber waits (lazy.ts).
    if (sub.unit && !loaded && this.unitToLoad(sub)) {
      this.sendTo(senderId, { t: 'sub_wait', subId: msg.subId, loading: true });
      const run = () => this.handleSub(senderId, msg, true);
      this.lazyState
        .ensureUnit(sub.unit.id, this.typesNamed(sub))
        .then(run, () =>
          this.sendTo(senderId, {
            t: 'sub_err',
            subId: msg.subId,
            reason: 'load-failed',
          })
        );
      return;
    }
    const root = sub.root;
    if (
      !loaded &&
      root &&
      this.lazyState.active &&
      !this.lazyState.isCompleteFor(root.id, sub.types) &&
      this.lazyDecides(root)
    ) {
      this.sendTo(senderId, { t: 'sub_wait', subId: msg.subId });
      const run = () => this.handleSub(senderId, msg, true);
      this.lazyState.ensureTypes(root, sub.types).then(run, () =>
        this.sendTo(senderId, {
          t: 'sub_err',
          subId: msg.subId,
          reason: 'load-failed',
        })
      );
      return;
    }
    if (this.admitSub(senderId, msg)) return;
    const waiting = this.pendingIn.get(senderId) ?? [];
    waiting.push(msg);
    if (sub.unit) this.unitsAwaited.add(sub.unit.id);
    this.pendingIn.set(senderId, waiting);
    this.sendTo(senderId, { t: 'sub_wait', subId: msg.subId });
  }

  /** Admit the held subscriptions a grant now covers. */
  private admitPending(): void {
    for (const [peerId, waiting] of [...this.pendingIn]) {
      const left = waiting.filter((msg) => !this.admitSub(peerId, msg));
      if (left.length) this.pendingIn.set(peerId, left);
      else this.pendingIn.delete(peerId);
    }
    this.unitsAwaited.clear();
    for (const waiting of this.pendingIn.values())
      for (const { sub } of waiting)
        if (sub.unit) this.unitsAwaited.add(sub.unit.id);
  }

  /** Does some read grant in `grants` overlap `sub`? A subscription rooted
   *  at a document we don't hold (yet) can't be placed: a read grant on its
   *  types then admits it, and egress decides per document as always. */
  private subCovered(grants: Grant[], sub: SubScope): boolean {
    const unplaced = sub.root !== undefined && !this.index.has(sub.root.id);
    return grants.some(
      (g) =>
        grantOverlapsSubscription(g, sub, this.descFor(g)) ||
        (unplaced &&
          !!g.rights.read &&
          sub.types.some((t) => g.types.includes(t)))
    );
  }

  private admitSub(senderId: string, msg: SubscribeMsg): boolean {
    const grants = this.grantsFor(senderId);
    const sub = this.scopeOf(msg.sub);
    if (!sub || !this.subCovered(grants, sub)) return false;
    const list = this.inSubs.get(senderId) ?? [];
    const same =
      sub.bounded &&
      list.find(
        (s) =>
          s.sub.bounded &&
          s.sub.root!.id === sub.root!.id &&
          deepEqual(s.sub.channels ?? [], sub.channels ?? [])
      );
    list.push({ subId: msg.subId, sub, grants: grantsKey(grants) });
    this.inSubs.set(senderId, list);
    if (same)
      this.sendTo(senderId, {
        t: 'sub_ok',
        subId: msg.subId,
        docs: [],
        tombstones: [],
        complete: [],
        watermark: this.clock.tick(),
        unit: sub.root,
        above: this.aboveUnit(senderId, sub.root!),
        same: same.subId,
      });
    else if (msg.have && !sub.bounded && this.answersWhole(sub))
      this.repair.offerBack(senderId, msg.subId);
    else this.sendSnapshot(senderId, msg.subId, sub);
    return true;
  }

  /** `from` said that `gone` is gone. What it kept below them, since a write
   *  to it waits there, or left out of a comparison, sits below nothing now:
   *  that goes too, but for what waits for an answer here. */
  private forgetLeftBelow(
    gone: readonly { id: string }[],
    from: string
  ): void {
    const left = gone
      .filter((d) => !this.index.has(d.id))
      .flatMap((d) => this.below(d.id))
      .filter((d) => this.isLoose(d.col.rtype, d.id))
      .map((d) => ({ rtype: d.col.rtype, id: d.id }));
    if (left.length) this.forgetDocs(left, { origin: from });
  }

  /** Does it sit below nothing, neither here nor as its source said? */
  private isLoose(rtype: string, id: string): boolean {
    return this.index.has(id) && this.homeOf(rtype, id) === undefined;
  }

  /** Documents of `sub`'s types that sit below none we know. */
  private loose(sub: SubScope): { col: AnyCollection; id: string }[] {
    const out: { col: AnyCollection; id: string }[] = [];
    for (const [rtype, col] of this.collections)
      if (sub.types.includes(rtype))
        for (const id of col.replica.ids())
          if (!this.isLocal(col, id) && this.isLoose(rtype, id))
            out.push({ col, id });
    return out;
  }

  /** Do we hold documents of others that `leg` covers? */
  private holdsSome(leg: OutSub): boolean {
    if (leg.sub === NO_UNIT_YET || leg.sub.bounded) return false;
    for (const [rtype, col] of this.collections) {
      if (!leg.sub.types.includes(rtype)) continue;
      for (const id of col.replica.ids())
        if (this.selects(leg.sub, rtype, id) && this.homeKey(rtype, id) !== this.id)
          return true;
    }
    return false;
  }

  /** Is all we'd send for `sub` inside what we answer for completely? */
  private answersWhole(sub: SubScope): boolean {
    const complete = this.completeScopes(sub);
    let whole = true;
    this.eachHeld(sub, (col, id) => {
      whole &&= this.isLocal(col, id) || this.inScopes(col.rtype, id, complete);
    });
    return whole;
  }

  private newRepair(): Repair {
    return new Repair(
      {
        served: () => this.eachInSub(),
        taken: () => this.eachOutSub(),
        covers: (peer, sub, ours, rtype, id) => {
          const scope = ours
            ? this.outSubs.get(sub)?.sub
            : this.inSubs.get(peer)?.find((s) => s.subId === sub)?.sub;
          if (!scope || scope === NO_UNIT_YET) return false;
          if (!scope.types.includes(rtype)) return false;
          // Forgotten, nothing says where it was. Below nothing, neither.
          if (ours ? this.isLoose(rtype, id) : !this.index.has(id)) return true;
          return this.selects(scope, rtype, id, true);
        },
        given: (peer, subId) => {
          const sub = this.inSubs.get(peer)?.find((s) => s.subId === subId)?.sub;
          if (!sub) return undefined;
          const complete = this.completeScopes(sub);
          const docs: Summed[] = [];
          this.eachHeld(sub, (col, id, tombstoned) => {
            if (tombstoned || this.isLocal(col, id)) return;
            if (!this.inScopes(col.rtype, id, complete)) return;
            if (!this.readable(peer, col.rtype, id)) return;
            const hash = this.hashOf(
              col,
              id,
              (ch) => this.channelOk(sub, ch) && this.readable(peer, col.rtype, id, ch)
            );
            docs.push({ id, hash });
          });
          return { complete, docs };
        },
        held: (peer, subId, scopes) => {
          const leg = this.outSubs.get(subId);
          if (leg?.peer !== peer || leg.sub === NO_UNIT_YET) return undefined;
          const complete = this.acceptedScopes(peer, { complete: scopes });
          const pending = this.pendingKeys();
          const docs: Summed[] = [];
          this.eachHeld(leg.sub, (col, id, tombstoned) => {
            const waits =
              pending.has(`${col.rtype}\0${id}`) || this.isWaitedOn(col, id);
            if ((tombstoned && !waits) || this.isLocal(col, id)) return;
            if (!waits && this.isLoose(col.rtype, id)) return; // below
            if (this.homeKey(col.rtype, id) === this.id) return;
            if (!this.inScopes(col.rtype, id, complete)) return;
            docs.push({
              id,
              hash: waits
                ? NaN
                : this.hashOf(col, id, (ch) => this.channelOk(leg.sub, ch)),
            });
          });
          // Below nothing: the source knows where it is, or that it is gone.
          // (Any hash but its own, and none that adds nothing to the sum.)
          for (const { col, id } of this.loose(leg.sub))
            if (!pending.has(`${col.rtype}\0${id}`)) docs.push({ id, hash: 1 });
          return docs;
        },
        send: (peer, subId, ids, gone) => {
          const s = this.inSubs.get(peer)?.find((x) => x.subId === subId);
          if (s) this.sendSnapshot(peer, subId, s.sub, { ids, gone });
        },
        equal: (peer, subId, complete) => {
          if (this.outSubs.get(subId)?.status === 'active') return;
          this.handleSubOk(peer, {
            t: 'sub_ok',
            subId,
            docs: [],
            tombstones: [],
            complete,
            watermark: this.clock.tick(),
            compared: { gone: [] },
          });
        },
        awaitPart: (subId) => {
          const leg = this.outSubs.get(subId);
          if (!leg || leg.status !== 'active') return;
          leg.touched = new Set();
          this.unsettledLegs.add(leg);
        },
        isActive: (subId) => this.outSubs.get(subId)?.status === 'active',
        transmit: (peer, msg) => this.sendTo(peer, msg),
      },
      this.cfg.compareAfterMs ?? 2000
    );
  }

  /** What comparing with other peers found: each document that wasn't the
   *  same on both sides was sent again, and is counted here (repair.ts). */
  get comparisons(): Readonly<ComparisonStats> {
    return this.repair.stats;
  }

  private *eachInSub(): Iterable<[string, string]> {
    for (const [peer, subs] of this.inSubs)
      if (this.links.has(peer) && !this.routes.isSibling(peer))
        for (const s of subs) yield [peer, s.subId];
  }

  private *eachOutSub(): Iterable<[string, string]> {
    for (const leg of this.outSubs.values())
      if (leg.status === 'active' && !this.routes.isSibling(leg.peer))
        yield [leg.peer, leg.subId];
  }

  private hashOf(
    col: AnyCollection,
    id: string,
    wants: (ch: string) => boolean
  ): number {
    const d = col.replica.digest(id)!;
    let out = d.doc;
    for (const [ch, h] of d.layers)
      if (!this.channels.get(ch)!.local && wants(ch)) out = addHash(out, h);
    return out;
  }

  /** How what we hold differs from `d`, for `comparisons`. */
  private whatDiffers(sub: SubScope, col: AnyCollection, d: SnapshotDoc): string[] {
    const r = col.replica;
    if (!r.has(d.id)) return ['missing'];
    const same = (a: HLC | undefined, b: HLC | undefined): boolean =>
      a && b ? compareHLC(a, b) === 0 : a === b;
    const out: string[] = [];
    const at = r.placeOf(d.id);
    if (r.baseOf(d.id) !== d.ch) out.push('base');
    if (
      at?.parent?.id !== d.at?.parent?.id ||
      at?.order !== d.at?.order ||
      !same(at?.v, d.at?.v)
    )
      out.push('place');
    if (
      !same(r.rootStamp(d.id), d.v) ||
      !deepEqual(r.pathStampsOf(d.id) ?? {}, d.paths ?? {})
    )
      out.push('document');
    const theirs = d.layers ?? {};
    for (const ch of new Set([...r.layersOf(d.id).keys(), ...Object.keys(theirs)])) {
      if (this.channels.get(ch)?.local) continue;
      if (!this.channelOk(sub, ch)) continue;
      const live = (ws: Iterable<readonly [string, { gone?: true; v?: HLC }]>) =>
        Object.fromEntries([...ws].filter(([, w]) => !w.gone).map(([p, w]) => [p, w.v]));
      const a = live(r.layersOf(d.id).get(ch) ?? []);
      const b = live((theirs[ch] ?? []).map((w) => [w.path, w] as const));
      if (!deepEqual(a, b)) out.push(`layer ${ch}`);
    }
    return out;
  }

  /** The subscription's snapshot: what it matches here, egress filtering per
   *  document on the way out. Sent when it is admitted, and again whenever
   *  the subscriber's grants change (revalidateInSubs). */
  private sendSnapshot(
    senderId: string,
    subId: string,
    sub: SubScope,
    /** Of a comparison: only these, and what isn't here (repair.ts). */
    part?: { ids: ReadonlySet<string>; gone: string[] }
  ): void {
    const msg = { subId, sub };
    const docs: SnapshotDoc[] = [];
    const tombstones: SnapshotTombstone[] = [];
    const complete = this.completeScopes(sub);
    for (const [rtype, col] of this.collections) {
      if (!msg.sub.types.includes(rtype)) continue;
      for (const id of part?.ids ?? col.replica.ids()) {
        if (part && !col.replica.has(id)) continue;
        if (!this.selects(msg.sub, rtype, id))
          continue;
        if (this.isLocal(col, id)) continue;
        const layers = this.layersFor(senderId, col, id, (ch) =>
          this.channelOk(sub, ch)
        );
        docs.push({
          rtype,
          id,
          doc: col.replica.raw(id),
          v: col.replica.rootStamp(id),
          paths: col.replica.pathStampsOf(id),
          at: col.replica.placeOf(id),
          ch: col.baseOf(id),
          by: col.replica.creatorOf(id)?.by,
          ...(layers ? { layers } : {}),
        });
      }
      // Removed entities are placed where they were (tombChains), so only the
      // tombstones inside the subscription's scope go out; egress then drops
      // any the subscriber's grants don't cover. Inside a complete scope a
      // document's absence says enough: no tombstone for it.
      for (const t of part ? [] : col.replica.tombstones()) {
        if (!this.selects(msg.sub, rtype, t.id, true))
          continue;
        if (this.inScopes(rtype, t.id, complete)) continue;
        tombstones.push({ rtype, id: t.id, v: t.v });
      }
    }
    this.sendTo(senderId, {
      t: 'sub_ok',
      subId: msg.subId,
      docs,
      tombstones,
      complete,
      watermark: this.clock.tick(),
      ...(part ? { compared: { gone: part.gone } } : {}),
      ...(sub.bounded && !part
        ? { unit: sub.root, above: this.aboveUnit(senderId, sub.root!) }
        : {}),
    });
  }

  private handleSubOk(senderId: string, msg: SubOkMsg): void {
    const entry = this.outSubs.get(msg.subId);
    // An active leg gets a snapshot again when our grants there changed (see
    // revalidateInSubs): it reconciles the same way as the first one.
    if (!entry || entry.peer !== senderId) return;
    clearTimeout(entry.timer);
    const wasActive = entry.status === 'active';
    entry.status = 'active';
    this.unsettledLegs.delete(entry);
    if (senderId !== this.upstream) this.announceLinks();
    // A sibling serves the subscription's messages and lossy values only: its
    // snapshot carries nothing, and the server's answers the subscribe().
    if (this.routes.isSibling(senderId)) return;
    this.clock.observe(msg.watermark);
    const left = entry.interest.sub;
    const part = msg.compared;
    if (!part && entry.interest.request.unit && !this.settleUnit(entry, msg))
      return;

    // Where the snapshot is complete, and what it does not decide there.
    const scopes = this.acceptedScopes(senderId, msg);
    const touched = entry.touched;
    entry.touched = new Set();
    const pending = this.pendingKeys();
    const movedIn = scopes.length ? this.movedInto(entry.sub, scopes) : [];
    const inside = (col: AnyCollection, id: string): boolean =>
      scopes.length > 0 &&
      this.inScopes(col.rtype, id, scopes) &&
      !movedIn.some((m) => id === m || this.tree.isDescendant(id, m));
    const kept = (col: AnyCollection, id: string): boolean =>
      this.isKept(col, id, pending) ||
      touched.has(`${col.rtype}\0${id}`) ||
      // (A comparison sends it again once, and then takes the answer.)
      (!part && this.outlives(col, id, senderId));
    /** Do its layers there stand in place of ours? */
    const wholly = (col: AnyCollection, id: string): boolean =>
      inside(col, id) && !(part && touched.has(`${col.rtype}\0${id}`));

    // 1. Our tombstones inside a complete scope: the snapshot answers for
    //    those documents, so their delete records go (a cache keeps none
    //    lasting). What the snapshot carries applies below as if new.
    if (scopes.length) {
      const resets = new Map<string, { rtype: string; id: string }>();
      this.eachHeld(entry.sub, (col, id, tombstoned) => {
        if (tombstoned && inside(col, id) && !kept(col, id))
          resets.set(id, { rtype: col.rtype, id });
      });
      // And of those it carries that were somewhere else when they went here.
      const whole = scopes.some((s) => s.root && s.root.id === entry.sub.root?.id);
      for (const { rtype, id } of msg.docs) {
        const col = this.collections.get(rtype);
        if (
          col?.replica.isTombstoned(id) &&
          (whole || inside(col, id)) &&
          !kept(col, id)
        )
          resets.set(id, { rtype, id });
      }
      if (resets.size)
        this.forgetDocs([...resets.values()], { except: senderId, origin: senderId });
    }

    // 2. The documents. Snapshot state is new state for OUR subscribers too —
    //    relay each applied change onward exactly like a live op (a tab
    //    subscribed before its server reconciled would otherwise never see
    //    the snapshot's docs).
    for (const d of parentsFirst(msg.docs)) {
      const col = this.collections.get(d.rtype);
      if (part && col)
        this.repair.took(
          senderId,
          d.id,
          this.whatDiffers(entry.sub, col, d),
          !wasActive
        );
      if (!col)
        console.error(
          `[mesh] skipped ${d.rtype} '${d.id}' from ${senderId}: unknown-type: '${d.rtype}'`
        );
      if (!col?.order.has(d.ch) || this.channels.get(d.ch)!.local) continue;
      if (
        this.ownsAgainst(senderId, d) ||
        this.ownsAgainst(senderId, d.at?.parent)
      )
        continue;
      if (isPlace(d.at)) this.yieldId(senderId, d.rtype, d.id, d.at.parent);
      if (!this.maySay(senderId, { ...d, origin: '' }, d.at?.parent)) continue;
      const why = isPlace(d.at)
        ? this.placeRefusal(col, d.id, d.at)
        : 'no-place';
      if (why !== undefined) {
        console.error(
          `[mesh] skipped ${d.rtype} '${d.id}' from ${senderId}: ${why}`
        );
        continue;
      }
      const at = d.at!;
      let data = col.cfg.clockFields
        ? this.localizeClocks(col, undefined, d.doc, senderId)
        : d.doc;
      // A snapshot is its source's state, not a write this peer decides
      // (inferred: `decides` is false for snapshot documents).
      const after: (() => void)[] = [];
      if (this.channels.get(d.ch)!.validated)
        try {
          data = col.validateDoc(data, senderId, col.replica.raw(d.id), {
            parent: at.parent,
            decides: false,
            store: this.replicaView,
            afterCommit: (fn) => after.push(fn),
          });
        } catch {
          continue; // snapshot doc fails validation — skip it
        }
      const decider = this.deciderFor(col, d.id);
      let anyApplied = false;
      const v = d.v ?? { t: 0, c: 0, n: senderId };
      // Our unanswered writes go back on top. The answer to one may have been
      // lost with the last link: timed out, it goes back to what is here now.
      // And a comparison found ours to be another state than there.
      if (
        this.isWaitedOn(col, d.id) ||
        (part &&
          col.replica.has(d.id) &&
          (inside(col, d.id) || this.isLoose(d.rtype, d.id)) &&
          !kept(col, d.id) &&
          !this.sendOnce(col, d.id, senderId, d))
      ) {
        const had = this.holders(col, d.id);
        this.takeState(senderId, col, d.id, {
          doc: data as Record<string, unknown>,
          root: v,
          paths: new Map(Object.entries(d.paths ?? {})),
          place: at,
          tomb: undefined,
          ...this.baseFrom(col, d.id, senderId, d.ch, d.by),
        });
        this.takeLayers(senderId, col, d, entry, wholly(col, d.id));
        this.restate(col, d.id, had, senderId);
        for (const f of after) this.runAfter(f);
        continue;
      }
      // Inside a complete scope the snapshot's copy is the state there, even
      // when ours carries a newer stamp (the sender's clock restarted behind
      // the stamps it gave out before).
      // Our subscribers' copies are stamped newer too: they forget theirs
      // first (a drop), and the relayed copy then applies there as well.
      if (
        col.replica.has(d.id) &&
        inside(col, d.id) &&
        !kept(col, d.id) &&
        this.heldIsNewer(col, d)
      ) {
        this.announceDrops([{ col, id: d.id }], senderId);
        col.replica.forgetStamps(d.id);
      }
      // Saved here, but not there: the save didn't stand.
      const held = col.replica.baseOf(d.id);
      if (
        held !== undefined &&
        col.order.above(d.ch, held) &&
        inside(col, d.id) &&
        !kept(col, d.id)
      ) {
        this.announceDrops([{ col, id: d.id }], senderId);
        col.forgetLocal(d.id, { origin: senderId, channel: held });
      }
      const fresh = !col.replica.has(d.id);
      const meta = {
        origin: senderId,
        channel: d.ch,
        via: senderId,
        by: d.by,
      };
      const applied = (
        change: ReturnType<AnyCollection['applyOp']>,
        env: OpEnvelope,
        pre?: string[]
      ): void => {
        if (!change) return;
        anyApplied = true;
        try {
          col.runTaps(change);
        } catch (e) {
          console.error(
            `[mesh] snapshot tap failed for ${d.rtype}:${d.id}:`,
            e
          );
        }
        if (fresh) this.firm.add(env);
        this.relay(col, env, senderId, pre, decider);
      };
      applied(
        col.applyOp('upsert', d.id, undefined, data, v, meta, at),
        { ...this.snapshotEnv(col, 'upsert', d.id, data, v, senderId), at }
      );
      // It may have moved since its root was written.
      if (at.v) {
        const pre = col.replica.has(d.id) ? this.holders(col, d.id) : [];
        applied(
          col.applyOp('move', d.id, undefined, undefined, at.v, meta, at),
          {
            ...this.snapshotEnv(col, 'move', d.id, undefined, at.v, senderId),
            at,
          },
          pre
        );
      }
      // Then each field written after the root, under its own stamp — the
      // root stamp alone loses to a copy we already hold, which would drop a
      // field edit made while we were away.
      for (const [path, pv] of Object.entries(d.paths ?? {})) {
        // A stamp with no value: the key was removed.
        const w = fieldAt(data, path);
        applied(col.applyOp('fields', d.id, undefined, w, pv, meta), {
          ...this.snapshotEnv(col, 'fields', d.id, w, pv, senderId),
        });
      }
      this.takeLayers(senderId, col, d, entry, wholly(col, d.id));
      if (anyApplied) for (const f of after) this.runAfter(f);
    }

    // 3. Tombstones (only of documents outside the complete scopes).
    for (const t of msg.tombstones) {
      const col = this.collections.get(t.rtype);
      if (!col?.stores) continue;
      // Scope-filtered on OUR side: only a tombstone whose target we hold
      // INSIDE this subscription's scope applies. Out-of-scope docs (e.g.
      // another scene that happens to share ids with something the sender
      // deleted — a previously-shared copy) must not be killed by an
      // unrelated subscription's snapshot; ids we don't hold are no-ops we
      // need not record (recording would re-export the foreign tombstone).
      if (
        !col.replica.has(t.id) ||
        !this.selects(entry.sub, t.rtype, t.id) ||
        !this.maySay(senderId, { ...t, origin: '' })
      )
        continue;
      const preRecipients = this.recipients(col, t.id);
      const channel = col.baseOf(t.id);
      const decider = this.deciderFor(col, t.id);
      const change = col.applyOp('remove', t.id, undefined, undefined, t.v, {
        origin: senderId,
        channel,
      });
      if (change) {
        try {
          col.runTaps(change);
        } catch (e) {
          console.error(
            `[mesh] snapshot tap failed for ${t.rtype}:${t.id}:`,
            e
          );
        }
        this.relay(
          col,
          this.snapshotEnv(col, 'remove', t.id, undefined, t.v, senderId),
          senderId,
          preRecipients,
          decider
        );
      }
    }

    // 4. What we hold inside a complete scope that the snapshot lacks is gone
    //    at the sender: forget it, without a delete record.
    if (scopes.length) {
      const present = new Set(msg.docs.map((d) => `${d.rtype}\0${d.id}`));
      const absent: { rtype: string; id: string }[] = [];
      const waitedOn: { col: AnyCollection; id: string }[] = [];
      const goneThere = part && new Set(part.gone);
      this.eachHeld(entry.sub, (col, id, tombstoned) => {
        if (goneThere && !goneThere.has(id)) return;
        if (present.has(`${col.rtype}\0${id}`)) return;
        if (inside(col, id) && this.isWaitedOn(col, id))
          waitedOn.push({ col, id });
        if (tombstoned) return;
        if (!inside(col, id) || kept(col, id)) return;
        if (this.sendOnce(col, id, senderId)) return;
        absent.push({ rtype: col.rtype, id });
        if (part) this.repair.took(senderId, id, ['extra'], !wasActive);
      });
      for (const { col, id } of part ? this.loose(entry.sub) : [])
        if (
          goneThere!.has(id) &&
          !absent.some((d) => d.id === id) &&
          !this.isKept(col, id, pending)
        ) {
          absent.push({ rtype: col.rtype, id });
          this.repair.took(senderId, id, ['extra'], !wasActive);
        }
      // What would have stayed goes with what it sits below.
      const gone = new Set(absent.map((d) => d.id));
      for (const { id } of [...absent])
        for (const d of this.below(id))
          if (
            !gone.has(d.id) &&
            this.outlives(d.col, d.id, senderId)
          ) {
            gone.add(d.id);
            absent.push({ rtype: d.col.rtype, id: d.id });
          }
      if (absent.length)
        this.forgetDocs(absent, { except: senderId, origin: senderId });
      this.forgetLeftBelow(absent, senderId);
      for (const { col, id } of waitedOn) {
        const had = this.holders(col, id);
        this.takeState(senderId, col, id, {
          doc: undefined,
          root: undefined,
          paths: new Map(),
          place: undefined,
          tomb: undefined,
        });
        this.restate(col, id, had, senderId);
      }
    }

    // From now on what it sends comes in order with its snapshots.
    entry.since = Infinity;
    const sent = this.unsent.size > 0;
    if (!part || sent) this.sendAgain(senderId, !!part);
    this.unsent.clear();
    // Were they refused, nothing says so (a lossy channel's aren't answered)
    // but the next comparison, which we'd wait for until the link comes back.
    if (part && sent && this.cfg.compareAfterMs === 0)
      this.sendTo(senderId, { t: 'sum_ask', subId: msg.subId });
    this.startBeat();
    // Those we pass it on to may have compared with what we had before.
    if (!wasActive && !this.upstream) this.repair.caughtUp();

    const { interest } = entry;
    interest.resolve?.(interest.handle);
    interest.resolve = undefined;
    if (!interest.request.unit) return;
    if (left !== interest.sub) this.forgetUncovered(left);
    this.unitAnswered(interest);
    // Who else was asked doesn't have it.
    this.reconcileInterest(interest);
  }

  // --- caches ----------------------------------------------------------------------------
  //
  // A peer holds a document because it is the document's home, or because a
  // subscription covers it (a cache). A snapshot is complete where its
  // sender is the home, or caches the subtree under a subscription that is
  // current (SnapshotScope); there, what the receiver holds and the
  // snapshot lacks is forgotten — no delete record — and so are the
  // receiver's tombstones. Ending a subscription, or losing the grant that
  // covers a document, forgets it too (unless something else covers it),
  // and so does the link to a short-lived home (a tab's) dropping. What a
  // peer forgets it tells its own subscribers (DropMsg).
  //
  // Kept whatever a snapshot or a drop says (isKept): this peer's own home,
  // its pending writes (an ack awaited, here or for a writer we forwarded
  // for). A snapshot also keeps what changed here since its subscription
  // went out (OutSub.touched). Documents a server writes about
  // another home's documents live in its own tree (mesh-home-tree.md,
  // phase 6), so a home's complete snapshot governs everything under that
  // home, whatever their channel.

  /** The parts of the snapshot this peer has it answer for: a home's whole
   *  tree only from that home itself, a cached subtree from whoever caches
   *  it. */
  private acceptedScopes(
    senderId: string,
    msg: Pick<SubOkMsg, 'complete'>
  ): SnapshotScope[] {
    if (!Array.isArray(msg.complete)) return [];
    return msg.complete.filter(
      (sc) =>
        !!sc &&
        typeof sc.home === 'string' &&
        (sc.root === null
          ? sc.home === senderId
          : typeof sc.root?.id === 'string')
    );
  }

  /** Where a snapshot this peer sends is complete: its own home (on a
   *  server: with its participants' homes, which it caches while they are
   *  linked), and on a server each cached subtree whose subscription to its
   *  home is active. A participant (a tab) vouches for its own home only:
   *  over a direct link it relays nothing. */
  private completeScopes(sub?: SubScope): SnapshotScope[] {
    const out: SnapshotScope[] = [];
    if (!this.lazyState.active) out.push({ home: this.id, root: null });
    else {
      // A peer that loads vouches only for what is loaded whole (point 6 of
      // lazy-types.md): the subscription's root once complete; its
      // participants' homes, which it caches and never loads.
      const r = sub?.root;
      const bounded = sub?.bounded;
      if (
        r &&
        (bounded
          ? this.lazyState.isWhole(r.id)
          : this.lazyState.isCompleteFor(r.id, sub.types)) &&
        this.lazyDecides(r)
      )
        out.push({
          home: this.id,
          root: { rtype: r.rtype, id: r.id },
          ...(bounded ? { bounded } : {}),
        });
      for (const tab of this.tabHomes.keys()) out.push({ home: tab, root: null });
    }
    if (this.upstream) return out;
    const seen = new Set<string>();
    for (const interest of this.interests.values()) {
      const r = interest.sub.root;
      if (!r) continue;
      const h = r.rtype === HOME_RTYPE ? r.id : this.homeKey(r.rtype, r.id);
      if (h === undefined || h === this.id) continue;
      if (interest.legs.get(h)?.status !== 'active') continue;
      const { bounded } = interest.sub;
      const key = `${h}\0${r.rtype}\0${r.id}\0${!!bounded}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({
        home: h,
        root: { rtype: r.rtype, id: r.id },
        ...(bounded ? { bounded } : {}),
      });
    }
    return out;
  }

  /** Is (rtype, id) — held, or a tombstone — inside one of `scopes`? */
  private inScopes(
    rtype: string,
    id: string,
    scopes: readonly SnapshotScope[]
  ): boolean {
    let home: string | undefined | null = null;
    for (const sc of scopes) {
      if (sc.root) {
        if (
          (id === sc.root.id ||
            this.isDescendantOrWas(rtype, id, sc.root.id)) &&
          (!sc.bounded || !this.lazyBetween(rtype, id, sc.root.id))
        )
          return true;
        continue;
      }
      if (home === null) home = this.homeKey(rtype, id);
      if (home === undefined) continue;
      if (
        home === sc.home ||
        (isClientParticipant(home) && participantServer(home) === sc.home)
      )
        return true;
    }
    return false;
  }

  /** What is where a snapshot of `sub` is complete only by a move its home
   *  hasn't answered: that the snapshot lacks it says nothing about it. */
  private movedInto(
    sub: SubScope,
    scopes: readonly SnapshotScope[]
  ): string[] {
    return this.waitingMoves().flatMap((w) => {
      const from = w.pre.place?.parent;
      if (!from) return [];
      const { rtype, id } = from;
      const wasIn =
        this.inScopes(rtype, id, scopes) &&
        this.selects({ ...sub, types: [rtype] }, rtype, id, true);
      return wasIn ? [] : [w.id];
    });
  }

  /** Writes of ours awaiting their decider's ack (`rtype\0id`): our own, and
   *  those we forwarded for a writer. */
  private pendingKeys(): Set<string> {
    const out = new Set<string>();
    for (const p of this.pendingAcks.values())
      out.add(`${p.col.rtype}\0${p.id}`);
    for (const f of this.forwardedAcks.values())
      if (!f.expired) out.add(`${f.col.rtype}\0${f.id}`);
    return out;
  }

  /** Does a write to (col, id) wait for its answer: of its own, or a removal
   *  or restore of something above? */
  private isWaitedOn(col: AnyCollection, id: string): boolean {
    return this.waiting().some((w) =>
      [w, ...(w.carried ?? [])].some((e) => e.id === id && e.col === col)
    );
  }

  /** The unanswered removal that hides (col, id) here. */
  private hiddenBy(col: AnyCollection, id: string): Waiting | undefined {
    return this.waiting().find(
      (w) =>
        w.write.op === 'remove' &&
        !w.yielded &&
        [w, ...(w.carried ?? [])].some((e) => e.id === id && e.col === col)
    );
  }

  /** Does this peer hold (col, id) for itself, whatever any source says:
   *  it is the home, or a write of ours to it is pending? */
  private isKept(
    col: AnyCollection,
    id: string,
    pending: Set<string> = this.pendingKeys()
  ): boolean {
    if (pending.has(`${col.rtype}\0${id}`)) return true;
    return this.homeKey(col.rtype, id) === this.id;
  }

  /** Is something in our copy of snapshot document `d` (the document, a
   *  field, its place) stamped newer than there? */
  private heldIsNewer(col: AnyCollection, d: SnapshotDoc): boolean {
    const newer = (a: HLC | undefined, b: HLC | undefined): boolean =>
      !!a && (!b || compareHLC(a, b) > 0);
    const { root, paths, place } = col.replica.captureState(d.id);
    if (newer(root, d.v) || newer(place?.v, d.at?.v ?? d.v)) return true;
    const theirs = Object.entries(d.paths ?? {});
    for (const [path, v] of paths)
      if (
        newer(v, d.v) &&
        !theirs.some(([p, pv]) => pathAtOrAbove(p, path) && !newer(v, pv))
      )
        return true;
    return false;
  }

  /** Stop holding `keys` here, without removing them anywhere: each
   *  document (or tombstone) is forgotten (`Collection.forgetLocal`),
   *  children before parents, and every subscriber of ours that was served
   *  one — but `except` — is told in a DropMsg (an endpoint, a tab, relays
   *  nothing). What this peer keeps for itself (isKept) and what `filter`
   *  refuses stay. `expand`: each key's whole held subtree goes with it. */
  private forgetDocs(
    keys: readonly { rtype: string; id: string }[],
    opts: {
      expand?: boolean;
      except?: string;
      origin?: string;
      filter?: (col: AnyCollection, id: string) => boolean;
      /** Also what this peer keeps for itself. */
      all?: boolean;
    } = {}
  ): void {
    const pending = this.pendingKeys();
    const picked: { col: AnyCollection; id: string; depth: number }[] = [];
    const seen = new Set<string>();
    const add = (rtype: string, id: string): void => {
      const key = `${rtype}\0${id}`;
      if (seen.has(key)) return;
      seen.add(key);
      const col = this.collections.get(rtype);
      if (!col?.stores) return;
      if (!col.replica.has(id) && !col.replica.isTombstoned(id)) return;
      if (!opts.all && this.isKept(col, id, pending)) return;
      if (opts.filter && !opts.filter(col, id)) return;
      const depth = col.replica.has(id)
        ? col.ancestorChain(id).length
        : (this.tombChains.get(id)?.length ?? 1);
      picked.push({ col, id, depth });
    };
    for (const { rtype, id } of keys) {
      if (opts.expand) {
        for (const d of this.postOrder(id)) {
          const t = this.index.rtypeOf(d);
          if (t !== undefined) add(t, d);
        }
        for (const [tid, chain] of this.tombChains)
          if (chain.slice(1).includes(id)) {
            const t = [...this.collections.values()].find((c) =>
              c.replica.isTombstoned(tid)
            )?.rtype;
            if (t !== undefined) add(t, tid);
          }
      }
      add(rtype, id);
    }
    // Nobody but us knows of these.
    for (const { id } of [...picked])
      for (const d of this.below(id))
        if (this.isLocal(d.col, d.id)) add(d.col.rtype, d.id);
    if (!picked.length) return;
    // Children before parents.
    picked.sort((a, b) => b.depth - a.depth);
    // Told before they go: who was served each is read off the index.
    this.announceDrops(picked, opts.except);
    for (const { col, id } of picked) {
      col.forgetLocal(id, {
        origin: opts.origin ?? this.id,
        channel: col.baseOf(id),
      });
      this.noteHome(id, this.tombHomes.get(id));
      this.tombChains.delete(id);
      this.tombHomes.delete(id);
    }
  }

  /** Tell each subscriber of ours that was served one of `docs` (but
   *  `except`) that we no longer hold it (DropMsg). An endpoint (a tab)
   *  relays nothing. */
  private announceDrops(
    docs: readonly { col: AnyCollection; id: string }[],
    except?: string
  ): void {
    if (this.upstream || !docs.length) return;
    for (const [peer, subs] of this.inSubs) {
      if (peer === except || !this.links.has(peer)) continue;
      const out = docs
        .filter(
          ({ col, id }) =>
            !this.isLocal(col, id) &&
            subs.some((s) =>
              this.selects(s.sub, col.rtype, id, true)
            ) &&
            this.readable(peer, col.rtype, id)
        )
        .map(({ col, id }) => ({ rtype: col.rtype, id }));
      for (const { id } of out) this.shake(id);
      if (out.length) this.transmit(peer, { t: 'drop', docs: out });
    }
  }

  /** A source of ours stopped holding documents (see DropMsg), or serving
   *  them to us (they moved): forget those one of our subscriptions to it
   *  selects, or that none selects any more, unless we keep them for
   *  ourselves or an active subscription to their home itself serves them.
   *  A document already gone here still has its tombstone cleared. */
  private handleDrop(from: string, msg: DropMsg): void {
    if (!Array.isArray(msg.docs)) return;
    const legs = [...this.outSubs.values()].filter((l) => l.peer === from);
    if (!legs.length) return;
    const covered = this.coveredNow();
    const out: { rtype: string; id: string }[] = [];
    for (const d of msg.docs) {
      if (!d || typeof d.rtype !== 'string' || typeof d.id !== 'string')
        continue;
      const col = this.collections.get(d.rtype);
      if (!col?.stores || !this.maySay(from, { ...d, origin: '' })) continue;
      if (msg.refused) {
        if (!this.pendingKeys().has(`${d.rtype}\0${d.id}`))
          out.push(...this.restBelow(d.id));
        if (!col.replica.has(d.id)) {
          if (!this.isWaitedOn(col, d.id)) col.replica.unparkAll(d.id);
          continue;
        }
      }
      const selected = legs.some((l) =>
        this.selects(l.sub, d.rtype, d.id, true)
      );
      // Moved out of what we subscribe to: nothing else covers it either.
      if (!selected && covered(d.rtype, d.id)) continue;
      // Once our own writes to it are answered.
      if (this.pendingKeys().has(`${d.rtype}\0${d.id}`)) {
        this.owedDrops.set(
          `${d.rtype}\0${d.id}`,
          msg.refused ? 'gone' : 'unserved'
        );
        continue;
      }
      const home = this.homeKey(d.rtype, d.id);
      if (home !== undefined && home !== from && this.servedBy(home, col, d.id))
        continue;
      out.push({ rtype: d.rtype, id: d.id });
    }
    if (out.length) {
      this.forgetDocs(out, { except: from, origin: from });
      // What we wrote below one meanwhile (without an ack) left with it.
      const still = this.coveredNow();
      const left = out
        .filter((d) => !this.index.has(d.id))
        .flatMap((d) => this.unackedBelow(d.id))
        .filter((d) => !still(d.rtype, d.id));
      if (left.length) this.forgetDocs(left, { origin: from });
      this.forgetLeftBelow(out, from);
    }
    if (msg.refused)
      for (const d of msg.docs)
        if (!this.index.has(d.id)) this.yieldMovesInto(d.id);
  }

  /** Does an active subscription leg to `peer` select (col, id)? */
  private servedBy(peer: string, col: AnyCollection, id: string): boolean {
    for (const leg of this.outSubs.values())
      if (
        leg.peer === peer &&
        leg.status === 'active' &&
        this.selects(leg.sub, col.rtype, id, true)
      )
        return true;
    return false;
  }

  /** The link to participant `tab` dropped: a cache of its home (a
   *  short-lived one) goes. Its own server forgets the whole tree and tells
   *  its subscribers; any other peer keeps what an active subscription to
   *  someone else still serves — that peer tells it when it goes. */
  private forgetShortLivedHome(tab: string): void {
    const had = this.tabHomes.get(tab);
    if (had) {
      this.tabHomes.delete(tab);
      for (const leg of [...had.legs.values()]) this.dropLeg(leg, false);
    }
    const own = this.isOwnParticipant(tab);
    this.forgetDocs([{ rtype: HOME_RTYPE, id: tab }], {
      expand: true,
      filter: own
        ? undefined
        : (col, id) =>
            ![...this.outSubs.values()].some(
              (leg) =>
                leg.peer !== tab &&
                leg.status === 'active' &&
                this.selects(leg.sub, col.rtype, id, true)
            ),
    });
  }

  // --- acks --------------------------------------------------------------------------------

  private handleAck(senderId: string, msg: AckMsg): void {
    const fwd = this.forwardedAcks.get(msg.opId);
    if (fwd) {
      if (fwd.hop !== senderId) return;
      this.forwardedAcks.delete(msg.opId);
      clearTimeout(fwd.timer);
      return this.passAck(senderId, fwd, msg);
    }
    const p = this.pendingAcks.get(msg.opId);
    if (!p) return this.handleLateAck(senderId, msg);
    if (p.hop !== senderId) return;
    this.pendingAcks.delete(msg.opId);
    clearTimeout(p.timer);

    if (msg.status === 'acked') {
      // No longer there also when the document went for a while.
      if (p.yielded || isFieldWrite(p)) this.applyPendingAgain(p);
      if (p.write.place) this.forgetLeft(p.id, p.pre.place?.parent);
      if (p.write.op === 'restore' && msg.back) {
        // What we showed that the home did not bring back.
        const back = new Set(msg.back.map((d) => d.id));
        const not = (p.carried ?? []).filter((e) => !back.has(e.id));
        const had = not.map((e) => this.holders(e.col, e.id));
        if (back.has(p.id)) this.revertCarried(not);
        else this.takeBack(p)();
        not.forEach((e, i) => this.restate(e.col, e.id, had[i]));
      }
      if (p.write.op === 'remove')
        for (const e of msg.lost
          ? this.revertCarried(p.carried ?? [])
          : this.showSpared(p.id, p.carried ?? []))
          this.restate(e.col, e.id);
      if (p.write.op === 'remove' && p.stamp)
        this.removedAt(p.col, p.id, p.stamp, this.id);
      if (!msg.lost) this.forgetLoose(p);
      // What this peer writes elsewhere is told once it is in.
      for (const e of [p, ...(p.carried ?? [])]) this.tellStanding(e.col, e.id);
      if (p.undo && !msg.lost) this.pushUndo(p.undo, p.undoGroup);
      this.settleOwed(p);
      p.resolve({ status: 'acked' });
      return;
    }
    // The decider's document is on its clock, like any incoming data.
    if (msg.value !== undefined && p.col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.localizeClocks(p.col, undefined, msg.value, senderId),
      };
    if (msg.status === 'corrected') {
      // A correction carries the whole corrected document, whatever shape
      // the write had.
      this.converge(senderId, p.col, p.id, msg);
      this.restate(p.col, p.id);
      // The decider stored a normalized value — log THAT as the action's
      // result so a later guarded undo matches the doc's real state.
      if (p.undo) {
        p.undo.after = p.col.replica.raw(p.id);
        p.undo.to = this.spotOf(p.col.rtype, p.id);
        this.pushUndo(p.undo, p.undoGroup);
      }
      this.settleOwed(p);
      p.resolve({ status: 'corrected', value: msg.value });
      return;
    }
    // rejected: roll back our optimistic write (recency-gated), then converge
    // on the decider's current value carried in the nack.
    const tell = this.takeBack(p, msg.at);
    this.converge(senderId, p.col, p.id, msg);
    tell();
    this.settleOwed();
    if (p.replays) this.replayRefused(p.replays);
    p.resolve({
      status: 'rejected',
      reason: msg.reason ?? 'rejected',
      current: msg.value,
    });
  }

  /** The home answered a write we passed on for `fwd.to`: do here what the
   *  writer will do, tell our other subscribers, and pass the answer on. */
  private passAck(from: string, fwd: ForwardedAck, msg: AckMsg): void {
    const { col, id, to } = fwd;
    if (msg.value !== undefined && col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.localizeClocks(col, undefined, msg.value, from),
      };
    if (msg.status === 'acked') {
      if (
        (fwd.yielded || isFieldWrite(fwd)) &&
        (this.applyPendingAgain(fwd) || fwd.yielded)
      )
        this.restate(col, id, undefined, to);
      // Told to forget it while this was on its way: it is here, though.
      if (this.isShaken(id) && this.holders(col, id).includes(to))
        this.sendState(col, id, to);
      if (fwd.write.op === 'remove')
        for (const e of msg.lost
          ? this.revertCarried(fwd.carried ?? [])
          : this.showSpared(id, fwd.carried ?? []))
          this.restate(e.col, e.id);
      if (fwd.write.op === 'remove')
        this.removedAt(col, id, fwd.stamp, fwd.write.meta.origin);
      if (!msg.lost) this.forgetLoose(fwd);
    } else if (msg.status === 'corrected') {
      this.converge(from, col, id, msg);
      this.restate(col, id, undefined, to);
      // Others' writes to it may wait here, as below.
      if (fwd.write.op === 'unsave')
        msg = { ...msg, ...this.standing(col, id) };
    } else {
      const tell = this.takeBack(fwd, msg.at, to);
      this.converge(from, col, id, msg);
      tell();
      // The writer goes back to what it is here: others' writes may wait.
      msg = {
        ...msg,
        rtype: col.rtype,
        id,
        ...this.standing(col, id),
      };
    }
    this.transmit(to, msg);
    if (msg.status === 'rejected') {
      this.layersAgain(col, id, to);
      const hides = this.hiddenBy(col, id);
      if (hides) (hides.untold ??= []).push({ to, col, id });
      else this.tellIfGone(to, col, id);
    }
    for (const u of fwd.untold ?? []) this.tellIfGone(u.to, u.col, u.id);
    this.settleOwed(msg.status === 'rejected' ? undefined : fwd);
  }

  /** The home took a write that put `id` below something that has left here
   *  since (moved out of what we subscribe to): so has `id`. */
  private forgetLoose({ col, id, write, carried }: Waiting): void {
    // Or a removal: what we heard since of documents below it went with it.
    if (write.op === 'remove') {
      const below = [id, ...(carried ?? []).map((e) => e.id)]
        .filter((d) => !this.index.has(d))
        .flatMap((d) => this.restBelow(d));
      if (below.length) this.forgetDocs(below);
      return;
    }
    if (write.op !== 'upsert' && write.op !== 'move') return;
    if (!col.replica.has(id) || this.homeKey(col.rtype, id) !== undefined) return;
    if (this.coveredNow()(col.rtype, id)) return;
    this.forgetDocs([{ rtype: col.rtype, id }]);
  }

  /** Forget what a source told us to while a write to it still waited.
   *  `taken`: the write its home just took. */
  private settleOwed(taken?: Waiting): void {
    this.askMissed();
    if (!this.owedDrops.size) return;
    if (taken && taken.write.op !== 'remove') {
      const key = `${taken.col.rtype}\0${taken.id}`;
      if (this.owedDrops.get(key) === 'gone') this.owedDrops.delete(key);
    }
    const pending = this.pendingKeys();
    const due = [...this.owedDrops.keys()].filter((k) => !pending.has(k));
    for (const k of due) this.owedDrops.delete(k);
    if (due.length)
      this.forgetDocs(
        due.map((k) => {
          const i = k.indexOf('\0');
          return { rtype: k.slice(0, i), id: k.slice(i + 1) };
        })
      );
  }

  private expirePending(opId: string): void {
    const p = this.pendingAcks.get(opId);
    if (!p) return;
    this.pendingAcks.delete(opId);
    this.takeBack(p)();
    this.settleOwed();
    if (p.replays) this.replayRefused(p.replays);
    p.resolve({ status: 'reverted' });
    // The ack may only be late (a slow decider, a busy link): keep the write
    // for a while so a late verdict still converges us (handleLateAck).
    const timer = setTimeout(
      () => this.expiredAcks.delete(opId),
      (this.cfg.ackTimeoutMs ?? 4000) * LATE_ACK_GRACE
    );
    this.expiredAcks.set(opId, {
      col: p.col,
      id: p.id,
      hop: p.hop,
      stamp: p.stamp,
      write: p.write,
      timer,
    });
  }

  /**
   * An ack for a write whose timeout already rolled it back. The caller was
   * told `reverted`, but the replica still has to end up where the decider is:
   * - acked: the decider stored our write, so apply it again under its
   *   original stamp (per-field LWW keeps anything written on top since);
   * - corrected / rejected: converge on the document the decider sent.
   * The undo entry is not revived: its action is long closed.
   */
  private handleLateAck(senderId: string, msg: AckMsg): void {
    const e = this.expiredAcks.get(msg.opId);
    if (!e || e.hop !== senderId) return;
    this.expiredAcks.delete(msg.opId);
    clearTimeout(e.timer);
    if (msg.status === 'acked') {
      this.applyPendingAgain(e);
      return this.restate(e.col, e.id);
    }
    if (msg.value !== undefined && e.col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.localizeClocks(e.col, undefined, msg.value, senderId),
      };
    this.converge(senderId, e.col, e.id, msg);
    this.restate(e.col, e.id);
  }

  /** Take over the document the decider sent with an ack, and where it sits
   *  (it may have moved after its root was written). */
  private converge(
    from: string,
    col: AnyCollection,
    id: string,
    { value, v, paths, at, ch, by }: AckMsg
  ): void {
    if (value === undefined || !v) return;
    const state: DocState<Record<string, unknown>> = {
      doc: value as Record<string, unknown>,
      root: v,
      paths: new Map(Object.entries(paths ?? {})),
      place: at ?? col.replica.placeOf(id),
      tomb: undefined,
      ...(ch !== undefined && col.order.has(ch)
        ? this.baseFrom(col, id, from, ch, by)
        : {}),
    };
    this.takeState(from, col, id, state, true);
  }

  /** Document `id` is `state` at its home (or at the server it reached us
   *  through), as of all our writes to it that were answered: take that, and
   *  put the unanswered ones back on top, each to go back to what it is put
   *  on now. */
  private takeState(
    from: string,
    col: AnyCollection,
    id: string,
    state: DocState<Record<string, unknown>>,
    /** It answers one write: those that need no answer, on a document that
     *  isn't saved, aren't refused by it and stay. */
    answers = false
  ): void {
    for (const v of [state.root, state.place?.v, ...state.paths.values()])
      if (v) this.clock.observe(v);
    if (state.doc !== undefined && this.idTaken(col, id, from)) return;
    if (state.place) this.yieldMoves(id, state.place.parent);
    const meta = {
      origin: from,
      channel: state.base ?? col.baseOf(id),
      via: from,
    };
    const was = col.replica.captureState(id);
    const preChain = col.ancestorChain(id);
    const on: { e: Waiting | SetEntry; w: Waiting; stamp: HLC }[] = [];
    for (const w of this.waiting())
      for (const e of [w, ...(w.carried ?? [])])
        if (e.id === id && e.col === col && e.stamp && !w.yielded)
          on.push({ e, w, stamp: e.stamp });
    on.sort((a, b) => compareHLC(a.stamp, b.stamp));
    col.replica.restoreState(id, state, meta);
    if (
      answers &&
      state.doc &&
      was.base === state.base &&
      !col.order.persisted(was.base)
    )
      for (const [path, v] of was.paths)
        col.replica.fields(id, fieldAt(was.doc, path), v, meta);
    for (const { e, w, stamp } of on) {
      e.pre = col.replica.captureState(id);
      e.unplace = e.pre.doc === undefined;
      e.preTomb = e.under = undefined;
      if (e !== w || w.write.op === 'remove') col.replica.remove(id, stamp, meta);
      else if (w.write.op !== 'restore') {
        // Replacing a document doesn't move it (see applyTx).
        const stays =
          w.write.op === 'upsert' && w.write.place?.v && col.replica.has(id);
        const write = stays ? { ...w.write, place: undefined } : w.write;
        col.replica.apply(write.op, id, write, stamp, write.meta);
      }
    }
    const now = col.replica.captureState(id);
    // Undone again, to go through the one place that moves documents.
    col.replica.restoreState(id, was, meta);
    const moved = now.place && this.beginMove(col.rtype, id, now.place);
    const { restored: _, ...change } = col.replica.restoreState(id, now, meta);
    if (now.doc === undefined && was.doc !== undefined) {
      this.noteRemoved(id, preChain);
      this.indexRemove(id, col.rtype);
    } else this.replaceRestored(col, id, false, undefined);
    if (
      deepEqual(was.doc, now.doc) &&
      was.base === now.base &&
      was.place?.parent?.id === now.place?.parent?.id &&
      was.place?.order === now.place?.order
    )
      return;
    this.noteUnsaved(col, id, was.base, from);
    this.safeTaps(col, change);
    this.notifyLater(() => col.notify(change, preChain));
    moved?.(change);
  }

  /** The decider took a write that is no longer applied here. */
  private applyPendingAgain(
    p: Pick<Waiting, 'col' | 'id' | 'stamp' | 'write'>
  ): boolean {
    const { op, path, data, meta, place } = p.write;
    // The home sent the documents.
    if (op === 'restore' || op === 'unsave') return false;
    if (op === 'move') this.yieldMoves(p.id, place?.parent);
    const change = p.col.applyOp(op, p.id, path, data, p.stamp, meta, place);
    if (change) this.safeTaps(p.col, change);
    return !!change;
  }

  /** The home took a write of ours differently than we passed it on to our
   *  subscribers (it refused or corrected it, or we gave up waiting): send
   *  them the document as it stands now, to replace theirs (which may carry
   *  the newer stamp of a write taken back). `before`: who had it; they forget
   *  it if they don't get it now. `except`: it gets the answer itself. */
  private restate(
    col: AnyCollection,
    id: string,
    before?: string[],
    except?: string
  ): void {
    if (this.upstream || !col.stores) return;
    const now = col.replica.has(id) ? this.holders(col, id) : [];
    const doc = col.replica.raw(id);
    // Hidden by a removal that waits: they had that, and hear how it ends.
    if (!doc && this.hiddenBy(col, id)) return;
    if (doc) this.tellStanding(col, id);
    for (const peer of new Set([...(before ?? []), ...now])) {
      if (peer === except) continue;
      if (now.includes(peer)) this.sendState(col, id, peer);
      else
        this.transmit(peer, {
          t: 'drop',
          docs: [{ rtype: col.rtype, id }],
          // Gone, or only no longer theirs to see.
          refused: !doc || undefined,
        });
    }
  }

  /** Tell taps document `id`, of another home (or none known until now), as it
   *  stands here: no single change says it. */
  private tellStanding(col: AnyCollection, id: string): void {
    const doc = col.replica.raw(id);
    const main = col.order.main;
    if (main === undefined || (doc && !col.isSaved(id))) return;
    this.safeTaps(col, {
      op: doc ? 'upsert' : 'remove',
      rtype: col.rtype,
      id,
      ...(doc ? { doc } : { cached: true }),
      v: doc ? col.replica.rootStamp(id) : col.replica.newestStamp(id),
      origin: this.id,
      channel: main,
    });
  }

  /** Send `peer` document `id` as it stands here, to replace what it has. */
  private sendState(col: AnyCollection, id: string, peer: string): void {
    const v = col.replica.rootStamp(id);
    if (!v) return;
    this.deliver(
      {
        ...this.snapshotEnv(col, 'upsert', id, col.replica.raw(id), v, this.id),
        at: col.replica.placeOf(id),
        state: col.replica.pathStampsOf(id) ?? {},
      },
      new Set([peer])
    );
    this.sendLayers(col, id, peer);
  }

  /** Take a write of ours back (see takeOut); a move to `at`, if the home
   *  said where the document is. */
  private revertPending(
    p: Waiting,
    at?: Place
  ): void {
    const { col, id } = p;
    let pre = this.takeOut(p, p.stamp);
    if (!pre) return;
    if (p.write.op === 'move' && at) pre = { ...pre, place: at };
    if (pre.doc !== undefined) {
      if (this.idTaken(col, id, this.id)) return;
      this.yieldMoves(id, pre.place?.parent);
    }
    const preChain = col.ancestorChain(id);
    const moved = pre.place && this.beginMove(col.rtype, id, pre.place);
    const was = col.replica.baseOf(id);
    const restored = col.replica.restoreState(id, pre, {
      origin: this.id,
      channel: col.baseOf(id),
    });
    this.replaceRestored(col, id, p.unplace, p.preTomb);
    this.noteUnsaved(col, id, was, this.id);
    // It may have been stored with what another change was told of.
    this.tellStanding(col, id);
    col.notify(restored, preChain);
    moved?.(restored);
    if (!col.replica.has(id)) this.yieldMovesInto(id);
    this.flushGrants();
    this.flushShares();
  }

  // --- layers ----------------------------------------------------------------------------------
  //
  // Values on a channel above the one a document is based on (channels.ts).
  // They are no part of what a home decides: whoever may write the channel
  // does, the last write counts, and nobody answers. They reach the other
  // peers the way documents do: to who subscribes, and toward the home.
  //
  // What lives only as long as its writer (`endsWithWriter`) is kept with the
  // peer it came from (`via`). When the link to that one drops, it goes, here
  // and wherever this peer passed it on (GoneMsg). Its writer, and a peer on
  // the writer's side of the broken link, keep it whatever a snapshot says
  // (outlives) and send it again (sendAgain).

  /** Is the document on this peer only? */
  private isLocal(col: AnyCollection, id: string): boolean {
    const base = col.replica.baseOf(id);
    return base !== undefined && !!this.channels.get(base)?.local;
  }

  /** Writes that open their document on a lossy channel: sent reliably, as
   *  what follows rests on them. */
  private readonly firm = new WeakSet<OpEnvelope>();

  /** May `env` get lost on the way? Values only, and not that one is gone. */
  private isLossy(env: OpEnvelope): boolean {
    if (this.channels.get(env.ch)?.transport !== 'lossy') return false;
    if (!env.v || this.firm.has(env)) return false;
    if (env.op === 'layer' || env.op === 'fields')
      return !(env.data as FieldWrite[]).some((w) => w.gone);
    return this.isValue(env);
  }

  /** A local write to a layer. */
  private writeLayer(col: AnyCollection, w: LocalWrite): WriteHandle {
    const { id, channel } = w;
    let writes: LayerWrite[];
    if (w.op === 'fields') writes = w.data as FieldWrite[];
    else if (w.path) writes = [{ path: w.path, value: w.data }];
    else if (!isObject(w.data))
      return done({
        status: 'rejected',
        reason: `malformed: ${col.rtype} '${id}' is to be an object`,
      });
    else if (w.op === 'upsert' && col.cfg.unit === 'document')
      writes = [{ path: '', value: { ...w.data, id } }];
    else writes = docWrites(w.data);
    const local = this.channels.get(channel)!.local;
    const decider = this.deciderFor(col, id);
    if (
      !local &&
      decider !== 'self' &&
      !this.grantorOfWrite(decider, col.rtype, id, channel)
    )
      return done({ status: 'rejected', reason: 'denied' });
    try {
      writes = this.checkLayer(col, id, channel, writes, this.id);
    } catch (e) {
      return done({ status: 'rejected', reason: errMsg(e) });
    }
    this.putLayer(col, id, channel, writes);
    return done({ status: 'unguarded' });
  }

  /** Check a write to a layer: what the document would be with it, without the
   *  layers above. Returns what to write, corrected if need be; throws to
   *  refuse. Nothing is committed by it, so its `afterCommit` is never
   *  called. */
  private checkLayer(
    col: AnyCollection,
    id: string,
    channel: string,
    writes: LayerWrite[],
    origin: string
  ): LayerWrite[] {
    if (!col.cfg.validate || !this.channels.get(channel)!.validated)
      return writes;
    const sets = writes.filter((w) => !w.gone);
    if (!sets.length) return writes;
    const prev = col.replica.upTo(id, channel);
    let next: unknown = prev;
    for (const w of sets) next = setPath(next, w.path, w.value);
    if (!isObject(next))
      throw new Error(`malformed: ${col.rtype} '${id}' is to be an object`);
    const checked = col.validateDoc(next, origin, prev, {
      parent: col.replica.placeOf(id)?.parent,
      decides: false,
      store: this.replicaView,
      afterCommit: () => {},
    });
    if (!isObject(checked))
      throw new Error(
        `malformed: the check of ${col.rtype} '${id}' returned no object`
      );
    if (deepEqual(checked, next)) return writes;
    const v = writes.some((w) => w.v) ? newest(writes) : undefined;
    const covered = (path: string): boolean =>
      sets.some((w) => pathAtOrAbove(w.path, path));
    return [
      ...writes.map((w) =>
        w.gone || !hasPath(checked, w.path)
          ? { path: w.path, gone: true as const, v: w.v }
          : { ...w, value: getPath(checked, w.path) }
      ),
      ...fieldWrites(next, checked)
        .filter((w) => !covered(w.path))
        .map((w) => ({ ...w, v })),
    ];
  }

  /** Write values of this peer's own to a layer, and send them. */
  private putLayer(
    col: AnyCollection,
    id: string,
    channel: string,
    writes: LayerWrite[],
    /** Applied here already. */
    applied?: HLC
  ): void {
    if (!writes.length) return;
    const v = applied ?? this.clock.tick();
    if (
      !applied &&
      !col.applyLayer(id, channel, writes, v, { origin: this.id }) &&
      !writes.some((w) => w.gone)
    )
      return;
    if (!this.channels.get(channel)!.local)
      this.fanout(
        col,
        this.layerEnv(col, id, channel, writes, v, this.id),
        undefined,
        this.deciderFor(col, id)
      );
    this.startBeat();
  }

  private layerEnv(
    col: AnyCollection,
    id: string,
    ch: string,
    data: LayerWrite[],
    v: HLC,
    origin: string
  ): OpEnvelope {
    return { t: 'op', rtype: col.rtype, op: 'layer', id, data, v, origin, ch };
  }

  /** The peer a write to a layer came from. */
  private readonly layerVia = new WeakMap<OpEnvelope, string>();

  private applyLayerEnv(
    col: AnyCollection,
    env: OpEnvelope
  ): AppliedChange<Record<string, unknown>> | null {
    return col.applyLayer(env.id, env.ch, env.data as LayerWrite[], env.v!, {
      origin: env.origin,
      via: this.layerVia.get(env),
    });
  }

  /** A write to a layer arrived. */
  private handleLayer(
    senderId: string,
    env: OpEnvelope,
    col: AnyCollection
  ): void {
    if (!isFieldWrites(env.data) || this.isLocal(col, env.id)) return;
    const arrived = env;
    if (!this.isProven(senderId, env)) {
      if (cameFrom(senderId, env) && !this.isLossy(env) && col.replica.has(env.id))
        this.answerLayer(senderId, env, col);
      return;
    }
    if (!col.replica.has(env.id)) {
      // Gone, or hidden by a removal that waits for its answer: the values
      // wait with it.
      if (!env.v || !this.admitOp(senderId, env, col, true)) return;
      this.layerVia.set(env, senderId);
      this.noteUnder(env);
      this.applyLayerEnv(col, env);
      // Its home may well have the document.
      const hop = this.hopToward(this.deciderFor(col, env.id), senderId);
      if (hop && cameFrom(senderId, env)) {
        this.towardDecider.set(env, hop);
        if (arrived.sig) this.passAsSent(senderId, col, env, arrived);
        this.deliver(env, new Set([hop]));
      }
      return;
    }
    if (!this.admitOp(senderId, env, col)) {
      if (cameFrom(senderId, env) && !this.isLossy(env))
        this.answerLayer(senderId, env, col);
      return;
    }
    let writes = env.data as LayerWrite[];
    if (col.cfg.clockFields)
      writes = this.localizeClocks(
        col,
        undefined,
        writes,
        senderId,
        env.skew
      ) as LayerWrite[];
    for (const v of [env.v!, ...writes.map((w) => w.v)])
      if (v) this.clock.observe(v);
    try {
      writes = this.checkLayer(col, env.id, env.ch, writes, env.origin);
    } catch {
      if (cameFrom(senderId, env) && !this.isLossy(env))
        this.answerLayer(senderId, env, col);
      return;
    }
    env = { ...env, data: writes };
    if (arrived.sig) this.passAsSent(senderId, col, env, arrived);
    this.layerVia.set(env, senderId);
    const change = this.applyLayerEnv(col, env);
    if (!change) return;
    this.startBeat();
    this.relay(
      col,
      env,
      senderId,
      undefined,
      this.deciderFor(col, env.id)
    );
  }

  /** `peer`'s write to a layer was refused, while it shows it: tell it what
   *  stands there. */
  private answerLayer(peer: string, env: OpEnvelope, col: AnyCollection): void {
    const stack = col.replica.layersOf(env.id).get(env.ch);
    const writes = (env.data as LayerWrite[]).map(({ path }): LayerWrite => {
      const e = stack?.get(path);
      return e && !e.gone && this.readable(peer, col.rtype, env.id, env.ch)
        ? { path, value: e.value }
        : { path, gone: true };
    });
    this.clock.observe(env.v!);
    this.sendTo(
      peer,
      this.layerEnv(col, env.id, env.ch, writes, this.clock.tick(), this.id)
    );
  }

  /** A write to a held document on a lossy channel arrived: the newest
   *  counts, and nothing is answered. */
  private handleFrame(
    senderId: string,
    env: OpEnvelope,
    col: AnyCollection
  ): void {
    if (env.op === 'fields' && !isFieldWrites(env.data)) return;
    if (env.op === 'upsert' && !env.path && !isObject(env.data)) return;
    if (this.isLocal(col, env.id) || !this.isProven(senderId, env)) return;
    if (!this.admitOp(senderId, env, col)) return;
    const arrived = env;
    if (col.cfg.clockFields)
      env = {
        ...env,
        data: this.localizeClocks(
          col,
          env.path,
          env.data,
          senderId,
          env.skew
        ),
      };
    this.clock.observe(env.v!);
    if (this.channels.get(env.ch)!.validated)
      try {
        const checked = this.checkWrite(
          col,
          env.op,
          env.id,
          env.path,
          env.data,
          env.origin,
          {
            doc: col.replica.raw(env.id),
            parent: col.replica.placeOf(env.id)?.parent,
            decides: false,
            store: this.replicaView,
            afterCommit: () => {},
          }
        );
        if (checked?.corrected)
          env = {
            ...env,
            op: 'upsert',
            path: undefined,
            data: checked.data,
            at: env.at ?? col.replica.placeOf(env.id),
          };
      } catch {
        return;
      }
    const change = col.applyOp(env.op, env.id, env.path, env.data, env.v!, {
      origin: env.origin,
      channel: env.ch,
      via: senderId,
      by: env.by,
    });
    if (!change) return;
    this.startBeat();
    if (arrived.sig) this.passAsSent(senderId, col, env, arrived);
    this.relay(col, env, senderId, undefined, this.deciderFor(col, env.id));
  }

  // --- previews ---

  /** This peer's own previews that the commit `w` lands on. */
  private ownPreviews(
    col: AnyCollection,
    w: LocalWrite
  ): { ch: string; path: string; v: HLC }[] {
    if (!this.channels.get(w.channel)?.persisted || w.hydrateV) return [];
    if (w.op !== 'upsert' && w.op !== 'patch' && w.op !== 'fields') return [];
    const layers = col.replica.layersOf(w.id);
    if (!layers.size) return [];
    const paths =
      w.op === 'fields'
        ? (w.data as FieldWrite[]).map((f) => f.path)
        : w.path
          ? [w.path]
          : w.op === 'patch'
            ? flattenToLeaves(w.data).map(([p]) => p)
            : [''];
    return this.ownValues(layers).filter(({ path }) =>
      paths.some((p) => pathAtOrAbove(p, path) || pathAtOrAbove(path, p))
    );
  }

  private ownValues(
    layers: ReadonlyMap<string, ReadonlyMap<string, LayerValue>>
  ): { ch: string; path: string; v: HLC }[] {
    return [...layers].flatMap(([ch, l]) =>
      this.channels.get(ch)?.clearedByBase
        ? [...l].flatMap(([path, e]) =>
            e.via === undefined && !e.gone ? [{ ch, path, v: e.v }] : []
          )
        : []
    );
  }

  /** End these previews of ours, unless there is a newer one in the place. */
  private endPreviews(
    col: AnyCollection,
    id: string,
    ends: { ch: string; path: string; v: HLC }[]
  ): void {
    if (!col.replica.has(id)) return;
    const layers = col.replica.layersOf(id);
    const by = new Map<string, LayerWrite[]>();
    for (const { ch, path, v } of ends) {
      const e = layers.get(ch)?.get(path);
      if (e && compareHLC(e.v, v) > 0) continue;
      const list = by.get(ch);
      if (list) list.push({ path, gone: true });
      else by.set(ch, [{ path, gone: true }]);
    }
    for (const [ch, writes] of by) this.putLayer(col, id, ch, writes);
  }

  /** PeerCore: see Collection.cancelPreview. */
  cancelPreview(c: Collection<any>, id: string, path: string): void {
    const col = c as AnyCollection;
    const base = col.replica.baseOf(id);
    if (base === undefined) return;
    const mine = col.replica.creatorOf(id);
    if (
      path === '' &&
      this.channels.get(base)!.clearedByBase &&
      mine?.by === this.id
    ) {
      col.remove(id);
      return;
    }
    this.endPreviews(
      col,
      id,
      this.ownValues(col.replica.layersOf(id)).filter((e) =>
        pathAtOrAbove(path, e.path)
      )
    );
  }

  // --- passing layers on with their documents ---

  /** The layers of a document as `peer` may have them, for a snapshot. */
  private layersFor(
    peer: string,
    col: AnyCollection,
    id: string,
    wants: (ch: string) => boolean
  ): Record<string, LayerWrite[]> | undefined {
    const out: Record<string, LayerWrite[]> = {};
    for (const [ch, l] of col.replica.layersOf(id)) {
      if (this.channels.get(ch)!.local || !wants(ch)) continue;
      if (!this.readable(peer, col.rtype, id, ch)) continue;
      out[ch] = [...l].map(([path, e]) =>
        e.gone ? { path, gone: true, v: e.v } : { path, value: e.value, v: e.v }
      );
    }
    return Object.keys(out).length ? out : undefined;
  }

  /** Send `peer` the layers of a document it is being sent. */
  private sendLayers(col: AnyCollection, id: string, peer: string): void {
    const subs = this.inSubs.get(peer) ?? [];
    const layers = this.layersFor(peer, col, id, (ch) =>
      subs.some((s) => this.channelOk(s.sub, ch))
    );
    for (const [ch, writes] of Object.entries(layers ?? {})) {
      const env = this.layerEnv(col, id, ch, writes, newest(writes), this.id);
      this.firm.add(env);
      this.deliver(env, new Set([peer]));
    }
  }

  /** A document with layers was written whole. Which of them that write came
   *  after, or replaced as part of the document, isn't the same everywhere:
   *  who has it gets them as they are here. */
  private layersAfter(col: AnyCollection, id: string): void {
    if (this.upstream || !col.replica.layersOf(id).size) return;
    for (const peer of this.holders(col, id)) this.sendLayers(col, id, peer);
  }

  /** `peer`'s write to `id` was refused: until it heard, it may have cleared
   *  layers, or let go of them with the document. */
  private layersAgain(col: AnyCollection, id: string, peer: string): void {
    if (this.upstream || !col.replica.layersOf(id).size) return;
    if (this.holders(col, id).includes(peer)) this.sendLayers(col, id, peer);
  }

  /** The removal `env` is older than the document, which was created again:
   *  its layers from before go. */
  private layersBefore(
    from: string,
    col: AnyCollection,
    env: OpEnvelope,
    recipients: string[] | undefined
  ): void {
    if (!col.replica.has(env.id)) return;
    this.removedBefore(col, env.id, env.v!, env.origin);
    this.relay(col, { ...env, ack: undefined }, from, recipients, undefined);
  }

  /** The home took a removal of `id`, which is here again by now: those we
   *  serve it to let go of its layers from before, too. */
  private removedAt(
    col: AnyCollection,
    id: string,
    v: HLC,
    origin: string
  ): void {
    if (!col.replica.has(id)) return;
    this.removedBefore(col, id, v, origin);
    if (this.upstream) return;
    this.deliver(
      this.snapshotEnv(col, 'remove', id, undefined, v, origin),
      new Set(this.holders(col, id))
    );
  }

  private removedBefore(
    col: AnyCollection,
    id: string,
    v: HLC,
    origin: string
  ): void {
    for (const change of col.replica.removedBefore(id, v, { origin }))
      this.notifyLater(() => col.notify(change));
  }

  /** The layers that came with a document in a snapshot: they apply like any
   *  write; where it is complete, what we have from there beside them goes. */
  private takeLayers(
    senderId: string,
    col: AnyCollection,
    d: SnapshotDoc,
    leg: OutSub,
    complete: boolean
  ): void {
    const got = isObject(d.layers) ? d.layers : {};
    if (!col.replica.has(d.id)) return;
    if (complete)
      for (const [ch, l] of col.replica.layersOf(d.id))
        if (!this.channels.get(ch)!.local && this.channelOk(leg.sub, ch))
          this.layerOnce(col, d.id, ch, l, got[ch] ?? [], senderId);
    const unsent = this.unsent.get(col)?.get(d.id);
    for (const [ch, sent] of Object.entries(got)) {
      const props = this.channels.get(ch);
      if (!props || props.local || !col.order.has(ch) || !sent.length) continue;
      let writes = this.localizeClocks(
        col,
        undefined,
        sent,
        senderId
      ) as LayerWrite[];
      if (writes.some((w) => !w.v)) continue;
      try {
        writes = this.checkLayer(col, d.id, ch, writes, senderId);
      } catch {
        continue; // as a document that fails its check
      }
      const v = newest(writes);
      const meta = { origin: senderId, via: senderId, asIs: complete };
      // Where it answers for the document, its values stand in place of ours,
      // but for those it hasn't heard of.
      if (complete)
        col.replica.dropLayers(
          d.id,
          (c, e, path) =>
            c === ch &&
            e.at < leg.since &&
            !unsent?.get(ch)?.has(path) &&
            writes.some(
              (w) =>
                (pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)) &&
                compareHLC(e.v, w.v!) !== 0
            ),
          meta
        );
      if (!col.applyLayer(d.id, ch, writes, v, meta)) continue;
      const env = this.layerEnv(col, d.id, ch, writes, v, senderId);
      this.firm.add(env);
      this.relay(col, env, senderId, undefined, this.deciderFor(col, d.id));
    }
    if (!complete) return;
    const drop: GoneMsg['layers'] = [];
    for (const [ch, l] of col.replica.layersOf(d.id)) {
      const props = this.channels.get(ch)!;
      if (props.local || !this.channelOk(leg.sub, ch)) continue;
      const paths = [...l].flatMap(([path, e]) =>
        e.at >= leg.since ||
        unsent?.get(ch)?.has(path) ||
        got[ch]?.some(
          (w) => pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)
        )
          ? []
          : [{ path, v: e.v }]
      );
      if (paths.length) drop.push({ rtype: col.rtype, id: d.id, ch, paths });
    }
    this.dropGone([], drop, senderId);
  }

  // --- what ends with its writer ---

  /** Does this peer keep (col, id) although `peer`, who has everything there,
   *  hasn't got it: nobody else can know it, or it was lost there with a link
   *  between us and is sent again? */
  private outlives(col: AnyCollection, id: string, peer: string): boolean {
    const base = col.replica.baseOf(id);
    if (base === undefined) return false;
    const props = this.channels.get(base)!;
    return (
      props.local ||
      (props.endsWithWriter && col.replica.creatorOf(id)?.via !== peer)
    );
  }

  /** The creator of a document that goes with it, or, once saved, went with
   *  it before. */
  private creatorThere(col: AnyCollection, id: string): Creator | undefined {
    const r = col.replica;
    const former = r.formerOf(id);
    const base = former?.base ?? r.baseOf(id);
    if (base === undefined || !this.channels.get(base)?.endsWithWriter)
      return undefined;
    return former?.creator ?? r.creatorOf(id);
  }

  /** The link to `peer` dropped. */
  private writersGone(peer: string): void {
    // What came straight from another participant still reaches us through
    // our server, which says so if it doesn't.
    const other =
      this.upstream && peer !== this.upstream && this.links.has(this.upstream)
        ? this.upstream
        : undefined;
    const docs: GoneMsg['docs'] = [];
    const layers: GoneMsg['layers'] = [];
    for (const [rtype, col] of this.collections) {
      /** Is it lost? Else it is kept, as coming from who has it still. */
      const lost = (id: string, by: string): boolean => {
        const via = other ?? (by !== peer && this.links.has(by) ? by : undefined);
        if (via === undefined) return true;
        col.replica.revia(id, peer, via, by);
        return false;
      };
      for (const id of col.replica.ids()) {
        const c = this.creatorThere(col, id);
        if (c?.via === peer && lost(id, c.by)) docs.push({ rtype, id, by: c.by });
      }
      for (const id of col.replica.layered())
        for (const [ch, l] of col.replica.layersOf(id)) {
          if (!this.channels.get(ch)!.endsWithWriter) continue;
          const paths = [...l].flatMap(([path, e]) =>
            e.via === peer && lost(id, e.v.n) ? [{ path, v: e.v }] : []
          );
          if (paths.length) layers.push({ rtype, id, ch, paths });
        }
    }
    for (const col of this.collections.values())
      col.replica.dropWaiting(
        (_id, ch, via) =>
          via === peer && !other && this.channels.get(ch)!.endsWithWriter
      );
    this.dropGone(docs, layers, peer);
  }

  /** `from` says that the writers of these are gone: believed of what came
   *  from it, and from our own server of everything we didn't write. */
  private handleGone(from: string, msg: GoneMsg): void {
    if (!Array.isArray(msg.docs) || !Array.isArray(msg.layers)) return;
    const said = (via: string | undefined): boolean =>
      via !== undefined && (via === from || from === this.upstream);
    const docs = msg.docs.filter((d) => {
      const col = this.collections.get(d?.rtype);
      const c = col && this.creatorThere(col, d.id);
      return !!c && c.by === d.by && said(c.via);
    });
    const layers = msg.layers.flatMap((l) => {
      const r = this.collections.get(l?.rtype)?.replica;
      r?.dropWaiting(
        (id, ch, via, w) =>
          id === l.id &&
          ch === l.ch &&
          said(via) &&
          l.paths.some((p) => p.path === w.path && compareHLC(w.v!, p.v) <= 0)
      );
      const held = r?.layersOf(l.id).get(l.ch);
      if (!held || !this.channels.get(l.ch)?.endsWithWriter) return [];
      const paths = l.paths.filter(({ path, v }) => {
        const e = held.get(path);
        return !!e && said(e.via) && compareHLC(e.v, v) <= 0;
      });
      return paths.length ? [{ ...l, paths }] : [];
    });
    this.dropGone(docs, layers, from);
  }

  /** Let go of these, without a trace: their writers may send them again as
   *  they were. Who got them from us is told: our subscribers, and the home. */
  private dropGone(
    docs: GoneMsg['docs'],
    layers: GoneMsg['layers'],
    from: string
  ): void {
    if (!docs.length && !layers.length) return;
    const out = new Map<string, GoneMsg>();
    const tell = (to: string | undefined): GoneMsg | undefined => {
      if (this.upstream || !to || to === from) return undefined;
      let m = out.get(to);
      if (!m) out.set(to, (m = { t: 'gone', docs: [], layers: [] }));
      return m;
    };
    const hop = (rtype: string, id: string): string | undefined => {
      const decider = this.deciderFor(this.collections.get(rtype)!, id);
      return decider === 'self' ? undefined : this.hopToward(decider, from);
    };
    for (const l of layers) {
      const col = this.collections.get(l.rtype)!;
      const to = this.recipients(col, l.id, l.ch).filter((p) =>
        this.readable(p, l.rtype, l.id, l.ch)
      );
      for (const p of new Set([...to, hop(l.rtype, l.id)]))
        tell(p)?.layers.push(l);
      const paths = new Set(l.paths.map((p) => p.path));
      for (const change of col.replica.dropLayers(
        l.id,
        (ch, _e, path) => ch === l.ch && paths.has(path),
        { origin: from }
      ))
        this.notifyLater(() => col.notify(change));
    }
    // The subscribers hear of the documents like of any we stop holding.
    for (const d of docs) tell(hop(d.rtype, d.id))?.docs.push(d);
    docs = docs.filter((d) => {
      const col = this.collections.get(d.rtype)!;
      if (!col.isSaved(d.id)) return true;
      col.replica.forgetFormer(d.id);
      return false;
    });
    for (const [to, msg] of out) this.transmit(to, msg);
    if (docs.length)
      this.forgetDocs(docs, {
        expand: true,
        all: true,
        except: from,
        origin: from,
      });
  }

  /** What a snapshot lacks of what we wrote on channels that nobody answers
   *  for, to send again after it: document → channel → paths; '' is the
   *  document itself. */
  private readonly unsent = new Map<
    AnyCollection,
    Map<string, Map<string, Set<string>>>
  >();
  /** What we sent again so, by who it went to. What it lacks still, it doesn't
   *  want: that goes. */
  private readonly sentOnce = new Map<string, Set<string>>();

  private once(
    col: AnyCollection,
    id: string,
    ch: string,
    path: string,
    v: HLC,
    peer: string
  ): boolean {
    if (v.n === peer || (v.n !== this.id && !this.isOwnParticipant(v.n)))
      return false;
    let sent = this.sentOnce.get(peer);
    if (!sent) this.sentOnce.set(peer, (sent = new Set()));
    const key = JSON.stringify([id, ch, path, v.t, v.c, v.n]);
    if (sent.has(key)) return false;
    sent.add(key);
    let docs = this.unsent.get(col);
    if (!docs) this.unsent.set(col, (docs = new Map()));
    let chs = docs.get(id);
    if (!chs) docs.set(id, (chs = new Map()));
    let paths = chs.get(ch);
    if (!paths) chs.set(ch, (paths = new Set()));
    paths.add(path);
    return true;
  }

  /** `peer` doesn't have document `id`, or an older state of it (`has`). It
   *  isn't saved, and what is newer was written here: is it to be sent again? */
  private sendOnce(
    col: AnyCollection,
    id: string,
    peer: string,
    has?: SnapshotDoc
  ): boolean {
    const v = col.replica.newestStamp(id);
    const c = col.replica.creatorOf(id);
    if (!v || !c || (!has && c.via === peer)) return false;
    if (has)
      for (const s of [has.v, has.at?.v, ...Object.values(has.paths ?? {})])
        if (s && compareHLC(v, s) <= 0) return false;
    return this.once(col, id, '', '', v, peer);
  }

  /** Which values of layer `held` `peer` hasn't heard of (`got`: what it has),
   *  or doesn't know to be cleared. */
  private layerOnce(
    col: AnyCollection,
    id: string,
    ch: string,
    held: ReadonlyMap<string, LayerValue>,
    got: readonly LayerWrite[],
    peer: string
  ): void {
    for (const [path, e] of held) {
      if (e.via === peer) continue;
      const near = got.filter(
        (w) => pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)
      );
      if (e.gone ? !near.some((w) => !w.gone) : near.some((w) => w.path === path))
        continue;
      // The document was written since, which clears it.
      const base =
        this.channels.get(ch)?.clearedByBase &&
        col.replica.effectiveStamp(id, path);
      if (base && compareHLC(e.v, base) <= 0) continue;
      this.once(col, id, ch, path, e.v, peer);
    }
  }

  /** `peer` is back: send it what it lost with the link, that is on its way
   *  to its home there. */
  private sendAgain(peer: string, onlyUnsent = false): void {
    if (this.routes.isSibling(peer)) return;
    const to = new Set([peer]);
    const ours = (who: string) => who === this.id || this.isOwnParticipant(who);
    const send = (env: OpEnvelope): void => {
      if (!ours(env.origin)) return;
      this.again.add(env);
      this.firm.add(env);
      this.towardDecider.set(env, peer);
      this.deliver(env, to);
    };
    const due: { col: AnyCollection; id: string; depth: number }[] = [];
    for (const col of this.collections.values())
      for (const id of new Set([
        ...(onlyUnsent
          ? []
          : [
              ...col.replica.ids().filter((d) => this.outlives(col, d, peer)),
              ...col.replica.layered(),
            ]),
        ...(this.unsent.get(col)?.keys() ?? []),
      ])) {
        if (this.isLocal(col, id)) continue;
        const decider = this.deciderFor(col, id);
        if (decider === 'self' || this.hopToward(decider) !== peer) continue;
        due.push({ col, id, depth: col.ancestorChain(id).length });
      }
    due.sort((a, b) => a.depth - b.depth);
    for (const { col, id } of due) {
      const r = col.replica;
      const c = r.creatorOf(id);
      const unsent = this.unsent.get(col)?.get(id);
      if (
        c &&
        (unsent?.has('') || (!onlyUnsent && this.outlives(col, id, peer)))
      ) {
        const doc = r.raw(id);
        send({
          ...this.snapshotEnv(col, 'upsert', id, doc, r.rootStamp(id)!, c.by),
          at: r.placeOf(id),
        });
        for (const [p, v] of Object.entries(r.pathStampsOf(id) ?? {}))
          send(this.snapshotEnv(col, 'fields', id, fieldAt(doc, p), v, c.by));
      }
      for (const [ch, l] of r.layersOf(id)) {
        const props = this.channels.get(ch)!;
        if (props.local) continue;
        const by = new Map<string, LayerWrite[]>();
        for (const [path, e] of l) {
          if (
            !unsent?.get(ch)?.has(path) &&
            (onlyUnsent || !props.endsWithWriter || e.via === peer || e.gone)
          )
            continue;
          const list = by.get(e.v.n) ?? [];
          list.push(
            e.gone
              ? { path, gone: true, v: e.v }
              : { path, value: e.value, v: e.v }
          );
          by.set(e.v.n, list);
        }
        for (const [writer, writes] of by)
          send(this.layerEnv(col, id, ch, writes, newest(writes), writer));
      }
    }
  }

  // --- the backstop (ChannelProps.timeoutMs) ---

  private beat: ReturnType<typeof setInterval> | undefined;

  /** Something with a time limit may be held: watch it. */
  private startBeat(): void {
    if (this.beat) return;
    if (!this.timed().next().value) return;
    const limits = [...this.channels.all()].flatMap(([, p]) => p.timeoutMs ?? []);
    this.beat = setInterval(() => this.onBeat(), Math.min(...limits) / 6);
    (this.beat as { unref?: () => void }).unref?.();
  }

  /** What is held on channels with a time limit. */
  private *timed(): Generator<{
    col: AnyCollection;
    id: string;
    ch: string;
    limit: number;
    /** The values of a layer; none: the document itself. */
    layer?: ReadonlyMap<string, LayerValue>;
  }> {
    for (const col of this.collections.values()) {
      if (!col.order.names.some((n) => this.channels.get(n)!.timeoutMs !== null))
        continue;
      for (const id of col.replica.unsaved()) {
        const ch = col.baseOf(id);
        const limit = this.channels.get(ch)!.timeoutMs;
        if (limit !== null) yield { col, id, ch, limit };
      }
      for (const id of col.replica.layered())
        for (const [ch, layer] of col.replica.layersOf(id)) {
          const limit = this.channels.get(ch)!.timeoutMs;
          if (limit !== null && [...layer.values()].some((e) => !e.gone))
            yield { col, id, ch, limit, layer };
        }
    }
  }

  /** Renew what we wrote, and let go of what nobody has renewed. */
  private onBeat(): void {
    const now = this.now();
    const all = [...this.timed()];
    if (!all.length) {
      clearInterval(this.beat);
      this.beat = undefined;
      return;
    }
    for (const { col, id, ch, limit, layer } of all) {
      const r = col.replica;
      if (!r.has(id)) continue;
      const due = (at: number): boolean => now - at >= limit / 3;
      const over = (at: number): boolean => now - at > limit;
      if (!layer) {
        const c = r.creatorOf(id)!;
        if (c.via === undefined) {
          if (!due(c.at)) continue;
          const v = this.clock.tick();
          const doc = r.renewBase(id, v);
          const env = {
            ...this.snapshotEnv(col, 'upsert', id, doc, v, this.id),
            at: r.placeOf(id),
          };
          this.firm.add(env);
          if (!this.isLocal(col, id))
            this.fanout(col, env, undefined, this.deciderFor(col, id));
        } else if (over(c.at))
          this.forgetDocs([{ rtype: col.rtype, id }], { expand: true, all: true });
        continue;
      }
      if (
        [...layer.values()].some(
          (e) => e.via === undefined && !e.gone && due(e.at)
        )
      ) {
        const v = this.clock.tick();
        this.putLayer(col, id, ch, r.renewLayer(id, ch, v), v);
      }
      for (const change of r.dropLayers(
        id,
        (c, e) => c === ch && e.via !== undefined && over(e.at),
        { origin: this.id }
      ))
        col.notify(change);
    }
  }

  /** What a document that arrives from `from` is based on, as state. */
  private baseFrom(
    col: AnyCollection,
    id: string,
    from: string,
    ch: string,
    by = from
  ): Pick<DocState<Record<string, unknown>>, 'base' | 'creator'> {
    if (this.channels.get(ch)?.persisted) return { base: ch };
    // Its save was undone: it is its creator's again, wherever that is.
    const had = col.replica.formerOf(id)?.creator ?? col.replica.creatorOf(id);
    const via = by === this.id ? undefined : had?.by === by ? had.via : from;
    return { base: ch, creator: { by, via, at: this.now() } };
  }

  /** The document as it stands here, for an answer. */
  private standing(
    col: AnyCollection,
    id: string
  ): Pick<AckMsg, 'value' | 'v' | 'paths' | 'at' | 'ch' | 'by'> {
    const value = this.isLocal(col, id) ? undefined : col.replica.raw(id);
    return {
      value,
      v: col.replica.rootStamp(id),
      paths: col.replica.pathStampsOf(id),
      at: col.replica.placeOf(id),
      ch: value && col.baseOf(id),
      by: col.replica.creatorOf(id)?.by,
    };
  }

  // --- routing -------------------------------------------------------------------------------

  /** Remember to carry the ack for `opId` back to its writer. */
  private forwardAck(opId: string, p: Omit<ForwardedAck, 'timer'>): void {
    const ms = (this.cfg.ackTimeoutMs ?? 4000) * 2;
    const timer = setTimeout(() => {
      // Its writer has given up on it, too. A late answer still counts: it is
      // shown again if the home took it.
      const tell = this.takeBack(w);
      w.yielded = w.expired = true;
      w.carried = undefined;
      tell();
      this.settleOwed();
      w.timer = setTimeout(() => this.forwardedAcks.delete(opId), ms);
    }, ms);
    const w: ForwardedAck = { ...p, timer };
    this.forwardedAcks.set(opId, w);
  }

  /** Restate what stands for `id` after refusing a write others may already
   *  hold (one that came through a forwarder): the current document — or its
   *  removal — re-issued under a fresh stamp to every subscriber. */
  private issueCanonical(col: AnyCollection, id: string): void {
    if (!col.stores) return;
    const ch = col.baseOf(id);
    const doc = col.replica.raw(id);
    const op = doc === undefined ? 'remove' : 'upsert';
    const targets = new Set(this.recipients(col, id));
    const v = this.clock.tick();
    const cur = col.replica.placeOf(id);
    const at = cur && { parent: cur.parent, order: cur.order, v };
    const c = col.replica.creatorOf(id);
    col.applyOp(
      op,
      id,
      undefined,
      doc,
      v,
      { origin: this.id, channel: ch, by: c?.by, via: c?.via },
      at
    );
    const env: OpEnvelope = {
      t: 'op',
      rtype: col.rtype,
      op,
      id,
      data: doc,
      v,
      at,
      origin: this.id,
      by: c?.by,
      ch,
    };
    // Whatever channel they have it on.
    if (doc !== undefined && !this.channels.get(ch)!.persisted) env.state = {};
    this.firm.add(env);
    this.deliver(env, targets);
  }

  /** Subscribers whose interest covers document (col, id); with `layer` (a
   *  layer's channel), that too. */
  private recipients(
    col: AnyCollection,
    id: string,
    layer?: string
  ): string[] {
    const out: string[] = [];
    if (this.isLocal(col, id)) return out;
    for (const [peerId, subs] of this.inSubs) {
      if (!this.links.has(peerId)) continue;
      for (const s of subs) {
        if (layer !== undefined && !this.channelOk(s.sub, layer)) continue;
        if (
          this.selects(s.sub, col.rtype, id)
        ) {
          out.push(peerId);
          break;
        }
      }
    }
    return out;
  }

  /** The subscribers that are served document (col, id) as it sits now. */
  private holders(col: AnyCollection, id: string): string[] {
    return this.recipients(col, id).filter((p) =>
      this.readable(p, col.rtype, id)
    );
  }

  /** Who gets `env`: `pre` (worked out before it applied) for a removal; for
   *  a move those of `pre` whose interest still covers the document (who
   *  gains or loses it hears otherwise, see serveMoved); else whose interest
   *  covers it now. */
  private targetsOf(
    col: AnyCollection,
    env: OpEnvelope,
    pre: string[] | undefined
  ): Set<string> {
    if (pre && env.op !== 'move') return new Set(pre);
    const now = this.recipients(
      col,
      env.id,
      env.op === 'layer' || !env.v ? env.ch : undefined
    );
    return new Set(pre ? now.filter((p) => pre.includes(p)) : now);
  }

  /** Fan a locally-originated env out: interested subscribers, plus the
   *  next hop toward whoever decides the write. `decider` is worked out by
   *  the caller before the write applied (a remove's place is gone after). */
  private fanout(
    col: AnyCollection,
    env: OpEnvelope,
    preRecipients: string[] | undefined,
    decider: string
  ): void {
    const targets = this.targetsOf(col, env, preRecipients);
    const hop = this.hopToward(decider);
    if (hop) {
      targets.add(hop);
      this.towardDecider.set(env, hop);
    }
    this.deliver(env, targets);
  }

  /** A stamped write on its way to whoever decides it, and the hop it takes.
   *  It was cleared against our grants before it applied (writeStamped). The
   *  index has changed since, though: a write that moves the document out of
   *  the granted root no longer passes the grant check in egress, and would
   *  be dropped silently, so the writer would see it reverted after the ack
   *  timeout, never the decider's verdict. Toward the decider it goes whole,
   *  and the decider decides. */
  private readonly towardDecider = new WeakMap<OpEnvelope, string>();

  /** Forward a remote env onward: to our other subscribers and, for a
   *  stamped write, on toward whoever decides it (`decider`, worked out
   *  before the write applied; undefined: not passed on). */
  private relay(
    col: AnyCollection,
    env: OpEnvelope,
    senderId: string,
    preRecipients: string[] | undefined,
    decider: string | undefined
  ): void {
    // An endpoint (a tab) forwards nothing: a direct subscriber gets from it
    // only what it authors.
    if (this.upstream) return;
    const targets = this.targetsOf(col, env, preRecipients);
    // A write whose home is elsewhere goes on toward it.
    if (env.v && decider !== undefined) {
      const hop = this.hopToward(decider, senderId);
      // Its writer didn't sign it for us to pass on: its home takes it from
      // the writer only (and says so, if it was asked).
      const signed =
        env.origin === this.id ||
        !!env.ack ||
        !this.isSigned(env) ||
        !!this.asSent.get(env)?.sig;
      if (hop && signed) {
        targets.add(hop);
        this.towardDecider.set(env, hop);
      }
    }
    targets.delete(senderId);
    targets.delete(env.origin);
    // Send once per path: a recipient that reaches the origin directly
    // already has this lossy op first-hand. Reliable traffic is still
    // relayed — it is the path that survives a direct link dropping silently.
    if (this.isLossy(env))
      for (const t of [...targets])
        if (this.directLinks.get(t)?.has(env.origin)) targets.delete(t);
    if (this.isDirect(env))
      for (const t of targets) this.noteRelay(env.origin, t);
    this.deliver(env, targets);
  }

  private deliver(env: OpEnvelope, targets: Set<string>): void {
    const lossy = this.isLossy(env);
    // Before it goes to anyone: what was sent is not to change (encode).
    if (!(this.txOut && env.v)) for (const t of targets) this.signMine([env], t);
    for (const t of targets) {
      if (t === this.id) continue;
      if (this.isDirect(env)) this.noteSiblingTraffic(t);
      // Inside a tx scope, stamped ops wait to go out together.
      if (this.txOut && env.v) {
        const list = this.txOut.get(t);
        if (list) list.push(env);
        else this.txOut.set(t, [env]);
      } else this.transmit(t, env, lossy);
    }
  }

  /** `op` for those who only read it. One for all of them, so it is turned into
   *  text once (encode). */
  private unsigned(op: OpEnvelope): OpEnvelope {
    let out = this.forReaders.get(op);
    if (!out) {
      out = { ...op, ack: undefined, sig: undefined, skew: undefined };
      this.forReaders.set(op, out);
    }
    return out;
  }
  private readonly forReaders = new WeakMap<OpEnvelope, OpEnvelope>();

  /** What we send again for one of our participants (sendAgain): put together
   *  from several of its writes, so we sign it. */
  private readonly again = new WeakSet<OpEnvelope>();

  /** Sign those of `ops` that are writes of ours `peer` takes to their home:
   *  the ones that want an ack as one, for they count as one. Each other one
   *  alone, since each may be passed on alone. */
  private signMine(ops: readonly OpEnvelope[], peer: string): void {
    const mine = ops.filter(
      (op) =>
        (op.origin === this.id || this.again.has(op)) &&
        op.sig === undefined &&
        this.towardDecider.get(op) === peer &&
        this.isSigned(op)
    );
    this.signer.signWrites(mine.filter((op) => op.ack !== undefined));
    for (const op of mine) if (!op.ack && op.v) this.signer.signWrites([op]);
  }

  // --- egress ---------------------------------------------------------------------------------
  //
  // THE choke point: every message this peer sends goes through `transmit`,
  // which filters it through the recipient's grants. Per document: a
  // recipient gets a document whole or not at all.

  /** The shapes of what is sent and received. */
  private readonly shapes: Shapes;

  private transmit(peerId: string, msg: MeshMessage, lossy = false): void {
    const link = this.links.get(peerId);
    if (!link) return;
    const out = this.egress(peerId, msg);
    if (!out) return;
    if (!lossy) this.blobService.noteEgress(peerId, out);
    this.tellParents(peerId, out);
    const framed = link.sendFrame && this.shapes.encode(peerId, out);
    if (framed) {
      if (framed.shape) link.send(framed.shape);
      link.sendFrame!(framed.frame, lossy);
    } else if (lossy && link.sendLossy) link.sendLossy(out);
    else link.send(out);
  }

  /** What `peerId` may receive of `msg`, or null for nothing. */
  private egress(peerId: string, msg: MeshMessage): MeshMessage | null {
    if (this.routes.isSibling(peerId)) {
      const m = this.directOnly(msg);
      if (!m) return null;
      msg = m;
    }
    switch (msg.t) {
      case 'op':
        if (this.channels.get(msg.ch)?.local) return null;
        // A write goes to whoever let us make it (or on toward whoever
        // decides it, see towardDecider); everything else to those who may
        // read the document.
        if (this.towardDecider.get(msg) === peerId)
          return this.asSent.get(msg) ?? msg;
        // Only the decider is asked for a verdict, and checks who asks.
        if (msg.ack || msg.sig) msg = this.unsigned(msg);
        {
          const layer = msg.op === 'layer' ? msg.ch : undefined;
          return this.grantorOfWrite(peerId, msg.rtype, msg.id, layer) ||
            this.readable(peerId, msg.rtype, msg.id, layer)
            ? msg
            : null;
        }
      case 'tx': {
        // Each op as it would travel alone; what is left of the set goes.
        const ops: OpEnvelope[] = [];
        for (const op of msg.ops) {
          const out = this.egress(peerId, op) as OpEnvelope | null;
          if (out) ops.push(out);
        }
        if (ops.length === 0) return null;
        if (ops.length === 1) return ops[0];
        return { ...msg, ops };
      }
      case 'sub_ok': {
        const docs = msg.docs.filter((d) =>
          this.readable(peerId, d.rtype, d.id)
        );
        const tombstones = msg.tombstones.filter((t) =>
          this.readable(peerId, t.rtype, t.id)
        );
        return { ...msg, docs, tombstones };
      }
      case 'ack': {
        if (msg.back)
          msg = {
            ...msg,
            // What came back somewhere it isn't served, it doesn't get.
            back: msg.back.filter((d) => {
              const col = this.collections.get(d.rtype);
              return (
                col &&
                this.readable(peerId, d.rtype, d.id) &&
                (!this.inSubs.has(peerId) ||
                  !col.replica.has(d.id) ||
                  this.holders(col, d.id).includes(peerId))
              );
            }),
          };
        if (msg.value === undefined) return msg;
        // A rejected writer must not learn a value it cannot read.
        return msg.rtype !== undefined &&
          msg.id !== undefined &&
          this.readable(peerId, msg.rtype, msg.id)
          ? msg
          : {
              ...msg,
              value: undefined,
              v: undefined,
              paths: undefined,
              at: undefined,
              ch: undefined,
              by: undefined,
            };
      }
      default:
        return msg;
    }
  }

  /** Does `sub` ask for what is on `channel` beside the documents themselves
   *  (a layer)? The documents it always gets. */
  private channelOk(sub: SubScope, channel: string): boolean {
    const selected = sub.channels;
    return !selected?.length || selected.includes(channel);
  }

  // --- helpers ----------------------------------------------------------------------------------

  /** Op envelope for relaying one snapshot-applied doc/tombstone onward. */
  private snapshotEnv(
    col: AnyCollection,
    op: DocOp,
    id: string,
    data: unknown,
    v: HLC,
    origin: string
  ): OpEnvelope {
    return {
      t: 'op',
      rtype: col.rtype,
      op,
      id,
      data,
      v,
      origin,
      by: op === 'upsert' ? col.replica.creatorOf(id)?.by : undefined,
      ch: col.baseOf(id),
    };
  }

  private envelope(
    col: AnyCollection,
    w: LocalWrite,
    v: HLC | undefined,
    opId?: string
  ): OpEnvelope {
    return {
      t: 'op',
      rtype: col.rtype,
      op: w.op,
      id: w.id,
      path: w.path,
      data:
        w.op === 'remove' || w.op === 'move' ? undefined : w.data,
      v,
      at: w.place,
      origin: this.id,
      ch: w.channel,
      ack: opId,
    };
  }

  // --- sibling links: no documents ---------------------------------------------------------
  //
  // Decided (user, 2026-12-25): a direct link between two tabs of one server
  // carries what isn't a document (lossy layers, blobs), and the
  // frames of a stream: writes to a document on a lossy channel that both
  // have. Documents and mail keep going through the server. Both ends enforce it.

  /** May `env` take a sibling link? */
  private isDirect(env: OpEnvelope): boolean {
    return (
      this.channels.get(env.ch)?.transport === 'lossy' &&
      (env.op === 'layer' || this.isValue(env))
    );
  }

  /** Is it a write of values (not a place, a removal, a verdict asked for)? */
  private isValue(env: OpEnvelope): boolean {
    return (
      !env.ack &&
      !env.state &&
      (env.op === 'upsert' || env.op === 'patch' || env.op === 'fields')
    );
  }

  /** What of `msg` may go to a sibling, or null for nothing. */
  private directOnly(msg: MeshMessage): MeshMessage | null {
    switch (msg.t) {
      case 'op':
        return this.isDirect(msg) ? msg : null;
      case 'tx': {
        const ops = msg.ops.filter((e) => this.isDirect(e));
        if (!ops.length) return null;
        return ops.length === msg.ops.length ? msg : { ...msg, ops };
      }
      case 'sub_ok':
        // The subscription itself (its layers) stands;
        // its documents come from the server, and so does any claim that a
        // snapshot is complete.
        return { ...msg, docs: [], tombstones: [], complete: [] };
      case 'drop':
      case 'gone':
      case 'ack':
      case 'sum':
      case 'sums':
      case 'sum_ask':
        return null;
      default:
        return msg;
    }
  }

  /** May this op from a sibling be handled at all? Its own (a tab passes
   *  nothing on), and no news of a document. */
  private siblingOpOk(senderId: string, env: OpEnvelope): boolean {
    return (
      env.origin === senderId &&
      this.isDirect(env) &&
      !!this.collections.get(env.rtype)?.replica.has(env.id)
    );
  }

  // --- addressed delivery ------------------------------------------------
  //
  // The routing seam: `nextHop` is where a destination participant becomes a
  // link. Today that is the participant itself, else its server, else our
  // upstream server; direct links (principle 8) slot in here without changing callers.

  private nextHop(to: string, exclude?: string): string | undefined {
    for (const c of [to, participantServer(to), this.upstream])
      if (c && c !== exclude && c !== this.id && this.links.has(c)) {
        // A sibling's link only while it beats the relay (siblings.ts).
        if (c === to && this.routes.isSibling(to) && !this.routes.prefers(to))
          continue;
        return c;
      }
    return undefined;
  }

  // --- mailboxes (mailbox.ts) ------------------------------------------------------------

  readonly mailboxes: MailboxApi = {
    create: (which: string | ModelClass, opts: MailboxOptions = {}) => {
      const type = this.messageType(which);
      const channels = this.models.get(type)!.channels!;
      const channel = channelName(opts.channel ?? channels[0]);
      const id = opts.id ?? uuid();
      const { quiet } = opts;
      const ms =
        opts.timeoutMs ??
        (this.channels.get(channel)?.persisted ? Infinity : MAIL_TIMEOUT_MS);
      const timeoutMs = ms === Infinity ? null : ms;
      const doc: MailboxDoc = { id, type, channel, timeoutMs };
      const col = this.collection(MAILBOX_RTYPE) as Collection<any>;
      const had = col.replica.raw(id) as MailboxDoc | undefined;
      const same =
        had && had.type === type && had.channel === channel;
      const { ack } =
        same && had.timeoutMs === timeoutMs
          ? done({ status: 'acked' })
          : same
            ? col.set(id, 'timeoutMs', timeoutMs, { undo: false, quiet })
            : had
              ? this.refuseWrite(
                  MAILBOX_RTYPE,
                  { op: 'upsert', id, channel: 'committed', quiet },
                  `id-in-use: mailbox '${id}' is for '${had.type}' on '${had.channel}'`
                )
              : col.create(doc, { parent: opts.parent, undo: false, quiet });
      return { ...this.mail.open(type, id), ack };
    },
    open: (which: string | ModelClass, id: string, opts?: { home?: string }) =>
      this.mail.open(this.messageType(which), id, opts?.home),
  };

  private messageType(which: string | ModelClass): string {
    const type = typeof which === 'string' ? which : modelOf(which).rtype;
    if (!this.models.get(type)?.message)
      throw new Error(`'${type}' is no type of messages declared in models`);
    return type;
  }

  private openMail(): Mailboxes {
    const col = this.collection(MAILBOX_RTYPE) as AnyCollection;
    const peer = this;
    const mail = new Mailboxes({
      id: this.id,
      now: () => this.now(),
      stamp: () => this.clock.tick(),
      send: (msg) => this.sendMail(msg),
      reaches: (who) => this.mailHop(who) !== undefined,
      doc: (id) => col.replica.raw(id) as MailboxDoc | undefined,
      load: (id) =>
        !col.replica.has(id) && this.lazyUnknown(MAILBOX_RTYPE, id)
          ? this.lazyFind([MAILBOX_RTYPE], id)
          : undefined,
      homeOf: (id) => {
        const d = this.deciderFor(col, id);
        return d === 'self' ? this.id : d;
      },
      channel: (name) => this.channels.get(name),
      model: (type) => {
        const m = this.models.get(type);
        return m?.message ? m : undefined;
      },
      get documents() {
        return peer.replicaView;
      },
      mayRead: (who, type, box) =>
        this.allows(this.grantsFor(who), type, box, 'read'),
      maySend: (who, type, box, id) => this.canCreate(who, type, id, box),
      sign: (msg) => this.signer.signMail(msg),
      unproven: (msg) => {
        const { from, body } = msg;
        if (body.k !== 'send' || typeof body.sig !== 'string') return 'unsigned';
        const keys = this.keyRing.of(from, body.v.t);
        if (!keys.length) return `unknown-key: '${from}'`;
        return this.signer.verifyMail(msg, keys) ? undefined : 'bad-signature';
      },
      store: this.cfg.mailStore,
      watch: (h, w) => this.watch(h, w),
      warnAt: this.cfg.mailWarnAt ?? MAIL_WARN_AT,
      ackTimeoutMs: this.cfg.ackTimeoutMs ?? 4000,
    });
    col.observe('**', (c: AppliedChange<any>) => {
      if (c.op === 'remove' && !c.dropped) mail.removed(c.id);
      else mail.changed();
    });
    return mail;
  }

  /** Saved documents whose home isn't known (yet), for `noteBlobs`. */
  private readonly homeless = new Set<string>();

  /** PeerCore: keeps the blobs that saved documents of our home refer to. */
  noteChanged(rtype: string, c: AppliedChange<any>): void {
    const col = this.collections.get(rtype);
    if (!col?.stores || c.op === 'layer') return;
    this.noteBlobs(rtype, c.id);
    // What was loaded before what it is in.
    if (this.homeless.size && c.doc !== undefined)
      for (const id of this.index.subtree(c.id))
        if (this.homeless.has(id)) this.placedAtLast(this.index.rtypeOf(id)!, id);
  }

  /** What document `id` is in has come: taps hear of it again, now that they
   *  can be told whose it is. */
  private placedAtLast(rtype: string, id: string): void {
    this.noteBlobs(rtype, id);
    if (this.homeless.has(id)) return;
    const col = this.collections.get(rtype)!;
    if (col.replica.has(id)) this.tellStanding(col, id);
  }

  private noteBlobs(rtype: string, id: string): void {
    const col = this.collections.get(rtype)!;
    const saved = col.replica.has(id) && col.isSaved(id);
    const home = saved ? this.homeKey(rtype, id) : undefined;
    if (saved && home === undefined) this.homeless.add(id);
    else this.homeless.delete(id);
    const bodies = [...(this.removedBodies.get(id) ?? [])].map((d) => d.doc);
    if (saved && home === this.id) bodies.push(col.replica.raw(id));
    this.blobService.noteDoc({ rtype, id }, bodies);
  }

  /** Where a message to or from a mailbox goes next: between two tabs, always
   *  through their server. */
  private mailHop(to: string, exclude?: string): string | undefined {
    for (const c of [to, participantServer(to), this.upstream])
      if (
        c &&
        c !== exclude &&
        c !== this.id &&
        this.links.has(c) &&
        !this.routes.isSibling(c)
      )
        return c;
    return undefined;
  }

  private sendMail(msg: MailMsg, from?: string): boolean {
    const hop = this.mailHop(msg.to, from);
    if (hop === undefined) return false;
    this.transmit(hop, msg, isLossyMail(msg));
    return true;
  }

  private handleMail(senderId: string, msg: MailMsg): void {
    const { to, from, box, body } = msg;
    if (!soundMail(msg)) {
      console.warn(`[mesh] dropped a malformed 'mail' from ${senderId}`);
      return;
    }
    // A participant speaks for itself, its server and ours pass it on.
    if (from === this.id) return;
    if (this.routes.isSibling(senderId)) return;
    if (
      senderId !== from &&
      senderId !== participantServer(from) &&
      senderId !== this.upstream
    )
      return;
    this.blobService.noteIngress(senderId, msg);
    const skew = msg.skew ?? 0;
    if (to === this.id)
      return this.mail.receive(msg, (t) => this.toLocalTime(senderId, t + skew));
    // Between: only for our own participants.
    if (!this.isOwnParticipant(from) && !this.isOwnParticipant(to)) return;
    if (body.k === 'sub') this.mailRelay.note(to, from);
    // (After a sleep, the timer that renews its key may not have run yet.)
    if (body.k === 'send' && this.isOwnParticipant(from) && this.stateKey(from))
      this.sendKeys();
    if (this.sendMail({ ...msg, skew: this.toLocalTime(senderId, skew) }, senderId))
      return;
    const back: MailBody | undefined =
      body.k === 'send'
        ? { k: 'sent', id: body.id, reason: 'unreachable' }
        : body.k === 'sub'
          ? { k: 'off' }
          : undefined;
    if (back) this.sendMail({ t: 'mail', to: from, from: to, box, body: back });
  }

  private mailLink(peer: string, up: boolean): void {
    if (this.routes.isSibling(peer)) return;
    if (up) this.mail.linkUp();
    else this.mail.linkDown();
    this.mailRelay.link(
      up,
      (who) => who === peer || participantServer(who) === peer
    );
  }

  /** Drop the subscriptions no grant covers any more, and send the others a
   *  fresh snapshot when the subscriber's grants changed: a wider grant
   *  brings documents nobody writes to, and nothing else would deliver them
   *  (the subscriber forgets what it may no longer read itself, see
   *  forgetUnreadable). */
  private revalidateInSubs(): void {
    for (const [peerId, subs] of [...this.inSubs]) {
      const grants = this.grantsFor(peerId);
      const key = grantsKey(grants);
      const kept = subs.filter((s) => this.subCovered(grants, s.sub));
      if (kept.length) this.inSubs.set(peerId, kept);
      else this.inSubs.delete(peerId);
      for (const s of kept) {
        if (s.grants === key) continue;
        s.grants = key;
        this.sendSnapshot(peerId, s.subId, s.sub);
      }
    }
  }

  private safeTaps(
    col: AnyCollection,
    change: Parameters<AnyCollection['runTaps']>[0]
  ): void {
    try {
      col.runTaps(change);
    } catch (e) {
      console.error('[mesh] tap failed:', e);
    }
  }

  private sendTo(peerId: string, msg: MeshMessage): void {
    this.transmit(peerId, msg);
  }

  private notifyStatus(): void {
    const s = this.status();
    for (const cb of [...this.statusObservers]) cb(s);
  }
}

/** Single addressable cell over a `{ id, value }` collection. Committed writes
 *  go whole-doc (create-or-replace); ephemeral writes overlay the root. */
export class MeshValue<V> {
  constructor(
    private readonly col: Collection<{ id: string; value: V }>,
    readonly id: string
  ) {}

  get(): V | undefined {
    return this.col.get(this.id)?.value;
  }

  set(value: V, opts?: { channel?: string; quiet?: boolean }): WriteHandle {
    return this.col.set(this.id, '', { id: this.id, value }, opts);
  }

  observe(cb: (value: V | undefined) => void): () => void {
    return this.col.observe(this.id, (change) => cb(change.doc?.value));
  }
}

export function createMeshPeer(cfg: MeshPeerConfig): MeshPeer {
  return new MeshPeer(cfg);
}

/** Longest order key before the siblings' keys are spread anew. */
const MAX_ORDER_KEY = 40;

/** Dedup window per origin, and how many origins are tracked. */
const SEEN_WINDOW = 1024;
const SEEN_ORIGINS = 4096;

/** A participant's grants, compared to see whether they changed. */
function grantsKey(grants: Grant[]): string {
  return JSON.stringify(grants);
}

function done(o: WriteOutcome): WriteHandle {
  return { ack: Promise.resolve(o) };
}

/** Classify a committed write by its before/after committed values. */
/** An undo-log entry with what replaying it needs: a document write and its
 *  collection, or a step. */
interface Resolved {
  e?: UndoEntry;
  col?: AnyCollection;
  step?: UndoStep;
}

const resolveEntry =
  (collections: Map<string, AnyCollection>) =>
  (e: UndoEntry | UndoStep): Resolved =>
    'undo' in e && typeof e.undo === 'function'
      ? { step: e }
      : { e: e as UndoEntry, col: collections.get((e as UndoEntry).rtype) };

function makeUndoEntry(
  rtype: string,
  id: string,
  prev: { doc: unknown; spot?: Spot },
  next: { doc: unknown; spot?: Spot }
): UndoEntry {
  const before = prev.doc;
  const after = next.doc;
  const op: UndoOp =
    before === undefined
      ? 'created'
      : after === undefined
        ? 'removed'
        : 'modified';
  return { rtype, id, op, before, after, from: prev.spot, to: next.spot };
}


function errMsg(e: unknown): string {
  if (e instanceof LazyRefusal) {
    // The reason is the contract; the detail says what to declare or fix.
    console.warn(`[mesh] write refused: ${e.message}`);
    return e.reason;
  }
  return e instanceof Error ? e.message : String(e);
}

/** The write that gives `path` the value it has in `doc`. */
function fieldAt(doc: unknown, path: string): FieldWrite[] {
  const value = getPath(doc, path);
  return [value === undefined ? { path, gone: true } : { path, value }];
}

/** Are the stamps in `msg` numbers a clock can count on from? */
function soundStamps(msg: MeshMessage): boolean {
  const ok = (v: HLC | undefined): boolean =>
    v === undefined ||
    (!!v &&
      Number.isSafeInteger(v.t) &&
      Number.isSafeInteger(v.c) &&
      v.t >= 0 &&
      v.c >= 0 &&
      v.t <= MAX_STAMP &&
      v.c <= MAX_STAMP &&
      typeof v.n === 'string');
  const all = (vs: Record<string, HLC> | undefined): boolean =>
    !vs || Object.values(vs).every(ok);
  const layers = (ws: unknown): boolean =>
    isFieldWrites(ws) && ws.every((w: LayerWrite) => ok(w.v));
  const op = (o: OpEnvelope): boolean =>
    ok(o.v) && ok(o.at?.v) && (o.op !== 'layer' || layers(o.data));
  switch (msg.t) {
    case 'op':
      return op(msg);
    case 'tx':
      return (
        Array.isArray(msg.ops) && msg.ops.every(op)
      );
    case 'ack':
      return (
        ok(msg.v) && all(msg.paths) && (!msg.at || (isPlace(msg.at) && ok(msg.at.v)))
      );
    case 'sub_ok':
      return (
        ok(msg.watermark) &&
        msg.docs.every((d) => ok(d.v) && all(d.paths) && ok(d.at?.v)) &&
        msg.tombstones.every((t) => ok(t.v)) &&
        msg.docs.every((d) => Object.values(d.layers ?? {}).every(layers))
      );
    case 'mail':
      return msg.body?.k !== 'send' || ok(msg.body.v);
    default:
      return true;
  }
}
/** Leaves room to count: beyond 2^53 a step up is no longer a new number. */
const MAX_STAMP = 2 ** 52;
/** A refused write stamped further ahead than this (ms) doesn't set our clock. */
const FAR_AHEAD = 10 * 60_000;

/** Does it write to fields of a document, not the whole of it? */
function isFieldWrite({ write }: Pick<Waiting, 'write'>): boolean {
  return write.op === 'patch' || write.op === 'fields';
}

/** The newest stamp among `writes`, which all have one. */
function newest(writes: readonly LayerWrite[]): HLC {
  return writes
    .map((w) => w.v!)
    .reduce((a, b) => (compareHLC(a, b) > 0 ? a : b));
}

function isFieldOp(env: OpEnvelope): boolean {
  return (
    env.op === 'patch' || env.op === 'fields' || (env.op === 'upsert' && !!env.path)
  );
}

/** `docs` with each one after the one it sits under. */
function parentsFirst(docs: readonly SnapshotDoc[]): SnapshotDoc[] {
  const byId = new Map(docs.map((d) => [d.id, d]));
  const out = new Set<SnapshotDoc>();
  for (const d of docs) {
    const up: SnapshotDoc[] = [];
    let cur: SnapshotDoc | undefined = d;
    while (cur && !out.has(cur) && !up.includes(cur)) {
      up.push(cur);
      cur = byId.get(cur.at?.parent?.id ?? '');
    }
    for (const u of up.reverse()) out.add(u);
  }
  return [...out];
}

/** Did `peer` send its own write, or one of its participants'? */
function cameFrom(peer: string, env: OpEnvelope): boolean {
  return peer === env.origin || peer === participantServer(env.origin);
}

/** What waited, and comes too late. */
const CLOSED: WriteOutcome = { status: 'rejected', reason: 'closed' };

function besideKey(parentId: string, id: string, where: Position): string {
  return JSON.stringify([parentId, id, where]);
}

function isStamp(v: unknown): v is HLC {
  const s = v as HLC | null | undefined;
  return (
    typeof s?.t === 'number' && typeof s.c === 'number' && typeof s.n === 'string'
  );
}

/** Which removal of `id`: `v` is its stamp (off the wire, for a restore). */
function removalKey(id: string, v: unknown): string {
  const s = v as HLC | undefined;
  return JSON.stringify([id, s?.t, s?.c, s?.n]);
}

/** Is `x` (off the wire) the data of a `fields` op? */
function isFieldWrites(x: unknown): x is FieldWrite[] {
  return Array.isArray(x) && x.every((w) => w && typeof w.path === 'string');
}

function isUnsave(x: unknown): x is UnsaveRequest {
  const r = x as UnsaveRequest | null | undefined;
  return (
    !!r &&
    typeof r.base === 'string' &&
    typeof r.by === 'string' &&
    isFieldWrites(r.writes)
  );
}

/** Is `x` (off the wire) a well-formed place? */
function isPlace(x: unknown): x is Place {
  const p = x as Place | null | undefined;
  return (
    !!p &&
    typeof p.order === 'string' &&
    (p.order === '' || isOrderKey(p.order)) &&
    (p.parent === null ||
      (typeof p.parent?.rtype === 'string' &&
        typeof p.parent.id === 'string')) &&
    (p.where === undefined || isPosition(p.where))
  );
}

function isPosition(x: unknown): x is Position {
  const p = x as { before?: unknown; after?: unknown } | null;
  return (
    x === 'start' ||
    x === 'end' ||
    (typeof p === 'object' &&
      p !== null &&
      (typeof p.before === 'string') !== (typeof p.after === 'string'))
  );
}

/** Ends the stamp of a place the home gave another order key (settlePlace):
 *  right above the write's own, below any later one. */
const SETTLED = '+';

function isSettled(at: Place | undefined): boolean {
  return !!at?.v?.n.endsWith(SETTLED);
}

function settledStamp(v: HLC): HLC {
  return { ...v, n: v.n + SETTLED };
}

/** What a write puts in place of a whole document, if it does. */
function wholeWrites(
  op: DocOp,
  path: string | undefined,
  data: unknown
): unknown[] {
  if (op === 'fields')
    return (data as FieldWrite[]).flatMap((w) =>
      w.path === '' ? [w.gone ? undefined : w.value] : []
    );
  return (op === 'upsert' || op === 'patch') && !path ? [data] : [];
}

/** Is `x` a JSON object? */
function isObject(x: unknown): x is Record<string, unknown> {
  return typeof x === 'object' && x !== null && !Array.isArray(x);
}
