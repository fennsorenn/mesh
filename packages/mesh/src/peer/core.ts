/**
 * The inside of a peer: its state, and the parts that work on it. MeshPeer
 * (../peer.ts) is its public face.
 */
import { BlobService, MemoryBlobStore, type MeshBlobs } from '../blobs.js';
import { type ChannelProps, ChannelRegistry, MESSAGE_CHANNELS } from '../channels.js';
import { HlcClock } from '../clock.js';
import { Collection, type LocalWrite, type ModelDecl, type ReportedOutcome, type StoreView, type ValidateContext, type WriteHandle, type WriteInfo, type WriteOutcome } from '../collection.js';
import { ContainmentIndex, idInUse, type Place } from '../containment.js';
import { GRANT_MODEL, GRANT_RTYPE, type GrantDoc } from '../grant.js';
import { GrantStore } from '../grants.js';
import { HOME_MODEL, HOME_RTYPE, type HomeDoc } from '../home.js';
import { Lazy } from '../lazy.js';
import { MAILBOX_RTYPE, type Mailboxes, mailboxModel } from '../mailbox.js';
import { compileModels, declarationHash, type ModelClass, modelOf, type ModelRead, sameModel } from '../model.js';
import { deepEqual, deletePath, type FieldWrite, fieldWrites, flattenToLeaves, getPath, hasPath, pathAtOrAbove, setPath } from '../paths.js';
import type { Repair } from '../repair.js';
import { type AppliedChange, type Creator, type DocState, docWrites, type LayerValue, type LayerWrite } from '../replica.js';
import { roundFloats, Shapes } from '../shapes.js';
import { SHARE_MODEL, SHARE_RTYPE, type ShareDoc } from '../share.js';
import { DirectRoutes, SIBLING_DEFAULTS, SiblingPairs } from '../siblings.js';
import { type KeyPair, KeyRing, Signer } from '../signing.js';
import { compareHLC, type Grant, grantAllows, type GrantInput, type HLC, isClientParticipant, type NodeRef, participantServer, type Right, subscriptionMatches } from '../sync.js';
import type { MeshTransport, PeerLink } from '../transport.js';
import { UNIT_IDLE_MS, Units } from '../units.js';
import type { AckMsg, DocOp, GoneMsg, MeshMessage, OpEnvelope, SnapshotDoc, SnapshotScope, SubScope, UnsaveRequest } from '../wire.js';
import { Access } from './access.js';
import { Caches } from './caches.js';
import { PeerClocks } from './clocks.js';
import { Comparing } from './comparing.js';
import { GrantDelivery } from './grants.js';
import { Homes } from './homes.js';
import { CollectionHost } from './host.js';
import { Keys } from './keys.js';
import { Links } from './links.js';
import { Loading } from './loading.js';
import { MailLinks } from './mail.js';
import { Moves } from './moves.js';
import { Ordering } from './order.js';
import { Places } from './places.js';
import { Removals } from './removals.js';
import { Serving } from './serving.js';
import { Shares } from './shares.js';
import { Subscribing } from './subscribing.js';
import type { AnyCollection, ExpiredAck, ForwardedAck, Interest, LivePlaces, MeshPeerConfig, MeshStatus, OpenBatch, OpenSet, OutSub, PendingAck, SetEntry, TombPlace, UndoGroup, Waiting } from './types.js';
import { UndoLog } from './undo.js';
import { UnitLegs } from './unitLegs.js';
import { cameFrom, CLOSED, done, errMsg, FAR_AHEAD, fieldAt, isFieldOp, isFieldWrite, isFieldWrites, isObject, isPlace, isSettled, isUnsave, LATE_ACK_GRACE, makeUndoEntry, newest, NO_UNIT_YET, removalKey, SetRefused, SIBLING_TICK_MS, uuid, wholeWrites } from './util.js';
import { MeshValue } from './value.js';

export class Core {
  readonly id: string;
  readonly clock: HlcClock;
  /** The built-in channels, and those the models list. */
  readonly channels: ChannelRegistry;

  readonly cfg: MeshPeerConfig;
  readonly collections = new Map<string, AnyCollection>();
  /** The declared models by type, from `MeshPeerConfig.models` in either
   *  form. */
  /** Of our declarations: what a peer we talk to must have too. */
  readonly modelsHash: string;
  readonly models: Map<string, ModelDecl<any>>;
  /** Lazy loading state (lazy.ts); inert without a loader or model load. */
  readonly lazyState: Lazy;
  // A participant's home counts as below its server's home: a walk that
  // reaches a participant address goes on at its server (coverage only).
  readonly index = new ContainmentIndex({
    outerParent: (id) =>
      this.sharing.shareByRoot?.get(id) ??
      (this.unitLegs.unitsAbove?.get(id) ?? this.unitLegs.hiddenAbove?.get(id))?.id ??
      (isClientParticipant(id) ? participantServer(id) : undefined),
  });
  readonly grantStore: GrantStore;
  readonly signer: Signer;
  readonly keyRing: KeyRing;
  readonly links = new Map<string, PeerLink>();
  readonly units: Units<Interest>;
  /** Acks we wait for on behalf of the writer we forwarded a write for;
   *  `key` is the written document (`rtype\0id`), a pending write here. */
  readonly forwardedAcks = new Map<string, ForwardedAck>();
  /** Documents (`rtype\0id`) a source told us to forget while a write to them
   *  waited for its answer: forgotten once none does (settleOwed). `gone`:
   *  its home had no such document, until it takes a write to it. */
  readonly owedDrops = new Map<string, 'gone' | 'unserved'>();
  readonly pendingAcks = new Map<string, PendingAck>();
  readonly expiredAcks = new Map<string, ExpiredAck>();
  readonly statusObservers: ((s: MeshStatus) => void)[] = [];
  readonly transports: MeshTransport[];
  readonly repair: Repair;
  /** Documents that came back from a removal here, or had a move without an
   *  ack refused → when. A writer below one may have let go of what it writes
   *  to (see answerUnacked). */
  readonly shaken = new Map<string, number>();
  readonly now: () => number;
  /** Server: pairs of its own tabs that should link (undefined when
   *  `directSiblings` is off). */
  readonly pairs: SiblingPairs | undefined;
  /** Tab: which sibling links carry traffic (see siblings.ts). */
  readonly routes: DirectRoutes;
  readonly siblingTimer: ReturnType<typeof setInterval> | undefined;
  /** Both ends of mailboxes (mailbox.ts), and what passes through here. */
  readonly mail: Mailboxes;
  /** The batch currently open on this peer, if any (see `batch`). */
  currentGroup: UndoGroup | null = null;
  readonly blobService: BlobService;
  /** While a tx scope is open (see `txScope`): the stamped ops to send, per
   *  recipient, in issue order. */
  txOut: Map<string, OpEnvelope[]> | null = null;
  /** What runs once it is closed (see `afterTx`). */
  readonly txThen: (() => void)[] = [];
  /** While a tx is being applied: observer notifications, held until all of
   *  it is in (see `notifyLater`). */
  heldNotes: (() => void)[] | null = null;
  /** The set being written or committed on this peer (see OpenSet). */
  currentSet: OpenSet | null = null;
  /** A tap runs for a write this peer decides. */
  inTap = false;
  /** The sets of the open tx scope: each goes out as a message of its own. */
  txParts: OpenSet[] = [];
  /** Batches whose function has returned a promise that isn't settled. */
  readonly unfinished = new Set<object>();
  readonly outcomeObservers = new Set<
    (outcome: ReportedOutcome, write: WriteInfo) => void
  >();
  /** While an incoming set this peer doesn't decide is applied: the
   *  `afterCommit` callbacks to run once it is in. */
  afterQueue: (() => void)[] | null = null;
  readonly timing: PeerClocks;
  readonly mailing: MailLinks;
  readonly history: UndoLog;
  readonly sharing: Shares;
  readonly linking: Links;
  readonly loading: Loading;
  readonly keyBook: Keys;
  readonly access: Access;
  readonly granting: GrantDelivery;
  readonly homes: Homes;
  readonly ordering: Ordering;
  readonly places: Places;
  readonly removals: Removals;
  readonly moves: Moves;
  readonly unitLegs: UnitLegs;
  readonly serving: Serving;
  readonly subs: Subscribing;
  readonly comparing: Comparing;
  readonly caches: Caches;

  constructor(cfg: MeshPeerConfig) {
    this.cfg = cfg;
    this.id = cfg.identity.peerId;
    this.clock = new HlcClock(this.id, () => this.now());
    this.now = cfg.now ?? (() => Date.now());
    this.timing = new PeerClocks(this);
    this.mailing = new MailLinks(this);
    this.history = new UndoLog(this);
    this.sharing = new Shares(this);
    this.linking = new Links(this);
    this.loading = new Loading(this);
    this.keyBook = new Keys(this);
    this.access = new Access(this);
    this.granting = new GrantDelivery(this);
    this.homes = new Homes(this);
    this.ordering = new Ordering(this);
    this.places = new Places(this);
    this.removals = new Removals(this);
    this.moves = new Moves(this);
    this.unitLegs = new UnitLegs(this);
    this.serving = new Serving(this);
    this.subs = new Subscribing(this);
    this.comparing = new Comparing(this);
    this.caches = new Caches(this);
    this.repair = this.comparing.newRepair();
    this.grantStore = new GrantStore(
      this.id,
      () => {
        this.granting.grantsDue = true;
        this.granting.flushGrants();
      },
      uuid
    );
    this.signer = new Signer(cfg.identity.keys, cfg.signatures);
    this.keyRing = new KeyRing(
      this.id,
      this.signer,
      (peer) => this.keyBook.namedKeys(peer),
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
          this.access.grantorOfWrite(p, rtype, id) || this.access.readable(p, rtype, id),
        keeps: (p, rtype, id) => {
          const home = this.homes.homeKey(rtype, id);
          return home !== undefined && this.access.speaksFor(p, home);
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
        held: (root, ids) => this.loading.lazyHeld(root, ids),
        unloadLocal: (rtype, id) => this.loading.lazyUnloadLocal(rtype, id),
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
          const i = this.subs.newInterest({ unit: ref, ...(as.length ? { as } : {}) });
          i.auto = true;
          this.subs.interests.set(i.id, i);
          this.subs.reconcileInterest(i);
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
        interests: () => this.unitLegs.unitInterests(),
        watched: () => this.unitLegs.watchedDocs(),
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
    this.mail = this.mailing.openMail();
    const displayName = cfg.identity.displayName;
    this.collection(HOME_RTYPE).put(
      {
        id: this.id,
        kind: participantServer(this.id) === this.id ? 'server' : 'client',
        ...(displayName ? { displayName } : {}),
      },
      { v: this.clock.tick(), place: { parent: null, order: '' } }
    );
    if (this.upstream) this.granting.issueHomeGrant();
    const sib = cfg.directSiblings
      ? {
          ...SIBLING_DEFAULTS,
          ...(typeof cfg.directSiblings === 'object' ? cfg.directSiblings : {}),
        }
      : undefined;
    this.pairs =
      sib && !this.upstream
        ? new SiblingPairs(sib, (p) => this.timing.clockRtt(p), this.now)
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
            if (this.pairs?.active()) this.linking.sendRosters();
            if (this.upstream) this.linking.announceLinks();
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
      peerConnected: (peerId, link) => this.linking.onPeerConnected(peerId, link),
      peerDisconnected: (peerId) => this.linking.onPeerDisconnected(peerId),
      message: (peerId, msg) => this.linking.onMessage(peerId, msg),
      binary: (peerId, frame) => {
        if (this.links.has(peerId)) this.linking.onFrame(peerId, frame);
      },
      directory: this.linking.directory,
    });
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
  openCollections(): void {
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
    const host = new CollectionHost(this);
    for (const [rtype, decl] of all)
      this.collections.set(
        rtype,
        new Collection<any>(host, rtype, {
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
          for (const leg of this.subs.unsettledLegs)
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
      const why = this.granting.grantRefusal(doc);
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
      this.granting.batchGrants(() => {
        out = fn();
      });
      return out;
    },
    list: (): Grant[] => this.grantStore.list(),
    observe: (cb: (grants: Grant[]) => void): (() => void) =>
      this.grantStore.observe(cb),
  };

  /** Every document and tombstone this peer holds that `sub` selects. */
  eachHeld(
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

  status(): MeshStatus {
    return {
      peers: [...this.links.keys()].map((id) => ({ id })),
      incompatible: [...this.linking.incompatible.values()],
      pendingAcks: this.pendingAcks.size,
      // The mesh's own interests (tab homes, shares, units that were read)
      // are not listed.
      subscriptions: [...this.subs.interests.values()]
        .filter((i) => i.share === undefined && !i.auto)
        .map((i) => ({
          sub: i.request,
          sources: i.handle.sources(),
        })),
      direct: Object.fromEntries(
        [...this.linking.directLinks].map(([p, peers]) => [p, [...peers]])
      ),
    };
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
  warnUnbatched(rtype: string, w: LocalWrite): void {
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

  reportOutcome(o: WriteOutcome, w: WriteInfo): void {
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

  watch(h: WriteHandle, w: WriteInfo): void {
    // (One that throws late is the caller's.)
    h.ack.then(
      (o) => this.reportOutcome(o, w),
      () => {}
    );
  }

  infoOf(rtype: string, w: LocalWrite): WriteInfo {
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
      ...(this.history.replayMode === 'none' ? {} : { replay: this.history.replayMode }),
    };
  }

  /** PeerCore: a write refused before it is one. */
  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle {
    const h = done({ status: 'rejected', reason });
    if (!w.quiet) this.watch(h, this.infoOf(rtype, w));
    return h;
  }

  // --- sets -------------------------------------------------------------------------

  openPart(batch: OpenBatch, after: (() => void)[] = []): OpenSet {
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
  partFor(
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
      part: this.partOfHome(batch, known ?? this.homes.deciderFor(col)),
      lost,
    };
  }

  /** The home of a document as a set's `decider`; of one just removed, the
   *  home it had. */
  partHome(rtype: string, id: string): string | undefined {
    const home = this.homes.homeOf(rtype, id) ?? this.homes.knownHome(rtype, id);
    return home === this.id ? 'self' : home;
  }

  partOfHome(batch: OpenBatch, home: string): OpenSet {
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
  runSetTaps(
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
  failBatch(batch: OpenBatch, reason: string): void {
    batch.failed ??= reason;
    for (const p of [...batch.parts].reverse()) this.failSet(p, reason);
  }

  /** Why the part this peer decides was refused, if so. */
  ownRefusal(batch: OpenBatch): string | undefined {
    return (
      batch.failed ?? batch.parts.find((p) => p.decider === 'self')?.failed
    );
  }

  /** Run `fn` with a local set open (see `batch`), inside a tx scope and
   *  `MeshPeerConfig.commitSet`: close it — or roll it back — when `fn`
   *  returns, then run its `afterCommit` callbacks. */
  runLocalSet<T>(fn: () => T): T {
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
      this.granting.flushGrants();
      this.sharing.flushShares();
    }
  }

  commitSet(apply: () => void): void {
    if (this.cfg.commitSet) this.cfg.commitSet(apply);
    else apply();
  }

  /** Close every set of the batch that wasn't refused. */
  closeBatch({ parts }: OpenBatch): (() => void)[] {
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
  closeSet(set: OpenSet): (() => void)[] {
    // Where the action left its documents: a later write of the set may have
    // changed who sits beside an earlier one.
    for (const u of set.undos) u.end = this.ordering.spotOf(u.rtype, u.id);
    this.ordering.spreadAfter(set);
    for (const s of set.settles) {
      if (s.undo) this.history.pushUndo(s.undo, s.undoGroup);
      s.resolve(s.outcome);
    }
    set.settles = [];
    return set.after;
  }

  /** Refuse an open set: roll back every write of it applied here (newest
   *  first), drop its pending acks, take what it queued in `txOut` back out,
   *  and settle its local writes `rejected` with `reason`. Later writes of
   *  the set are refused as they come. */
  failSet(set: OpenSet, reason: string): void {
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
        .flatMap((e) => this.removals.unackedBelow(e.id).map((d) => ({ ...d, under: e })));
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
      this.caches.forgetDocs([{ rtype, id }]);
      if (!this.upstream)
        for (const p of had.get(id) ??
          [...this.serving.inSubs.keys()].filter((p) => this.homes.isOwnParticipant(p)))
          this.transmit(p, { t: 'drop', docs: [{ rtype, id }], refused: true });
    }
    for (const p of pending.reverse())
      p.resolve({ status: 'rejected', reason, current: p.col.get(p.id) });
    for (const s of set.settles) s.resolve({ status: 'rejected', reason });
    // Nothing went, so nothing is kept for an undo.
    for (const key of set.kept.splice(0)) this.removals.dropRemoved(key);
    set.entries = [];
    set.settles = [];
    set.after = [];
    this.txTruncate(set.batch.mark, set.envs);
    set.envs.clear();
  }

  /** Take back a write of a refused set, with what it carried along, but not
   *  what another set of the batch wrote to the same documents (`others`). */
  takeOutWrite(p: PendingAck, others: readonly SetEntry[]): void {
    this.revertPending(p);
    this.removals.revertCarried(p.carried ?? []);
    // What those go back to, if they are refused too, has changed.
    for (const o of others) {
      const w = o.opId === undefined ? undefined : this.pendingAcks.get(o.opId);
      if (w)
        Object.assign(o, { pre: w.pre, unplace: w.unplace, preTomb: w.preTomb });
    }
  }

  /** Put a document back as it was before a write of a refused set. */
  restoreEntry(e: SetEntry, exact = false): void {
    if (e.pre.doc !== undefined && this.places.idTaken(e.col, e.id, this.id)) return;
    const preChain = e.col.ancestorChain(e.id);
    const moved = e.pre.place && this.moves.beginMove(e.col.rtype, e.id, e.pre.place);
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
  replaceRestored(
    col: AnyCollection,
    id: string,
    unplace: boolean | undefined,
    preTomb: TombPlace | undefined
  ): void {
    const doc = col.replica.raw(id);
    const place = col.replica.placeOf(id);
    if (doc !== undefined && place) this.places.indexUpsert(col.rtype, id, place);
    else {
      if (unplace && this.index.rtypeOf(id) === col.rtype) this.places.indexRemove(id);
      if (preTomb && col.replica.isTombstoned(id)) {
        if (preTomb.chain) this.homes.tombChains.set(id, preTomb.chain);
        if (preTomb.hadHome) this.homes.tombHomes.set(id, preTomb.home);
      }
    }
    if (col.cfg.mountOf) this.sharing.noteMount(col.rtype, id, doc);
    if (col.rtype === GRANT_RTYPE) this.granting.noteGrant(id);
  }

  /** Where a removed `id` sits now (see TombPlace). */
  tombPlace(id: string): TombPlace | undefined {
    const chain = this.homes.tombChains.get(id);
    const hadHome = this.homes.tombHomes.has(id);
    if (!chain && !hadHome) return undefined;
    return { chain, home: this.homes.tombHomes.get(id), hadHome };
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

  runAfter(fn: () => void): void {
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
  txScope<T>(fn: () => T): T {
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
        this.keyBook.signMine(ops, peer);
      for (const [peer, ops] of msgs)
        if (ops.length > 1) this.transmit(peer, { t: 'tx', ops });
        else for (const op of ops) this.transmit(peer, op);
      for (const fn of this.txThen.splice(0)) fn();
    }
  }

  /** `ops` as the messages they make: one for each set among `parts`. What is in
   *  none goes along with the set of its own home; what belongs to another
   *  home goes apart, since a home that refuses a message takes nothing of it. */
  byPart(ops: OpEnvelope[], parts: readonly OpenSet[]): OpEnvelope[][] {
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
  afterTx(fn: () => void): void {
    if (this.txOut) this.txThen.push(fn);
    else fn();
  }

  /** How much is queued in the open tx scope, per recipient. */
  txMark(): Map<string, number> | null {
    if (!this.txOut) return null;
    return new Map([...this.txOut].map(([peer, ops]) => [peer, ops.length]));
  }

  /** Take back out of the open tx scope the envelopes in `envs` that were
   *  queued after `mark`; what else was queued since stays. */
  txTruncate(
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
  txHold(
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
  postOrder(rootId: string): string[] {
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
    clearInterval(this.keyBook.keyTimer);
    clearInterval(this.beat);
    for (const t of this.transports) t.stop();
    for (const p of this.pendingAcks.values()) clearTimeout(p.timer);
    this.pendingAcks.clear();
    for (const e of this.expiredAcks.values()) clearTimeout(e.timer);
    this.expiredAcks.clear();
    this.mail.close();
    for (const peerId of [...this.timing.clocks.keys()]) this.timing.stopClockSync(peerId);
    this.blobService.close();
  }

  // --- PeerCore (collection-facing) -------------------------------------------------

  connected(peerId: string): boolean {
    return this.links.has(peerId);
  }

  /** The writes that wait for their home's answer. */
  waiting(): Waiting[] {
    if (!this.pendingAcks.size && !this.forwardedAcks.size) return [];
    return [...this.pendingAcks.values(), ...this.forwardedAcks.values()];
  }

  /** PeerCore: what taps are told beside a change (see AppliedChange). */
  forTaps(c: AppliedChange<any>): Partial<AppliedChange<any>> {
    if (c.op === 'remove')
      return c.dropped || c.tombstoneCleared || c.cached || !c.v
        ? {}
        : { removal: this.removals.removal ?? { id: c.id, v: c.v } };
    if (this.homes.homeKey(c.rtype, c.id) === this.id) return {};
    const share = [...this.index.chain(c.id)].find(
      (id) => this.index.rtypeOf(id) === SHARE_RTYPE
    );
    return { cached: true, ...(share === undefined ? {} : { share }) };
  }

  /** An `unsave` this peer issues (undo of a save). Its home says what
   *  becomes of the document; until then it stays as it is. */
  writeUnsave(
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
    const hop = this.homes.hopToward(decider);
    if (!hop) return reject('authority-offline');
    if (!this.access.grantorOfWrite(decider, col.rtype, w.id)) return reject('denied');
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
  unsave(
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
      this.removals.takeBelow(col, id, v);
      this.localWrite(col, {
        op: 'remove',
        id,
        channel: main,
        undo: false,
        partOf: { v },
      });
      return this.currentSet?.failed;
    }
    if (ends && this.removals.below(id).some((d) => d.col.isSaved(d.id)))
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
  unstored(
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
  noteUnsaved(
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
  awaitAck(
    opId: string,
    p: Omit<PendingAck, 'timer' | 'resolve' | 'replays'>
  ): Promise<WriteOutcome> {
    if (!this.upstream) p.shown ??= this.holders(p.col, p.id);
    return new Promise<WriteOutcome>((resolve) => {
      const timer = setTimeout(
        () => this.expirePending(opId),
        this.cfg.ackTimeoutMs ?? 4000
      );
      const replays = this.history.replaying && {
        group: this.history.replaying.group,
        part: this.currentSet!,
      };
      this.pendingAcks.set(opId, { ...p, replays, timer, resolve });
    });
  }

  /** PeerCore: a stamped change to (rtype, id) was applied here. Each leg
   *  not active yet whose subscription selects it notes it (OutSub.touched). */
  noteTouched(rtype: string, id: string): void {
    if (this.subs.unsettledLegs.size === 0) return;
    const key = `${rtype}\0${id}`;
    for (const leg of this.subs.unsettledLegs)
      if (leg.sub === NO_UNIT_YET || this.selects(leg.sub, rtype, id, true))
        leg.touched.add(key);
  }

  /** The committed document a write would leave behind, or undefined when
   *  there is nothing to compose with: a patch to a document this peer does
   *  not hold yet is parked by the replica, not applied. */
  composeCandidate(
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
  checkWrite(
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
      const why = this.granting.grantRefusal(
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
  get upstream(): string | undefined {
    const server = participantServer(this.id);
    return server === this.id ? undefined : server;
  }

  get inSet(): boolean {
    return this.currentSet !== null;
  }

  closed = false;

  /** Does `sub` select document (rtype, id), as it sits or, with `was`, as it
   *  sat before it was removed? */
  selects(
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
        was ? this.homes.isDescendantOrWas : this.index.isDescendant
      ) &&
      (!sub.bounded || !this.unitLegs.lazyBetween(rtype, id, sub.root!.id))
    );
  }

  /** The committed documents this peer holds, as `validate` sees them
   *  outside a set (see StoreView). */
  store(): StoreView {
    return this.replicaView;
  }

  readonly replicaView: StoreView = {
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

  localWrite<T extends object>(c: Collection<T>, w: LocalWrite): WriteHandle {
    const col = c as unknown as AnyCollection;
    // A commit clears the previews it lands on, here at once. If it is
    // refused, everyone else has to hear that they are over.
    const ends = this.ownPreviews(col, w);
    this.warnUnbatched(col.rtype, w);
    const h = this.write(col, w);
    if (w.op === 'upsert' || w.op === 'move' || w.op === 'restore')
      this.afterTx(() => this.unitLegs.keepWritten(col.rtype, w));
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

  write(col: AnyCollection, w: LocalWrite): WriteHandle {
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
        (id) => (id !== undefined && this.loading.writesWaiting.get(id)) || []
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
        : this.loading.lazyWait(
            col,
            w,
            (w.at ?? w.place)?.parent ??
              this.index.parentRefOf(before ?? after ?? '') ??
              (w.op === 'upsert' && !w.path && !this.index.has(w.id)
                ? this.ordering.defaultParent(col.rtype)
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
  waits(id: string, ack: Promise<WriteOutcome>): WriteHandle {
    const over = ack.then(
      () => {},
      () => {}
    );
    this.loading.writesWaiting.set(id, over);
    void over.then(() => {
      if (this.loading.writesWaiting.get(id) === over) this.loading.writesWaiting.delete(id);
    });
    return { ack };
  }

  /** A stamped local write (see localWrite); a guarded one inside the open
   *  batch, in the set of its home. */
  writeStamped(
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
    if (this.history.replaying?.entry) part.replayed.add(this.history.replaying.entry);
    this.currentSet = part;
    try {
      const h = this.writeInSet(col, ch, w, meta);
      if (lost && part.failed !== undefined) this.failBatch(batch, part.failed);
      return h;
    } finally {
      this.currentSet = outer;
    }
  }

  writeInSet(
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
          : this.ordering.resolvePlace(col, w);
      const why =
        'refused' in at
          ? at.refused
          : this.places.placeRefusal(
              col,
              w.id,
              at,
              w.hydrateV || (at === held && !promotes)
                ? undefined
                : {
                    decides: this.homes.deciderFor(col, w.id) === 'self',
                    removed: this.places.isRemoved,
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
        placed = this.places.placeUnstored(col.rtype, w.id, w.place!);
      // Settled here and now, unless another home decides.
      const { parent, order, where } = w.place!;
      if (where && this.homes.deciderFor(col, w.id) === 'self')
        w.place = { parent, order };
    }
    const unplace = () => {
      if (placed) this.places.indexRemove(w.id);
    };
    // A write that may bring a removed document back clears its recorded
    // place: kept to put back if the write is taken back.
    const preTomb = set ? this.tombPlace(w.id) : undefined;
    const decider = this.homes.deciderFor(col, w.id);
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
      return this.removals.writeRestore(col, w, set!, decider, reject, unplace);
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
      if (!this.homes.hopToward(decider)) return reject('authority-offline');
      // Nobody let us make this write: it would never leave this peer.
      // (Who issues a grant of our server, it decides by what we hold.)
      if (
        !this.access.grantorOfWrite(decider, col.rtype, w.id) &&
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
    const docs = takes ? this.removals.removedDocs(col, w.id) : undefined;
    const removedFrom = takes ? this.ordering.spotOf(col.rtype, w.id) : undefined;
    const removal = takes ? this.clock.tick() : undefined;
    if (takes && decider === 'self') {
      // An unsaved one is no part of the set, which may be refused already:
      // nor is what goes with it.
      const outer = this.currentSet;
      if (!set) this.currentSet = null;
      try {
        this.removals.takeBelow(col, w.id, removal!);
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
        ? this.removals.partStamp(col, w.id, w.partOf.v)
        : (removal ?? this.clock.tick()));
    const carried =
      takes && guarded && decider !== 'self'
        ? this.removals.applyCarried(
            this.removals.below(w.id)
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
      this.history.replayMode === 'none' &&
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
      ? (removedFrom ?? this.ordering.spotOf(col.rtype, w.id))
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
          { doc: col.replica.raw(w.id), spot: this.ordering.spotOf(col.rtype, w.id) }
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
        hop: this.homes.hopToward(decider)!,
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

  // --- incoming ops ----------------------------------------------------------------------

  handleOp(senderId: string, env: OpEnvelope): void {
    if (this.refuseUnknown(senderId, [env])) return;
    const col = this.collections.get(env.rtype)!;
    const ch = this.channels.get(env.ch)!;
    if (this.routes.isSibling(senderId) && !this.linking.siblingOpOk(senderId, env))
      return;
    if (env.origin === this.id) return void this.refuseOwn(senderId, [env]);
    if (!env.v || ch.local || !col.order.has(env.ch)) return;
    if (env.op === 'layer') return this.handleLayer(senderId, env, col);
    // A write that arrives alone is a set of one; one of a stream is
    // applied and passed on, nothing else.
    if (
      ch.transport === 'lossy' &&
      col.replica.has(env.id) &&
      this.linking.isValue(env)
    )
      return this.handleFrame(senderId, env, col);
    return this.applySet(senderId, [env]);
  }

  /** Refuse one incoming committed op: nack its writer with what stands, and
   *  — when we decide it and a forwarder may already hold it — restate that
   *  to everyone. */
  refuseOp(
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
    if (!env.ack && this.homes.deciderFor(col, env.id) === 'self') {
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
  placeAnew(col: AnyCollection, id: string): void {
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
  tellParked(col: AnyCollection, id: string): void {
    if (this.upstream || !col.replica.pathStampsOf(id)) return;
    for (const p of this.holders(col, id)) this.moves.sendWhole(id, p);
  }

  shake(id: string): void {
    if (this.upstream) return;
    const old = this.shakenSince();
    for (const [k, at] of this.shaken) {
      if (at > old) break;
      this.shaken.delete(k);
    }
    this.shaken.delete(id); // re-insert: Map order = age
    this.shaken.set(id, this.now());
  }

  shakenSince(): number {
    return this.now() - (this.cfg.ackTimeoutMs ?? 4000) * 2;
  }

  isShaken(id: string): boolean {
    return (this.shaken.get(id) ?? -Infinity) > this.shakenSince();
  }

  /** A write without an ack arrived from its writer (or the writer's server).
   *  If its document (or one above) was removed and brought back while it was
   *  on its way, the writer has let go of the document, and of this write with
   *  it: it gets the document back as it is here. If there is none, it is told
   *  so. */
  answerUnacked(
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
      this.moves.sendWhole(env.id, peer);
    }
  }

  /** `peer`'s write to `id` was refused. The refusal carries what stands; if
   *  nothing does, or nothing it may read (the same answer for both), it is
   *  to forget the document: what it goes back to may rest on another
   *  refused write, or be gone since. */
  tellIfGone(peer: string, col: AnyCollection, id: string): void {
    if (!col.stores) return;
    if (!col.replica.has(id) || !this.access.readable(peer, col.rtype, id))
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

  handleTx(senderId: string, ops: OpEnvelope[]): void {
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
  refuseOwn(senderId: string, ops: OpEnvelope[]): boolean {
    if (!ops.some((e) => e.origin === this.id && e.ack)) return false;
    this.refuseAll(senderId, ops, 'denied');
    return true;
  }

  refuseAll(senderId: string, ops: OpEnvelope[], reason: string): void {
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
  refuseUnknown(senderId: string, ops: OpEnvelope[]): boolean {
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
  applySet(senderId: string, ops: OpEnvelope[], loaded = false): void {
    if (this.refuseOwn(senderId, ops)) return;
    // Sets this peer decides wait for what they need loaded (lazy.ts); a
    // sender's later sets wait behind them, so its writes keep their order.
    if ((this.lazyState.active || this.cfg.loader?.removed) && !loaded) {
      const queued = this.loading.lazyQueues.get(senderId);
      const waits = ops.flatMap((env) => {
        const col = this.collections.get(env.rtype);
        if (!col || env.origin === this.id) return [];
        const w = this.loading.lazyWait(col, env, env.at?.parent, env.at?.where);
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
          if (this.loading.lazyQueues.get(senderId) === tail)
            this.loading.lazyQueues.delete(senderId);
        });
        this.loading.lazyQueues.set(senderId, tail);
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
      this.granting.flushGrants();
      this.sharing.flushShares();
    }
  }

  /** Check and apply one incoming set (see above). Returns the `afterCommit`
   *  callbacks to run once it is out. */
  applyTx(senderId: string, ops: OpEnvelope[]): (() => void)[] {
    // Where a restore puts its root is the home's to say, not the sender's.
    const kept = (env: OpEnvelope) => {
      const k =
        env.op === 'restore'
          ? this.removals.removedTrees.get(removalKey(env.id, env.data))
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
        if (back) env = { ...env, at: this.ordering.placeAt(env.id, back.spot) };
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
      if (isPlace(env.at) && this.places.placeUnstored(env.rtype, env.id, env.at)) {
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
          : this.places.isRemoved(p);
      },
    };
    // Restated before the provisional places go: a create that a forwarder
    // already applied reaches it as a removal only while it is placed — so
    // the creates after the op that failed are placed too.
    const refuse = (reason: string): (() => void)[] => {
      // Nobody awaits a verdict: news of what was decided elsewhere. What we
      // can't take of it must not cost us the rest.
      if (items.length > 1 && !items.some((it) => it.guarded)) {
        for (const id of provisional) this.places.unplace(id);
        return items.flatMap((it) => this.applyTx(senderId, [it.arrived]));
      }
      for (const it of items) this.unitLegs.missedInUnit(senderId, it.env);
      for (const it of items) place(it);
      for (const it of items) this.refuseOp(senderId, it.col, it.env, reason);
      for (const { col, env } of items) this.layersAgain(col, env.id, senderId);
      for (const id of provisional) this.places.unplace(id);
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
        this.places.yieldId(senderId, it.env.rtype, it.env.id, it.env.at?.parent);
      place(it);
      it.decider = this.homes.deciderFor(it.col, it.env.id);
      // Below something forgotten here: the home of where it goes now.
      const to = it.env.at?.parent;
      const toCol = to && this.collections.get(to.rtype);
      if (
        toCol &&
        it.decider === 'self' &&
        this.homes.homeKey(it.env.rtype, it.env.id) === undefined
      )
        it.decider = this.homes.deciderFor(toCol, to.id);
      if (!it.guarded) continue;
      if (decider === undefined) decider = it.decider;
      else if (decider !== it.decider) return refuse('cross-home');
    }
    const decides = decider === 'self';
    if (decides) {
      const why = this.keyBook.unproven(
        items.filter((it) => it.guarded).map((it) => it.arrived)
      );
      if (why !== undefined) return refuse(why);
    }

    // Another home's documents: from who speaks for it.
    if (items.some((it) => !this.access.maySay(senderId, it.env, it.env.at?.parent)))
      return refuse('denied');

    // Our home changes by signed writes only.
    for (const it of items) {
      if (
        it.guarded ||
        it.decider !== 'self' ||
        !this.keyBook.isSigned(it.arrived) ||
        this.homes.homeKey(it.env.rtype, it.env.id) !== this.id
      )
        continue;
      const why = this.keyBook.unproven([it.arrived]);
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
            !this.access.isSourceFor(senderId, env.rtype, env.id) &&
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
            ? (this.timing.localizeClocks(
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
          this.places.placeRefusal(
            col,
            env.id,
            to,
            it.decider !== 'self'
              ? undefined
              : // From a source, it may sit below something we don't get.
                this.access.isSourceFor(senderId, env.rtype, env.id) ||
                  this.access.isSourceFor(senderId, env.rtype, env.id, to.parent!)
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
          data: this.timing.localizeClocks(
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
        this.granting.mayIssue(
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
      const hop = this.homes.hopToward(decider, senderId);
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
            it.decider === 'self' ? this.ordering.settlePlace(col, it.env) : it.env);
          // Observed op by op, as they apply: a correction's fresh stamp then
          // sits between the op it corrects and the ones after it, as it
          // would had the ops come one by one.
          this.clock.observe(env.v!);
          if (env.at?.v) this.clock.observe(env.at.v);
          if (env.op === 'restore') {
            // Its place is taken by the documents themselves.
            if (it.provisional) this.places.unplace(env.id);
            it.provisional = false;
            const { docs, spot } = kept(env)!;
            // Beside its siblings as the set's earlier ops left them.
            this.removals.bringBack(docs, this.ordering.placeAt(env.id, spot), env.v);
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
              this.removals.takeBelow(col, env.id, env.v!);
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
        if (it.provisional) this.places.unplace(env.id);
        if (env.op === 'remove')
          this.layersBefore(senderId, col, env, it.preRecipients);
        else if (env.op === 'upsert') this.layersAgain(col, env.id, senderId);
        // Written again since: its remover let go of all it knew of it,
        // the place too, which may be newer than that write.
        if (lost && this.holders(col, env.id).includes(senderId))
          this.moves.sendWhole(env.id, senderId);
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
      this.ordering.tellPlace(senderId, col, env);
      this.answerUnacked(senderId, it);
    }
    queue();
    return this.closeBatch(batch);
  }

  /** Apply one op of a set this peer doesn't decide: optimistically, its
   *  ack carried back from the decider, passed on toward it. */
  applyOptimistic(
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
      it.decider === 'self' ? this.ordering.settlePlace(col, it.env) : it.env;
    this.clock.observe(env.v!);
    if (env.at?.v) this.clock.observe(env.at.v);
    this.removals.noteUnder(env);
    this.ordering.noteSettled(env);
    if (env.at && !it.guarded) this.places.yieldMoves(env.id, env.at.parent);
    const hop =
      it.decider === 'self' ? undefined : this.homes.hopToward(it.decider, senderId);
    if (it.guarded && hop) return this.passOn(senderId, it, hop);
    if (hop && it.arrived.sig) this.passAsSent(senderId, col, env, it.arrived);
    if (env.op === 'restore') {
      // Only the home knows what comes back: it sends us the documents.
      if (it.provisional) this.places.unplace(env.id);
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
      if (it.provisional && !col.replica.has(env.id)) this.places.unplace(env.id);
      return this.restate(col, env.id, had, senderId);
    }
    if (
      env.op === 'remove' &&
      !it.guarded &&
      this.homes.homeOf(col.rtype, env.id) === this.id
    )
      this.removals.takeBelow(col, env.id, env.v!);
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
    if (fresh && this.unitLegs.isStray(senderId, env)) {
      if (it.provisional) this.places.unplace(env.id);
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
      if (it.provisional) this.places.unplace(env.id);
      if (env.op === 'remove') this.layersBefore(senderId, col, env, preRecipients);
      if (env.op === 'move') this.unitLegs.movedInUnheld(senderId, env);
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
      this.caches.forgetDocs(this.removals.unackedBelow(env.id), { except: senderId });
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
      for (const d of this.removals.below(env.id)) this.restate(d.col, d.id);
    if (anew && change.op === 'upsert' && it.decider === 'self')
      this.placeAnew(col, env.id);
    if (it.decider === 'self') this.ordering.tellPlace(senderId, col, env);
    // (Below a parent we aren't shown, we can't tell which unit it is in.)
    const up = env.op === 'move' ? env.at?.parent?.rtype : undefined;
    if (
      up !== undefined &&
      this.access.receivedGrants().some((g) => g.rights.read && g.types.includes(up)) &&
      this.unitLegs.isStray(senderId, env)
    )
      this.moves.forgetLeft(env.id, wasUnder);
    this.answerUnacked(senderId, it);
  }

  /** Pass a subscriber's guarded write on toward its home, showing it here
   *  and to our other subscribers meanwhile, as its writer does: until the
   *  answer (passAck). One that can't stand on what is here (its parent is
   *  gone, a loop) is only passed on. */
  passOn(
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
      if (it.provisional) this.places.unplace(env.id);
      this.forwardAck(env.ack!, w);
      return this.deliver(env, new Set([hop]));
    }
    if (env.op === 'remove') {
      w.carried = this.removals.applyCarried(
        this.removals.below(env.id)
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
      if (it.provisional) this.places.unplace(env.id);
      return this.deliver(env, new Set([hop]));
    }
    this.safeTaps(col, change);
    this.relay(col, env, senderId, before, it.decider);
    if (env.op === 'upsert') this.layersAfter(col, env.id);
  }

  /** Its home gets the write `env` as it was signed (`arrived`): what this
   *  peer makes of it (a correction, times on its own clock) is for its other
   *  subscribers. */
  passAsSent(
    senderId: string,
    col: AnyCollection,
    env: OpEnvelope,
    arrived: OpEnvelope
  ): void {
    // (After a sleep, the timer that renews it may not have run yet.)
    if (this.homes.isOwnParticipant(env.origin) && this.keyBook.stateKey(env.origin))
      this.keyBook.sendKeys();
    this.keyBook.asSent.set(env, {
      ...arrived,
      skew: col.cfg.clockFields
        ? this.timing.toLocalTime(senderId, arrived.skew ?? 0)
        : undefined,
    });
  }

  /** Could document `id` sit at `place` in the tree as it is here? */
  standsHere(col: AnyCollection, id: string, place: Place): boolean {
    const p = place.parent;
    return (
      (!p || p.rtype === HOME_RTYPE || this.index.has(p.id)) &&
      this.places.placeRefusal(col, id, place, {
        decides: false,
        removed: this.places.isRemoved,
      }) === undefined
    );
  }

  /** Admission for an incoming op: accepted if the sender is a source of
   *  the data (it granted us read on it), or the ORIGIN holds the right the
   *  op needs on the whole document — delete for a remove, create for an
   *  upsert of a new document, update for any other write. A new document is
   *  placed provisionally before this runs, so create covers children of a
   *  grant's root and below. */
  admitOp(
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
      !this.access.ownsAgainst(senderId, parent) &&
      (this.access.isSourceFor(senderId, env.rtype, env.id) ||
        // Below something that is gone here, no grant covers it: where the
        // source has it counts.
        (!!parent &&
          this.homes.homeOf(env.rtype, env.id) === undefined &&
          this.access.isSourceFor(senderId, env.rtype, env.id, parent)))
    )
      return true;
    // It counts by the rights of who wrote it. A write to our home was signed
    // by them (unproven), unless its channel isn't signed: then it is taken at
    // its word, except what claims to be from one of our own participants and
    // came from elsewhere.
    if (
      senderId !== env.origin &&
      this.homes.isOwnParticipant(env.origin) &&
      !(env.ack
        ? this.homes.deciderFor(col, env.id) === 'self'
        : this.keyBook.isSigned(env) &&
          this.homes.homeKey(env.rtype, env.id) === this.id)
    )
      return false;
    // Grants: only its own participants issue for a home, and by what they hold
    // (applyTx, once what the write leaves is known).
    if (env.rtype === GRANT_RTYPE) {
      const at = exists ? this.homes.homeKey(env.rtype, env.id) : parent?.id;
      if (at !== this.id || participantServer(env.origin) !== this.id)
        return false;
      if (env.op === 'restore' || env.op === 'unsave') return false;
      if (env.op === 'upsert' && !env.path && !exists) return true;
    }
    const grants = this.access.grantsFor(env.origin);
    const can = (need: Right, channel?: string): boolean =>
      this.access.allows(grants, env.rtype, env.id, need, channel);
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
  canCreate(
    who: string,
    rtype: string,
    id: string,
    parentId: string
  ): boolean {
    return this.access.grantsFor(who).some((g) =>
      grantAllows(g, { rtype, id, parentId }, 'create', this.access.descFor(g))
    );
  }

  /** Does the place `env` carries take effect: the document isn't held, or
   *  sits there by an older write? */
  placeWins(col: AnyCollection, env: OpEnvelope): boolean {
    const cur = col.replica.placeOf(env.id)?.v;
    const v = env.at?.v ?? env.v;
    return !!env.at && (!cur || !v || compareHLC(v, cur) > 0);
  }

  /** Does the document sit where another write than `env` put it? */
  placedSince(col: AnyCollection, env: OpEnvelope): boolean {
    const cur = col.replica.placeOf(env.id)?.v;
    const v = env.at?.v ?? env.v;
    return !!cur && !!v && compareHLC(cur, v) !== 0;
  }

  /** The new parent of a write that moves an existing document under
   *  another one: its id. Undefined when the write leaves it where it is.
   *  Compared with where its writer placed it: a shared root sits under its
   *  share document in the index. */
  movedTo(
    col: AnyCollection,
    env: OpEnvelope,
    places?: ReadonlyMap<string, Place>
  ): string | undefined {
    const from = (places?.get(env.id) ?? col.replica.placeOf(env.id))?.parent;
    if (!from || !env.at?.parent || !this.placeWins(col, env)) return undefined;
    return env.at.parent.id === from.id ? undefined : env.at.parent.id;
  }

  /** Is (rtype, id) — held, or a tombstone — inside one of `scopes`? */
  inScopes(
    rtype: string,
    id: string,
    scopes: readonly SnapshotScope[]
  ): boolean {
    let home: string | undefined | null = null;
    for (const sc of scopes) {
      if (sc.root) {
        if (
          (id === sc.root.id ||
            this.homes.isDescendantOrWas(rtype, id, sc.root.id)) &&
          (!sc.bounded || !this.unitLegs.lazyBetween(rtype, id, sc.root.id))
        )
          return true;
        continue;
      }
      if (home === null) home = this.homes.homeKey(rtype, id);
      if (home === undefined) continue;
      if (
        home === sc.home ||
        (isClientParticipant(home) && participantServer(home) === sc.home)
      )
        return true;
    }
    return false;
  }

  // --- acks --------------------------------------------------------------------------------

  handleAck(senderId: string, msg: AckMsg): void {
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
      if (p.write.place) this.moves.forgetLeft(p.id, p.pre.place?.parent);
      if (p.write.op === 'restore' && msg.back) {
        // What we showed that the home did not bring back.
        const back = new Set(msg.back.map((d) => d.id));
        const not = (p.carried ?? []).filter((e) => !back.has(e.id));
        const had = not.map((e) => this.holders(e.col, e.id));
        if (back.has(p.id)) this.removals.revertCarried(not);
        else this.removals.takeBack(p)();
        not.forEach((e, i) => this.restate(e.col, e.id, had[i]));
      }
      if (p.write.op === 'remove')
        for (const e of msg.lost
          ? this.removals.revertCarried(p.carried ?? [])
          : this.removals.showSpared(p.id, p.carried ?? []))
          this.restate(e.col, e.id);
      if (p.write.op === 'remove' && p.stamp)
        this.removedAt(p.col, p.id, p.stamp, this.id);
      if (!msg.lost) this.forgetLoose(p);
      // What this peer writes elsewhere is told once it is in.
      for (const e of [p, ...(p.carried ?? [])]) this.tellStanding(e.col, e.id);
      if (p.undo && !msg.lost) this.history.pushUndo(p.undo, p.undoGroup);
      this.settleOwed(p);
      p.resolve({ status: 'acked' });
      return;
    }
    // The decider's document is on its clock, like any incoming data.
    if (msg.value !== undefined && p.col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.timing.localizeClocks(p.col, undefined, msg.value, senderId),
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
        p.undo.to = this.ordering.spotOf(p.col.rtype, p.id);
        this.history.pushUndo(p.undo, p.undoGroup);
      }
      this.settleOwed(p);
      p.resolve({ status: 'corrected', value: msg.value });
      return;
    }
    // rejected: roll back our optimistic write (recency-gated), then converge
    // on the decider's current value carried in the nack.
    const tell = this.removals.takeBack(p, msg.at);
    this.converge(senderId, p.col, p.id, msg);
    tell();
    this.settleOwed();
    if (p.replays) this.history.replayRefused(p.replays);
    p.resolve({
      status: 'rejected',
      reason: msg.reason ?? 'rejected',
      current: msg.value,
    });
  }

  /** The home answered a write we passed on for `fwd.to`: do here what the
   *  writer will do, tell our other subscribers, and pass the answer on. */
  passAck(from: string, fwd: ForwardedAck, msg: AckMsg): void {
    const { col, id, to } = fwd;
    if (msg.value !== undefined && col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.timing.localizeClocks(col, undefined, msg.value, from),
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
          ? this.removals.revertCarried(fwd.carried ?? [])
          : this.removals.showSpared(id, fwd.carried ?? []))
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
      const tell = this.removals.takeBack(fwd, msg.at, to);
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
      const hides = this.caches.hiddenBy(col, id);
      if (hides) (hides.untold ??= []).push({ to, col, id });
      else this.tellIfGone(to, col, id);
    }
    for (const u of fwd.untold ?? []) this.tellIfGone(u.to, u.col, u.id);
    this.settleOwed(msg.status === 'rejected' ? undefined : fwd);
  }

  /** The home took a write that put `id` below something that has left here
   *  since (moved out of what we subscribe to): so has `id`. */
  forgetLoose({ col, id, write, carried }: Waiting): void {
    // Or a removal: what we heard since of documents below it went with it.
    if (write.op === 'remove') {
      const below = [id, ...(carried ?? []).map((e) => e.id)]
        .filter((d) => !this.index.has(d))
        .flatMap((d) => this.removals.restBelow(d));
      if (below.length) this.caches.forgetDocs(below);
      return;
    }
    if (write.op !== 'upsert' && write.op !== 'move') return;
    if (!col.replica.has(id) || this.homes.homeKey(col.rtype, id) !== undefined) return;
    if (this.subs.coveredNow()(col.rtype, id)) return;
    this.caches.forgetDocs([{ rtype: col.rtype, id }]);
  }

  /** Forget what a source told us to while a write to it still waited.
   *  `taken`: the write its home just took. */
  settleOwed(taken?: Waiting): void {
    this.unitLegs.askMissed();
    if (!this.owedDrops.size) return;
    if (taken && taken.write.op !== 'remove') {
      const key = `${taken.col.rtype}\0${taken.id}`;
      if (this.owedDrops.get(key) === 'gone') this.owedDrops.delete(key);
    }
    const pending = this.caches.pendingKeys();
    const due = [...this.owedDrops.keys()].filter((k) => !pending.has(k));
    for (const k of due) this.owedDrops.delete(k);
    if (due.length)
      this.caches.forgetDocs(
        due.map((k) => {
          const i = k.indexOf('\0');
          return { rtype: k.slice(0, i), id: k.slice(i + 1) };
        })
      );
  }

  expirePending(opId: string): void {
    const p = this.pendingAcks.get(opId);
    if (!p) return;
    this.pendingAcks.delete(opId);
    this.removals.takeBack(p)();
    this.settleOwed();
    if (p.replays) this.history.replayRefused(p.replays);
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
  handleLateAck(senderId: string, msg: AckMsg): void {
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
        value: this.timing.localizeClocks(e.col, undefined, msg.value, senderId),
      };
    this.converge(senderId, e.col, e.id, msg);
    this.restate(e.col, e.id);
  }

  /** Take over the document the decider sent with an ack, and where it sits
   *  (it may have moved after its root was written). */
  converge(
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
  takeState(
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
    if (state.doc !== undefined && this.places.idTaken(col, id, from)) return;
    if (state.place) this.places.yieldMoves(id, state.place.parent);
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
    const moved = now.place && this.moves.beginMove(col.rtype, id, now.place);
    const { restored: _, ...change } = col.replica.restoreState(id, now, meta);
    if (now.doc === undefined && was.doc !== undefined) {
      this.homes.noteRemoved(id, preChain);
      this.places.indexRemove(id, col.rtype);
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
  applyPendingAgain(
    p: Pick<Waiting, 'col' | 'id' | 'stamp' | 'write'>
  ): boolean {
    const { op, path, data, meta, place } = p.write;
    // The home sent the documents.
    if (op === 'restore' || op === 'unsave') return false;
    if (op === 'move') this.places.yieldMoves(p.id, place?.parent);
    const change = p.col.applyOp(op, p.id, path, data, p.stamp, meta, place);
    if (change) this.safeTaps(p.col, change);
    return !!change;
  }

  /** The home took a write of ours differently than we passed it on to our
   *  subscribers (it refused or corrected it, or we gave up waiting): send
   *  them the document as it stands now, to replace theirs (which may carry
   *  the newer stamp of a write taken back). `before`: who had it; they forget
   *  it if they don't get it now. `except`: it gets the answer itself. */
  restate(
    col: AnyCollection,
    id: string,
    before?: string[],
    except?: string
  ): void {
    if (this.upstream || !col.stores) return;
    const now = col.replica.has(id) ? this.holders(col, id) : [];
    const doc = col.replica.raw(id);
    // Hidden by a removal that waits: they had that, and hear how it ends.
    if (!doc && this.caches.hiddenBy(col, id)) return;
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
  tellStanding(col: AnyCollection, id: string): void {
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
  sendState(col: AnyCollection, id: string, peer: string): void {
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
  revertPending(
    p: Waiting,
    at?: Place
  ): void {
    const { col, id } = p;
    let pre = this.removals.takeOut(p, p.stamp);
    if (!pre) return;
    if (p.write.op === 'move' && at) pre = { ...pre, place: at };
    if (pre.doc !== undefined) {
      if (this.places.idTaken(col, id, this.id)) return;
      this.places.yieldMoves(id, pre.place?.parent);
    }
    const preChain = col.ancestorChain(id);
    const moved = pre.place && this.moves.beginMove(col.rtype, id, pre.place);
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
    if (!col.replica.has(id)) this.places.yieldMovesInto(id);
    this.granting.flushGrants();
    this.sharing.flushShares();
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
  isLocal(col: AnyCollection, id: string): boolean {
    const base = col.replica.baseOf(id);
    return base !== undefined && !!this.channels.get(base)?.local;
  }

  /** Writes that open their document on a lossy channel: sent reliably, as
   *  what follows rests on them. */
  readonly firm = new WeakSet<OpEnvelope>();

  /** May `env` get lost on the way? Values only, and not that one is gone. */
  isLossy(env: OpEnvelope): boolean {
    if (this.channels.get(env.ch)?.transport !== 'lossy') return false;
    if (!env.v || this.firm.has(env)) return false;
    if (env.op === 'layer' || env.op === 'fields')
      return !(env.data as FieldWrite[]).some((w) => w.gone);
    return this.linking.isValue(env);
  }

  /** A local write to a layer. */
  writeLayer(col: AnyCollection, w: LocalWrite): WriteHandle {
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
    const decider = this.homes.deciderFor(col, id);
    if (
      !local &&
      decider !== 'self' &&
      !this.access.grantorOfWrite(decider, col.rtype, id, channel)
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
  checkLayer(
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
  putLayer(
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
        this.homes.deciderFor(col, id)
      );
    this.startBeat();
  }

  layerEnv(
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
  readonly layerVia = new WeakMap<OpEnvelope, string>();

  applyLayerEnv(
    col: AnyCollection,
    env: OpEnvelope
  ): AppliedChange<Record<string, unknown>> | null {
    return col.applyLayer(env.id, env.ch, env.data as LayerWrite[], env.v!, {
      origin: env.origin,
      via: this.layerVia.get(env),
    });
  }

  /** A write to a layer arrived. */
  handleLayer(
    senderId: string,
    env: OpEnvelope,
    col: AnyCollection
  ): void {
    if (!isFieldWrites(env.data) || this.isLocal(col, env.id)) return;
    const arrived = env;
    if (!this.keyBook.isProven(senderId, env)) {
      if (cameFrom(senderId, env) && !this.isLossy(env) && col.replica.has(env.id))
        this.answerLayer(senderId, env, col);
      return;
    }
    if (!col.replica.has(env.id)) {
      // Gone, or hidden by a removal that waits for its answer: the values
      // wait with it.
      if (!env.v || !this.admitOp(senderId, env, col, true)) return;
      this.layerVia.set(env, senderId);
      this.removals.noteUnder(env);
      this.applyLayerEnv(col, env);
      // Its home may well have the document.
      const hop = this.homes.hopToward(this.homes.deciderFor(col, env.id), senderId);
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
      writes = this.timing.localizeClocks(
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
      this.homes.deciderFor(col, env.id)
    );
  }

  /** `peer`'s write to a layer was refused, while it shows it: tell it what
   *  stands there. */
  answerLayer(peer: string, env: OpEnvelope, col: AnyCollection): void {
    const stack = col.replica.layersOf(env.id).get(env.ch);
    const writes = (env.data as LayerWrite[]).map(({ path }): LayerWrite => {
      const e = stack?.get(path);
      return e && !e.gone && this.access.readable(peer, col.rtype, env.id, env.ch)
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
  handleFrame(
    senderId: string,
    env: OpEnvelope,
    col: AnyCollection
  ): void {
    if (env.op === 'fields' && !isFieldWrites(env.data)) return;
    if (env.op === 'upsert' && !env.path && !isObject(env.data)) return;
    if (this.isLocal(col, env.id) || !this.keyBook.isProven(senderId, env)) return;
    if (!this.admitOp(senderId, env, col)) return;
    const arrived = env;
    if (col.cfg.clockFields)
      env = {
        ...env,
        data: this.timing.localizeClocks(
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
    this.relay(col, env, senderId, undefined, this.homes.deciderFor(col, env.id));
  }

  // --- previews ---

  /** This peer's own previews that the commit `w` lands on. */
  ownPreviews(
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

  ownValues(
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
  endPreviews(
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
  layersFor(
    peer: string,
    col: AnyCollection,
    id: string,
    wants: (ch: string) => boolean
  ): Record<string, LayerWrite[]> | undefined {
    const out: Record<string, LayerWrite[]> = {};
    for (const [ch, l] of col.replica.layersOf(id)) {
      if (this.channels.get(ch)!.local || !wants(ch)) continue;
      if (!this.access.readable(peer, col.rtype, id, ch)) continue;
      out[ch] = [...l].map(([path, e]) =>
        e.gone ? { path, gone: true, v: e.v } : { path, value: e.value, v: e.v }
      );
    }
    return Object.keys(out).length ? out : undefined;
  }

  /** Send `peer` the layers of a document it is being sent. */
  sendLayers(col: AnyCollection, id: string, peer: string): void {
    const subs = this.serving.inSubs.get(peer) ?? [];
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
  layersAfter(col: AnyCollection, id: string): void {
    if (this.upstream || !col.replica.layersOf(id).size) return;
    for (const peer of this.holders(col, id)) this.sendLayers(col, id, peer);
  }

  /** `peer`'s write to `id` was refused: until it heard, it may have cleared
   *  layers, or let go of them with the document. */
  layersAgain(col: AnyCollection, id: string, peer: string): void {
    if (this.upstream || !col.replica.layersOf(id).size) return;
    if (this.holders(col, id).includes(peer)) this.sendLayers(col, id, peer);
  }

  /** The removal `env` is older than the document, which was created again:
   *  its layers from before go. */
  layersBefore(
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
  removedAt(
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

  removedBefore(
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
  takeLayers(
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
      let writes = this.timing.localizeClocks(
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
      this.relay(col, env, senderId, undefined, this.homes.deciderFor(col, d.id));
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
  outlives(col: AnyCollection, id: string, peer: string): boolean {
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
  creatorThere(col: AnyCollection, id: string): Creator | undefined {
    const r = col.replica;
    const former = r.formerOf(id);
    const base = former?.base ?? r.baseOf(id);
    if (base === undefined || !this.channels.get(base)?.endsWithWriter)
      return undefined;
    return former?.creator ?? r.creatorOf(id);
  }

  /** The link to `peer` dropped. */
  writersGone(peer: string): void {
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
  handleGone(from: string, msg: GoneMsg): void {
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
  dropGone(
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
      const decider = this.homes.deciderFor(this.collections.get(rtype)!, id);
      return decider === 'self' ? undefined : this.homes.hopToward(decider, from);
    };
    for (const l of layers) {
      const col = this.collections.get(l.rtype)!;
      const to = this.recipients(col, l.id, l.ch).filter((p) =>
        this.access.readable(p, l.rtype, l.id, l.ch)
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
      this.caches.forgetDocs(docs, {
        expand: true,
        all: true,
        except: from,
        origin: from,
      });
  }

  /** What a snapshot lacks of what we wrote on channels that nobody answers
   *  for, to send again after it: document → channel → paths; '' is the
   *  document itself. */
  readonly unsent = new Map<
    AnyCollection,
    Map<string, Map<string, Set<string>>>
  >();
  /** What we sent again so, by who it went to. What it lacks still, it doesn't
   *  want: that goes. */
  readonly sentOnce = new Map<string, Set<string>>();

  once(
    col: AnyCollection,
    id: string,
    ch: string,
    path: string,
    v: HLC,
    peer: string
  ): boolean {
    if (v.n === peer || (v.n !== this.id && !this.homes.isOwnParticipant(v.n)))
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
  sendOnce(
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
  layerOnce(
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
  sendAgain(peer: string, onlyUnsent = false): void {
    if (this.routes.isSibling(peer)) return;
    const to = new Set([peer]);
    const ours = (who: string) => who === this.id || this.homes.isOwnParticipant(who);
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
        const decider = this.homes.deciderFor(col, id);
        if (decider === 'self' || this.homes.hopToward(decider) !== peer) continue;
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

  beat: ReturnType<typeof setInterval> | undefined;

  /** Something with a time limit may be held: watch it. */
  startBeat(): void {
    if (this.beat) return;
    if (!this.timed().next().value) return;
    const limits = [...this.channels.all()].flatMap(([, p]) => p.timeoutMs ?? []);
    this.beat = setInterval(() => this.onBeat(), Math.min(...limits) / 6);
    (this.beat as { unref?: () => void }).unref?.();
  }

  /** What is held on channels with a time limit. */
  *timed(): Generator<{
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
  onBeat(): void {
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
            this.fanout(col, env, undefined, this.homes.deciderFor(col, id));
        } else if (over(c.at))
          this.caches.forgetDocs([{ rtype: col.rtype, id }], { expand: true, all: true });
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
  baseFrom(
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
  standing(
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
  forwardAck(opId: string, p: Omit<ForwardedAck, 'timer'>): void {
    const ms = (this.cfg.ackTimeoutMs ?? 4000) * 2;
    const timer = setTimeout(() => {
      // Its writer has given up on it, too. A late answer still counts: it is
      // shown again if the home took it.
      const tell = this.removals.takeBack(w);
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
  issueCanonical(col: AnyCollection, id: string): void {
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
  recipients(
    col: AnyCollection,
    id: string,
    layer?: string
  ): string[] {
    const out: string[] = [];
    if (this.isLocal(col, id)) return out;
    for (const [peerId, subs] of this.serving.inSubs) {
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
  holders(col: AnyCollection, id: string): string[] {
    return this.recipients(col, id).filter((p) =>
      this.access.readable(p, col.rtype, id)
    );
  }

  /** Who gets `env`: `pre` (worked out before it applied) for a removal; for
   *  a move those of `pre` whose interest still covers the document (who
   *  gains or loses it hears otherwise, see serveMoved); else whose interest
   *  covers it now. */
  targetsOf(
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
  fanout(
    col: AnyCollection,
    env: OpEnvelope,
    preRecipients: string[] | undefined,
    decider: string
  ): void {
    const targets = this.targetsOf(col, env, preRecipients);
    const hop = this.homes.hopToward(decider);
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
  readonly towardDecider = new WeakMap<OpEnvelope, string>();

  /** Forward a remote env onward: to our other subscribers and, for a
   *  stamped write, on toward whoever decides it (`decider`, worked out
   *  before the write applied; undefined: not passed on). */
  relay(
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
      const hop = this.homes.hopToward(decider, senderId);
      // Its writer didn't sign it for us to pass on: its home takes it from
      // the writer only (and says so, if it was asked).
      const signed =
        env.origin === this.id ||
        !!env.ack ||
        !this.keyBook.isSigned(env) ||
        !!this.keyBook.asSent.get(env)?.sig;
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
        if (this.linking.directLinks.get(t)?.has(env.origin)) targets.delete(t);
    if (this.linking.isDirect(env))
      for (const t of targets) this.linking.noteRelay(env.origin, t);
    this.deliver(env, targets);
  }

  deliver(env: OpEnvelope, targets: Set<string>): void {
    const lossy = this.isLossy(env);
    // Before it goes to anyone: what was sent is not to change (encode).
    if (!(this.txOut && env.v)) for (const t of targets) this.keyBook.signMine([env], t);
    for (const t of targets) {
      if (t === this.id) continue;
      if (this.linking.isDirect(env)) this.linking.noteSiblingTraffic(t);
      // Inside a tx scope, stamped ops wait to go out together.
      if (this.txOut && env.v) {
        const list = this.txOut.get(t);
        if (list) list.push(env);
        else this.txOut.set(t, [env]);
      } else this.transmit(t, env, lossy);
    }
  }
  readonly forReaders = new WeakMap<OpEnvelope, OpEnvelope>();

  /** What we send again for one of our participants (sendAgain): put together
   *  from several of its writes, so we sign it. */
  readonly again = new WeakSet<OpEnvelope>();

  // --- egress ---------------------------------------------------------------------------------
  //
  // THE choke point: every message this peer sends goes through `transmit`,
  // which filters it through the recipient's grants. Per document: a
  // recipient gets a document whole or not at all.

  /** The shapes of what is sent and received. */
  readonly shapes: Shapes;

  transmit(peerId: string, msg: MeshMessage, lossy = false): void {
    const link = this.links.get(peerId);
    if (!link) return;
    const out = this.egress(peerId, msg);
    if (!out) return;
    if (!lossy) this.blobService.noteEgress(peerId, out);
    this.unitLegs.tellParents(peerId, out);
    const framed = link.sendFrame && this.shapes.encode(peerId, out);
    if (framed) {
      if (framed.shape) link.send(framed.shape);
      link.sendFrame!(framed.frame, lossy);
    } else if (lossy && link.sendLossy) link.sendLossy(out);
    else link.send(out);
  }

  /** What `peerId` may receive of `msg`, or null for nothing. */
  egress(peerId: string, msg: MeshMessage): MeshMessage | null {
    if (this.routes.isSibling(peerId)) {
      const m = this.linking.directOnly(msg);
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
          return this.keyBook.asSent.get(msg) ?? msg;
        // Only the decider is asked for a verdict, and checks who asks.
        if (msg.ack || msg.sig) msg = this.keyBook.unsigned(msg);
        {
          const layer = msg.op === 'layer' ? msg.ch : undefined;
          return this.access.grantorOfWrite(peerId, msg.rtype, msg.id, layer) ||
            this.access.readable(peerId, msg.rtype, msg.id, layer)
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
          this.access.readable(peerId, d.rtype, d.id)
        );
        const tombstones = msg.tombstones.filter((t) =>
          this.access.readable(peerId, t.rtype, t.id)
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
                this.access.readable(peerId, d.rtype, d.id) &&
                (!this.serving.inSubs.has(peerId) ||
                  !col.replica.has(d.id) ||
                  this.holders(col, d.id).includes(peerId))
              );
            }),
          };
        if (msg.value === undefined) return msg;
        // A rejected writer must not learn a value it cannot read.
        return msg.rtype !== undefined &&
          msg.id !== undefined &&
          this.access.readable(peerId, msg.rtype, msg.id)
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
  channelOk(sub: SubScope, channel: string): boolean {
    const selected = sub.channels;
    return !selected?.length || selected.includes(channel);
  }

  // --- helpers ----------------------------------------------------------------------------------

  /** Op envelope for relaying one snapshot-applied doc/tombstone onward. */
  snapshotEnv(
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

  envelope(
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

  // --- addressed delivery ------------------------------------------------
  //
  // The routing seam: `nextHop` is where a destination participant becomes a
  // link. Today that is the participant itself, else its server, else our
  // upstream server; direct links (principle 8) slot in here without changing callers.

  nextHop(to: string, exclude?: string): string | undefined {
    for (const c of [to, participantServer(to), this.upstream])
      if (c && c !== exclude && c !== this.id && this.links.has(c)) {
        // A sibling's link only while it beats the relay (siblings.ts).
        if (c === to && this.routes.isSibling(to) && !this.routes.prefers(to))
          continue;
        return c;
      }
    return undefined;
  }

  safeTaps(
    col: AnyCollection,
    change: Parameters<AnyCollection['runTaps']>[0]
  ): void {
    try {
      col.runTaps(change);
    } catch (e) {
      console.error('[mesh] tap failed:', e);
    }
  }

  sendTo(peerId: string, msg: MeshMessage): void {
    this.transmit(peerId, msg);
  }

  notifyStatus(): void {
    const s = this.status();
    for (const cb of [...this.statusObservers]) cb(s);
  }
}
