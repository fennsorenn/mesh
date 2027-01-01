/**
 * The inside of a peer: its state, and the parts that work on it. MeshPeer
 * (../peer.ts) is its public face.
 */
import { BlobService, MemoryBlobStore, type MeshBlobs } from '../blobs.js';
import { ChannelRegistry, MESSAGE_CHANNELS } from '../channels.js';
import { HlcClock } from '../clock.js';
import { Collection, type ModelDecl, type StoreView } from '../collection.js';
import { ContainmentIndex } from '../containment.js';
import { GRANT_MODEL, GRANT_RTYPE, type GrantDoc } from '../grant.js';
import { GrantStore } from '../grants.js';
import { HOME_MODEL, HOME_RTYPE, type HomeDoc } from '../home.js';
import { Lazy } from '../lazy.js';
import { MAILBOX_RTYPE, type Mailboxes, mailboxModel } from '../mailbox.js';
import { compileModels, declarationHash, type ModelClass, modelOf, type ModelRead, sameModel } from '../model.js';
import { deepEqual } from '../paths.js';
import type { Repair } from '../repair.js';
import { Shapes } from '../shapes.js';
import { SHARE_MODEL, SHARE_RTYPE, type ShareDoc } from '../share.js';
import { DirectRoutes, SIBLING_DEFAULTS, SiblingPairs } from '../siblings.js';
import { type KeyPair, KeyRing, Signer } from '../signing.js';
import { type Grant, type GrantInput, isClientParticipant, participantServer, subscriptionMatches } from '../sync.js';
import type { MeshTransport, PeerLink } from '../transport.js';
import { UNIT_IDLE_MS, Units } from '../units.js';
import type { SnapshotScope, SubScope } from '../wire.js';
import { Access } from './access.js';
import { Acks } from './acks.js';
import { Caches } from './caches.js';
import { PeerClocks } from './clocks.js';
import { Comparing } from './comparing.js';
import { Endings } from './endings.js';
import { GrantDelivery } from './grants.js';
import { Homes } from './homes.js';
import { CollectionHost } from './host.js';
import { Incoming } from './incoming.js';
import { Keys } from './keys.js';
import { Layering } from './layers.js';
import { Links } from './links.js';
import { Loading } from './loading.js';
import { MailLinks } from './mail.js';
import { Moves } from './moves.js';
import { Ordering } from './order.js';
import { Places } from './places.js';
import { Removals } from './removals.js';
import { Routing } from './routing.js';
import { Serving } from './serving.js';
import { WriteSets } from './sets.js';
import { Shares } from './shares.js';
import { Subscribing } from './subscribing.js';
import type { AnyCollection, Interest, MeshPeerConfig, MeshStatus } from './types.js';
import { UndoLog } from './undo.js';
import { UnitLegs } from './unitLegs.js';
import { NO_UNIT_YET, SIBLING_TICK_MS, uuid } from './util.js';
import { MeshValue } from './value.js';
import { Writes } from './writes.js';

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
  readonly statusObservers: ((s: MeshStatus) => void)[] = [];
  readonly transports: MeshTransport[];
  readonly repair: Repair;
  readonly now: () => number;
  /** Server: pairs of its own tabs that should link (undefined when
   *  `directSiblings` is off). */
  readonly pairs: SiblingPairs | undefined;
  /** Tab: which sibling links carry traffic (see siblings.ts). */
  readonly routes: DirectRoutes;
  readonly siblingTimer: ReturnType<typeof setInterval> | undefined;
  /** Both ends of mailboxes (mailbox.ts), and what passes through here. */
  readonly mail: Mailboxes;
  readonly blobService: BlobService;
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
  readonly acks: Acks;
  readonly layering: Layering;
  readonly endings: Endings;
  readonly routing: Routing;
  readonly sets: WriteSets;
  readonly writes: Writes;
  readonly incoming: Incoming;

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
    this.acks = new Acks(this);
    this.layering = new Layering(this);
    this.endings = new Endings(this);
    this.routing = new Routing(this);
    this.sets = new WriteSets(this);
    this.writes = new Writes(this);
    this.incoming = new Incoming(this);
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
        send: (p, m) => this.routing.transmit(p, m),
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
        deciding: () => this.sets.currentSet !== null,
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
      pendingAcks: this.acks.pendingAcks.size,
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
    clearInterval(this.endings.beat);
    for (const t of this.transports) t.stop();
    for (const p of this.acks.pendingAcks.values()) clearTimeout(p.timer);
    this.acks.pendingAcks.clear();
    for (const e of this.acks.expiredAcks.values()) clearTimeout(e.timer);
    this.acks.expiredAcks.clear();
    this.mail.close();
    for (const peerId of [...this.timing.clocks.keys()]) this.timing.stopClockSync(peerId);
    this.blobService.close();
  }

  // --- PeerCore (collection-facing) -------------------------------------------------

  connected(peerId: string): boolean {
    return this.links.has(peerId);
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

  // --- egress ---------------------------------------------------------------------------------
  //
  // THE choke point: every message this peer sends goes through `transmit`,
  // which filters it through the recipient's grants. Per document: a
  // recipient gets a document whole or not at all.

  /** The shapes of what is sent and received. */
  readonly shapes: Shapes;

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

  notifyStatus(): void {
    const s = this.status();
    for (const cb of [...this.statusObservers]) cb(s);
  }
}
