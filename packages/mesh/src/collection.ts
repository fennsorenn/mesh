/**
 * Collection — the typed, symmetric data API over one rtype's replica.
 *
 * Public surface: id + tree reads, channel-tagged writes (create / update /
 * set / remove), hydration puts, and observation. All wire concerns (routing,
 * acks, grants) live in the peer; the collection owns the replica, validation,
 * and observer notification.
 *
 * Documents must carry a string `id` field — it is the replica key.
 */
import type { HLC } from './sync.js';
import {
  revKey,
  type HistoryConfig,
  type HistoryListOptions,
  type Revision,
} from './history.js';
import type { HlcClock } from './clock.js';
import type { ChannelRegistry } from './channels.js';
import { Replica, type AppliedChange, type ApplyMeta, type DocState } from './replica.js';
import type { DocOp } from './wire.js';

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

/** What a validator knows about the write it is checking. */
export interface ValidateContext<T> {
  /** The participant the write originated on (this peer's own id for local
   *  writes). */
  origin: string;
  /** The committed document before this write, if this peer held one. */
  prev: T | undefined;
}

/** What every peer knows about a document type: declared once, shared by all
 *  peers that open the collection (see {@link MeshPeerConfig.models}). */
export interface ModelDecl<T extends object = Record<string, unknown>> {
  /** Containment feed for tree reads + descendant-scoped grants. */
  parent?: (doc: T) => { rtype: string; id: string } | null;
  /** Checks — and may correct — the document a committed write would leave
   *  behind. It always receives the whole composed document, whatever shape
   *  the write had (create, whole document, or one path), on every peer: for
   *  local writes, incoming ops and snapshots alike. Throw to reject. Returning
   *  a different document is a correction; on the collection's authority it is
   *  issued to the author and every subscriber as the canonical value.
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
}

export interface CollectionConfig<T extends object> extends ModelDecl<T> {
  /** Who decides (acks) writes to this collection, when it isn't what the
   *  mesh derives: a participant's own server, or whoever granted this peer
   *  a write on the document, or this peer. */
  authority?: 'self' | string;
  /** Record a revision per committed change on THIS peer (normally the one
   *  that persists the collection). Committed-channel collections only. See
   *  `HistoryConfig` and dev-notes/plans/versioning.md. */
  history?: HistoryConfig<T>;
}

/** `collection.history` — present when the collection records history. */
export interface CollectionHistory<T> {
  /** Revisions of `id`, newest first. */
  list(id: string, opts?: HistoryListOptions): Promise<Revision<T>[]>;
  get(id: string, rev: string): Promise<Revision<T> | undefined>;
  /** Write revision `rev` back as an ordinary committed write (the whole
   *  document, or a remove for a remove revision): validated, acked,
   *  persisted, fanned out, undoable — and recorded as a new revision.
   *  Rejects when the revision does not exist. */
  restore(id: string, rev: string, opts?: WriteOpts): Promise<WriteHandle>;
}

export type Selector = string | { subtree: string } | '**';

/** Local write descriptor handed to the peer for orchestration. */
export interface LocalWrite {
  op: DocOp;
  id: string;
  /** single-path patch target; undefined = merge-patch / whole-doc. */
  path?: string;
  data?: unknown;
  channel: string;
  /** false = do not log an undo entry for this write (see WriteOpts.undo). */
  undo?: boolean;
  /** hydration: apply with this restored stamp; never acked; taps skip it. */
  hydrateV?: HLC;
  /** addressed delivery (see WriteOpts.to). */
  to?: string;
  /** request id (set by the peer for Collection.request). */
  mid?: string;
  /** reply to request `re` (Collection.reply). */
  re?: string;
  /** bulk: prefer a truly direct link (see Collection.request). */
  prefer?: 'direct';
}

/** The slice of the peer a collection needs (implemented by MeshPeer). */
export interface PeerCore {
  readonly id: string;
  readonly clock: HlcClock;
  readonly channels: ChannelRegistry;
  localWrite<T extends object>(col: Collection<T>, w: LocalWrite): WriteHandle;
  removeTree(rootId: string): WriteHandle[];
  request<T extends object>(
    col: Collection<T>,
    w: LocalWrite,
    timeoutMs: number
  ): Promise<RequestOutcome>;
  connected(peerId: string): boolean;
  authorityFor(col: Collection<any>, id?: string): string;
  childrenIds(id: string, rtype: string): string[];
  subtreeIds(rootId: string): string[];
  parentIdOf(id: string): string | null;
  isDescendant(childId: string, ancestorId: string): boolean;
  /** `v`, raised to the mount stamp when this doc sits in a mounted scope. */
  effectiveStamp(id: string, v: HLC, parentHint?: string | null): HLC;
  indexUpsert(rtype: string, id: string, parentId: string | null): void;
  indexRemove(id: string): void;
  /** A document was removed; `chain` is its id + ancestors as they were, so a
   *  tombstone can still be scope-checked once its containment entry is gone. */
  noteRemoved(id: string, chain: string[]): void;
}

interface Observer<T> {
  sel: Selector;
  cb: (change: AppliedChange<T>) => void;
}

export class Collection<T extends object> {
  /** @internal */
  readonly replica = new Replica<T>();
  /** @internal */
  readonly retainedChannel: string | undefined;
  /** @internal */
  readonly allowedChannels: readonly string[];
  private readonly observers: Observer<T>[] = [];
  private readonly taps: ((change: AppliedChange<T>) => void)[] = [];

  /** Revision history, when configured (`CollectionConfig.history`). */
  readonly history: CollectionHistory<T> | undefined;

  constructor(
    private readonly peer: PeerCore,
    readonly rtype: string,
    readonly cfg: CollectionConfig<T>
  ) {
    this.allowedChannels = cfg.channels ?? ['committed', 'preview'];
    this.retainedChannel = peer.channels.retainedOf(this.allowedChannels);
    if (cfg.history) {
      const ch = this.retainedChannel
        ? peer.channels.get(this.retainedChannel)
        : undefined;
      if (ch?.ack !== 'authority')
        throw new Error(
          `${rtype}: history needs a committed (retained, authority-acked) channel`
        );
      this.history = this.historyApi(cfg.history);
    }
  }

  // --- reads -----------------------------------------------------------------

  get(id: string): T | undefined {
    return this.replica.get(id);
  }

  all(): T[] {
    return this.replica.ids().map((id) => this.replica.get(id) as T);
  }

  children(id: string): T[] {
    return this.peer
      .childrenIds(id, this.rtype)
      .map((cid) => this.replica.get(cid))
      .filter((d): d is T => d !== undefined);
  }

  /** Docs of THIS collection within the (cross-type) subtree under `rootId`,
   *  including the root itself when it belongs to this collection. */
  subtree(rootId: string): T[] {
    return this.peer
      .subtreeIds(rootId)
      .map((sid) => this.replica.get(sid))
      .filter((d): d is T => d !== undefined);
  }

  // --- writes ----------------------------------------------------------------

  create(doc: T, opts?: WriteOpts): WriteHandle {
    return this.peer.localWrite(this, {
      op: 'upsert',
      id: this.idOf(doc),
      data: doc,
      channel: this.writeChannel(opts),
      undo: opts?.undo,
      to: opts?.to,
    });
  }

  /** Merge-patch: leaves of `partial` are applied under one stamp. */
  update(id: string, partial: object, opts?: WriteOpts): WriteHandle {
    return this.peer.localWrite(this, {
      op: 'patch',
      id,
      data: partial,
      channel: this.writeChannel(opts),
      undo: opts?.undo,
      to: opts?.to,
    });
  }

  /** Dotted-path write. `path === ''` replaces the whole doc. */
  set(id: string, path: string, value: unknown, opts?: WriteOpts): WriteHandle {
    return this.peer.localWrite(this, {
      op: path === '' ? 'upsert' : 'patch',
      id,
      path: path === '' ? undefined : path,
      data: value,
      channel: this.writeChannel(opts),
      undo: opts?.undo,
      to: opts?.to,
    });
  }

  /** Remove `id` and everything under it in the cross-type containment tree
   *  (child docs and the documents hanging off them), children first, as one
   *  undo action. See {@link MeshPeer.removeTree}. */
  removeTree(id: string): WriteHandle[] {
    return this.peer.removeTree(id);
  }

  /** Send `data` to one participant on an unstamped channel (default
   *  `control`) and await its answer. The receiver sees the op with
   *  `change.request` set and answers with {@link reply}. `prefer: 'direct'`
   *  marks bulk traffic (request and reply): it takes any direct link that
   *  isn't relayed through TURN, even one slower than the server relay. */
  request(
    id: string,
    data: unknown,
    opts: {
      to: string;
      channel?: string;
      timeoutMs?: number;
      prefer?: 'direct';
    }
  ): Promise<RequestOutcome> {
    const channel = opts.channel ?? 'control';
    this.requireUnstamped(channel, 'request');
    return this.peer.request(
      this,
      { op: 'upsert', id, data, channel, to: opts.to, prefer: opts.prefer },
      opts.timeoutMs ?? 5000
    );
  }

  /** Answer a request (a change carrying `request`) with `data`. */
  reply(change: AppliedChange<T>, data: unknown): void {
    if (!change.request)
      throw new Error(`${this.rtype}: change is not a request`);
    this.peer.localWrite(this, {
      op: 'upsert',
      id: change.id,
      data,
      channel: change.channel,
      to: change.request.from,
      re: change.request.mid,
      prefer: change.request.prefer,
    });
  }

  remove(id: string, opts?: WriteOpts): WriteHandle {
    return this.peer.localWrite(this, {
      op: 'remove',
      id,
      channel: this.writeChannel(opts),
      undo: opts?.undo,
      to: opts?.to,
    });
  }

  /** Hydrate one doc with its restored stamp (durable peers, boot). */
  put(doc: T, opts: { v: HLC }): void {
    this.peer.localWrite(this, {
      op: 'upsert',
      id: this.idOf(doc),
      data: doc,
      channel: this.requireRetained('put'),
      hydrateV: opts.v,
    });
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

  /** Forget a deletion marker (LOCAL only — nothing fans out). The epoch-reset
   *  counterpart of putTombstone: a deletion that must no longer compete in
   *  LWW (e.g. the receiver's pre-re-mount deletions of a collab scene) is
   *  dropped so subsequent puts/snapshots apply. Returns whether one existed. */
  clearTombstone(id: string): boolean {
    return this.replica.clearTombstone(id);
  }

  /** @internal Roll `id` back to a captured state (a refused or timed-out
   *  optimistic write) — replica AND containment index, so a reverted reparent
   *  doesn't leave the document filed under the parent it never got — and
   *  tell observers. */
  restore(id: string, state: DocState<T>, meta: ApplyMeta): AppliedChange<T> {
    const restored = this.replica.restoreState(id, state, meta);
    const doc = this.replica.raw(id);
    if (doc === undefined) this.peer.indexRemove(id);
    else this.peer.indexUpsert(this.rtype, id, this.cfg.parent?.(doc)?.id ?? null);
    this.notify(restored);
    return restored;
  }

  /** @internal This peer may no longer read `id`: drop it from the replica and
   *  the index (no tombstone) and tell observers, as a `remove` marked
   *  `retracted`. Not a deletion: nothing is persisted or fanned out. */
  retract(id: string, meta: ApplyMeta): void {
    if (!this.replica.has(id)) return;
    const chain = this.ancestorChain(id);
    this.replica.forget(id);
    this.peer.indexRemove(id);
    this.notify(
      { op: 'remove', id, origin: meta.origin, channel: meta.channel, retracted: true },
      chain
    );
  }

  /** @internal Drop `id` from this replica silently (residency eviction):
   *  no observers, no taps, no fan-out. The peer cleans up its index. */
  forget(id: string): void {
    this.replica.forget(id);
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
   *  local reverts. Runs for local AND remote origins: on the authority a
   *  local (e.g. REST-initiated) write must persist exactly like a remote one.
   *  A throw here nacks the guarded write that caused it. */
  onCommitted(cb: (change: AppliedChange<T>) => void): () => void {
    this.taps.push(cb);
    return () => {
      const i = this.taps.indexOf(cb);
      if (i >= 0) this.taps.splice(i, 1);
    };
  }

  /** Can a committed write be decided right now: is its authority this
   *  peer, or linked? */
  canWrite(id?: string): boolean {
    const a = this.peer.authorityFor(this, id);
    return a === 'self' || this.peer.connected(a);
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
    meta: ApplyMeta
  ): AppliedChange<T> | null {
    if (v === undefined) {
      const change = this.replica.ephemeral(id, path ?? '', data, meta);
      // A collection with no retained channel carries commands or stream
      // frames: delivered to observers, never kept. An overlay only means
      // something over a retained document it previews.
      if (!this.retainedChannel) this.replica.dropOverlays(id);
      this.notify(change);
      return change;
    }
    // A mount is not a reconnect: inside a mounted scope a document reconciles
    // against max(its own stamp, the mount stamp), so this peer's older
    // tombstones cannot out-stamp the tree it just deliberately mounted. Local
    // metadata only — what we relay onward still carries the origin's stamp.
    // See MeshPeer.mount.
    v = this.peer.effectiveStamp(
      id,
      v,
      // The parent the incoming doc declares: the index cannot place a document
      // whose subtree this peer deleted, and that is the case the mount exists
      // for.
      op === 'upsert' && data
        ? (this.cfg.parent?.(data as T)?.id ?? null)
        : null
    );
    let change: AppliedChange<T> | null;
    let preChain: string[] | undefined;
    if (op === 'remove') {
      preChain = this.ancestorChain(id);
      change = this.replica.remove(id, v, meta);
      if (change) {
        change.ancestors = preChain.slice(1);
        this.peer.noteRemoved(id, preChain);
        this.peer.indexRemove(id);
      }
    } else if (op === 'upsert') {
      change = this.replica.upsert(id, data as T, v, meta);
    } else {
      change =
        path !== undefined && path !== ''
          ? this.replica.patch(id, path, data, v, meta)
          : this.replica.mergePatch(id, data, v, meta);
    }
    if (!change) return null;
    if (op !== 'remove') {
      const doc = this.replica.raw(id);
      if (doc !== undefined)
        this.peer.indexUpsert(
          this.rtype,
          id,
          this.cfg.parent?.(doc)?.id ?? null
        );
    }
    this.notify(change, preChain);
    return change;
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
    for (const tap of this.taps) tap(change);
    // After persistence succeeded: a throwing tap rolls the write back, and a
    // revision of a write that never happened must not exist.
    this.recordHistory(change);
  }

  private recordHistory(change: AppliedChange<T>): void {
    const h = this.cfg.history;
    if (!h || !change.v || change.op === 'ephemeral') return;
    try {
      if (h.record && !h.record(change)) return;
      const rev: Revision<T> = {
        rtype: this.rtype,
        id: change.id,
        rev: revKey(change.v),
        v: change.v,
        op: change.op,
        ...(change.op === 'patch' && change.path ? { path: change.path } : {}),
        ...(change.op === 'remove' ? {} : { doc: this.replica.raw(change.id) }),
        origin: change.origin,
        at: (h.now ?? Date.now)(),
      };
      const prune = (): void | Promise<void> =>
        h.retention ? h.store.prune?.(this.rtype, change.id, h.retention) : undefined;
      const appended = h.store.append(rev as Revision);
      const done = appended instanceof Promise ? appended.then(prune) : prune();
      if (done instanceof Promise) done.catch((e) => historyFailed(this.rtype, e));
    } catch (e) {
      // History is derived; it never rejects the write it describes.
      historyFailed(this.rtype, e);
    }
  }

  private historyApi(h: HistoryConfig<T>): CollectionHistory<T> {
    return {
      list: async (id, opts) =>
        (await h.store.list(this.rtype, id, opts)) as Revision<T>[],
      get: async (id, rev) =>
        (await h.store.get(this.rtype, id, rev)) as Revision<T> | undefined,
      restore: async (id, rev, opts) => {
        const r = await h.store.get(this.rtype, id, rev);
        if (!r) throw new Error(`${this.rtype}:${id}: no revision '${rev}'`);
        return r.op === 'remove' || r.doc === undefined
          ? this.remove(id, opts)
          : this.set(id, '', r.doc, opts);
      },
    };
  }

  /** @internal Validate the composed document a write would leave behind;
   *  returns it, possibly corrected. Throws to reject. */
  validateDoc(doc: unknown, origin: string, id: string): T {
    return this.cfg.validate
      ? this.cfg.validate(doc, { origin, prev: this.replica.raw(id) })
      : (doc as T);
  }

  /** @internal Notify observers of a (possibly restored) change. */
  notify(change: AppliedChange<T>, preChain?: string[]): void {
    for (const o of [...this.observers]) {
      if (o.sel === '**') o.cb(change);
      else if (typeof o.sel === 'string') {
        if (o.sel === change.id) o.cb(change);
      } else {
        const root = o.sel.subtree;
        const inSubtree = preChain
          ? preChain.includes(root)
          : change.id === root || this.peer.isDescendant(change.id, root);
        if (inSubtree) o.cb(change);
      }
    }
  }

  /** @internal `id` + its ancestor chain (for routing/observers of removes,
   *  captured before the containment entry disappears). */
  ancestorChain(id: string): string[] {
    const chain = [id];
    const seen = new Set<string>([id]);
    let cur: string | null = this.peer.parentIdOf(id);
    while (cur && !seen.has(cur)) {
      chain.push(cur);
      seen.add(cur);
      cur = this.peer.parentIdOf(cur);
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

function historyFailed(rtype: string, e: unknown): void {
  console.error(`[mesh] history record failed for ${rtype}:`, e);
}
