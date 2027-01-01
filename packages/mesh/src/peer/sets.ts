import type {
  LocalWrite,
  ReportedOutcome,
  WriteHandle,
  WriteInfo,
  WriteOutcome,
} from '../collection.js';
import { GRANT_RTYPE } from '../grant.js';
import { HOME_RTYPE } from '../home.js';
import type { FieldWrite } from '../paths.js';
import type { NodeRef } from '../sync.js';
import type { OpEnvelope } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  OpenBatch,
  OpenSet,
  PendingAck,
  SetEntry,
  TombPlace,
  UndoGroup,
} from './types.js';
import { done, errMsg, SetRefused } from './util.js';

/** Sets of writes: batches, tx scopes, their taps, and what became of them. */
export class WriteSets {
  constructor(private readonly core: Core) {}

  /** The batch currently open on this peer, if any (see `batch`). */
  currentGroup: UndoGroup | null = null;
  /** While a tx scope is open (see `txScope`): the stamped ops to send, per
   *  recipient, in issue order. */
  txOut: Map<string, OpEnvelope[]> | null = null;
  /** What runs once it is closed (see `afterTx`). */
  private readonly txThen: (() => void)[] = [];
  /** While a tx is being applied: observer notifications, held until all of
   *  it is in (see `notifyLater`). */
  heldNotes: (() => void)[] | null = null;
  /** The set being written or committed on this peer (see OpenSet). */
  currentSet: OpenSet | null = null;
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
  afterQueue: (() => void)[] | null = null;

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
    if (!this.core.channels.get(w.channel)?.persisted) return;
    this.unfinished.clear();
    console.warn(
      `[mesh] ${rtype} '${w.id}' was written while an async batch() was waiting: what a batch writes after an await is not part of it (not decided with it, and an undo step of its own)`
    );
  }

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
      ...(this.core.history.replayMode === 'none'
        ? {}
        : { replay: this.core.history.replayMode }),
    };
  }

  /** PeerCore: a write refused before it is one. */
  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle {
    const h = done({ status: 'rejected', reason });
    if (!w.quiet) this.watch(h, this.infoOf(rtype, w));
    return h;
  }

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
    if (
      !this.core.index.has(w.id) &&
      (w.op === 'upsert' || w.op === 'restore')
    ) {
      const { parent, before, after } = w.at ?? {};
      ref = w.place?.parent ??
        parent ??
        this.core.index.parentRefOf(before ?? after ?? '') ?? {
          rtype: HOME_RTYPE,
          id: this.core.id,
        };
    }
    const known = this.partHome(ref.rtype, ref.id);
    const lost = known === undefined && !this.core.index.has(ref.id);
    // Below, or to, what a refused set had created.
    const failed = batch.parts.find((p) => p.failed !== undefined)?.failed;
    if (lost && failed !== undefined) return { refused: failed };
    return {
      part: this.partOfHome(batch, known ?? this.core.homes.deciderFor(col)),
      lost,
    };
  }

  /** The home of a document as a set's `decider`; of one just removed, the
   *  home it had. */
  private partHome(rtype: string, id: string): string | undefined {
    const home =
      this.core.homes.homeOf(rtype, id) ?? this.core.homes.knownHome(rtype, id);
    return home === this.core.id ? 'self' : home;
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
  private ownRefusal(batch: OpenBatch): string | undefined {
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
      this.core.granting.flushGrants();
      this.core.sharing.flushShares();
    }
  }

  commitSet(apply: () => void): void {
    if (this.core.cfg.commitSet) this.core.cfg.commitSet(apply);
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
    return parts.flatMap((p) =>
      p.failed === undefined ? this.closeSet(p) : []
    );
  }

  /** A set is in: give out the outcomes of its local writes this peer
   *  decided (logging their undo entries). Returns its `afterCommit`
   *  callbacks. */
  private closeSet(set: OpenSet): (() => void)[] {
    // Where the action left its documents: a later write of the set may have
    // changed who sits beside an earlier one.
    for (const u of set.undos) u.end = this.core.ordering.spotOf(u.rtype, u.id);
    this.core.ordering.spreadAfter(set);
    for (const s of set.settles) {
      if (s.undo) this.core.history.pushUndo(s.undo, s.undoGroup);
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
        .flatMap((e) =>
          this.core.removals.unackedBelow(e.id).map((d) => ({ ...d, under: e }))
        );
    const had = new Map(
      looseNow().map((d) => [
        d.id,
        this.core.routing.holders(this.core.collections.get(d.rtype)!, d.id),
      ])
    );
    const pending: PendingAck[] = [];
    const taken = new Set<SetEntry>();
    for (let i = set.entries.length - 1; i >= 0; i--) {
      const e = set.entries[i];
      if (taken.has(e)) continue;
      if (e.opId !== undefined) {
        const p = this.core.acks.pendingAcks.get(e.opId);
        if (p) {
          clearTimeout(p.timer);
          this.core.acks.pendingAcks.delete(e.opId);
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
      this.core.caches.forgetDocs([{ rtype, id }]);
      if (!this.core.upstream)
        for (const p of had.get(id) ??
          [...this.core.serving.inSubs.keys()].filter((p) =>
            this.core.homes.isOwnParticipant(p)
          ))
          this.core.routing.transmit(p, {
            t: 'drop',
            docs: [{ rtype, id }],
            refused: true,
          });
    }
    for (const p of pending.reverse())
      p.resolve({ status: 'rejected', reason, current: p.col.get(p.id) });
    for (const s of set.settles) s.resolve({ status: 'rejected', reason });
    // Nothing went, so nothing is kept for an undo.
    for (const key of set.kept.splice(0)) this.core.removals.dropRemoved(key);
    set.entries = [];
    set.settles = [];
    set.after = [];
    this.txTruncate(set.batch.mark, set.envs);
    set.envs.clear();
  }

  /** Take back a write of a refused set, with what it carried along, but not
   *  what another set of the batch wrote to the same documents (`others`). */
  private takeOutWrite(p: PendingAck, others: readonly SetEntry[]): void {
    this.core.acks.revertPending(p);
    this.core.removals.revertCarried(p.carried ?? []);
    // What those go back to, if they are refused too, has changed.
    for (const o of others) {
      const w =
        o.opId === undefined
          ? undefined
          : this.core.acks.pendingAcks.get(o.opId);
      if (w)
        Object.assign(o, {
          pre: w.pre,
          unplace: w.unplace,
          preTomb: w.preTomb,
        });
    }
  }

  /** Put a document back as it was before a write of a refused set. */
  restoreEntry(e: SetEntry, exact = false): void {
    if (
      e.pre.doc !== undefined &&
      this.core.places.idTaken(e.col, e.id, this.core.id)
    )
      return;
    const preChain = e.col.ancestorChain(e.id);
    const moved =
      e.pre.place && this.core.moves.beginMove(e.col.rtype, e.id, e.pre.place);
    const restored = e.col.replica.restoreState(
      e.id,
      e.pre,
      { origin: this.core.id, channel: e.channel },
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
    if (doc !== undefined && place)
      this.core.places.indexUpsert(col.rtype, id, place);
    else {
      if (unplace && this.core.index.rtypeOf(id) === col.rtype)
        this.core.places.indexRemove(id);
      if (preTomb && col.replica.isTombstoned(id)) {
        if (preTomb.chain) this.core.homes.tombChains.set(id, preTomb.chain);
        if (preTomb.hadHome) this.core.homes.tombHomes.set(id, preTomb.home);
      }
    }
    if (col.cfg.mountOf) this.core.sharing.noteMount(col.rtype, id, doc);
    if (col.rtype === GRANT_RTYPE) this.core.granting.noteGrant(id);
  }

  /** Where a removed `id` sits now (see TombPlace). */
  tombPlace(id: string): TombPlace | undefined {
    const chain = this.core.homes.tombChains.get(id);
    const hadHome = this.core.homes.tombHomes.has(id);
    if (!chain && !hadHome) return undefined;
    return { chain, home: this.core.homes.tombHomes.get(id), hadHome };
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
      for (const [peer, ops] of msgs) this.core.keyBook.signMine(ops, peer);
      for (const [peer, ops] of msgs)
        if (ops.length > 1) this.core.routing.transmit(peer, { t: 'tx', ops });
        else for (const op of ops) this.core.routing.transmit(peer, op);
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
      for (const c of this.core.index.childrenOf(id)) walk(c);
      order.push(id);
    };
    walk(rootId);
    return order;
  }

  get inSet(): boolean {
    return this.currentSet !== null;
  }
}
