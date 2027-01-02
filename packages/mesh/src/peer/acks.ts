import type { WriteOutcome } from '../collection.js';
import type { Place } from '../containment.js';
import { deepEqual } from '../paths.js';
import type { DocState } from '../replica.js';
import { compareHLC, type HLC } from '../sync.js';
import type { AckMsg } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  ExpiredAck,
  ForwardedAck,
  PendingAck,
  SetEntry,
  Waiting,
} from './types.js';
import { fieldAt, isFieldWrite, LATE_ACK_GRACE } from './util.js';

/** Writes that wait for the answer of their home. */
export class Acks {
  constructor(private readonly core: Core) {}

  /** Acks we wait for on behalf of the writer we forwarded a write for;
   *  `key` is the written document (`rtype\0id`), a pending write here. */
  readonly forwardedAcks = new Map<string, ForwardedAck>();
  /** Documents (`rtype\0id`) a source told us to forget while a write to them
   *  waited for its answer: forgotten once none does (settleOwed). `gone`:
   *  its home had no such document, until it takes a write to it. */
  readonly owedDrops = new Map<string, 'gone' | 'unserved'>();
  readonly pendingAcks = new Map<string, PendingAck>();
  readonly expiredAcks = new Map<string, ExpiredAck>();

  /** The writes that wait for their home's answer. */
  waiting(): Waiting[] {
    if (!this.pendingAcks.size && !this.forwardedAcks.size) return [];
    return [...this.pendingAcks.values(), ...this.forwardedAcks.values()];
  }

  /** Register a write awaiting its decider's verdict. */
  awaitAck(
    opId: string,
    p: Omit<PendingAck, 'timer' | 'resolve' | 'replays'>
  ): Promise<WriteOutcome> {
    if (!this.core.upstream) p.shown ??= this.core.routing.holders(p.col, p.id);
    return new Promise<WriteOutcome>((resolve) => {
      const timer = setTimeout(
        () => this.expirePending(opId),
        this.core.cfg.ackTimeoutMs ?? 4000
      );
      const replays = this.core.history.replaying && {
        group: this.core.history.replaying.group,
        part: this.core.sets.currentSet!,
      };
      this.pendingAcks.set(opId, { ...p, replays, timer, resolve });
    });
  }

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
      if (p.write.place) this.core.moves.forgetLeft(p.id, p.pre.place?.parent);
      if (p.write.op === 'restore' && msg.back) {
        // What we showed that the home did not bring back.
        const back = new Set(msg.back.map((d) => d.id));
        const not = (p.carried ?? []).filter((e) => !back.has(e.id));
        const had = not.map((e) => this.core.routing.holders(e.col, e.id));
        if (back.has(p.id)) this.core.removals.revertCarried(not);
        else this.core.removals.takeBack(p)();
        not.forEach((e, i) => this.restate(e.col, e.id, had[i]));
      }
      if (p.write.op === 'remove')
        for (const e of msg.lost
          ? this.core.removals.revertCarried(p.carried ?? [])
          : this.core.removals.showSpared(p.id, p.carried ?? []))
          this.restate(e.col, e.id);
      if (p.write.op === 'remove' && p.stamp)
        this.core.layering.removedAt(p.col, p.id, p.stamp, this.core.id);
      if (!msg.lost) this.forgetLoose(p);
      // What this peer writes elsewhere is told once it is in.
      for (const e of [p, ...(p.carried ?? [])]) this.tellStanding(e.col, e.id);
      if (p.undo && !msg.lost) this.core.history.pushUndo(p.undo, p.undoGroup);
      this.settleOwed(p);
      p.resolve({ status: 'acked' });
      return;
    }
    // The decider's document is on its clock, like any incoming data.
    if (msg.value !== undefined && p.col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.core.timing.localizeClocks(
          p.col,
          undefined,
          msg.value,
          senderId
        ),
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
        p.undo.to = this.core.ordering.spotOf(p.col.rtype, p.id);
        this.core.history.pushUndo(p.undo, p.undoGroup);
      }
      this.settleOwed(p);
      p.resolve({
        status: 'corrected',
        value: p.col.handed(p.id, msg.value, msg.at),
      });
      return;
    }
    // rejected: roll back our optimistic write (recency-gated), then converge
    // on the decider's current value carried in the nack.
    const tell = this.core.removals.takeBack(p, msg.at);
    this.converge(senderId, p.col, p.id, msg);
    tell();
    this.settleOwed();
    if (p.replays) this.core.history.replayRefused(p.replays);
    p.resolve({
      status: 'rejected',
      reason: msg.reason ?? 'rejected',
      current: p.col.handed(p.id, msg.value, msg.at),
    });
  }

  /** The home answered a write we passed on for `fwd.to`: do here what the
   *  writer will do, tell our other subscribers, and pass the answer on. */
  private passAck(from: string, fwd: ForwardedAck, msg: AckMsg): void {
    const { col, id, to } = fwd;
    if (msg.value !== undefined && col.cfg.clockFields)
      msg = {
        ...msg,
        value: this.core.timing.localizeClocks(col, undefined, msg.value, from),
      };
    if (msg.status === 'acked') {
      if (
        (fwd.yielded || isFieldWrite(fwd)) &&
        (this.applyPendingAgain(fwd) || fwd.yielded)
      )
        this.restate(col, id, undefined, to);
      // Told to forget it while this was on its way: it is here, though.
      if (
        this.core.incoming.isShaken(id) &&
        this.core.routing.holders(col, id).includes(to)
      )
        this.sendState(col, id, to);
      if (fwd.write.op === 'remove')
        for (const e of msg.lost
          ? this.core.removals.revertCarried(fwd.carried ?? [])
          : this.core.removals.showSpared(id, fwd.carried ?? []))
          this.restate(e.col, e.id);
      if (fwd.write.op === 'remove')
        this.core.layering.removedAt(col, id, fwd.stamp, fwd.write.meta.origin);
      if (!msg.lost) this.forgetLoose(fwd);
    } else if (msg.status === 'corrected') {
      this.converge(from, col, id, msg);
      this.restate(col, id, undefined, to);
      // Others' writes to it may wait here, as below.
      if (fwd.write.op === 'unsave')
        msg = { ...msg, ...this.core.endings.standing(col, id) };
    } else {
      const tell = this.core.removals.takeBack(fwd, msg.at, to);
      this.converge(from, col, id, msg);
      tell();
      // The writer goes back to what it is here: others' writes may wait.
      msg = {
        ...msg,
        rtype: col.rtype,
        id,
        ...this.core.endings.standing(col, id),
      };
    }
    this.core.routing.transmit(to, msg);
    if (msg.status === 'rejected') {
      this.core.layering.layersAgain(col, id, to);
      const hides = this.core.caches.hiddenBy(col, id);
      if (hides) (hides.untold ??= []).push({ to, col, id });
      else this.core.incoming.tellIfGone(to, col, id);
    }
    for (const u of fwd.untold ?? [])
      this.core.incoming.tellIfGone(u.to, u.col, u.id);
    this.settleOwed(msg.status === 'rejected' ? undefined : fwd);
  }

  /** The home took a write that put `id` below something that has left here
   *  since (moved out of what we subscribe to): so has `id`. */
  private forgetLoose({ col, id, write, carried }: Waiting): void {
    // Or a removal: what we heard since of documents below it went with it.
    if (write.op === 'remove') {
      const below = [id, ...(carried ?? []).map((e) => e.id)]
        .filter((d) => !this.core.index.has(d))
        .flatMap((d) => this.core.removals.restBelow(d));
      if (below.length) this.core.caches.forgetDocs(below);
      return;
    }
    if (write.op !== 'upsert' && write.op !== 'move') return;
    if (
      !col.replica.has(id) ||
      this.core.homes.homeKey(col.rtype, id) !== undefined
    )
      return;
    if (this.core.subs.coveredNow()(col.rtype, id)) return;
    this.core.caches.forgetDocs([{ rtype: col.rtype, id }]);
  }

  /** Forget what a source told us to while a write to it still waited.
   *  `taken`: the write its home just took. */
  private settleOwed(taken?: Waiting): void {
    this.core.unitLegs.askMissed();
    if (!this.owedDrops.size) return;
    if (taken && taken.write.op !== 'remove') {
      const key = `${taken.col.rtype}\0${taken.id}`;
      if (this.owedDrops.get(key) === 'gone') this.owedDrops.delete(key);
    }
    const pending = this.core.caches.pendingKeys();
    const due = [...this.owedDrops.keys()].filter((k) => !pending.has(k));
    for (const k of due) this.owedDrops.delete(k);
    if (due.length)
      this.core.caches.forgetDocs(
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
    this.core.removals.takeBack(p)();
    this.settleOwed();
    if (p.replays) this.core.history.replayRefused(p.replays);
    p.resolve({ status: 'reverted' });
    // The ack may only be late (a slow decider, a busy link): keep the write
    // for a while so a late verdict still converges us (handleLateAck).
    const timer = setTimeout(
      () => this.expiredAcks.delete(opId),
      (this.core.cfg.ackTimeoutMs ?? 4000) * LATE_ACK_GRACE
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
        value: this.core.timing.localizeClocks(
          e.col,
          undefined,
          msg.value,
          senderId
        ),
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
        ? this.core.layering.baseFrom(col, id, from, ch, by)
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
      if (v) this.core.clock.observe(v);
    if (state.doc !== undefined && this.core.places.idTaken(col, id, from))
      return;
    if (state.place) this.core.places.yieldMoves(id, state.place.parent);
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
      if (e !== w || w.write.op === 'remove')
        col.replica.remove(id, stamp, meta);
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
    const moved =
      now.place && this.core.moves.beginMove(col.rtype, id, now.place);
    const { restored: _, ...change } = col.replica.restoreState(id, now, meta);
    if (now.doc === undefined && was.doc !== undefined) {
      this.core.homes.noteRemoved(id, preChain);
      this.core.places.indexRemove(id, col.rtype);
    } else this.core.sets.replaceRestored(col, id, false, undefined);
    if (
      deepEqual(was.doc, now.doc) &&
      was.base === now.base &&
      was.place?.parent?.id === now.place?.parent?.id &&
      was.place?.order === now.place?.order
    )
      return;
    this.core.writes.noteUnsaved(col, id, was.base, from);
    this.core.safeTaps(col, change);
    this.core.sets.notifyLater(() => col.notify(change, preChain));
    moved?.(change);
  }

  /** The decider took a write that is no longer applied here. */
  private applyPendingAgain(
    p: Pick<Waiting, 'col' | 'id' | 'stamp' | 'write'>
  ): boolean {
    const { op, path, data, meta, place } = p.write;
    // The home sent the documents.
    if (op === 'restore' || op === 'unsave') return false;
    if (op === 'move') this.core.places.yieldMoves(p.id, place?.parent);
    const change = p.col.applyOp(op, p.id, path, data, p.stamp, meta, place);
    if (change) this.core.safeTaps(p.col, change);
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
    if (this.core.upstream || !col.stores) return;
    const now = col.replica.has(id) ? this.core.routing.holders(col, id) : [];
    const doc = col.replica.raw(id);
    // Hidden by a removal that waits: they had that, and hear how it ends.
    if (!doc && this.core.caches.hiddenBy(col, id)) return;
    if (doc) this.tellStanding(col, id);
    for (const peer of new Set([...(before ?? []), ...now])) {
      if (peer === except) continue;
      if (now.includes(peer)) this.sendState(col, id, peer);
      else
        this.core.routing.transmit(peer, {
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
    this.core.safeTaps(col, {
      op: doc ? 'upsert' : 'remove',
      rtype: col.rtype,
      id,
      ...(doc ? { doc } : { cached: true }),
      v: doc ? col.replica.rootStamp(id) : col.replica.newestStamp(id),
      origin: this.core.id,
      channel: main,
    });
  }

  /** Send `peer` document `id` as it stands here, to replace what it has. */
  sendState(col: AnyCollection, id: string, peer: string): void {
    const v = col.replica.rootStamp(id);
    if (!v) return;
    this.core.routing.deliver(
      {
        ...this.core.routing.snapshotEnv(
          col,
          'upsert',
          id,
          col.replica.raw(id),
          v,
          this.core.id
        ),
        at: col.replica.placeOf(id),
        state: col.replica.pathStampsOf(id) ?? {},
      },
      new Set([peer])
    );
    this.core.layering.sendLayers(col, id, peer);
  }

  /** Take a write of ours back (see takeOut); a move to `at`, if the home
   *  said where the document is. */
  revertPending(p: Waiting, at?: Place): void {
    const { col, id } = p;
    let pre = this.core.removals.takeOut(p, p.stamp);
    if (!pre) return;
    if (p.write.op === 'move' && at) pre = { ...pre, place: at };
    if (pre.doc !== undefined) {
      if (this.core.places.idTaken(col, id, this.core.id)) return;
      this.core.places.yieldMoves(id, pre.place?.parent);
    }
    const preChain = col.ancestorChain(id);
    const moved =
      pre.place && this.core.moves.beginMove(col.rtype, id, pre.place);
    const was = col.replica.baseOf(id);
    const restored = col.replica.restoreState(id, pre, {
      origin: this.core.id,
      channel: col.baseOf(id),
    });
    this.core.sets.replaceRestored(col, id, p.unplace, p.preTomb);
    this.core.writes.noteUnsaved(col, id, was, this.core.id);
    // It may have been stored with what another change was told of.
    this.tellStanding(col, id);
    col.notify(restored, preChain);
    moved?.(restored);
    if (!col.replica.has(id)) this.core.places.yieldMovesInto(id);
    this.core.granting.flushGrants();
    this.core.sharing.flushShares();
  }

  /** Remember to carry the ack for `opId` back to its writer. */
  forwardAck(opId: string, p: Omit<ForwardedAck, 'timer'>): void {
    const ms = (this.core.cfg.ackTimeoutMs ?? 4000) * 2;
    const timer = setTimeout(() => {
      // Its writer has given up on it, too. A late answer still counts: it is
      // shown again if the home took it.
      const tell = this.core.removals.takeBack(w);
      w.yielded = w.expired = true;
      w.carried = undefined;
      tell();
      this.settleOwed();
      w.timer = setTimeout(() => this.forwardedAcks.delete(opId), ms);
    }, ms);
    const w: ForwardedAck = { ...p, timer };
    this.forwardedAcks.set(opId, w);
  }
}
