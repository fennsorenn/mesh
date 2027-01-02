import type { StoreView } from '../collection.js';
import { idInUse, type Place } from '../containment.js';
import { GRANT_RTYPE, type GrantDoc } from '../grant.js';
import { HOME_RTYPE } from '../home.js';
import { handOut } from '../parentSlot.js';
import type { FieldWrite } from '../paths.js';
import type { AppliedChange } from '../replica.js';
import {
  compareHLC,
  grantAllows,
  isClientParticipant,
  type NodeRef,
  participantServer,
  type Right,
} from '../sync.js';
import type { OpEnvelope, UnsaveRequest } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  ForwardedAck,
  LivePlaces,
  OpenBatch,
} from './types.js';
import {
  cameFrom,
  errMsg,
  FAR_AHEAD,
  isFieldOp,
  isFieldWrites,
  isPlace,
  isSettled,
  isUnsave,
  removalKey,
  SetRefused,
} from './util.js';

/** Writes that arrive: deciding them, or taking and passing on what was decided. */
export class Incoming {
  constructor(private readonly core: Core) {}

  /** Documents that came back from a removal here, or had a move without an
   *  ack refused → when. A writer below one may have let go of what it writes
   *  to (see answerUnacked). */
  private readonly shaken = new Map<string, number>();

  handleOp(senderId: string, env: OpEnvelope): void {
    if (this.refuseUnknown(senderId, [env])) return;
    const col = this.core.collections.get(env.rtype)!;
    const ch = this.core.channels.get(env.ch)!;
    if (
      this.core.routes.isSibling(senderId) &&
      !this.core.linking.siblingOpOk(senderId, env)
    )
      return;
    if (env.origin === this.core.id)
      return void this.refuseOwn(senderId, [env]);
    if (!env.v || ch.local || !col.order.has(env.ch)) return;
    if (env.op === 'layer')
      return this.core.layering.handleLayer(senderId, env, col);
    // A write that arrives alone is a set of one; one of a stream is
    // applied and passed on, nothing else.
    if (
      ch.transport === 'lossy' &&
      col.replica.has(env.id) &&
      this.core.linking.isValue(env)
    )
      return this.core.layering.handleFrame(senderId, env, col);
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
      this.core.routing.sendTo(senderId, {
        t: 'ack',
        opId: env.ack,
        status: 'rejected',
        reason,
        ...this.core.endings.standing(col, env.id),
        rtype: env.rtype,
        id: env.id,
      });
    if (!env.ack && this.core.homes.deciderFor(col, env.id) === 'self') {
      // Never here, and its writer is told so (tellIfGone): nothing to say.
      if (
        cameFrom(senderId, env) &&
        !col.replica.has(env.id) &&
        !col.replica.isTombstoned(env.id)
      )
        return;
      // To count where the refused write is held, it must be newer.
      if (env.v && env.v.t <= this.core.now() + FAR_AHEAD)
        this.core.clock.observe(env.v);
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
    this.core.writes.localWrite(col, {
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
    if (this.core.upstream || !col.replica.pathStampsOf(id)) return;
    for (const p of this.core.routing.holders(col, id))
      this.core.moves.sendWhole(id, p);
  }

  shake(id: string): void {
    if (this.core.upstream) return;
    const old = this.shakenSince();
    for (const [k, at] of this.shaken) {
      if (at > old) break;
      this.shaken.delete(k);
    }
    this.shaken.delete(id); // re-insert: Map order = age
    this.shaken.set(id, this.core.now());
  }

  private shakenSince(): number {
    return this.core.now() - (this.core.cfg.ackTimeoutMs ?? 4000) * 2;
  }

  isShaken(id: string): boolean {
    return (this.shaken.get(id) ?? -Infinity) > this.shakenSince();
  }

  /** A write without an ack arrived from its writer (or the writer's server).
   *  If its document (or one above) was removed and brought back while it was
   *  on its way, the writer has let go of the document, and of this write with
   *  it: it gets the document back as it is here. If there is none, it is told
   *  so. */
  private answerUnacked(
    peer: string,
    {
      col,
      env,
      guarded,
      decider,
    }: {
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
            this.core.routing.holders(col, env.id).includes(peer)
      ) {
        // It may take that for newer than what it wrote on top meanwhile.
        this.shake(env.id);
        this.core.acks.sendState(col, env.id, peer);
        // After what the open set still sends.
        this.core.sets.notifyLater(() => this.tellIfGone(peer, col, env.id));
      }
      return;
    }
    if (!col.replica.has(env.id)) {
      if (env.op !== 'remove' || this.isShaken(env.id))
        this.core.sets.notifyLater(() => this.tellIfGone(peer, col, env.id));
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
      this.core.routing.holders(col, env.id).includes(peer)
    ) {
      this.shake(env.id);
      this.core.moves.sendWhole(env.id, peer);
    }
  }

  /** `peer`'s write to `id` was refused. The refusal carries what stands; if
   *  nothing does, or nothing it may read (the same answer for both), it is
   *  to forget the document: what it goes back to may rest on another
   *  refused write, or be gone since. */
  tellIfGone(peer: string, col: AnyCollection, id: string): void {
    if (!col.stores) return;
    if (!col.replica.has(id) || !this.core.access.readable(peer, col.rtype, id))
      this.core.routing.transmit(peer, {
        t: 'drop',
        docs: [{ rtype: col.rtype, id }],
        refused: true,
      });
  }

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
    if (this.core.routes.isSibling(senderId)) {
      for (const e of ops) if (e.t === 'op') this.handleOp(senderId, e);
      return;
    }
    if (this.refuseUnknown(senderId, ops)) return;
    // Layers are no part of the set's decision: they go on the documents as it
    // leaves them. Anything else that isn't a write to a document (an older
    // or newer sender) is handled one by one.
    const docs = ops.filter((e) => e.op !== 'layer');
    const together = docs.every((e) => {
      const col = this.core.collections.get(e.rtype);
      return (
        e.t === 'op' &&
        e.v !== undefined &&
        !!col?.order.has(e.ch) &&
        !this.core.channels.get(e.ch)?.local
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
    if (!ops.some((e) => e.origin === this.core.id && e.ack)) return false;
    this.refuseAll(senderId, ops, 'denied');
    return true;
  }

  private refuseAll(senderId: string, ops: OpEnvelope[], reason: string): void {
    for (const { ack, rtype, id } of ops)
      if (ack)
        this.core.routing.sendTo(senderId, {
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
      (e) =>
        !this.core.collections.get(e.rtype)?.stores ||
        !this.core.channels.get(e.ch)
    );
    if (!bad) return false;
    const reason = this.core.collections.get(bad.rtype)?.stores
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
    if (
      (this.core.lazyState.active || this.core.cfg.loader?.removed) &&
      !loaded
    ) {
      const queued = this.core.loading.lazyQueues.get(senderId);
      const waits = ops.flatMap((env) => {
        const col = this.core.collections.get(env.rtype);
        if (!col || env.origin === this.core.id) return [];
        const w = this.core.loading.lazyWait(
          col,
          env,
          env.at?.parent,
          env.at?.where
        );
        return w ? [w] : [];
      });
      if (queued || waits.length) {
        const run = async (): Promise<void> => {
          const ready = await Promise.allSettled(waits);
          if (this.core.closed) return;
          try {
            this.applySet(senderId, ops, true);
          } finally {
            for (const r of ready) if (r.status === 'fulfilled') r.value();
          }
        };
        const next = (queued ?? Promise.resolve()).then(run, run);
        const tail = next.finally(() => {
          if (this.core.loading.lazyQueues.get(senderId) === tail)
            this.core.loading.lazyQueues.delete(senderId);
        });
        this.core.loading.lazyQueues.set(senderId, tail);
        return;
      }
    }
    const notes: (() => void)[] = [];
    const outerNotes = this.core.sets.heldNotes;
    this.core.sets.heldNotes = notes;
    let after: (() => void)[] = [];
    try {
      this.core.sets.txScope(() => {
        try {
          after = this.applyTx(senderId, ops);
        } finally {
          this.core.sets.heldNotes = outerNotes;
        }
      });
    } finally {
      this.core.sets.heldNotes = outerNotes;
      for (const note of notes) this.core.sets.notifyLater(note);
      for (const f of after) this.core.sets.runAfter(f);
      this.core.granting.flushGrants();
      this.core.sharing.flushShares();
    }
  }

  /** Check and apply one incoming set (see above). Returns the `afterCommit`
   *  callbacks to run once it is out. */
  private applyTx(senderId: string, ops: OpEnvelope[]): (() => void)[] {
    // Where a restore puts its root is the home's to say, not the sender's.
    const kept = (env: OpEnvelope) => {
      const k =
        env.op === 'restore'
          ? this.core.removals.removedTrees.get(removalKey(env.id, env.data))
          : undefined;
      return k?.docs[0].rtype === env.rtype ? k : undefined;
    };
    const items = ops
      .filter((e) => e.origin !== this.core.id) // loop suppression
      .flatMap((env) => {
        const col = this.core.collections.get(env.rtype);
        const ch = this.core.channels.get(env.ch);
        if (!col || !ch) return [];
        const arrived = env;
        const back = kept(env);
        if (back)
          env = { ...env, at: this.core.ordering.placeAt(env.id, back.spot) };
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
    const belowNow = (
      rootId: string
    ): { key: string; id: string; rtype: string }[] => {
      const up = (d: string) =>
        places.get(d)?.parent?.id ?? this.core.index.parentOf(d);
      const all = new Set(
        [rootId, ...places.keys()].flatMap((d) => [
          d,
          ...this.core.index.subtree(d),
        ])
      );
      all.delete(rootId);
      return [...all].flatMap((id) => {
        const seen = new Set<string>();
        let cur = up(id);
        while (cur && cur !== rootId && !seen.has(cur)) {
          seen.add(cur);
          cur = up(cur);
        }
        const rtype = typeOf.get(id) ?? this.core.index.rtypeOf(id);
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
        return handOut(
          staged.has(k)
            ? staged.get(k)
            : this.core.collections.get(rtype)?.replica.raw(id),
          store.parentOf(rtype, id) ?? null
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
          places.get(id) ??
          this.core.collections.get(rtype)?.replica.placeOf(id)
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
      if (
        isPlace(env.at) &&
        this.core.places.placeUnstored(env.rtype, env.id, env.at)
      ) {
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
          : this.core.places.isRemoved(p);
      },
    };
    // Restated before the provisional places go: a create that a forwarder
    // already applied reaches it as a removal only while it is placed — so
    // the creates after the op that failed are placed too.
    const refuse = (reason: string): (() => void)[] => {
      // Nobody awaits a verdict: news of what was decided elsewhere. What we
      // can't take of it must not cost us the rest.
      if (items.length > 1 && !items.some((it) => it.guarded)) {
        for (const id of provisional) this.core.places.unplace(id);
        return items.flatMap((it) => this.applyTx(senderId, [it.arrived]));
      }
      for (const it of items) this.core.unitLegs.missedInUnit(senderId, it.env);
      for (const it of items) place(it);
      for (const it of items) this.refuseOp(senderId, it.col, it.env, reason);
      for (const { col, env } of items)
        this.core.layering.layersAgain(col, env.id, senderId);
      for (const id of provisional) this.core.places.unplace(id);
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
            !this.core.routing.holders(col, env.id).includes(senderId)
          )
            this.tellIfGone(senderId, col, env.id);
          else if (!env.ack) {
            // Over what its writer wrote on top meanwhile, too.
            this.shake(env.id);
            this.core.acks.sendState(col, env.id, senderId);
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
        this.core.places.yieldId(
          senderId,
          it.env.rtype,
          it.env.id,
          it.env.at?.parent
        );
      place(it);
      it.decider = this.core.homes.deciderFor(it.col, it.env.id);
      // Below something forgotten here: the home of where it goes now.
      const to = it.env.at?.parent;
      const toCol = to && this.core.collections.get(to.rtype);
      if (
        toCol &&
        it.decider === 'self' &&
        this.core.homes.homeKey(it.env.rtype, it.env.id) === undefined
      )
        it.decider = this.core.homes.deciderFor(toCol, to.id);
      if (!it.guarded) continue;
      if (decider === undefined) decider = it.decider;
      else if (decider !== it.decider) return refuse('cross-home');
    }
    const decides = decider === 'self';
    if (decides) {
      const why = this.core.keyBook.unproven(
        items.filter((it) => it.guarded).map((it) => it.arrived)
      );
      if (why !== undefined) return refuse(why);
    }

    // Another home's documents: from who speaks for it.
    if (
      items.some(
        (it) => !this.core.access.maySay(senderId, it.env, it.env.at?.parent)
      )
    )
      return refuse('denied');

    // Our home changes by signed writes only.
    for (const it of items) {
      if (
        it.guarded ||
        it.decider !== 'self' ||
        !this.core.keyBook.isSigned(it.arrived) ||
        this.core.homes.homeKey(it.env.rtype, it.env.id) !== this.core.id
      )
        continue;
      const why = this.core.keyBook.unproven([it.arrived]);
      if (why !== undefined) return refuse(why);
    }

    for (const it of items) {
      const { col } = it;
      let env = it.env;
      const key = `${env.rtype}\0${env.id}`;
      const exists = staged.has(key)
        ? staged.get(key) !== undefined
        : col.replica.has(env.id);
      const sat = store.parentOf(env.rtype, env.id);
      // An id another type uses is why nothing could be placed or granted.
      const clash = this.core.index.clash(env.rtype, env.id);
      if (clash !== undefined && (env.op === 'upsert' || env.op === 'restore'))
        return refuse(
          // Only who may create there learns of a document it can't see.
          env.at?.parent &&
            !this.core.access.isSourceFor(senderId, env.rtype, env.id) &&
            !this.canCreate(env.origin, env.rtype, env.id, env.at.parent.id)
            ? 'denied'
            : idInUse(env.rtype, env.id, clash)
        );
      if (!this.admitOp(senderId, env, col, exists, places))
        return refuse('denied');
      if (env.op === 'unsave') {
        if (!it.guarded || !isUnsave(env.data)) return refuse('malformed');
        if (!exists && it.decider === 'self')
          return refuse(`not-found: ${env.rtype} '${env.id}'`);
        const data: UnsaveRequest = {
          ...env.data,
          writes: col.cfg.clockFields
            ? (this.core.timing.localizeClocks(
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
          this.core.places.placeRefusal(
            col,
            env.id,
            to,
            it.decider !== 'self'
              ? undefined
              : // From a source, it may sit below something we don't get.
                this.core.access.isSourceFor(senderId, env.rtype, env.id) ||
                  this.core.access.isSourceFor(
                    senderId,
                    env.rtype,
                    env.id,
                    to.parent!
                  )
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
          data: this.core.timing.localizeClocks(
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
          const checked = this.core.writes.checkWrite(
            col,
            env.op,
            env.id,
            env.path,
            env.data,
            env.origin,
            {
              doc: cur,
              channel: env.ch,
              parent: store.parentOf(env.rtype, env.id),
              prevParent: sat,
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
        this.core.granting.mayIssue(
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
        const next = this.core.writes.composeCandidate(
          col,
          env.op,
          env.id,
          env.path,
          data,
          cur
        );
        // One older than the document's removal changes nothing.
        const tomb = col.replica.captureState(env.id).tomb;
        const late =
          !staged.has(key) && tomb && compareHLC(env.v!, tomb.v) <= 0;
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
      const hop = this.core.homes.hopToward(decider, senderId);
      const origin = items.find((it) => it.guarded)?.env.origin;
      if (
        !hop &&
        origin !== undefined &&
        isClientParticipant(origin) &&
        participantServer(origin) === this.core.id
      ) {
        return refuse('authority-offline');
      }
    }

    if (!decides) {
      const outerQueue = this.core.sets.afterQueue;
      this.core.sets.afterQueue = after;
      try {
        for (const it of items) this.applyOptimistic(senderId, it);
      } finally {
        this.core.sets.afterQueue = outerQueue;
      }
      return after;
    }

    // We decide: commit the set as a unit.
    const batch: OpenBatch = { parts: [], mark: this.core.sets.txMark() };
    const set = this.core.sets.openPart(batch, after);
    set.decider = 'self';
    const outerSet = this.core.sets.currentSet;
    this.core.sets.currentSet = set;
    try {
      this.core.sets.commitSet(() => {
        for (const it of items) {
          const { col, data } = it;
          const env = (it.env =
            it.decider === 'self'
              ? this.core.ordering.settlePlace(col, it.env)
              : it.env);
          // Observed op by op, as they apply: a correction's fresh stamp then
          // sits between the op it corrects and the ones after it, as it
          // would had the ops come one by one.
          this.core.clock.observe(env.v!);
          if (env.at?.v) this.core.clock.observe(env.at.v);
          if (env.op === 'restore') {
            // Its place is taken by the documents themselves.
            if (it.provisional) this.core.places.unplace(env.id);
            it.provisional = false;
            const { docs, spot } = kept(env)!;
            // Beside its siblings as the set's earlier ops left them.
            this.core.removals.bringBack(
              docs,
              this.core.ordering.placeAt(env.id, spot),
              env.v
            );
            it.back = docs
              .filter((d) =>
                this.core.collections.get(d.rtype)?.replica.has(d.id)
              )
              .map((d) => ({ rtype: d.rtype, id: d.id }));
            if (set.failed !== undefined) throw new SetRefused(set.failed);
            continue;
          }
          if (env.op === 'unsave') {
            const why = this.core.writes.unsave(
              col,
              env.id,
              data as UnsaveRequest,
              env.v!,
              env.origin,
              senderId
            );
            if (why !== undefined) this.core.sets.failSet(set, why);
            if (set.failed !== undefined) throw new SetRefused(set.failed);
            continue;
          }
          if (env.op === 'remove' && it.decider === 'self') {
            const at = col.replica.rootStamp(env.id);
            // Not when the document was written again since.
            if (at && compareHLC(env.v!, at) > 0)
              this.core.removals.takeBelow(col, env.id, env.v!);
            if (set.failed !== undefined) throw new SetRefused(set.failed);
          }
          if (env.op === 'remove')
            it.preRecipients = this.core.routing.recipients(col, env.id);
          else if (env.op === 'move')
            it.preRecipients = this.core.routing.holders(col, env.id);
          const own = it.guarded && it.corrected;
          // A correction is the deciding peer's own write: fresh stamp, origin.
          it.v = own ? this.core.clock.tick() : env.v;
          const pre = col.replica.captureState(env.id);
          const preTomb = this.core.sets.tombPlace(env.id);
          it.queued = this.core.sets.txMark();
          const change = col.applyOp(
            env.op,
            env.id,
            env.path,
            data,
            it.v!,
            {
              origin: own ? this.core.id : env.origin,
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
            this.core.sets.runSetTaps(col, change);
          } catch (e) {
            if (it.guarded) this.core.sets.failSet(set, errMsg(e));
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
      if (!(e instanceof SetRefused)) this.core.sets.failSet(set, errMsg(e));
    } finally {
      this.core.sets.currentSet = outerSet;
    }
    if (set.failed !== undefined) {
      // With it goes what its taps wrote elsewhere.
      this.core.sets.failBatch(batch, set.failed);
      refuse(set.failed);
      return [];
    }

    // What this peer wrote along with the set (what a removal took, a place
    // it set right) goes on between the ops it belongs to: a document moved
    // out before its parent went must not seem to go with it.
    const queue = this.core.sets.txHold(batch.mark);
    for (const it of items) {
      const { col, env, data, corrected, change } = it;
      const lost = env.op === 'remove' && !change && col.replica.has(env.id);
      if (it.guarded)
        this.core.routing.sendTo(senderId, {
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
            ? {
                status: 'corrected' as const,
                ...this.core.endings.standing(col, env.id),
              }
            : {}),
        });
      if (!change) {
        if (it.provisional) this.core.places.unplace(env.id);
        if (env.op === 'remove')
          this.core.layering.layersBefore(senderId, col, env, it.preRecipients);
        else if (env.op === 'upsert')
          this.core.layering.layersAgain(col, env.id, senderId);
        // Written again since: its remover let go of all it knew of it,
        // the place too, which may be newer than that write.
        if (lost && this.core.routing.holders(col, env.id).includes(senderId))
          this.core.moves.sendWhole(env.id, senderId);
        this.answerUnacked(senderId, it);
        continue;
      }
      queue(it.queued ?? new Map());
      this.core.endings.startBeat();
      const fwd: OpEnvelope =
        it.guarded && corrected
          ? { ...env, data, v: it.v, origin: this.core.id, ack: undefined }
          : it.guarded
            ? { ...env, ack: undefined }
            : { ...env, data };
      if (it.fresh) this.core.layering.firm.add(fwd);
      // An unguarded op of the set (runtime) still goes on toward its own
      // decider.
      if (!it.guarded && it.decider !== 'self' && it.arrived.sig)
        this.passAsSent(senderId, col, fwd, it.arrived);
      this.core.routing.relay(
        col,
        fwd,
        senderId,
        it.preRecipients,
        it.guarded ? 'self' : it.decider
      );
      if (env.op === 'upsert') this.core.layering.layersAfter(col, env.id);
      if (it.fresh) this.tellParked(col, env.id);
      this.core.ordering.tellPlace(senderId, col, env);
      this.answerUnacked(senderId, it);
    }
    queue();
    return this.core.sets.closeBatch(batch);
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
      it.decider === 'self'
        ? this.core.ordering.settlePlace(col, it.env)
        : it.env;
    this.core.clock.observe(env.v!);
    if (env.at?.v) this.core.clock.observe(env.at.v);
    this.core.removals.noteUnder(env);
    this.core.ordering.noteSettled(env);
    if (env.at && !it.guarded)
      this.core.places.yieldMoves(env.id, env.at.parent);
    const hop =
      it.decider === 'self'
        ? undefined
        : this.core.homes.hopToward(it.decider, senderId);
    if (it.guarded && hop) return this.passOn(senderId, it, hop);
    if (hop && it.arrived.sig) this.passAsSent(senderId, col, env, it.arrived);
    if (env.op === 'restore') {
      // Only the home knows what comes back: it sends us the documents.
      if (it.provisional) this.core.places.unplace(env.id);
      return;
    }
    if (env.state) {
      const had = this.core.routing.holders(col, env.id);
      this.core.acks.takeState(senderId, col, env.id, {
        doc: data as Record<string, unknown>,
        root: env.v,
        paths: new Map(Object.entries(env.state)),
        place: env.at,
        tomb: undefined,
        ...this.core.layering.baseFrom(
          col,
          env.id,
          senderId,
          env.ch,
          env.by ?? env.origin
        ),
      });
      this.core.acks.owedDrops.delete(`${env.rtype}\0${env.id}`);
      // An unanswered removal of ours still hides it.
      if (it.provisional && !col.replica.has(env.id))
        this.core.places.unplace(env.id);
      return this.core.acks.restate(col, env.id, had, senderId);
    }
    if (
      env.op === 'remove' &&
      !it.guarded &&
      this.core.homes.homeOf(col.rtype, env.id) === this.core.id
    )
      this.core.removals.takeBelow(col, env.id, env.v!);
    const preRecipients =
      env.op === 'remove'
        ? this.core.routing.recipients(col, env.id)
        : env.op === 'move'
          ? this.core.routing.holders(col, env.id)
          : undefined;
    if (env.op === 'upsert')
      this.core.acks.owedDrops.delete(`${env.rtype}\0${env.id}`);
    const anew = !it.guarded && col.replica.isTombstoned(env.id);
    const fresh = env.op === 'upsert' && !col.replica.has(env.id);
    if (fresh && this.core.unitLegs.isStray(senderId, env)) {
      if (it.provisional) this.core.places.unplace(env.id);
      return;
    }
    const wasUnder = this.core.index.parentRefOf(env.id);
    const change = col.applyOp(
      env.op,
      env.id,
      env.path,
      data,
      env.v!,
      { origin: env.origin, channel: env.ch, via: senderId, by: env.by },
      env.at
    );
    if (change) this.core.endings.startBeat();
    if (!change) {
      if (it.provisional) this.core.places.unplace(env.id);
      if (env.op === 'remove')
        this.core.layering.layersBefore(senderId, col, env, preRecipients);
      if (env.op === 'move') this.core.unitLegs.movedInUnheld(senderId, env);
      // Its writer moved it on meanwhile, and still has to hear (noteSettled).
      if (isSettled(env.at) && col.replica.has(env.id))
        this.core.routing.relay(col, env, senderId, preRecipients, it.decider);
      // Not here (yet, or any more): its home may well have it.
      if (hop && cameFrom(senderId, env) && !col.replica.has(env.id)) {
        this.core.routing.towardDecider.set(env, hop);
        this.core.routing.deliver(env, new Set([hop]));
      }
      this.answerUnacked(senderId, it);
      return;
    }
    if (anew) this.shake(env.id);
    // Of one that isn't persisted, its home may not have heard yet, and says
    // what goes along: some of it may have been moved out there.
    if (
      env.op === 'remove' &&
      !it.guarded &&
      this.core.channels.get(env.ch)!.persisted
    )
      this.core.caches.forgetDocs(this.core.removals.unackedBelow(env.id), {
        except: senderId,
      });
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
    if (fresh) this.core.layering.firm.add(fwd);
    if (hop && it.arrived.sig) this.passAsSent(senderId, col, fwd, it.arrived);
    this.core.routing.relay(col, fwd, senderId, preRecipients, it.decider);
    if (env.op === 'upsert') this.core.layering.layersAfter(col, env.id);
    // Writes that came before the document count now, and nobody else has
    // them.
    if (
      fresh &&
      (col.replica.pathStampsOf(env.id) || this.placedSince(col, env))
    )
      this.core.acks.restate(col, env.id, undefined, senderId);
    // Nor has anyone what sat below it while it was away.
    if (fresh && !this.core.upstream)
      for (const d of this.core.removals.below(env.id))
        this.core.acks.restate(d.col, d.id);
    if (anew && change.op === 'upsert' && it.decider === 'self')
      this.placeAnew(col, env.id);
    if (it.decider === 'self') this.core.ordering.tellPlace(senderId, col, env);
    // (Below a parent we aren't shown, we can't tell which unit it is in.)
    const up = env.op === 'move' ? env.at?.parent?.rtype : undefined;
    if (
      up !== undefined &&
      this.core.access
        .receivedGrants()
        .some((g) => g.rights.read && g.types.includes(up)) &&
      this.core.unitLegs.isStray(senderId, env)
    )
      this.core.moves.forgetLeft(env.id, wasUnder);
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
      unplace: it.provisional || !this.core.index.has(env.id),
      preTomb: this.core.sets.tombPlace(env.id),
      write: {
        op: env.op,
        path: env.path,
        data: env.data,
        place: env.at,
        meta,
      },
    };
    this.core.routing.towardDecider.set(env, hop);
    this.passAsSent(senderId, col, env, it.arrived);
    if (
      env.op === 'restore' ||
      env.op === 'unsave' ||
      ((env.op === 'move' || env.op === 'upsert') &&
        this.placeWins(col, env) &&
        !this.standsHere(col, env.id, env.at!))
    ) {
      w.yielded = env.op !== 'restore';
      if (it.provisional) this.core.places.unplace(env.id);
      this.core.acks.forwardAck(env.ack!, w);
      return this.core.routing.deliver(env, new Set([hop]));
    }
    if (env.op === 'remove') {
      w.carried = this.core.removals.applyCarried(
        this.core.removals
          .below(env.id)
          .reverse()
          .map((d) => ({ op: 'remove' as const, ...d })),
        v,
        env.origin,
        { except: senderId }
      );
      for (const e of w.carried)
        this.core.safeTaps(e.col, {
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
        ? this.core.routing.recipients(col, env.id)
        : env.op === 'move'
          ? this.core.routing.holders(col, env.id)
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
    w.shown = [...(before ?? []), ...this.core.routing.holders(col, env.id)];
    this.core.acks.forwardAck(env.ack!, w);
    if (!change) {
      if (it.provisional) this.core.places.unplace(env.id);
      return this.core.routing.deliver(env, new Set([hop]));
    }
    this.core.safeTaps(col, change);
    this.core.routing.relay(col, env, senderId, before, it.decider);
    if (env.op === 'upsert') this.core.layering.layersAfter(col, env.id);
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
    if (
      this.core.homes.isOwnParticipant(env.origin) &&
      this.core.keyBook.stateKey(env.origin)
    )
      this.core.keyBook.sendKeys();
    this.core.keyBook.asSent.set(env, {
      ...arrived,
      skew: col.cfg.clockFields
        ? this.core.timing.toLocalTime(senderId, arrived.skew ?? 0)
        : undefined,
    });
  }

  /** Could document `id` sit at `place` in the tree as it is here? */
  private standsHere(col: AnyCollection, id: string, place: Place): boolean {
    const p = place.parent;
    return (
      (!p || p.rtype === HOME_RTYPE || this.core.index.has(p.id)) &&
      this.core.places.placeRefusal(col, id, place, {
        decides: false,
        removed: this.core.places.isRemoved,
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
      !this.core.routes.isSibling(senderId) &&
      !this.core.access.ownsAgainst(senderId, parent) &&
      (this.core.access.isSourceFor(senderId, env.rtype, env.id) ||
        // Below something that is gone here, no grant covers it: where the
        // source has it counts.
        (!!parent &&
          this.core.homes.homeOf(env.rtype, env.id) === undefined &&
          this.core.access.isSourceFor(senderId, env.rtype, env.id, parent)))
    )
      return true;
    // It counts by the rights of who wrote it. A write to our home was signed
    // by them (unproven), unless its channel isn't signed: then it is taken at
    // its word, except what claims to be from one of our own participants and
    // came from elsewhere.
    if (
      senderId !== env.origin &&
      this.core.homes.isOwnParticipant(env.origin) &&
      !(env.ack
        ? this.core.homes.deciderFor(col, env.id) === 'self'
        : this.core.keyBook.isSigned(env) &&
          this.core.homes.homeKey(env.rtype, env.id) === this.core.id)
    )
      return false;
    // Grants: only its own participants issue for a home, and by what they hold
    // (applyTx, once what the write leaves is known).
    if (env.rtype === GRANT_RTYPE) {
      const at = exists
        ? this.core.homes.homeKey(env.rtype, env.id)
        : parent?.id;
      if (at !== this.core.id || participantServer(env.origin) !== this.core.id)
        return false;
      if (env.op === 'restore' || env.op === 'unsave') return false;
      if (env.op === 'upsert' && !env.path && !exists) return true;
    }
    const grants = this.core.access.grantsFor(env.origin);
    const can = (need: Right, channel?: string): boolean =>
      this.core.access.allows(grants, env.rtype, env.id, need, channel);
    if (env.op === 'unsave') return can('delete');
    // What isn't saved, its creator may take away again.
    if (env.op === 'remove')
      return can('delete') || col.replica.creatorOf(env.id)?.by === env.origin;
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
  canCreate(who: string, rtype: string, id: string, parentId: string): boolean {
    return this.core.access
      .grantsFor(who)
      .some((g) =>
        grantAllows(
          g,
          { rtype, id, parentId },
          'create',
          this.core.access.descFor(g)
        )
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

  /** Restate what stands for `id` after refusing a write others may already
   *  hold (one that came through a forwarder): the current document — or its
   *  removal — re-issued under a fresh stamp to every subscriber. */
  private issueCanonical(col: AnyCollection, id: string): void {
    if (!col.stores) return;
    const ch = col.baseOf(id);
    const doc = col.replica.raw(id);
    const op = doc === undefined ? 'remove' : 'upsert';
    const targets = new Set(this.core.routing.recipients(col, id));
    const v = this.core.clock.tick();
    const cur = col.replica.placeOf(id);
    const at = cur && { parent: cur.parent, order: cur.order, v };
    const c = col.replica.creatorOf(id);
    col.applyOp(
      op,
      id,
      undefined,
      doc,
      v,
      { origin: this.core.id, channel: ch, by: c?.by, via: c?.via },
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
      origin: this.core.id,
      by: c?.by,
      ch,
    };
    // Whatever channel they have it on.
    if (doc !== undefined && !this.core.channels.get(ch)!.persisted)
      env.state = {};
    this.core.layering.firm.add(env);
    this.core.routing.deliver(env, targets);
  }
}
