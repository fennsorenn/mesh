import type { ChannelProps } from '../channels.js';
import type {
  Collection,
  LocalWrite,
  ValidateContext,
  WriteHandle,
  WriteOutcome,
} from '../collection.js';
import type { Place } from '../containment.js';
import { GRANT_RTYPE, type GrantDoc } from '../grant.js';
import { withoutParents } from '../parentSlot.js';
import {
  deepEqual,
  deletePath,
  type FieldWrite,
  fieldWrites,
  flattenToLeaves,
  setPath,
} from '../paths.js';
import type { AppliedChange } from '../replica.js';
import { roundFloats } from '../shapes.js';
import { SHARE_RTYPE } from '../share.js';
import type { HLC, NodeRef } from '../sync.js';
import type { DocOp, UnsaveRequest } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection, OpenSet, SetEntry } from './types.js';
import {
  CLOSED,
  done,
  errMsg,
  isObject,
  makeUndoEntry,
  uuid,
  wholeWrites,
} from './util.js';

/** Writes made on this peer. */
export class Writes {
  constructor(private readonly core: Core) {}

  /** PeerCore: what taps are told beside a change (see AppliedChange). */
  forTaps(c: AppliedChange<any>): Partial<AppliedChange<any>> {
    if (c.op === 'remove')
      return c.dropped || c.tombstoneCleared || c.cached || !c.v
        ? {}
        : { removal: this.core.removals.removal ?? { id: c.id, v: c.v } };
    if (this.core.homes.homeKey(c.rtype, c.id) === this.core.id) return {};
    const share = [...this.core.index.chain(c.id)].find(
      (id) => this.core.index.rtypeOf(id) === SHARE_RTYPE
    );
    return { cached: true, ...(share === undefined ? {} : { share }) };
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
    const v = this.core.clock.tick();
    if (decider === 'self') {
      const why = this.unsave(
        col,
        w.id,
        w.data as UnsaveRequest,
        v,
        this.core.id
      );
      if (why !== undefined) return reject(why);
      const outcome: WriteOutcome = { status: 'acked' };
      return {
        ack: new Promise((resolve) => set.settles.push({ resolve, outcome })),
      };
    }
    const hop = this.core.homes.hopToward(decider);
    if (!hop) return reject('authority-offline');
    if (!this.core.access.grantorOfWrite(decider, col.rtype, w.id))
      return reject('denied');
    const opId = uuid();
    const env = this.core.routing.envelope(col, w, v, opId);
    set.envs.add(env);
    this.core.routing.towardDecider.set(env, hop);
    this.core.routing.deliver(env, new Set([hop]));
    const pre = col.replica.captureState(w.id);
    set.entries.push({ col, id: w.id, pre, channel: w.channel, opId });
    return {
      ack: this.core.acks.awaitAck(opId, {
        col,
        id: w.id,
        hop,
        stamp: v,
        pre,
        yielded: true,
        write: {
          op: 'unsave',
          data: w.data,
          meta: { origin: this.core.id, channel: w.channel },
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
    const props = this.core.channels.get(base);
    if (!props || props.local || !col.order.above(base, main))
      return 'malformed';
    const ends = props.endsWithWriter;
    const direct = this.core.links.has(by);
    if (ends && !former && by !== this.core.id && by !== origin && !direct) {
      // Its creator is gone, and it would have gone along.
      this.core.removals.takeBelow(col, id, v);
      this.localWrite(col, {
        op: 'remove',
        id,
        channel: main,
        undo: false,
        partOf: { v },
      });
      return this.core.sets.currentSet?.failed;
    }
    if (ends && this.core.removals.below(id).some((d) => d.col.isSaved(d.id)))
      return `parent-ends: '${id}' would go with its creator, and saved documents lie below it`;
    let writes = req.writes;
    const pre = col.replica.captureState(id);
    try {
      const checked =
        props.validated && writes.length
          ? this.checkWrite(col, 'fields', id, undefined, writes, origin, {
              doc: pre.doc,
              channel: main,
              parent: pre.place?.parent,
              decides: true,
              store: this.core.replicaView,
              afterCommit: (fn) => this.core.sets.currentSet?.after.push(fn),
            })
          : undefined;
      if (checked?.corrected) writes = fieldWrites(pre.doc, checked.data);
      this.core.sets.currentSet?.entries.push({ col, id, pre, channel: main });
      this.unstored(col, id, main, origin);
    } catch (e) {
      return errMsg(e);
    }
    const at = this.core.now();
    const change = col.replica.unsave(
      id,
      former ?? {
        base,
        creator: {
          by,
          via:
            by === this.core.id
              ? undefined
              : by === origin
                ? via
                : direct
                  ? by
                  : via,
          at,
        },
      },
      writes,
      v,
      { origin, channel: base }
    );
    if (change) this.core.sets.notifyLater(() => col.notify(change));
    this.core.endings.startBeat();
    this.core.sets.afterCommit(() => {
      // Who asked has it with the answer: again, it would undo what came since.
      for (const p of this.core.routing.holders(col, id))
        if (p !== via) this.core.acks.sendState(col, id, p);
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
    this.core.sets.runSetTaps(col, {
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
    base: {
      doc: unknown;
      hydrate?: boolean;
      prevParent?: NodeRef | null;
    } & Pick<
      ValidateContext<Record<string, unknown>>,
      'channel' | 'parent' | 'decides' | 'store' | 'afterCommit'
    >
  ): { data: unknown; corrected: boolean } | undefined {
    // A write this peer decides is never decided on what isn't loaded (a
    // loader's own puts excepted: they are what loading is).
    if (base.decides && !base.hydrate && this.core.lazyState.active) {
      const why = this.core.lazyState.refusal(
        col.rtype,
        id,
        op === 'upsert' && !path
      );
      if (why) throw why;
      base = { ...base, store: this.core.lazyState.guard(base.store) };
    }
    if (!wholeWrites(op, path, data).every(isObject))
      throw new Error(`malformed: ${col.rtype} '${id}' is to be an object`);
    if (!col.cfg.validate) return undefined;
    const cur = base.doc;
    const candidate = this.composeCandidate(col, op, id, path, data, cur);
    if (candidate === undefined) return undefined;
    if (col.rtype === GRANT_RTYPE && base.decides && !base.hydrate) {
      const why = this.core.granting.grantRefusal(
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
        channel: base.channel,
        parent: base.parent,
        prevParent: base.prevParent,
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

  localWrite<T extends object>(c: Collection<T>, w: LocalWrite): WriteHandle {
    const col = c as unknown as AnyCollection;
    // Where a document in it sat when it was read is not part of it.
    const data = withoutParents(w.data);
    if (data !== w.data) w = { ...w, data };
    // A commit clears the previews it lands on, here at once. If it is
    // refused, everyone else has to hear that they are over.
    const ends = this.core.layering.ownPreviews(col, w);
    this.core.sets.warnUnbatched(col.rtype, w);
    const h = this.write(col, w);
    if (w.op === 'upsert' || w.op === 'move' || w.op === 'restore')
      this.core.sets.afterTx(() =>
        this.core.unitLegs.keepWritten(col.rtype, w)
      );
    const out = !ends.length
      ? h
      : {
          ack: h.ack.then((o) => {
            if (o.status === 'rejected' || o.status === 'reverted')
              this.core.layering.endPreviews(col, w.id, ends);
            return o;
          }),
        };
    if (!w.partOf && !w.quiet)
      this.core.sets.watch(out, this.core.sets.infoOf(col.rtype, w));
    return out;
  }

  private write(col: AnyCollection, w: LocalWrite): WriteHandle {
    let ch = this.core.channels.get(w.channel);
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
        ch = this.core.channels.get(base)!;
      } else if (col.order.above(w.channel, base))
        return this.core.layering.writeLayer(col, w);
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
    const meta = {
      origin: this.core.id,
      channel: w.channel,
      hydrate: !!w.hydrateV,
    };

    // A guarded write is always part of a set: its own, if none is open.
    const guarded = ch.persisted && !w.hydrateV;
    // A write this peer decides waits for what it needs loaded (lazy.ts).
    // Inside an open set it can't wait: what isn't loaded is refused there
    // (checkWrite), so code writing in a set ensures first.
    if (guarded && !this.core.sets.currentSet && this.core.lazyState.active) {
      const { before, after, at = 'end' } = w.at ?? {};
      // Behind one that waits and is about the same documents.
      const { parent } = w.at ?? w.place ?? {};
      const first = [w.id, parent?.id, before, after].flatMap(
        (id) =>
          (id !== undefined && this.core.loading.writesWaiting.get(id)) || []
      );
      if (first.length && !w.queued)
        return this.waits(
          w.id,
          Promise.all(first).then(() =>
            this.core.closed
              ? CLOSED
              : this.write(col, { ...w, queued: true }).ack
          )
        );
      const wait = w.loaded
        ? undefined
        : this.core.loading.lazyWait(
            col,
            w,
            (w.at ?? w.place)?.parent ??
              this.core.index.parentRefOf(before ?? after ?? '') ??
              (w.op === 'upsert' && !w.path && !this.core.index.has(w.id)
                ? this.core.ordering.defaultParent(col.rtype)
                : undefined),
            w.place
              ? w.place.where
              : before !== undefined
                ? { before }
                : after !== undefined
                  ? { after }
                  : w.at || !this.core.index.has(w.id)
                    ? at
                    : undefined
          );
      if (wait) {
        const again = async (done?: () => void): Promise<WriteOutcome> => {
          // (Its storage may be closed, too.)
          if (this.core.closed) return CLOSED;
          try {
            return this.write(col, { ...w, queued: true, loaded: true }).ack;
          } finally {
            done?.();
          }
        };
        return this.waits(
          w.id,
          wait.then(again, () => again())
        );
      }
    }
    if (guarded && !this.core.sets.currentSet)
      return this.core.sets.runLocalSet(() =>
        this.writeStamped(col, ch, w, meta)
      );
    return this.writeStamped(col, ch, w, meta);
  }

  /** The write to `id` that `ack` is the end of waits for something: later ones
   *  about the document go behind it. */
  private waits(id: string, ack: Promise<WriteOutcome>): WriteHandle {
    const over = ack.then(
      () => {},
      () => {}
    );
    this.core.loading.writesWaiting.set(id, over);
    void over.then(() => {
      if (this.core.loading.writesWaiting.get(id) === over)
        this.core.loading.writesWaiting.delete(id);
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
    const outer = this.core.sets.currentSet;
    if (!outer || w.hydrateV || (!ch.persisted && !w.partOf))
      return this.writeInSet(col, ch, w, meta);
    const { batch } = outer;
    // (What a write takes along is part of one this peer decides.)
    const to = w.partOf
      ? { part: this.core.sets.partOfHome(batch, 'self'), lost: false }
      : this.core.sets.partFor(batch, col, w);
    if ('refused' in to)
      return done({ status: 'rejected', reason: to.refused });
    const { part, lost } = to;
    if (this.core.history.replaying?.entry)
      part.replayed.add(this.core.history.replaying.entry);
    this.core.sets.currentSet = part;
    try {
      const h = this.writeInSet(col, ch, w, meta);
      if (lost && part.failed !== undefined)
        this.core.sets.failBatch(batch, part.failed);
      return h;
    } finally {
      this.core.sets.currentSet = outer;
    }
  }

  private writeInSet(
    col: AnyCollection,
    ch: ChannelProps,
    w: LocalWrite,
    meta: { origin: string; channel: string; hydrate: boolean }
  ): WriteHandle {
    const guarded = ch.persisted && !w.hydrateV;
    const set = guarded || w.partOf ? this.core.sets.currentSet : null;
    if (set?.failed !== undefined)
      return done({ status: 'rejected', reason: set.failed });

    // Where a whole document goes. A create isn't in the containment index
    // yet: placed now, so who decides it and the grant check can see where it
    // sits (applying indexes it for real).
    const fresh = !this.core.index.has(w.id);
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
          : this.core.ordering.resolvePlace(col, w);
      const why =
        'refused' in at
          ? at.refused
          : this.core.places.placeRefusal(
              col,
              w.id,
              at,
              w.hydrateV || (at === held && !promotes)
                ? undefined
                : {
                    decides: this.core.homes.deciderFor(col, w.id) === 'self',
                    removed: this.core.places.isRemoved,
                    base: w.channel,
                  }
            );
      if (why !== undefined) {
        // A refused write of a set refuses the set (see batch).
        if (set) this.core.sets.failSet(set, why);
        return done({ status: 'rejected', reason: why });
      }
      w = { ...w, place: at as Place };
      if (!col.replica.has(w.id))
        placed = this.core.places.placeUnstored(col.rtype, w.id, w.place!);
      // Settled here and now, unless another home decides.
      const { parent, order, where } = w.place!;
      if (where && this.core.homes.deciderFor(col, w.id) === 'self')
        w.place = { parent, order };
    }
    const unplace = () => {
      if (placed) this.core.places.indexRemove(w.id);
    };
    // A write that may bring a removed document back clears its recorded
    // place: kept to put back if the write is taken back.
    const preTomb = set ? this.core.sets.tombPlace(w.id) : undefined;
    const decider = this.core.homes.deciderFor(col, w.id);
    // A refused write of a set refuses the set (see batch).
    const reject = (reason: string, current?: unknown): WriteHandle => {
      unplace();
      if (set) this.core.sets.failSet(set, reason);
      return done(
        current === undefined
          ? { status: 'rejected', reason }
          : { status: 'rejected', reason, current }
      );
    };
    if (set) {
      if (set.decider !== decider)
        return reject(
          this.core.index.has(w.id)
            ? 'cross-home'
            : `not-found: ${col.rtype} '${w.id}'`
        );
    }
    if (w.op === 'restore')
      return this.core.removals.writeRestore(
        col,
        w,
        set!,
        decider,
        reject,
        unplace
      );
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
          this.core.id,
          {
            doc: col.replica.raw(w.id),
            channel: w.channel,
            parent: (w.place ?? col.replica.placeOf(w.id))?.parent,
            hydrate: !!w.hydrateV,
            decides: decider === 'self',
            store: this.core.replicaView,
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
    if (
      guarded &&
      (w.op === 'patch' || w.op === 'fields') &&
      !col.replica.has(w.id)
    )
      return reject(`not-found: ${col.rtype} '${w.id}'`);

    if (guarded && decider !== 'self') {
      const had = col.replica.has(w.id);
      if (!this.core.homes.hopToward(decider))
        return reject('authority-offline');
      // Nobody let us make this write: it would never leave this peer.
      // (Who issues a grant of our server, it decides by what we hold.)
      if (
        !this.core.access.grantorOfWrite(decider, col.rtype, w.id) &&
        !(col.rtype === GRANT_RTYPE && !had && decider === this.core.upstream)
      )
        return reject('denied', col.get(w.id));
    }

    // A removal takes what sits below along.
    const takes =
      w.op === 'remove' && !w.hydrateV && !w.partOf && col.replica.has(w.id);
    const docs = takes ? this.core.removals.removedDocs(col, w.id) : undefined;
    const removedFrom = takes
      ? this.core.ordering.spotOf(col.rtype, w.id)
      : undefined;
    const removal = takes ? this.core.clock.tick() : undefined;
    if (takes && decider === 'self') {
      // An unsaved one is no part of the set, which may be refused already:
      // nor is what goes with it.
      const outer = this.core.sets.currentSet;
      if (!set) this.core.sets.currentSet = null;
      try {
        this.core.removals.takeBelow(col, w.id, removal!);
      } finally {
        this.core.sets.currentSet = outer;
      }
      if (set?.failed !== undefined)
        return done({ status: 'rejected', reason: set.failed });
    }

    const pre = set ? col.replica.captureState(w.id) : undefined;
    const v =
      w.hydrateV ??
      (w.partOf
        ? this.core.removals.partStamp(col, w.id, w.partOf.v)
        : (removal ?? this.core.clock.tick()));
    const carried =
      takes && guarded && decider !== 'self'
        ? this.core.removals.applyCarried(
            this.core.removals
              .below(w.id)
              .reverse()
              .map((d) => ({ op: 'remove' as const, ...d })),
            v,
            this.core.id,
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
      this.core.history.replayMode === 'none' &&
      guarded;
    // Saving a document creates it, as far as undo goes.
    const before = loggable && !promotes ? col.replica.raw(w.id) : undefined;
    // Undone, it is unsaved again; one that was only shown until a commit took
    // its place (a preview) goes, like any created document.
    const wasUnsaved =
      promotes && !this.core.channels.get(base!)?.clearedByBase
        ? {
            base,
            by: col.replica.creatorOf(w.id)?.by ?? this.core.id,
            doc: col.replica.raw(w.id),
          }
        : undefined;
    const from =
      loggable && !promotes
        ? (removedFrom ?? this.core.ordering.spotOf(col.rtype, w.id))
        : undefined;

    // For removes, routing/ancestry must be resolved before the index entry dies.
    const preRecipients =
      w.op === 'remove'
        ? this.core.routing.recipients(col, w.id)
        : w.op === 'move'
          ? this.core.routing.holders(col, w.id)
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
          {
            doc: col.replica.raw(w.id),
            spot: this.core.ordering.spotOf(col.rtype, w.id),
          }
        )
      : undefined;
    if (undoEntry && wasUnsaved) undoEntry.unsaved = wasUnsaved;
    if (undoEntry && takes) Object.assign(undoEntry, { docs, removal: v });
    // Bound now, not at push time: with a remote decider the entry is logged
    // on ack, by which point the batch has long since closed.
    const undoGroup = undoEntry ? this.core.sets.currentGroup : null;

    const opId = guarded && decider !== 'self' ? uuid() : undefined;
    const env = this.core.routing.envelope(col, { ...w, data }, v, opId);
    set?.envs.add(env);
    if (base === undefined && w.op === 'upsert')
      this.core.layering.firm.add(env);
    if (!isLocal) this.core.routing.fanout(col, env, preRecipients, decider);
    this.core.endings.startBeat();
    if (decider === 'self' && change.op === 'upsert' && pre && !pre.doc) {
      this.core.layering.layersAfter(col, w.id);
      this.core.incoming.tellParked(col, w.id);
    }

    if (!set) {
      // Hydrate or runtime: in as applied, not part of a set's decision.
      for (const f of after) this.core.sets.runAfter(f);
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
        this.core.sets.runSetTaps(col, change);
      } catch (e) {
        this.core.sets.failSet(set, errMsg(e));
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
        ? { status: 'corrected', value: col.handed(w.id, data) }
        : { status: 'acked' };
      const ack = new Promise<WriteOutcome>((resolve) =>
        set.settles.push({ resolve, outcome, undo: undoEntry, undoGroup })
      );
      return { ack };
    }

    // Remote decider: register the pending guarded write. The undo entry
    // rides the pending record — pushed only once the decider confirms.
    return {
      ack: this.core.acks.awaitAck(opId!, {
        col,
        id: w.id,
        hop: this.core.homes.hopToward(decider)!,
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
}
