import type {
  LocalWrite,
  RemovedDoc,
  WriteHandle,
  WriteOutcome,
} from '../collection.js';
import type { Place } from '../containment.js';
import { HOME_RTYPE } from '../home.js';
import { withoutWrite } from '../replica.js';
import { SHARE_RTYPE } from '../share.js';
import {
  compareHLC,
  type HLC,
  type NodeRef,
  participantServer,
} from '../sync.js';
import type { OpEnvelope } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  OpenSet,
  RemovedTree,
  SetEntry,
  Waiting,
} from './types.js';
import { done, isFieldWrite, isStamp, removalKey, uuid } from './util.js';

/** Removing subtrees, taking that back, and restoring them. */
export class Removals {
  constructor(private readonly core: Core) {}

  /** Subtrees whose removal this peer decided, by their root's id and the
   *  removal's stamp (see removalKey): the persisted documents as they were,
   *  for `restore` (undo). In memory only, oldest dropped first. */
  readonly removedTrees = new Map<string, RemovedTree>();
  /** What `removedTrees` holds, by document. */
  readonly removedBodies = new Map<string, Set<RemovedDoc>>();

  //
  // A removal takes everything below the document. The writer sends one op;
  // the home expands it to every document below, whatever its channel and
  // whether or not the remover could see it, children first, and sends each
  // subscriber the removals of what it was served. The writer, and a server
  // that passes the write on, take what they hold at once and put it back if
  // the home refuses. An undo asks the home to bring the subtree back.

  /** What sits below `id`, parents first. Not below a share document: what
   *  another home shares with this peer is only cached here. */
  below(id: string): { col: AnyCollection; id: string }[] {
    const out: { col: AnyCollection; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string[]): void => {
      const next: string[] = [];
      for (const p of from) {
        if (this.core.index.rtypeOf(p) === SHARE_RTYPE) continue;
        for (const c of this.core.index.childrenOf(p)) {
          if (seen.has(c)) continue;
          seen.add(c);
          next.push(c);
          const col = this.core.collections.get(this.core.index.rtypeOf(c)!);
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
  unackedBelow(id: string): { rtype: string; id: string }[] {
    const out: { rtype: string; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string): void => {
      for (const c of this.core.index.childrenOf(from)) {
        const col = this.core.collections.get(this.core.index.rtypeOf(c) ?? '');
        if (seen.has(c) || !col?.stores) continue;
        if (this.core.channels.get(col.baseOf(c))?.persisted) continue;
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
  restBelow(id: string): { rtype: string; id: string }[] {
    if (this.core.index.has(id)) return this.unackedBelow(id);
    const out: { rtype: string; id: string }[] = [];
    const seen = new Set([id]);
    const walk = (from: string): void => {
      for (const c of this.core.index.childrenOf(from)) {
        const col = this.core.collections.get(this.core.index.rtypeOf(c) ?? '');
        // What waits says itself where it and all below it go.
        if (seen.has(c) || !col || this.core.caches.isWaitedOn(col, c))
          continue;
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
  removedDocs(col: AnyCollection, id: string): RemovedDoc[] {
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
    this.core.sets.currentSet?.kept.push(key);
    for (const d of tree.docs) {
      const same = this.removedBodies.get(d.id);
      if (same) same.add(d);
      else this.removedBodies.set(d.id, new Set([d]));
      this.core.mailing.noteBlobs(d.rtype, d.id);
    }
    if (trees.size > (this.core.cfg.undo?.keepRemoved ?? 1000))
      this.dropRemoved(trees.keys().next().value!);
  }

  dropRemoved(key: string): void {
    const docs = this.removedTrees.get(key)?.docs ?? [];
    this.removedTrees.delete(key);
    for (const d of docs) {
      const same = this.removedBodies.get(d.id);
      same?.delete(d);
      if (!same?.size) this.removedBodies.delete(d.id);
      this.core.mailing.noteBlobs(d.rtype, d.id);
    }
  }

  /** This peer decided to remove `id`: keep the subtree for an undo, and
   *  remove what sits below, as part of the open set. */
  takeBelow(col: AnyCollection, id: string, v: HLC): void {
    const docs = this.removedDocs(col, id);
    const spot = this.core.ordering.spotOf(col.rtype, id);
    if (spot && docs[0]?.id === id) {
      const partial =
        this.core.lazyState.active && !this.core.lazyState.isComplete(id);
      this.keepRemoved(removalKey(id, v), { spot, docs, partial });
    }
    const outer = this.removal;
    this.removal = { id, v };
    try {
      for (const d of this.below(id).reverse()) {
        this.core.writes.localWrite(d.col, {
          op: 'remove',
          id: d.id,
          channel: d.col.baseOf(d.id),
          undo: false,
          partOf: {},
        });
        if (this.core.sets.currentSet?.failed !== undefined) return;
      }
    } finally {
      this.removal = outer;
    }
  }

  /** The removal whose documents are being removed (`takeBelow`). */
  removal: { id: string; v: HLC } | undefined;

  /** Have the storage say what a removal took, for an undo, if it may know
   *  more than this peer has in memory. */
  recall(ref: NodeRef, v: unknown): Promise<void> | undefined {
    const { loader } = this.core.cfg;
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
        await this.core.loading.lazyFind([parent.rtype], parent.id);
    };
    return run();
  }

  /** Bring a removed subtree back, as part of the open set: its root at
   *  `at`. What exists again by now, and what sat below something that can't
   *  come back, stays out. */
  bringBack(docs: readonly RemovedDoc[], at: Place, v?: HLC): void {
    for (const [i, d] of docs.entries()) {
      const col = this.core.collections.get(d.rtype);
      if (!col?.stores || col.replica.has(d.id)) continue;
      if (this.core.index.clash(d.rtype, d.id) !== undefined) continue;
      const place = i === 0 ? at : d.place;
      if (i > 0 && !this.core.index.has(place.parent?.id ?? '')) continue;
      this.core.writes.localWrite(col, {
        op: 'upsert',
        id: d.id,
        data: d.doc,
        channel: col.order.main!,
        place: { parent: place.parent, order: place.order },
        undo: false,
        partOf: { v },
      });
      if (this.core.sets.currentSet?.failed !== undefined) return;
    }
  }

  /** The stamp of a write that is part of another: that one's `v`, unless
   *  the document (or its tombstone) carries a newer one. */
  partStamp(col: AnyCollection, id: string, v?: HLC): HLC {
    const cur = col.replica.newestStamp(id);
    return v && (!cur || compareHLC(v, cur) > 0) ? v : this.core.clock.tick();
  }

  /** Apply what a removal takes along (or a restore brings back) ahead of
   *  the home's word, telling our own subscribers. */
  applyCarried(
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
        unplace: !this.core.index.has(id),
        preTomb: this.core.sets.tombPlace(id),
        stamp: v,
      };
      const before = this.core.routing.holders(col, id);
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
      if (!this.core.upstream) {
        const env = {
          ...this.core.routing.snapshotEnv(col, op, id, doc, v, origin),
          ch: channel,
          at: place,
        };
        opts.envs?.add(env);
        const to = new Set(
          op === 'remove' ? before : this.core.routing.holders(col, id)
        );
        to.delete(origin);
        if (opts.except) to.delete(opts.except);
        this.core.routing.deliver(env, to);
      }
      return [entry];
    });
  }

  /** The home refused a removal or a restore: undo what `applyCarried` did,
   *  unless something newer was written since. Returns what was put back. */
  revertCarried(carried: readonly SetEntry[]): SetEntry[] {
    const out: SetEntry[] = [];
    for (const e of [...carried].reverse()) {
      if (!e.stamp) continue;
      const pre = this.takeOut(e, e.stamp);
      if (!pre) continue;
      this.core.sets.restoreEntry({ ...e, pre });
      for (const u of e.under ?? []) {
        if (u.op === 'layer') {
          this.core.layering.applyLayerEnv(e.col, u);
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
        if (change) this.core.safeTaps(e.col, change);
      }
      out.push(e);
    }
    return out;
  }

  /** The write `e`, stamped `stamp`, is taken back: the state the document
   *  goes to, or undefined when nothing of it is left there. Unanswered
   *  writes made on top of it no longer go back to what it wrote. */
  takeOut(
    e: Pick<SetEntry, 'col' | 'id' | 'pre' | 'unplace' | 'preTomb' | 'under'>,
    stamp: HLC
  ): SetEntry['pre'] | undefined {
    const waiting = this.core.acks
      .waiting()
      .flatMap((p) => [p, ...(p.carried ?? [])]);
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
  noteUnder(env: OpEnvelope): void {
    const v = env.at?.v ?? env.v;
    for (const w of this.core.acks.waiting()) {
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
  showSpared(id: string, carried: readonly SetEntry[]): SetEntry[] {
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
      if (p.rtype === HOME_RTYPE || this.core.index.has(p.id)) {
        show.push(e);
        continue;
      }
      const other = this.core.acks
        .waiting()
        .find(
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
  takeBack(p: Waiting, at?: Place, except?: string): () => void {
    // What a removal took along is listed children first; they are told of a
    // document after the one it sits under.
    const all = [p, ...[...(p.carried ?? [])].reverse()].map((e) => ({
      col: e.col,
      id: e.id,
      had: [...this.core.routing.holders(e.col, e.id), ...(e.shown ?? [])],
      // Its writer goes back to what it had: not what came since.
      except:
        !('write' in e) && (e.under?.length || e.rebased) ? undefined : except,
    }));
    this.core.acks.revertPending(p, at);
    this.revertCarried(p.carried ?? []);
    return () => {
      for (const e of all) this.core.acks.restate(e.col, e.id, e.had, e.except);
      if (p.write.op !== 'remove' || this.core.upstream) return;
      // What came below them while they were away, nobody has.
      const known = new Set(all.map((e) => e.id));
      for (const { col, id } of this.below(p.id))
        if (!known.has(id)) this.core.acks.restate(col, id);
    };
  }

  /** A `restore` this peer issues (undo of a removal), its place checked. */
  writeRestore(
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
    if (!this.core.homes.hopToward(decider)) return reject('authority-offline');
    const server = participantServer(decider);
    const grants = this.core.access
      .receivedGrants()
      .filter((g) => g.issuer === decider || g.issuer === server);
    if (!this.core.access.allows(grants, col.rtype, w.id, 'create'))
      return reject('denied');
    const v = this.core.clock.tick();
    const opId = uuid();
    const env = this.core.routing.envelope(col, w, v, opId);
    set.envs.add(env);
    const hop = this.core.homes.hopToward(decider)!;
    this.core.routing.towardDecider.set(env, hop);
    this.core.routing.deliver(env, new Set([hop]));
    unplace();
    // Shown here at once as this peer knew it, a hair older than the home's
    // answer, which stamps the root `v` and may know more.
    const mine = { ...v, n: '' };
    const carried = this.applyCarried(
      (w.docs ?? []).flatMap((d, i) => {
        const c = this.core.collections.get(d.rtype);
        if (!c || c.replica.has(d.id) || this.core.index.clash(d.rtype, d.id))
          return [];
        const place = i === 0 ? w.place! : d.place;
        return [{ op: 'upsert' as const, col: c, id: d.id, doc: d.doc, place }];
      }),
      mine,
      this.core.id,
      { envs: set.envs }
    );
    const [root, ...rest] = carried;
    if (!root) return reject('not-restorable');
    set.entries.push({ ...root, opId }, ...rest);
    return {
      ack: this.core.acks.awaitAck(opId, {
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
          meta: { origin: this.core.id, channel: w.channel },
        },
      }),
    };
  }
}
