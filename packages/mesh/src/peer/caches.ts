import { HOME_RTYPE } from '../home.js';
import { pathAtOrAbove } from '../paths.js';
import { compareHLC, type HLC } from '../sync.js';
import type { DropMsg, SnapshotDoc, SnapshotScope, SubScope } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection, Waiting } from './types.js';

/** Forgetting what nobody vouches for any more. */
export class Caches {
  constructor(private readonly core: Core) {}

  /** What is where a snapshot of `sub` is complete only by a move its home
   *  hasn't answered: that the snapshot lacks it says nothing about it. */
  movedInto(sub: SubScope, scopes: readonly SnapshotScope[]): string[] {
    return this.core.places.waitingMoves().flatMap((w) => {
      const from = w.pre.place?.parent;
      if (!from) return [];
      const { rtype, id } = from;
      const wasIn =
        this.core.inScopes(rtype, id, scopes) &&
        this.core.selects({ ...sub, types: [rtype] }, rtype, id, true);
      return wasIn ? [] : [w.id];
    });
  }

  /** Writes of ours awaiting their decider's ack (`rtype\0id`): our own, and
   *  those we forwarded for a writer. */
  pendingKeys(): Set<string> {
    const out = new Set<string>();
    for (const p of this.core.acks.pendingAcks.values())
      out.add(`${p.col.rtype}\0${p.id}`);
    for (const f of this.core.acks.forwardedAcks.values())
      if (!f.expired) out.add(`${f.col.rtype}\0${f.id}`);
    return out;
  }

  /** Does a write to (col, id) wait for its answer: of its own, or a removal
   *  or restore of something above? */
  isWaitedOn(col: AnyCollection, id: string): boolean {
    return this.core.acks
      .waiting()
      .some((w) =>
        [w, ...(w.carried ?? [])].some((e) => e.id === id && e.col === col)
      );
  }

  /** The unanswered removal that hides (col, id) here. */
  hiddenBy(col: AnyCollection, id: string): Waiting | undefined {
    return this.core.acks
      .waiting()
      .find(
        (w) =>
          w.write.op === 'remove' &&
          !w.yielded &&
          [w, ...(w.carried ?? [])].some((e) => e.id === id && e.col === col)
      );
  }

  /** Does this peer hold (col, id) for itself, whatever any source says:
   *  it is the home, or a write of ours to it is pending? */
  isKept(
    col: AnyCollection,
    id: string,
    pending: Set<string> = this.pendingKeys()
  ): boolean {
    if (pending.has(`${col.rtype}\0${id}`)) return true;
    return this.core.homes.homeKey(col.rtype, id) === this.core.id;
  }

  /** Is something in our copy of snapshot document `d` (the document, a
   *  field, its place) stamped newer than there? */
  heldIsNewer(col: AnyCollection, d: SnapshotDoc): boolean {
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
  forgetDocs(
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
      const col = this.core.collections.get(rtype);
      if (!col?.stores) return;
      if (!col.replica.has(id) && !col.replica.isTombstoned(id)) return;
      if (!opts.all && this.isKept(col, id, pending)) return;
      if (opts.filter && !opts.filter(col, id)) return;
      const depth = col.replica.has(id)
        ? col.ancestorChain(id).length
        : (this.core.homes.tombChains.get(id)?.length ?? 1);
      picked.push({ col, id, depth });
    };
    for (const { rtype, id } of keys) {
      if (opts.expand) {
        for (const d of this.core.sets.postOrder(id)) {
          const t = this.core.index.rtypeOf(d);
          if (t !== undefined) add(t, d);
        }
        for (const [tid, chain] of this.core.homes.tombChains)
          if (chain.slice(1).includes(id)) {
            const t = [...this.core.collections.values()].find((c) =>
              c.replica.isTombstoned(tid)
            )?.rtype;
            if (t !== undefined) add(t, tid);
          }
      }
      add(rtype, id);
    }
    // Nobody but us knows of these.
    for (const { id } of [...picked])
      for (const d of this.core.removals.below(id))
        if (this.core.layering.isLocal(d.col, d.id)) add(d.col.rtype, d.id);
    if (!picked.length) return;
    // Children before parents.
    picked.sort((a, b) => b.depth - a.depth);
    // Told before they go: who was served each is read off the index.
    this.announceDrops(picked, opts.except);
    for (const { col, id } of picked) {
      col.forgetLocal(id, {
        origin: opts.origin ?? this.core.id,
        channel: col.baseOf(id),
      });
      this.core.homes.noteHome(id, this.core.homes.tombHomes.get(id));
      this.core.homes.tombChains.delete(id);
      this.core.homes.tombHomes.delete(id);
    }
  }

  /** Tell each subscriber of ours that was served one of `docs` (but
   *  `except`) that we no longer hold it (DropMsg). An endpoint (a tab)
   *  relays nothing. */
  announceDrops(
    docs: readonly { col: AnyCollection; id: string }[],
    except?: string
  ): void {
    if (this.core.upstream || !docs.length) return;
    for (const [peer, subs] of this.core.serving.inSubs) {
      if (peer === except || !this.core.links.has(peer)) continue;
      const out = docs
        .filter(
          ({ col, id }) =>
            !this.core.layering.isLocal(col, id) &&
            subs.some((s) => this.core.selects(s.sub, col.rtype, id, true)) &&
            this.core.access.readable(peer, col.rtype, id)
        )
        .map(({ col, id }) => ({ rtype: col.rtype, id }));
      for (const { id } of out) this.core.incoming.shake(id);
      if (out.length)
        this.core.routing.transmit(peer, { t: 'drop', docs: out });
    }
  }

  /** A source of ours stopped holding documents (see DropMsg), or serving
   *  them to us (they moved): forget those one of our subscriptions to it
   *  selects, or that none selects any more, unless we keep them for
   *  ourselves or an active subscription to their home itself serves them.
   *  A document already gone here still has its tombstone cleared. */
  handleDrop(from: string, msg: DropMsg): void {
    if (!Array.isArray(msg.docs)) return;
    const legs = [...this.core.subs.outSubs.values()].filter(
      (l) => l.peer === from
    );
    if (!legs.length) return;
    const covered = this.core.subs.coveredNow();
    const out: { rtype: string; id: string }[] = [];
    for (const d of msg.docs) {
      if (!d || typeof d.rtype !== 'string' || typeof d.id !== 'string')
        continue;
      const col = this.core.collections.get(d.rtype);
      if (!col?.stores || !this.core.access.maySay(from, { ...d, origin: '' }))
        continue;
      if (msg.refused) {
        if (!this.pendingKeys().has(`${d.rtype}\0${d.id}`))
          out.push(...this.core.removals.restBelow(d.id));
        if (!col.replica.has(d.id)) {
          if (!this.isWaitedOn(col, d.id)) col.replica.unparkAll(d.id);
          continue;
        }
      }
      const selected = legs.some((l) =>
        this.core.selects(l.sub, d.rtype, d.id, true)
      );
      // Moved out of what we subscribe to: nothing else covers it either.
      if (!selected && covered(d.rtype, d.id)) continue;
      // Once our own writes to it are answered.
      if (this.pendingKeys().has(`${d.rtype}\0${d.id}`)) {
        this.core.acks.owedDrops.set(
          `${d.rtype}\0${d.id}`,
          msg.refused ? 'gone' : 'unserved'
        );
        continue;
      }
      const home = this.core.homes.homeKey(d.rtype, d.id);
      if (
        home !== undefined &&
        home !== from &&
        this.core.serving.servedBy(home, col, d.id)
      )
        continue;
      out.push({ rtype: d.rtype, id: d.id });
    }
    if (out.length) {
      this.forgetDocs(out, { except: from, origin: from });
      // What we wrote below one meanwhile (without an ack) left with it.
      const still = this.core.subs.coveredNow();
      const left = out
        .filter((d) => !this.core.index.has(d.id))
        .flatMap((d) => this.core.removals.unackedBelow(d.id))
        .filter((d) => !still(d.rtype, d.id));
      if (left.length) this.forgetDocs(left, { origin: from });
      this.core.comparing.forgetLeftBelow(out, from);
    }
    if (msg.refused)
      for (const d of msg.docs)
        if (!this.core.index.has(d.id)) this.core.places.yieldMovesInto(d.id);
  }

  /** The link to participant `tab` dropped: a cache of its home (a
   *  short-lived one) goes. Its own server forgets the whole tree and tells
   *  its subscribers; any other peer keeps what an active subscription to
   *  someone else still serves — that peer tells it when it goes. */
  forgetShortLivedHome(tab: string): void {
    const had = this.core.granting.tabHomes.get(tab);
    if (had) {
      this.core.granting.tabHomes.delete(tab);
      for (const leg of [...had.legs.values()])
        this.core.subs.dropLeg(leg, false);
    }
    const own = this.core.homes.isOwnParticipant(tab);
    this.forgetDocs([{ rtype: HOME_RTYPE, id: tab }], {
      expand: true,
      filter: own
        ? undefined
        : (col, id) =>
            ![...this.core.subs.outSubs.values()].some(
              (leg) =>
                leg.peer !== tab &&
                leg.status === 'active' &&
                this.core.selects(leg.sub, col.rtype, id, true)
            ),
    });
  }
}
