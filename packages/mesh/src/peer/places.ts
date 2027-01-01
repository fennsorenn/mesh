import { idInUse, type Place, type TreeApi } from '../containment.js';
import { HOME_RTYPE } from '../home.js';
import { SHARE_RTYPE } from '../share.js';
import type { NodeRef } from '../sync.js';
import type { Core } from './core.js';
import type { AnyCollection, LivePlaces, Waiting } from './types.js';

/** The tree of what is held: placing documents, and giving way to what the home says. */
export class Places {
  constructor(private readonly core: Core) {}

  /** Where documents sit (see TreeApi). */
  readonly tree: TreeApi = {
    parentOf: (id) => this.core.index.parentRefOf(id) ?? null,
    children: (id, rtype) => this.refs(this.core.index.childrenOf(id, rtype)),
    subtree: (id) => this.refs(this.core.index.subtree(id)),
    ancestors: (id) => {
      const out: NodeRef[] = [];
      const seen = new Set([id]);
      for (
        let p = this.core.index.parentRefOf(id);
        p && !seen.has(p.id);
        p = this.core.index.parentRefOf(p.id)
      ) {
        seen.add(p.id);
        out.push(p);
      }
      return out;
    },
    isDescendant: (id, ancestorId) =>
      this.core.index.isDescendant('', id, ancestorId),
  };

  refs(ids: string[]): NodeRef[] {
    return ids.map((id) => ({ rtype: this.core.index.rtypeOf(id)!, id }));
  }

  idClash(rtype: string, id: string): string | undefined {
    return this.core.index.clash(rtype, id);
  }

  /** Document `id` is to come back here (its removal was refused, say), but
   *  one of another type took its id meanwhile, in another home: it stays away,
   *  like any document whose id clashes. */
  idTaken(col: AnyCollection, id: string, origin: string): boolean {
    const other = this.core.index.clash(col.rtype, id);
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
  yieldId(
    senderId: string,
    rtype: string,
    id: string,
    parent: NodeRef | null | undefined
  ): void {
    const other = this.core.index.clash(rtype, id);
    const col =
      other === undefined ? undefined : this.core.collections.get(other);
    if (!col || !parent) return;
    const home = this.core.homes.homeKey(col.rtype, id);
    if (home === undefined || home === this.core.id) return;
    if (home !== this.core.homes.homeKey(parent.rtype, parent.id)) return;
    if (this.core.homes.hopToward(home) !== senderId) return;
    this.core.caches.announceDrops([{ col, id }], senderId);
    col.forgetLocal(id, { origin: senderId, channel: col.baseOf(id) });
    // Should the home accept ours after all (it removed its own meanwhile),
    // the ack brings it back.
    for (const p of this.core.acks.pendingAcks.values())
      if (p.col === col && p.id === id) p.yielded = true;
  }

  /** `id` goes (the home says so, or a write of ours is taken back) below a
   *  document that an unanswered move of ours, or one we passed on, has below
   *  `id`: the home will refuse that move. It makes way at once: in a loop, no
   *  grant covers either document, and what the home sends about them would be
   *  refused here. */
  yieldMoves(id: string, parent: NodeRef | null | undefined): void {
    const loop = (): Set<string> | undefined => {
      const seen = new Set<string>();
      let cur: string | null | undefined = parent?.id;
      while (cur && !seen.has(cur)) {
        seen.add(cur);
        if (cur === id) return seen;
        cur = this.core.index.parentOf(cur);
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
  yieldMovesInto(id: string): void {
    for (const p of this.waitingMoves().reverse())
      if (p.write.place?.parent?.id === id) this.yieldMove(p);
  }

  /** Take an unanswered move back for now, at our subscribers too. */
  private yieldMove(p: Waiting): void {
    const had = this.core.upstream
      ? []
      : this.core.routing.holders(p.col, p.id);
    p.yielded = true;
    this.core.acks.revertPending(p);
    this.core.acks.restate(p.col, p.id, had);
  }

  /** Moves of ours, or passed on by us, that await their answer and show. */
  waitingMoves(): Waiting[] {
    return this.core.acks
      .waiting()
      .filter((p) => p.write.op === 'move' && !p.yielded);
  }

  indexUpsert(rtype: string, id: string, place: Place): void {
    const at = this.placement(rtype, id, place);
    // (One that is awaited may have been placed ahead: placeUnstored.)
    if (
      this.core.unitLegs.unitsAwaited.has(id) ||
      this.core.index.parentOf(id) !== at.parent?.id
    )
      this.core.unitLegs.unitsShift(id);
    this.core.index.set(rtype, id, at.parent, at.order);
    if (this.core.homes.tombChains.delete(id)) this.core.incoming.shake(id);
    this.core.homes.tombHomes.delete(id);
    if (rtype === SHARE_RTYPE) this.core.sharing.shareHeld(id);
    this.core.mail?.changed();
  }

  /** Where this peer places document (rtype, id) whose writer placed it at
   *  `place`: the root of a share this peer holds sits under its share
   *  document (see share.ts); everything else where its writer put it. */
  placement(rtype: string, id: string, place: Place): Place {
    const shareId = this.core.sharing.shareByRoot.get(id);
    if (
      shareId !== undefined &&
      this.core.sharing.shareRoots.get(shareId)?.rtype === rtype
    )
      return { parent: { rtype: SHARE_RTYPE, id: shareId }, order: '' };
    return place;
  }

  /** Why (rtype, id) can't be placed at `place`, if it can't: its id is
   *  another type's, or its type may not sit there. With `live` (a write
   *  that puts it there, not a restored or received state) also: the parent
   *  is gone or sits below the document, or a held document would leave its
   *  home's tree. */
  placeRefusal(
    col: AnyCollection,
    id: string,
    place: Place,
    live?: LivePlaces
  ): string | undefined {
    if (col.cfg.abstract)
      return `abstract: '${id}' has to be of a type that extends '${col.rtype}'`;
    const other = this.core.index.clash(col.rtype, id);
    if (other !== undefined) return idInUse(col.rtype, id, other);
    const p = place.parent;
    if (col.rtype === HOME_RTYPE)
      return p ? 'parent-not-allowed: a home has no parent' : undefined;
    const allowed = col.cfg.parents ?? [HOME_RTYPE];
    if (!p || !allowed.includes(p.rtype))
      return `parent-not-allowed: ${col.rtype} '${id}' can't sit under ${p ? `a ${p.rtype}` : 'nothing'} (allowed: ${allowed.join(', ')})`;
    const actual = this.core.index.clash(p.rtype, p.id);
    if (actual !== undefined)
      return `parent-mismatch: '${p.id}' is a ${actual}, not a ${p.rtype}`;
    if (!live) return undefined;
    if (live.removed(p)) return `parent-removed: ${p.rtype} '${p.id}'`;
    // What it takes along sits there too.
    const on = [
      live.base,
      ...(live.base !== undefined && col.replica.has(id)
        ? this.core.removals.below(id).map((d) => d.col.baseOf(d.id))
        : []),
    ].flatMap((c) => (c === undefined ? [] : [this.core.channels.get(c)!]));
    const saved = on.some((c) => c.persisted);
    const sent = on.some((c) => !c.local);
    const seen = new Set<string>();
    for (
      let cur: string | null | undefined = p.id;
      cur && !seen.has(cur);
      cur = live.parentOf?.(cur) ?? this.core.index.parentOf(cur)
    ) {
      if (cur === id)
        return `cycle: ${p.rtype} '${p.id}' is below ${col.rtype} '${id}'`;
      seen.add(cur);
      const base =
        live.baseOf?.(cur) ??
        this.core.collections
          .get(this.core.index.rtypeOf(cur) ?? '')
          ?.replica.baseOf(cur);
      const above =
        base === undefined ? undefined : this.core.channels.get(base);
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
      !this.core.collections.get(p.rtype)?.replica.has(p.id) &&
      !live.parentOf?.(p.id)
    )
      return this.core.lazyState.needsLoad(p.rtype, p.id)
        ? `incomplete: ${p.rtype} '${p.id}' is not loaded`
        : `parent-unknown: ${p.rtype} '${p.id}'`;
    if (!col.replica.has(id) && !live.parentOf?.(id)) return undefined;
    const own = live.decides ? this.core.id : undefined;
    const from = this.core.homes.homeKey(col.rtype, id) ?? own;
    const to = this.core.homes.homeKey(p.rtype, p.id) ?? own;
    if (from !== undefined && to !== undefined && from !== to)
      return 'cross-home';
    return undefined;
  }

  /** Was the document `p` names removed here? */
  readonly isRemoved = (p: NodeRef): boolean =>
    this.core.collections.get(p.rtype)?.replica.isTombstoned(p.id) ?? false;

  indexRemove(id: string, only?: string): void {
    // What it leaves below nothing is to be compared, too.
    for (const c of this.core.index.childrenOf(id)) {
      const t = this.core.index.rtypeOf(c);
      if (t !== undefined) this.core.repair.touched(t, c);
    }
    const rtype = this.core.index.rtypeOf(id);
    if (only !== undefined && rtype !== undefined && rtype !== only) return;
    if (rtype !== undefined)
      this.core.homes.noteHome(
        id,
        this.core.homes.homeKey(rtype, id) ?? this.core.homes.lastHome(id)
      );
    this.unplace(id);
  }

  /** Take `id` out of the index. */
  unplace(id: string): void {
    const rtype = this.core.index.rtypeOf(id);
    if (rtype !== undefined) this.core.unitLegs.unitsShift(id);
    this.core.index.remove(id);
    if (rtype === SHARE_RTYPE) this.core.sharing.shareGone(id);
    this.core.mail?.changed();
  }

  /** @internal Place a document the replica does not hold (an unstored one,
   *  or a create not applied yet) where its op puts it. An id another type
   *  uses is left alone. Returns whether this call created the entry: only
   *  then may the caller take it out again. A removed document's recorded
   *  place (tombChains, tombHomes) stays: the write may lose to its
   *  tombstone, and that tombstone must still sit where it was (applying the
   *  write clears it, through indexUpsert). */
  placeUnstored(rtype: string, id: string, place: Place): boolean {
    if (this.core.index.clash(rtype, id) !== undefined) return false;
    const fresh = !this.core.index.has(id);
    const at = this.placement(rtype, id, place);
    this.core.index.set(rtype, id, at.parent, at.order);
    return fresh;
  }
}
