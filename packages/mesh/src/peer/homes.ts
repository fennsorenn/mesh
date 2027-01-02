import { HOME_RTYPE } from '../home.js';
import { SHARE_RTYPE } from '../share.js';
import { type NodeRef, participantServer } from '../sync.js';
import type { Core } from './core.js';
import type { DeciderApi } from './types.js';
import { MAX_LAST_HOMES } from './util.js';

/** Whose a document is: the home its tree ends at, also after it is gone. */
export class Homes {
  constructor(private readonly core: Core) {}

  /** Removed id → [id, ...ancestors] as they were at removal. The containment
   *  index forgets a removed entity; grants scoped to a subtree still need to
   *  know whether a tombstone falls inside it. */
  readonly tombChains = new Map<string, string[]>();
  /** Removed id → the home its tree ended at when it was removed (see
   *  homeKey), beside `tombChains`. */
  readonly tombHomes = new Map<string, string | undefined>();
  /** Whose the documents were that are gone without a tombstone (see
   *  `noteHome`), the last ones. */
  readonly lastHomes = new Map<string, string>();

  noteRemoved(id: string, chain: string[]): void {
    // The home, worked out while the index still places the document (a
    // hydrated tombstone has no place: homeKey walks its chain instead).
    const rtype = this.core.index.rtypeOf(id);
    // Removed already: where it sat then is known.
    if (chain.length < 2 && this.tombChains.has(id)) return;
    if (rtype !== undefined) this.tombHomes.set(id, this.homeKey(rtype, id));
    this.tombChains.set(id, chain);
  }

  /** @internal The chain (`id` first) a removed document had when it was
   *  removed; empty if none is recorded. */
  removedChainOf(id: string): readonly string[] {
    return this.tombChains.get(id) ?? [];
  }

  /** Containment check that also places tombstoned ids where they were:
   *  `childId` itself, or the first removed id on its way up (a document
   *  placed under a parent removed a moment ago, in the same set). */
  readonly isDescendantOrWas = (
    rtype: string,
    childId: string,
    ancestorId: string
  ): boolean => {
    if (this.core.index.isDescendant(rtype, childId, ancestorId)) return true;
    const seen = new Set<string>();
    let cur: string | null | undefined = childId;
    while (cur && !seen.has(cur)) {
      seen.add(cur);
      const up = this.core.index.parentOf(cur);
      const chain = up ? undefined : this.tombChains.get(cur);
      if (chain) {
        if (chain.slice(cur === childId ? 1 : 0).includes(ancestorId))
          return true;
        // It goes on at the server of a participant's home, or above a parent
        // this peer isn't shown.
        const top = chain[chain.length - 1];
        return (
          top !== undefined &&
          this.core.index.isDescendant(rtype, top, ancestorId)
        );
      }
      cur = up;
    }
    return false;
  };

  /** Remember whose `id` was, now that it goes: what is still here below it
   *  is theirs. */
  noteHome(id: string, home: string | undefined): void {
    if (home === undefined) return;
    this.lastHomes.delete(id);
    this.lastHomes.set(id, home);
    if (this.lastHomes.size > MAX_LAST_HOMES)
      this.lastHomes.delete(this.lastHomes.keys().next().value!);
  }

  /** What `MeshPeer.decider` is. */
  readonly decider: DeciderApi = {
    of: (rtype, id) => this.homeOf(rtype, id) ?? this.knownHome(rtype, id),
    isSelf: (rtype, id) => this.isOwnHome(rtype, id),
    reachable: (rtype, id) => this.reachable(this.deciderFor({ rtype }, id)),
  };

  /** PeerCore: is this peer the home of (rtype, id)? Its tree ends at this
   *  peer's home — or at no home this peer can find (an orphan, e.g. a
   *  child applied before its parent), which counts as ours. */
  isOwnHome(rtype: string, id: string): boolean {
    const h = this.homeKey(rtype, id);
    return h === undefined || h === this.core.id;
  }

  /** The home of the tree document (rtype, id) sits in: the id of the
   *  `home` document its ancestor chain ends at, or — for a subtree another
   *  home shared with this peer, placed under its share document — that
   *  share's `home` (the walk stops at the share; see share.ts). Undefined
   *  when the chain ends elsewhere: at a parent this peer does not hold that
   *  isn't a home (a shared root whose share document is not here yet), at
   *  a root that isn't a home, or at a document the index doesn't hold. A
   *  participant's home is not walked on to its server here (that hop counts
   *  for grant coverage only). */
  homeOf(rtype: string, id: string): string | undefined {
    let cur = id;
    let curType: string | undefined = rtype;
    const seen = new Set<string>();
    for (;;) {
      if (curType === HOME_RTYPE) return cur;
      if (seen.has(cur)) return undefined;
      seen.add(cur);
      const p = this.core.index.has(cur)
        ? this.core.index.parentRefOf(cur)
        : this.core.unitLegs.aboveUnheld(cur);
      if (!p) return undefined;
      if (p.rtype === HOME_RTYPE) return p.id;
      if (p.rtype === SHARE_RTYPE) {
        const share = this.core.sharing.shareDoc(p.id);
        if (share) return share.home;
      }
      cur = p.id;
      curType = this.core.index.rtypeOf(p.id) ?? p.rtype;
    }
  }

  /** Who decides a committed write to (col, id): 'self' or a peer address.
   *  It is the home of the document's tree (`homeOf`), a short-lived one (a
   *  tab's) included: a tab decides its own home tree, its presence there;
   *  a subtree another home shared with us is decided by that home. With no
   *  home found, and with no `id` (what `canWrite()` asks): a participant's
   *  server, else this peer. */
  deciderFor(col: { readonly rtype: string }, id?: string): string {
    const fallback = this.core.upstream ?? 'self';
    if (id === undefined) return fallback;
    const h =
      this.homeOf(col.rtype, id) ??
      (this.core.upstream ? undefined : this.knownHome(col.rtype, id));
    if (h === undefined) return fallback;
    return h === this.core.id ? 'self' : h;
  }

  /** The home of a document that is gone here, sits below something that is,
   *  or whose create waits for its home. */
  knownHome(rtype: string, id: string): string | undefined {
    const home = this.homeKey(rtype, id);
    if (home !== undefined) return home;
    for (const f of this.core.acks.forwardedAcks.values())
      if (f.id === id && f.col.rtype === rtype) return f.home;
    return undefined;
  }

  /** The home a document this peer holds (or held: a tombstone) belongs to,
   *  for what this peer keeps and drops: the home its tree ends at
   *  (`homeOf`). For a removed document, the home recorded when it was
   *  removed, or found from the ancestors it had: the first one held here
   *  (a share document among them names the home), else the top of the
   *  chain, where a tree ends at its home (*inferred*: a hydrated tombstone
   *  whose home this peer does not hold). Undefined when no home is
   *  known. */
  homeKey(rtype: string, id: string): string | undefined {
    // A home is its own, held here or not.
    if (rtype === HOME_RTYPE) return id;
    if (this.core.index.has(id)) {
      const home = this.homeOf(rtype, id);
      if (home !== undefined) return home;
      // Below something that is gone here: what that was in.
      const seen = new Set<string>();
      let up: NodeRef | null | undefined = { rtype, id };
      while (up && this.core.index.has(up.id) && !seen.has(up.id)) {
        seen.add(up.id);
        up = this.core.index.parentRefOf(up.id);
      }
      return up && !this.core.index.has(up.id)
        ? this.homeKey(up.rtype, up.id)
        : undefined;
    }
    if (this.core.unitLegs.hiddenAbove.has(id)) return this.homeOf(rtype, id);
    if (this.tombHomes.has(id)) return this.tombHomes.get(id);
    const ancestors = (this.tombChains.get(id) ?? []).slice(1);
    for (const a of ancestors) {
      const t = this.core.index.rtypeOf(a);
      if (t === SHARE_RTYPE) {
        const share = this.core.sharing.shareDoc(a);
        if (share) return share.home;
      }
      if (t !== undefined) return this.homeOf(t, a);
    }
    return ancestors[ancestors.length - 1];
  }

  /** Whose `id` was, by the nearest above it that is gone (see `noteHome`). */
  lastHome(id: string): string | undefined {
    const seen = new Set<string>();
    let up: string | null | undefined = id;
    while (up && this.core.index.has(up) && !seen.has(up)) {
      seen.add(up);
      up = this.core.index.parentRefOf(up)?.id;
    }
    return up ? this.lastHomes.get(up) : undefined;
  }

  /** Is `peer` one of this server's own participants? */
  isOwnParticipant(peer: string): boolean {
    return peer !== this.core.id && participantServer(peer) === this.core.id;
  }

  /** The link a write to `decider` goes out on, or undefined when it can't
   *  be reached (or this peer decides it). Writes travel hop by hop toward
   *  their decider: a tab reaches another server's home through its own. */
  hopToward(decider: string, exclude?: string): string | undefined {
    return decider === 'self'
      ? undefined
      : this.core.routing.nextHop(decider, exclude);
  }

  /** PeerCore: can a write to `decider` leave this peer right now? */
  reachable(decider: string): boolean {
    return decider === 'self' || this.hopToward(decider) !== undefined;
  }
}
