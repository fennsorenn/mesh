import { HOME_RTYPE } from '../home.js';
import { handOut } from '../parentSlot.js';
import { deepEqual } from '../paths.js';
import { SHARE_RTYPE, type ShareDoc } from '../share.js';
import { isClientParticipant, type NodeRef, shareIdFor } from '../sync.js';
import type { DeliveredGrant } from '../wire.js';
import type { Core } from './core.js';
import type { Interest, MountTime } from './types.js';

/** Share documents and the mounts that point at them (share.ts). */
export class Shares {
  constructor(private readonly core: Core) {}

  /** Shared root id → the share document it is placed under here (see
   *  share.ts): the first share held for that root. */
  readonly shareByRoot = new Map<string, string>();
  /** Share id → the root it was recorded for in `shareByRoot`. */
  readonly shareRoots = new Map<string, NodeRef>();
  /** Roots shared by more than one home, already warned about. */
  private readonly warnedShares = new Set<string>();
  /** On a server: mount document (`rtype\0id`) → the share it mounts. */
  private readonly mountShare = new Map<string, string>();
  /** On a server: mount document (`rtype\0id`) → when it started to mount
   *  that share. */
  private readonly mountTimes = new Map<string, MountTime>();
  /** On a server: share id → the mount documents of its own home pointing
   *  at it. */
  private readonly mountsByShare = new Map<string, Set<string>>();
  /** On a server: share id → the mesh's interest in it (see
   *  reconcileShare). */
  private readonly shareInterests = new Map<string, Interest>();
  /** Shares to bring in line once the set being applied is in. */
  private readonly sharesDue = new Set<string>();
  private flushingShares = false;

  /** The documents of this peer's home that mount what is shared as `share`
   *  (`mountOf`). */
  mountsOf(share: string): NodeRef[] {
    return [...(this.mountsByShare.get(share) ?? [])].map((key) => {
      const [rtype, id] = key.split('\0');
      return { rtype, id };
    });
  }

  //
  // A share document lists what another home shares with this peer; the
  // shared root is placed under it here. On a server, mount documents of its
  // own home (ModelDecl.mountOf) keep their share subscribed.

  /** The share document `id`, if this peer holds it. */
  shareDoc(id: string): ShareDoc | undefined {
    return this.core.collections.get(SHARE_RTYPE)?.replica.raw(id) as
      ShareDoc | undefined;
  }

  /** Share document `id` was applied here: its root goes under it. */
  shareHeld(id: string): void {
    const share = this.shareDoc(id);
    if (!share) return;
    const was = this.shareRoots.get(id);
    if (was && was.id !== share.root.id) this.shareGone(id);
    if (share.root.rtype !== HOME_RTYPE) {
      const holder = this.shareByRoot.get(share.root.id);
      if (holder === undefined || holder === id) {
        this.shareByRoot.set(share.root.id, id);
        this.shareRoots.set(id, share.root);
        this.replaceRoot(share.root);
      } else if (!this.warnedShares.has(share.root.id)) {
        // *Inferred*: the share held first places the root and so decides
        // who decides it; the other is listed, never placed.
        this.warnedShares.add(share.root.id);
        console.warn(
          `[mesh] ${share.root.rtype}:${share.root.id} is shared by ${this.shareDoc(holder)?.home} and ${share.home}; ${this.shareDoc(holder)?.home} decides it`
        );
      }
    }
    this.shareDue(id);
  }

  /** Share document `id` is no longer held: its root goes back under its
   *  own parent (or under another share of the same root). */
  shareGone(id: string): void {
    const root = this.shareRoots.get(id);
    this.shareRoots.delete(id);
    if (root && this.shareByRoot.get(root.id) === id) {
      this.shareByRoot.delete(root.id);
      const other = this.core.collections
        .get(SHARE_RTYPE)
        ?.replica.ids()
        .find((sid) => {
          const s = this.shareDoc(sid);
          return sid !== id && s?.root.id === root.id;
        });
      if (other !== undefined) {
        const s = this.shareDoc(other)!;
        this.shareByRoot.set(root.id, other);
        this.shareRoots.set(other, s.root);
      }
      this.replaceRoot(root);
    }
    this.shareDue(id);
  }

  /** Place a shared root anew (a share for it came or went), if held. Its
   *  content and its recorded tombstone place stay as they are. */
  private replaceRoot(root: NodeRef): void {
    if (this.core.index.rtypeOf(root.id) !== root.rtype) return;
    const place = this.core.collections
      .get(root.rtype)
      ?.replica.placeOf(root.id);
    if (!place) return;
    const at = this.core.places.placement(root.rtype, root.id, place);
    this.core.index.set(root.rtype, root.id, at.parent, at.order);
  }

  /** PeerCore: a document of a type with `mountOf` changed. On a server,
   *  one of its own home that mounts a subtree of another home counts for
   *  that subtree's share (see reconcileShare). */
  noteMount(rtype: string, id: string, doc: unknown, at?: number): void {
    if (this.core.upstream) return;
    const key = `${rtype}\0${id}`;
    let next: string | undefined;
    const mountOf = this.core.collections.get(rtype)?.cfg.mountOf;
    if (doc !== undefined && mountOf) {
      let m: { home: string; root: { rtype: string; id: string } } | null =
        null;
      try {
        m = mountOf(
          handOut(doc, this.core.index.parentRefOf(id) ?? null) as never
        );
      } catch {
        m = null;
      }
      if (m && m.home !== this.core.id && this.core.homes.isOwnHome(rtype, id))
        next = shareIdFor(m.home, m.root.id);
    }
    const prev = this.mountShare.get(key);
    const time = this.mountTimes.get(key);
    const was = time && { share: time.share, at: time.at };
    if (next !== undefined && time?.share !== next) {
      // Without a time it is a write taken back: what it mounted before it.
      if (at !== undefined) this.mountTimes.set(key, { share: next, at, was });
      else if (time?.was?.share === next) this.mountTimes.set(key, time.was);
    } else if (at !== undefined && next !== undefined && prev === undefined)
      this.mountTimes.set(key, { share: next, at, was });
    if (prev === next) return;
    if (prev !== undefined) {
      const set = this.mountsByShare.get(prev);
      set?.delete(key);
      if (set && !set.size) this.mountsByShare.delete(prev);
      this.shareDue(prev);
    }
    if (next !== undefined) {
      this.mountShare.set(key, next);
      let set = this.mountsByShare.get(next);
      if (!set) this.mountsByShare.set(next, (set = new Set()));
      set.add(key);
      this.shareDue(next);
    } else this.mountShare.delete(key);
  }

  /** PeerCore: since when a document of this peer's home mounts what it
   *  mounts (see `mountOf`), if known. */
  mountedAt(rtype: string, id: string): number | undefined {
    const key = `${rtype}\0${id}`;
    const time = this.mountTimes.get(key);
    return time?.share === this.mountShare.get(key) ? time?.at : undefined;
  }

  /** Bring share `id` in line (see reconcileShare) — now, or once the set
   *  being applied is in, so a refused set opens and closes nothing. */
  shareDue(id: string): void {
    if (this.core.upstream) return;
    this.sharesDue.add(id);
    this.flushShares();
  }

  flushShares(): void {
    if (
      this.flushingShares ||
      this.core.sets.currentSet ||
      this.core.sets.heldNotes
    )
      return;
    this.flushingShares = true;
    try {
      while (this.sharesDue.size) {
        const id = this.sharesDue.values().next().value as string;
        this.sharesDue.delete(id);
        this.reconcileShare(id);
      }
    } finally {
      this.flushingShares = false;
    }
  }

  /** A share subscribes while it is held here, at least one mount of this
   *  peer's own home points at it and its root is not a home (Decided: the
   *  share subscribes lazily). With no mount left the interest ends, which
   *  forgets the cache and tells this peer's subscribers (forgetUncovered).
   *  A share's `link` follows the link to its home. */
  private reconcileShare(id: string): void {
    if (this.core.upstream) return;
    const share = this.shareDoc(id);
    if (share && share.holder === this.core.id) {
      const link = this.core.links.has(share.home) ? 'up' : 'down';
      if (share.link !== link)
        this.core.collection(SHARE_RTYPE).update(id, { link }, { undo: false });
    }
    // (A stored grant may name a type the app has dropped since.)
    const types = (share?.types ?? []).filter((t) =>
      this.core.collections.has(t)
    );
    const want =
      share !== undefined &&
      share.holder === this.core.id &&
      share.root.rtype !== HOME_RTYPE &&
      this.core.collections.has(share.root.rtype) &&
      types.length > 0 &&
      (this.mountsByShare.get(id)?.size ?? 0) > 0;
    const had = this.shareInterests.get(id);
    const same =
      had !== undefined &&
      share !== undefined &&
      had.sub.root?.id === share.root.id &&
      had.sub.types.length === types.length &&
      had.sub.types.every((t) => types.includes(t));
    if (want && !same) {
      // The new interest first, so ending the old one forgets nothing the
      // new one still selects.
      const interest = this.core.subs.newInterest({
        root: { rtype: share.root.rtype, id: share.root.id },
        types,
      });
      interest.share = id;
      this.core.subs.interests.set(interest.id, interest);
      this.shareInterests.set(id, interest);
      this.core.subs.reconcileInterest(interest);
    } else if (!want) this.shareInterests.delete(id);
    if (had && (!want || !same)) had.handle.unsubscribe();
  }

  /** Offers: the grants another server issued us ('yours', to us or to
   *  everyone, narrowing nothing). One share document per (issuer, root),
   *  created, updated and removed to match the delivery (Decided: a grant
   *  delivered from another home is an offer; withdrawn, its share goes).
   *  Local writes, off the undo stack, as one set. */
  syncShares(sender: string, grants: DeliveredGrant[]): void {
    if (
      this.core.upstream ||
      sender === this.core.id ||
      isClientParticipant(sender)
    )
      return;
    const want = new Map<string, ShareDoc>();
    for (const g of grants) {
      if (g.kind !== 'yours' || g.issuer !== sender) continue;
      if (g.narrows !== undefined) continue;
      if (g.grantee !== this.core.id && g.grantee !== '*') continue;
      const id = shareIdFor(sender, g.root.id);
      let share = want.get(id);
      if (!share) {
        share = {
          id,
          holder: this.core.id,
          home: sender,
          root: { rtype: g.root.rtype, id: g.root.id },
          types: [],
          rights: {},
          grants: [],
          link: this.core.links.has(sender) ? 'up' : 'down',
        };
        want.set(id, share);
      }
      for (const t of g.types)
        if (!share.types.includes(t)) share.types.push(t);
      if (g.rights.create) share.rights.create = true;
      if (g.rights.delete) share.rights.delete = true;
      for (const r of ['read', 'update'] as const) {
        const [had, more] = [share.rights[r], g.rights[r]];
        if (Array.isArray(had) && Array.isArray(more))
          share.rights[r] = [...new Set([...had, ...more])].sort();
        else if (more && had !== true)
          share.rights[r] = Array.isArray(more) ? [...more].sort() : true;
      }
      const { kind: _kind, ...grant } = g;
      share.grants.push(grant);
    }
    for (const share of want.values()) {
      share.grants.sort((x, y) => (x.id < y.id ? -1 : x.id > y.id ? 1 : 0));
      const offer = share.grants.find((g) => g.offer)?.offer;
      if (offer) share.offer = offer;
    }
    const col = this.core.collection(SHARE_RTYPE);
    const gone = col
      .all()
      .filter(
        (d) => d.home === sender && d.holder === this.core.id && !want.has(d.id)
      );
    const changed = [...want.values()].filter(
      (d) => !deepEqual(col.get(d.id), d)
    );
    if (!gone.length && !changed.length) return;
    this.core.sets.batch(() => {
      for (const d of gone) col.remove(d.id, { undo: false });
      for (const d of changed) col.set(d.id, '', d, { undo: false });
    });
  }
}
