import { GRANT_RTYPE, type GrantDoc, grantOf, grantProblem } from '../grant.js';
import { grantWithin } from '../grants.js';
import { HOME_RTYPE } from '../home.js';
import {
  type Grant,
  granteeCandidates,
  type GrantInput,
  isClientParticipant,
  participantServer,
} from '../sync.js';
import type { DeliveredGrant } from '../wire.js';
import type { Core } from './core.js';
import type { Interest } from './types.js';
import { homeGrantId, sameGrant, viaId } from './util.js';

/** Grants on their way: issued, delivered, passed on to tabs, and lost. */
export class GrantDelivery {
  constructor(private readonly core: Core) {}

  /** On a server: its interest in each linked participant's home, by
   *  participant (see syncTabHome). */
  readonly tabHomes = new Map<string, Interest>();

  /** A participant (a tab) lets its server read its home tree: the home
   *  document and every type that has documents, at and below its home. The
   *  server caches that tree while the tab is linked (see syncTabHome), so
   *  what the tab decides in its home (its presence) reaches the server and
   *  the server's other subscribers. */
  issueHomeGrant(): void {
    const up = this.core.upstream;
    if (!up) return;
    const types = [...this.core.collections]
      .filter(([rtype, c]) => c.stores && rtype !== GRANT_RTYPE)
      .map(([rtype]) => rtype);
    this.core.grantStore.add({
      id: homeGrantId(this.core.id),
      grantee: up,
      root: { rtype: HOME_RTYPE, id: this.core.id },
      types,
      rights: { read: true },
    });
  }

  /** Why this peer can't issue `g`, if it can't. `was`: the grant it changes,
   *  which may name types the app has dropped since. */
  grantRefusal(g: Partial<Record<keyof Grant, unknown>>, was?: GrantDoc) {
    if (this.core.grantStore.isDerived(String(g.id)))
      return "the id is the mesh's";
    return grantProblem(
      g,
      (t) =>
        this.core.collections.has(t) ||
        t === was?.root.rtype ||
        !!was?.types.includes(t)
    );
  }

  /** PeerCore: grant document `id` was written, or went. The ones of this
   *  peer's home are the grants it issued. */
  noteGrant(id: string): void {
    const d = this.core.collections.get(GRANT_RTYPE)!.replica.raw(id) as
      GrantDoc | undefined;
    this.core.grantStore.put(
      id,
      d?.issuer === this.core.id ? grantOf(d) : undefined
    );
  }

  /** May `who`, a participant of this peer, change a grant this peer issued
   *  from `was` to `next` (undefined: none)? Who issues one grants only what
   *  it holds, and takes back only that. Narrowing what another server
   *  granted us decides for all of our participants: this peer's own. */
  mayIssue(
    who: string,
    was: GrantDoc | undefined,
    next: GrantDoc | undefined
  ): boolean {
    const held = this.core.access.grantsFor(who);
    return [was, next].every(
      (g) =>
        !g ||
        (g.narrows === undefined &&
          grantWithin(g, held, (h) => this.core.access.descFor(h)))
    );
  }

  /** What we deliver to `peer`: the grants we issued that cover it ('yours');
   *  to a server, the grants we issued that narrow one it issued us
   *  ('chain', for it to check); to our own participants also the grants we
   *  issued to others ('delegated'), the grants we received that cover them
   *  ('yours') and the chain grants we received ('chain'), so a tab can
   *  check the peers that write to it directly. */
  private grantsDeliveredTo(peer: string): DeliveredGrant[] {
    const own =
      participantServer(peer) === this.core.id && peer !== this.core.id;
    const candidates = granteeCandidates(peer);
    const fromPeer = new Set(
      (this.core.access.received.get(peer) ?? [])
        .filter((g) => g.kind === 'yours' && g.issuer === peer)
        .map((g) => g.id)
    );
    const out: DeliveredGrant[] = [];
    for (const g of this.core.grantStore.list()) {
      if (candidates.includes(g.grantee)) out.push({ ...g, kind: 'yours' });
      else if (g.narrows !== undefined && fromPeer.has(g.narrows))
        out.push({ ...g, kind: 'chain' });
      else if (own && this.core.cfg.delegateGrants !== false)
        out.push({ ...g, kind: 'delegated' });
    }
    if (own) {
      // Not a participant's grant on its home: it lets us (its server) cache
      // that home, which concerns none of our other participants.
      for (const g of this.core.access.receivedGrants())
        if (
          candidates.includes(g.grantee) &&
          !this.core.homes.isOwnParticipant(g.issuer)
        )
          out.push(g);
      for (const g of this.core.access.chainGrants())
        out.push({ ...g, kind: 'chain' });
    }
    return out;
  }

  deliverGrants(peer: string): void {
    this.core.routing.transmit(peer, {
      t: 'grants',
      grants: this.grantsDeliveredTo(peer),
    });
  }

  /** How many `batchGrants` are open: a change to our grants waits. */
  private grantBatches = 0;
  /** Our grants changed and nobody has been told. */
  grantsDue = false;
  private flushingGrants = false;

  /** Our grants changed: tell everyone it concerns, admit what is now covered,
   *  drop what no longer is — now, or once the set or batch that changes them
   *  is in. */
  flushGrants(): void {
    if (this.flushingGrants || this.grantBatches) return;
    if (this.core.sets.currentSet || this.core.sets.heldNotes) return;
    this.flushingGrants = true;
    try {
      while (this.grantsDue) {
        // Which `via:` grants there are depends on the others.
        this.renarrowForTabs();
        this.core.keyBook.pinKeys();
        this.grantsDue = false;
        for (const peer of this.core.links.keys()) this.deliverGrants(peer);
        this.core.keyBook.sendKeys();
        this.core.linking.sendRosters();
        this.core.serving.admitPending();
        this.core.serving.revalidateInSubs();
      }
    } finally {
      this.flushingGrants = false;
    }
  }

  /** Run `fn`, handling the grant changes it makes once at the end. Returns
   *  whether there were any. */
  batchGrants(fn: () => void): boolean {
    this.grantBatches++;
    try {
      fn();
    } finally {
      this.grantBatches--;
    }
    const due = this.grantsDue;
    this.flushGrants();
    return due;
  }

  /** A server keeps, for each grant another server `sender` issued it, a
   *  grant of the same scope to its own tabs that narrows it. That keeps "a
   *  grant to a server covers its participants" true under chain checking:
   *  the issuer applies a grant to us for our tabs only through these, so a
   *  tab's write into a shared subtree is checked by its author through
   *  this chain. (What our tabs may read of the cache here, they reach under
   *  their ordinary grant on our home, through the share document; see
   *  descFor.) The mesh issues and revokes them. App code that issues its
   *  own grant narrowing `g` (naming it in `narrows`) decides for its tabs
   *  itself: no `via:` grant is kept for `g` then. */
  private narrowForTabs(sender: string, grants: DeliveredGrant[]): void {
    if (
      this.core.upstream ||
      sender === this.core.id ||
      isClientParticipant(sender)
    )
      return;
    const prefix = 'via:' + sender + ':';
    const narrowedByApp = new Set(
      this.core.grantStore
        .list()
        .filter((g) => g.narrows !== undefined && !g.id.startsWith('via:'))
        .map((g) => g.narrows)
    );
    const want = new Map<string, GrantInput>();
    for (const g of grants) {
      if (
        g.kind !== 'yours' ||
        g.issuer !== sender ||
        g.grantee !== this.core.id
      )
        continue;
      if (narrowedByApp.has(g.id)) continue;
      want.set(viaId(g), {
        id: viaId(g),
        grantee: this.core.id,
        root: g.root,
        types: g.types,
        rights: g.rights,
        narrows: g.id,
      });
    }
    for (const g of this.core.grantStore.list()) {
      if (!g.id.startsWith(prefix)) continue;
      const next = want.get(g.id);
      if (!next) this.core.grantStore.remove(g.id);
      else if (sameGrant(g, next)) want.delete(g.id);
    }
    for (const g of want.values()) this.core.grantStore.add(g);
  }

  /** Our own grants changed: whether a `via:` grant is kept depends on them
   *  (see `narrowForTabs`). */
  private renarrowForTabs(): void {
    for (const [sender, list] of this.core.access.received)
      this.narrowForTabs(sender, list);
  }

  handleGrants(senderId: string, grants: DeliveredGrant[]): void {
    // What `senderId`'s grants let us read that its new delivery may not:
    // decided after the delivery is in (see forgetUnreadable).
    const lost = this.lostReads(
      this.core.access.received.get(senderId) ?? [],
      grants
    );
    const before = lost.length ? this.heldReadableBy(lost) : [];
    this.core.access.received.set(senderId, grants);
    // It may have learned our key only now (`Grant.key`).
    this.core.keyBook.keysSent.delete(senderId);
    this.core.keyBook.sendKeys();
    // A change of our own grants (the narrowing ones) is told to everyone,
    // `senderId` and our own participants included.
    const changed = this.batchGrants(() =>
      this.narrowForTabs(senderId, grants)
    );
    // Our own participants hear about what we were granted.
    if (!changed)
      for (const peer of this.core.links.keys())
        if (participantServer(peer) === this.core.id && peer !== this.core.id)
          this.deliverGrants(peer);
    this.core.linking.sendRosters();
    // Chain grants from `senderId` change what its participants may do here;
    // our server's delivery changes what anyone may do here (delegated).
    if (senderId === this.core.upstream || !this.core.upstream) {
      this.core.serving.admitPending();
      this.core.serving.revalidateInSubs();
      this.core.mail.recheck();
    }
    if (this.core.homes.isOwnParticipant(senderId)) this.syncTabHome(senderId);
    this.core.subs.reconcileInterests();
    // Who gets a snapshot from it first compares with that (handleSubOk).
    if (![...this.core.subs.outSubs.values()].some((l) => l.peer === senderId))
      this.core.endings.sendAgain(senderId);
    // Forgotten while the share documents still place what is forgotten,
    // so our tabs are told (DropMsg) before a withdrawn share goes.
    if (before.length) this.forgetUnreadable(before);
    this.core.sharing.syncShares(senderId, grants);
  }

  /** The read grants in `old` that `next` no longer gives in full: gone, or
   *  narrowed (another root, fewer types, no read). Empty when nothing was
   *  lost — a delivery that only adds is the common case. */
  private lostReads(
    old: readonly DeliveredGrant[],
    next: readonly DeliveredGrant[]
  ): DeliveredGrant[] {
    return old.filter((g) => {
      if (g.kind !== 'yours' || !g.rights.read) return false;
      const now = next.find((n) => n.id === g.id && n.issuer === g.issuer);
      return (
        !now ||
        now.kind !== 'yours' ||
        !now.rights.read ||
        now.root.id !== g.root.id ||
        !g.types.every((t) => now.types.includes(t))
      );
    });
  }

  /** The documents (and tombstones) this peer holds that one of `grants`
   *  lets it read. */
  private heldReadableBy(
    grants: readonly Grant[]
  ): { rtype: string; id: string }[] {
    const out: { rtype: string; id: string }[] = [];
    for (const [rtype, col] of this.core.collections) {
      if (!grants.some((g) => g.types.includes(rtype))) continue;
      const ids = [
        ...col.replica.ids(),
        ...col.replica.tombstones().map((t) => t.id),
      ];
      for (const id of ids)
        if (grants.some((g) => this.core.access.covers(g, rtype, id)))
          out.push({ rtype, id });
    }
    return out;
  }

  /** A grant was withdrawn or narrowed: forget the documents in `held` that
   *  no received read grant covers any more, unless this peer keeps them
   *  for itself (its home, its pending writes). Only on a live link: a link
   *  that drops leaves the grants it delivered (and the caches they cover)
   *  in place until its next delivery or snapshot. */
  private forgetUnreadable(held: { rtype: string; id: string }[]): void {
    const grants = this.core.access
      .receivedGrants()
      .filter((g) => g.rights.read);
    const out = held.filter(({ rtype, id }) => {
      const col = this.core.collections.get(rtype);
      if (!col || this.core.caches.isKept(col, id)) return false;
      return !grants.some((g) => this.core.access.covers(g, rtype, id));
    });
    if (out.length) this.core.caches.forgetDocs(out);
  }

  /** A server caches the home tree of each linked participant that lets it
   *  read it (the participant's home grant, see issueHomeGrant): one
   *  interest per participant, in the types the grant names that this
   *  server has open. Kept in line with that grant; ended when the grant
   *  goes or the link drops (onPeerDisconnected). */
  private syncTabHome(tab: string): void {
    if (this.core.upstream) return;
    const g = (this.core.access.received.get(tab) ?? []).find(
      (x) =>
        x.kind === 'yours' &&
        x.issuer === tab &&
        !!x.rights.read &&
        x.root.rtype === HOME_RTYPE &&
        x.root.id === tab
    );
    const types = g
      ? g.types.filter((t) => this.core.collections.get(t)?.stores)
      : [];
    const had = this.tabHomes.get(tab);
    if (
      had &&
      types.length === had.sub.types.length &&
      types.every((t) => had.sub.types.includes(t))
    )
      return;
    if (had) {
      this.tabHomes.delete(tab);
      for (const leg of [...had.legs.values()])
        this.core.subs.dropLeg(leg, true);
    }
    if (!types.length || !this.core.links.has(tab)) return;
    const interest = this.core.subs.newInterest(
      { types, root: { rtype: HOME_RTYPE, id: tab } },
      undefined,
      tab
    );
    this.tabHomes.set(tab, interest);
    this.core.subs.reconcileInterest(interest);
  }
}
