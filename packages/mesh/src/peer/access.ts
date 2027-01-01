import { applyChains } from '../grants.js';
import { HOME_RTYPE } from '../home.js';
import { SHARE_RTYPE } from '../share.js';
import {
  type Grant,
  grantAllows,
  granteeCandidates,
  type IsDescendant,
  type NodeRef,
  participantServer,
  type Right,
} from '../sync.js';
import type { DeliveredGrant, OpEnvelope } from '../wire.js';
import type { Core } from './core.js';
import { writesEntity } from './util.js';

/** Who may see and say what, by the grants this peer knows. */
export class Access {
  constructor(private readonly core: Core) {}

  /** Grants delivered to us, by the peer that delivered them. */
  readonly received = new Map<string, DeliveredGrant[]>();

  /** The 'yours' grants delivered to us: what others let us do. Delegated
   *  and chain grants never count here. */
  receivedGrants(): DeliveredGrant[] {
    const out: DeliveredGrant[] = [];
    for (const list of this.received.values())
      for (const g of list) if (g.kind === 'yours') out.push(g);
    return out;
  }

  /** The chain grants delivered to us, by the server that issued them or by
   *  our own server, which forwards them: trust comes from the link. */
  chainGrants(): Grant[] {
    const out: Grant[] = [];
    for (const [sender, list] of this.received)
      for (const g of list)
        if (
          g.kind === 'chain' &&
          (g.issuer === sender || sender === this.core.upstream)
        )
          out.push(g);
    return out;
  }

  /** What `participant` may do here: the grants we issued that cover it,
   *  plus on a tab those our server issued to others (delegated), with
   *  delegation chains applied: a grant to another server counts for that
   *  server's participants only through the chain grants that server issued
   *  them under it. */
  grantsFor(participant: string): Grant[] {
    let base = this.core.grantStore.for(participant);
    const up = this.core.upstream;
    const delegated = up ? this.received.get(up) : undefined;
    if (delegated?.length) {
      const candidates = granteeCandidates(participant);
      // A sibling is also covered by what was granted to all of our
      // server's participants (grantee: the server or '*'), which reached
      // us as our own grants rather than delegated ones.
      const sibling = this.core.routes.isSibling(participant);
      const extra = delegated.filter(
        (g) =>
          candidates.includes(g.grantee) &&
          (g.kind === 'delegated' ||
            (sibling && g.kind === 'yours' && g.grantee !== this.core.id))
      );
      if (extra.length) base = [...base, ...extra];
    }
    return applyChains(
      base,
      this.chainGrants(),
      participant,
      this.core.homes.isDescendantOrWas
    );
  }

  /** Does `g` cover document (rtype, id) for read or update (the root and
   *  below, in its types)? */
  covers(g: Grant, rtype: string, id: string): boolean {
    return (
      g.types.includes(rtype) &&
      (id === g.root.id || this.descFor(g)(rtype, id, g.root.id))
    );
  }

  /** Containment as grant `g` sees it: like isDescendantOrWas, except that
   *  a walk through a share document (to the subtree another home shared
   *  with this peer) counts only for a grant to the share's holder itself —
   *  its own participants. What was shared with a server is not shared on
   *  (Decided: no re-sharing). */
  descFor(g: Grant): IsDescendant {
    if (!this.core.sharing.shareRoots.size)
      return this.core.homes.isDescendantOrWas;
    return (rtype, childId, ancestorId) =>
      this.core.homes.isDescendantOrWas(rtype, childId, ancestorId) &&
      this.sharesBetween(childId, ancestorId).every(
        (holder) => holder === g.grantee
      );
  }

  /** The holders of the share documents strictly between `childId` and its
   *  ancestor `ancestorId`, walking the index (a removed id by its recorded
   *  chain). */
  private sharesBetween(childId: string, ancestorId: string): string[] {
    const out: string[] = [];
    const seen = new Set<string>([childId]);
    const visit = (a: string): boolean => {
      if (a === ancestorId || seen.has(a)) return false;
      seen.add(a);
      if (this.core.index.rtypeOf(a) === SHARE_RTYPE) {
        const share = this.core.sharing.shareDoc(a);
        if (share) out.push(share.holder);
      }
      return true;
    };
    let cur = childId;
    for (;;) {
      const p =
        this.core.index.parentOf(cur) ??
        this.core.unitLegs.aboveUnheld(cur)?.id;
      if (p === undefined) {
        for (const a of (this.core.homes.tombChains.get(cur) ?? []).slice(1))
          if (!visit(a)) break;
        break;
      }
      if (p === null || !visit(p)) break;
      cur = p;
    }
    return out;
  }

  /** Does some grant in `grants` allow `need` on (rtype, id)? */
  allows(
    grants: readonly Grant[],
    rtype: string,
    id: string,
    need: Right,
    channel?: string
  ): boolean {
    return grants.some((g) =>
      grantAllows(g, { rtype, id }, need, this.descFor(g), channel)
    );
  }

  /** May `peerId` read document (rtype, id) here, or its layer `layer`? Per
   *  document: it gets the document whole, or nothing; of the layers, those
   *  its grants name. */
  readable(peerId: string, rtype: string, id: string, layer?: string): boolean {
    return this.allows(this.grantsFor(peerId), rtype, id, 'read', layer);
  }

  /** Is `ref` in this peer's own tree, so that only our server may say
   *  anything about it beyond what our grants allow? */
  ownsAgainst(sender: string, ref?: NodeRef | null): boolean {
    if (!ref || sender === this.core.upstream) return false;
    return ref.rtype === HOME_RTYPE
      ? ref.id === this.core.id
      : this.core.homes.homeKey(ref.rtype, ref.id) === this.core.id;
  }

  /** Does `sender` speak for `home`: what it says of the documents there counts
   *  as said by it? The home itself does, the server of a tab's home, and our
   *  own server. Nobody else: to take a home's documents from a peer that only
   *  passes them on, each would have to be signed by the home. */
  speaksFor(sender: string, home: string): boolean {
    return (
      sender === home ||
      sender === participantServer(home) ||
      sender === this.core.upstream
    );
  }

  /** May `sender` send us `env`, by whose documents it is about: the ones of a
   *  home it speaks for, its own writes if it is a participant of ours (we
   *  pass them on), and its own values that nobody saves (over a direct link). (Those to our own home are to be proven anyway.) */
  maySay(
    sender: string,
    {
      rtype,
      id,
      origin,
      state,
      ch,
    }: Pick<OpEnvelope, 'rtype' | 'id' | 'origin' | 'state'> & { ch?: string },
    parent?: NodeRef | null
  ): boolean {
    if (
      origin === sender &&
      !state &&
      (this.core.homes.isOwnParticipant(sender) ||
        !this.core.channels.get(ch!)?.persisted)
    )
      return true;
    const home =
      rtype === HOME_RTYPE
        ? id
        : (this.core.homes.homeKey(rtype, id) ??
          (parent?.rtype === HOME_RTYPE
            ? parent.id
            : parent
              ? this.core.homes.homeKey(parent.rtype, parent.id)
              : undefined) ??
          this.core.homes.lastHome(id) ??
          (parent ? this.core.homes.lastHome(parent.id) : undefined));
    // Nobody knows: a tab believes its own server, others nobody.
    if (home === undefined) return sender === this.core.upstream;
    return home === this.core.id || this.speaksFor(sender, home);
  }

  /** Is `sender` a source for document (rtype, id): the issuer of a read
   *  grant we hold on it, or one of that issuer's own participants? A source
   *  sends only documents we may read; for our own nobody is one. */
  isSourceFor(
    sender: string,
    rtype: string,
    id: string,
    /** Asked for a document below this one, not where it is held. */
    parent?: NodeRef
  ): boolean {
    if (this.ownsAgainst(sender, { rtype, id })) return false;
    const server = participantServer(sender);
    return this.receivedGrants().some(
      (g) =>
        !!g.rights.read &&
        (g.issuer === sender || g.issuer === server) &&
        (parent
          ? g.types.includes(rtype) &&
            (parent.id === g.root.id ||
              this.descFor(g)(parent.rtype, parent.id, g.root.id))
          : this.covers(g, rtype, id))
    );
  }

  /** Did `peer` (or the server it belongs to) grant us a write on (rtype,
   *  id)? A write may always travel to whoever lets us make it. */
  grantorOfWrite(
    peer: string,
    rtype: string,
    id: string,
    layer?: string
  ): boolean {
    const server = participantServer(peer);
    return this.receivedGrants().some(
      (g) =>
        (g.issuer === peer || g.issuer === server) &&
        writesEntity(g, rtype, id, this.descFor(g), layer)
    );
  }
}
