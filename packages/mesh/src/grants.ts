/**
 * Grants — the mesh's whitelist access model (principle 9).
 *
 * A grant lets one grantee do a set of rights on documents of listed types at
 * or below a root node (`./sync.ts` Grant). A participant's access
 * is the union of the grants that match it, and nothing is reachable without
 * one. Grants are per document: a recipient gets a document whole or not at
 * all (MeshPeer's egress), and a write needs the right on the whole document.
 *
 * A grant may narrow another (`narrows`): a server that was granted something
 * issues its own tabs a grant inside it, and delivers that grant to the
 * issuer of the grant it narrows, which checks the chain ({@link applyChains}).
 *
 * The matching primitives are shared with the rest of the app in
 * `./sync.ts`.
 */
import {
  granteeCandidates,
  grantNarrows,
  participantServer,
  randomUUID,
  type Grant,
  type GrantInput,
  type IsDescendant,
  type Subscription,
} from './sync.js';

/** Does a read grant overlap a subscription (types intersect, roots nested
 *  either way)? A subscription is admitted on overlap; what it then receives
 *  is filtered per document at egress. */
export function grantOverlapsSubscription(
  g: Grant,
  sub: Subscription,
  isDescendant: IsDescendant
): boolean {
  if (!g.rights.read) return false;
  if (!sub.types.some((t) => g.types.includes(t))) return false;
  if (!sub.root) return true;
  return (
    sub.root.id === g.root.id ||
    isDescendant(sub.root.rtype, sub.root.id, g.root.id) ||
    isDescendant(g.root.rtype, g.root.id, sub.root.id)
  );
}

/** What `participant` may do here: `base` (grants this peer applies for it:
 *  its own issued grants covering it, plus on a tab the delegated ones) with
 *  chains applied. A chain grant N counts when N.issuer ===
 *  participantServer(participant), N.grantee ∈ granteeCandidates(participant),
 *  some g in base has id N.narrows and grantNarrows(N, g). A base grant g to
 *  the participant's server is replaced, for this participant, by the valid
 *  chain grants naming it; other base grants stay. Invalid chain grants are
 *  ignored. */
export function applyChains(
  base: Grant[],
  chain: Grant[],
  participant: string,
  isDescendant: IsDescendant
): Grant[] {
  const server = participantServer(participant);
  // A server applies the grants it issued to itself directly; chains
  // concern the participants of another server. With no chain grants, a
  // grant to the server reaches none of its participants: the rule does not
  // depend on whether any chain grant is held at all.
  if (server === participant) return base;
  const candidates = granteeCandidates(participant);
  const mine = chain.filter(
    (n) => n.issuer === server && candidates.includes(n.grantee)
  );
  const out: Grant[] = [];
  for (const g of base) {
    if (g.grantee !== server || g.issuer === server) {
      out.push(g);
      continue;
    }
    for (const n of mine) if (grantNarrows(n, g, isDescendant)) out.push(n);
  }
  return out;
}

/** The peer's grant store: the grants it issued, with a per-participant
 *  cache. Ids are unique per issuer; adding a grant with an id already held
 *  replaces it. */
export class GrantStore {
  private readonly entries = new Map<string, Grant>();
  private readonly cache = new Map<string, Grant[]>();
  private readonly observers: ((grants: Grant[]) => void)[] = [];

  constructor(
    private readonly issuer: string,
    private readonly onChange: () => void = () => {},
    private readonly newId: () => string = randomUUID
  ) {}

  /** Issue (or, with a known id, replace) a grant; returns its id. */
  add(g: GrantInput): string {
    const id = g.id ?? this.newId();
    const { id: _id, ...rest } = g;
    this.entries.set(id, { ...rest, id, issuer: this.issuer });
    this.changed();
    return id;
  }

  /** Returns whether the grant existed. */
  remove(id: string): boolean {
    if (!this.entries.delete(id)) return false;
    this.changed();
    return true;
  }

  list(): Grant[] {
    return [...this.entries.values()];
  }

  /** Every grant that covers `participant` (itself or its server). */
  for(participant: string): Grant[] {
    let hit = this.cache.get(participant);
    if (!hit) {
      const candidates = granteeCandidates(participant);
      hit = this.list().filter((g) => candidates.includes(g.grantee));
      this.cache.set(participant, hit);
    }
    return hit;
  }

  observe(cb: (grants: Grant[]) => void): () => void {
    this.observers.push(cb);
    return () => {
      const i = this.observers.indexOf(cb);
      if (i >= 0) this.observers.splice(i, 1);
    };
  }

  private changed(): void {
    this.cache.clear();
    this.onChange();
    const list = this.list();
    for (const cb of [...this.observers]) cb(list);
  }
}
