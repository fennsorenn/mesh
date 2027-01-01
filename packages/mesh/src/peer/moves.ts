import type { Place } from '../containment.js';
import type { AppliedChange } from '../replica.js';
import type { NodeRef } from '../sync.js';
import type { Core } from './core.js';
import { fieldAt } from './util.js';

/** Moves, and who gains or loses the subtree by them. */
export class Moves {
  constructor(private readonly core: Core) {}

  //
  // A move carries a whole subtree somewhere else, and with it what grants and
  // subscriptions cover. Everyone who was served the moved document and still
  // is gets the move itself; who no longer is, is told to forget the
  // subtree's documents (DropMsg); who newly is, gets them whole. The mover
  // cleans up after itself once the home took the move (forgetLeft).

  /** PeerCore: before (rtype, id) goes to `place`. When that changes its
   *  parent here: what to call once it is there, to tell the observers and
   *  subscribers of what it carries along. */
  beginMove(
    rtype: string,
    id: string,
    place: Place
  ): ((change: AppliedChange<any>) => void) | undefined {
    const from = this.core.index.parentOf(id);
    const to = this.core.places.placement(rtype, id, place).parent;
    if (from === undefined || !to || from === to.id) return undefined;
    const ids = this.core.index.subtree(id);
    const refs = this.core.places.refs(ids);
    const above = new Set(this.core.places.tree.ancestors(id).map((a) => a.id));
    const was = this.servedAmong(ids);
    return (change) => {
      if (this.core.index.parentOf(id) === from) return; // a newer move stands
      this.core.lazyState.moved(id);
      const now = new Set(this.core.places.tree.ancestors(id).map((a) => a.id));
      const changed = new Set(
        [...above, ...now].filter((a) => above.has(a) !== now.has(a))
      );
      this.core.sets.notifyLater(() => {
        for (const d of ids.slice(1)) {
          const t = this.core.index.rtypeOf(d);
          if (t)
            this.core.collections.get(t)?.notifyCarried(d, changed, change);
        }
      });
      const heard = this.servedAmong([id]);
      const serve = () => this.serveMoved(refs, was, heard);
      // Without an ack it stands even if the set it is in is refused.
      if (this.core.collections.get(rtype)?.isSaved(id))
        this.core.sets.afterCommit(serve);
      else this.core.sets.afterTx(serve);
    };
  }

  /** Which of `ids` each subscriber is served: subscribed, and readable. An
   *  endpoint (a tab) serves only its own home. */
  servedAmong(ids: readonly string[]): Map<string, Set<string>> {
    const out = new Map<string, Set<string>>();
    if (!this.core.serving.inSubs.size) return out;
    const docs = ids.flatMap((id) => {
      const rtype = this.core.index.rtypeOf(id);
      const col = rtype ? this.core.collections.get(rtype) : undefined;
      if (!col?.replica.has(id) || this.core.layering.isLocal(col, id))
        return [];
      if (
        this.core.upstream &&
        this.core.homes.homeKey(col.rtype, id) !== this.core.id
      )
        return [];
      return [{ col, id }];
    });
    for (const [peer, subs] of this.core.serving.inSubs) {
      if (!this.core.links.has(peer) || this.core.routes.isSibling(peer))
        continue;
      const mine = docs.filter(
        ({ col, id }) =>
          subs.some((s) => this.core.selects(s.sub, col.rtype, id)) &&
          this.core.access.readable(peer, col.rtype, id)
      );
      out.set(peer, new Set(mine.map((d) => d.id)));
    }
    return out;
  }

  /** The documents `refs` moved: bring each subscriber from what it was
   *  served (`was`) to what it is served now. One removed since, in the same
   *  set, was removed where the move put it: who isn't served there (`heard`:
   *  who is) hears of it here only. */
  serveMoved(
    refs: readonly NodeRef[],
    was: Map<string, Set<string>>,
    heard: Map<string, Set<string>>
  ): void {
    // And what the same set created below them after the move: it went out
    // before the documents it sits under.
    const seen = new Set(refs.map((r) => r.id));
    const more = this.core.places.refs(this.core.index.subtree(refs[0].id));
    refs = [...refs, ...more.filter((r) => !seen.has(r.id))];
    const ids = refs.map((r) => r.id);
    this.core.unitLegs.tellAbove(refs);
    const now = this.servedAmong(ids);
    this.core.sets.txScope(() => {
      for (const [peer, is] of now) {
        const had = was.get(peer) ?? new Set();
        const docs = refs.filter(
          ({ id }) =>
            had.has(id) &&
            !is.has(id) &&
            (this.core.index.has(id) || !heard.get(peer)?.size)
        );
        if (docs.length) this.core.routing.transmit(peer, { t: 'drop', docs });
        for (const id of ids)
          if (is.has(id) && !had.has(id)) this.sendWhole(id, peer);
      }
    });
  }

  /** Send `peer` a held document as it is here: value, place and stamps. */
  sendWhole(id: string, peer: string): void {
    const col = this.core.collections.get(this.core.index.rtypeOf(id) ?? '');
    const v = col?.replica.rootStamp(id);
    if (!col || !v) return;
    const doc = col.replica.raw(id);
    const to = new Set([peer]);
    this.core.routing.deliver(
      {
        ...this.core.routing.snapshotEnv(
          col,
          'upsert',
          id,
          doc,
          v,
          this.core.id
        ),
        at: col.replica.placeOf(id),
      },
      to
    );
    for (const [path, pv] of Object.entries(col.replica.pathStampsOf(id) ?? {}))
      this.core.routing.deliver(
        this.core.routing.snapshotEnv(
          col,
          'fields',
          id,
          fieldAt(doc, path),
          pv,
          this.core.id
        ),
        to
      );
    this.core.layering.sendLayers(col, id, peer);
  }

  /** The home took our move of `id` away from `from`: forget what of its
   *  subtree a subscription of ours covered there and none covers now. */
  forgetLeft(id: string, from: NodeRef | null | undefined): void {
    if (!from || this.core.index.parentOf(id) === from.id) return;
    const covered = this.core.subs.coveredNow();
    const pending = this.core.caches.pendingKeys();
    const roots = [
      ...this.core.subs.interests.values(),
      ...this.core.granting.tabHomes.values(),
    ];
    const out = this.core.places
      .refs(this.core.index.subtree(id))
      .filter(({ rtype, id: d }) => {
        const col = this.core.collections.get(rtype);
        if (
          !col ||
          this.core.caches.isKept(col, d, pending) ||
          covered(rtype, d)
        )
          return false;
        return roots.some(
          ({ sub }) =>
            sub.types.includes(rtype) &&
            (!sub.root ||
              sub.root.id === from.id ||
              this.core.homes.isDescendantOrWas(
                from.rtype,
                from.id,
                sub.root.id
              ))
        );
      });
    if (out.length) this.core.caches.forgetDocs(out);
  }
}
