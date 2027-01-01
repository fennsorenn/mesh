import { deepEqual } from '../paths.js';
import { type ComparisonStats, Repair, type Summed } from '../repair.js';
import { addHash } from '../replica.js';
import { compareHLC, type HLC } from '../sync.js';
import type { SnapshotDoc, SubScope } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection } from './types.js';
import { NO_UNIT_YET } from './util.js';

/** What the comparison with other peers (repair.ts) needs to know of this one. */
export class Comparing {
  constructor(private readonly core: Core) {}

  /** `from` said that `gone` is gone. What it kept below them, since a write
   *  to it waits there, or left out of a comparison, sits below nothing now:
   *  that goes too, but for what waits for an answer here. */
  forgetLeftBelow(gone: readonly { id: string }[], from: string): void {
    const left = gone
      .filter((d) => !this.core.index.has(d.id))
      .flatMap((d) => this.core.removals.below(d.id))
      .filter((d) => this.isLoose(d.col.rtype, d.id))
      .map((d) => ({ rtype: d.col.rtype, id: d.id }));
    if (left.length) this.core.caches.forgetDocs(left, { origin: from });
  }

  /** Does it sit below nothing, neither here nor as its source said? */
  isLoose(rtype: string, id: string): boolean {
    return (
      this.core.index.has(id) && this.core.homes.homeOf(rtype, id) === undefined
    );
  }

  /** Documents of `sub`'s types that sit below none we know. */
  loose(sub: SubScope): { col: AnyCollection; id: string }[] {
    const out: { col: AnyCollection; id: string }[] = [];
    for (const [rtype, col] of this.core.collections)
      if (sub.types.includes(rtype))
        for (const id of col.replica.ids())
          if (!this.core.layering.isLocal(col, id) && this.isLoose(rtype, id))
            out.push({ col, id });
    return out;
  }

  newRepair(): Repair {
    return new Repair(
      {
        served: () => this.eachInSub(),
        taken: () => this.eachOutSub(),
        covers: (peer, sub, ours, rtype, id) => {
          const scope = ours
            ? this.core.subs.outSubs.get(sub)?.sub
            : this.core.serving.inSubs.get(peer)?.find((s) => s.subId === sub)
                ?.sub;
          if (!scope || scope === NO_UNIT_YET) return false;
          if (!scope.types.includes(rtype)) return false;
          // Forgotten, nothing says where it was. Below nothing, neither.
          if (ours ? this.isLoose(rtype, id) : !this.core.index.has(id))
            return true;
          return this.core.selects(scope, rtype, id, true);
        },
        given: (peer, subId) => {
          const sub = this.core.serving.inSubs
            .get(peer)
            ?.find((s) => s.subId === subId)?.sub;
          if (!sub) return undefined;
          const complete = this.core.serving.completeScopes(sub);
          const docs: Summed[] = [];
          this.core.eachHeld(sub, (col, id, tombstoned) => {
            if (tombstoned || this.core.layering.isLocal(col, id)) return;
            if (!this.core.inScopes(col.rtype, id, complete)) return;
            if (!this.core.access.readable(peer, col.rtype, id)) return;
            const hash = this.hashOf(
              col,
              id,
              (ch) =>
                this.core.routing.channelOk(sub, ch) &&
                this.core.access.readable(peer, col.rtype, id, ch)
            );
            docs.push({ id, hash });
          });
          return { complete, docs };
        },
        held: (peer, subId, scopes) => {
          const leg = this.core.subs.outSubs.get(subId);
          if (leg?.peer !== peer || leg.sub === NO_UNIT_YET) return undefined;
          const complete = this.core.subs.acceptedScopes(peer, {
            complete: scopes,
          });
          const pending = this.core.caches.pendingKeys();
          const docs: Summed[] = [];
          this.core.eachHeld(leg.sub, (col, id, tombstoned) => {
            const waits =
              pending.has(`${col.rtype}\0${id}`) ||
              this.core.caches.isWaitedOn(col, id);
            if ((tombstoned && !waits) || this.core.layering.isLocal(col, id))
              return;
            if (!waits && this.isLoose(col.rtype, id)) return; // below
            if (this.core.homes.homeKey(col.rtype, id) === this.core.id) return;
            if (!this.core.inScopes(col.rtype, id, complete)) return;
            docs.push({
              id,
              hash: waits
                ? NaN
                : this.hashOf(col, id, (ch) =>
                    this.core.routing.channelOk(leg.sub, ch)
                  ),
            });
          });
          // Below nothing: the source knows where it is, or that it is gone.
          // (Any hash but its own, and none that adds nothing to the sum.)
          for (const { col, id } of this.loose(leg.sub))
            if (!pending.has(`${col.rtype}\0${id}`)) docs.push({ id, hash: 1 });
          return docs;
        },
        send: (peer, subId, ids, gone) => {
          const s = this.core.serving.inSubs
            .get(peer)
            ?.find((x) => x.subId === subId);
          if (s)
            this.core.serving.sendSnapshot(peer, subId, s.sub, { ids, gone });
        },
        equal: (peer, subId, complete) => {
          if (this.core.subs.outSubs.get(subId)?.status === 'active') return;
          this.core.subs.handleSubOk(peer, {
            t: 'sub_ok',
            subId,
            docs: [],
            tombstones: [],
            complete,
            watermark: this.core.clock.tick(),
            compared: { gone: [] },
          });
        },
        awaitPart: (subId) => {
          const leg = this.core.subs.outSubs.get(subId);
          if (!leg || leg.status !== 'active') return;
          leg.touched = new Set();
          this.core.subs.unsettledLegs.add(leg);
        },
        isActive: (subId) =>
          this.core.subs.outSubs.get(subId)?.status === 'active',
        transmit: (peer, msg) => this.core.routing.sendTo(peer, msg),
      },
      this.core.cfg.compareAfterMs ?? 2000
    );
  }

  /** What comparing with other peers found: each document that wasn't the
   *  same on both sides was sent again, and is counted here (repair.ts). */
  get comparisons(): Readonly<ComparisonStats> {
    return this.core.repair.stats;
  }

  private *eachInSub(): Iterable<[string, string]> {
    for (const [peer, subs] of this.core.serving.inSubs)
      if (this.core.links.has(peer) && !this.core.routes.isSibling(peer))
        for (const s of subs) yield [peer, s.subId];
  }

  private *eachOutSub(): Iterable<[string, string]> {
    for (const leg of this.core.subs.outSubs.values())
      if (leg.status === 'active' && !this.core.routes.isSibling(leg.peer))
        yield [leg.peer, leg.subId];
  }

  private hashOf(
    col: AnyCollection,
    id: string,
    wants: (ch: string) => boolean
  ): number {
    const d = col.replica.digest(id)!;
    let out = d.doc;
    for (const [ch, h] of d.layers)
      if (!this.core.channels.get(ch)!.local && wants(ch))
        out = addHash(out, h);
    return out;
  }

  /** How what we hold differs from `d`, for `comparisons`. */
  whatDiffers(sub: SubScope, col: AnyCollection, d: SnapshotDoc): string[] {
    const r = col.replica;
    if (!r.has(d.id)) return ['missing'];
    const same = (a: HLC | undefined, b: HLC | undefined): boolean =>
      a && b ? compareHLC(a, b) === 0 : a === b;
    const out: string[] = [];
    const at = r.placeOf(d.id);
    if (r.baseOf(d.id) !== d.ch) out.push('base');
    if (
      at?.parent?.id !== d.at?.parent?.id ||
      at?.order !== d.at?.order ||
      !same(at?.v, d.at?.v)
    )
      out.push('place');
    if (
      !same(r.rootStamp(d.id), d.v) ||
      !deepEqual(r.pathStampsOf(d.id) ?? {}, d.paths ?? {})
    )
      out.push('document');
    const theirs = d.layers ?? {};
    for (const ch of new Set([
      ...r.layersOf(d.id).keys(),
      ...Object.keys(theirs),
    ])) {
      if (this.core.channels.get(ch)?.local) continue;
      if (!this.core.routing.channelOk(sub, ch)) continue;
      const live = (
        ws: Iterable<readonly [string, { gone?: true; v?: HLC }]>
      ) =>
        Object.fromEntries(
          [...ws].filter(([, w]) => !w.gone).map(([p, w]) => [p, w.v])
        );
      const a = live(r.layersOf(d.id).get(ch) ?? []);
      const b = live((theirs[ch] ?? []).map((w) => [w.path, w] as const));
      if (!deepEqual(a, b)) out.push(`layer ${ch}`);
    }
    return out;
  }
}
