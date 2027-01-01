import { grantOverlapsSubscription } from '../grants.js';
import { HOME_RTYPE } from '../home.js';
import { deepEqual } from '../paths.js';
import type { Grant } from '../sync.js';
import type {
  SnapshotDoc,
  SnapshotScope,
  SnapshotTombstone,
  SubScope,
  SubscribeMsg,
} from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection, InSub, OutSub } from './types.js';
import { grantsKey, NO_UNIT_YET } from './util.js';

/** Subscriptions of others: whether they are covered, and their snapshots. */
export class Serving {
  constructor(private readonly core: Core) {}

  /** participant → admitted incoming subscriptions (what we fan out to them). */
  readonly inSubs = new Map<string, InSub[]>();
  /** Subscriptions we hold until a grant covers them, by sender. */
  readonly pendingIn = new Map<string, SubscribeMsg[]>();

  /** Admitted when some read grant overlaps the subscription; what it then
   *  receives — snapshot included — is projected per message at egress. One
   *  no grant covers yet is held, and admitted when one appears. */
  handleSub(senderId: string, msg: SubscribeMsg, loaded = false): void {
    const { sub } = msg;
    const reason = this.core.subs.undeclaredIn(sub);
    if (reason) {
      console.error(
        `[mesh] refused a subscription from ${senderId}: ${reason}`
      );
      return void this.core.routing.sendTo(senderId, {
        t: 'sub_err',
        subId: msg.subId,
        reason,
      });
    }
    // A subscription rooted in our tree is served whole: its subtree is
    // loaded first, while the subscriber waits (lazy.ts).
    if (sub.unit && !loaded && this.core.unitLegs.unitToLoad(sub)) {
      this.core.routing.sendTo(senderId, {
        t: 'sub_wait',
        subId: msg.subId,
        loading: true,
      });
      const run = () => this.handleSub(senderId, msg, true);
      this.core.lazyState
        .ensureUnit(sub.unit.id, this.core.unitLegs.typesNamed(sub))
        .then(run, () =>
          this.core.routing.sendTo(senderId, {
            t: 'sub_err',
            subId: msg.subId,
            reason: 'load-failed',
          })
        );
      return;
    }
    const root = sub.root;
    if (
      !loaded &&
      root &&
      this.core.lazyState.active &&
      !this.core.lazyState.isCompleteFor(root.id, sub.types) &&
      this.core.loading.lazyDecides(root)
    ) {
      this.core.routing.sendTo(senderId, { t: 'sub_wait', subId: msg.subId });
      const run = () => this.handleSub(senderId, msg, true);
      this.core.lazyState.ensureTypes(root, sub.types).then(run, () =>
        this.core.routing.sendTo(senderId, {
          t: 'sub_err',
          subId: msg.subId,
          reason: 'load-failed',
        })
      );
      return;
    }
    if (this.admitSub(senderId, msg)) return;
    const waiting = this.pendingIn.get(senderId) ?? [];
    waiting.push(msg);
    if (sub.unit) this.core.unitLegs.unitsAwaited.add(sub.unit.id);
    this.pendingIn.set(senderId, waiting);
    this.core.routing.sendTo(senderId, { t: 'sub_wait', subId: msg.subId });
  }

  /** Admit the held subscriptions a grant now covers. */
  admitPending(): void {
    for (const [peerId, waiting] of [...this.pendingIn]) {
      const left = waiting.filter((msg) => !this.admitSub(peerId, msg));
      if (left.length) this.pendingIn.set(peerId, left);
      else this.pendingIn.delete(peerId);
    }
    this.core.unitLegs.unitsAwaited.clear();
    for (const waiting of this.pendingIn.values())
      for (const { sub } of waiting)
        if (sub.unit) this.core.unitLegs.unitsAwaited.add(sub.unit.id);
  }

  /** Does some read grant in `grants` overlap `sub`? A subscription rooted
   *  at a document we don't hold (yet) can't be placed: a read grant on its
   *  types then admits it, and egress decides per document as always. */
  subCovered(grants: Grant[], sub: SubScope): boolean {
    const unplaced =
      sub.root !== undefined && !this.core.index.has(sub.root.id);
    return grants.some(
      (g) =>
        grantOverlapsSubscription(g, sub, this.core.access.descFor(g)) ||
        (unplaced &&
          !!g.rights.read &&
          sub.types.some((t) => g.types.includes(t)))
    );
  }

  private admitSub(senderId: string, msg: SubscribeMsg): boolean {
    const grants = this.core.access.grantsFor(senderId);
    const sub = this.core.unitLegs.scopeOf(msg.sub);
    if (!sub || !this.subCovered(grants, sub)) return false;
    const list = this.inSubs.get(senderId) ?? [];
    const same =
      sub.bounded &&
      list.find(
        (s) =>
          s.sub.bounded &&
          s.sub.root!.id === sub.root!.id &&
          deepEqual(s.sub.channels ?? [], sub.channels ?? [])
      );
    list.push({ subId: msg.subId, sub, grants: grantsKey(grants) });
    this.inSubs.set(senderId, list);
    if (same)
      this.core.routing.sendTo(senderId, {
        t: 'sub_ok',
        subId: msg.subId,
        docs: [],
        tombstones: [],
        complete: [],
        watermark: this.core.clock.tick(),
        unit: sub.root,
        above: this.core.unitLegs.aboveUnit(senderId, sub.root!),
        same: same.subId,
      });
    else if (msg.have && !sub.bounded && this.answersWhole(sub))
      this.core.repair.offerBack(senderId, msg.subId);
    else this.sendSnapshot(senderId, msg.subId, sub);
    return true;
  }

  /** Do we hold documents of others that `leg` covers? */
  holdsSome(leg: OutSub): boolean {
    if (leg.sub === NO_UNIT_YET || leg.sub.bounded) return false;
    for (const [rtype, col] of this.core.collections) {
      if (!leg.sub.types.includes(rtype)) continue;
      for (const id of col.replica.ids())
        if (
          this.core.selects(leg.sub, rtype, id) &&
          this.core.homes.homeKey(rtype, id) !== this.core.id
        )
          return true;
    }
    return false;
  }

  /** Is all we'd send for `sub` inside what we answer for completely? */
  private answersWhole(sub: SubScope): boolean {
    const complete = this.completeScopes(sub);
    let whole = true;
    this.core.eachHeld(sub, (col, id) => {
      whole &&=
        this.core.layering.isLocal(col, id) ||
        this.core.inScopes(col.rtype, id, complete);
    });
    return whole;
  }

  /** The subscription's snapshot: what it matches here, egress filtering per
   *  document on the way out. Sent when it is admitted, and again whenever
   *  the subscriber's grants change (revalidateInSubs). */
  sendSnapshot(
    senderId: string,
    subId: string,
    sub: SubScope,
    /** Of a comparison: only these, and what isn't here (repair.ts). */
    part?: { ids: ReadonlySet<string>; gone: string[] }
  ): void {
    const msg = { subId, sub };
    const docs: SnapshotDoc[] = [];
    const tombstones: SnapshotTombstone[] = [];
    const complete = this.completeScopes(sub);
    for (const [rtype, col] of this.core.collections) {
      if (!msg.sub.types.includes(rtype)) continue;
      for (const id of part?.ids ?? col.replica.ids()) {
        if (part && !col.replica.has(id)) continue;
        if (!this.core.selects(msg.sub, rtype, id)) continue;
        if (this.core.layering.isLocal(col, id)) continue;
        const layers = this.core.layering.layersFor(senderId, col, id, (ch) =>
          this.core.routing.channelOk(sub, ch)
        );
        docs.push({
          rtype,
          id,
          doc: col.replica.raw(id),
          v: col.replica.rootStamp(id),
          paths: col.replica.pathStampsOf(id),
          at: col.replica.placeOf(id),
          ch: col.baseOf(id),
          by: col.replica.creatorOf(id)?.by,
          ...(layers ? { layers } : {}),
        });
      }
      // Removed entities are placed where they were (tombChains), so only the
      // tombstones inside the subscription's scope go out; egress then drops
      // any the subscriber's grants don't cover. Inside a complete scope a
      // document's absence says enough: no tombstone for it.
      for (const t of part ? [] : col.replica.tombstones()) {
        if (!this.core.selects(msg.sub, rtype, t.id, true)) continue;
        if (this.core.inScopes(rtype, t.id, complete)) continue;
        tombstones.push({ rtype, id: t.id, v: t.v });
      }
    }
    this.core.routing.sendTo(senderId, {
      t: 'sub_ok',
      subId: msg.subId,
      docs,
      tombstones,
      complete,
      watermark: this.core.clock.tick(),
      ...(part ? { compared: { gone: part.gone } } : {}),
      ...(sub.bounded && !part
        ? {
            unit: sub.root,
            above: this.core.unitLegs.aboveUnit(senderId, sub.root!),
          }
        : {}),
    });
  }

  /** Where a snapshot this peer sends is complete: its own home (on a
   *  server: with its participants' homes, which it caches while they are
   *  linked), and on a server each cached subtree whose subscription to its
   *  home is active. A participant (a tab) vouches for its own home only:
   *  over a direct link it relays nothing. */
  completeScopes(sub?: SubScope): SnapshotScope[] {
    const out: SnapshotScope[] = [];
    if (!this.core.lazyState.active)
      out.push({ home: this.core.id, root: null });
    else {
      // A peer that loads vouches only for what is loaded whole (point 6 of
      // lazy-types.md): the subscription's root once complete; its
      // participants' homes, which it caches and never loads.
      const r = sub?.root;
      const bounded = sub?.bounded;
      if (
        r &&
        (bounded
          ? this.core.lazyState.isWhole(r.id)
          : this.core.lazyState.isCompleteFor(r.id, sub.types)) &&
        this.core.loading.lazyDecides(r)
      )
        out.push({
          home: this.core.id,
          root: { rtype: r.rtype, id: r.id },
          ...(bounded ? { bounded } : {}),
        });
      for (const tab of this.core.granting.tabHomes.keys())
        out.push({ home: tab, root: null });
    }
    if (this.core.upstream) return out;
    const seen = new Set<string>();
    for (const interest of this.core.subs.interests.values()) {
      const r = interest.sub.root;
      if (!r) continue;
      const h =
        r.rtype === HOME_RTYPE ? r.id : this.core.homes.homeKey(r.rtype, r.id);
      if (h === undefined || h === this.core.id) continue;
      if (interest.legs.get(h)?.status !== 'active') continue;
      const { bounded } = interest.sub;
      const key = `${h}\0${r.rtype}\0${r.id}\0${!!bounded}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({
        home: h,
        root: { rtype: r.rtype, id: r.id },
        ...(bounded ? { bounded } : {}),
      });
    }
    return out;
  }

  /** Does an active subscription leg to `peer` select (col, id)? */
  servedBy(peer: string, col: AnyCollection, id: string): boolean {
    for (const leg of this.core.subs.outSubs.values())
      if (
        leg.peer === peer &&
        leg.status === 'active' &&
        this.core.selects(leg.sub, col.rtype, id, true)
      )
        return true;
    return false;
  }

  /** Drop the subscriptions no grant covers any more, and send the others a
   *  fresh snapshot when the subscriber's grants changed: a wider grant
   *  brings documents nobody writes to, and nothing else would deliver them
   *  (the subscriber forgets what it may no longer read itself, see
   *  forgetUnreadable). */
  revalidateInSubs(): void {
    for (const [peerId, subs] of [...this.inSubs]) {
      const grants = this.core.access.grantsFor(peerId);
      const key = grantsKey(grants);
      const kept = subs.filter((s) => this.subCovered(grants, s.sub));
      if (kept.length) this.inSubs.set(peerId, kept);
      else this.inSubs.delete(peerId);
      for (const s of kept) {
        if (s.grants === key) continue;
        s.grants = key;
        this.sendSnapshot(peerId, s.subId, s.sub);
      }
    }
  }
}
