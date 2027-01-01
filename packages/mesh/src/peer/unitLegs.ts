import type { LocalWrite } from '../collection.js';
import type { Place } from '../containment.js';
import { HOME_RTYPE } from '../home.js';
import { SHARE_RTYPE } from '../share.js';
import type { NodeRef } from '../sync.js';
import type {
  AboveMsg,
  MeshMessage,
  OpEnvelope,
  SubOkMsg,
  SubScope,
  SubscriptionRequest,
  UnitRequest,
} from '../wire.js';
import type { Core } from './core.js';
import type { Interest, OutSub } from './types.js';
import { NO_UNIT_YET } from './util.js';

/** Subscriptions to units (units.ts): finding them, and what lies above them. */
export class UnitLegs {
  constructor(private readonly core: Core) {}

  *unitInterests(): Iterable<Interest> {
    for (const i of this.core.subs.interests.values())
      if (i.request.unit) yield i;
  }

  /** What holds a unit here: observers, and writes awaiting their answer. */
  *watchedDocs(): Iterable<{ id: string; ask: () => void }> {
    for (const col of this.core.collections.values()) yield* col.watched();
    for (const w of this.core.acks.waiting()) yield { id: w.id, ask: () => {} };
  }
  /** Subscriptions to units held in pendingIn wait for these documents. */
  readonly unitsAwaited = new Set<string>();
  private unitsDue = false;

  /** Is (rtype, id), below `root`, or something between them lazy? Then it is
   *  in another unit. */
  lazyBetween(rtype: string, id: string, root: string): boolean {
    const isLazy = (t: string | undefined): boolean =>
      t !== undefined && !!this.core.collections.get(t)?.cfg.lazy;
    if (id === root) return false;
    if (isLazy(rtype)) return true;
    const seen = new Set([id]);
    let cur: string | null | undefined = id;
    for (;;) {
      const up: string | null | undefined =
        this.core.index.parentOf(cur) ??
        this.core.homes.tombChains.get(cur)?.[1];
      if (!up || up === root || seen.has(up)) return false;
      seen.add(up);
      if (isLazy(this.core.index.rtypeOf(up) ?? this.removedType(up)))
        return true;
      cur = up;
    }
  }

  /** The lazy type removed document `id` was of. */
  private removedType(id: string): string | undefined {
    for (const [rtype, col] of this.core.collections)
      if (col.cfg.lazy && col.replica.isTombstoned(id)) return rtype;
    return undefined;
  }

  /** The root of the unit held document `id` is in: its nearest lazy
   *  ancestor-or-self; without one, the topmost below the home. */
  unitOf(id: string): NodeRef | undefined {
    const rtype = this.core.index.rtypeOf(id);
    if (rtype === undefined || !this.core.lazyState.onDemand(rtype))
      return undefined;
    const seen = new Set<string>();
    let cur: NodeRef = { rtype, id };
    while (!seen.has(cur.id)) {
      seen.add(cur.id);
      if (this.core.collections.get(cur.rtype)?.cfg.lazy) break;
      const up = this.core.index.parentRefOf(cur.id);
      if (!up || !this.core.index.has(up.id)) break;
      if (up.rtype === HOME_RTYPE || up.rtype === SHARE_RTYPE) break;
      cur = up;
    }
    return { rtype: cur.rtype, id: cur.id };
  }

  /** What a subscription to the unit under `root` selects: every type that can
   *  sit in one. */
  private unitScope(root: NodeRef, channels?: string[]): SubScope {
    const types = [...this.core.models]
      .filter(([t, m]) => !m.lazy && this.core.lazyState.onDemand(t))
      .map(([t]) => t);
    if (!types.includes(root.rtype)) types.push(root.rtype);
    return {
      types,
      root: { rtype: root.rtype, id: root.id },
      bounded: true,
      ...(channels ? { channels } : {}),
    };
  }

  /** What `sub` selects here; undefined for the unit of a document that isn't
   *  here. */
  scopeOf(sub: SubscriptionRequest): SubScope | undefined {
    if (!sub.unit) return sub;
    const root = this.unitOf(sub.unit.id);
    return root && this.unitScope(root, sub.channels);
  }

  /** The parents of documents this peer doesn't hold, above the units it
   *  subscribes. */
  readonly unitsAbove = new Map<string, NodeRef>();

  mapAbove(): void {
    this.unitsAbove.clear();
    for (const { above, sub } of this.core.subs.interests.values()) {
      if (!above || !sub.root) continue;
      let cur = sub.root;
      for (const up of above) {
        this.unitsAbove.set(cur.id, up);
        cur = up;
      }
    }
  }

  /** What document `id`, which this peer doesn't hold, sits under. */
  aboveUnheld(id: string): NodeRef | undefined {
    const share = this.core.sharing.shareByRoot.get(id);
    return share !== undefined
      ? { rtype: SHARE_RTYPE, id: share }
      : (this.unitsAbove.get(id) ?? this.hiddenAbove.get(id));
  }

  /** `SubOkMsg.above` for the unit under `root`. */
  aboveUnit(peer: string, root: NodeRef): NodeRef[] {
    const grants = this.core.access.grantsFor(peer);
    const out: NodeRef[] = [];
    let cur = root;
    const seen = new Set<string>();
    while (!seen.has(cur.id)) {
      seen.add(cur.id);
      const up =
        this.core.index.parentRefOf(cur.id) ?? this.aboveUnheld(cur.id);
      if (!up) return out;
      // (By their roots alone: a covered folder may be of a type left out.)
      const { rtype, id } = up;
      if (
        rtype !== HOME_RTYPE &&
        !grants.some(
          (g) =>
            id === g.root.id ||
            this.core.access.descFor(g)(rtype, id, g.root.id)
        )
      )
        break;
      out.push({ rtype, id });
      cur = up;
    }
    const home = this.core.homes.homeOf(cur.rtype, cur.id);
    if (home !== undefined) out.push({ rtype: HOME_RTYPE, id: home });
    return out;
  }

  /** What the units under some of `refs` sit below changed: tell who
   *  subscribes one and may not hold what moved. */
  tellAbove(refs: readonly NodeRef[]): void {
    const moved = new Set(refs.map((r) => r.id));
    this.tellHidden((id) => moved.has(id));
    for (const [peer, subs] of this.core.serving.inSubs)
      for (const { subId, sub } of subs)
        if (sub.bounded && moved.has(sub.root!.id) && this.core.links.has(peer))
          this.core.routing.sendTo(peer, {
            t: 'sub_ok',
            subId,
            docs: [],
            tombstones: [],
            complete: [],
            watermark: this.core.clock.tick(),
            unit: sub.root,
            above: this.aboveUnit(peer, sub.root!),
            same: subId,
          });
  }

  /** What documents sit below that this peer doesn't hold, but others under
   *  them, as their source said (AboveMsg). */
  readonly hiddenAbove = new Map<string, NodeRef>();

  /** What we told each peer of that kind: by document, what it sits below. */
  readonly hiddenTold = new Map<
    string,
    Map<string, { of: NodeRef; said: string }>
  >();

  /** Is `peer` served document `ref`? */
  private isServed(peer: string, { rtype, id }: NodeRef): boolean {
    const col = this.core.collections.get(rtype);
    return (
      !!col?.replica.has(id) &&
      !this.core.layering.isLocal(col, id) &&
      !!this.core.serving.inSubs
        .get(peer)
        ?.some((s) => this.core.selects(s.sub, rtype, id)) &&
      this.core.access.readable(peer, rtype, id)
    );
  }

  /** Before `msg` goes to `peer`: say what the parents in it that `peer` isn't
   *  served sit below, if it wasn't said. */
  tellParents(peer: string, msg: MeshMessage): void {
    if (
      !this.core.serving.inSubs.get(peer)?.length ||
      this.core.routes.isSibling(peer)
    )
      return;
    const parents = new Map<string, NodeRef>();
    const add = (at?: Place): void => {
      const p = at?.parent;
      if (p && p.rtype !== HOME_RTYPE && p.rtype !== SHARE_RTYPE)
        parents.set(p.id, p);
    };
    if (msg.t === 'op' || msg.t === 'ack') add(msg.at);
    else if (msg.t === 'tx') for (const op of msg.ops) add(op.at);
    else if (msg.t === 'sub_ok') for (const d of msg.docs) add(d.at);
    if (!parents.size) return;
    this.say(
      peer,
      [...parents.values()].filter((p) => !this.isServed(peer, p))
    );
  }

  private say(peer: string, refs: readonly NodeRef[]): void {
    let told = this.hiddenTold.get(peer);
    const docs: AboveMsg['docs'] = [];
    for (const { rtype, id } of refs) {
      const of = { rtype, id };
      const up = this.aboveUnit(peer, of);
      const said = JSON.stringify(up);
      // (Whose it is, isn't known here either.)
      if (up.at(-1)?.rtype !== HOME_RTYPE || told?.get(id)?.said === said)
        continue;
      if (!told) this.hiddenTold.set(peer, (told = new Map()));
      told.set(id, { of, said });
      docs.push({ of, up });
    }
    if (docs.length) this.core.routing.transmit(peer, { t: 'above', docs });
  }

  /** What some of the documents we told of sit below may have changed. */
  private tellHidden(which: (id: string) => boolean): void {
    for (const [peer, told] of this.hiddenTold)
      this.say(
        peer,
        [...told.values()].flatMap(({ of }) => (which(of.id) ? [of] : []))
      );
  }

  handleAbove(from: string, msg: AboveMsg): void {
    if (!Array.isArray(msg.docs)) return;
    const isRef = (r: NodeRef | undefined): boolean =>
      typeof r?.id === 'string' && this.core.collections.has(r.rtype);
    const put: [string, NodeRef][] = [];
    for (const { of, up } of msg.docs) {
      if (!isRef(of) || !Array.isArray(up) || !up.every(isRef)) continue;
      const home = up.at(-1);
      if (home?.rtype !== HOME_RTYPE || home.id === this.core.id) continue;
      if (!this.core.access.speaksFor(from, home.id)) continue;
      const chain = [of, ...up];
      // Another home's stay as that says.
      if (
        chain.some(({ rtype, id }) => {
          const is = this.core.homes.homeKey(rtype, id);
          return (
            is !== undefined &&
            is !== home.id &&
            !this.core.access.speaksFor(from, is)
          );
        })
      )
        continue;
      for (let i = 0; i + 1 < chain.length; i++) {
        const had = this.hiddenAbove.get(chain[i].id);
        if (had?.id === chain[i + 1].id) continue;
        put.push([chain[i].id, chain[i + 1]]);
      }
    }
    if (!put.length) return;
    // What is below them moves along.
    const moved = new Set(put.map(([id]) => id));
    for (const id of moved)
      for (const [d, up] of this.hiddenAbove) if (up.id === id) moved.add(d);
    const refs = [...moved].flatMap((id) =>
      this.core.index.has(id)
        ? []
        : this.core.index
            .childrenOf(id)
            .flatMap((c) => this.core.places.refs(this.core.index.subtree(c)))
    );
    const was = this.core.moves.servedAmong(refs.map((r) => r.id));
    for (const [id, up] of put) this.hiddenAbove.set(id, up);
    this.tellHidden(() => true);
    if (refs.length) this.core.moves.serveMoved(refs, was, new Map());
  }

  typesNamed(sub: UnitRequest): string[] {
    return [...new Set([sub.unit.rtype, ...(sub.as ?? [])])];
  }

  /** Has the unit `sub` asks for to be loaded before it can be served? */
  unitToLoad(sub: UnitRequest): boolean {
    if (!this.core.lazyState.active) return false;
    const { id } = sub.unit;
    const root = this.unitOf(id);
    return root
      ? !this.core.lazyState.isWhole(root.id) &&
          this.core.loading.lazyDecides(root)
      : this.typesNamed(sub).some((t) => this.core.loading.lazyUnknown(t, id));
  }

  /** Those of `rtypes` whose document `id`, or what of them is `below` it, is
   *  to be subscribed by unit: this peer doesn't load them, and no
   *  subscription of the app's brings them. */
  toSubscribe(rtypes: string[], id: string, below: boolean): string[] {
    const held = this.core.index.rtypeOf(id);
    // (Of a removed one, whoever serves it says when it is back.)
    if (held !== undefined ? !below : this.core.homes.tombChains.has(id))
      return [];
    if (
      held !== undefined &&
      this.core.homes.homeKey(held, id) === this.core.id
    )
      return [];
    return rtypes.filter(
      (t) =>
        this.core.lazyState.onDemand(t) &&
        !this.core.lazyState.loads(t) &&
        (held === undefined || this.core.lazyState.onDemand(held)) &&
        ![...this.core.subs.interests.values()].some(
          ({ auto, sub }) =>
            !auto &&
            sub.types.includes(t) &&
            (!sub.root ||
              (held !== undefined &&
                this.core.selects({ ...sub, types: [held] }, held, id)))
        )
    );
  }

  /** Subscribe the unit of `id`, a document of one of `rtypes` or (`below`) one
   *  they sit below, if it is to be and isn't. Returns the interest in it. */
  wantUnit(rtypes: string[], id: string, below: boolean): Interest | undefined {
    if (this.core.closed || this.core.units.recent(id))
      return this.core.units.recent(id) ? this.core.units.find(id) : undefined;
    const due = this.toSubscribe(rtypes, id, below);
    if (!due.length) return undefined;
    const held = this.core.index.rtypeOf(id);
    // What it may be: of these types or, listed below, whatever they sit under.
    const as = new Set(held !== undefined ? [held] : due);
    if (below && held === undefined)
      for (const t of as)
        for (const p of this.core.models.get(t)?.parents ?? [])
          if (this.core.lazyState.onDemand(p)) as.add(p);
    const [rtype, ...more] = as;
    return this.core.units.want({ rtype, id }, more);
  }

  /** `from` sent a document we don't hold, of a unit we have let go (it hadn't
   *  heard of that): nothing would keep it up to date. */
  isStray(from: string, env: OpEnvelope): boolean {
    const { rtype, id } = env;
    return (
      this.core.lazyState.onDemand(rtype) &&
      !this.core.lazyState.loads(rtype) &&
      !this.core.homes.isOwnParticipant(from) &&
      env.origin !== this.core.id &&
      this.core.homes.homeKey(rtype, id) !== this.core.id &&
      !this.isSubscribed(rtype, id)
    );
  }

  private isSubscribed(rtype: string, id: string): boolean {
    for (const { sub } of this.core.subs.interests.values())
      if (this.core.selects(sub, rtype, id, true)) return true;
    return false;
  }

  /** What a peer makes or puts where it subscribes nothing is no longer kept
   *  up to date, so that counts as reading it. */
  keepWritten(rtype: string, w: LocalWrite): void {
    const { id } = w;
    if (this.core.closed || w.hydrateV || !this.core.lazyState.onDemand(rtype))
      return;
    if (this.core.lazyState.loads(rtype)) return;
    if (!this.core.index.has(id) && w.op !== 'restore') return;
    if (this.core.homes.homeKey(rtype, id) === this.core.id) return;
    if (this.core.layering.isLocal(this.core.collections.get(rtype)!, id))
      return;
    if (!this.isSubscribed(rtype, id)) this.core.units.want({ rtype, id }, []);
  }

  /** `from` moved a document we don't hold into a unit we do: it took us for
   *  still holding the unit it comes from, which we had just let go. Ask for
   *  this one again. */
  movedInUnheld(from: string, env: OpEnvelope): void {
    const up = env.at?.parent;
    const type = up && this.core.index.rtypeOf(up.id);
    if (!type || this.core.collections.get(env.rtype)?.cfg.lazy) return;
    if (this.core.index.has(env.id) || this.core.homes.tombChains.has(env.id))
      return;
    this.askAgain(from, type, up.id);
  }

  /** We couldn't take news from `from`. If it is of a unit that we just moved
   *  below what we don't hold, we don't know whose it is until `from` says
   *  where that is (tellAbove), or the move is undone: then ask for it again. */
  missedInUnit(from: string, env: OpEnvelope): void {
    const id = this.core.index.has(env.id) ? env.id : env.at?.parent?.id;
    const type = id === undefined ? undefined : this.core.index.rtypeOf(id);
    if (
      id === undefined ||
      !type ||
      this.core.homes.homeKey(type, id) !== undefined
    )
      return;
    for (const { sub, above, legs } of this.core.subs.interests.values()) {
      const leg = legs.get(from);
      if (!leg || !sub.bounded || !this.core.selects(sub, type, id)) continue;
      if (above?.[0]?.id !== this.core.index.parentOf(sub.root!.id))
        leg.missed = true;
    }
  }

  /** Ask for the units again that we missed news of, once we know whose they
   *  are. */
  askMissed(): void {
    for (const leg of [...this.core.subs.outSubs.values()]) {
      const { root } = leg.sub;
      if (!leg.missed || !root) continue;
      if (this.core.homes.homeKey(root.rtype, root.id) === undefined) continue;
      this.core.subs.dropLeg(leg, true);
      this.core.subs.reconcileInterest(leg.interest);
    }
  }

  /** Have `from` send the units we hold `id` in once more. */
  private askAgain(from: string, rtype: string, id: string): void {
    for (const interest of [...this.core.subs.interests.values()]) {
      const leg = interest.legs.get(from);
      if (!interest.request.unit || leg?.status !== 'active') continue;
      if (!this.core.selects(interest.sub, rtype, id)) continue;
      this.core.subs.dropLeg(leg, true);
      this.core.subs.reconcileInterest(interest);
    }
  }

  /** Interest `i` in a unit is in none we know of: let go of what it held. */
  private unplaceUnit(i: Interest): void {
    const left = i.sub;
    i.sub = NO_UNIT_YET;
    for (const l of i.legs.values()) l.sub = i.sub;
    // (Before it is forgotten where that sits.)
    this.core.subs.forgetUncovered(left);
    i.above = undefined;
    this.mapAbove();
  }

  /** The source of `leg` has nothing for us of the unit it asks for. If that is
   *  its home, there is nothing: it went while we weren't linked, say. */
  unitGone(leg: OutSub): void {
    const { interest } = leg;
    const { root } = interest.sub;
    if (
      interest.request.unit &&
      root &&
      this.core.homes.homeKey(root.rtype, root.id) === leg.peer
    )
      this.unplaceUnit(interest);
    this.unitAnswered(interest);
  }

  unitAnswered(interest: Interest, failed?: Error): void {
    if (interest.request.unit)
      this.core.units.answered(
        interest,
        (id) => this.core.index.has(id),
        failed
      );
  }

  /** A source answered which unit it is that `leg` asked for. False: nothing
   *  more to do with the answer. */
  settleUnit(leg: OutSub, msg: SubOkMsg): boolean {
    const { interest } = leg;
    const root = msg.unit;
    if (
      !root ||
      typeof root.id !== 'string' ||
      !this.core.collections.has(root.rtype)
    )
      return false;
    if (msg.same !== undefined) {
      const other = this.core.subs.outSubs.get(msg.same);
      if (other?.status !== 'active' || other.sub.root?.id !== root.id) {
        // We have ended that one since: ask for it whole.
        this.core.subs.dropLeg(leg, true);
        this.core.subs.reconcileInterest(interest);
        return false;
      }
    }
    interest.above = (Array.isArray(msg.above) ? msg.above : []).filter(
      (r) => typeof r?.id === 'string' && this.core.collections.has(r.rtype)
    );
    if (interest.sub.root?.id !== root.id) {
      interest.sub = this.unitScope(root, interest.request.channels);
      for (const l of interest.legs.values()) l.sub = interest.sub;
    }
    this.mapAbove();
    if (leg.missed && msg.same === leg.subId) {
      this.askMissed();
      if (!this.core.subs.outSubs.has(leg.subId)) return false;
    }
    leg.missed = false;
    if (!interest.auto) return true;
    // It is the unit that is held from here on, wherever `ref` goes.
    interest.request = { unit: interest.sub.root! };
    for (const other of this.core.subs.interests.values())
      if (other !== interest && other.auto && other.sub.root?.id === root.id) {
        // (The one that is served stays.)
        if (msg.same === undefined) this.core.units.merge(other, interest);
        else {
          this.core.units.merge(interest, other);
          this.unitAnswered(other);
          return false;
        }
      }
    return true;
  }

  /** Document `id` is placed elsewhere, comes or goes: who waits for it is
   *  answered, and the app's subscriptions to a unit follow their document,
   *  once the set it is in is through. */
  unitsShift(id: string): void {
    this.core.units.moved(id);
    const awaited = this.unitsAwaited.has(id);
    if (this.unitsDue || (!awaited && !this.unitsFollowed().length)) return;
    this.unitsDue = true;
    queueMicrotask(() => {
      this.unitsDue = false;
      if (this.core.closed) return;
      if (this.unitsAwaited.size) this.core.serving.admitPending();
      for (const i of [...this.unitsFollowed()]) {
        const { id: ref } = i.request.unit!;
        const rtype = this.core.index.rtypeOf(ref);
        if (
          rtype !== undefined
            ? this.core.selects(i.sub, rtype, ref)
            : this.core.homes.tombChains.has(ref)
        )
          continue;
        for (const leg of [...i.legs.values()])
          this.core.subs.dropLeg(leg, true);
        this.unplaceUnit(i);
        this.core.subs.reconcileInterest(i);
      }
    });
  }

  /** The app's subscriptions to units that are served, by a document in the
   *  unit other than its root. */
  private unitsFollowed(): Interest[] {
    return [...this.core.subs.interests.values()].filter(
      (i) =>
        !i.auto &&
        i.request.unit !== undefined &&
        i.sub.root !== undefined &&
        i.sub.root.id !== i.ref
    );
  }
}
