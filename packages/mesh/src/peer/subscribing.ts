import { isClientParticipant, participantServer } from '../sync.js';
import type {
  OpEnvelope,
  SnapshotScope,
  SubOkMsg,
  SubScope,
  SubscriptionRequest,
} from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  Interest,
  MeshSubscription,
  OutSub,
} from './types.js';
import { fieldAt, isPlace, NO_UNIT_YET, parentsFirst, uuid } from './util.js';

/** Subscriptions of this peer: their sources, and the snapshots that come. */
export class Subscribing {
  constructor(private readonly core: Core) {}

  /** Subscription legs we sent, by subId. */
  readonly outSubs = new Map<string, OutSub>();
  readonly interests = new Map<string, Interest>();
  /** Legs not active yet (pending or waiting): what `noteTouched` marks. */
  readonly unsettledLegs = new Set<OutSub>();

  /** Declare interest in what `sub` selects. The mesh serves it from every
   *  peer that granted us read on it — over the most direct link there is —
   *  and keeps doing so as grants and links change. Resolves once the first
   *  source has sent its snapshot; a subscription no grant covers yet waits.
   *
   *  `opts.signal` ends the interest when aborted, at once, also while it
   *  still waits for its first source (the handle only exists after that):
   *  a snapshot that arrives later is not applied. The promise then resolves
   *  with the ended handle.
   *
   *  `{ unit: ref }` selects the unit document `ref` is in instead of types
   *  (units.ts), and follows `ref` when it moves to another.
   *
   *  Throws for a type nobody declared: it would wait forever; and for a
   *  unit of a type that is never in one. */
  subscribe(
    sub: SubscriptionRequest,
    opts?: { signal?: AbortSignal }
  ): Promise<MeshSubscription> {
    const why = this.undeclaredIn(sub);
    if (why) throw new Error(`subscribe: ${why}`);
    return new Promise<MeshSubscription>((resolve) => {
      const interest = this.newInterest(sub, resolve);
      const signal = opts?.signal;
      if (signal) {
        const end = () => {
          interest.handle.unsubscribe();
          interest.resolve = undefined;
          resolve(interest.handle);
        };
        if (signal.aborted) return end();
        signal.addEventListener('abort', end, { once: true });
      }
      this.interests.set(interest.id, interest);
      this.reconcileInterest(interest);
    });
  }

  /** Why `sub` can't be: it names a type nobody declared. */
  undeclaredIn(sub: SubscriptionRequest): string | undefined {
    const named = sub.unit
      ? [sub.unit.rtype, ...(sub.as ?? [])]
      : [...sub.types, ...(sub.root ? [sub.root.rtype] : [])];
    const bad = named.find((t) => !this.core.collections.has(t));
    if (bad !== undefined) return `unknown-type: '${bad}'`;
    if (sub.unit && !named.some((t) => this.core.lazyState.onDemand(t)))
      return `no-unit: '${sub.unit.rtype}' is neither lazy nor below a lazy type`;
    return undefined;
  }

  /** An interest and its handle. Unsubscribing ends its legs and forgets
   *  what it held that nothing else covers (see forgetUncovered). */
  newInterest(
    request: SubscriptionRequest,
    resolve?: (s: MeshSubscription) => void,
    tabHome?: string
  ): Interest {
    const id = uuid();
    const interest: Interest = {
      id,
      request,
      sub: request.unit ? NO_UNIT_YET : request,
      ref: request.unit?.id ?? '',
      auto: false,
      answered: () => this.isAnswered(interest),
      end: () => interest.handle.unsubscribe(),
      legs: new Map(),
      resolve,
      tabHome,
      handle: {
        sub: request,
        sources: () =>
          [...interest.legs.values()]
            .filter((l) => l.status === 'active')
            .map((l) => l.peer),
        unsubscribe: () => {
          if (this.interests.get(id) !== interest) return;
          this.interests.delete(id);
          for (const leg of [...interest.legs.values()])
            this.dropLeg(leg, true);
          this.core.units.ended(interest);
          if (interest.above) this.core.unitLegs.mapAbove();
          this.forgetUncovered(interest.sub);
        },
      },
    };
    return interest;
  }

  /** An interest ended: forget what it selected that this peer holds for no
   *  other reason — not its home, not a pending write of its own, and not
   *  selected by another interest that a received read grant covers. */
  forgetUncovered(sub: SubScope): void {
    const covered = this.coveredNow();
    const out: { rtype: string; id: string }[] = [];
    this.core.eachHeld(sub, (col, id) => {
      if (this.core.caches.isKept(col, id) || covered(col.rtype, id)) return;
      out.push({ rtype: col.rtype, id });
    });
    if (out.length) this.core.caches.forgetDocs(out);
  }

  /** Is a document selected by one of this peer's interests that a received
   *  read grant covers? */
  coveredNow(): (rtype: string, id: string) => boolean {
    const grants = this.core.access
      .receivedGrants()
      .filter((g) => g.rights.read);
    const interests = [
      ...this.interests.values(),
      ...this.core.granting.tabHomes.values(),
    ];
    return (rtype, id) => {
      const by = interests.filter((i) =>
        this.core.selects(i.sub, rtype, id, true)
      );
      if (!by.length) return false;
      if (grants.some((g) => this.core.access.covers(g, rtype, id)))
        return true;
      // A unit below something we don't hold: moved there a moment ago, and
      // its source hasn't said where that is (SubOkMsg.above).
      return (
        by.some((i) => i.sub.bounded) &&
        this.core.homes.homeKey(rtype, id) === undefined &&
        grants.some((g) => g.types.includes(rtype))
      );
    };
  }

  /** Bring an interest's legs in line with its current sources. */
  reconcileInterest(interest: Interest): void {
    const want = this.sourcesFor(
      interest.sub === NO_UNIT_YET ? null : interest.sub,
      interest.tabHome
    );
    for (const leg of [...interest.legs.values()])
      if (!want.has(leg.peer)) this.dropLeg(leg, true);
    for (const peer of want) {
      if (interest.legs.has(peer)) continue;
      const leg: OutSub = {
        subId: uuid(),
        peer,
        sub: interest.sub,
        interest,
        status: 'pending',
        touched: new Set(),
        since: this.core.now(),
      };
      this.unsettledLegs.add(leg);
      leg.timer = setTimeout(
        () => this.dropLeg(leg, true),
        this.core.cfg.subscribeTimeoutMs ?? 10_000
      );
      interest.legs.set(peer, leg);
      this.outSubs.set(leg.subId, leg);
      this.core.routing.transmit(peer, {
        t: 'sub',
        subId: leg.subId,
        sub: interest.request,
        ...(this.core.serving.holdsSome(leg) ? { have: true as const } : {}),
      });
    }
  }

  reconcileInterests(): void {
    for (const interest of this.interests.values())
      this.reconcileInterest(interest);
    for (const interest of this.core.granting.tabHomes.values())
      this.reconcileInterest(interest);
  }

  dropLeg(leg: OutSub, tellSource: boolean): void {
    clearTimeout(leg.timer);
    this.unsettledLegs.delete(leg);
    this.outSubs.delete(leg.subId);
    this.core.repair.ended(leg.subId);
    leg.interest.legs.delete(leg.peer);
    if (!tellSource) return;
    this.core.routing.transmit(leg.peer, { t: 'unsub', subId: leg.subId });
    const link = this.core.timing.clocks.get(leg.peer);
    if (link) link.ended.set(this.core.timing.ping(leg.peer, link), leg.sub);
  }

  /** What `peer` sent before it knew that subscription `sub` ended has all
   *  come: forget that, too. What it sits below is gone already. */
  forgetLate(sub: SubScope): void {
    this.forgetUncovered(sub);
    const covered = this.coveredNow();
    const out = this.core.comparing
      .loose(sub)
      .filter(
        ({ col, id }) =>
          !this.core.caches.isKept(col, id) && !covered(col.rtype, id)
      )
      .map(({ col, id }) => ({ rtype: col.rtype, id }));
    if (out.length) this.core.caches.forgetDocs(out);
  }

  /** The linked peers that can serve `sub`: those that granted us read on any
   *  of it, and their own participants (who serve on their server's behalf
   *  over a direct link). Another tab of our own server only while its
   *  direct link beats the relay through that server (siblings.ts), and then
   *  only for its messages and lossy values. A grant one of our own participants
   *  issued us (on its home) serves only the interest in that home
   *  (`tabHome`). `sub` null: a unit nobody has placed yet, which anybody may
   *  have that granted us any of what can be in one. */
  private sourcesFor(sub: SubScope | null, tabHome?: string): Set<string> {
    const out = new Set<string>();
    const ownServer = participantServer(this.core.id);
    // A root we don't hold yet can't be placed here: see subCovered.
    for (const g of this.core.access.receivedGrants()) {
      if (this.core.homes.isOwnParticipant(g.issuer) && g.issuer !== tabHome)
        continue;
      if (tabHome !== undefined && g.issuer !== tabHome) continue;
      if (
        sub
          ? !this.core.serving.subCovered([g], sub)
          : !g.rights.read ||
            !g.types.some((t) => this.core.lazyState.onDemand(t))
      )
        continue;
      for (const peer of this.core.links.keys()) {
        if (peer === this.core.id) continue;
        // Not before the link's first clock sample (see ClockState.ready).
        if (!this.core.timing.clocks.get(peer)?.ready) continue;
        if (this.core.routes.isSibling(peer) && !this.core.routes.prefers(peer))
          continue;
        if (peer === g.issuer) out.add(peer);
        else if (
          participantServer(peer) === g.issuer &&
          (participantServer(peer) !== ownServer ||
            this.core.routes.prefers(peer))
        )
          out.add(peer);
      }
    }
    return out;
  }

  /** Has a source that may have the unit said whether it does? A participant
   *  speaks for its own home only: that it hasn't got it says nothing. */
  private isAnswered(interest: Interest): boolean {
    const legs = [...interest.legs.values()].filter(
      (l) => !this.core.routes.isSibling(l.peer)
    );
    if (legs.some((l) => l.status === 'active')) return true;
    const servers = legs.filter((l) => !isClientParticipant(l.peer));
    return (
      servers.length > 0 &&
      servers.every((l) => l.status === 'waiting' && !l.loading)
    );
  }

  handleSubOk(senderId: string, msg: SubOkMsg): void {
    const entry = this.outSubs.get(msg.subId);
    // An active leg gets a snapshot again when our grants there changed (see
    // revalidateInSubs): it reconciles the same way as the first one.
    if (!entry || entry.peer !== senderId) return;
    clearTimeout(entry.timer);
    const wasActive = entry.status === 'active';
    entry.status = 'active';
    this.unsettledLegs.delete(entry);
    if (senderId !== this.core.upstream) this.core.linking.announceLinks();
    // A sibling serves the subscription's messages and lossy values only: its
    // snapshot carries nothing, and the server's answers the subscribe().
    if (this.core.routes.isSibling(senderId)) return;
    this.core.clock.observe(msg.watermark);
    const left = entry.interest.sub;
    const part = msg.compared;
    if (
      !part &&
      entry.interest.request.unit &&
      !this.core.unitLegs.settleUnit(entry, msg)
    )
      return;

    // Where the snapshot is complete, and what it does not decide there.
    const scopes = this.acceptedScopes(senderId, msg);
    const touched = entry.touched;
    entry.touched = new Set();
    const pending = this.core.caches.pendingKeys();
    const movedIn = scopes.length
      ? this.core.caches.movedInto(entry.sub, scopes)
      : [];
    const inside = (col: AnyCollection, id: string): boolean =>
      scopes.length > 0 &&
      this.core.inScopes(col.rtype, id, scopes) &&
      !movedIn.some(
        (m) => id === m || this.core.places.tree.isDescendant(id, m)
      );
    const kept = (col: AnyCollection, id: string): boolean =>
      this.core.caches.isKept(col, id, pending) ||
      touched.has(`${col.rtype}\0${id}`) ||
      // (A comparison sends it again once, and then takes the answer.)
      (!part && this.core.endings.outlives(col, id, senderId));
    /** Do its layers there stand in place of ours? */
    const wholly = (col: AnyCollection, id: string): boolean =>
      inside(col, id) && !(part && touched.has(`${col.rtype}\0${id}`));

    // 1. Our tombstones inside a complete scope: the snapshot answers for
    //    those documents, so their delete records go (a cache keeps none
    //    lasting). What the snapshot carries applies below as if new.
    if (scopes.length) {
      const resets = new Map<string, { rtype: string; id: string }>();
      this.core.eachHeld(entry.sub, (col, id, tombstoned) => {
        if (tombstoned && inside(col, id) && !kept(col, id))
          resets.set(id, { rtype: col.rtype, id });
      });
      // And of those it carries that were somewhere else when they went here.
      const whole = scopes.some(
        (s) => s.root && s.root.id === entry.sub.root?.id
      );
      for (const { rtype, id } of msg.docs) {
        const col = this.core.collections.get(rtype);
        if (
          col?.replica.isTombstoned(id) &&
          (whole || inside(col, id)) &&
          !kept(col, id)
        )
          resets.set(id, { rtype, id });
      }
      if (resets.size)
        this.core.caches.forgetDocs([...resets.values()], {
          except: senderId,
          origin: senderId,
        });
    }

    // 2. The documents. Snapshot state is new state for OUR subscribers too —
    //    relay each applied change onward exactly like a live op (a tab
    //    subscribed before its server reconciled would otherwise never see
    //    the snapshot's docs).
    for (const d of parentsFirst(msg.docs)) {
      const col = this.core.collections.get(d.rtype);
      if (part && col)
        this.core.repair.took(
          senderId,
          d.id,
          this.core.comparing.whatDiffers(entry.sub, col, d),
          !wasActive
        );
      if (!col)
        console.error(
          `[mesh] skipped ${d.rtype} '${d.id}' from ${senderId}: unknown-type: '${d.rtype}'`
        );
      if (!col?.order.has(d.ch) || this.core.channels.get(d.ch)!.local)
        continue;
      if (
        this.core.access.ownsAgainst(senderId, d) ||
        this.core.access.ownsAgainst(senderId, d.at?.parent)
      )
        continue;
      if (isPlace(d.at))
        this.core.places.yieldId(senderId, d.rtype, d.id, d.at.parent);
      if (
        !this.core.access.maySay(senderId, { ...d, origin: '' }, d.at?.parent)
      )
        continue;
      const why = isPlace(d.at)
        ? this.core.places.placeRefusal(col, d.id, d.at)
        : 'no-place';
      if (why !== undefined) {
        console.error(
          `[mesh] skipped ${d.rtype} '${d.id}' from ${senderId}: ${why}`
        );
        continue;
      }
      const at = d.at!;
      let data = col.cfg.clockFields
        ? this.core.timing.localizeClocks(col, undefined, d.doc, senderId)
        : d.doc;
      // A snapshot is its source's state, not a write this peer decides
      // (inferred: `decides` is false for snapshot documents).
      const after: (() => void)[] = [];
      if (this.core.channels.get(d.ch)!.validated)
        try {
          data = col.validateDoc(data, senderId, col.replica.raw(d.id), {
            channel: d.ch,
            parent: at.parent,
            decides: false,
            store: this.core.replicaView,
            afterCommit: (fn) => after.push(fn),
          });
        } catch {
          continue; // snapshot doc fails validation — skip it
        }
      const decider = this.core.homes.deciderFor(col, d.id);
      let anyApplied = false;
      const v = d.v ?? { t: 0, c: 0, n: senderId };
      // Our unanswered writes go back on top. The answer to one may have been
      // lost with the last link: timed out, it goes back to what is here now.
      // And a comparison found ours to be another state than there.
      if (
        this.core.caches.isWaitedOn(col, d.id) ||
        (part &&
          col.replica.has(d.id) &&
          (inside(col, d.id) || this.core.comparing.isLoose(d.rtype, d.id)) &&
          !kept(col, d.id) &&
          !this.core.endings.sendOnce(col, d.id, senderId, d))
      ) {
        const had = this.core.routing.holders(col, d.id);
        this.core.acks.takeState(senderId, col, d.id, {
          doc: data as Record<string, unknown>,
          root: v,
          paths: new Map(Object.entries(d.paths ?? {})),
          place: at,
          tomb: undefined,
          ...this.core.layering.baseFrom(col, d.id, senderId, d.ch, d.by),
        });
        this.core.layering.takeLayers(
          senderId,
          col,
          d,
          entry,
          wholly(col, d.id)
        );
        this.core.acks.restate(col, d.id, had, senderId);
        for (const f of after) this.core.sets.runAfter(f);
        continue;
      }
      // Inside a complete scope the snapshot's copy is the state there, even
      // when ours carries a newer stamp (the sender's clock restarted behind
      // the stamps it gave out before).
      // Our subscribers' copies are stamped newer too: they forget theirs
      // first (a drop), and the relayed copy then applies there as well.
      if (
        col.replica.has(d.id) &&
        inside(col, d.id) &&
        !kept(col, d.id) &&
        this.core.caches.heldIsNewer(col, d)
      ) {
        this.core.caches.announceDrops([{ col, id: d.id }], senderId);
        col.replica.forgetStamps(d.id);
      }
      // Saved here, but not there: the save didn't stand.
      const held = col.replica.baseOf(d.id);
      if (
        held !== undefined &&
        col.order.above(d.ch, held) &&
        inside(col, d.id) &&
        !kept(col, d.id)
      ) {
        this.core.caches.announceDrops([{ col, id: d.id }], senderId);
        col.forgetLocal(d.id, { origin: senderId, channel: held });
      }
      const fresh = !col.replica.has(d.id);
      const meta = {
        origin: senderId,
        channel: d.ch,
        via: senderId,
        by: d.by,
      };
      const applied = (
        change: ReturnType<AnyCollection['applyOp']>,
        env: OpEnvelope,
        pre?: string[]
      ): void => {
        if (!change) return;
        anyApplied = true;
        try {
          col.runTaps(change);
        } catch (e) {
          console.error(
            `[mesh] snapshot tap failed for ${d.rtype}:${d.id}:`,
            e
          );
        }
        if (fresh) this.core.layering.firm.add(env);
        this.core.routing.relay(col, env, senderId, pre, decider);
      };
      applied(col.applyOp('upsert', d.id, undefined, data, v, meta, at), {
        ...this.core.routing.snapshotEnv(
          col,
          'upsert',
          d.id,
          data,
          v,
          senderId
        ),
        at,
      });
      // It may have moved since its root was written.
      if (at.v) {
        const pre = col.replica.has(d.id)
          ? this.core.routing.holders(col, d.id)
          : [];
        applied(
          col.applyOp('move', d.id, undefined, undefined, at.v, meta, at),
          {
            ...this.core.routing.snapshotEnv(
              col,
              'move',
              d.id,
              undefined,
              at.v,
              senderId
            ),
            at,
          },
          pre
        );
      }
      // Then each field written after the root, under its own stamp — the
      // root stamp alone loses to a copy we already hold, which would drop a
      // field edit made while we were away.
      for (const [path, pv] of Object.entries(d.paths ?? {})) {
        // A stamp with no value: the key was removed.
        const w = fieldAt(data, path);
        applied(col.applyOp('fields', d.id, undefined, w, pv, meta), {
          ...this.core.routing.snapshotEnv(
            col,
            'fields',
            d.id,
            w,
            pv,
            senderId
          ),
        });
      }
      this.core.layering.takeLayers(senderId, col, d, entry, wholly(col, d.id));
      if (anyApplied) for (const f of after) this.core.sets.runAfter(f);
    }

    // 3. Tombstones (only of documents outside the complete scopes).
    for (const t of msg.tombstones) {
      const col = this.core.collections.get(t.rtype);
      if (!col?.stores) continue;
      // Scope-filtered on OUR side: only a tombstone whose target we hold
      // INSIDE this subscription's scope applies. Out-of-scope docs (e.g.
      // another scene that happens to share ids with something the sender
      // deleted — a previously-shared copy) must not be killed by an
      // unrelated subscription's snapshot; ids we don't hold are no-ops we
      // need not record (recording would re-export the foreign tombstone).
      if (
        !col.replica.has(t.id) ||
        !this.core.selects(entry.sub, t.rtype, t.id) ||
        !this.core.access.maySay(senderId, { ...t, origin: '' })
      )
        continue;
      const preRecipients = this.core.routing.recipients(col, t.id);
      const channel = col.baseOf(t.id);
      const decider = this.core.homes.deciderFor(col, t.id);
      const change = col.applyOp('remove', t.id, undefined, undefined, t.v, {
        origin: senderId,
        channel,
      });
      if (change) {
        try {
          col.runTaps(change);
        } catch (e) {
          console.error(
            `[mesh] snapshot tap failed for ${t.rtype}:${t.id}:`,
            e
          );
        }
        this.core.routing.relay(
          col,
          this.core.routing.snapshotEnv(
            col,
            'remove',
            t.id,
            undefined,
            t.v,
            senderId
          ),
          senderId,
          preRecipients,
          decider
        );
      }
    }

    // 4. What we hold inside a complete scope that the snapshot lacks is gone
    //    at the sender: forget it, without a delete record.
    if (scopes.length) {
      const present = new Set(msg.docs.map((d) => `${d.rtype}\0${d.id}`));
      const absent: { rtype: string; id: string }[] = [];
      const waitedOn: { col: AnyCollection; id: string }[] = [];
      const goneThere = part && new Set(part.gone);
      this.core.eachHeld(entry.sub, (col, id, tombstoned) => {
        if (goneThere && !goneThere.has(id)) return;
        if (present.has(`${col.rtype}\0${id}`)) return;
        if (inside(col, id) && this.core.caches.isWaitedOn(col, id))
          waitedOn.push({ col, id });
        if (tombstoned) return;
        if (!inside(col, id) || kept(col, id)) return;
        if (this.core.endings.sendOnce(col, id, senderId)) return;
        absent.push({ rtype: col.rtype, id });
        if (part) this.core.repair.took(senderId, id, ['extra'], !wasActive);
      });
      for (const { col, id } of part
        ? this.core.comparing.loose(entry.sub)
        : [])
        if (
          goneThere!.has(id) &&
          !absent.some((d) => d.id === id) &&
          !this.core.caches.isKept(col, id, pending)
        ) {
          absent.push({ rtype: col.rtype, id });
          this.core.repair.took(senderId, id, ['extra'], !wasActive);
        }
      // What would have stayed goes with what it sits below.
      const gone = new Set(absent.map((d) => d.id));
      for (const { id } of [...absent])
        for (const d of this.core.removals.below(id))
          if (
            !gone.has(d.id) &&
            this.core.endings.outlives(d.col, d.id, senderId)
          ) {
            gone.add(d.id);
            absent.push({ rtype: d.col.rtype, id: d.id });
          }
      if (absent.length)
        this.core.caches.forgetDocs(absent, {
          except: senderId,
          origin: senderId,
        });
      this.core.comparing.forgetLeftBelow(absent, senderId);
      for (const { col, id } of waitedOn) {
        const had = this.core.routing.holders(col, id);
        this.core.acks.takeState(senderId, col, id, {
          doc: undefined,
          root: undefined,
          paths: new Map(),
          place: undefined,
          tomb: undefined,
        });
        this.core.acks.restate(col, id, had, senderId);
      }
    }

    // From now on what it sends comes in order with its snapshots.
    entry.since = Infinity;
    const sent = this.core.endings.unsent.size > 0;
    if (!part || sent) this.core.endings.sendAgain(senderId, !!part);
    this.core.endings.unsent.clear();
    // Were they refused, nothing says so (a lossy channel's aren't answered)
    // but the next comparison, which we'd wait for until the link comes back.
    if (part && sent && this.core.cfg.compareAfterMs === 0)
      this.core.routing.sendTo(senderId, { t: 'sum_ask', subId: msg.subId });
    this.core.endings.startBeat();
    // Those we pass it on to may have compared with what we had before.
    if (!wasActive && !this.core.upstream) this.core.repair.caughtUp();

    const { interest } = entry;
    interest.resolve?.(interest.handle);
    interest.resolve = undefined;
    if (!interest.request.unit) return;
    if (left !== interest.sub) this.forgetUncovered(left);
    this.core.unitLegs.unitAnswered(interest);
    // Who else was asked doesn't have it.
    this.reconcileInterest(interest);
  }

  //
  // A peer holds a document because it is the document's home, or because a
  // subscription covers it (a cache). A snapshot is complete where its
  // sender is the home, or caches the subtree under a subscription that is
  // current (SnapshotScope); there, what the receiver holds and the
  // snapshot lacks is forgotten — no delete record — and so are the
  // receiver's tombstones. Ending a subscription, or losing the grant that
  // covers a document, forgets it too (unless something else covers it),
  // and so does the link to a short-lived home (a tab's) dropping. What a
  // peer forgets it tells its own subscribers (DropMsg).
  //
  // Kept whatever a snapshot or a drop says (isKept): this peer's own home,
  // its pending writes (an ack awaited, here or for a writer we forwarded
  // for). A snapshot also keeps what changed here since its subscription
  // went out (OutSub.touched). Documents a server writes about
  // another home's documents live in its own tree (mesh-home-tree.md,
  // phase 6), so a home's complete snapshot governs everything under that
  // home, whatever their channel.

  /** The parts of the snapshot this peer has it answer for: a home's whole
   *  tree only from that home itself, a cached subtree from whoever caches
   *  it. */
  acceptedScopes(
    senderId: string,
    msg: Pick<SubOkMsg, 'complete'>
  ): SnapshotScope[] {
    if (!Array.isArray(msg.complete)) return [];
    return msg.complete.filter(
      (sc) =>
        !!sc &&
        typeof sc.home === 'string' &&
        (sc.root === null
          ? sc.home === senderId
          : typeof sc.root?.id === 'string')
    );
  }
}
