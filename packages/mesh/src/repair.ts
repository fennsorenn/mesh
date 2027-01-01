/**
 * Repair by comparison: two linked peers compare hashes of what they hold, and
 * what differs is sent again.
 *
 * A message can be lost with a link, or cross the refusal of the write it was
 * about; what it left behind would stay different until the next write. The
 * source of a subscription compares with its subscriber
 *  - when the subscriber comes back over a new link, instead of sending it
 *    everything again (`SubscribeMsg.have`),
 *  - when documents it serves changed and then were quiet for a while,
 *  - when the subscriber asks for it, after changes of its own, and
 *  - once it has caught up with the home itself (`caughtUp`).
 *
 * source: `sum`, one hash over what the subscriber may see there and what the
 * source answers for completely. Is the subscriber's the same, that is all.
 * Else it sends the hash of every document (`sums`), and gets those that
 * differ as a snapshot of only these (`SubOkMsg.compared`).
 *
 * Documents that changed a moment ago are left out: what is on its way would
 * look like a difference. So a value that streams doesn't keep the documents
 * around it from being compared.
 */
import { addHash } from './replica.js';
import type { SnapshotScope, SumAskMsg, SumMsg, SumsMsg } from './wire.js';

/** One document that a comparison found to differ. */
export interface Repaired {
  /** Who we compared with. */
  peer: string;
  /** Did it send us its state (the subscriber's side), or we ours? */
  took: boolean;
  id: string;
  /** What differed. `took` only: `missing` (we didn't hold it), `extra` (the
   *  source doesn't have it), `document`, `place`, `base`, `layer <channel>`. */
  what: string[];
  /** Found when a link came back: it may only have been missed meanwhile. */
  back?: true;
  /** Sent again and again, and still not the same: tried ever more rarely. */
  stuck?: true;
}

/** What comparisons with other peers found since this one started. */
export interface ComparisonStats {
  /** Hashes compared as a subscriber, and how many weren't the same. */
  compared: number;
  unequal: number;
  /** Documents sent again to a subscriber, and taken again from a source. */
  sent: number;
  taken: number;
  /** Documents that stayed different however often they were sent
   *  (`Repaired.stuck`). */
  stuck: number;
  /** Is a comparison due, by what changed or was found? */
  readonly due: boolean;
  /** The last of them, newest last. */
  last: Repaired[];
}

const KEPT = 200;
/** So often one state of a document is sent again to who still hasn't it,
 *  before it waits longer each time: something may be in the way there (a
 *  removal of its parent, not answered yet). */
const TRIES = 3;
/** After so many it counts as stuck. */
const STUCK = 7;
const LONGEST_WAIT_MS = 5 * 60_000;

/** A state of a document that was sent again. */
interface Try {
  hash: number;
  n: number;
  /** Not to be compared before. */
  until: number;
}

/** A document as one side of a comparison has it. */
export interface Summed {
  id: string;
  hash: number;
}

/** What it needs of the peer. `sub` is a subscription's id. */
export interface RepairHost {
  /** Every subscription somebody has here: `[peer, sub]`. */
  served(): Iterable<[string, string]>;
  /** Every active one of ours: `[peer, sub]`. */
  taken(): Iterable<[string, string]>;
  /** Does it cover the document (or did, if that is gone)? */
  covers(
    peer: string,
    sub: string,
    ours: boolean,
    rtype: string,
    id: string
  ): boolean;
  /** What `peer` gets by it of what we answer for completely; undefined when
   *  it has ended. */
  given(
    peer: string,
    sub: string
  ): { complete: SnapshotScope[]; docs: Summed[] } | undefined;
  /** What we hold by it inside `complete`. A document with an unanswered write
   *  has no hash (NaN). */
  held(
    peer: string,
    sub: string,
    complete: SnapshotScope[]
  ): Summed[] | undefined;
  /** Send `peer` these documents, and say which of those it has are not here. */
  send(
    peer: string,
    sub: string,
    ids: ReadonlySet<string>,
    gone: string[]
  ): void;
  /** Compared: what we have is what `peer` has. */
  equal(peer: string, sub: string, complete: SnapshotScope[]): void;
  /** The subscription is about to get part of a snapshot. */
  awaitPart(sub: string): void;
  isActive(sub: string): boolean;
  transmit(peer: string, msg: SumMsg | SumsMsg | SumAskMsg): void;
}

export class Repair {
  readonly stats: ComparisonStats;
  /** id → type, and when it last changed. */
  private readonly recent = new Map<string, { rtype: string; at: number }>();
  /** Subscriptions (theirs) → id → what we sent again. */
  private readonly tries = new Map<string, Map<string, Try>>();
  /** Subscriptions (theirs) that came back over a new link: all is compared,
   *  since nothing sent before is on its way any more. */
  private readonly back = new Set<string>();
  /** Subscriptions (theirs) that are to be compared again, and when. */
  private readonly offers = new Map<string, number>();
  /** Our subscriptions whose source we are to ask, and when. */
  private readonly asks = new Map<string, { peer: string; at: number }>();
  /** All served ones are to be compared, from then on. */
  private allAt: number | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private closed = false;

  constructor(
    private readonly host: RepairHost,
    /** How long a document has to be left alone before it is compared (ms);
     *  0: nothing is compared while a link stays up. */
    private readonly quietMs: number
  ) {
    const due = (): boolean => this.isDue();
    this.stats = {
      compared: 0,
      unequal: 0,
      sent: 0,
      taken: 0,
      stuck: 0,
      last: [],
      get due() {
        return due();
      },
    };
  }

  close(): void {
    this.closed = true;
    clearTimeout(this.timer);
  }

  /** A document changed here, in whatever way. */
  touched(rtype: string, id: string): void {
    if (this.closed || !this.quietMs) return;
    this.recent.delete(id); // to the end: the oldest come first
    this.recent.set(id, { rtype, at: Date.now() });
    this.wake();
  }

  /** We have all of a home's documents again: those we pass them on to may
   *  have asked before. */
  caughtUp(): void {
    if (!this.quietMs) return;
    this.allAt = Date.now() + this.quietMs;
    this.wake();
  }

  /** The subscription is over. */
  ended(sub: string): void {
    this.tries.delete(sub);
    this.back.delete(sub);
    this.offers.delete(sub);
    this.asks.delete(sub);
  }

  private isDue(): boolean {
    return (
      this.recent.size > 0 ||
      this.asks.size > 0 ||
      this.offers.size > 0 ||
      this.allAt !== undefined
    );
  }

  private wake(): void {
    if (this.timer || this.closed || !this.quietMs) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.onQuiet();
    }, this.quietMs);
    (this.timer as { unref?: () => void }).unref?.();
  }

  private onQuiet(): void {
    const now = Date.now();
    const quiet: [id: string, rtype: string][] = [];
    for (const [id, r] of this.recent) {
      if (now - r.at < this.quietMs) break;
      quiet.push([id, r.rtype]);
      this.recent.delete(id);
    }
    const all = this.allAt !== undefined && now >= this.allAt;
    if (all) this.allAt = undefined;
    const covers = (peer: string, sub: string, ours: boolean): boolean =>
      quiet.some(([id, rtype]) => this.host.covers(peer, sub, ours, rtype, id));
    for (const [peer, sub] of [...this.host.served()])
      if (
        all ||
        now >= (this.offers.get(sub) ?? Infinity) ||
        covers(peer, sub, false)
      )
        this.offer(peer, sub);
    // Our source compares when what it sent us is quiet; we ask only if it
    // doesn't, as when it never heard of our change.
    for (const [peer, sub] of this.host.taken())
      if (!this.asks.has(sub) && covers(peer, sub, true))
        this.asks.set(sub, { peer, at: now + this.quietMs });
    for (const [sub, { peer, at }] of [...this.asks]) {
      if (now < at) continue;
      this.asks.delete(sub);
      if (this.host.isActive(sub))
        this.host.transmit(peer, { t: 'sum_ask', subId: sub });
    }
    if (this.isDue()) this.wake();
  }

  // --- as the source --------------------------------------------------------------------

  /** It subscribed again, over a new link. */
  offerBack(peer: string, sub: string): void {
    this.back.add(sub);
    this.offer(peer, sub);
  }

  /** Send our hash, without the documents `skip`. */
  offer(peer: string, sub: string, without?: readonly string[]): void {
    const skip = listed(without);
    const given = this.host.given(peer, sub);
    if (!given) return;
    const now = Date.now();
    const except = new Set<string>();
    if (!this.back.has(sub)) {
      for (const id of skip) except.add(id);
      // (Only those it gets: of others it isn't to hear.)
      for (const { id } of given.docs) if (this.recent.has(id)) except.add(id);
    }
    // (What is left out for longer has its time in `offers`.)
    const at = this.offers.get(sub);
    if (at !== undefined && now >= at) this.offers.delete(sub);
    if (skip.length && this.quietMs) {
      this.offers.set(sub, Math.min(at ?? Infinity, now + this.quietMs));
      this.wake();
    }
    const tries = this.tries.get(sub);
    for (const { id, hash } of given.docs) {
      const t = tries?.get(id);
      if (t && t.hash === hash && now < t.until) except.add(id);
    }
    this.host.transmit(peer, {
      t: 'sum',
      subId: sub,
      hash: sum(given.docs, except),
      complete: given.complete,
      ...(except.size ? { except: [...except] } : {}),
    });
  }

  /** The subscriber says what it has, since our hash isn't its. */
  onSums(peer: string, msg: SumsMsg): void {
    const sub = msg.subId;
    const given = this.host.given(peer, sub);
    if (!given || typeof msg.docs !== 'object' || !msg.docs) return;
    const theirs = new Map(Object.entries(msg.docs));
    const back = this.back.delete(sub);
    const except = new Set(
      back ? [] : [...listed(msg.except), ...this.recent.keys()]
    );
    let tries = this.tries.get(sub);
    if (!tries) this.tries.set(sub, (tries = new Map()));
    const send = new Set<string>();
    for (const { id, hash } of given.docs) {
      const has = theirs.get(id);
      theirs.delete(id);
      // One with an unanswered write there is sent whatever we have.
      if (has === '') send.add(id);
      else if (except.has(id)) continue;
      else if (has === hash.toString(36)) tries.delete(id);
      else if (this.again(peer, tries, id, hash, back)) send.add(id);
    }
    const gone: string[] = [];
    for (const [id, has] of theirs)
      if (
        has === '' ||
        (!except.has(id) && this.again(peer, tries, id, -1, back))
      )
        gone.push(id);
    this.lookAgain(sub, tries);
    this.host.send(peer, sub, send, gone);
  }

  /** Did it help? The next comparison says so. */
  private lookAgain(sub: string, tries: Map<string, Try>): void {
    if (!tries.size) return void this.tries.delete(sub);
    if (!this.quietMs) return;
    const now = Date.now();
    let at = Infinity;
    // One that went away on both sides since is of no interest.
    for (const [id, t] of tries)
      if (t.hash === -1 && now > t.until + LONGEST_WAIT_MS) tries.delete(id);
      else at = Math.min(at, t.until);
    this.offers.set(sub, Math.max(at, now + this.quietMs));
    this.wake();
  }

  /** Is `id` to be sent again (`hash` -1: that it is gone)? */
  private again(
    peer: string,
    tries: Map<string, Try>,
    id: string,
    hash: number,
    back: boolean
  ): boolean {
    const now = Date.now();
    const t = tries.get(id);
    const same = t?.hash === hash ? t : undefined;
    if (same && now < same.until) return false;
    const n = (same?.n ?? 0) + 1;
    const wait =
      n < TRIES ? 0 : Math.min(this.quietMs * 2 ** (n - 2), LONGEST_WAIT_MS);
    tries.set(id, { hash, n, until: now + wait });
    this.stats.sent++;
    if (n === STUCK) this.stats.stuck++;
    this.note({
      peer,
      took: false,
      id,
      what: [hash < 0 ? 'extra' : 'differs'],
      ...(back ? { back: true as const } : {}),
      ...(n >= STUCK ? { stuck: true as const } : {}),
    });
    return true;
  }

  // --- as the subscriber ----------------------------------------------------------------

  /** The source's hash came. */
  onSum(peer: string, msg: SumMsg): void {
    const sub = msg.subId;
    const held = this.host.held(peer, sub, msg.complete);
    if (!held) return;
    this.asks.delete(sub);
    const except = new Set(listed(msg.except));
    const docs = held.filter((d) => !except.has(d.id));
    // A write of ours is on its way, or its answer: the source leaves those
    // out, and compares again a while later.
    const open = this.host.isActive(sub)
      ? held.filter((d) => Number.isNaN(d.hash) || this.wroteNow(d.id))
      : [];
    if (open.some((d) => !except.has(d.id)))
      return this.host.transmit(peer, {
        t: 'sum_ask',
        subId: sub,
        // (With what it left out, or we'd go on asking in turns.)
        except: [...new Set([...except, ...open.map((d) => d.id)])],
      });
    this.stats.compared++;
    if (sum(docs) === msg.hash) return this.host.equal(peer, sub, msg.complete);
    this.stats.unequal++;
    this.host.awaitPart(sub);
    this.host.transmit(peer, {
      t: 'sums',
      subId: sub,
      docs: Object.fromEntries(
        docs.map((d) => [d.id, Number.isNaN(d.hash) ? '' : d.hash.toString(36)])
      ),
      ...(except.size ? { except: [...except] } : {}),
    });
  }

  private wroteNow(id: string): boolean {
    const r = this.recent.get(id);
    return !!r && Date.now() - r.at < this.quietMs / 2;
  }

  /** We took the source's state of a document. */
  took(peer: string, id: string, what: string[], back = false): void {
    // (It had a write of ours that was waited on.)
    if (!what.length) return;
    this.stats.taken++;
    this.note({
      peer,
      took: true,
      id,
      what,
      ...(back ? { back: true as const } : {}),
    });
  }

  private note(r: Repaired): void {
    const { last } = this.stats;
    last.push(r);
    if (last.length > KEPT) last.shift();
    console.debug(
      `[mesh] repair: ${r.took ? 'took' : 'sent'} '${r.id}' ` +
        `${r.took ? 'from' : 'to'} ${r.peer} again (${r.what.join(', ')})` +
        (r.back ? ' as its link came back' : '') +
        (r.stuck ? '; it stays different' : '')
    );
  }
}

/** (It comes from another peer.) */
const listed = (ids: unknown): string[] =>
  Array.isArray(ids) ? ids.filter((id) => typeof id === 'string') : [];

function sum(docs: readonly Summed[], except?: ReadonlySet<string>): string {
  let out = 0;
  for (const d of docs) if (!except?.has(d.id)) out = addHash(out, d.hash);
  return out.toString(36);
}
