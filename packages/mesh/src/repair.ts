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
  /** Sent again and again, and still not the same: left alone from now on,
   *  until it changes. */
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
  /** Documents given up on (`Repaired.stuck`). */
  stuck: number;
  /** The last of them, newest last. */
  last: Repaired[];
}

const KEPT = 200;
/** So often one state of a document is sent again to who still hasn't it. */
const TRIES = 3;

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
  readonly stats: ComparisonStats = {
    compared: 0,
    unequal: 0,
    sent: 0,
    taken: 0,
    stuck: 0,
    last: [],
  };
  /** id → type, and when it last changed. */
  private readonly recent = new Map<string, { rtype: string; at: number }>();
  /** Subscriptions (theirs) → id → what we sent again, and how often. */
  private readonly tries = new Map<
    string,
    Map<string, { hash: number; n: number }>
  >();
  /** Subscriptions (theirs) that came back over a new link: all is compared,
   *  since nothing sent before is on its way any more. */
  private readonly back = new Set<string>();
  /** Our subscriptions whose source we are to ask, and from when on. */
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
  ) {}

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
    this.asks.delete(sub);
  }

  private wake(): void {
    if (this.timer || this.closed) return;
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
    for (const [peer, sub] of this.host.served())
      if (all || covers(peer, sub, false)) this.offer(peer, sub);
    // Our source compares when what it sent us is quiet; we ask only if it
    // doesn't, as when it never heard of our change.
    for (const [peer, sub] of this.host.taken())
      if (!this.asks.has(sub) && covers(peer, sub, true))
        this.asks.set(sub, { peer, at: now + this.quietMs });
    for (const [sub, { peer, at }] of this.asks) {
      if (now < at) continue;
      this.asks.delete(sub);
      if (this.host.isActive(sub))
        this.host.transmit(peer, { t: 'sum_ask', subId: sub });
    }
    if (this.recent.size || this.asks.size || this.allAt !== undefined)
      this.wake();
  }

  /** As the source: it subscribed again, over a new link. */
  offerBack(peer: string, sub: string): void {
    this.back.add(sub);
    this.offer(peer, sub);
  }

  /** As the source: send our hash. */
  offer(peer: string, sub: string, skip: readonly string[] = []): void {
    const given = this.host.given(peer, sub);
    if (!given) return;
    const tries = this.tries.get(sub);
    const except = new Set(
      this.back.has(sub) ? [] : [...this.recent.keys(), ...skip]
    );
    for (const { id, hash } of given.docs) {
      const t = tries?.get(id);
      if (t && t.n >= TRIES && t.hash === hash) except.add(id);
    }
    this.host.transmit(peer, {
      t: 'sum',
      subId: sub,
      hash: sum(given.docs, except),
      complete: given.complete,
      ...(except.size ? { except: [...except] } : {}),
    });
  }

  /** As the subscriber: the source's hash came. */
  onSum(peer: string, msg: SumMsg): void {
    const sub = msg.subId;
    this.asks.delete(sub);
    const held = this.host.held(peer, sub, msg.complete);
    if (!held) return;
    const except = new Set(msg.except);
    const active = this.host.isActive(sub);
    const docs = held.filter((d) => !except.has(d.id));
    // A write of ours is on its way, or its answer: those later.
    const open = active
      ? docs.filter((d) => Number.isNaN(d.hash) || this.wroteNow(d.id))
      : [];
    if (open.length) {
      this.asks.set(sub, { peer, at: Date.now() + (this.quietMs || 2000) });
      this.wake();
      return this.host.transmit(peer, {
        t: 'sum_ask',
        subId: sub,
        except: open.map((d) => d.id),
      });
    }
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
      ...(except.size ? { except: msg.except } : {}),
    });
  }

  private wroteNow(id: string): boolean {
    const r = this.recent.get(id);
    return !!r && Date.now() - r.at < this.quietMs / 2;
  }

  /** As the source: what the subscriber has, since our hash isn't its. */
  onSums(peer: string, msg: SumsMsg): void {
    const sub = msg.subId;
    const given = this.host.given(peer, sub);
    if (!given || typeof msg.docs !== 'object' || !msg.docs) return;
    const theirs = new Map(Object.entries(msg.docs));
    const back = this.back.delete(sub);
    const except = new Set(
      back ? [] : [...(msg.except ?? []), ...this.recent.keys()]
    );
    let tries = this.tries.get(sub);
    if (!tries) this.tries.set(sub, (tries = new Map()));
    const send = new Set<string>();
    for (const { id, hash } of given.docs) {
      const has = theirs.get(id);
      theirs.delete(id);
      // A document with an unanswered write is sent whatever we have.
      if (except.has(id) && has !== '') continue;
      if (has === hash.toString(36)) {
        tries.delete(id);
        continue;
      }
      if (has === '' || this.again(peer, tries, id, hash, back)) send.add(id);
    }
    const gone = [...theirs]
      .filter(
        ([id, has]) =>
          has === '' ||
          (!except.has(id) && this.again(peer, tries, id, -1, back))
      )
      .map(([id]) => id);
    if (!tries.size) this.tries.delete(sub);
    this.host.send(peer, sub, send, gone);
  }

  /** Is `id` to be sent again? */
  private again(
    peer: string,
    tries: Map<string, { hash: number; n: number }>,
    id: string,
    hash: number,
    back: boolean
  ): boolean {
    const t = tries.get(id);
    const n = t?.hash === hash ? t.n + 1 : 1;
    if (n > TRIES) return false;
    tries.set(id, { hash, n });
    this.stats.sent++;
    const stuck = n === TRIES;
    if (stuck) this.stats.stuck++;
    this.note({
      peer,
      took: false,
      id,
      what: [hash < 0 ? 'extra' : 'differs'],
      ...(back ? { back: true as const } : {}),
      ...(stuck ? { stuck: true as const } : {}),
    });
    return true;
  }

  /** As the subscriber: we took the source's state of a document. */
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
        (r.stuck ? '; it stays different, giving up' : '')
    );
  }
}

function sum(docs: readonly Summed[], except?: ReadonlySet<string>): string {
  let out = 0;
  for (const d of docs) if (!except?.has(d.id)) out = addHash(out, d.hash);
  return out.toString(36);
}
