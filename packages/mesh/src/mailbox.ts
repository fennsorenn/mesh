/**
 * Mailboxes (0.4 decision 23): messages are consumed once instead of changing
 * state. A message has the shape of a document and is declared like one, as a
 * model with `message: true`; it is sent to a mailbox, a document of the
 * built-in type `mailbox` that takes messages of one type and sits somewhere in
 * the tree. Whoever subscribes to the mailbox gets every message.
 *
 * - The mailbox's home hosts its queue. Everyone else talks to the home, by
 *   way of the servers between (`MailMsg`), which only pass on.
 * - Sending needs `create`, subscribing `read` on the message type, by a grant
 *   rooted at or above the mailbox.
 * - The mailbox's channel says how: on a reliable one a message is kept for
 *   `timeoutMs`, also for who subscribes later. Without a timeout it is kept
 *   until every subscriber there is (one at least) has it. On a lossy one it
 *   goes to who is there, and may get lost.
 * - Each subscription has a position: what its callback has finished. It is
 *   kept for `keepMs` once the subscriber's link drops, so a message being
 *   handled as the subscriber goes comes again: at least once.
 * - A request is a message whose sender waits for the first `reply`.
 *
 * `Mailboxes` holds both ends, the queues this peer hosts and what its own code
 * sends and subscribes. Routing, grants and signatures are the peer's
 * (`MailNet`).
 */
import type { ChannelProps, ChannelRef } from './channels.js';
import { channelName, MESSAGE_CHANNELS } from './channels.js';
import type {
  ModelDecl,
  StoreView,
  WriteHandle,
  WriteInfo,
  WriteOutcome,
} from './collection.js';
import { HOME_RTYPE } from './home.js';
import type { ModelClass, ModelFields } from './model.js';
import { participantServer, randomUUID, type HLC, type NodeRef } from './sync.js';
import type { MailBody, MailMsg } from './wire.js';

/** The built-in document type of a mailbox. */
export const MAILBOX_RTYPE = 'mailbox';

export interface MailboxDoc {
  id: string;
  /** The type of its messages. */
  type: string;
  /** The channel whose settings its messages follow: lossy or reliable,
   *  persisted or not. */
  channel: string;
  /** How long a message is kept (ms). Null: until every subscriber has it. */
  timeoutMs: number | null;
  [field: string]: unknown;
}

export interface MailboxOptions {
  id?: string;
  /** Where it sits: under a type the message type names in `parents`.
   *  Default: this peer's home. */
  parent?: NodeRef;
  /** One of the message type's channels. Default: the first. It stays: another
   *  one takes another mailbox. */
  channel?: ChannelRef;
  /** How long messages are kept (ms); Infinity: until every subscriber has
   *  them. Default: 60 s, on a persisted channel Infinity. */
  timeoutMs?: number;
  /** See `WriteOpts.quiet`. */
  quiet?: boolean;
}

/** How a request ended. */
export type RequestOutcome =
  | { status: 'replied'; data: unknown }
  | { status: 'timeout' }
  | { status: 'unreachable' }
  | { status: 'error'; reason: string };

/** A message, as a subscriber's callback gets it. */
export interface Mail<T> {
  id: string;
  /** Who sent it. */
  from: string;
  /** When its mailbox got it, on this peer's clock (ms). */
  at: number;
  data: T;
  /** Answer it. Only on a request; the first answer of all subscribers is the
   *  one the sender gets. Times in it, in fields the message's type names as
   *  clock fields, reach the sender on its own clock. */
  reply?: (data: unknown) => void;
}

export interface MailSubscribeOptions {
  /** Tells this subscription from this peer's others to the same mailbox, and
   *  finds its position again after a restart. Default: a name of its own,
   *  gone with this peer. */
  name?: string;
  /** How long the position is kept once the link to this peer drops (ms,
   *  default 60 s). Infinity: until it unsubscribes; it needs a `name` then.
   *  If the mailbox is on a persisted channel, it survives a restart of the
   *  mailbox's home too. */
  keepMs?: number;
  signal?: AbortSignal;
}

export interface MailSubscription {
  /** `waiting`: there is no such mailbox, or no grant to read it, yet;
   *  `offline`: its home hasn't answered, or can't be reached. */
  readonly state: 'active' | 'waiting' | 'offline';
  /** Ends it, and with it its position. */
  unsubscribe(): void;
}

export interface SendHandle {
  id: string;
  /** `acked` once the mailbox has it; `unguarded` on a lossy one. */
  ack: Promise<WriteOutcome>;
}

/** A message to send; `id`: a new one unless it has its own. */
export type MailData<T> = Omit<T, 'id'> & { id?: string };

export interface Mailbox<T> {
  readonly id: string;
  /** A refusal is told to `MeshPeer.onOutcome`, unless `quiet`. */
  send(data: MailData<T>, opts?: { id?: string; quiet?: boolean }): SendHandle;
  /** Send and wait for the first reply (default 5 s). The message is kept no
   *  longer than that. */
  request(
    data: MailData<T>,
    opts?: { id?: string; timeoutMs?: number }
  ): Promise<RequestOutcome>;
  /** `fn` is called for every message, in order, without waiting for the call
   *  before to finish. What it throws is logged, and answers a request; the
   *  message counts as taken. */
  subscribe(
    fn: (mail: Mail<T>) => unknown,
    opts?: MailSubscribeOptions
  ): MailSubscription;
}

export interface MailboxApi {
  /** Set up a mailbox for messages of `type`: writes its document, a `mailbox`
   *  (`ack`: as for any write). One with this id that is there already stays
   *  where it is and gets this timeout. */
  create<C extends ModelClass>(
    type: C,
    opts?: MailboxOptions
  ): Mailbox<ModelFields<InstanceType<C>>> & WriteHandle;
  create(
    type: string,
    opts?: MailboxOptions
  ): Mailbox<Record<string, unknown>> & WriteHandle;
  /** A mailbox by its id. `home`: whose it is; by default as its document says,
   *  if it is here, else this peer's server (its own home, on a server). */
  open<C extends ModelClass>(
    type: C,
    id: string,
    opts?: { home?: string }
  ): Mailbox<ModelFields<InstanceType<C>>>;
  open(
    type: string,
    id: string,
    opts?: { home?: string }
  ): Mailbox<Record<string, unknown>>;
}

/** A message in a queue. */
export interface StoredMail {
  /** Its place in the queue: later ones have higher numbers. */
  seq: number;
  id: string;
  by: string;
  at: number;
  data: unknown;
  /** A request: until when its sender waits. */
  until?: number;
}

/** How far a subscription that is kept for good has got. */
export interface StoredPosition {
  peer: string;
  name: string;
  seq: number;
}

/** Keeps the queues of mailboxes on persisted channels, on the peer that hosts
 *  them (`MeshPeerConfig.mailStore`). Every call takes effect before it
 *  returns; `add` may throw, and the message is refused. (One that only
 *  queues the call, for an asynchronous database, can lose a message that was
 *  accepted if the process ends.) */
export interface MailStore {
  load(box: string): { messages: StoredMail[]; positions: StoredPosition[] };
  add(box: string, mail: StoredMail): void;
  drop(box: string, seqs: number[]): void;
  setPosition(box: string, position: StoredPosition): void;
  dropPosition(box: string, peer: string, name: string): void;
  /** The mailbox was removed. */
  remove(box: string): void;
}

/** What `Mailboxes` needs of its peer. */
export interface MailNet {
  readonly id: string;
  now(): number;
  stamp(): HLC;
  /** Pass `msg` on toward its addressee. False: no link leads there. */
  send(msg: MailMsg): boolean;
  /** Does a link lead toward `who`? */
  reaches(who: string): boolean;
  /** Mailbox `id`, if this peer holds it. */
  doc(id: string): MailboxDoc | undefined;
  /** Load mailbox `id`, which this peer decides about and may have stored.
   *  Undefined: nothing to load. */
  load(id: string): Promise<void> | undefined;
  /** Whose home it is in. */
  homeOf(id: string): string;
  channel(name: string): Readonly<ChannelProps> | undefined;
  /** The model of a message type. */
  model(type: string): ModelDecl<any> | undefined;
  /** What a check of a message may look up. */
  readonly documents: StoreView;
  mayRead(who: string, type: string, box: string): boolean;
  maySend(who: string, type: string, box: string, id: string): boolean;
  sign(msg: MailMsg): void;
  /** Why a message can't be from whom it says, if so. */
  unproven(msg: MailMsg): string | undefined;
  /** Report how `h` ends, if not well. */
  watch(h: WriteHandle, write: WriteInfo): void;
  readonly store?: MailStore;
  readonly ackTimeoutMs: number;
  /** Above how many messages a queue nobody empties is reported. */
  readonly warnAt: number;
}

export const POSITION_KEEP_MS = 60_000;
/** How long a mailbox on a channel that isn't persisted keeps messages, unless it
 *  says otherwise. */
export const MAIL_TIMEOUT_MS = 60_000;
/** See `MeshPeerConfig.mailWarnAt`. */
export const MAIL_WARN_AT = 1_000;
const REQUEST_TIMEOUT_MS = 5_000;
const MAX_TIMER_MS = 2 ** 31 - 1;

/** The model of `mailbox` documents, on a peer with these app models. */
export function mailboxModel(
  models: ReadonlyMap<string, ModelDecl<any>>,
  /** Why this peer can't keep the messages of a mailbox on this channel. */
  cannotKeep: (channel: string) => string | undefined
): ModelDecl<MailboxDoc> {
  const parentsOf = (d: ModelDecl<any>) => d.parents ?? [HOME_RTYPE];
  const parents = new Set<string>([HOME_RTYPE]);
  for (const d of models.values())
    if (d.message) for (const p of parentsOf(d)) parents.add(p);
  return {
    channels: ['committed'],
    parents: [...parents],
    ordered: false,
    validate: (raw, { prev, parent, decides }) => {
      const d = raw as MailboxDoc;
      if (!d || typeof d !== 'object') throw new Error('Not a mailbox.');
      const m = models.get(d.type);
      if (!m?.message || m.abstract)
        throw new Error(`'${d.type}' is no type of messages`);
      if (!(m.channels ?? MESSAGE_CHANNELS).some((c) => channelName(c) === d.channel))
        throw new Error(`channel '${d.channel}' is none of '${d.type}'`);
      if (prev && (prev.type !== d.type || prev.channel !== d.channel))
        throw new Error('a mailbox keeps its type and its channel');
      if (parent && !parentsOf(m).includes(parent.rtype))
        throw new Error(
          `parent-not-allowed: a mailbox of '${d.type}' can't sit under a ${parent.rtype}`
        );
      if (d.timeoutMs !== null && !isMs(d.timeoutMs))
        throw new Error('timeoutMs is a number of ms, or null');
      const why = decides ? cannotKeep(d.channel) : undefined;
      if (why) throw new Error(why);
      return d;
    },
  };
}

const isMs = (x: unknown): x is number =>
  typeof x === 'number' && Number.isFinite(x) && x > 0;

/** Is `msg` what a peer sends (its stamps are checked with all others)? */
export function soundMail({ to, from, box, body, skew }: MailMsg): boolean {
  const text = (...xs: unknown[]) => xs.every((x) => typeof x === 'string');
  const seq = (x: unknown) => Number.isSafeInteger(x) && (x as number) >= 0;
  if (!text(to, from, box) || !body || typeof body !== 'object') return false;
  if (skew !== undefined && !Number.isFinite(skew)) return false;
  switch (body.k) {
    case 'send':
      return (
        text(body.type, body.id) &&
        !!body.v &&
        !!body.data &&
        typeof body.data === 'object' &&
        (body.waitMs === undefined || isMs(body.waitMs))
      );
    case 'sub':
      return (
        text(body.type, body.name) &&
        (body.keepMs === null || body.keepMs === 0 || isMs(body.keepMs)) &&
        seq(body.after) &&
        seq(body.done) &&
        body.done <= body.after
      );
    case 'mail':
      return (
        text(body.name, body.id, body.by) &&
        Number.isFinite(body.at) &&
        (body.seq === undefined || (seq(body.seq) && seq(body.prev)))
      );
    case 'done':
      return text(body.name) && seq(body.seq);
    case 'reply':
      return text(body.name, body.id);
    case 'sent':
    case 'answer':
      return text(body.id);
    case 'ok':
      return text(body.name) && seq(body.at);
    case 'wait':
    case 'unsub':
    case 'ended':
      return text(body.name);
    default:
      return body.k === 'again' || body.k === 'off' || body.k === 'away';
  }
}

/** May `msg` get lost? */
export const isLossyMail = ({ body }: MailMsg): boolean =>
  body.k === 'send' ? !!body.noAck : body.k === 'mail' && body.seq === undefined;

/** On a server between: who subscribed where, by way of it, so that each side
 *  hears when the other can't be reached any more, or can again. */
export class MailRelay {
  /** Mailboxes' homes → who subscribed there. */
  private readonly via = new Map<string, Set<string>>();

  constructor(private readonly tell: (msg: MailMsg) => void) {}

  note(home: string, who: string): void {
    const at = this.via.get(home) ?? new Set<string>();
    this.via.set(home, at.add(who));
  }

  link(up: boolean, reachedBy: (who: string) => boolean): void {
    for (const [home, all] of [...this.via]) {
      const its = reachedBy(home);
      for (const who of [...all]) {
        if (its)
          this.tell({
            t: 'mail',
            to: who,
            from: home,
            box: '',
            body: { k: up ? 'again' : 'off' },
          });
        if (up || !reachedBy(who)) continue;
        all.delete(who);
        this.tell({ t: 'mail', to: home, from: who, box: '', body: { k: 'away' } });
      }
      if (!all.size) this.via.delete(home);
    }
  }
}

interface Position extends StoredPosition {
  /** Null: for good. */
  keepMs: number | null;
  /** The store has it. */
  stored?: boolean;
  /** What was sent to it on this link. */
  sent: number;
  /** Since when its subscriber is away. */
  away?: number;
  /** Since when no grant lets its subscriber read. It is kept a while: a server
   *  that comes back says again what its tabs may do. */
  barred?: number;
}

interface Waiter {
  peer: string;
  name: string;
}

/** A mailbox hosted here. */
interface Box {
  id: string;
  queue: StoredMail[];
  last: number;
  /** Said to be too long (see `watchLength`). */
  warned?: boolean;
  positions: Map<string, Position>;
}

/** A subscription of this peer's own. */
interface Sub {
  box: string;
  type: string;
  name: string;
  keepMs: number | null;
  home?: string;
  fn: (mail: Mail<any>) => unknown;
  state: 'active' | 'waiting' | 'offline';
  /** Whom it was asked of. */
  asked?: string;
  /** Asked, and no answer yet. */
  asking: boolean;
  /** The last message that came, and the last before which all are finished. */
  after: number;
  done: number;
  running: { seq: number; finished: boolean }[];
}

/** The lowest number a message gets that comes at `t`. They go by time, so that
 *  they go on where they were when a restart forgot the queue. */
const numberAt = (t: number): number => Math.floor(t) * 1000;

/** When a position ends by itself. */
const goes = ({ away, barred, keepMs }: Position): number =>
  Math.min(
    away === undefined || keepMs === null ? Infinity : away + keepMs,
    barred === undefined ? Infinity : barred + POSITION_KEEP_MS
  );

const keyOf = (...parts: string[]): string => parts.join('\0');
const errText = (e: unknown): string =>
  e instanceof Error ? e.message : String(e);

export class Mailboxes {
  private readonly boxes = new Map<string, Box>();
  /** Subscriptions to what isn't here, or may not be read, yet; by mailbox. */
  private readonly waiting = new Map<string, Map<string, Waiter>>();
  /** Requests whose sender waits, by mailbox and message. */
  private readonly asking = new Map<string, { by: string; until: number }>();

  private readonly subs = new Map<string, Sub>();
  /** Subscriptions that ended and whose mailbox's home hasn't said it knows. */
  private readonly ending = new Map<string, { box: string; name: string; home: string }>();
  private readonly acks = new Map<
    string,
    { resolve: (o: WriteOutcome) => void; timer: ReturnType<typeof setTimeout> }
  >();
  private readonly requests = new Map<
    string,
    { type: string; end: (o: RequestOutcome) => void }
  >();
  private timer: ReturnType<typeof setTimeout> | undefined;
  private due = Infinity;
  private closed = false;
  private looking = false;

  constructor(private readonly net: MailNet) {}

  close(): void {
    this.closed = true;
    clearTimeout(this.timer);
    for (const a of this.acks.values()) clearTimeout(a.timer);
    this.acks.clear();
    for (const r of [...this.requests.values()]) r.end({ status: 'unreachable' });
  }

  // --- sending and subscribing --------------------------------------------------

  open(type: string, id: string, home?: string): Mailbox<any> {
    const to = () => home ?? this.net.homeOf(id);
    const idOf = (data: { id?: unknown } | null, opts?: { id?: string }) =>
      opts?.id ??
      (typeof data?.id === 'string' && data.id ? data.id : randomUUID());
    return {
      id,
      send: (data, opts) => {
        const h = this.post(type, id, to(), data, idOf(data, opts));
        if (!opts?.quiet)
          this.net.watch(h, {
            rtype: type,
            id: h.id,
            op: 'send',
            channel: this.net.doc(id)?.channel ?? '',
            mailbox: id,
          });
        return h;
      },
      request: (data, opts) =>
        this.request(type, id, to(), data, idOf(data, opts), opts?.timeoutMs),
      subscribe: (fn, opts) => this.subscribe(type, id, home, fn, opts),
    };
  }

  private post(
    type: string,
    box: string,
    to: string,
    given: unknown,
    id: string,
    waitMs?: number
  ): SendHandle {
    const no = (reason: string): SendHandle => ({
      id,
      ack: Promise.resolve({ status: 'rejected', reason }),
    });
    if (this.closed) return no('closed');
    let data: unknown;
    try {
      data = this.check(type, box, { ...(given as object), id }, this.net.id);
    } catch (e) {
      return no(errText(e));
    }
    // Known here only if this peer holds the mailbox. Its home knows.
    const doc = this.net.doc(box);
    const lossy = !!doc && this.isLossy(doc) && waitMs === undefined;
    const msg: MailMsg = {
      t: 'mail',
      to,
      from: this.net.id,
      box,
      body: {
        k: 'send',
        type,
        id,
        data,
        v: this.net.stamp(),
        ...(waitMs === undefined ? {} : { waitMs }),
        ...(lossy ? { noAck: true } : {}),
      },
    };
    if (to !== this.net.id && (!doc || this.isSigned(doc))) this.net.sign(msg);
    if (!this.pass(msg)) return no('unreachable');
    if (lossy) return { id, ack: Promise.resolve({ status: 'unguarded' }) };
    const key = keyOf(to, box, id);
    this.acked(key, { status: 'rejected', reason: 'sent again' });
    return {
      id,
      ack: new Promise((resolve) => {
        const timer = setTimeout(
          () => this.acked(key, { status: 'rejected', reason: 'timeout' }),
          this.net.ackTimeoutMs
        );
        this.acks.set(key, { resolve, timer });
      }),
    };
  }

  /** Check a message, as its model does. Throws. */
  private check(
    type: string,
    box: string,
    data: unknown,
    by: string,
    /** At the mailbox's home: what to do once it is taken. */
    after?: (() => void)[]
  ): unknown {
    const m = this.net.model(type);
    if (!m) throw new Error(`'${type}' is no type of messages`);
    const id = (data as { id?: unknown }).id;
    const out = m.validate
      ? (m.validate(data, {
          origin: by,
          channel: m.channels?.[0] ? channelName(m.channels[0]) : MESSAGE_CHANNELS[0],
          prev: undefined,
          parent: { rtype: MAILBOX_RTYPE, id: box },
          decides: !!after,
          store: this.net.documents,
          afterCommit: (fn) => after?.push(fn),
        }) as object)
      : data;
    // (No one keeps a hold on what is queued.)
    return structuredClone({ ...(out as object), id });
  }

  private acked(key: string, o: WriteOutcome): void {
    const a = this.acks.get(key);
    if (!a) return;
    this.acks.delete(key);
    clearTimeout(a.timer);
    a.resolve(o);
  }

  private request(
    type: string,
    box: string,
    to: string,
    data: unknown,
    id: string,
    waitMs = REQUEST_TIMEOUT_MS
  ): Promise<RequestOutcome> {
    if (!isMs(waitMs))
      throw new Error(`mailbox '${box}': timeoutMs is a number of ms`);
    return new Promise((resolve) => {
      const key = keyOf(to, box, id);
      const timer = setTimeout(() => end({ status: 'timeout' }), waitMs);
      const end = (o: RequestOutcome): void => {
        clearTimeout(timer);
        if (this.requests.get(key)?.end === end) this.requests.delete(key);
        resolve(o);
      };
      this.requests.get(key)?.end({ status: 'error', reason: 'sent again' });
      this.requests.set(key, { type, end });
      void this.post(type, box, to, data, id, waitMs).ack.then((o) => {
        // (Nobody said it had come: a reply may still.)
        if (o.status !== 'rejected' || o.reason === 'timeout') return;
        end(
          o.reason === 'unreachable'
            ? { status: 'unreachable' }
            : { status: 'error', reason: o.reason }
        );
      });
    });
  }

  private subscribe(
    type: string,
    box: string,
    home: string | undefined,
    fn: (mail: Mail<any>) => unknown,
    { name, keepMs = POSITION_KEEP_MS, signal }: MailSubscribeOptions = {}
  ): MailSubscription {
    if (keepMs === Infinity && name === undefined)
      throw new Error(
        `mailbox '${box}': a position that is kept for good needs a name to find it by`
      );
    if (!(keepMs >= 0))
      throw new Error(`mailbox '${box}': keepMs is a number of ms`);
    name ??= randomUUID();
    const key = keyOf(box, name);
    if (this.subs.has(key))
      throw new Error(`mailbox '${box}': already subscribed as '${name}'`);
    const sub: Sub = {
      box,
      type,
      name,
      keepMs: keepMs === Infinity ? null : keepMs,
      home,
      fn,
      state: 'offline',
      asking: false,
      after: 0,
      done: 0,
      running: [],
    };
    const unsubscribe = (): void => {
      if (this.subs.get(key) !== sub) return;
      this.subs.delete(key);
      signal?.removeEventListener('abort', unsubscribe);
      sub.state = 'offline';
      this.end(sub);
    };
    if (!signal?.aborted && !this.closed) {
      this.subs.set(key, sub);
      signal?.addEventListener('abort', unsubscribe, { once: true });
      this.ask(sub);
    }
    return {
      get state() {
        return sub.state;
      },
      unsubscribe,
    };
  }

  /** Have the home `sub` was asked of forget it. */
  private end({ asked: home, box, name }: Sub): void {
    if (home === undefined) return;
    this.ending.set(keyOf(home, box, name), { home, box, name });
    this.tell(home, box, { k: 'unsub', name });
  }

  /** Say again what has ended (at `home`), before anything is asked for. */
  private endAgain(home?: string): void {
    for (const e of this.ending.values())
      if (home === undefined || e.home === home)
        this.tell(e.home, e.box, { k: 'unsub', name: e.name });
  }

  /** Subscribe `sub` where its mailbox is, or say again how far it is. */
  private ask(sub: Sub): void {
    const to = sub.home ?? this.net.homeOf(sub.box);
    if (sub.asked !== undefined && sub.asked !== to) {
      this.end(sub);
      sub.after = sub.done = 0;
      sub.running = [];
    }
    sub.asked = to;
    const sent = this.tell(to, sub.box, {
      k: 'sub',
      type: sub.type,
      name: sub.name,
      keepMs: sub.keepMs,
      after: sub.after,
      done: sub.done,
    });
    sub.asking = sent;
    if (!sent) sub.state = 'offline';
  }

  /** A link came up. */
  linkUp(): void {
    this.endAgain();
    for (const sub of this.subs.values())
      if (sub.asked !== this.net.id) this.ask(sub);
  }

  /** A link dropped. */
  linkDown(): void {
    for (const sub of this.subs.values())
      if (sub.asked !== undefined && !this.here(sub.asked)) sub.state = 'offline';
    for (const list of this.waiting.values())
      for (const [key, w] of [...list]) if (!this.here(w.peer)) list.delete(key);
    for (const box of this.boxes.values())
      for (const p of box.positions.values())
        if (!this.here(p.peer)) this.wentAway(p);
  }

  private here(who: string): boolean {
    return who === this.net.id || this.net.reaches(who);
  }

  private take(
    sub: Sub,
    body: MailBody & { k: 'mail' },
    from: string,
    toLocal: (t: number) => number
  ): void {
    const { seq } = body;
    let mark: Sub['running'][number] | undefined;
    if (seq !== undefined) {
      // Here already: sent again because it asked again.
      if (seq <= sub.after) return;
      // The one before it is lost, or takes another way: from there again.
      if (body.prev! > sub.after) {
        if (!sub.asking) this.ask(sub);
        return;
      }
      sub.after = seq;
      mark = { seq, finished: false };
      sub.running.push(mark);
    }
    const reply = (r: { data?: unknown; error?: string }): void => {
      this.tell(from, sub.box, { k: 'reply', name: sub.name, id: body.id, ...r });
    };
    const mail: Mail<unknown> = {
      id: body.id,
      from: body.by,
      at: Math.round(toLocal(body.at)),
      data: this.localize(sub.type, body.data, toLocal),
      ...(body.asks ? { reply: (data: unknown) => reply({ data }) } : {}),
    };
    const finish = (): void => {
      if (!mark) return;
      mark.finished = true;
      let done = sub.done;
      while (sub.running[0]?.finished) done = sub.running.shift()!.seq;
      if (done === sub.done) return;
      sub.done = done;
      if (this.subs.get(keyOf(sub.box, sub.name)) === sub)
        this.tell(from, sub.box, { k: 'done', name: sub.name, seq: done });
    };
    const failed = (e: unknown): void => {
      console.error(`[mesh] mailbox '${sub.box}': a subscriber failed:`, e);
      if (body.asks) reply({ error: errText(e) });
      finish();
    };
    let out: unknown;
    try {
      out = sub.fn(mail);
    } catch (e) {
      return failed(e);
    }
    if (out instanceof Promise) out.then(finish, failed);
    else finish();
  }

  /** `data`, a message or a reply to one, with its times on this peer's clock:
   *  the fields the message's type names (`ModelDecl.clockFields`). */
  private localize(
    type: string,
    data: unknown,
    toLocal: (t: number) => number
  ): unknown {
    if (!data || typeof data !== 'object' || Array.isArray(data)) return data;
    const out = { ...(data as Record<string, unknown>) };
    for (const f of this.net.model(type)?.clockFields ?? [])
      if (typeof out[f] === 'number') out[f] = Math.round(toLocal(out[f]));
    return out;
  }

  // --- messages -------------------------------------------------------------------

  private tell(to: string, box: string, body: MailBody): boolean {
    return this.pass({ t: 'mail', to, from: this.net.id, box, body });
  }

  private pass(msg: MailMsg): boolean {
    if (msg.to !== this.net.id) return this.net.send(msg);
    // To itself in its own time too: never inside the caller's call.
    const own = structuredClone(msg);
    queueMicrotask(() => {
      if (!this.closed) this.receive(own, (t) => t);
    });
    return true;
  }

  /** A message for this peer. `toLocal`: a time in it, on this peer's clock. */
  receive(msg: MailMsg, toLocal: (t: number) => number): void {
    const { from, box, body } = msg;
    switch (body.k) {
      // To the mailbox's home:
      case 'send':
        return this.loaded(box, () => this.handleSend(msg, body, toLocal));
      case 'sub':
        return this.loaded(box, () => this.handleSub(from, box, body));
      case 'unsub':
        return this.loaded(box, () => {
          this.waiting.get(box)?.delete(keyOf(from, body.name));
          this.endPosition(this.hosted(box)?.box, keyOf(from, body.name));
          this.tell(from, box, { k: 'ended', name: body.name });
        });
      case 'done': {
        const b = this.boxes.get(box);
        const p = b?.positions.get(keyOf(from, body.name));
        if (b && p) this.advance(b, p, body.seq);
        return;
      }
      case 'reply':
        return this.handleReply(from, box, body, toLocal);
      case 'away':
        for (const list of this.waiting.values())
          for (const [key, w] of [...list]) if (w.peer === from) list.delete(key);
        for (const b of this.boxes.values())
          for (const p of b.positions.values())
            if (p.peer === from) this.wentAway(p);
        return;
      // To who sent or subscribed:
      case 'ended':
        this.ending.delete(keyOf(from, box, body.name));
        return;
      case 'again':
      case 'off':
        if (body.k === 'again') this.endAgain(from);
        for (const sub of this.subs.values())
          if (sub.asked === from && (!box || sub.box === box))
            if (body.k === 'again') this.ask(sub);
            else sub.state = 'offline';
        return;
      case 'sent': {
        const key = keyOf(from, box, body.id);
        if (body.reason === undefined) return this.acked(key, { status: 'acked' });
        if (!this.acks.has(key))
          console.warn(`[mesh] mailbox '${box}' refused a message: ${body.reason}`);
        return this.acked(key, { status: 'rejected', reason: body.reason });
      }
      case 'answer': {
        const r = this.requests.get(keyOf(from, box, body.id));
        return r?.end(
          body.error === undefined
            ? { status: 'replied', data: this.localize(r.type, body.data, toLocal) }
            : { status: 'error', reason: body.error }
        );
      }
    }
    const sub = this.subs.get(keyOf(box, body.name));
    if (!sub || sub.asked !== from) return;
    if (body.k === 'mail') return this.take(sub, body, from, toLocal);
    sub.asking = false;
    sub.state = body.k === 'ok' ? 'active' : 'waiting';
    if (body.k !== 'ok') return;
    if (body.anew) {
      sub.after = sub.done = body.at;
      sub.running = [];
    } else if (body.at > sub.after) sub.after = sub.done = body.at;
  }

  // --- hosting --------------------------------------------------------------------

  /** Run `fn` once mailbox `id` is in memory, if it is stored. */
  private loaded(id: string, fn: () => void): void {
    const wait = this.net.load(id);
    if (!wait) return fn();
    const go = () => {
      if (!this.closed) fn();
    };
    void wait.then(go, go);
  }

  /** The sender of `m` waits for a reply. */
  private expect(box: string, m: StoredMail): void {
    this.asking.set(keyOf(box, m.id), { by: m.by, until: m.until! });
    this.arm(m.until!);
  }

  /** Does mailbox `id` have to stay in memory? */
  busy(id: string): boolean {
    const box = this.boxes.get(id);
    return !!box && (box.queue.length > 0 || box.positions.size > 0);
  }

  /** Mailbox `id` with its settings, if this peer hosts it. */
  private hosted(id: string): { box: Box; doc: MailboxDoc } | undefined {
    const doc = this.net.doc(id);
    if (!doc || this.net.homeOf(id) !== this.net.id) return undefined;
    let box = this.boxes.get(id);
    if (!box) {
      let had: ReturnType<MailStore['load']> | undefined;
      try {
        had = this.storeOf(doc)?.load(id);
      } catch (e) {
        console.error(`[mesh] mailbox '${id}': loading its queue failed:`, e);
        return undefined;
      }
      const queue = [...(had?.messages ?? [])].sort((a, b) => a.seq - b.seq);
      box = { id, queue, last: 0, positions: new Map() };
      for (const p of had?.positions ?? [])
        box.positions.set(keyOf(p.peer, p.name), {
          ...p,
          keepMs: null,
          stored: true,
          sent: p.seq,
          away: this.net.now(),
        });
      for (const m of queue) if (m.until !== undefined) this.expect(id, m);
      box.last = Math.max(
        0,
        ...queue.map((m) => m.seq),
        ...[...box.positions.values()].map((p) => p.seq)
      );
      this.boxes.set(id, box);
      this.trim(box, doc);
    }
    return { box, doc };
  }

  private storeOf(doc: MailboxDoc): MailStore | undefined {
    return this.net.channel(doc.channel)?.persisted ? this.net.store : undefined;
  }

  private isSigned(doc: MailboxDoc): boolean {
    return this.net.channel(doc.channel)?.signed !== false;
  }

  private isLossy(doc: MailboxDoc): boolean {
    return this.net.channel(doc.channel)?.transport === 'lossy';
  }

  private handleSend(
    msg: MailMsg,
    body: MailBody & { k: 'send' },
    toLocal: (t: number) => number
  ): void {
    const { from, box } = msg;
    const after: (() => void)[] = [];
    const why = this.accept(msg, body, toLocal, after);
    if (why !== undefined || !body.noAck)
      this.tell(from, box, {
        k: 'sent',
        id: body.id,
        ...(why === undefined ? {} : { reason: why }),
      });
    if (why !== undefined) return;
    const b = this.boxes.get(box);
    if (b) for (const p of b.positions.values()) this.deliver(b, p);
    for (const fn of after)
      try {
        fn();
      } catch (e) {
        console.error('[mesh] afterCommit failed:', e);
      }
  }

  /** Put a message into its queue. Why not, if it isn't taken. */
  private accept(
    msg: MailMsg,
    body: MailBody & { k: 'send' },
    toLocal: (t: number) => number,
    after: (() => void)[]
  ): string | undefined {
    const { from, box: id } = msg;
    const h = this.hosted(id);
    if (!h) return `not-found: mailbox '${id}'`;
    const { box, doc } = h;
    if (from !== this.net.id && !this.net.maySend(from, doc.type, id, body.id))
      return 'denied';
    if (doc.type !== body.type)
      return `wrong-type: mailbox '${id}' is for '${doc.type}'`;
    const why =
      from === this.net.id || !this.isSigned(doc)
        ? undefined
        : this.net.unproven(msg);
    if (why) return why;
    // Sent again as nobody said it had come.
    const had = box.queue.find((m) => m.id === body.id);
    if (had) return had.by === from ? undefined : `id-in-use: '${body.id}'`;
    let data: unknown;
    try {
      data = this.localize(doc.type, body.data, toLocal);
      data = this.check(doc.type, id, { ...(data as object), id: body.id }, from, after);
    } catch (e) {
      return errText(e);
    }
    const now = this.net.now();
    const mail: StoredMail = {
      seq: Math.max(box.last + 1, numberAt(now)),
      id: body.id,
      by: from,
      at: now,
      data,
      ...(body.waitMs === undefined ? {} : { until: now + body.waitMs }),
    };
    if (this.isLossy(doc)) {
      if (mail.until !== undefined) this.expect(id, mail);
      for (const p of box.positions.values())
        if (p.away === undefined) this.hand(box, p, mail, true);
      return undefined;
    }
    try {
      this.storeOf(doc)?.add(id, mail);
    } catch (e) {
      console.error(`[mesh] mailbox '${id}': storing a message failed:`, e);
      return 'store-failed';
    }
    if (mail.until !== undefined) this.expect(id, mail);
    box.last = mail.seq;
    box.queue.push(mail);
    this.watchLength(box, doc);
    this.arm(this.ends(mail, doc));
    return undefined;
  }

  /** When `mail` goes, whoever has it. */
  private ends(mail: StoredMail, doc: MailboxDoc): number {
    return Math.min(
      mail.until ?? Infinity,
      doc.timeoutMs === null ? Infinity : mail.at + doc.timeoutMs
    );
  }

  private handleSub(
    from: string,
    id: string,
    body: MailBody & { k: 'sub' }
  ): void {
    const h = this.hosted(id);
    const key = keyOf(from, body.name);
    if (!h || h.doc.type !== body.type || !this.mayRead(from, h.doc)) {
      const p = h?.box.positions.get(key);
      if (p) this.bar(p);
      return this.hold(id, { peer: from, name: body.name });
    }
    this.waiting.get(id)?.delete(key);
    const { box, doc } = h;
    // Numbers this queue can't have given: it started over.
    const anew = body.after > Math.max(box.last, numberAt(this.net.now()));
    // What comes next is news to it.
    if (!anew) box.last = Math.max(box.last, body.after);
    const done = anew ? 0 : body.done;
    let p = box.positions.get(key);
    if (!p) {
      p = { peer: from, name: body.name, seq: done, keepMs: null, sent: 0 };
      box.positions.set(key, p);
    }
    p.keepMs = body.keepMs;
    p.away = p.barred = undefined;
    p.seq = Math.max(p.seq, done);
    p.sent = Math.max(p.seq, anew ? 0 : body.after);
    this.savePosition(box, p);
    this.tell(from, id, {
      k: 'ok',
      name: body.name,
      at: p.sent,
      ...(anew ? { anew } : {}),
    });
    this.trim(box, doc);
    this.deliver(box, p);
  }

  private mayRead(who: string, doc: MailboxDoc): boolean {
    return who === this.net.id || this.net.mayRead(who, doc.type, doc.id);
  }

  private deliver(box: Box, p: Position): void {
    const doc = this.net.doc(box.id);
    if (!doc || p.away !== undefined) return;
    const now = this.net.now();
    let i = box.queue.length;
    while (i > 0 && box.queue[i - 1].seq > p.sent) i--;
    for (const m of box.queue.slice(i)) {
      if (this.ends(m, doc) <= now) continue;
      if (!this.hand(box, p, m, false)) return;
      p.sent = m.seq;
    }
  }

  private hand(box: Box, p: Position, m: StoredMail, lossy: boolean): boolean {
    const ok = this.tell(
      p.peer,
      box.id,
      {
        k: 'mail',
        name: p.name,
        id: m.id,
        by: m.by,
        at: m.at,
        data: m.data,
        ...(lossy ? {} : { seq: m.seq, prev: p.sent }),
        ...(m.until === undefined ? {} : { asks: true }),
      }
    );
    if (!ok) this.wentAway(p);
    return ok;
  }

  private advance(box: Box, p: Position, seq: number): void {
    if (seq <= p.seq || seq > box.last) return;
    p.seq = seq;
    this.savePosition(box, p);
    const doc = this.net.doc(box.id);
    if (doc?.timeoutMs === null) this.trim(box, doc);
  }

  private savePosition(box: Box, p: Position): void {
    const { peer, name, seq, keepMs } = p;
    const keep = keepMs === null;
    if (!keep && !p.stored) return;
    p.stored = keep;
    this.inStore(box.id, (s) =>
      keep
        ? s.setPosition(box.id, { peer, name, seq })
        : s.dropPosition(box.id, peer, name)
    );
  }

  /** Change what the store has of mailbox `id`. What fails is logged: what is in
   *  memory counts, and a restart may bring messages again. */
  private inStore(id: string, fn: (s: MailStore) => void): void {
    const doc = this.net.doc(id);
    const store = doc && this.storeOf(doc);
    if (!store) return;
    try {
      fn(store);
    } catch (e) {
      console.error(`[mesh] mailbox '${id}': its store failed:`, e);
    }
  }

  private wentAway(p: Position): void {
    if (p.away !== undefined) return;
    p.away = this.net.now();
    this.arm(goes(p));
  }

  private bar(p: Position): void {
    p.barred ??= this.net.now();
    this.wentAway(p);
    this.arm(goes(p));
  }

  private endPosition(box: Box | undefined, key: string): void {
    const p = box?.positions.get(key);
    if (!box || !p) return;
    box.positions.delete(key);
    const doc = this.net.doc(box.id);
    if (!doc) return;
    if (p.stored)
      this.inStore(box.id, (s) => s.dropPosition(box.id, p.peer, p.name));
    this.trim(box, doc);
  }

  /** Let go of the messages of `box` that are over: timed out, or taken by
   *  everyone there is. */
  private trim(box: Box, doc: MailboxDoc): void {
    const now = this.net.now();
    const taken =
      doc.timeoutMs === null && box.positions.size
        ? Math.min(...[...box.positions.values()].map((p) => p.seq))
        : -1;
    const over = (m: StoredMail): boolean =>
      m.seq <= taken || this.ends(m, doc) <= now;
    const seqs = box.queue.filter(over).map((m) => m.seq);
    if (seqs.length) {
      box.queue = box.queue.filter((m) => !over(m));
      this.inStore(box.id, (s) => s.drop(box.id, seqs));
    }
    for (const m of box.queue) this.arm(this.ends(m, doc));
    this.watchLength(box, doc);
  }

  /** Nothing ever leaves a mailbox without a timeout that nobody subscribes to:
   *  say so once it is long. */
  private watchLength(box: Box, doc: MailboxDoc): void {
    const long =
      doc.timeoutMs === null &&
      !box.positions.size &&
      box.queue.length > this.net.warnAt;
    if (long && !box.warned)
      console.warn(
        `[mesh] mailbox '${box.id}' holds ${box.queue.length} messages, without a timeout and without a subscriber: they are kept until one has them`
      );
    box.warned = long;
  }

  private handleReply(
    from: string,
    id: string,
    { name, id: mail, data, error }: MailBody & { k: 'reply' },
    toLocal: (t: number) => number
  ): void {
    const key = keyOf(id, mail);
    const asked = this.asking.get(key);
    // Only who gets the messages answers them, and the first one counts.
    if (!asked || !this.boxes.get(id)?.positions.has(keyOf(from, name))) return;
    this.asking.delete(key);
    const type = this.net.doc(id)?.type ?? '';
    this.tell(asked.by, id, {
      k: 'answer',
      id: mail,
      ...(error === undefined
        ? { data: this.localize(type, data, toLocal) }
        : { error }),
    });
  }

  /** Something in the tree changed, a grant of ours maybe: look again, once it is
   *  all in. */
  changed(): void {
    if (this.looking || this.closed) return;
    if (!this.boxes.size && !this.waiting.size && !this.subs.size) return;
    this.looking = true;
    queueMicrotask(() => {
      this.looking = false;
      if (!this.closed) this.recheck();
    });
  }

  /** Mailbox `id` isn't in memory any more (it wasn't `busy`). */
  unloaded(id: string): void {
    this.boxes.delete(id);
  }

  /** Mailbox `id` was removed, and its queue goes with it. */
  removed(id: string): void {
    const box = this.boxes.get(id);
    this.boxes.delete(id);
    try {
      this.net.store?.remove(id);
    } catch (e) {
      console.error(`[mesh] mailbox '${id}': its store failed:`, e);
    }
    if (box) for (const p of box.positions.values()) this.hold(id, p);
  }

  /** Grants, or mailboxes, or where they sit changed: who may subscribe now, and
   *  who no longer? */
  recheck(): void {
    for (const sub of this.subs.values())
      if ((sub.home ?? this.net.homeOf(sub.box)) !== sub.asked) this.ask(sub);
    for (const box of [...this.boxes.values()]) {
      const h = this.hosted(box.id);
      if (!h) {
        // In another home.
        this.boxes.delete(box.id);
        for (const p of box.positions.values()) this.hold(box.id, p);
        continue;
      }
      for (const p of box.positions.values())
        if (this.mayRead(p.peer, h.doc)) p.barred = undefined;
        else if (p.barred === undefined) {
          // Its server isn't linked, to say what it may.
          const server = participantServer(p.peer);
          if (!this.here(server) && this.mayRead(server, h.doc)) continue;
          if (p.away === undefined) this.hold(box.id, p);
          this.bar(p);
        }
      this.trim(box, h.doc);
    }
    for (const [box, list] of [...this.waiting]) {
      const h = list.size ? this.hosted(box) : undefined;
      if (h)
        for (const [key, w] of [...list]) {
          if (!this.mayRead(w.peer, h.doc)) continue;
          list.delete(key);
          // It says itself how far it is.
          this.tell(w.peer, box, { k: 'again' });
        }
      if (!list.size) this.waiting.delete(box);
    }
  }

  private hold(box: string, { peer, name }: Waiter): void {
    const list = this.waiting.get(box) ?? new Map<string, Waiter>();
    this.waiting.set(box, list.set(keyOf(peer, name), { peer, name }));
    this.tell(peer, box, { k: 'wait', name });
  }

  // --- what ends by itself ----------------------------------------------------------

  private arm(at: number): void {
    if (this.closed || at >= this.due) return;
    this.due = at;
    clearTimeout(this.timer);
    this.timer = setTimeout(
      () => this.sweep(),
      Math.min(Math.max(at - this.net.now(), 0), MAX_TIMER_MS)
    );
    (this.timer as { unref?: () => void }).unref?.();
  }

  private sweep(): void {
    this.due = Infinity;
    clearTimeout(this.timer);
    const now = this.net.now();
    for (const [key, a] of [...this.asking])
      if (a.until <= now) this.asking.delete(key);
      else this.arm(a.until);
    for (const box of this.boxes.values()) {
      for (const [key, p] of [...box.positions]) {
        if (goes(p) <= now) this.endPosition(box, key);
        else this.arm(goes(p));
      }
      const doc = this.net.doc(box.id);
      if (doc) this.trim(box, doc);
    }
  }
}
