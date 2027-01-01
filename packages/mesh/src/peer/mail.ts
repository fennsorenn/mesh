import { channelName } from '../channels.js';
import type { Collection, StoreView } from '../collection.js';
import {
  isLossyMail,
  MAIL_TIMEOUT_MS,
  MAIL_WARN_AT,
  MAILBOX_RTYPE,
  type MailboxApi,
  type MailboxDoc,
  Mailboxes,
  type MailboxOptions,
  MailRelay,
  soundMail,
} from '../mailbox.js';
import { type ModelClass, modelOf } from '../model.js';
import type { AppliedChange } from '../replica.js';
import { participantServer } from '../sync.js';
import type { MailBody, MailMsg } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection } from './types.js';
import { done, uuid } from './util.js';

/** Mailboxes (mailbox.ts) on the links of a peer: routes, refusals, blobs of messages. */
export class MailLinks {
  constructor(private readonly core: Core) {}

  private readonly mailRelay = new MailRelay((msg) => void this.sendMail(msg));

  readonly mailboxes: MailboxApi = {
    create: (which: string | ModelClass, opts: MailboxOptions = {}) => {
      const type = this.messageType(which);
      const channels = this.core.models.get(type)!.channels!;
      const channel = channelName(opts.channel ?? channels[0]);
      const id = opts.id ?? uuid();
      const { quiet } = opts;
      const ms =
        opts.timeoutMs ??
        (this.core.channels.get(channel)?.persisted
          ? Infinity
          : MAIL_TIMEOUT_MS);
      const timeoutMs = ms === Infinity ? null : ms;
      const doc: MailboxDoc = { id, type, channel, timeoutMs };
      const col = this.core.collection(MAILBOX_RTYPE) as Collection<any>;
      const had = col.replica.raw(id) as MailboxDoc | undefined;
      const same = had && had.type === type && had.channel === channel;
      const { ack } =
        same && had.timeoutMs === timeoutMs
          ? done({ status: 'acked' })
          : same
            ? col.set(id, 'timeoutMs', timeoutMs, { undo: false, quiet })
            : had
              ? this.core.sets.refuseWrite(
                  MAILBOX_RTYPE,
                  { op: 'upsert', id, channel: 'committed', quiet },
                  `id-in-use: mailbox '${id}' is for '${had.type}' on '${had.channel}'`
                )
              : col.create(doc, { parent: opts.parent, undo: false, quiet });
      return { ...this.core.mail.open(type, id), ack };
    },
    open: (which: string | ModelClass, id: string, opts?: { home?: string }) =>
      this.core.mail.open(this.messageType(which), id, opts?.home),
  };

  private messageType(which: string | ModelClass): string {
    const type = typeof which === 'string' ? which : modelOf(which).rtype;
    if (!this.core.models.get(type)?.message)
      throw new Error(`'${type}' is no type of messages declared in models`);
    return type;
  }

  openMail(): Mailboxes {
    const col = this.core.collection(MAILBOX_RTYPE) as AnyCollection;
    const documents = (): StoreView => this.core.replicaView;
    const mail = new Mailboxes({
      id: this.core.id,
      now: () => this.core.now(),
      stamp: () => this.core.clock.tick(),
      send: (msg) => this.sendMail(msg),
      reaches: (who) => this.mailHop(who) !== undefined,
      doc: (id) => col.replica.raw(id) as MailboxDoc | undefined,
      load: (id) =>
        !col.replica.has(id) && this.core.loading.lazyUnknown(MAILBOX_RTYPE, id)
          ? this.core.loading.lazyFind([MAILBOX_RTYPE], id)
          : undefined,
      homeOf: (id) => {
        const d = this.core.homes.deciderFor(col, id);
        return d === 'self' ? this.core.id : d;
      },
      channel: (name) => this.core.channels.get(name),
      model: (type) => {
        const m = this.core.models.get(type);
        return m?.message ? m : undefined;
      },
      get documents() {
        return documents();
      },
      mayRead: (who, type, box) =>
        this.core.access.allows(
          this.core.access.grantsFor(who),
          type,
          box,
          'read'
        ),
      maySend: (who, type, box, id) =>
        this.core.incoming.canCreate(who, type, id, box),
      sign: (msg) => this.core.signer.signMail(msg),
      unproven: (msg) => {
        const { from, body } = msg;
        if (body.k !== 'send' || typeof body.sig !== 'string')
          return 'unsigned';
        const keys = this.core.keyRing.of(from, body.v.t);
        if (!keys.length) return `unknown-key: '${from}'`;
        return this.core.signer.verifyMail(msg, keys)
          ? undefined
          : 'bad-signature';
      },
      store: this.core.cfg.mailStore,
      watch: (h, w) => this.core.sets.watch(h, w),
      warnAt: this.core.cfg.mailWarnAt ?? MAIL_WARN_AT,
      ackTimeoutMs: this.core.cfg.ackTimeoutMs ?? 4000,
    });
    col.observe('**', (c: AppliedChange<any>) => {
      if (c.op === 'remove' && !c.dropped) mail.removed(c.id);
      else mail.changed();
    });
    return mail;
  }

  /** Saved documents whose home isn't known (yet), for `noteBlobs`. */
  private readonly homeless = new Set<string>();

  /** PeerCore: keeps the blobs that saved documents of our home refer to. */
  noteChanged(rtype: string, c: AppliedChange<any>): void {
    const col = this.core.collections.get(rtype);
    if (!col?.stores || c.op === 'layer') return;
    this.noteBlobs(rtype, c.id);
    // What was loaded before what it is in.
    if (this.homeless.size && c.doc !== undefined)
      for (const id of this.core.index.subtree(c.id))
        if (this.homeless.has(id))
          this.placedAtLast(this.core.index.rtypeOf(id)!, id);
  }

  /** What document `id` is in has come: taps hear of it again, now that they
   *  can be told whose it is. */
  private placedAtLast(rtype: string, id: string): void {
    this.noteBlobs(rtype, id);
    if (this.homeless.has(id)) return;
    const col = this.core.collections.get(rtype)!;
    if (col.replica.has(id)) this.core.acks.tellStanding(col, id);
  }

  noteBlobs(rtype: string, id: string): void {
    const col = this.core.collections.get(rtype)!;
    const saved = col.replica.has(id) && col.isSaved(id);
    const home = saved ? this.core.homes.homeKey(rtype, id) : undefined;
    if (saved && home === undefined) this.homeless.add(id);
    else this.homeless.delete(id);
    const bodies = [...(this.core.removals.removedBodies.get(id) ?? [])].map(
      (d) => d.doc
    );
    if (saved && home === this.core.id) bodies.push(col.replica.raw(id));
    this.core.blobService.noteDoc({ rtype, id }, bodies);
  }

  /** Where a message to or from a mailbox goes next: between two tabs, always
   *  through their server. */
  private mailHop(to: string, exclude?: string): string | undefined {
    for (const c of [to, participantServer(to), this.core.upstream])
      if (
        c &&
        c !== exclude &&
        c !== this.core.id &&
        this.core.links.has(c) &&
        !this.core.routes.isSibling(c)
      )
        return c;
    return undefined;
  }

  sendMail(msg: MailMsg, from?: string): boolean {
    const hop = this.mailHop(msg.to, from);
    if (hop === undefined) return false;
    this.core.routing.transmit(hop, msg, isLossyMail(msg));
    return true;
  }

  handleMail(senderId: string, msg: MailMsg): void {
    const { to, from, box, body } = msg;
    if (!soundMail(msg)) {
      console.warn(`[mesh] dropped a malformed 'mail' from ${senderId}`);
      return;
    }
    // A participant speaks for itself, its server and ours pass it on.
    if (from === this.core.id) return;
    if (this.core.routes.isSibling(senderId)) return;
    if (
      senderId !== from &&
      senderId !== participantServer(from) &&
      senderId !== this.core.upstream
    )
      return;
    this.core.blobService.noteIngress(senderId, msg);
    const skew = msg.skew ?? 0;
    if (to === this.core.id)
      return this.core.mail.receive(msg, (t) =>
        this.core.timing.toLocalTime(senderId, t + skew)
      );
    // Between: only for our own participants.
    if (
      !this.core.homes.isOwnParticipant(from) &&
      !this.core.homes.isOwnParticipant(to)
    )
      return;
    if (body.k === 'sub') this.mailRelay.note(to, from);
    // (After a sleep, the timer that renews its key may not have run yet.)
    if (
      body.k === 'send' &&
      this.core.homes.isOwnParticipant(from) &&
      this.core.keyBook.stateKey(from)
    )
      this.core.keyBook.sendKeys();
    if (
      this.sendMail(
        { ...msg, skew: this.core.timing.toLocalTime(senderId, skew) },
        senderId
      )
    )
      return;
    const back: MailBody | undefined =
      body.k === 'send'
        ? { k: 'sent', id: body.id, reason: 'unreachable' }
        : body.k === 'sub'
          ? { k: 'off' }
          : undefined;
    if (back) this.sendMail({ t: 'mail', to: from, from: to, box, body: back });
  }

  mailLink(peer: string, up: boolean): void {
    if (this.core.routes.isSibling(peer)) return;
    if (up) this.core.mail.linkUp();
    else this.core.mail.linkDown();
    this.mailRelay.link(
      up,
      (who) => who === peer || participantServer(who) === peer
    );
  }
}
