import type { LocalWrite } from '../collection.js';
import { type HLC, participantServer } from '../sync.js';
import type { DocOp, MeshMessage, OpEnvelope, SubScope } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection } from './types.js';

/** Who gets a write, and what of it leaves for whom. */
export class Routing {
  constructor(private readonly core: Core) {}

  /** Subscribers whose interest covers document (col, id); with `layer` (a
   *  layer's channel), that too. */
  recipients(col: AnyCollection, id: string, layer?: string): string[] {
    const out: string[] = [];
    if (this.core.layering.isLocal(col, id)) return out;
    for (const [peerId, subs] of this.core.serving.inSubs) {
      if (!this.core.links.has(peerId)) continue;
      for (const s of subs) {
        if (layer !== undefined && !this.channelOk(s.sub, layer)) continue;
        if (this.core.selects(s.sub, col.rtype, id)) {
          out.push(peerId);
          break;
        }
      }
    }
    return out;
  }

  /** The subscribers that are served document (col, id) as it sits now. */
  holders(col: AnyCollection, id: string): string[] {
    return this.recipients(col, id).filter((p) =>
      this.core.access.readable(p, col.rtype, id)
    );
  }

  /** Who gets `env`: `pre` (worked out before it applied) for a removal; for
   *  a move those of `pre` whose interest still covers the document (who
   *  gains or loses it hears otherwise, see serveMoved); else whose interest
   *  covers it now. */
  private targetsOf(
    col: AnyCollection,
    env: OpEnvelope,
    pre: string[] | undefined
  ): Set<string> {
    if (pre && env.op !== 'move') return new Set(pre);
    const now = this.recipients(
      col,
      env.id,
      env.op === 'layer' || !env.v ? env.ch : undefined
    );
    return new Set(pre ? now.filter((p) => pre.includes(p)) : now);
  }

  /** Fan a locally-originated env out: interested subscribers, plus the
   *  next hop toward whoever decides the write. `decider` is worked out by
   *  the caller before the write applied (a remove's place is gone after). */
  fanout(
    col: AnyCollection,
    env: OpEnvelope,
    preRecipients: string[] | undefined,
    decider: string
  ): void {
    const targets = this.targetsOf(col, env, preRecipients);
    const hop = this.core.homes.hopToward(decider);
    if (hop) {
      targets.add(hop);
      this.towardDecider.set(env, hop);
    }
    this.deliver(env, targets);
  }

  /** A stamped write on its way to whoever decides it, and the hop it takes.
   *  It was cleared against our grants before it applied (writeStamped). The
   *  index has changed since, though: a write that moves the document out of
   *  the granted root no longer passes the grant check in egress, and would
   *  be dropped silently, so the writer would see it reverted after the ack
   *  timeout, never the decider's verdict. Toward the decider it goes whole,
   *  and the decider decides. */
  readonly towardDecider = new WeakMap<OpEnvelope, string>();

  /** Forward a remote env onward: to our other subscribers and, for a
   *  stamped write, on toward whoever decides it (`decider`, worked out
   *  before the write applied; undefined: not passed on). */
  relay(
    col: AnyCollection,
    env: OpEnvelope,
    senderId: string,
    preRecipients: string[] | undefined,
    decider: string | undefined
  ): void {
    // An endpoint (a tab) forwards nothing: a direct subscriber gets from it
    // only what it authors.
    if (this.core.upstream) return;
    const targets = this.targetsOf(col, env, preRecipients);
    // A write whose home is elsewhere goes on toward it.
    if (env.v && decider !== undefined) {
      const hop = this.core.homes.hopToward(decider, senderId);
      // Its writer didn't sign it for us to pass on: its home takes it from
      // the writer only (and says so, if it was asked).
      const signed =
        env.origin === this.core.id ||
        !!env.ack ||
        !this.core.keyBook.isSigned(env) ||
        !!this.core.keyBook.asSent.get(env)?.sig;
      if (hop && signed) {
        targets.add(hop);
        this.towardDecider.set(env, hop);
      }
    }
    targets.delete(senderId);
    targets.delete(env.origin);
    // Send once per path: a recipient that reaches the origin directly
    // already has this lossy op first-hand. Reliable traffic is still
    // relayed — it is the path that survives a direct link dropping silently.
    if (this.core.layering.isLossy(env))
      for (const t of [...targets])
        if (this.core.linking.directLinks.get(t)?.has(env.origin))
          targets.delete(t);
    if (this.core.linking.isDirect(env))
      for (const t of targets) this.core.linking.noteRelay(env.origin, t);
    this.deliver(env, targets);
  }

  deliver(env: OpEnvelope, targets: Set<string>): void {
    const lossy = this.core.layering.isLossy(env);
    // Before it goes to anyone: what was sent is not to change (encode).
    if (!(this.core.sets.txOut && env.v))
      for (const t of targets) this.core.keyBook.signMine([env], t);
    for (const t of targets) {
      if (t === this.core.id) continue;
      if (this.core.linking.isDirect(env))
        this.core.linking.noteSiblingTraffic(t);
      // Inside a tx scope, stamped ops wait to go out together.
      if (this.core.sets.txOut && env.v) {
        const list = this.core.sets.txOut.get(t);
        if (list) list.push(env);
        else this.core.sets.txOut.set(t, [env]);
      } else this.transmit(t, env, lossy);
    }
  }
  readonly forReaders = new WeakMap<OpEnvelope, OpEnvelope>();

  /** What we send again for one of our participants (sendAgain): put together
   *  from several of its writes, so we sign it. */
  readonly again = new WeakSet<OpEnvelope>();

  transmit(peerId: string, msg: MeshMessage, lossy = false): void {
    const link = this.core.links.get(peerId);
    if (!link) return;
    const out = this.egress(peerId, msg);
    if (!out) return;
    if (!lossy) this.core.blobService.noteEgress(peerId, out);
    this.core.unitLegs.tellParents(peerId, out);
    const framed = link.sendFrame && this.core.shapes.encode(peerId, out);
    if (framed) {
      if (framed.shape) link.send(framed.shape);
      link.sendFrame!(framed.frame, lossy);
    } else if (lossy && link.sendLossy) link.sendLossy(out);
    else link.send(out);
  }

  /** What `peerId` may receive of `msg`, or null for nothing. */
  private egress(peerId: string, msg: MeshMessage): MeshMessage | null {
    if (this.core.routes.isSibling(peerId)) {
      const m = this.core.linking.directOnly(msg);
      if (!m) return null;
      msg = m;
    }
    switch (msg.t) {
      case 'op':
        if (this.core.channels.get(msg.ch)?.local) return null;
        // A write goes to whoever let us make it (or on toward whoever
        // decides it, see towardDecider); everything else to those who may
        // read the document.
        if (this.towardDecider.get(msg) === peerId)
          return this.core.keyBook.asSent.get(msg) ?? msg;
        // Only the decider is asked for a verdict, and checks who asks.
        if (msg.ack || msg.sig) msg = this.core.keyBook.unsigned(msg);
        {
          const layer = msg.op === 'layer' ? msg.ch : undefined;
          return this.core.access.grantorOfWrite(
            peerId,
            msg.rtype,
            msg.id,
            layer
          ) || this.core.access.readable(peerId, msg.rtype, msg.id, layer)
            ? msg
            : null;
        }
      case 'tx': {
        // Each op as it would travel alone; what is left of the set goes.
        const ops: OpEnvelope[] = [];
        for (const op of msg.ops) {
          const out = this.egress(peerId, op) as OpEnvelope | null;
          if (out) ops.push(out);
        }
        if (ops.length === 0) return null;
        if (ops.length === 1) return ops[0];
        return { ...msg, ops };
      }
      case 'sub_ok': {
        const docs = msg.docs.filter((d) =>
          this.core.access.readable(peerId, d.rtype, d.id)
        );
        const tombstones = msg.tombstones.filter((t) =>
          this.core.access.readable(peerId, t.rtype, t.id)
        );
        return { ...msg, docs, tombstones };
      }
      case 'ack': {
        if (msg.back)
          msg = {
            ...msg,
            // What came back somewhere it isn't served, it doesn't get.
            back: msg.back.filter((d) => {
              const col = this.core.collections.get(d.rtype);
              return (
                col &&
                this.core.access.readable(peerId, d.rtype, d.id) &&
                (!this.core.serving.inSubs.has(peerId) ||
                  !col.replica.has(d.id) ||
                  this.holders(col, d.id).includes(peerId))
              );
            }),
          };
        if (msg.value === undefined) return msg;
        // A rejected writer must not learn a value it cannot read.
        return msg.rtype !== undefined &&
          msg.id !== undefined &&
          this.core.access.readable(peerId, msg.rtype, msg.id)
          ? msg
          : {
              ...msg,
              value: undefined,
              v: undefined,
              paths: undefined,
              at: undefined,
              ch: undefined,
              by: undefined,
            };
      }
      default:
        return msg;
    }
  }

  /** Does `sub` ask for what is on `channel` beside the documents themselves
   *  (a layer)? The documents it always gets. */
  channelOk(sub: SubScope, channel: string): boolean {
    const selected = sub.channels;
    return !selected?.length || selected.includes(channel);
  }

  /** Op envelope for relaying one snapshot-applied doc/tombstone onward. */
  snapshotEnv(
    col: AnyCollection,
    op: DocOp,
    id: string,
    data: unknown,
    v: HLC,
    origin: string
  ): OpEnvelope {
    return {
      t: 'op',
      rtype: col.rtype,
      op,
      id,
      data,
      v,
      origin,
      by: op === 'upsert' ? col.replica.creatorOf(id)?.by : undefined,
      ch: col.baseOf(id),
    };
  }

  envelope(
    col: AnyCollection,
    w: LocalWrite,
    v: HLC | undefined,
    opId?: string
  ): OpEnvelope {
    return {
      t: 'op',
      rtype: col.rtype,
      op: w.op,
      id: w.id,
      path: w.path,
      data: w.op === 'remove' || w.op === 'move' ? undefined : w.data,
      v,
      at: w.place,
      origin: this.core.id,
      ch: w.channel,
      ack: opId,
    };
  }

  //
  // The routing seam: `nextHop` is where a destination participant becomes a
  // link. Today that is the participant itself, else its server, else our
  // upstream server; direct links (principle 8) slot in here without changing callers.

  nextHop(to: string, exclude?: string): string | undefined {
    for (const c of [to, participantServer(to), this.core.upstream])
      if (c && c !== exclude && c !== this.core.id && this.core.links.has(c)) {
        // A sibling's link only while it beats the relay (siblings.ts).
        if (
          c === to &&
          this.core.routes.isSibling(to) &&
          !this.core.routes.prefers(to)
        )
          continue;
        return c;
      }
    return undefined;
  }

  sendTo(peerId: string, msg: MeshMessage): void {
    this.transmit(peerId, msg);
  }
}
