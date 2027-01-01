import { GRANT_RTYPE } from '../grant.js';
import { type KeyStatement, STATEMENT_MS } from '../signing.js';
import { isClientParticipant, participantServer } from '../sync.js';
import type { OpEnvelope } from '../wire.js';
import type { Core } from './core.js';

/** Keys of other peers, and the signatures of what they write (signing.ts). */
export class Keys {
  constructor(private readonly core: Core) {}

  /** On a server: what it states about its tabs' keys, by tab; those of tabs
   *  that are gone until they end. */
  private readonly keyStated = new Map<string, KeyStatement>();
  /** Which statements each linked peer was sent, by signature. */
  readonly keysSent = new Map<string, Set<string>>();
  keyTimer: ReturnType<typeof setInterval> | undefined;
  /** A write passed on toward its home → as its writer signed it. */
  readonly asSent = new WeakMap<OpEnvelope, OpEnvelope>();

  /** Does its writer sign `env`? All but the values of a channel that says
   *  otherwise: what moves or goes may have been saved since, whatever
   *  channel its writer had it on. */
  isSigned(env: OpEnvelope): boolean {
    return (
      env.ack !== undefined ||
      !(this.core.linking.isValue(env) || env.op === 'layer') ||
      !!this.core.channels.get(env.ch)?.signed
    );
  }

  /** Does `env`, a write that nobody answers, count from `sender`: is it shown
   *  who wrote it, if it is to our home, or may `sender` say it? */
  isProven(sender: string, env: OpEnvelope): boolean {
    if (this.core.routes.isSibling(sender)) return true;
    const mine = this.core.homes.homeKey(env.rtype, env.id) === this.core.id;
    if (!mine) return this.core.access.maySay(sender, env);
    return !this.isSigned(env) || this.unproven([env]) === undefined;
  }

  //
  // What proves who wrote something (signing.ts). A server states which keys
  // its tabs have; statements go ahead of what the tabs write, over the same
  // links.

  /** The keys the grants for `peer` name: those issued here, and on a tab its
   *  server's. */
  namedKeys(peer: string): string[] {
    const delegated = this.core.upstream
      ? (this.core.access.received.get(this.core.upstream) ?? []).filter(
          (g) => g.kind === 'delegated'
        )
      : [];
    return [
      ...new Set(
        [...this.core.grantStore.list(), ...delegated].flatMap((g) =>
          g.grantee === peer && g.key !== undefined ? [g.key] : []
        )
      ),
    ];
  }

  /** Write the key a server shows on its link into the grants for it that name
   *  none: from its first direct link on, it is known by that key. One that
   *  another grant for it contradicts isn't taken. */
  pinKeys(): void {
    for (const g of this.core.grantStore.list()) {
      const { grantee } = g;
      if (
        g.key !== undefined ||
        this.core.grantStore.isDerived(g.id) ||
        grantee === this.core.upstream ||
        isClientParticipant(grantee) ||
        !this.core.links.has(grantee)
      )
        continue;
      const key = this.core.keyRing.shownBy(grantee);
      const named = this.namedKeys(grantee);
      if (key === undefined || (named.length && !named.includes(key))) continue;
      this.core.collection(GRANT_RTYPE).set(g.id, 'key', key, { undo: false });
    }
  }

  /** State which key our tab `tab` has, if that is due: it is new, or the last
   *  statement is half over. Returns whether it did. */
  stateKey(tab: string): boolean {
    const key = this.core.keyRing.shownBy(tab);
    if (key === undefined) return false;
    const from = this.core.now();
    const had = this.keyStated.get(tab);
    if (had?.key === key && had.until - from > STATEMENT_MS / 2) return false;
    this.keyStated.set(
      tab,
      this.core.signer.state({
        who: tab,
        key,
        from,
        until: from + STATEMENT_MS,
      })
    );
    if (this.keyTimer === undefined) {
      this.keyTimer = setInterval(() => this.renewKeys(), STATEMENT_MS / 4);
      (this.keyTimer as { unref?: () => void }).unref?.();
    }
    return true;
  }

  renewKeys(): void {
    for (const tab of this.core.linking.ownParticipants()) this.stateKey(tab);
    this.sendKeys();
  }

  /** Tell each linked peer the statements it needs and hasn't had. */
  sendKeys(): void {
    const now = this.core.now();
    for (const [tab, s] of this.keyStated)
      if (s.until < now) this.keyStated.delete(tab);
    const mine = [...this.keyStated.values()];
    let all: KeyStatement[] | undefined;
    for (const peer of this.core.links.keys()) {
      if (peer === this.core.upstream) continue;
      let due: KeyStatement[];
      if (this.core.upstream)
        due = (all ??= this.core.keyRing.statements()).filter(
          (s) => s.who === this.core.id
        );
      else if (this.core.homes.isOwnParticipant(peer))
        due = [...mine, ...(all ??= this.core.keyRing.statements())];
      else due = this.core.linking.sharesWith(peer) ? mine : [];
      let sent = this.keysSent.get(peer);
      if (!sent) this.keysSent.set(peer, (sent = new Set()));
      const keys = due.filter((s) => !sent.has(s.sig));
      if (!keys.length) continue;
      for (const s of keys) sent.add(s.sig);
      this.core.routing.transmit(peer, { t: 'keys', keys });
    }
  }

  handleKeys(keys: KeyStatement[]): void {
    if (!Array.isArray(keys)) return;
    let news = false;
    for (const s of keys) if (this.core.keyRing.take(s)) news = true;
    if (news) this.sendKeys();
  }

  /** Why the writes `ops` of an incoming set can't be from whom they say, if
   *  so: this peer, their home, checks each one's signature with a key it
   *  knows of its writer. */
  unproven(ops: readonly OpEnvelope[]): string | undefined {
    const sets = new Map<string, OpEnvelope[]>();
    for (const op of ops) {
      if (typeof op.sig !== 'string') return 'unsigned';
      const set = sets.get(op.sig);
      if (set) set.push(op);
      else sets.set(op.sig, [op]);
    }
    for (const set of sets.values()) {
      const { origin } = set[0];
      if (set.some((op) => op.origin !== origin)) return 'bad-signature';
      const last = Math.max(...set.map((op) => op.v!.t));
      const keys = this.core.keyRing.of(origin, last);
      // For values that aren't saved, a server may sign for its tabs
      // (sendAgain): it is who says which keys they have.
      if (
        set.every(
          (op) =>
            (this.core.linking.isValue(op) || op.op === 'layer') &&
            !this.core.channels.get(op.ch)?.persisted
        )
      )
        keys.push(...this.core.keyRing.of(participantServer(origin), last));
      if (!keys.length) return `unknown-key: '${origin}'`;
      if (!this.core.signer.verifyWrites(set, keys)) return 'bad-signature';
    }
    return undefined;
  }

  /** `op` for those who only read it. One for all of them, so it is turned into
   *  text once (encode). */
  unsigned(op: OpEnvelope): OpEnvelope {
    let out = this.core.routing.forReaders.get(op);
    if (!out) {
      out = { ...op, ack: undefined, sig: undefined, skew: undefined };
      this.core.routing.forReaders.set(op, out);
    }
    return out;
  }

  /** Sign those of `ops` that are writes of ours `peer` takes to their home:
   *  the ones that want an ack as one, for they count as one. Each other one
   *  alone, since each may be passed on alone. */
  signMine(ops: readonly OpEnvelope[], peer: string): void {
    const mine = ops.filter(
      (op) =>
        (op.origin === this.core.id || this.core.routing.again.has(op)) &&
        op.sig === undefined &&
        this.core.routing.towardDecider.get(op) === peer &&
        this.isSigned(op)
    );
    this.core.signer.signWrites(mine.filter((op) => op.ack !== undefined));
    for (const op of mine)
      if (!op.ack && op.v) this.core.signer.signWrites([op]);
  }
}
