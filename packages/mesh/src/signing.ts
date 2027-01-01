/**
 * Signed writes: who wrote something is proven by the write itself, whichever
 * way it came (dev-notes/modules/mesh.md, "Signed writes").
 *
 * Every peer, tabs included, has a key pair. A server's public key is named by
 * the grants issued to it (`Grant.key`) or is the one it showed on its link; a
 * tab makes a new pair when it starts, shows the public key to its server, and
 * the server signs a {@link KeyStatement} that says so to everyone else.
 *
 * Keys and signatures are text that names its algorithm (`ed25519:<base64url>`),
 * so another one can be added beside it.
 */
import { ed25519 } from '@noble/curves/ed25519.js';
import { sha256 } from '@noble/hashes/sha2.js';
import { utf8ToBytes } from '@noble/hashes/utils.js';
import { participantServer } from './sync.js';
import type { MailMsg, OpEnvelope } from './wire.js';

/** A key pair as text; the public key is the one to name in a grant. */
export interface KeyPair {
  public: string;
  secret: string;
}

/** A signature algorithm, on raw bytes. A host may pass a faster one of the same
 *  name (`MeshPeerConfig.signatures`), e.g. node:crypto's Ed25519. */
export interface SignatureScheme {
  /** What its keys and signatures start with. */
  alg: string;
  generate(): { public: Uint8Array; secret: Uint8Array };
  sign(message: Uint8Array, secret: Uint8Array): Uint8Array;
  /** False, not an error, for anything that isn't a valid signature. */
  verify(
    signature: Uint8Array,
    message: Uint8Array,
    publicKey: Uint8Array
  ): boolean;
}

/** The default: Ed25519 in JavaScript (`@noble/curves`), as raw 32 byte keys. */
export const ED25519: SignatureScheme = {
  alg: 'ed25519',
  generate: () => {
    const secret = ed25519.utils.randomSecretKey();
    return { secret, public: ed25519.getPublicKey(secret) };
  },
  sign: (message, secret) => ed25519.sign(message, secret),
  verify: (signature, message, key) => ed25519.verify(signature, message, key),
};

/** A server says which key one of its tabs has, and until when. Whoever passes
 *  it on adds nothing: the signature is what counts. */
export interface KeyStatement {
  /** The tab. */
  who: string;
  key: string;
  /** When it was issued and when it ends (ms). What the tab signed until then
   *  stays valid. */
  from: number;
  until: number;
  /** By `participantServer(who)`. */
  sig: string;
}

/** How long a statement counts. Renewed at half of it while the tab is
 *  linked. */
export const STATEMENT_MS = 60 * 60_000;
/** How long a peer keeps an ended one, for writes still on their way. */
const KEEP_ENDED_MS = 24 * STATEMENT_MS;

const toText = (alg: string, bytes: Uint8Array): string => {
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return `${alg}:${btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')}`;
};

const fromText = (text: unknown): { alg: string; bytes: Uint8Array } | null => {
  if (typeof text !== 'string') return null;
  const i = text.indexOf(':');
  if (i <= 0) return null;
  try {
    const s = atob(text.slice(i + 1).replace(/-/g, '+').replace(/_/g, '/'));
    return {
      alg: text.slice(0, i),
      bytes: Uint8Array.from(s, (c) => c.charCodeAt(0)),
    };
  } catch {
    return null;
  }
};

/** JSON with sorted keys: the same text at the signer and at whoever got the
 *  value off the wire. */
export function canonical(x: unknown): string {
  if (x !== null && typeof x === 'object') {
    const json = (x as { toJSON?: () => unknown }).toJSON;
    if (typeof json === 'function') return canonical(json.call(x));
    if (Array.isArray(x)) return `[${x.map(canonical).join(',')}]`;
    const o = x as Record<string, unknown>;
    const parts: string[] = [];
    for (const k of Object.keys(o).sort())
      if (o[k] !== undefined && typeof o[k] !== 'function')
        parts.push(`${JSON.stringify(k)}:${canonical(o[k])}`);
    return `{${parts.join(',')}}`;
  }
  return JSON.stringify(x) ?? 'null';
}

/** What a set of writes is signed as: every field of each that its writer
 *  sent, in order. */
function writeBytes(ops: readonly OpEnvelope[]): Uint8Array {
  const each = ops.map(({ t: _t, ack: _ack, sig: _sig, skew: _skew, ...op }) =>
    canonical(op)
  );
  return sha256(utf8ToBytes(`mesh-write\n${each.join('\n')}`));
}

const mailBytes = ({ to, from, box, body }: MailMsg): Uint8Array =>
  sha256(
    utf8ToBytes(
      `mesh-mail\n${canonical([to, from, box, { ...body, sig: undefined }])}`
    )
  );

const statementBytes = (s: Omit<KeyStatement, 'sig'>): Uint8Array =>
  sha256(
    utf8ToBytes(`mesh-key\n${canonical([s.who, s.key, s.from, s.until])}`)
  );

/** Signs and checks as text, by the algorithm each key names. */
export class Signer {
  private readonly schemes = new Map<string, SignatureScheme>();
  readonly keys: KeyPair;

  constructor(keys?: KeyPair, schemes: readonly SignatureScheme[] = []) {
    for (const s of [ED25519, ...schemes]) this.schemes.set(s.alg, s);
    if (keys) this.keys = keys;
    else {
      const s = schemes[0] ?? ED25519;
      const pair = s.generate();
      this.keys = {
        public: toText(s.alg, pair.public),
        secret: toText(s.alg, pair.secret),
      };
    }
    const secret = fromText(this.keys.secret);
    if (
      !secret ||
      !this.schemes.has(secret.alg) ||
      fromText(this.keys.public)?.alg !== secret.alg
    )
      throw new Error('identity.keys: not a key pair of a known algorithm');
  }

  private sign(bytes: Uint8Array): string {
    const { alg, bytes: secret } = fromText(this.keys.secret)!;
    return toText(alg, this.schemes.get(alg)!.sign(bytes, secret));
  }

  private verify(sig: unknown, bytes: Uint8Array, key: string): boolean {
    const s = fromText(sig);
    const k = fromText(key);
    const scheme = k && this.schemes.get(k.alg);
    if (!s || !scheme || s.alg !== k.alg) return false;
    try {
      return scheme.verify(s.bytes, bytes, k.bytes);
    } catch {
      return false;
    }
  }

  /** Sign `ops`, which go out together, as one: each carries the signature. */
  signWrites(ops: readonly OpEnvelope[]): void {
    if (!ops.length) return;
    const sig = this.sign(writeBytes(ops));
    for (const op of ops) op.sig = sig;
  }

  /** Did the holder of one of `keys` sign `ops` as one? */
  verifyWrites(ops: readonly OpEnvelope[], keys: readonly string[]): boolean {
    const bytes = writeBytes(ops);
    return keys.some((k) => this.verify(ops[0].sig, bytes, k));
  }

  /** Sign a message to a mailbox (mailbox.ts). */
  signMail(msg: MailMsg): void {
    if (msg.body.k === 'send') msg.body.sig = this.sign(mailBytes(msg));
  }

  verifyMail(msg: MailMsg, keys: readonly string[]): boolean {
    const { body } = msg;
    if (body.k !== 'send') return false;
    const bytes = mailBytes(msg);
    return keys.some((k) => this.verify(body.sig, bytes, k));
  }

  state(s: Omit<KeyStatement, 'sig'>): KeyStatement {
    return { ...s, sig: this.sign(statementBytes(s)) };
  }

  verifyStatement(s: KeyStatement, key: string): boolean {
    return this.verify(s.sig, statementBytes(s), key);
  }
}

const isStatement = (s: KeyStatement): boolean =>
  !!s &&
  typeof s === 'object' &&
  typeof s.who === 'string' &&
  participantServer(s.who) !== s.who &&
  typeof s.key === 'string' &&
  Number.isFinite(s.from) &&
  Number.isFinite(s.until) &&
  typeof s.sig === 'string';

/** The keys a peer knows: those shown on its links, and the statements about
 *  other servers' tabs. */
export class KeyRing {
  /** The key each peer showed on its last link. */
  private readonly shown = new Map<string, string>();
  /** Statements by tab, each with the server key it was checked with. */
  private readonly stated = new Map<
    string,
    { s: KeyStatement; by: string }[]
  >();

  constructor(
    private readonly self: string,
    private readonly signer: Signer,
    /** The keys grants name for a peer; they stand over what it shows. */
    private readonly named: (peer: string) => string[],
    private readonly now: () => number
  ) {}

  show(peer: string, key: unknown): void {
    if (typeof key === 'string') this.shown.set(peer, key);
    else this.shown.delete(peer);
  }

  /** The key `peer` showed on its link. */
  shownBy(peer: string): string | undefined {
    return this.shown.get(peer);
  }

  private direct(peer: string): string[] {
    if (peer === this.self) return [this.signer.keys.public];
    const named = this.named(peer);
    if (named.length) return named;
    const shown = this.shown.get(peer);
    return shown === undefined ? [] : [shown];
  }

  /** The keys `who` may have signed a write stamped `t` with. */
  of(who: string, t: number): string[] {
    const direct = this.direct(who);
    const server = participantServer(who);
    // Its own server has its word from the link, and what a grant to itself
    // names stands.
    if (server === who || server === this.self || this.named(who).length)
      return direct;
    const by = this.direct(server);
    return (this.stated.get(who) ?? [])
      .filter((e) => t <= e.s.until && by.includes(e.by))
      .map((e) => e.s.key);
  }

  /** Take a statement, whoever sent it. Returns whether it is news. */
  take(s: KeyStatement): boolean {
    if (!isStatement(s) || s.until < this.now() - KEEP_ENDED_MS) return false;
    const server = participantServer(s.who);
    if (server === this.self) return false;
    const by = this.direct(server).find((k) =>
      this.signer.verifyStatement(s, k)
    );
    if (by === undefined) return false;
    const list = this.stated.get(s.who) ?? [];
    const old = list.find((e) => e.s.key === s.key && e.by === by);
    if (old && old.s.until >= s.until) return false;
    this.stated.set(s.who, [...list.filter((e) => e !== old), { s, by }]);
    return true;
  }

  /** The statements that count now, to pass on. */
  statements(): KeyStatement[] {
    const now = this.now();
    const out: KeyStatement[] = [];
    for (const [who, list] of this.stated) {
      const kept = list.filter((e) => e.s.until >= now - KEEP_ENDED_MS);
      if (!kept.length) this.stated.delete(who);
      else if (kept.length < list.length) this.stated.set(who, kept);
      for (const e of kept) if (e.s.until >= now) out.push(e.s);
    }
    return out;
  }
}
