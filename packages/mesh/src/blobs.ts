/**
 * Content-addressed blob transfer over the mesh.
 *
 * A peer `put`s bytes and from then on serves them by their sha256; another
 * peer `fetch`es a hash from a participant that has it. The receiver pulls:
 * one `meta` request, then `chunk` requests with a few in flight at a time
 * (which is the backpressure — nothing is pushed faster than it is taken).
 * Every request is an ordinary addressed request/reply on `control` in a
 * dedicated collection, so it travels like any other mesh traffic, and is
 * marked bulk (`prefer: 'direct'`): it takes a direct link to the owner when
 * one exists and isn't itself relayed through TURN (siblings.ts), otherwise
 * the servers in between. The assembled bytes are verified against the hash
 * before anything accepts them, so fetching from any peer is safe.
 *
 * Grants: the blob collection (`rtype`, default `_blob`) needs the same rights
 * as any addressed control traffic between the two participants.
 *
 * Chunks travel base64 in the JSON wire format (≈ +33 %); a binary lane is a
 * possible refinement.
 */
import type { Collection } from './collection.js';
import type { MeshPeer } from './peer.js';

/** Where a store keeps blobs (e.g. IndexedDB in a browser). */
export interface BlobCache {
  get(hash: string): Promise<Uint8Array | undefined> | Uint8Array | undefined;
  put(hash: string, bytes: Uint8Array): Promise<void> | void;
}

export interface BlobStoreOptions {
  /** Collection the protocol runs in (default `_blob`). */
  rtype?: string;
  /** Largest blob put, served or fetched (default 64 MiB). */
  maxBytes?: number;
  /** Raw bytes per chunk (default 32 KiB: well under the 64 KiB message
   *  limit some WebRTC stacks have, after base64 and the envelope). */
  chunkBytes?: number;
  /** Chunk requests in flight per fetch (default 8). */
  inFlight?: number;
  /** Per request; a chunk is asked again once before the fetch fails
   *  (default 10 000). */
  timeoutMs?: number;
  /** Persistent storage; blobs are also kept in memory while the store runs
   *  unless this is given. */
  cache?: BlobCache;
}

export interface FetchOptions {
  /** The participant to fetch from. */
  from: string;
  onProgress?: (received: number, total: number) => void;
  signal?: AbortSignal;
}

const HOT_BLOBS = 2;

type Req =
  | { op: 'meta'; hash: string }
  | { op: 'chunk'; hash: string; i: number };
type Res =
  | { size: number; chunk: number }
  | { d: string }
  | { missing: true }
  | { tooLarge: true };

export class BlobError extends Error {
  constructor(
    readonly code:
      | 'missing'
      | 'too-large'
      | 'corrupt'
      | 'unreachable'
      | 'timeout'
      | 'aborted',
    message: string
  ) {
    super(message);
  }
}

export class BlobStore {
  private readonly col: Collection<Record<string, unknown>>;
  private readonly memory = new Map<string, Uint8Array>();
  /** With a cache: the blobs read from it most recently, so serving one
   *  chunk by chunk reads it once, not once per chunk. */
  private readonly hot = new Map<string, Uint8Array>();
  private readonly pending = new Map<string, Promise<Uint8Array>>();
  private readonly off: () => void;
  private readonly maxBytes: number;
  private readonly chunkBytes: number;
  private readonly inFlight: number;
  private readonly timeoutMs: number;

  constructor(
    peer: MeshPeer,
    private readonly opts: BlobStoreOptions = {}
  ) {
    this.maxBytes = opts.maxBytes ?? 64 * 1024 * 1024;
    this.chunkBytes = opts.chunkBytes ?? 32 * 1024;
    this.inFlight = opts.inFlight ?? 8;
    this.timeoutMs = opts.timeoutMs ?? 10_000;
    this.col = peer.collection(opts.rtype ?? '_blob', {
      channels: ['control'],
    });
    this.off = this.col.observe('**', (c) => {
      if (c.channel !== 'control' || !c.request) return;
      void this.serve(c.doc as unknown as Req).then(
        (res) => this.col.reply(c, res),
        () => this.col.reply(c, { missing: true })
      );
    });
  }

  /** Keep `bytes` and serve them; resolves with their sha256 (hex). */
  async put(bytes: Uint8Array): Promise<string> {
    if (bytes.byteLength > this.maxBytes)
      throw new BlobError('too-large', `blob of ${bytes.byteLength} bytes`);
    const hash = await sha256Hex(bytes);
    await this.keep(hash, bytes);
    return hash;
  }

  /** The bytes, if this store has them (no network). */
  async get(hash: string): Promise<Uint8Array | undefined> {
    const mem = this.memory.get(hash) ?? this.hot.get(hash);
    if (mem || !this.opts.cache) return mem;
    const bytes = await this.opts.cache.get(hash);
    if (bytes) {
      this.hot.set(hash, bytes);
      if (this.hot.size > HOT_BLOBS) this.hot.delete(this.hot.keys().next().value!);
    }
    return bytes;
  }

  async has(hash: string): Promise<boolean> {
    return (await this.get(hash)) !== undefined;
  }

  /** The bytes of `hash`: from this store, else fetched from `opts.from`
   *  and kept (and served) from then on. Concurrent fetches share one
   *  transfer. */
  fetch(hash: string, opts: FetchOptions): Promise<Uint8Array> {
    const running = this.pending.get(hash);
    if (running) return running;
    const p = (async () => {
      const have = await this.get(hash);
      if (have) return have;
      const bytes = await this.download(hash, opts);
      await this.keep(hash, bytes);
      return bytes;
    })();
    this.pending.set(hash, p);
    const clear = () => this.pending.delete(hash);
    p.then(clear, clear);
    return p;
  }

  close(): void {
    this.off();
  }

  private async keep(hash: string, bytes: Uint8Array): Promise<void> {
    if (this.opts.cache) await this.opts.cache.put(hash, bytes);
    else this.memory.set(hash, bytes);
  }

  private async serve(req: Req): Promise<Res> {
    const bytes = await this.get(req.hash);
    if (!bytes) return { missing: true };
    if (bytes.byteLength > this.maxBytes) return { tooLarge: true };
    if (req.op === 'meta')
      return { size: bytes.byteLength, chunk: this.chunkBytes };
    const start = req.i * this.chunkBytes;
    return { d: toBase64(bytes.subarray(start, start + this.chunkBytes)) };
  }

  private async ask(hash: string, data: Req, opts: FetchOptions): Promise<Res> {
    for (let attempt = 0; ; attempt++) {
      if (opts.signal?.aborted) throw new BlobError('aborted', 'aborted');
      const out = await this.col.request(hash, data, {
        to: opts.from,
        timeoutMs: this.timeoutMs,
        prefer: 'direct',
      });
      if (out.status === 'replied') return out.data as Res;
      if (out.status === 'unreachable')
        throw new BlobError('unreachable', `${opts.from} is not reachable`);
      if (attempt >= 1)
        throw new BlobError(
          'timeout',
          out.status === 'error' ? out.reason : `no answer from ${opts.from}`
        );
    }
  }

  private async download(hash: string, opts: FetchOptions): Promise<Uint8Array> {
    const meta = await this.ask(hash, { op: 'meta', hash }, opts);
    if ('missing' in meta)
      throw new BlobError('missing', `${opts.from} doesn't have ${hash}`);
    if ('tooLarge' in meta || !('size' in meta) || meta.size > this.maxBytes)
      throw new BlobError('too-large', `${hash} exceeds ${this.maxBytes} bytes`);
    const { size, chunk } = meta;
    const out = new Uint8Array(size);
    const count = Math.ceil(size / chunk);
    let next = 0;
    let received = 0;
    let failed = false;
    opts.onProgress?.(0, size);
    const worker = async () => {
      while (next < count && !failed) {
        const i = next++;
        const res = await this.ask(hash, { op: 'chunk', hash, i }, opts);
        if (!('d' in res))
          throw new BlobError('missing', `${opts.from} lost ${hash}`);
        const part = fromBase64(res.d);
        const at = i * chunk;
        if (part.byteLength !== Math.min(chunk, size - at))
          throw new BlobError('corrupt', `chunk ${i} of ${hash} has the wrong size`);
        out.set(part, at);
        received += part.byteLength;
        opts.onProgress?.(received, size);
      }
    };
    await Promise.all(
      Array.from({ length: Math.min(this.inFlight, count) }, () =>
        worker().catch((e) => {
          failed = true;
          throw e;
        })
      )
    );
    if ((await sha256Hex(out)) !== hash)
      throw new BlobError('corrupt', `${opts.from} sent bytes that aren't ${hash}`);
    return out;
  }
}

// --- encoding -----------------------------------------------------------------------

function toBase64(bytes: Uint8Array): string {
  let s = '';
  for (let i = 0; i < bytes.length; i += 0x8000)
    s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}

function fromBase64(b64: string): Uint8Array {
  const s = atob(b64);
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}

/** sha256 as hex: WebCrypto where there is one (secure contexts, Node), a
 *  plain implementation otherwise (a page served over plain http on a LAN). */
export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  // Typed by hand: the core builds without the DOM lib.
  const subtle = (
    globalThis as {
      crypto?: {
        subtle?: {
          digest(alg: string, data: Uint8Array): Promise<ArrayBuffer>;
        };
      };
    }
  ).crypto?.subtle;
  const digest = subtle
    ? new Uint8Array(await subtle.digest('SHA-256', bytes))
    : sha256(bytes);
  let hex = '';
  for (const b of digest) hex += b.toString(16).padStart(2, '0');
  return hex;
}

const K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
  0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
  0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
  0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
  0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
  0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
  0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

function sha256(msg: Uint8Array): Uint8Array {
  const len = msg.length;
  const padded = new Uint8Array(((len + 9 + 63) >> 6) << 6);
  padded.set(msg);
  padded[len] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(len / 0x20000000));
  view.setUint32(padded.length - 4, (len << 3) >>> 0);
  const h = new Uint32Array([
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c,
    0x1f83d9ab, 0x5be0cd19,
  ]);
  const w = new Uint32Array(64);
  const rotr = (x: number, n: number) => (x >>> n) | (x << (32 - n));
  for (let off = 0; off < padded.length; off += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getUint32(off + i * 4);
    for (let i = 16; i < 64; i++) {
      const s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, hh] = h;
    for (let i = 0; i < 64; i++) {
      const S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      const t1 = (hh + S1 + ((e & f) ^ (~e & g)) + K[i] + w[i]) >>> 0;
      const S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      const t2 = (S0 + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      hh = g;
      g = f;
      f = e;
      e = (d + t1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (t1 + t2) >>> 0;
    }
    h[0] += a;
    h[1] += b;
    h[2] += c;
    h[3] += d;
    h[4] += e;
    h[5] += f;
    h[6] += g;
    h[7] += hh;
  }
  const out = new Uint8Array(32);
  const ov = new DataView(out.buffer);
  for (let i = 0; i < 8; i++) ov.setUint32(i * 4, h[i]);
  return out;
}
