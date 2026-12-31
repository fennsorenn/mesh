/**
 * Blobs: a content-addressed byte store on the mesh links (mesh-sole-channel
 * W5; plans: dev-notes/plans/mesh-blobs.md, streaming:
 * dev-notes/plans/project-export-import.md Part 1).
 *
 * A document refers to bytes with a {@link BlobRef} value anywhere in it:
 * `{ $blob: <sha256 hex>, mime, size }`. Whoever holds the bytes keeps them in
 * a {@link BlobStore}; a peer that received a reference fetches them by hash.
 *
 * Access is derived at egress (decided by the user, 2026-12-07): when this peer
 * sends a peer a message whose projected content references a blob, that peer
 * may fetch it. For a document on a retained channel the right lasts while the
 * peer can still read that document; for a message to a mailbox
 * it lasts {@link UNRETAINED_ACCESS_MS}.
 *
 * A peer fetches from the peers that sent it a reference (most recent first),
 * then from its own server. A peer asked for a blob it does not hold fetches it
 * from its own sources first and passes each chunk on as it arrives
 * (pull-through, streamed since 0.3.0 when the store's writer can read back
 * what it wrote), so bytes only ever pass the two endpoints' servers, as
 * subscriptions do. Requesters of one blob share one such fetch.
 *
 * Streaming (user decision 2026-12-13): blobs may be large (up to
 * {@link MAX_BLOB_BYTES}, configurable). Nothing holds a whole blob in memory
 * on the way: the store is ranged (`read(offset, length)`) and written through
 * a {@link BlobWriter}, the hash is computed incrementally, and the receiver
 * hands out credit (`blob_get.window`, `blob_more.upTo`) so the sender never
 * queues more than a window of chunks. A receiver that sends no `window` (an
 * older peer) gets every chunk at once, as before.
 *
 * Wire: `blob_get` / `blob_more` / `blob_cancel` / `blob_err` are ordinary JSON
 * messages; the bytes travel as binary frames
 * (`[u32 header length][JSON header][payload]`), chunked under the 64 KB WebRTC
 * message limit. A blob is checked against its hash before it is committed to
 * the store or handed out.
 */
import { sha256 } from '@noble/hashes/sha2.js';
import { bytesToHex } from '@noble/hashes/utils.js';
import type {
  BlobCancelMsg,
  BlobErrMsg,
  BlobGetMsg,
  BlobMoreMsg,
  MeshMessage,
} from './wire.js';
import type { NodeRef } from './sync.js';
import { encode } from './wire.js';

/** A reference to bytes, as it appears inside a document. */
export interface BlobRef {
  /** sha256 of the bytes, lowercase hex. */
  $blob: string;
  mime: string;
  size: number;
}

/** How long a peer may fetch a blob it was sent in a message to a mailbox. */
export const UNRETAINED_ACCESS_MS = 10 * 60 * 1000;
/** Default lifetime of a blob put without a `ttlMs`, and of a fetched copy. */
export const DEFAULT_BLOB_TTL_MS = 10 * 60 * 1000;
/** Default largest blob the mesh moves (4 GiB; user decision 2026-12-13).
 *  Configurable per peer (`MeshPeerConfig.maxBlobBytes`). */
export const MAX_BLOB_BYTES = 4 * 1024 * 1024 * 1024;
/** Largest blob `fetch()` hands back as one byte array; bigger ones are read
 *  in ranges after `ensure()`. */
export const MAX_INLINE_BLOB_BYTES = 256 * 1024 * 1024;
/** Payload bytes per frame: the frame (plus its small header) stays well under
 *  the 64 KB SCTP message limit of a WebRTC data channel. */
export const BLOB_CHUNK_BYTES = 32 * 1024;
/** Chunks a receiver lets the sender have in flight (2 MB). */
export const BLOB_WINDOW_CHUNKS = 64;
/** A fetch fails over to the next source when nothing arrived for this long. */
export const BLOB_IDLE_TIMEOUT_MS = 15_000;
/** Bytes read from the store per read while serving or putting a stream. */
const READ_BLOCK_BYTES = 1024 * 1024;

const HASH_RE = /^[0-9a-f]{64}$/;

export function isBlobRef(v: unknown): v is BlobRef {
  if (!v || typeof v !== 'object') return false;
  const r = v as Record<string, unknown>;
  return (
    typeof r.$blob === 'string' &&
    HASH_RE.test(r.$blob) &&
    typeof r.mime === 'string' &&
    typeof r.size === 'number'
  );
}

/** Every blob reference inside `value`, by hash. */
export function collectBlobRefs(
  value: unknown,
  out: Map<string, BlobRef> = new Map(),
  depth = 0
): Map<string, BlobRef> {
  if (depth > 32 || !value || typeof value !== 'object') return out;
  if (isBlobRef(value)) {
    out.set(value.$blob, value);
    return out;
  }
  if (Array.isArray(value)) {
    for (const v of value) collectBlobRefs(v, out, depth + 1);
    return out;
  }
  for (const v of Object.values(value)) collectBlobRefs(v, out, depth + 1);
  return out;
}

export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest(
    'SHA-256',
    bytes as Uint8Array<ArrayBuffer>
  );
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

// --- hashing -----------------------------------------------------------------------

/** An incremental SHA-256. */
export interface Hasher {
  update(bytes: Uint8Array): void;
  /** Lowercase hex; the hasher is spent afterwards. */
  digestHex(): string;
}

/** The portable incremental SHA-256 (`@noble/hashes`, user decision
 *  2026-12-13). Node hosts may pass a faster one (`MeshPeerConfig.hasher`). */
export function createSha256(): Hasher {
  const h = sha256.create();
  return {
    update: (b) => void h.update(b),
    digestHex: () => bytesToHex(h.digest()),
  };
}

// --- frames ------------------------------------------------------------------------

export interface BlobChunkHeader {
  t: 'blob_chunk';
  /** The request this answers. */
  rid: string;
  /** Chunk index, 0-based, counted from the start of the blob; `n` chunks in
   *  all. */
  i: number;
  n: number;
  size: number;
  mime: string;
}

const enc = new TextEncoder();
const dec = new TextDecoder();

/** `[u32 BE header length][header JSON][payload]`. */
export function encodeFrame(header: object, payload: Uint8Array): Uint8Array {
  const h = enc.encode(JSON.stringify(header));
  const out = new Uint8Array(4 + h.length + payload.length);
  new DataView(out.buffer).setUint32(0, h.length);
  out.set(h, 4);
  out.set(payload, 4 + h.length);
  return out;
}

export function decodeFrame(
  frame: Uint8Array
): { header: Record<string, unknown>; payload: Uint8Array } | null {
  if (frame.length < 4) return null;
  const len = new DataView(
    frame.buffer,
    frame.byteOffset,
    frame.byteLength
  ).getUint32(0);
  if (4 + len > frame.length) return null;
  try {
    const header = JSON.parse(dec.decode(frame.subarray(4, 4 + len)));
    if (!header || typeof header !== 'object') return null;
    return { header, payload: frame.subarray(4 + len) };
  } catch {
    return null;
  }
}

// --- store -------------------------------------------------------------------------

/** A whole blob in memory (`fetch()`'s answer). */
export interface StoredBlob {
  bytes: Uint8Array;
  mime: string;
}

export interface BlobStat {
  size: number;
  mime: string;
}

/** Ranged bytes of known length: what `putStream` reads from. */
export interface BlobSource {
  size: number;
  read(offset: number, length: number): Promise<Uint8Array>;
}

/** Streams one incoming blob into a store. Nothing is visible under a hash
 *  before `commit`. */
export interface BlobWriter {
  write(chunk: Uint8Array): Promise<void>;
  /** Bytes `[offset, offset + length)` of what was written so far (clipped).
   *  Optional: with it, a peer passes a blob on while it is still arriving
   *  (pull-through); without it, those requesters wait for the commit. */
  read?(offset: number, length: number): Promise<Uint8Array>;
  /** Make the written bytes readable under `hash` (the caller verified it). */
  commit(hash: string, ttlMs: number): Promise<void>;
  abort(): void;
}

/** Where a peer keeps the bytes it holds. */
export interface BlobStore {
  /** Size and type, if held (counts as a use for eviction). */
  stat(hash: string): BlobStat | undefined;
  /** Bytes `[offset, offset + length)` (clipped to the blob); rejects when
   *  the blob is not (or no longer) held. */
  read(hash: string, offset: number, length: number): Promise<Uint8Array>;
  /** Keep a small blob that is already in memory. Putting a held hash again
   *  only extends its lifetime. */
  put(hash: string, bytes: Uint8Array, mime: string, ttlMs: number): void;
  /** Start receiving a blob of `size` bytes. Throws
   *  `BlobError('too_large')` when the store has no room for it. */
  writer(size: number, mime: string): BlobWriter;
  /** Which blobs saved document `doc` of this peer's home refers to, all of
   *  them, held already or not; none: it doesn't any more, or was removed.
   *  Said whenever that changes, and when `doc` is loaded, but not when it is
   *  only unloaded. Keep a blob as long as some document refers to it, then for
   *  its lifetime as any other. A store that outlasts the process keeps this
   *  too: after a restart it hears of a document only once that is loaded.
   *  Without it, what documents refer to ends like anything else. */
  refer?(doc: NodeRef, hashes: readonly string[]): void;
}

/** A source over a `Blob` / `File` (browser or Node ≥ 18); slices are read
 *  lazily, so a picked file is never loaded whole. */
export function blobSource(blob: Blob): BlobSource {
  return {
    size: blob.size,
    read: async (o, l) =>
      new Uint8Array(await blob.slice(o, o + l).arrayBuffer()),
  };
}

/** A source over bytes already in memory. */
export function bytesSource(bytes: Uint8Array): BlobSource {
  return {
    size: bytes.length,
    read: async (o, l) => bytes.subarray(o, o + l),
  };
}

/** Shared LRU / TTL bookkeeping of the stores (the backend's disk store
 *  extends it too). What a document refers to neither ends nor counts toward
 *  `maxBytes`. */
export abstract class LruStore<E extends { size: number; mime: string }> {
  protected readonly entries = new Map<string, E & { expiresAt: number }>();
  protected bytes = 0;
  /** By document id, the blobs it refers to; by blob, how many refer to it. */
  private readonly referred = new Map<string, ReadonlySet<string>>();
  private readonly kept = new Map<string, number>();
  /** Bytes promised to writers that have not committed yet. */
  protected reserved = 0;

  constructor(
    protected readonly maxBytes: number,
    protected readonly now: () => number
  ) {}

  refer({ id }: NodeRef, hashes: readonly string[]): void {
    const had = this.referred.get(id) ?? new Set();
    const now = new Set(hashes);
    if (now.size) this.referred.set(id, now);
    else this.referred.delete(id);
    for (const h of now) if (!had.has(h)) this.kept.set(h, (this.kept.get(h) ?? 0) + 1);
    for (const h of had) {
      if (now.has(h)) continue;
      const n = this.kept.get(h)! - 1;
      if (n) this.kept.set(h, n);
      else {
        this.kept.delete(h);
        this.extend(h, DEFAULT_BLOB_TTL_MS);
      }
    }
  }

  stat(hash: string): BlobStat | undefined {
    const e = this.use(hash);
    return e ? { size: e.size, mime: e.mime } : undefined;
  }

  /** Bytes held (tests / status). */
  size(): number {
    return this.bytes;
  }

  protected use(hash: string): (E & { expiresAt: number }) | undefined {
    this.sweep();
    const e = this.entries.get(hash);
    if (!e) return undefined;
    // Map order is recency.
    this.entries.delete(hash);
    this.entries.set(hash, e);
    return e;
  }

  /** True when the hash was held (its lifetime is extended). */
  protected extend(hash: string, ttlMs: number): boolean {
    const had = this.entries.get(hash);
    if (!had) return false;
    this.entries.delete(hash);
    had.expiresAt = Math.max(had.expiresAt, this.now() + ttlMs);
    this.entries.set(hash, had);
    return true;
  }

  protected add(hash: string, e: E, ttlMs: number): void {
    this.entries.set(hash, { ...e, expiresAt: this.now() + ttlMs });
    this.bytes += e.size;
    this.sweep();
    this.evict(hash);
  }

  protected reserve(size: number): void {
    if (size > this.maxBytes) throw new BlobError('too_large');
    this.reserved += size;
    this.evict();
  }

  protected release(size: number): void {
    this.reserved = Math.max(0, this.reserved - size);
  }

  private evict(keep?: string): void {
    let over = this.bytes + this.reserved - this.maxBytes;
    if (over <= 0) return;
    for (const h of this.kept.keys()) over -= this.entries.get(h)?.size ?? 0;
    for (const [h, e] of this.entries) {
      if (over <= 0) break;
      if (h === keep || this.kept.has(h)) continue;
      over -= e.size;
      this.drop(h, e);
    }
  }

  private sweep(): void {
    const now = this.now();
    for (const [h, e] of this.entries)
      if (e.expiresAt <= now && !this.kept.has(h)) this.drop(h, e);
  }

  private drop(hash: string, e: E): void {
    this.entries.delete(hash);
    this.bytes -= e.size;
    this.dropped(hash, e);
  }

  /** An entry left the store (expired or evicted). */
  protected dropped(_hash: string, _e: E): void {}
}

/** In-memory store: entries expire after their TTL; past `maxBytes` the
 *  least recently used go first. The default store, meant for small blobs. */
export class MemoryBlobStore
  extends LruStore<{ size: number; mime: string; bytes: Uint8Array }>
  implements BlobStore
{
  constructor(
    maxBytes = 256 * 1024 * 1024,
    now: () => number = () => Date.now()
  ) {
    super(maxBytes, now);
  }

  async read(hash: string, offset: number, length: number) {
    const e = this.use(hash);
    if (!e) throw new BlobError('not_found');
    return e.bytes.subarray(offset, offset + length);
  }

  put(hash: string, bytes: Uint8Array, mime: string, ttlMs: number): void {
    if (this.extend(hash, ttlMs)) return;
    this.add(hash, { size: bytes.length, mime, bytes }, ttlMs);
  }

  writer(size: number, mime: string): BlobWriter {
    this.reserve(size);
    const buf = new Uint8Array(size);
    let off = 0;
    let open = true;
    const close = () => {
      if (open) this.release(size);
      open = false;
    };
    return {
      write: async (c) => {
        if (off + c.length > size) throw new BlobError('corrupt');
        buf.set(c, off);
        off += c.length;
      },
      read: async (o, l) => buf.slice(o, Math.min(o + l, off)),
      commit: async (hash, ttlMs) => {
        close();
        this.put(hash, buf, mime, ttlMs);
      },
      abort: close,
    };
  }
}

/** Store of `Blob` objects, for browsers (user decision 2026-12-13): the
 *  browser keeps large Blobs on disk by itself, and a picked `File` can be
 *  held without copying (`putBlob`). Entries are gone when the page goes,
 *  which suits one-off transfers. */
export class BlobObjectStore
  extends LruStore<{ size: number; mime: string; blob: Blob }>
  implements BlobStore
{
  /** Bytes collected before they are folded into a Blob part. */
  private static readonly PART_BYTES = 4 * 1024 * 1024;

  constructor(maxBytes = MAX_BLOB_BYTES, now: () => number = () => Date.now()) {
    super(maxBytes, now);
  }

  async read(hash: string, offset: number, length: number) {
    const e = this.use(hash);
    if (!e) throw new BlobError('not_found');
    return new Uint8Array(
      await e.blob.slice(offset, offset + length).arrayBuffer()
    );
  }

  /** The held bytes as a `Blob` (to save or play them). */
  blobOf(hash: string): Blob | undefined {
    return this.use(hash)?.blob;
  }

  put(hash: string, bytes: Uint8Array, mime: string, ttlMs: number): void {
    if (this.extend(hash, ttlMs)) return;
    this.putBlob(
      hash,
      new Blob([bytes as Uint8Array<ArrayBuffer>], { type: mime }),
      mime,
      ttlMs
    );
  }

  /** Keep a Blob the caller already hashed (e.g. a picked File). */
  putBlob(hash: string, blob: Blob, mime: string, ttlMs: number): void {
    if (this.extend(hash, ttlMs)) return;
    this.add(hash, { size: blob.size, mime, blob }, ttlMs);
  }

  writer(size: number, mime: string): BlobWriter {
    this.reserve(size);
    const parts: Blob[] = [];
    let pending: Uint8Array[] = [];
    let pendingBytes = 0;
    let open = true;
    const fold = () => {
      if (!pending.length) return;
      parts.push(new Blob(pending as Uint8Array<ArrayBuffer>[]));
      pending = [];
      pendingBytes = 0;
    };
    const close = () => {
      if (open) this.release(size);
      open = false;
    };
    return {
      write: async (c) => {
        pending.push(c.slice());
        pendingBytes += c.length;
        if (pendingBytes >= BlobObjectStore.PART_BYTES) fold();
      },
      read: async (o, l) =>
        new Uint8Array(
          await new Blob([
            ...parts,
            ...(pending as Uint8Array<ArrayBuffer>[]),
          ])
            .slice(o, o + l)
            .arrayBuffer()
        ),
      commit: async (hash, ttlMs) => {
        fold();
        close();
        this.putBlob(hash, new Blob(parts, { type: mime }), mime, ttlMs);
      },
      abort: () => {
        parts.length = 0;
        pending = [];
        close();
      },
    };
  }
}

// --- service -----------------------------------------------------------------------

/** What the blob service needs from its peer. */
export interface BlobHost {
  readonly id: string;
  /** This peer's server when it is a participant (a tab). */
  upstream(): string | undefined;
  linked(peer: string): boolean;
  /** Send a JSON message (through the peer's egress). */
  send(peer: string, msg: MeshMessage): void;
  /** Send a binary frame; false when the link has no binary lane. */
  sendBinary(peer: string, frame: Uint8Array): boolean;
  /** May `peer` currently see this document (read any of it, or decide
   *  writes to it)? */
  canRead(peer: string, rtype: string, id: string): boolean;
  /** Is `peer` this document's home, or the server it is reached through? What
   *  it refers to is kept there. */
  keeps?(peer: string, rtype: string, id: string): boolean;
  now(): number;
  uuid(): string;
}

export interface BlobServiceOptions {
  maxBlobBytes?: number;
  hasher?: () => Hasher;
}

interface Access {
  /** Retained: the document whose reference grants it (re-checked on use). */
  doc?: { rtype: string; id: string };
  /** Unretained: when the right lapses. */
  expiresAt?: number;
}

/** One incoming transfer (we are the receiver). */
interface Fetch {
  hash: string;
  from: string;
  /** Next chunk index we expect. */
  next: number;
  n: number;
  size: number;
  mime: string;
  writer?: BlobWriter;
  hasher: Hasher;
  /** Writes are sequential; this is the tail of the chain. */
  chain: Promise<void>;
  /** Chunks written so far. */
  written: number;
  /** Credit last handed to the sender (exclusive chunk index). */
  granted: number;
  timer: ReturnType<typeof setTimeout>;
  progress: (got: number, size: number) => void;
  done: (r: BlobStat | Error) => void;
}

/** One fetch across its sources: the request in flight, and whether every
 *  caller cancelled (see EnsureOptions.signal). */
interface FetchControl {
  rid?: string;
  cancelled: boolean;
}

/** One outgoing transfer (we are the sender). */
interface Serve {
  peer: string;
  hash: string;
  /** size, mime and n are set (always, except while `pull` waits for its
   *  first chunk). */
  known: boolean;
  size: number;
  mime: string;
  n: number;
  next: number;
  /** Exclusive chunk index the receiver allows (capped at `n` where used);
   *  Infinity for a legacy receiver. */
  allowed: number;
  /** Passing on a fetch of ours that is still arriving (pull-through),
   *  until it is in the store. */
  pull: boolean;
  pumping: boolean;
  /** Woken while pumping: look again when done. */
  again?: boolean;
  /** Read-ahead block. */
  block?: { offset: number; bytes: Uint8Array };
  timer?: ReturnType<typeof setTimeout>;
}

export class BlobError extends Error {
  constructor(
    readonly reason:
      | BlobErrMsg['reason']
      | 'unreachable'
      | 'timeout'
      | 'corrupt'
      | 'cancelled',
    message?: string
  ) {
    super(message ?? `blob ${reason}`);
  }
}

export interface EnsureOptions {
  /** Called as bytes arrive (not called when the blob is already held). */
  onProgress?: (received: number, size: number) => void;
  /** Stop waiting: the returned promise rejects with a `cancelled`
   *  BlobError. The transfer itself stops once every caller waiting for the
   *  same blob has cancelled (a caller without a signal never does, nor does
   *  serving it on to another peer). */
  signal?: AbortSignal;
}

/** The public face: `peer.blobs`. */
export interface MeshBlobs {
  /** Keep bytes on this peer and get the reference to put in a document. */
  put(
    bytes: Uint8Array,
    mime: string,
    opts?: { ttlMs?: number }
  ): Promise<BlobRef>;
  /** `put` for a caller that already hashed the bytes (synchronously, e.g.
   *  with node:crypto). Peers that fetch them still check the hash. */
  putHashed(
    hash: string,
    bytes: Uint8Array,
    mime: string,
    opts?: { ttlMs?: number }
  ): BlobRef;
  /** Keep a large blob read from `source` in ranges, hashing as it goes. */
  putStream(
    source: BlobSource,
    mime: string,
    opts?: { ttlMs?: number; onProgress?: (done: number, size: number) => void }
  ): Promise<BlobRef>;
  /** Bring a blob to this peer (streamed into the store) without loading it
   *  whole; then read it with `read`. */
  ensure(ref: BlobRef | string, opts?: EnsureOptions): Promise<BlobStat>;
  /** The whole bytes of a reference (≤ {@link MAX_INLINE_BLOB_BYTES}): from
   *  this peer, else fetched over the mesh. */
  fetch(ref: BlobRef | string): Promise<StoredBlob>;
  /** Size and type, if this peer holds the blob. */
  stat(hash: string): BlobStat | undefined;
  /** A range of a blob this peer holds. */
  read(hash: string, offset: number, length: number): Promise<Uint8Array>;
}

export class BlobService implements MeshBlobs {
  /** peer → hash → the documents / deadlines that let it fetch. */
  private readonly access = new Map<string, Map<string, Access[]>>();
  /** hash → peers that sent us a reference to it, most recent last. */
  private readonly sources = new Map<string, string[]>();
  private readonly fetches = new Map<string, Fetch>();
  private readonly serves = new Map<string, Serve>();
  private readonly inflight = new Map<
    string,
    {
      p: Promise<BlobStat>;
      listeners: Set<(g: number, s: number) => void>;
      /** Callers still waiting (see EnsureOptions.signal). */
      waiters: number;
      cancel: () => void;
      ctl: FetchControl;
    }
  >();
  /** hash → serves passing on a fetch of ours that is still arriving. */
  private readonly pulls = new Map<string, Set<string>>();
  /** By document id: the blobs it refers to, for the documents of this peer's
   *  home it holds. */
  private readonly referred = new Map<string, { doc: NodeRef; is: string }>();
  /** Those of them that aren't here. */
  private readonly missing = new Set<string>();
  /** Scans of outgoing messages, per message object (a fan-out sends one
   *  object to many peers). */
  private readonly scanned = new WeakMap<object, Map<string, BlobRef>>();
  private readonly maxBytes: number;
  private readonly hasher: () => Hasher;

  constructor(
    private readonly host: BlobHost,
    private readonly store: BlobStore,
    opts: BlobServiceOptions = {}
  ) {
    this.maxBytes = opts.maxBlobBytes ?? MAX_BLOB_BYTES;
    this.hasher = opts.hasher ?? createSha256;
  }

  // --- public API ---

  async put(
    bytes: Uint8Array,
    mime: string,
    opts: { ttlMs?: number } = {}
  ): Promise<BlobRef> {
    if (bytes.length > this.maxBytes) throw new BlobError('too_large');
    const hash = await sha256Hex(bytes);
    this.store.put(hash, bytes, mime, opts.ttlMs ?? DEFAULT_BLOB_TTL_MS);
    return { $blob: hash, mime, size: bytes.length };
  }

  putHashed(
    hash: string,
    bytes: Uint8Array,
    mime: string,
    opts: { ttlMs?: number } = {}
  ): BlobRef {
    if (!HASH_RE.test(hash)) throw new Error(`not a sha256 hex: ${hash}`);
    if (bytes.length > this.maxBytes) throw new BlobError('too_large');
    this.store.put(hash, bytes, mime, opts.ttlMs ?? DEFAULT_BLOB_TTL_MS);
    return { $blob: hash, mime, size: bytes.length };
  }

  async putStream(
    source: BlobSource,
    mime: string,
    opts: {
      ttlMs?: number;
      onProgress?: (done: number, size: number) => void;
    } = {}
  ): Promise<BlobRef> {
    const size = source.size;
    if (size > this.maxBytes) throw new BlobError('too_large');
    const w = this.store.writer(size, mime);
    const h = this.hasher();
    try {
      for (let off = 0; off < size; ) {
        const chunk = await source.read(
          off,
          Math.min(READ_BLOCK_BYTES, size - off)
        );
        if (!chunk.length) throw new BlobError('corrupt', 'source ended early');
        h.update(chunk);
        await w.write(chunk);
        off += chunk.length;
        opts.onProgress?.(off, size);
      }
      const hash = h.digestHex();
      await w.commit(hash, opts.ttlMs ?? DEFAULT_BLOB_TTL_MS);
      return { $blob: hash, mime, size };
    } catch (e) {
      w.abort();
      throw e;
    }
  }

  stat(hash: string): BlobStat | undefined {
    return this.store.stat(hash);
  }

  read(hash: string, offset: number, length: number): Promise<Uint8Array> {
    return this.store.read(hash, offset, length);
  }

  ensure(ref: BlobRef | string, opts: EnsureOptions = {}): Promise<BlobStat> {
    const hash = typeof ref === 'string' ? ref : ref.$blob;
    const have = this.store.stat(hash);
    if (have) return Promise.resolve(have);
    const { onProgress, signal } = opts;
    if (signal?.aborted) return Promise.reject(new BlobError('cancelled'));
    let entry = this.inflight.get(hash);
    if (!entry) {
      const listeners = new Set<(g: number, s: number) => void>();
      const ctl: FetchControl = { cancelled: false };
      const p = this.fetchFromSources(
        hash,
        (g, s) => {
          for (const l of listeners) l(g, s);
        },
        ctl
      ).finally(() => this.inflight.delete(hash));
      entry = {
        p,
        listeners,
        waiters: 0,
        cancel: () => {
          ctl.cancelled = true;
          if (ctl.rid) this.finish(ctl.rid, new BlobError('cancelled'));
        },
        ctl,
      };
      this.inflight.set(hash, entry);
    }
    const e = entry;
    e.waiters++;
    if (onProgress) e.listeners.add(onProgress);
    const leave = () => {
      if (onProgress) e.listeners.delete(onProgress);
    };
    if (!signal) {
      void e.p.finally(leave).catch(() => {});
      return e.p;
    }
    return new Promise<BlobStat>((resolve, reject) => {
      const onAbort = () => {
        leave();
        reject(new BlobError('cancelled'));
        if (--e.waiters === 0) e.cancel();
      };
      signal.addEventListener('abort', onAbort, { once: true });
      e.p.then(
        (st) => {
          signal.removeEventListener('abort', onAbort);
          leave();
          resolve(st);
        },
        (err) => {
          signal.removeEventListener('abort', onAbort);
          leave();
          reject(err);
        }
      );
    });
  }

  async fetch(ref: BlobRef | string): Promise<StoredBlob> {
    const hash = typeof ref === 'string' ? ref : ref.$blob;
    if (typeof ref !== 'string' && ref.size > MAX_INLINE_BLOB_BYTES)
      throw new BlobError(
        'too_large',
        'blob too large to fetch whole; use ensure() + read()'
      );
    const st = await this.ensure(hash);
    if (st.size > MAX_INLINE_BLOB_BYTES)
      throw new BlobError(
        'too_large',
        'blob too large to fetch whole; use ensure() + read()'
      );
    const bytes = await this.store.read(hash, 0, st.size);
    return { bytes, mime: st.mime };
  }

  // --- what passes this peer ---

  /** A message is about to go to `peer` (after projection): what it
   *  references, it may fetch. */
  noteEgress(peer: string, msg: MeshMessage): void {
    if (msg.t === 'tx') {
      for (const op of msg.ops) this.noteEgress(peer, op);
    } else if (msg.t === 'op') {
      const refs = this.refsOf(msg, msg.data);
      if (!refs.size) return;
      const kept = this.host.keeps?.(peer, msg.rtype, msg.id);
      for (const hash of refs.keys()) {
        this.allow(peer, hash, { doc: { rtype: msg.rtype, id: msg.id } });
        // Asked last: who sent us the reference has it now.
        const from = this.sources.get(hash) ?? [];
        if (kept && !from.includes(peer)) this.sources.set(hash, [peer, ...from]);
      }
    } else if (msg.t === 'mail') {
      const { body } = msg;
      if (!('data' in body)) return;
      for (const hash of this.refsOf(msg, body.data).keys())
        this.allow(peer, hash, {
          expiresAt: this.host.now() + UNRETAINED_ACCESS_MS,
        });
    } else if (msg.t === 'sub_ok') {
      for (const d of msg.docs) {
        const refs = this.refsOf(d, [d.doc, d.layers]);
        for (const hash of refs.keys())
          this.allow(peer, hash, { doc: { rtype: d.rtype, id: d.id } });
      }
    }
  }

  /** A message arrived from `sender`: it can give us what it references. */
  noteIngress(sender: string, msg: MeshMessage): void {
    if (msg.t === 'tx') {
      for (const op of msg.ops) this.noteIngress(sender, op);
      return;
    }
    let value: unknown;
    if (msg.t === 'op') value = msg.data;
    else if (msg.t === 'mail') value = 'data' in msg.body ? msg.body.data : undefined;
    else if (msg.t === 'sub_ok') value = msg.docs;
    else return;
    const refs = this.refsOf(msg, value);
    for (const hash of refs.keys()) {
      const list = (this.sources.get(hash) ?? []).filter((p) => p !== sender);
      list.push(sender);
      this.sources.set(hash, list.slice(-8));
      if (this.missing.has(hash)) this.getMissing(hash);
    }
    if (this.sources.size > 4096) {
      const oldest = this.sources.keys().next().value;
      if (oldest !== undefined) this.sources.delete(oldest);
    }
  }

  // --- protocol: serving ---

  handleGet(sender: string, msg: BlobGetMsg): void {
    const fail = (reason: BlobErrMsg['reason']) =>
      this.host.send(sender, { t: 'blob_err', rid: msg.rid, reason });
    if (!HASH_RE.test(msg.hash)) return fail('not_found');
    if (!this.mayFetch(sender, msg.hash)) return fail('denied');
    const have = this.store.stat(msg.hash);
    if (have) return void this.serve(sender, msg, have);
    // Pull-through: fetch it in our own name (or join that fetch), passing
    // each chunk on as it is written here.
    // The peer our own fetch is waiting on asks us for the same blob: it
    // doesn't have it either. With another source left, take that as its
    // answer, move on, and let it wait on our fetch with the others. With
    // none, refuse: we would wait on each other until the idle timeout.
    const running = this.inflight.get(msg.hash)?.ctl.rid;
    const via =
      running === undefined ? undefined : this.fetches.get(running)?.from;
    const elsewhere = this.candidates(msg.hash).some((p) => p !== sender);
    if (via === sender) {
      if (!elsewhere) return fail('not_found');
      this.finish(running!, new BlobError('not_found'));
    } else if (!this.sources.get(msg.hash)?.some((p) => p !== sender))
      return fail('not_found');
    this.pullThrough(sender, msg);
  }

  handleMore(sender: string, msg: BlobMoreMsg): void {
    const s = this.serves.get(msg.rid);
    if (!s || s.peer !== sender || !Number.isInteger(msg.upTo)) return;
    if (msg.upTo > s.allowed) s.allowed = msg.upTo;
    this.rearm(msg.rid, s);
    void this.pump(msg.rid, s);
  }

  handleCancel(sender: string, msg: BlobCancelMsg): void {
    const s = this.serves.get(msg.rid);
    if (s && s.peer === sender) this.endServe(msg.rid);
  }

  // --- protocol: receiving ---

  handleErr(sender: string, msg: BlobErrMsg): void {
    const f = this.fetches.get(msg.rid);
    if (!f || f.from !== sender) return;
    this.finish(msg.rid, new BlobError(msg.reason));
  }

  handleFrame(sender: string, frame: Uint8Array): void {
    const d = decodeFrame(frame);
    if (!d || d.header.t !== 'blob_chunk') return;
    const h = d.header as unknown as BlobChunkHeader;
    const f = this.fetches.get(h.rid);
    if (!f || f.from !== sender) return;
    const first = !f.writer;
    if (
      !Number.isInteger(h.i) ||
      !Number.isInteger(h.n) ||
      !Number.isInteger(h.size) ||
      h.n < 1 ||
      h.i !== f.next ||
      (!first && (h.n !== f.n || h.size !== f.size)) ||
      h.size < 0 ||
      h.n !== Math.max(1, Math.ceil(h.size / BLOB_CHUNK_BYTES)) ||
      d.payload.length > BLOB_CHUNK_BYTES
    )
      return this.finish(h.rid, new BlobError('corrupt'));
    if (h.size > this.maxBytes)
      return this.finish(h.rid, new BlobError('too_large'));
    if (first) {
      f.n = h.n;
      f.size = h.size;
      f.mime = typeof h.mime === 'string' ? h.mime : '';
      try {
        f.writer = this.store.writer(f.size, f.mime);
      } catch (e) {
        return this.finish(h.rid, e as Error);
      }
    }
    const payload = d.payload.slice();
    f.hasher.update(payload);
    f.next++;
    clearTimeout(f.timer);
    f.timer = this.idleTimer(h.rid);
    const writer = f.writer!;
    const last = f.next === f.n;
    f.chain = f.chain.then(async () => {
      await writer.write(payload);
      f.written++;
      this.feedPulls(f.hash);
      f.progress(Math.min(f.written * BLOB_CHUNK_BYTES, f.size), f.size);
      if (!last) return this.credit(h.rid, f);
      const hash = f.hasher.digestHex();
      if (hash !== f.hash)
        throw new BlobError(
          'corrupt',
          `blob ${f.hash} from ${f.from} failed its hash check`
        );
      await writer.commit(f.hash, DEFAULT_BLOB_TTL_MS);
      f.writer = undefined;
      this.finish(h.rid, { size: f.size, mime: f.mime });
    });
    f.chain.catch((e) => this.finish(h.rid, e as Error));
  }

  /** Saved document `doc` of this peer's home is (now) this; undefined: gone.
   *  Its blobs stay here from now on, so the ones that aren't are fetched. */
  noteDoc(doc: NodeRef, body: unknown): void {
    const refs = body === undefined ? [] : [...collectBlobRefs(body).keys()].sort();
    const is = refs.join(' ');
    if (is === (this.referred.get(doc.id)?.is ?? '')) return;
    if (is) this.referred.set(doc.id, { doc, is });
    else this.referred.delete(doc.id);
    if (!this.store.refer) return;
    this.store.refer(doc, refs);
    for (const h of this.missing) if (!this.refersTo(h)) this.missing.delete(h);
    for (const h of refs)
      if (!this.missing.has(h) && !this.store.stat(h)) {
        this.missing.add(h);
        this.getMissing(h, true);
      }
  }

  /** A saved document here that refers to `hash`, for which `ok`. */
  private refersTo(
    hash: string,
    ok: (doc: NodeRef) => boolean = () => true
  ): NodeRef | undefined {
    for (const { doc, is } of this.referred.values())
      if (is.includes(hash) && ok(doc)) return doc;
    return undefined;
  }

  /** Document `id` isn't in memory any more, but still there. */
  noteUnloaded(id: string): void {
    this.referred.delete(id);
  }

  /** `peer` is linked: it may have what is missing. */
  peerLinked(peer: string): void {
    for (const h of this.missing)
      if (this.candidates(h).includes(peer)) this.getMissing(h);
  }

  private getMissing(hash: string, first = false): void {
    // (Who wrote the reference may put the bytes next.)
    void Promise.resolve()
      .then(() => this.ensure(hash))
      .then(
        () => this.missing.delete(hash),
        (e) => {
          const by = this.refersTo(hash);
          if (!by) return;
          if (this.store.stat(hash)) this.missing.delete(hash);
          else if (first)
            console.warn(
              `[mesh] ${by.rtype} '${by.id}' refers to a blob that isn't here: ${(e as Error).message}`
            );
        }
      );
  }

  peerGone(peer: string): void {
    for (const [rid, f] of this.fetches)
      if (f.from === peer) this.finish(rid, new BlobError('unreachable'));
    for (const [rid, s] of this.serves) if (s.peer === peer) this.endServe(rid);
  }

  close(): void {
    for (const rid of [...this.fetches.keys()])
      this.finish(rid, new BlobError('unreachable'));
    for (const rid of [...this.serves.keys()]) this.endServe(rid);
  }

  // --- internals ---

  private refsOf(key: object, value: unknown): Map<string, BlobRef> {
    let refs = this.scanned.get(key);
    if (!refs) {
      // Cheap pre-check on the encoding the transport makes anyway.
      refs =
        'data' in key || 'docs' in key
          ? encode(key as MeshMessage).includes('"$blob"')
            ? collectBlobRefs(value)
            : new Map()
          : collectBlobRefs(value);
      this.scanned.set(key, refs);
    }
    return refs;
  }

  private allow(peer: string, hash: string, a: Access): void {
    let byHash = this.access.get(peer);
    if (!byHash) this.access.set(peer, (byHash = new Map()));
    const now = this.host.now();
    const list = (byHash.get(hash) ?? []).filter(
      (x) =>
        (x.expiresAt === undefined || x.expiresAt > now) &&
        !(a.doc && x.doc?.rtype === a.doc.rtype && x.doc.id === a.doc.id)
    );
    list.push(a);
    byHash.set(hash, list.slice(-16));
  }

  private mayFetch(peer: string, hash: string): boolean {
    const now = this.host.now();
    const was = this.access.get(peer)?.get(hash)?.some((a) =>
      a.doc
        ? this.host.canRead(peer, a.doc.rtype, a.doc.id)
        : (a.expiresAt ?? 0) > now
    );
    if (was) return true;
    // What it may read here refers to it, though it wasn't sent that (its own
    // write).
    return !!this.refersTo(hash, (d) => this.host.canRead(peer, d.rtype, d.id));
  }

  /** Start sending `msg.hash` to `peer`: what the store holds (`st`), or,
   *  without `st`, a fetch of ours still arriving (see pullThrough). */
  private serve(
    peer: string,
    msg: BlobGetMsg,
    st?: BlobStat
  ): Serve | undefined {
    const offset =
      Number.isInteger(msg.offset) && msg.offset! > 0 ? msg.offset! : 0;
    if (offset % BLOB_CHUNK_BYTES) {
      this.host.send(peer, {
        t: 'blob_err',
        rid: msg.rid,
        reason: 'not_found',
      });
      return undefined;
    }
    const next = offset / BLOB_CHUNK_BYTES;
    const window =
      Number.isInteger(msg.window) && msg.window! > 0 ? msg.window! : undefined;
    const s: Serve = {
      peer,
      hash: msg.hash,
      known: false,
      size: 0,
      mime: '',
      n: 0,
      next,
      allowed: window === undefined ? Infinity : next + window,
      pull: !st,
      pumping: false,
    };
    this.serves.get(msg.rid) && this.endServe(msg.rid);
    this.serves.set(msg.rid, s);
    if (st && !this.know(msg.rid, s, st)) return undefined;
    this.rearm(msg.rid, s);
    void this.pump(msg.rid, s);
    return s;
  }

  /** Learn the blob's size and type for a serve; false (and the serve
   *  ended) when the requested offset lies past its end. */
  private know(rid: string, s: Serve, st: BlobStat): boolean {
    s.known = true;
    s.size = st.size;
    s.mime = st.mime;
    s.n = Math.max(1, Math.ceil(st.size / BLOB_CHUNK_BYTES));
    if (s.next * BLOB_CHUNK_BYTES < Math.max(st.size, 1)) return true;
    this.host.send(s.peer, { t: 'blob_err', rid, reason: 'not_found' });
    this.endServe(rid);
    return false;
  }

  /** Serve a blob we don't hold yet while we fetch it (or join the fetch
   *  already running): chunks go on as they are written here, so the
   *  requester sees progress and its idle timeout means that bytes stopped.
   *  The requester checks the hash itself. A fetch that fails ends every
   *  serve waiting on it. */
  private pullThrough(sender: string, msg: BlobGetMsg): void {
    const p = this.ensure(msg.hash);
    const s = this.serve(sender, msg);
    if (!s) return;
    let set = this.pulls.get(msg.hash);
    if (!set) this.pulls.set(msg.hash, (set = new Set()));
    set.add(msg.rid);
    p.then(
      () => {
        if (this.serves.get(msg.rid) !== s) return;
        s.pull = false;
        this.unpull(msg.rid, s.hash);
        void this.pump(msg.rid, s);
      },
      () => {
        if (this.serves.get(msg.rid) !== s) return;
        // Our fetch failed, whatever the reason (our own lack of room
        // included): to the requester we just don't have it.
        this.host.send(s.peer, {
          t: 'blob_err',
          rid: msg.rid,
          reason: 'not_found',
        });
        this.endServe(msg.rid);
      }
    );
  }

  private unpull(rid: string, hash: string): void {
    const set = this.pulls.get(hash);
    if (!set) return;
    set.delete(rid);
    if (!set.size) this.pulls.delete(hash);
  }

  /** A chunk of `hash` was written here: wake the serves passing it on. */
  private feedPulls(hash: string): void {
    for (const rid of this.pulls.get(hash) ?? []) {
      const s = this.serves.get(rid);
      if (s) void this.pump(rid, s);
    }
  }

  /** Our fetch of `hash` that is arriving, once its first chunk is in. */
  private arriving(hash: string): Fetch | undefined {
    const rid = this.inflight.get(hash)?.ctl.rid;
    const f = rid === undefined ? undefined : this.fetches.get(rid);
    return f?.writer && f.hash === hash ? f : undefined;
  }

  /** Bytes from `off` (at least up to `end`) for a serve: from the store,
   *  or while pulling from the fetch still arriving; undefined when they
   *  haven't arrived yet. */
  private async readFor(
    s: Serve,
    off: number,
    end: number
  ): Promise<Uint8Array | undefined> {
    const len = (avail: number) => Math.min(READ_BLOCK_BYTES, avail - off);
    if (s.size === 0) return new Uint8Array(0);
    if (!s.pull || this.store.stat(s.hash))
      return this.store.read(s.hash, off, len(s.size));
    const f = this.arriving(s.hash);
    if (!f?.writer?.read) return undefined;
    // Another source after a failover: the same bytes, or a liar.
    if (f.size !== s.size) throw new BlobError('corrupt');
    const avail = Math.min(f.written * BLOB_CHUNK_BYTES, f.size);
    if (avail < end) return undefined;
    return f.writer.read(off, len(avail));
  }

  /** Send what the receiver's credit allows (and, when pulling, what has
   *  arrived), reading in blocks. */
  private async pump(rid: string, s: Serve): Promise<void> {
    if (s.pumping) {
      s.again = true;
      return;
    }
    s.pumping = true;
    try {
      while (this.serves.get(rid) === s) {
        if (!s.known) {
          const f = this.arriving(s.hash);
          if (!f) break;
          if (!this.know(rid, s, { size: f.size, mime: f.mime })) return;
        }
        if (s.next >= Math.min(s.allowed, s.n)) break;
        const off = s.next * BLOB_CHUNK_BYTES;
        const end = Math.min(off + BLOB_CHUNK_BYTES, s.size);
        let b = s.block;
        if (!b || off < b.offset || end > b.offset + b.bytes.length) {
          const bytes = await this.readFor(s, off, end);
          if (this.serves.get(rid) !== s) return;
          if (bytes === undefined) break; // not here yet: feedPulls wakes us
          if (bytes.length < end - off) throw new BlobError('not_found');
          b = s.block = { offset: off, bytes };
        }
        const header: BlobChunkHeader = {
          t: 'blob_chunk',
          rid,
          i: s.next,
          n: s.n,
          size: s.size,
          mime: s.mime,
        };
        const payload = b.bytes.subarray(off - b.offset, end - b.offset);
        if (!this.host.sendBinary(s.peer, encodeFrame(header, payload))) {
          this.host.send(s.peer, { t: 'blob_err', rid, reason: 'unsupported' });
          this.endServe(rid);
          return;
        }
        s.next++;
      }
      if (s.known && s.next >= s.n) this.endServe(rid);
    } catch {
      if (this.serves.get(rid) === s) {
        this.host.send(s.peer, { t: 'blob_err', rid, reason: 'not_found' });
        this.endServe(rid);
      }
    } finally {
      s.pumping = false;
      if (s.again) {
        s.again = false;
        if (this.serves.get(rid) === s) void this.pump(rid, s);
      }
    }
  }

  /** A receiver that stops asking for more is forgotten after a while. */
  private rearm(rid: string, s: Serve): void {
    clearTimeout(s.timer);
    s.timer = setTimeout(() => this.endServe(rid), BLOB_IDLE_TIMEOUT_MS * 2);
  }

  private endServe(rid: string): void {
    const s = this.serves.get(rid);
    if (!s) return;
    clearTimeout(s.timer);
    this.serves.delete(rid);
    if (s.pull) this.unpull(rid, s.hash);
  }

  /** Hand the sender more credit once half the window was written. */
  private credit(rid: string, f: Fetch): void {
    if (this.fetches.get(rid) !== f) return;
    const upTo = Math.min(f.n, f.written + BLOB_WINDOW_CHUNKS);
    if (upTo - f.granted < BLOB_WINDOW_CHUNKS / 2 && upTo < f.n) return;
    if (upTo <= f.granted) return;
    f.granted = upTo;
    this.host.send(f.from, { t: 'blob_more', rid, upTo });
  }

  private candidates(hash: string): string[] {
    const out: string[] = [];
    for (const p of [...(this.sources.get(hash) ?? [])].reverse())
      if (!out.includes(p)) out.push(p);
    const up = this.host.upstream();
    if (up && !out.includes(up)) out.push(up);
    return out.filter((p) => p !== this.host.id && this.host.linked(p));
  }

  private async fetchFromSources(
    hash: string,
    progress: (got: number, size: number) => void,
    ctl: FetchControl
  ): Promise<BlobStat> {
    let last: Error = new BlobError(
      'unreachable',
      `no source for blob ${hash}`
    );
    for (const from of this.candidates(hash)) {
      if (ctl.cancelled) throw new BlobError('cancelled');
      try {
        return await this.fetchFrom(from, hash, progress, ctl);
      } catch (e) {
        last = e as Error;
        if (ctl.cancelled) throw new BlobError('cancelled');
        // Nothing to try elsewhere when we are the ones without room.
        if (e instanceof BlobError && e.reason === 'too_large') break;
      }
    }
    throw last;
  }

  private fetchFrom(
    from: string,
    hash: string,
    progress: (got: number, size: number) => void,
    ctl: FetchControl
  ): Promise<BlobStat> {
    return new Promise((resolve, reject) => {
      const rid = this.host.uuid();
      ctl.rid = rid;
      this.fetches.set(rid, {
        hash,
        from,
        next: 0,
        n: 0,
        size: 0,
        mime: '',
        hasher: this.hasher(),
        chain: Promise.resolve(),
        written: 0,
        granted: BLOB_WINDOW_CHUNKS,
        timer: this.idleTimer(rid),
        progress,
        done: (r) => (r instanceof Error ? reject(r) : resolve(r)),
      });
      this.host.send(from, {
        t: 'blob_get',
        rid,
        hash,
        offset: 0,
        window: BLOB_WINDOW_CHUNKS,
      });
    });
  }

  private idleTimer(rid: string): ReturnType<typeof setTimeout> {
    return setTimeout(
      () => this.finish(rid, new BlobError('timeout')),
      BLOB_IDLE_TIMEOUT_MS
    );
  }

  private finish(rid: string, r: BlobStat | Error): void {
    const f = this.fetches.get(rid);
    if (!f) return;
    this.fetches.delete(rid);
    clearTimeout(f.timer);
    if (r instanceof Error) {
      f.writer?.abort();
      f.writer = undefined;
      // Tell the sender to stop (a no-op for one that already finished).
      if (this.host.linked(f.from))
        this.host.send(f.from, { t: 'blob_cancel', rid });
    }
    f.done(r);
  }
}
