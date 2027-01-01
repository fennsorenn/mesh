/**
 * What both adapters share: a mesh peer's documents in a database.
 *
 * What is stored where follows from what the mesh says of each document
 * (decided 2026-12-31), never from a rule of the app: a saved document of this
 * peer's own home is kept as such, one below a mounted share as a cached copy,
 * any other not at all (a tab's, which goes with it).
 *
 * With a synchronous database, a set of writes is stored as part of deciding
 * it: what fails there refuses the set. With an asynchronous one, sets are
 * queued once they are decided and stored one after the other, each whole or
 * not at all; those in the queue are lost in a crash.
 */
import type {
  AppliedChange,
  Collection,
  LoadRequest,
  MeshPeer,
  NodeRef,
} from '@fennsorenn/mesh';
import type {
  BlobStore,
  MailStore,
  MeshLoader,
  StoredMail,
  StoredPosition,
} from '@fennsorenn/mesh/integration';
import { MAILBOX_RTYPE } from '@fennsorenn/mesh';
import { Docs, type Bodies, type Doc, type StoredDoc } from './docs.js';
import {
  runAsync,
  runSync,
  type AsyncDatabase,
  type Database,
  type Dialect,
  type Steps,
  type SyncDatabase,
} from './sql.js';

const HOUR = 3_600_000;

export interface StorageOptions {
  /** What the names of the adapter's tables start with (default `mesh_`). */
  prefix?: string;
  /** How long what was removed can be brought back by an undo, and the blobs
   *  it refers to are kept (ms; default a day). */
  keepRemovedMs?: number;
  /** How long it is remembered that a document was removed (ms; default 30
   *  days). A peer that was away longer may bring it back. */
  keepTombstonesMs?: number;
  /** Something that can't be refused any more failed: the write of a set, with
   *  an asynchronous database after the retries. Default: logged. */
  onError?: (error: unknown) => void;
  /** With an asynchronous database: the waits before a set that failed is
   *  tried again (ms; default 100, 1000, 5000). Later sets wait behind it. */
  retryMs?: readonly number[];
  /** The clock (default `Date.now`). */
  now?: () => number;
}

/** What `createMeshPeer` is to be given. */
export interface StorageConfig {
  loader: MeshLoader;
  commitSet: (apply: () => void) => void;
  mailStore: MailStore;
}

type Work = () => Steps;

export abstract class Storage {
  protected readonly docs: Docs;
  protected readonly dialect: Dialect;
  private peer: MeshPeer | undefined;
  private lazyTypes: string[] = [];
  private readonly now: () => number;
  private blobs: BlobStore | undefined;
  /** By id, the documents the peer says refer to blobs. */
  private readonly referring = new Map<string, NodeRef>();
  private purgeTimer: ReturnType<typeof setInterval> | undefined;
  private closed = false;
  /** Sets open (`commitSet` nests), and what is to be done as they close. */
  private depth = 0;
  private closing: Work[] = [];

  protected constructor(
    protected readonly db: Database,
    protected readonly opts: StorageOptions,
    bodies?: Bodies
  ) {
    this.dialect = db.dialect ?? (db.sync ? 'sqlite' : 'postgres');
    this.docs = new Docs(opts.prefix ?? 'mesh_', this.dialect, bodies);
    this.now = opts.now ?? (() => Date.now());
  }

  /** The statements that create the tables, where they aren't there: for the
   *  app's migrations. */
  schema(): string[] {
    return this.docs.schema();
  }

  /** Spread this into the config of the peer. */
  readonly config: StorageConfig = {
    loader: {
      load: (req) => this.load(req),
      loadTypes: (root, types) =>
        this.fetch(() => this.docs.ofTypes(root.id, types)) as Promise<void>,
      siblings: (parent, at, except) =>
        this.ask(() => this.docs.siblings(parent.id, at, except)),
      removed: (ref, v) => this.ask(() => this.docs.removed(ref, v)),
    },
    commitSet: (apply) => this.commitSet(apply),
    mailStore: {
      load: (box) => this.box(box),
      add: (box, mail) => this.write(() => this.docs.addMail(box, mail)),
      drop: (box, seqs) => this.write(() => this.docs.dropMail(box, seqs)),
      setPosition: (box, p) => this.write(() => this.docs.setPosition(box, p)),
      dropPosition: (box, peer, name) =>
        this.write(() => this.docs.dropPosition(box, peer, name)),
      remove: (box) => this.write(() => this.docs.dropBox(box)),
    },
  };

  /** A blob store that outlasts the process: have it hear, after a restart
   *  too, which blobs stored documents refer to (`BlobStore.refer`), also those
   *  that aren't loaded and those removed that an undo can bring back. Give the
   *  peer what this returns. */
  keepBlobs(store: BlobStore): BlobStore {
    this.blobs = store;
    return {
      stat: (hash) => store.stat(hash),
      read: (hash, offset, length) => store.read(hash, offset, length),
      put: (hash, bytes, mime, ttlMs) => store.put(hash, bytes, mime, ttlMs),
      writer: (size, mime) => store.writer(size, mime),
      refer: (doc, hashes) => this.refer(doc, [...hashes]),
    };
  }

  // --- opening -------------------------------------------------------------------

  /** Everything a peer holds from the start, before it is given a transport:
   *  what is not loaded on demand, and what it caches. */
  protected *opening(peer: MeshPeer): Steps {
    if (this.peer) throw new Error('storage: opened already');
    this.peer = peer;
    const types = peer.types();
    this.lazyTypes = types.filter((t) => peer.collection(t).cfg.lazy);
    yield* this.purging();
    for (const { doc, hashes } of yield* this.docs.allRefs())
      this.blobs?.refer?.(doc, hashes);
    for (const t of types)
      peer.collection(t).onCommitted((c) => {
        // (A base's collection hears of those that extend it, too.)
        if (c.rtype === t) this.tap(c as AppliedChange<Doc>);
      });
    yield* this.bringIn(
      yield* this.docs.all(types.filter((t) => !peer.lazy.affected(t)))
    );
    // What mounts something has to be known, wherever it is.
    const mounting = types.filter(
      (t) => peer.lazy.affected(t) && peer.collection(t).cfg.mountOf
    );
    if (mounting.length)
      yield* this.bringIn(yield* this.docs.withPath(mounting));
    for (const share of yield* this.docs.shares()) {
      // Unmounted as this peer went down.
      if (!peer.mountsOf(share).length) yield* this.docs.dropCached(share);
      else yield* this.bringIn(yield* this.docs.cached(share));
    }
    this.purgeTimer = setInterval(() => this.purge(), HOUR);
    (this.purgeTimer as { unref?: () => void }).unref?.();
  }

  protected stop(): void {
    this.closed = true;
    clearInterval(this.purgeTimer);
  }

  // --- what changes ----------------------------------------------------------------

  private tap(c: AppliedChange<Doc>): void {
    const { rtype, id } = c;
    this.touched(id);
    if (c.op !== 'remove') {
      if (!c.doc || !c.stamps) return;
      const { doc, stamps, place, mountedAt, share } = c;
      // Of a home that is neither ours nor mounted.
      if (c.cached && share === undefined) return;
      this.write(() =>
        this.docs.put({ rtype, id, doc, ...stamps, place, mountedAt, share })
      );
    } else if (c.tombstoneCleared)
      this.write(() => this.docs.forgetTombstone(rtype, id));
    else if (c.dropped || c.cached || !c.v)
      this.write(() => this.docs.forget(rtype, id));
    else {
      const { v, ancestors = [], removal } = c;
      const at = this.now();
      this.write(() =>
        this.docs.remove(
          { rtype, id, v, ancestors, of: removal ?? { id, v } },
          at
        )
      );
    }
  }

  private refer(doc: NodeRef, hashes: string[]): void {
    if (hashes.length) {
      this.referring.set(doc.id, doc);
      this.blobs!.refer?.(doc, hashes);
      return this.attempt(() => this.docs.setRefs(doc, hashes));
    }
    this.referring.delete(doc.id);
    const end = () => this.ending(doc);
    // A set that removes it is still being decided: whether its data is kept
    // shows once all of it is in.
    if (this.depth) this.closing.push(end);
    else this.attempt(end);
  }

  /** Store something nobody waits for: failing in a set, it refuses that. */
  private attempt(work: Work): void {
    try {
      this.write(work);
    } catch (e) {
      if (this.depth) throw e;
      this.failed(e);
    }
  }

  /** `doc` refers to no blobs any more, unless its data is still kept. */
  private *ending(doc: NodeRef): Steps {
    if (this.referring.has(doc.id)) return;
    if (yield* this.docs.endRefs(doc)) this.blobs?.refer?.(doc, []);
  }

  private purge(): void {
    if (!this.closed) this.attempt(() => this.purging());
  }

  private *purging(): Steps {
    const { keepRemovedMs = 24 * HOUR, keepTombstonesMs = 30 * 24 * HOUR } =
      this.opts;
    const now = this.now();
    const gone = yield* this.docs.purge(
      now - keepTombstonesMs,
      now - keepRemovedMs
    );
    // Those the peer itself still keeps, it ends later.
    for (const doc of gone) yield* this.ending(doc);
  }

  private commitSet(apply: () => void): void {
    const mark = this.closing.length;
    const undo = this.beginSet();
    this.depth++;
    try {
      apply();
      if (this.depth === 1)
        for (const work of this.closing.splice(0)) this.write(work);
    } catch (e) {
      this.closing.length = Math.min(this.closing.length, mark);
      undo(e);
      throw e;
    } finally {
      this.depth--;
    }
    undo();
  }

  protected get inSet(): boolean {
    return this.depth > 0;
  }

  /** A set opens; what is returned is called as it closes, with what it failed
   *  with, if it did. */
  protected abstract beginSet(): (error?: unknown) => void;

  /** Store something: as part of the open set, if there is one. */
  protected abstract write(work: Work): void;

  // --- loading -----------------------------------------------------------------------

  /** Read something that nothing in memory depends on. */
  protected abstract ask<T>(read: () => Steps<T>): T | Promise<T>;
  /** Read documents and give them to the peer. */
  protected abstract fetch(
    read: () => Steps<StoredDoc[]>
  ): void | Promise<void>;
  /** The queue of a mailbox that is in memory. */
  protected abstract box(box: string): {
    messages: StoredMail[];
    positions: StoredPosition[];
  };
  /** Its queue was read along with mailbox `box`. */
  protected abstract gotBox(box: string): Steps;
  /** Document `id` was written or removed here. */
  protected abstract touched(id: string): void;

  private load({ id, scope }: LoadRequest): void | Promise<void> {
    return this.fetch(() =>
      scope === 'subtree'
        ? this.docs.subtree(id)
        : this.docs.unit(id, this.lazyTypes)
    );
  }

  /** Has the peer the document, or (unless only `live` counts) its tombstone,
   *  in memory? */
  protected holds(id: string, rtype: string, live = false): boolean {
    const col = this.collection(rtype);
    return (
      !!col && (col.replica.has(id) || (!live && col.replica.isTombstoned(id)))
    );
  }

  private collection(rtype: string): Collection<Doc> | undefined {
    const peer = this.peer!;
    if (!peer.types().includes(rtype)) return undefined;
    return peer.collection(rtype);
  }

  /** Give the peer what it hasn't in memory: that is newer there. */
  protected *bringIn(docs: readonly StoredDoc[]): Steps {
    for (const d of docs) {
      const col = this.collection(d.rtype);
      // (A type the app has no more: its rows stay.)
      if (!col || this.holds(d.id, d.rtype)) continue;
      const { v, paths, place: placed, mountedAt } = d.meta;
      if (d.removed) {
        col.putTombstone(d.id, v, d.removed.ancestors);
        continue;
      }
      if (d.doc) {
        if (d.rtype === MAILBOX_RTYPE) yield* this.gotBox(d.id);
        const place = { parent: d.parent, order: d.order, v: placed };
        col.put(d.doc, { v, paths, place, mountedAt });
      }
      if (!col.replica.has(d.id))
        console.error(
          `[mesh-storage] ${d.rtype} '${d.id}' could not be loaded`
        );
    }
  }

  protected failed(e: unknown): void {
    if (this.opts.onError) this.opts.onError(e);
    else console.error('[mesh-storage] a write failed:', e);
  }
}

/** On a synchronous database. */
export class SyncStorage extends Storage {
  constructor(
    protected override readonly db: SyncDatabase,
    opts: StorageOptions,
    bodies?: Bodies
  ) {
    super(db, opts, bodies);
  }

  /** Put what is stored into `peer`, and store what changes there from now on.
   *  Right after creating the peer, before anything else. */
  open(peer: MeshPeer): void {
    runSync(this.db, this.opening(peer));
  }

  /** The peer is closed: nothing more is stored. */
  close(): void {
    this.stop();
  }

  protected beginSet(): (error?: unknown) => void {
    const name = `mesh_set_${this.saved++}`;
    // Savepoints, for they nest, in a transaction of the app's too.
    this.db.run(`SAVEPOINT ${name}`, []);
    return (error) => {
      this.saved--;
      const back = () => {
        this.db.run(`ROLLBACK TO ${name}`, []);
        this.db.run(`RELEASE ${name}`, []);
      };
      if (error !== undefined) return back();
      try {
        this.db.run(`RELEASE ${name}`, []);
      } catch (e) {
        // (A constraint checked only as it commits.)
        back();
        throw e;
      }
    };
  }
  private saved = 0;

  protected write(work: Work): void {
    if (this.inSet) return runSync(this.db, work());
    const close = this.beginSet();
    try {
      runSync(this.db, work());
    } catch (e) {
      close(e);
      throw e;
    }
    close();
  }

  protected ask<T>(read: () => Steps<T>): T {
    return runSync(this.db, read());
  }

  protected fetch(read: () => Steps<StoredDoc[]>): void {
    runSync(this.db, this.bringIn(this.ask(read)));
  }

  protected box(box: string) {
    return this.ask(() => this.docs.box(box));
  }

  protected *gotBox(): Steps {}
  protected touched(): void {}
}

/** On an asynchronous database. */
export class AsyncStorage extends Storage {
  private set: Work[] = [];
  private queue: Promise<void> = Promise.resolve();
  private failures = 0;
  /** What was written during each read under way. */
  private readonly reads = new Set<Set<string>>();
  /** Queues of mailboxes read, until the peer asks for them. */
  private readonly boxes = new Map<
    string,
    { messages: StoredMail[]; positions: StoredPosition[] }
  >();

  constructor(
    protected override readonly db: AsyncDatabase,
    opts: StorageOptions,
    bodies?: Bodies
  ) {
    super(db, opts, bodies);
  }

  /** Put what is stored into `peer`, and store what changes there from now on.
   *  Give the peer its transports once this is done (`peer.addTransport`): it
   *  doesn't know its documents before. */
  async open(peer: MeshPeer): Promise<void> {
    await runAsync(this.db, this.dialect, this.opening(peer));
  }

  /** The peer is closed: store what is still queued. */
  async close(): Promise<void> {
    this.stop();
    await this.idle();
  }

  /** Once everything written so far, and while waiting, is stored. */
  async idle(): Promise<void> {
    let last;
    do {
      last = this.queue;
      await last;
    } while (last !== this.queue);
  }

  /** How many sets could not be stored. */
  get failedSets(): number {
    return this.failures;
  }

  protected beginSet(): (error?: unknown) => void {
    const mark = this.set.length;
    const outer = !this.inSet;
    return (error) => {
      if (error !== undefined) this.set.length = mark;
      else if (outer) this.enqueue(this.set.splice(0));
    };
  }

  protected write(work: Work): void {
    if (this.inSet) this.set.push(work);
    else this.enqueue([work]);
  }

  private enqueue(set: Work[]): void {
    if (set.length) this.queue = this.queue.then(() => this.store(set));
  }

  private async store(set: Work[]): Promise<void> {
    const waits = this.opts.retryMs ?? [100, 1000, 5000];
    for (let n = 0; ; n++) {
      try {
        return await this.db.transaction(async (tx) => {
          for (const work of set) await runAsync(tx, this.dialect, work());
        });
      } catch (e) {
        if (n < waits.length) {
          await new Promise((r) => setTimeout(r, waits[n]));
          continue;
        }
        this.failures++;
        this.failed(e);
        return;
      }
    }
  }

  protected async ask<T>(read: () => Steps<T>): Promise<T> {
    await this.queue;
    return runAsync(this.db, this.dialect, read());
  }

  protected async fetch(read: () => Steps<StoredDoc[]>): Promise<void> {
    const since = new Set<string>();
    this.reads.add(since);
    try {
      let docs: StoredDoc[];
      do {
        since.clear();
        docs = await this.ask(read);
        // Queues are read before the documents are given to the peer: no write
        // may come between.
        for (const d of docs)
          if (
            d.rtype === MAILBOX_RTYPE &&
            !d.removed &&
            !this.holds(d.id, d.rtype)
          )
            this.boxes.set(d.id, await this.ask(() => this.docs.box(d.id)));
        // Something here was removed meanwhile, or written and unloaded again.
      } while (
        docs.some((d) => since.has(d.id) && !this.holds(d.id, d.rtype, true))
      );
      runNow(this.bringIn(docs));
    } finally {
      this.reads.delete(since);
    }
  }

  protected box(box: string) {
    const got = this.boxes.get(box);
    this.boxes.delete(box);
    return got ?? { messages: [], positions: [] };
  }

  /** (While opening. Read ahead by `fetch` otherwise.) */
  protected *gotBox(box: string): Steps {
    if (!this.boxes.has(box)) this.boxes.set(box, yield* this.docs.box(box));
  }

  protected touched(id: string): void {
    for (const since of this.reads) since.add(id);
  }
}

/** Steps that by now need no database. */
function runNow(steps: Steps): void {
  if (!steps.next().done) throw new Error('storage: a read came too late');
}
