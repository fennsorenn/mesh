/**
 * Per-type lazy loading (plan: dev-notes/plans/lazy-types.md). A type declared
 * `lazy` is a load boundary: a peer with a loader keeps only what it was asked
 * for in memory, and brings the rest in through the model's `load` or the
 * peer's loader before it reads, decides or serves it.
 *
 * - A `'node'` load brings a document's load unit (its nearest lazy
 *   ancestor-or-self and the non-lazy documents below it, down to the next
 *   lazy ones) and the path from it up to the root; a `'subtree'` load brings
 *   everything below a document. Loaders put documents through `put` /
 *   `putTombstone`.
 * - Every node is incomplete until a `'subtree'` load covered it or the app
 *   marked it complete. Checks that read under an incomplete node, or a
 *   document not known, refuse the write ('incomplete'); a load that fails
 *   refuses the writes waiting on it ('load-failed').
 * - A load that finds nothing records the id as absent until it is unloaded.
 *   Only a peer that loads acts on `lazy`, and it decides its tree, so every
 *   write to the tree passes through it.
 * - A subtree nothing holds (subscriptions, pending writes, local observers,
 *   retains) can be unloaded; its ancestors become incomplete.
 *
 * The peer owns the replica and the containment index; this module keeps the
 * loading state and asks the peer through `LazyHost`.
 */
import type {
  LoadRequest,
  ModelDecl,
  RemovedDoc,
  ReadDecl,
  StoreView,
} from "./collection.js";
import type { Position } from "./containment.js";
import type { HLC } from "./sync.js";

/** A loader for every type whose model has no `load` of its own (or whose
 *  `load` returned `undefined`). */
export interface MeshLoader {
  load(
    req: LoadRequest,
  ): Promise<null | undefined | void> | null | undefined | void;
  /** Bring the documents of `types` below `root` in, each with the path up to
   *  `root`, and nothing else: for a subscription that names types. Without
   *  it, everything below `root` is loaded. */
  loadTypes?(root: NodeRef, types: readonly string[]): Promise<void> | void;
  /** The stored children of `parent` next to `at` (`except` left out): the
   *  one `at` names and the nearest on the side the place is open to; for
   *  `'start'` and `'end'` the first and the last. None that has no order
   *  key. Without it, a place below a parent that isn't complete here is
   *  worked out from the siblings in memory. */
  siblings?(
    parent: NodeRef,
    at: Position,
    except: string,
  ): Promise<StoredSibling[]> | StoredSibling[];
  /** The saved documents that removal `v` of `ref` took, `ref` first and
   *  parents before their children, if they are still kept: asked for when an
   *  undo wants them and this peer hasn't them (all) in memory. */
  removed?(
    ref: NodeRef,
    v: HLC,
  ): Promise<RemovedDoc[] | undefined> | RemovedDoc[] | undefined;
}

export interface StoredSibling {
  id: string;
  order: string;
}

export interface NodeRef {
  rtype: string;
  id: string;
}

export interface UnloadResult {
  unloaded: boolean;
  /** Why not: something holds it, it is loading, or its type is not lazy
   *  (nor below a lazy one), so it is always in memory. */
  reason?: "held" | "loading" | "not-lazy";
  /** The ids dropped from memory. */
  ids?: string[];
}

/** The public face, `peer.lazy`. */
export interface LazyApi {
  /** Is loading on here (a loader, or a model with `load`)? */
  readonly active: boolean;
  /** Bring `ref` into memory: its load unit (`'node'`) or everything below
   *  it (`'subtree'`). Resolves at once when already there. */
  ensure(ref: NodeRef, scope?: "node" | "subtree"): Promise<void>;
  /** Load `ref`'s subtree and keep it in memory until the returned release
   *  is called (server code reading or writing outside any subscription). */
  retain(ref: NodeRef): Promise<() => void>;
  /** Drop `ref`'s subtree from memory now, if nothing holds it. */
  unload(ref: NodeRef): UnloadResult;
  /** Mark nodes complete: the app knows nothing below them is left in
   *  storage only (during a load, or at startup). */
  markComplete(ids: Iterable<string>): void;
  isComplete(id: string): boolean;
  isLoading(id: string): boolean;
  /** Is loading on here, and `rtype` loaded on demand: lazy, or possibly
   *  below a lazy type? The rest is to be in memory from the start. */
  affected(rtype: string): boolean;
  /** Fires after an unload with the unit and the ids dropped. */
  onUnload(cb: (ref: NodeRef, ids: string[]) => void): () => void;
}

/** Why a write was refused by lazy loading; becomes the rejection reason. */
export class LazyRefusal extends Error {
  constructor(
    readonly reason: "incomplete" | "load-failed",
    detail: string,
  ) {
    super(`${reason}: ${detail}`);
  }
}

/** What lazy loading needs from the peer. */
export interface LazyHost {
  modelOf(rtype: string): ModelDecl<any> | undefined;
  /** In memory: the document, or its tombstone. */
  holds(rtype: string, id: string): boolean;
  parentOf(id: string): string | null;
  rtypeOf(id: string): string | undefined;
  /** `id` and everything below it in the containment index. */
  subtree(id: string): string[];
  /** Does anything hold one of `ids` in memory (a subscription covering it,
   *  a pending write, a local observer)? `root` is the unit's root. */
  held(root: string, ids: ReadonlySet<string>): boolean;
  /** Drop (rtype, id) from memory without telling taps, observers or peers. */
  unloadLocal(rtype: string, id: string): void;
  now(): number;
  /** Is a set open, which may still be refused? */
  deciding(): boolean;
}

export interface LazyOptions {
  loader?: MeshLoader;
  unloadIdleMs?: number;
}

export class Lazy implements LazyApi {
  readonly active: boolean;
  private readonly complete = new Set<string>();
  /** By document, the types of which all below it are in memory, where not
   *  everything is. */
  private readonly completeFor = new Map<string, Set<string>>();
  /** Roots of the units that are in memory whole. */
  private readonly whole = new Set<string>();
  /** `rtype\0id`: of that type, there is none. */
  private readonly absent = new Set<string>();
  private readonly failed = new Set<string>();
  private readonly inflight = new Map<string, Promise<void>>();
  /** How many loads of an id are under way. */
  private readonly loading = new Map<string, number>();
  private readonly retains = new Map<string, number>();
  /** Lazy unit roots in memory, with when they were last used. */
  private readonly units = new Map<string, number>();
  private readonly unloadObservers: ((ref: NodeRef, ids: string[]) => void)[] =
    [];
  private sweepTimer: ReturnType<typeof setInterval> | undefined;

  constructor(
    private readonly host: LazyHost,
    private readonly opts: LazyOptions,
    /** Of the models: has one a `load`, is one lazy? */
    has: { load: boolean; lazy: boolean },
  ) {
    // With no lazy type, everything is in memory.
    this.active = has.lazy && (!!opts.loader || has.load);
    if (this.active && opts.unloadIdleMs !== undefined) {
      const every = Math.max(10, Math.floor(opts.unloadIdleMs / 2));
      this.sweepTimer = setInterval(() => this.sweep(), every);
      (this.sweepTimer as { unref?: () => void }).unref?.();
    }
  }

  close(): void {
    if (this.sweepTimer) clearInterval(this.sweepTimer);
  }

  // --- what is where ---------------------------------------------------------

  /** Is `rtype` loaded on demand here (see `onDemand`)? */
  affected(rtype: string): boolean {
    return this.active && this.onDemand(rtype);
  }

  /** Does this peer bring documents of `rtype` in from its own storage? */
  loads(rtype: string): boolean {
    return !!this.opts.loader || !!this.host.modelOf(rtype)?.load;
  }

  /** Is `rtype` lazy itself, or possibly below a lazy type (through its
   *  declared parent types)? */
  onDemand(rtype: string): boolean {
    const seen = new Set([rtype]);
    for (const t of seen) {
      const m = this.host.modelOf(t);
      if (m?.lazy) return true;
      for (const p of m?.parents ?? []) seen.add(p);
    }
    return false;
  }

  /** In memory, or known not to exist. */
  known(rtype: string, id: string): boolean {
    return this.host.holds(rtype, id) || this.absent.has(`${rtype}\0${id}`);
  }

  isComplete(id: string): boolean {
    return this.complete.has(id);
  }

  /** Is every document of `types` below `id` in memory? */
  isCompleteFor(id: string, types: readonly string[]): boolean {
    const some = this.completeFor.get(id);
    return (
      this.complete.has(id) || (!!some && types.every((t) => some.has(t)))
    );
  }

  /** `id` now sits somewhere else: what was complete above it no longer is,
   *  unless everything below `id` is in memory. */
  moved(id: string): void {
    if (!this.active || this.complete.has(id)) return;
    // (Not known which it came from, nor whether that one was whole.)
    const unit = this.unitOf(id);
    if (unit !== undefined && unit !== id) this.whole.delete(unit);
    const seen = new Set<string>();
    for (
      let cur = this.host.parentOf(id);
      cur && !seen.has(cur);
      cur = this.host.parentOf(cur)
    ) {
      seen.add(cur);
      this.complete.delete(cur);
      this.completeFor.delete(cur);
    }
  }

  isLoading(id: string): boolean {
    return this.loading.has(id);
  }

  markComplete(ids: Iterable<string>): void {
    for (const id of ids) this.complete.add(id);
  }

  /** The nearest lazy ancestor-or-self of `id` in memory: its unit root. */
  private unitOf(id: string): string | undefined {
    const seen = new Set<string>();
    for (let cur: string | null = id; cur && !seen.has(cur);) {
      seen.add(cur);
      const t = this.host.rtypeOf(cur);
      if (t && this.host.modelOf(t)?.lazy) return cur;
      cur = this.host.parentOf(cur);
    }
    return undefined;
  }

  /** `id` was read or written: its unit's idle time starts over. */
  touch(id: string): void {
    if (this.opts.unloadIdleMs === undefined) return;
    const u = this.unitOf(id);
    if (u !== undefined) this.units.set(u, this.host.now());
  }

  // --- loading ---------------------------------------------------------------

  ensure(ref: NodeRef, scope: "node" | "subtree" = "node"): Promise<void> {
    if (!this.active) return Promise.resolve();
    if (scope === "node" && this.known(ref.rtype, ref.id)) {
      this.touch(ref.id);
      return Promise.resolve();
    }
    if (scope === "subtree" && this.complete.has(ref.id)) {
      this.touch(ref.id);
      return Promise.resolve();
    }
    return this.load(ref, scope);
  }

  private load(ref: NodeRef, scope: "node" | "subtree"): Promise<void> {
    return this.once(ref, scope, () =>
      this.run({ rtype: ref.rtype, id: ref.id, scope }),
    );
  }

  /** Bring every document of `types` below `ref` in. */
  async ensureTypes(ref: NodeRef, types: readonly string[]): Promise<void> {
    const { loader } = this.opts;
    if (!loader?.loadTypes || this.host.modelOf(ref.rtype)?.load)
      return this.ensure(ref, "subtree");
    await this.ensure(ref, "node");
    if (!this.active || this.isCompleteFor(ref.id, types)) return;
    const all = [...types].sort();
    await this.once(ref, `types ${JSON.stringify(all)}`, async () => {
      await loader.loadTypes!({ rtype: ref.rtype, id: ref.id }, all);
      if (this.host.rtypeOf(ref.id) === undefined) return;
      this.completeFor.set(
        ref.id,
        new Set([...(this.completeFor.get(ref.id) ?? []), ...all]),
      );
      const now = this.host.now();
      for (const id of this.host.subtree(ref.id)) {
        const u = this.unitOf(id);
        if (u !== undefined && !this.units.has(u)) this.units.set(u, now);
      }
    });
  }

  private once(
    ref: NodeRef,
    what: string,
    run: () => Promise<void>,
  ): Promise<void> {
    const k = `${what}\0${ref.rtype}\0${ref.id}`;
    let p = this.inflight.get(k);
    if (!p) {
      this.loading.set(ref.id, (this.loading.get(ref.id) ?? 0) + 1);
      // A storage that takes part in the open set would answer with what that
      // wrote, refused or not. (A set is over before anything awaited is.)
      p = (
        this.host.deciding() ? Promise.resolve().then(run) : run()
      ).finally(() => {
        this.inflight.delete(k);
        const left = (this.loading.get(ref.id) ?? 1) - 1;
        if (left > 0) this.loading.set(ref.id, left);
        else this.loading.delete(ref.id);
      });
      this.inflight.set(k, p);
    }
    return p;
  }

  private async run(req: LoadRequest): Promise<void> {
    let found: null | undefined | void = undefined;
    try {
      const own = this.host.modelOf(req.rtype)?.load;
      if (own) found = await own(req);
      if (found === undefined && this.opts.loader)
        found = await this.opts.loader.load(req);
    } catch (e) {
      this.failed.add(req.id);
      throw e;
    }
    this.failed.delete(req.id);
    if (found === null || !this.host.holds(req.rtype, req.id)) {
      if (!this.host.holds(req.rtype, req.id)) 
        this.absent.add(`${req.rtype}\0${req.id}`);
      return;
    }
    if (req.scope === "subtree")
      for (const id of this.host.subtree(req.id)) this.complete.add(id);
    // Every lazy unit now in memory under (or at) what was loaded.
    const now = this.host.now();
    const roots =
      req.scope === "subtree" ? this.host.subtree(req.id) : [req.id];
    for (const id of roots) {
      const u = this.unitOf(id);
      if (u === undefined) continue;
      this.units.set(u, now);
      this.whole.add(u);
    }
  }

  /** Is the unit under `root` in memory whole? (What sits below no lazy
   *  document always is.) */
  isWhole(root: string): boolean {
    const t = this.host.rtypeOf(root);
    return (
      !this.active ||
      this.whole.has(root) ||
      this.complete.has(root) ||
      (t !== undefined && !this.host.modelOf(t)?.lazy)
    );
  }

  /** Load the unit that document `id`, of one of `rtypes`, is in. */
  async ensureUnit(id: string, rtypes: readonly string[]): Promise<void> {
    for (const rtype of rtypes) {
      if (this.host.rtypeOf(id) !== undefined) break;
      if (this.affected(rtype)) await this.ensure({ rtype, id }, 'node');
    }
    const root = this.unitOf(id);
    if (root === undefined || this.isWhole(root)) return;
    // It may be here without the rest: as the way to what is below it.
    await this.load({ rtype: this.host.rtypeOf(root)!, id: root }, 'node');
  }

  /** The loads a write needs before it can be decided: its document, the
   *  parent it names, and what its type's check declares it reads. */
  async prepare(
    target: NodeRef,
    parentOf: () => NodeRef | null | undefined,
    reads: () => ReadDecl[],
  ): Promise<void> {
    if (this.affected(target.rtype)) await this.ensure(target, "node");
    const p = parentOf();
    if (p && this.affected(p.rtype)) await this.ensure(p, "node");
    for (const r of reads()) await this.ensure(r, r.scope ?? "node");
  }

  /** Would deciding a write to (rtype, id) here need a load first? */
  needsLoad(rtype: string, id: string): boolean {
    return this.affected(rtype) && !this.known(rtype, id);
  }

  /** Why a write this peer decides can't be checked yet, if it can't. */
  refusal(
    rtype: string,
    id: string,
    wholeDoc: boolean,
  ): LazyRefusal | undefined {
    if (!this.affected(rtype)) return undefined;
    if (this.failed.has(id))
      return new LazyRefusal(
        "load-failed",
        `${rtype}/${id} could not be loaded`,
      );
    if (!wholeDoc && !this.known(rtype, id))
      return new LazyRefusal("incomplete", `${rtype}/${id} is not loaded`);
    return undefined;
  }

  /** `store` for a check this peer decides: reading what is not loaded
   *  throws, so a write is never decided on partial data. */
  guard(store: StoreView): StoreView {
    if (!this.active) return store;
    const loaded = <V>(rtype: string, id: string, v: V): V => {
      if (v === undefined && this.affected(rtype) && !this.known(rtype, id))
        throw new LazyRefusal(
          "incomplete",
          `the check read ${rtype}/${id}, which is not loaded; declare it in reads`,
        );
      return v;
    };
    return {
      get: <D>(rtype: string, id: string) =>
        loaded(rtype, id, store.get<D>(rtype, id)),
      parentOf: (rtype: string, id: string) =>
        loaded(rtype, id, store.parentOf(rtype, id)),
      descendants: (rootId: string, rtype?: string) => {
        if (!this.complete.has(rootId))
          throw new LazyRefusal(
            "incomplete",
            `the check listed below ${rootId}, which is not complete; declare it in reads with scope 'subtree'`,
          );
        return store.descendants(rootId, rtype);
      },
    };
  }

  // --- holding and unloading -------------------------------------------------

  async retain(ref: NodeRef): Promise<() => void> {
    await this.ensure(ref, "subtree");
    this.retains.set(ref.id, (this.retains.get(ref.id) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const n = (this.retains.get(ref.id) ?? 1) - 1;
      if (n > 0) this.retains.set(ref.id, n);
      else this.retains.delete(ref.id);
      this.touch(ref.id);
    };
  }

  /** Is `root`'s unit (ids) held by a retain at or above it? */
  private retained(root: string, ids: ReadonlySet<string>): boolean {
    for (const r of this.retains.keys()) {
      if (ids.has(r)) return true;
      for (
        let cur = this.host.parentOf(root);
        cur;
        cur = this.host.parentOf(cur)
      )
        if (cur === r) return true;
    }
    return false;
  }

  unload(ref: NodeRef): UnloadResult {
    const root = this.unitOf(ref.id);
    if (root === undefined || !this.active)
      return { unloaded: false, reason: "not-lazy" };
    const ids = this.host.subtree(root);
    const set = new Set(ids);
    const ancestors: string[] = [];
    for (let cur = this.host.parentOf(root); cur; cur = this.host.parentOf(cur))
      ancestors.push(cur);
    for (const id of ids)
      if (this.isLoading(id)) return { unloaded: false, reason: "loading" };
    if (this.retained(root, set) || this.host.held(root, set))
      return { unloaded: false, reason: "held" };
    // Children first, so no document is ever in memory without its parent.
    for (const id of [...ids].reverse()) {
      const t = this.host.rtypeOf(id);
      if (t) {
        this.host.unloadLocal(t, id);
        this.absent.delete(`${t}\0${id}`);
      }
      this.complete.delete(id);
      this.completeFor.delete(id);
      this.whole.delete(id);
      this.units.delete(id);
    }
    // Its ancestors now have something below them left in storage only.
    for (const a of ancestors) {
      this.complete.delete(a);
      this.completeFor.delete(a);
    }
    const unitRef = { rtype: this.host.rtypeOf(root) ?? ref.rtype, id: root };
    for (const cb of [...this.unloadObservers]) cb(unitRef, ids);
    return { unloaded: true, ids };
  }

  private sweep(): void {
    const idle = this.opts.unloadIdleMs;
    if (idle === undefined) return;
    const now = this.host.now();
    for (const [root, at] of [...this.units]) {
      if (now - at < idle) continue;
      const t = this.host.rtypeOf(root);
      if (!t) {
        this.units.delete(root);
        continue;
      }
      const r = this.unload({ rtype: t, id: root });
      if (r.unloaded || r.reason === "not-lazy") this.units.delete(root);
    }
  }

  onUnload(cb: (ref: NodeRef, ids: string[]) => void): () => void {
    this.unloadObservers.push(cb);
    return () => {
      const i = this.unloadObservers.indexOf(cb);
      if (i >= 0) this.unloadObservers.splice(i, 1);
    };
  }
}
