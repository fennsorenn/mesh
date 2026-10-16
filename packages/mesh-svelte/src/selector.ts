/**
 * Reactive reads over a collection, for Svelte 5.
 *
 * Each binding is an object with a reactive `current` getter. It subscribes to
 * the collection (`Collection.observe`) only while something reactive reads it
 * — an effect, a `$derived`, a template — via `createSubscriber`, and stops
 * when the last reader goes away. Between changes `current` is referentially
 * stable (the derived value is cached and only recomputed on a matching
 * change), mirroring mesh-react's `useMeshSelector`. Read outside any reactive
 * context, `current` is computed fresh.
 *
 * Arguments are plain values. For reactive arguments, create the binding in a
 * `$derived`: `const doc = $derived(meshDoc(col, id))` — a new id gives a new
 * binding, and the old one unsubscribes on its own.
 */
import { createSubscriber } from 'svelte/reactivity';
import {
  getPath,
  type AppliedChange,
  type Collection,
  type Selector,
  type WriteHandle,
  type WriteOpts,
} from '@fennsorenn/mesh';

export interface Reactive<R> {
  /** The current value; reactive when read inside an effect/derived/template. */
  readonly current: R;
}

export interface MeshSelectorOptions<T> {
  /** Ignore changes the value does not depend on (e.g. previews the app shows
   *  some other way), so a high-rate stream of them does not invalidate readers. */
  skip?: (change: AppliedChange<T>) => boolean;
}

/** Core binding: a derived value over a collection, recomputed when a change
 *  matching `selector` applies. `compute` must be pure over the collection. */
export class MeshSelector<T extends object, R> implements Reactive<R> {
  #value: R | undefined;
  #live = false;
  readonly #subscribe: () => void;
  readonly #compute: (col: Collection<T>) => R;

  constructor(
    readonly collection: Collection<T>,
    readonly selector: Selector,
    compute: (col: Collection<T>) => R,
    opts?: MeshSelectorOptions<T>
  ) {
    this.#compute = compute;
    const skip = opts?.skip;
    this.#subscribe = createSubscriber((update) => {
      this.#value = compute(collection);
      this.#live = true;
      const off = collection.observe(selector, (change) => {
        if (skip?.(change)) return;
        this.#value = compute(collection);
        update();
      });
      return () => {
        off();
        this.#live = false;
        this.#value = undefined;
      };
    });
  }

  get current(): R {
    this.#subscribe();
    return this.#live ? (this.#value as R) : this.#compute(this.collection);
  }
}

export function meshSelector<T extends object, R>(
  col: Collection<T>,
  sel: Selector,
  compute: (col: Collection<T>) => R,
  opts?: MeshSelectorOptions<T>
): MeshSelector<T, R> {
  return new MeshSelector(col, sel, compute, opts);
}

/** One document, overlay-aware (previews show). */
export function meshDoc<T extends object>(
  col: Collection<T>,
  id: string
): Reactive<T | undefined> {
  return new MeshSelector(col, id, (c) => c.get(id));
}

/** This collection's docs within the containment subtree under `rootId`. */
export function meshSubtree<T extends object>(
  col: Collection<T>,
  rootId: string
): Reactive<T[]> {
  return new MeshSelector(col, { subtree: rootId }, (c) => c.subtree(rootId));
}

/** Direct children of `id` in this collection. */
export function meshChildren<T extends object>(
  col: Collection<T>,
  id: string
): Reactive<T[]> {
  return new MeshSelector(col, { subtree: id }, (c) => c.children(id));
}

/** Every doc in the collection. */
export function meshAll<T extends object>(col: Collection<T>): Reactive<T[]> {
  return new MeshSelector(col, '**', (c) => c.all());
}

export interface MeshValue<V> {
  /** The value at `path` (overlay-aware). Assigning writes it with the
   *  binding's default options, so `bind:value={v.current}` works — but note
   *  that commits on every input; use `meshField` for typed controls. */
  current: V | undefined;
  /** Write the value; `{ channel: 'preview' }` writes lossily while
   *  interacting — the landing committed write clears the overlay everywhere. */
  set(value: V, opts?: WriteOpts): WriteHandle;
}

/** Bind one dotted-path value of one document (mesh-react's `useMeshValue`). */
export function meshValue<
  V = unknown,
  T extends object = Record<string, unknown>,
>(
  col: Collection<T>,
  id: string,
  path: string,
  defaults?: WriteOpts
): MeshValue<V> {
  const sel = new MeshSelector(
    col,
    id,
    (c) => getPath(c.get(id), path) as V | undefined
  );
  const set = (v: V, opts?: WriteOpts): WriteHandle =>
    col.set(id, path, v, opts ?? defaults);
  return {
    get current() {
      return sel.current;
    },
    set current(v: V | undefined) {
      set(v as V);
    },
    set,
  };
}
