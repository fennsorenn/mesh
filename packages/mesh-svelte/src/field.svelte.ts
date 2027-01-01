/**
 * Bind one control to one field of one document — preview while editing,
 * commit once on release (mesh-react's `useMeshField`).
 *
 *   const name = meshField(notes, note.id, 'title', '');
 *   <input {...name.attrs()} />
 *   <!-- or -->
 *   <input bind:value={name.value} onblur={() => name.commit()} />
 *
 * Typing previews (the `preview` channel: everyone sees it, nothing is
 * persisted or logged, throttled to `previewIntervalMs`); blur commits once —
 * one undo step. While the user is mid-edit the draft wins, so a concurrent
 * edit from another peer can't yank the text out from under them; outside an
 * edit the field tracks the document live. The draft holds exactly what was
 * typed, so intermediate states ('1.', '-') survive until commit.
 *
 * Created in a component, or in an effect, an edit that is still open when that
 * goes away is given up, as `cancel` does. Elsewhere, call `cancel` yourself.
 *
 * A field belongs to one (collection, id, path). For a reactive id, create it
 * in a `$derived` — a new id gets a fresh field with no stale draft.
 */
import { getPath, type Collection } from '@fennsorenn/mesh';
import { MeshSelector } from './selector.js';

export interface MeshFieldOptions<V> {
  /** Convert the raw input string for `attrs()` / string inputs. Defaults to
   *  identity (string); pass `Number` for numeric inputs. */
  parse?: (raw: string) => V;
  /** Show the in-progress edit to everyone while it's being typed (default).
   *  Turn off for values that are expensive or broken half-typed. */
  livePreview?: boolean;
  /** Minimum ms between previews sent while editing (default 33). The control
   *  shows every change at once regardless; the commit carries the final value. */
  previewIntervalMs?: number;
}

export interface MeshFieldAttrs<V> {
  value: V;
  oninput: (e: Event) => void;
  onblur: () => void;
}

export class MeshField<V, T extends object = Record<string, unknown>> {
  #draft = $state.raw<{ v: V } | null>(null);
  /** The committed value this gesture started from. A live preview overlays
   *  the document, so by commit time the *read* value has caught up with the
   *  draft — comparing against it would drop every edit as a no-op. */
  #gesture: { base: V | undefined } | null = null;
  #lastPreviewAt = 0;
  /** Is a preview of ours out? It stays until a commit or `cancel` ends it. */
  #previewed = false;
  readonly #stored: MeshSelector<T, V | undefined>;
  readonly #live: boolean;
  readonly #interval: number;
  readonly #parse: (raw: string) => V;

  constructor(
    readonly collection: Collection<T>,
    readonly id: string,
    readonly path: string,
    readonly fallback: V,
    opts: MeshFieldOptions<V> = {}
  ) {
    this.#live = opts.livePreview !== false;
    this.#interval = opts.previewIntervalMs ?? 33;
    this.#parse = opts.parse ?? ((raw: string) => raw as unknown as V);
    this.#stored = new MeshSelector(
      collection,
      id,
      (c) => getPath(c.get(id), path) as V | undefined
    );
    try {
      $effect(() => () => this.cancel());
    } catch {
      // Created outside of any component or effect: nothing to end with.
    }
  }

  /** Current value: the in-flight draft while editing, else the document's.
   *  Assigning previews (so `bind:value` works); commit separately. */
  get value(): V {
    const d = this.#draft;
    return d ? d.v : (this.#stored.current ?? this.fallback);
  }
  set value(v: V) {
    this.preview(v);
  }

  /** Whether an edit is in progress (a draft exists). */
  get editing(): boolean {
    return this.#draft !== null;
  }

  #committed(): V | undefined {
    return getPath(this.collection.replica.raw(this.id), this.path) as
      | V
      | undefined;
  }

  /** Live, uncommitted change: a preview everyone sees, no undo entry. */
  preview = (v: V): void => {
    if (!this.#gesture) this.#gesture = { base: this.#committed() };
    this.#draft = { v };
    if (!this.#live || !this.collection.get(this.id)) return;
    const now = Date.now();
    if (now - this.#lastPreviewAt < this.#interval) return;
    this.#lastPreviewAt = now;
    this.#previewed = true;
    this.collection.set(this.id, this.path, v, { channel: 'preview' });
  };

  /** Commit — one undo step. Omit `v` to commit the current draft. */
  commit = (v?: V): void => {
    const g = this.#gesture;
    this.#gesture = null;
    const next = v !== undefined ? v : this.#draft?.v;
    this.#draft = null;
    // Genuinely unchanged: nothing to commit, and nothing left to preview.
    if (next === undefined || next === (g ? g.base : this.#committed()))
      return this.cancel();
    this.#previewed = false;
    if (this.collection.get(this.id)) this.collection.set(this.id, this.path, next);
  };

  /** Give the edit up: the field shows the document again, here and everywhere.
   *  A field created in a component does it by itself when that goes. */
  cancel = (): void => {
    this.#gesture = null;
    this.#draft = null;
    if (this.#previewed) this.collection.cancelPreview(this.id, this.path);
    this.#previewed = false;
  };

  /** Commit without a gesture, for discrete controls (checkbox, select). */
  set = (v: V): void => this.commit(v);

  /** Spread onto an `<input>`: `<input {...field.attrs()} />`. */
  attrs(): MeshFieldAttrs<V> {
    return {
      value: this.value,
      oninput: (e: Event) =>
        this.preview(
          this.#parse((e.currentTarget as HTMLInputElement).value)
        ),
      onblur: () => this.commit(),
    };
  }
}

export function meshField<V, T extends object = Record<string, unknown>>(
  col: Collection<T>,
  id: string,
  path: string,
  fallback: V,
  opts?: MeshFieldOptions<V>
): MeshField<V, T> {
  return new MeshField(col, id, path, fallback, opts);
}
