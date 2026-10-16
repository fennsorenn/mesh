/**
 * Per-document revision history — an opt-in, peer-local collection feature.
 *
 * The peer that persists a collection (normally the server deciding its
 * writes) records one revision per committed change: the committed document
 * after it, plus what produced it. Storage is the app's, through
 * `HistoryStore`. Restoring is an ordinary committed write, so it syncs,
 * persists and is undoable like any other edit.
 *
 * Design: dev-notes/plans/versioning.md.
 */
import type { HLC } from './sync.js';
import type { DocOp } from './wire.js';
import type { AppliedChange } from './replica.js';

export interface Revision<T = unknown> {
  rtype: string;
  id: string;
  /** Sortable encoding of `v` (see {@link revKey}); unique per document. */
  rev: string;
  v: HLC;
  op: DocOp;
  /** Single-path patch target; absent for whole-document and merge writes. */
  path?: string;
  /** The committed document after the change; absent for a remove. */
  doc?: T;
  /** The participant that authored the change. */
  origin: string;
  /** Wall-clock ms on the recording peer. */
  at: number;
}

export interface RetentionPolicy {
  /** Keep at most this many revisions per document (newest kept). */
  maxRevisions?: number;
  /** Drop revisions older than this (by `at`); the newest is always kept. */
  maxAgeMs?: number;
}

export interface HistoryListOptions {
  /** At most this many, newest first. */
  limit?: number;
  /** Only revisions older than this `rev` (paging). */
  before?: string;
}

/** App-side storage for revisions. Methods may be sync or async. */
export interface HistoryStore {
  append(rev: Revision): void | Promise<void>;
  /** Newest first. */
  list(
    rtype: string,
    id: string,
    opts?: HistoryListOptions
  ): Revision[] | Promise<Revision[]>;
  get(
    rtype: string,
    id: string,
    rev: string
  ): Revision | undefined | Promise<Revision | undefined>;
  /** Enforce `policy` for one document; called after each append when the
   *  collection declares a retention policy. Must keep the newest revision. */
  prune?(rtype: string, id: string, policy: RetentionPolicy): void | Promise<void>;
}

export interface HistoryConfig<T = unknown> {
  store: HistoryStore;
  retention?: RetentionPolicy;
  /** Skip recording a change (e.g. bulk imports). Default: record all. */
  record?: (change: AppliedChange<T>) => boolean;
  /** Wall clock for `Revision.at` (tests). */
  now?: () => number;
}

/** Sortable string form of an HLC: zero-padded time and counter, then the
 *  peer id. Lexicographic order = HLC order. */
export function revKey(v: HLC): string {
  return `${String(v.t).padStart(15, '0')}.${String(v.c).padStart(6, '0')}.${v.n}`;
}

/** In-memory reference store: tests and small apps. */
export function memoryHistoryStore(): HistoryStore & {
  /** Every revision held, oldest first (inspection). */
  all(): Revision[];
} {
  const byDoc = new Map<string, Revision[]>(); // oldest first
  const key = (rtype: string, id: string) => `${rtype}\u0000${id}`;
  return {
    append(rev) {
      const k = key(rev.rtype, rev.id);
      const list = byDoc.get(k) ?? [];
      list.push(rev);
      list.sort((a, b) => (a.rev < b.rev ? -1 : a.rev > b.rev ? 1 : 0));
      byDoc.set(k, list);
    },
    list(rtype, id, opts) {
      let out = [...(byDoc.get(key(rtype, id)) ?? [])].reverse();
      if (opts?.before !== undefined)
        out = out.filter((r) => r.rev < opts.before!);
      return opts?.limit !== undefined ? out.slice(0, opts.limit) : out;
    },
    get(rtype, id, rev) {
      return byDoc.get(key(rtype, id))?.find((r) => r.rev === rev);
    },
    prune(rtype, id, policy) {
      const k = key(rtype, id);
      let list = byDoc.get(k);
      if (!list?.length) return;
      const newest = list[list.length - 1];
      if (policy.maxAgeMs !== undefined) {
        const cutoff = Date.now() - policy.maxAgeMs;
        list = list.filter((r) => r === newest || r.at >= cutoff);
      }
      if (policy.maxRevisions !== undefined)
        list = list.slice(-Math.max(1, policy.maxRevisions));
      byDoc.set(k, list);
    },
    all() {
      return [...byDoc.values()].flat();
    },
  };
}
