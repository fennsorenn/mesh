# Plan: per-document revision history (versioning)

> **Not in the code since 4f4fa8b** (the repo took vspark's redesigned mesh, 2026-12-24). Revision history was deferred (no vspark need); it is kept in git history (dev c02a378). The text below describes the removed implementation.

> Branch: `feature/versioning` · Status: implemented (autonomous session, 2026-10-16)
> This plan is the seed context for a cloud worker. It is a starting point, not an
> airtight spec — the worker is interactive and may ask to refine it.

## Goal

Let an app opt a collection into a per-document revision history: every
committed change to a document leaves a revision the app can list and restore
from (rpg_manager: "show me this character sheet as of last session", "undo
that GM edit from yesterday"). Restoring is an ordinary committed write, so it
syncs, persists, and is undoable like any other edit.

## Constraints

- Committed channel only (retained + `ack: 'authority'`): previews are gestures,
  `runtime` state is not a document edit, `control` is never retained.
- Storage stays app-side, through a hook — the mesh has no durability.
- Off by default; a collection without `history` is unchanged.
- Restore must not bypass the normal write path (grants, validation, acks,
  undo, fan-out all apply).
- Recording happens where persistence happens: after the persistence taps
  succeeded, never for hydration (`put`) or for rolled-back writes.

## Files in scope

- `packages/mesh/src/history.ts` — new: `Revision`, `HistoryStore`,
  `HistoryConfig`, `revKey` (sortable HLC encoding), `memoryHistoryStore`.
- `packages/mesh/src/collection.ts` — `CollectionConfig.history`; record after
  taps in `runTaps`; `collection.history` API (`list`, `get`, `restore`).
- `packages/mesh/src/index.ts` — exports.
- `packages/mesh/test/history.test.ts`.
- `dev-notes/modules/mesh.md` — "Revision history" section.

## Out of scope

- A built-in client↔server protocol for reading history (see Approach §5).
- Subtree restore (restoring a document *and* its descendants as of a time).
- Coalescing revisions (e.g. several commits within N seconds → one).
- Diffs/visual comparison (the app compares snapshots).

## Approach

### 1. What is recorded — snapshots, not an op log

One `Revision` per committed change, carrying the **committed document after
the change** (`replica.raw`, overlay-free) plus what produced it:

```ts
interface Revision<T> {
  rtype: string; id: string;
  rev: string;        // sortable encoding of v (revKey) — unique per document
  v: HLC;             // the change's stamp
  op: 'upsert' | 'patch' | 'remove';
  path?: string;      // single-path patch target ('' / absent = whole doc or merge)
  doc?: T;            // committed doc after the change; absent for remove
  origin: string;     // participant that authored it
  at: number;         // wall-clock ms on the recording peer
}
```

**Decided:** snapshots over an op log. Restore becomes "write this document",
with no replay engine; per-path LWW stamps would make faithful op replay
complicated (a replayed patch can lose to a newer path stamp). Documents are
small JSON; storage cost is the app's call via retention. `op`/`path` keep the
"what changed" signal for UIs.

### 2. Where it is recorded

**Decided:** history is a peer-local collection option
(`peer.collection(rtype, { history })`), not part of the shared `ModelDecl` —
only the durable peer that persists the collection should record it (normally
the server deciding writes). It runs in `Collection.runTaps` **after** all
persistence taps returned: a tap that throws nacks and rolls the write back,
so recording first would leave revisions for writes that never happened.
`runTaps` already skips hydration and restored (rolled-back) changes and
non-retained channels.

**Decided:** history failures never reject a write — the document is the source
of truth, history is derived. A synchronous throw or a rejected promise from the
store is logged.

Optional `record(change) => boolean` filter for apps that want to skip some
commits (e.g. bulk imports).

### 3. Retention

`retention: { maxRevisions?, maxAgeMs? }` per collection. After each append the
mesh calls `store.prune?.(rtype, id, retention)`; the store enforces it (an SQL
`DELETE … ORDER BY rev DESC OFFSET n`, or the memory store's array trim).
**Decided:** retention is enforced by the store, prompted per document after
append — the mesh can't see app storage, and per-doc pruning keeps the work
proportional to writes. Pruning never removes the newest revision.

### 4. Restore = a normal committed write

`collection.history.restore(id, rev, opts?)`:

- fetches the revision from the store;
- `doc` present → `collection.set(id, '', doc, opts)` (whole-document upsert;
  resurrects a removed document because its stamp is fresh);
- `op === 'remove'` → `collection.remove(id, opts)`.

So it goes through validation, grants, the authority's ack, persistence, fan-out
and **this peer's undo stack** (undoable), and it records a new revision itself
(history is append-only). **Decided:** restore writes the whole document, not a
diff — fields added since that revision are dropped, which is what "restore" means.

### 5. Reading history from clients

The store lives on the server; clients reach it through the app's own
request/reply (`collection.request(..., { to: server })` on `control`), checking
the requester's read grant before answering. A client restores by writing the
revision's `doc` itself (`col.set(id, '', rev.doc)`) — undoable on *its* stack,
which is usually what a UI wants. **Decided:** no built-in history protocol in
this change: it needs a reserved rtype or a new message kind plus grant rules
for history reads, a design worth the user's review. Recorded as follow-up.

**Decided:** retention by age (`maxAgeMs`) is measured against the store's
wall clock at prune time, and the newest revision always survives.

### 6. Reference store

`memoryHistoryStore()` — in-memory, newest-first lists, implements `prune`.
For tests and small apps; real apps implement `HistoryStore` over their DB
(rpg_manager: a Postgres `revisions(rtype, id, rev, op, path, doc jsonb,
origin, at)` table with an index on `(rtype, id, rev desc)`).

## Interplay

- **Residency:** independent — history lives in app storage, eviction doesn't
  touch it; a restore needs the document's root resident like any write
  (`retain` on the server).
- **Undo:** restore is a committed write, so `undo()` reverts a restore.
- **Corrections:** the authority records the corrected document (the tap sees
  the corrected change).
- **Removes via `removeTree`:** each removed document gets its own `remove`
  revision.

## Acceptance / verification

- `pnpm -r test` / `pnpm -r typecheck` pass.
- `history.test.ts`: records create/patch/merge/remove from local and remote
  writers with committed docs (not previews); nothing for previews, `put`
  hydration, or a write rejected by a throwing persistence tap; list order +
  limit; retention; restore of an earlier version and of a removal, restore
  resurrecting a deleted doc, restore undone by `undo()`, client-side restore
  syncing to the server; config rejected on a non-committed collection; store
  failures don't reject writes.

## Output

Merged into `dev` (autonomous session).
