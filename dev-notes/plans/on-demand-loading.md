# Plan: on-demand loading and eviction (residency)

> **Not in the code since 4f4fa8b** (the repo took vspark's redesigned mesh, 2026-12-24). Residency conflicts with the home of a document's tree deciding it; it is kept in git history (dev c02a378) and **superseded by [lazy-types.md](lazy-types.md)** (per-type lazy loading). The text below describes the removed implementation.

> Branch: `feature/on-demand-loading` · Status: implemented (autonomous session, 2026-10-16)
> This plan is the seed context for a cloud worker. It is a starting point, not an
> airtight spec — the worker is interactive and may ask to refine it.

## Goal

A durable server peer must not hold every document in memory: rpg_manager has
many GMs and campaigns, most idle at any moment. The server should load a
campaign (a containment subtree) from storage when someone subscribes to it, and
drop it from memory once nobody has needed it for a while — without changing
what any client observes, and without the mesh learning anything about storage.

## Constraints

- Storage stays app-side. The mesh calls an app callback; the app hydrates
  through the existing `put` / `putTombstone` (LWW, no taps, no acks).
- App-agnostic: the unit of residency is "a root id and its containment
  subtree"; the app maps a subscription to the roots it needs.
- Off by default: a peer without `residency` config behaves exactly as before
  (all existing tests unchanged).
- Never evict what someone depends on: admitted or held subscriptions, the
  peer's own subscriptions, explicit retains, pending acks.
- Eviction is local memory management, not a deletion: no tombstones, no taps,
  no fan-out, no observer `remove` events.

## Files in scope

- `packages/mesh/src/residency.ts` — new: holder bookkeeping (refcounts per
  root), in-flight load dedup, idle-eviction timers. No peer internals.
- `packages/mesh/src/peer.ts` — config, `peer.residency` API, blocking a
  sender's messages while its subscription's roots load, releasing holders on
  unsub/disconnect/revoke, the eviction mechanics, the `not-resident` guard.
- `packages/mesh/src/replica.ts`, `collection.ts` — `forget(id)`: drop every
  trace of a doc (doc, stamps, overlays, parked patches, tombstone) silently.
- `packages/mesh/test/residency.test.ts` — loopback scenarios.
- `dev-notes/modules/mesh.md` — a "Residency" section.

## Out of scope

- Persisting anything (the app's loader does it).
- Loading on *writes* to non-resident docs (see Friction).
- Tombstone GC policy (unchanged; `pruneTombstones` exists).
- Partial-subtree residency (loading part of a campaign).

## Approach

### API

```ts
createMeshPeer({
  ...,
  residency: {
    load(root, ctx): void | Promise<void>,   // hydrate root's subtree via put/putTombstone
    rootsFor?(sub, from): string[] | Promise<string[]>, // default: [sub.entityId] unless '*'
    idleEvictMs?: number,                     // omit = explicit eviction only
  },
});
peer.residency.retain(root): Promise<() => void>  // load + hold (server-side app code)
peer.residency.evict(root): { evicted: boolean; reason?: string; ids?: string[] }
peer.residency.isResident(root): boolean
peer.residency.holders(root): number
peer.residency.resident(): string[]
peer.residency.onEvict(cb: (root, ids) => void): () => void
```

### Loading on subscribe

1. `sub` arrives from X. If residency is configured, resolve its roots
   (`rootsFor`). Each root gets a **holder** keyed by `(X, subId)` immediately,
   so it can't be evicted mid-load.
2. If every root is resident and `rootsFor` answered synchronously → handle the
   sub exactly as today (synchronous; no behaviour change).
3. Otherwise **block X**: answer `sub_wait` (the subscriber stops its leg timeout
   — the existing "held, not refused" semantics), queue every later message from
   X, start (or join) the load of each missing root. When all resolve, mark them
   resident, handle the sub (admit → `sub_ok` with the now-hydrated snapshot, or
   hold for a grant as before), then drain X's queue in order (which may block
   again). Per-link FIFO is preserved.
4. Load failure: `sub_err` with the reason, holder released, root stays
   non-resident (next subscription retries).
5. Loads are deduplicated per root (one in-flight promise). Re-running `load` on
   an already (partly) resident root is safe because `put` is LWW.
6. The peer's own `subscribe()` (a server subscribing to another server's space)
   also holds its roots and loads them (from local storage) without blocking the
   subscription; a later snapshot reconciles by LWW.

### Holders and release

Holders: admitted/held incoming subscriptions (released on `unsub`, peer
disconnect, and grant revocation that drops the sub), own interests (released on
`unsubscribe()`), and `retain()` handles. When a root's holder count reaches 0
and `idleEvictMs` is set, an eviction timer starts; a new holder cancels it.

### Eviction (`evictRoot`)

Refused (`evicted: false`) while the root has holders or a load is in flight.
Postponed (timer re-armed; explicit call returns `reason: 'pending'`) while any
pending ack or forwarded ack concerns a doc in the subtree. Otherwise:

- ids = containment subtree of root (all rtypes) + tombstoned ids whose recorded
  ancestor chain contains the root;
- each id: `Collection.forget(id)` (replica state, overlays, parked patches,
  tombstone), containment index entry and tomb chain dropped; no observers, taps
  or fan-out;
- this peer's undo/redo groups touching any evicted id are dropped (whole
  groups; undo observers notified);
- root marked non-resident; `onEvict(root, ids)` fires.

### Guard: guarded patches to non-resident docs

On a residency-enabled peer that decides a write, a patch / merge-patch to a doc
it doesn't hold (and hasn't tombstoned) is rejected with `not-resident` instead
of being parked and acked. Without this, a client writing to an evicted doc (e.g.
undo after it closed the view) under an rtype-wide grant would get `acked` for a
write that was parked in memory and never persisted.

## Decided

- **Decided:** residency unit = root id + containment subtree; the app maps
  subscriptions to roots (`rootsFor`), defaulting to `sub.entityId`.
- **Decided:** loading happens before admission, because subtree grants and
  subscription matching need the containment index populated.
- **Decided:** block the whole sender while its sub loads (queue its later
  messages) rather than only the sub — keeps per-link ordering, so a client's
  write right after `subscribe` can't overtake the load.
- **Decided:** reuse `sub_wait` while loading (no wire change); load failure →
  `sub_err`.
- **Decided:** eviction drops this peer's undo/redo groups touching the subtree
  instead of pinning the root. A server's own undo stack is process-global and
  long-lived; pinning would keep every root a server ever wrote to resident.
  Dropping is safe; keeping would let a later undo write into a non-resident
  subtree.
- **Decided:** eviction is silent (no `remove` observer events); apps learn
  through `onEvict`. A `remove` event would be indistinguishable from deletion
  for observers mirroring state.
- **Decided:** pending/forwarded acks postpone eviction rather than block it
  forever: the ack timeout bounds them.
- **Decided:** mount stamps (`mount()`) are kept on eviction — tiny local
  metadata that must outlive residency.
- **Decided:** an explicit `evict` refused as `pending` re-arms the idle timer
  (when configured), so the root still leaves memory once the ack lands.
- **Decided:** clock `ping`/`pong` are not queued behind a load (not ordered
  state; queuing would only skew the sender's offset estimate).

## Friction (existing architecture)

- **Writes don't trigger loads.** Only subscriptions do. A write (from a client
  or from server app code) to a non-resident doc isn't loaded first: server code
  must `retain(root)` before writing; client writes outside a resident subtree
  are refused (`denied` under subtree grants, `not-resident` for patches under
  rtype-wide grants). Loading on writes would need the app to map an arbitrary
  (rtype, id) to its root before admission and would reorder ops; left out.
- **Snapshot cost scales with the resident set, not the subscription.**
  `admitSub` scans every resident doc of every collection to build a snapshot.
  Fine for tens of resident campaigns; an index by root would be the fix.
- **`'*'` subscriptions on a residency-enabled server** see whatever happens to
  be resident (hydrate `put`s fan out to them as they load) — they don't trigger
  loads. Clients should subscribe per root.
- **Tombstones without an ancestor chain** (hydrated via `putTombstone` without
  `ancestors`) can't be attributed to a root and are not evicted. Persist and
  pass ancestors.
- **Clients can't subscribe below a subtree grant they can't place.** A tab's
  `sourcesFor` matches its received grants against the subscription with its
  *own* containment index, so a tab holding a subtree grant on campaign `c2`
  but not yet holding `h2` never sends a subscription for `h2` alone (pre-existing
  behaviour, unrelated to residency). Subscribe to the root (what rpg_manager
  will do), or grant per rtype. `rootsFor` mapping children to roots therefore
  matters mostly for rtype-wide grants and server↔server subscriptions.
- **Hydration fans out.** `put` already sends the doc to matching subscribers and
  to a remote authority (existing behaviour, also at boot). With on-demand loads
  this happens more often; harmless under LWW but it is traffic.

## Acceptance / verification

- `pnpm -r test` and `pnpm -r typecheck` pass; existing tests unchanged.
- `residency.test.ts` covers: load on first subscribe and snapshot contents;
  dedup of concurrent loads; queued writes after a blocked sub apply after the
  load; idle eviction after the last unsub (fake timers); re-subscribe reloads;
  eviction refused with holders / postponed with a pending ack; undo entries
  dropped; tombstones evicted with chains; load failure → `sub_err`; disconnect
  releases holders; `retain` holds; `not-resident` rejection; own interests hold.

## Output

Merged into `dev` (autonomous session).
