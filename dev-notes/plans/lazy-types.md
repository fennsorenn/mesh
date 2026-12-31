# Plan: per-type lazy loading

> Branch: `feature/lazy-types` · Status: built (2026-12-25), pending the user's review; see "As built"
> Builds on [class-models.md](class-models.md); [store-adapters.md](store-adapters.md)
> builds on this.
> Supersedes [on-demand-loading.md](on-demand-loading.md) (residency, not in the code
> since 4f4fa8b). Source: step 4 of vspark's `dev-notes/plans/mesh-standalone-switch.md`.
> This plan is the seed context for a cloud worker. It is a starting point, not an
> airtight spec — the worker is interactive and may ask to refine it.

## Goal

A durable peer must not have to hold every document in memory. rpg_manager's server
uses residency today (dev's on-demand loading, `apps/server/src/mesh/peer.ts`,
`persistence.ts`), and that feature did not survive the move to vspark's redesigned
mesh, because it conflicts with the home of a document's tree deciding it. This plan
brings loading back as a property of document types, so rpg_manager doesn't lose it
when it migrates, and so a consumer can keep large data out of memory below the level
of a whole project.

## Constraints

- **[decided]** (user, 2026-12-24) Lazy loading is a per-type property, and its
  granularity is nodes and subtrees, never whole projects or units: "we might have data
  eventually thats too much to load in its entirety, even within one project".
- **[superseded]** (user, 2026-12-24) Subtree deletes stay with the application, since the
  mesh does no persistence. Superseded by the user's decision of 2026-12-30: removing a
  document removes its whole subtree on every peer, and undo restores it from the home
  (see [modules/mesh.md](../modules/mesh.md#removals)).
- **[decided]** design, user 2026-12-24 (points 1–9 under Approach).
- Storage stays app-side: the mesh asks a model's `load` or the peer's loader, which
  hydrate through `put` / `putTombstone`, as today.
- **[decided]** (user, 2026-12-25) Loading is either a callback of the model class or a
  dedicated loader class that is passed the request; they coexist, and the loader is
  called when the model's load returns nothing.
- The home rules stay as built: the home of a tree decides it, caches follow their
  subscriptions, complete snapshots (see [modules/mesh.md](../modules/mesh.md)).

## Files in scope

Not worked out yet. Likely `packages/mesh/src/collection.ts` (`ModelDecl.lazy`),
`peer.ts` (loading before reads, writes, subscriptions and checks; incomplete marks;
`completeScopes`; unloading), `MeshPeerConfig` (the `load` callback), and new tests in
`packages/mesh/test/`.

## Out of scope

- Migrating rpg_manager and volleyball to the new API, including rpg_manager's residency
  moving to lazy types: a separate session (vspark's switch plan, step 5).
- Deleting unloaded subtrees from storage: the app's job (point 8, superseded; done by
  the [storage adapters](../modules/mesh-storage.md), 0.4 M9).

## Approach

**[decided]** design, user 2026-12-24:

1. A per-type `lazy: true` in the model declaration makes the type a load boundary.
   - Types with no lazy type above them are always in memory.
   - A non-lazy type below a lazy one loads together with its nearest lazy ancestor.
2. A document in memory always has its path to the root in memory.
3. A node whose lazy children aren't all loaded is marked incomplete.
4. Any read, write or subscription of something not loaded triggers a load first.
   Writes and subscriptions wait until it finishes.
5. Checks stay synchronous. A check that reads across lazy children declares what it
   reads, and the mesh loads that before running it. A read under an incomplete node
   that wasn't declared refuses the write; it is never decided on partial data.
6. A home never sends a snapshot marked complete for an incomplete scope.
7. A subtree is only unloaded when nothing holds it: subscriptions, mounts, pending
   writes. Unloading marks its parent incomplete.
8. *(Superseded 2026-12-30, see Constraints. The home does not load unloaded parts before
   removing; the [storage adapters](../modules/mesh-storage.md), 0.4 M9, delete them in
   storage.)*
   Subtree deletes stay with the app. Loaded parts are deleted through the mesh,
   unloaded parts directly in storage. Unloaded means no holders, so no other peer has
   a copy. Mounting servers that were offline drop theirs on the complete snapshot when
   they resubscribe.
9. Only peers with a `load` callback act on `lazy`. On other peers, lazy data simply
   arrives through subscriptions, as caches already work.

### Proposed shape (2026-12-25; the user said go ahead with the plan as written)

Fills the gaps the nine points leave; changes none of them.

**Requests.** `{ rtype, id, scope: 'node' | 'subtree' }`.
- `'node'`: the document's load unit — its nearest lazy ancestor-or-self and the
  non-lazy documents below it, down to (not including) the next lazy ones — plus the
  path from the unit up to the root. The loader maps the id to its unit (as
  rpg_manager's `rootOfRow` does now).
- `'subtree'`: everything below the document, every lazy level, plus the path up.

**Who loads.** A model's static `load(req)` (on a backend-only subclass, so shared model
classes stay free of storage code; see class-models.md) answers first. Returning
`undefined` hands the request to the peer's loader (`createMeshPeer({ loader })`, an
object with `load(req)`); returning `null` means "does not exist". Both put documents
through `put` / `putTombstone` and resolve when done. A peer with neither never loads
(point 9).

**What triggers a load.** A write, an addressed request or a `get` of an id not in
memory: `'node'`. A subscription with a root: `'subtree'` of the root. Listing children
or a subtree of an incomplete node: `'subtree'`. Concurrent requests for one unit share
one load; a failed load refuses the writes waiting on it (reason `'load-failed'`) and
fails the subscription.

**Not found.** A load that finds nothing records the id as absent until a write creates
it. Sound because only a peer that loads acts on `lazy`, and that peer decides its tree,
so every write to the tree passes through it.

**Incomplete by default.** Every node is incomplete unless loaded with `'subtree'` or
marked complete by the app (`peer.lazy.markComplete(ids)`, during a load or at startup).
A forgotten mark costs an extra load; the reverse default would risk a snapshot marked
complete with data missing (point 6).

**Reads while loading.** `get(id)` returns what is in memory now (`undefined` if not
loaded), starts the load, and its observers fire when the document arrives;
`isLoading(id)` tells "loading" from "absent". `children` / `subtree` of an incomplete
node return what is loaded and start a `'subtree'` load. Async forms: `await
collection.load(id)`, `await peer.lazy.ensure(ref, scope)`, and `isComplete(id)`.

**Checks.** A model's static `reads(doc, ctx)` lists `{ rtype, id, scope? }` to load
before its `validate` runs (the write waits). Inside a check, reading unloaded data that
was not declared — a `get` miss on a lazy type or a type below one that is not known
absent, or a listing under an incomplete node — throws; the write is refused with
reason `'incomplete'` and the log names the read.

**Holding and unloading.** Holders: incoming subscriptions covering the subtree, mounts,
pending writes and acks, `peer.lazy.retain(ref)` handles, local observers of that id or
subtree (not `'**'`). With the last holder gone, an `unloadIdleMs` timer starts (peer
setting; default: never unload on a timer); reads and writes restart it. Unloading
drops the unit and unheld lazy units below it, marks the parent incomplete, fires
`onUnload`. `peer.lazy.unload(ref)` unloads now and returns `{ unloaded, reason }`.

**Subscription without a root** to a lazy type: served from memory, never marked
complete, plus live updates (proposed; the alternative is loading the whole home).
Least certain part of the proposal.

**The `home` field question** (inferred earlier): not needed — every load brings the
path to the root.

**rpg_manager's residency maps over:** `rootsFor` becomes the id-to-unit mapping in its
loader, `idleEvictMs` becomes `unloadIdleMs`, `retain` stays, `evict` becomes
`unload`.

### As built (2026-12-25)

`src/lazy.ts` (the `Lazy` state: complete marks, absent ids, in-flight loads, retains,
idle sweep) and hooks in `peer.ts` / `collection.ts`; tests in `test/lazy.test.ts`.
Where it differs from the proposed shape, or adds to it (inferred while building, not
decided by the user):

- **`parentType`** *(replaced in 0.4 by `ModelDecl.parents`: any chain of allowed parents
  that reaches a lazy type counts).* `ModelDecl.parentType` names a type's parent type; `@parent(rtype)`
  sets it, records set it by hand. It is how the mesh knows a type sits below a lazy one
  (point 1). A type with no `parentType` and no `lazy` counts as always in memory.
- **Ids not in memory.** On a peer that loads and has no upstream (a server), a write or
  a `get` of an affected type whose id is not in memory counts as possibly its own: it
  is loaded first (a load that finds nothing records it absent). A miss of an id the
  server does not store costs one loader call.
- **Writes inside an open set** (`commitSet`, tx) can't wait: what they need unloaded
  refuses them (`'incomplete'`). Code writing in a set calls `peer.lazy.ensure` first.
- **A deferred local write** is applied when its loads finish, not at once: `get` right
  after it still shows the old value; the ack resolves after.
- **Unloading is all-or-nothing per unit subtree**: the unit and everything below it
  go, or nothing does when any of it is held (the proposal unloaded unheld lazy units
  below a held one).
- **Holders**: incoming subscriptions (a rooted one at or above the unit or inside it; a
  rootless one on any type in the unit holds it), pending acks and forwarded writes,
  retains, local observers of an id in it or of a subtree at or above it. Mounts on
  other servers hold through their subscriptions.
- **Complete snapshots** on a peer that loads: the subscription's root once complete,
  and its participants' homes; never `{ home: self, root: null }`.
- **Not done**: addressed requests (`collection.request`) do not trigger loads yet.
- **Refusal reasons**: `'incomplete'` and `'load-failed'` (`LazyRefusal`); the detail,
  naming the read to declare, goes to `console.warn`.

## Acceptance / verification

- `pnpm typecheck` and `pnpm test` pass.
- Tests cover each numbered point (proposed, not from the source plan), in particular: a write under an unloaded lazy node
  waits for the load and is then decided; a check reading undeclared data under an
  incomplete node refuses the write; a home sends no complete scope for an incomplete
  subtree; a held subtree is never unloaded.

## Output

Not merged into `dev` until the migration session takes it (vspark's switch plan: the
other consumers stay on dev c02a378 until then).
