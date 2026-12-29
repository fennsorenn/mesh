# Plan: per-type lazy loading

> Branch: `feature/lazy-types` · Status: draft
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
- **[decided]** (user, 2026-12-24) Subtree deletes stay with the application, since the
  mesh does no persistence.
- **[decided]** design, user 2026-12-24 (points 1–9 under Approach).
- Storage stays app-side: the mesh calls an app `load` callback and the app hydrates
  through `put` / `putTombstone`, as today.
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
- Deleting unloaded subtrees from storage: the app's job (point 8).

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
8. Subtree deletes stay with the app. Loaded parts are deleted through the mesh,
   unloaded parts directly in storage. Unloaded means no holders, so no other peer has
   a copy. Mounting servers that were offline drop theirs on the complete snapshot when
   they resubscribe.
9. Only peers with a `load` callback act on `lazy`. On other peers, lazy data simply
   arrives through subscriptions, as caches already work.

Open (inferred, to verify): documents might need no `home` field, because a peer only
writes documents it holds, and the app's `load(id)` returns a document together with
its path to the root.

Also open (not covered by the source plan): the shape of the `load` callback, how a
synchronous read (`collection.get`) of an unloaded document behaves while point 4's load
runs, and when an unheld subtree is unloaded (point 7 says when it may be, not when it
is).

## Acceptance / verification

- `pnpm typecheck` and `pnpm test` pass.
- Tests cover each numbered point (proposed, not from the source plan), in particular: a write under an unloaded lazy node
  waits for the load and is then decided; a check reading undeclared data under an
  incomplete node refuses the write; a home sends no complete scope for an incomplete
  subtree; a held subtree is never unloaded.

## Output

Not merged into `dev` until the migration session takes it (vspark's switch plan: the
other consumers stay on dev c02a378 until then).
