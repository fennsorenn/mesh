# Plan: storage adapters

> Branch: `feature/lazy-types` · Status: draft (awaiting the user's review)
> This plan is the seed context for a cloud worker. It is a starting point, not an
> airtight spec — the worker is interactive and may ask to refine it.
> Builds on [class-models.md](class-models.md) and [lazy-types.md](lazy-types.md).

> **Partly superseded** (user, 2026-12-31, 0.4 phase M9; see [Storage
> adapters](../modules/mesh.md#storage-adapters)). The body below is unchanged.
> - The separate Drizzle package (`mesh-drizzle`): instead one package,
>   `@fennsorenn/mesh-storage`, with `/json` and `/typed`, reaches the database through
>   a small SQL interface the app passes.
> - Storage hints on the shared field decorators: instead columns are derived from the
>   model's fields, and overrides per type live on the server's side.
> - Per-type tables as out of scope: they are `/typed`, part of M9.

## Goal

A peer that stores its tree should get loading and persistence from a ready-made loader
over its database, instead of every app writing both. The default loader is wired to an
ORM, or an app wires its ORM into the loader class with little code.

## Constraints

- **[decided]** (user, 2026-12-25) The default load is wired to the ORM, or the ORM is
  easily wired from the loader class.
- **[decided]** (user, 2026-12-25) Documents are declared once: the mesh model class is
  the declaration the storage side uses. Field decorators carry storage hints so
  per-type tables can be generated later (see class-models.md).
- **[decided]** (user, 2026-12-24) The mesh does no persistence of its own; subtree
  deletes stay with the app (lazy-types.md, point 8; that part is superseded, user,
  2026-12-30: the mesh removes whole subtrees, and the adapter keeps unloaded parts as a
  soft delete so undo can restore them). A storage adapter is an optional
  helper the app chooses, not something the mesh core does.
- **[observed]** Consumers today: rpg_manager uses Drizzle on Postgres with one generic
  `entity` table (id, campaign, parent, kind, JSON data, stamps, tombstone fields) and
  queues database writes after commit (`apps/server/src/mesh/persistence.ts`); vspark
  uses raw SQL on node-sqlite3-wasm with one table per type; volleyball has no database.
- **[observed]** `MeshPeerConfig.commitSet` runs a set's taps inside a store
  transaction; only a synchronous driver can do that.

## Files in scope

- `packages/mesh/src/store.ts` (new, or a small `mesh-store` package) — the
  ORM-independent `DocumentLoader` and persistence, written against `DocumentStore`.
- `packages/mesh-drizzle/` (new package) — the Drizzle adapter: the table, and
  `DocumentStore` over it.
- Tests for both.

## Out of scope

- Per-type tables (vspark's layout) and schema generation from field hints: later, on
  the same hints.
- Adapters for other ORMs: added when someone needs one.
- Moving rpg_manager onto the adapter: the migration session (vspark's switch plan,
  step 5).

## Approach (proposed)

### The generic part

```ts
interface DocumentStore {
  /** The document and its non-lazy descendants, stopping at lazy types. */
  unit(rtype: string, id: string, lazyTypes: string[]): Promise<StoredDoc[]>;
  /** Everything below the document. */
  subtree(rtype: string, id: string): Promise<StoredDoc[]>;
  /** The documents from `id` up to its root. */
  path(rtype: string, id: string): Promise<StoredDoc[]>;
  /** Store accepted writes and tombstones, in order. */
  write(batch: StoredChange[]): Promise<void> | void;
}
// StoredDoc: { rtype, id, parentId, data, stamps, deleted? }
```

- `DocumentLoader(store)` implements the peer loader from lazy-types.md: both scopes,
  the path to the root, `put` / `putTombstone` with the stored stamps, marking nodes
  complete after a `'subtree'` load, remembering absent ids.
- Persistence: taps that turn accepted writes and tombstones into `StoredChange`s.
  - A synchronous `write` (SQLite drivers) runs inside `commitSet`'s transaction: a
    refused set rolls back with the database.
  - An asynchronous `write` (Postgres drivers, Prisma, …) is queued after commit and
    applied in order, with `idle()` resolving once the queue is empty — rpg_manager's
    behaviour today. A crash between commit and write loses the queued writes.

### One generic table

Columns: `id`, `rtype`, `parent_id`, `data` (JSON, or text), `stamps` (JSON),
`deleted_at`, `deleted_stamp`, `ancestors` for tombstones. A new document type is a new
model class, no schema change. Walking `parent_id` uses a recursive query (Postgres,
SQLite, MySQL 8+); a store without one walks level by level.

### Per-ORM adapters

Each implements the four methods over that table, about 50–100 lines. Fit:

| ORM / driver | Fit |
|---|---|
| Drizzle, Kysely | Direct. |
| Prisma | Works; the recursive walk needs `$queryRaw`. |
| TypeORM, MikroORM, Sequelize, Knex | Work, with a raw query for the walk. |
| Raw SQL (better-sqlite3, node-sqlite3-wasm) | Works. |

First adapter: Drizzle (rpg_manager). It exports the table definition (or a function
creating it in the app's schema), so the ORM side is one line:
`createMeshPeer({ models, loader: new DocumentLoader(drizzleStore(db, meshDocs)) })`.

### Sharing the declaration with ORMs (later)

With one generic table nothing is declared twice. For per-type tables later: Drizzle
and Kysely schemas can be built from the model classes' field hints at startup; Prisma
needs a generator writing `schema.prisma`; decorator-style ORMs (TypeORM, MikroORM)
cannot share the class (they use the older decorator kind, and their decorators would
pull the ORM into browser bundles) and would need generated entity classes.

## Acceptance / verification

- `pnpm typecheck` and `pnpm test` pass.
- `DocumentLoader` tested against an in-memory `DocumentStore`: both scopes, the path to
  the root, stamps survive a store round trip, tombstones load with ancestors, absent
  ids are remembered.
- Persistence: sync store rolls back with a refused set; async store applies writes in
  order and `idle()` resolves after the last.
- Drizzle adapter tested against SQLite (and Postgres if available in CI).

## Output

Not merged into `dev` until the migration session takes it.
