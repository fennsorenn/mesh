# Mesh storage (`@fennsorenn/mesh-storage`)

**Status:** implemented (0.4, phase M9), on `dev`, unreleased.

Storage adapters for peers that keep their tree in a database. The package builds on
what the core tells and asks a storage: [What the core offers a
storage](mesh.md#what-the-core-offers-a-storage). It depends on `@fennsorenn/mesh`
only: on its root and on `@fennsorenn/mesh/integration`, where the types for storages are.

| Import | Function | Documents go into |
|---|---|---|
| `@fennsorenn/mesh-storage/json` | `jsonStorage(db, opts?)` | one table, as JSON. A new type needs no change to the database |
| `@fennsorenn/mesh-storage/typed` | `typedStorage(db, opts)` | a table for each type listed in `tables`, which other SQL can read; the rest as with `/json` |

There is no root export.

## Decisions

**Decided** (supervising session, 2026-12-31):

- **The row mapping comes from the model's fields**, with an override per type. The
  settings are on the server's side only: nothing of them is in the model classes,
  which browsers share.
- **The mesh's facts decide what is stored**, with no rule per type (see [What is
  stored](#what-is-stored)). An app that wants to refuse a document does so in its
  check.
- **One package** with `/json` and `/typed` over a shared part.
- **A small SQL interface** that the app passes (run, query, transaction; sync or
  async; SQLite or PostgreSQL), so there is no new dependency.
- **Table definitions are given as SQL** (`schema()`), for the app's own migrations.

An older draft with other choices: [store-adapters.md](../plans/store-adapters.md).

## Using it

### With a synchronous database

```ts
import { DatabaseSync } from 'node:sqlite';
import { createMeshPeer } from '@fennsorenn/mesh';
import {
  jsonStorage,
  type Row,
  type SyncDatabase,
} from '@fennsorenn/mesh-storage/json';

const raw = new DatabaseSync('app.db');
const db: SyncDatabase = {
  sync: true, // dialect: 'sqlite' by default
  run: (sql, params) => raw.prepare(sql).run(...(params as string[])),
  query: (sql, params) =>
    raw.prepare(sql).all(...(params as string[])) as Row[],
};

const storage = jsonStorage(db);
for (const sql of storage.schema()) raw.exec(sql); // or in a migration
const peer = createMeshPeer({ identity, models, ...storage.config });
storage.open(peer); // right after creating the peer
peer.addTransport(transport);

// at the end
peer.close();
storage.close();
```

`storage.config` is `{ loader, commitSet, mailStore }`. `open` puts what is stored
into the peer and stores what changes from then on.

### With an asynchronous one

```ts
import type { AsyncConnection, AsyncDatabase, Row } from '@fennsorenn/mesh-storage/json';

// `pool`: a Pool of `pg`
const on = (c: {
  query(sql: string, params?: unknown[]): Promise<{ rows: Row[] }>;
}): AsyncConnection => ({
  run: (sql, params) => c.query(sql, [...params]),
  query: async (sql, params) => (await c.query(sql, [...params])).rows,
});
const db: AsyncDatabase = {
  ...on(pool), // dialect: 'postgres' by default
  transaction: async (fn) => {
    const c = await pool.connect();
    try {
      await c.query('BEGIN');
      await fn(on(c));
      await c.query('COMMIT');
    } catch (e) {
      await c.query('ROLLBACK');
      throw e;
    } finally {
      c.release();
    }
  },
};

const storage = jsonStorage(db);
for (const sql of storage.schema()) await db.run(sql, []); // or in a migration
const peer = createMeshPeer({ identity, models, ...storage.config });
await storage.open(peer); // BEFORE the first addTransport
peer.addTransport(transport);

// at the end
peer.close();
await storage.close(); // stores what is still queued
```

Pass no `transports` to `createMeshPeer` here: until `open` is done, the peer doesn't
know its documents. `await storage.idle()` waits until everything written so far is
stored. `storage.failedSets` counts the sets that could not be.

### A table per type

```ts
import { typedStorage } from '@fennsorenn/mesh-storage/typed';

const storage = typedStorage(db, {
  models: MODELS, // the same as the peer's
  tables: [
    { model: Project, table: 'projects' },
    {
      model: Scene,
      table: 'scenes',
      parent: 'project_id',
      order: 'sort_key',
      columns: { width: 'w', look: false },
    },
  ],
});
```

What an entry can say (`TableMapping`):

| Key | Meaning | Default |
|---|---|---|
| `model`, `table` | the type and its table. Models that extend it go into the same table, unless they have an entry of their own | |
| `columns` | field to column name; `false`: no column, kept as JSON beside the table | the field in snake_case |
| `id` | the column of the id | `id` |
| `parent`, `order` | columns for the parent's id and the order key. **Only written**: the mesh keeps the place itself, and never reads them | none |
| `type` | the column of the type | `rtype` if the table is for several types, else none |

A mapping that can't be right throws at once: an unknown field, one column for two
things, a model listed twice or not among `models`, or one field of different kinds in
the types of one table.

### Your own mapping

An `OwnMapping` stores a type by hand, e.g. in several tables:

```ts
import type { AsyncConnection, OwnMapping } from '@fennsorenn/mesh-storage/typed';

const clips: OwnMapping<AsyncConnection> = {
  model: Clip,
  load: async (id, db) => {
    const [row] = await db.query('SELECT name FROM clips WHERE id = $1', [id]);
    if (!row) return undefined;
    return { id, ...(row.name === null ? {} : { name: row.name }) };
  },
  save: (doc, at, db) =>
    db.run(
      `INSERT INTO clips (id, name) VALUES ($1, $2)
       ON CONFLICT (id) DO UPDATE SET name = excluded.name`,
      [doc.id, doc.name ?? null]
    ),
  remove: (id, db) => db.run('DELETE FROM clips WHERE id = $1', [id]),
};
```

- It goes into `tables` beside the others. `at` is `{ rtype, parent, order }`.
- It gets **the connection as the app gave it**, so it writes parameters in that
  database's style: `$1` on PostgreSQL, `?` on SQLite. Only the adapter's own SQL is
  translated.
- It runs in the transaction of the set. On a synchronous database it has to be
  synchronous too.
- What `save` is given, `load` has to give back. Nothing is kept beside it.
- Its tables aren't in `schema()`.

### Blobs

```ts
const peer = createMeshPeer({
  identity,
  models,
  ...storage.config,
  blobStore: storage.keepBlobs(store),
});
```

For a blob store that outlasts the process: see [Blob references](#blob-references).
Call it before `open`, which tells the store what is referred to.

### Options

`StorageOptions`, for both adapters:

| Option | Default | |
|---|---|---|
| `prefix` | `mesh_` | what the names of the adapter's own tables start with |
| `keepRemovedMs` | 1 day | how long the data of what was removed is kept |
| `keepTombstonesMs` | 30 days | how long it is known that a document was removed. A peer that was away longer may bring it back |
| `onError` | logs | something failed that can't be refused any more |
| `retryMs` | `[100, 1000, 5000]` | async only: the waits before a failed set is tried again |
| `now` | `Date.now` | the clock |

The adapter doesn't store the peer's key pair (`identity.keys`); a server that others
name in grants keeps it itself (see [Signed writes](mesh.md#signed-writes)).

## What is stored

| Document | Stored |
|---|---|
| saved, of this peer's own home | in its type's table, or in `mesh_docs` if it has none |
| below a mounted share (another home's) | as a cached copy in `mesh_docs` |
| anything else (not saved, layers, a tab's own documents) | not |

At `open` the peer gets everything it holds from the start: documents and tombstones
of types that aren't loaded on demand, mount documents wherever they sit (with what
they sit in), and the copies of each share that is still mounted. The rest comes in by
[lazy loading](mesh.md#lazy-loading). With no lazy type, everything is in memory.

### Tables

With the default prefix:

- **`mesh_docs`** has a row for every stored document. `id`, `rtype`, the place
  (`parent_type`, `parent_id`, `ord`), `share`, `meta` (JSON: the stamps of the
  document, its fields and its place, and `mountedAt`), `data` (JSON), and
  `removed_at`, `removed_by`, `ancestors` for removed ones.
- **`mesh_mail`**, **`mesh_mail_positions`**: the queues of mailboxes and how far each
  reader is.
- **`mesh_blob_refs`**: which blobs a document refers to.
- **The tables of `/typed`**: this peer's own live documents only.

A row of `mesh_docs` is one of three kinds:

| Kind | `share` | `removed_at` | `data` |
|---|---|---|---|
| own document | null | null | the document. With a table of its own: what that can't hold, or null |
| cached copy | the share's id | null | the document, also for a type with a table |
| removed | null | when | the document as it was, for a while; then null |

- **Cached copies are never in the app's tables**, and never replace an own live
  document with the same id. When nothing mounts a share any more, its copies go; if
  the process ended before that, at the next `open`.
- **What a typed column can't hold stays as JSON** in `mesh_docs.data`: a field that
  isn't declared or has no column, a value of another kind than the field's, `null`,
  and text with a NUL. So nothing is lost by choosing `/typed`.
- **A value that other SQL changed** in a typed table counts at the next load. Its
  stamp doesn't change. *Inferred* from the code: peers that hold the document aren't
  told, and a row that other SQL inserts is not a document, since `mesh_docs` doesn't
  have it.
- **JSON is `TEXT`, not `jsonb`**, on PostgreSQL too. The document has to come back exactly as
  it was written, on both databases, while `jsonb` refuses `\u0000`, and some drivers
  encode a string passed to it a second time. SQL that wants to look into it can cast.
- **Ids and order keys** in `mesh_docs` are compared byte by byte, as in memory
  (`COLLATE "C"` on PostgreSQL).

### Changing the schema later

`schema()` is all `CREATE … IF NOT EXISTS`: it never changes a table that is there.
*Inferred* from the code, not tested:

- A new field of a type with a table needs its column from the app's migration, or
  `columns: { field: false }`.
- Giving a type a table later, or taking it away, needs a migration of the documents
  already stored: the adapter looks for them only where the mapping says. One it
  doesn't find there is logged (`could not be loaded`).

## Writing

| | Synchronous | Asynchronous |
|---|---|---|
| When | as part of deciding the set | after the set is decided and acked |
| How | a savepoint for each set; sets nest, also in a transaction of the app's | a queue: sets one after the other, each in one transaction |
| A write fails | the set is refused with the error, nobody has it | tried again after 100, 1000 and 5000 ms, later sets wait behind it. Then `onError`, `failedSets`, and the queue goes on without it |
| A crash | loses nothing that was acked | loses the sets still in the queue |

- Copies of another home's documents aren't part of a set decided here, so a failing
  write can't refuse them; with a synchronous database the core logs it.
- A message to a mailbox is stored the same way. On an asynchronous database it is
  accepted before it is stored, so the promise of `MailStore` that a call takes effect
  before it returns doesn't hold across a crash there.
- With an asynchronous database, a read waits for the queue, so it sees what was
  written before it. It also waits while a failed set is tried again. If what was read
  is removed, or written and unloaded, meanwhile, it is read again.

## Removing and undo

- **A removal is a soft delete.** The rows in the app's tables go; `mesh_docs` keeps
  the tombstone and the data as JSON. It covers what is stored below the document and
  isn't in memory. Such a document gets the stamp of the removal, or its own newest one
  if that is newer.
- The data is read before any row goes, so foreign keys with `ON DELETE CASCADE` in the
  app's tables are fine.
- **Undo** works for `keepRemovedMs`: also of parts that weren't loaded, and after a
  restart of this peer. (Undo steps are in memory, so after a restart it is another
  peer, such as a tab, that still has the step.)
- **In time**: first the data goes, then the tombstone (`keepTombstonesMs`). This is
  checked at `open` and every hour.
- The queue of a removed mailbox is deleted at once. An undo brings the mailbox back
  without it.

## Mailboxes

`storage.config.mailStore` keeps the queues of [mailboxes](mesh.md#mailboxes) on
persisted channels. An asynchronous storage reads a queue together with its mailbox
document, since the core asks for it synchronously.

## Blob references

`keepBlobs(store)` wraps the app's blob store. The core tells it which blobs a document
refers to (`refer`); the adapter keeps that in `mesh_blob_refs` and

- tells the store all of it at `open`, also for documents that aren't loaded;
- lets references of a removed document stand as long as its data is kept, since an undo
  could need the blobs, and ends them when that goes.

## Tests

- `test/storage.test.ts`: named cases, each for `/json` and `/typed` on a synchronous
  and an asynchronous driver, over SQLite in memory (`node:sqlite`). `test/rig.ts` has
  the models, the drivers and servers that are stopped and started again.
- `test/fuzz.test.ts`: random work by a server, its tab and a server that shares a
  project with it, with restarts in between. After a restart the server has to hold what
  it held before: documents, stamps, places, the order of siblings.
- `packages/mesh/test/storageSeam.test.ts`: the core's side.

```
pnpm exec vitest run fuzz                                             # in packages/mesh-storage
FUZZ_FROM=100 FUZZ_SEEDS=200 FUZZ_ROUNDS=5 pnpm exec vitest run fuzz  # defaults 1, 6, 5
```

**On PostgreSQL** (opt-in; replaces the SQLite runs of `fuzz.test.ts`):

```
FUZZ_PG=postgres://… FUZZ_PG_MODULE=/abs/path/file.js pnpm exec vitest run fuzz
```

- `FUZZ_PG`: a database the test may empty. It **drops the schema `public`** for every
  seed.
- `FUZZ_PG_MODULE`: a file from which `require('pg')` finds `pg`, which is no dependency
  of this repo.
- vitest's conditions `source` / `import` / `module` make Node resolve the ESM half of
  `pg-pool`, which breaks. Bundle `pg` into one CommonJS file first, e.g. with esbuild,
  and have `require('pg')` find that.

The test compares a server's copies of other homes as well, also while nothing mounts the
share: what was on its way as the last mount went is forgotten by the core (seed 115
showed it; see [A late write after an
unsubscribe](mesh.md#known-gap-late-write-after-unmount)).

## Extending

Code, in `packages/mesh-storage/src/`: `sql.ts` (the database interface, `Steps`),
`docs.ts` (`Docs`: tables and all SQL on them; `Bodies`), `storage.ts` (`Storage`,
`SyncStorage`, `AsyncStorage`), `json.ts`, `typed.ts`.

- **SQL is written once**, for both kinds of driver: as generators (`Steps`) that hand
  out one statement after the other with `yield* run(…)` / `yield* query(…)`.
  `runSync` and `runAsync` carry them out. Parameters are `?`; for PostgreSQL they are
  numbered, so no statement may have a `?` in a string.
- **Another adapter** differs in where the fields of own documents go: implement
  `Bodies` (`schema`, `has`, `save`, `load`, `remove`) and pass it to `SyncStorage` /
  `AsyncStorage`, as `typed.ts` does. `save` returns what `load` would not give back; it
  is kept in `mesh_docs.data` and handed to `load` as `rest`. `jsonStorage` passes none.
  Add the subpath to `exports` in `package.json`.
- **Another dialect**: extend `Dialect`, then parameters (`numbered` in `sql.ts`),
  column types (`Docs.schema`, `Table.schema`) and values (`Table.encode` / `decode`).
  The statements use `ON CONFLICT … DO UPDATE`, `WITH RECURSIVE` and partial indexes;
  synchronous sets use savepoints.
- **Another field kind** in the core needs a column type and a case in `encode` /
  `decode`.
