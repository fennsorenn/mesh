/**
 * @fennsorenn/mesh-storage/typed: the documents of a type in a table of their
 * own, which other SQL can read. The columns follow from the fields the model
 * class declares; `tables` says what differs. All of this is on the server's
 * side: nothing of it is in the classes browsers share.
 *
 * ```ts
 * const storage = typedStorage(db, {
 *   models: MODELS,
 *   tables: [
 *     { model: Behavior, table: 'behaviors', parent: 'node_id' },
 *     { model: TrackClip, load: loadClip, save: saveClip, remove: removeClip },
 *   ],
 * });
 * ```
 *
 * The tables hold this peer's own live documents only. Where each sits, its
 * stamps, cached documents of other homes and removed ones are in the table
 * that `/json` uses, and so are types that have no entry here.
 */
import {
  modelOf,
  type FieldDecl,
  type FieldKind,
  type ModelClass,
  type NodeRef,
} from '@fennsorenn/mesh';
import type { Bodies, Doc } from './docs.js';
import {
  call,
  marks,
  q,
  query,
  run,
  type AsyncDatabase,
  type Connection,
  type Database,
  type Dialect,
  type Row,
  type Steps,
  type SyncDatabase,
} from './sql.js';
import { AsyncStorage, SyncStorage, type StorageOptions } from './storage.js';

/** A table with a column for each declared field. */
export interface TableMapping {
  /** The model; what extends it goes into the same table, unless it has an
   *  entry of its own. */
  model: ModelClass;
  table: string;
  /** Columns that aren't called like the field in snake_case. `false`: the
   *  field has none, and is kept as JSON beside the table. */
  columns?: Record<string, string | false>;
  /** The column of the id (default `id`). */
  id?: string;
  /** A column that is to have the id of the parent. Only written: where a
   *  document sits, the mesh keeps itself. */
  parent?: string;
  /** A column that is to have the order key. Only written. */
  order?: string;
  /** The column that has the type, where a table is for several (default
   *  `rtype` for a model others extend, else none). */
  type?: string;
}

/** A type the app stores itself, e.g. in several tables. What it is given it
 *  has to give back. In the transaction of the set: `db` is its connection as
 *  the app gave it, so parameters are written as that database wants them
 *  (`$1` with PostgreSQL). */
export interface OwnMapping<Db extends Connection = Connection> {
  model: ModelClass;
  load(id: string, db: Db): Doc | undefined | Promise<Doc | undefined>;
  save(
    doc: Doc,
    at: { rtype: string; parent: NodeRef | null; order: string },
    db: Db
  ): unknown;
  remove(id: string, db: Db): unknown;
}

export interface TypedOptions<
  Db extends Connection = Connection,
> extends StorageOptions {
  /** The app's models, as the peer has them. */
  models: readonly ModelClass[];
  tables: readonly (TableMapping | OwnMapping<Db>)[];
}

const snake = (name: string): string =>
  name.replace(/[A-Z]/g, (c, i: number) => `${i ? '_' : ''}${c.toLowerCase()}`);

interface Column {
  field: string;
  column: string;
  kind: FieldKind;
}

class Table {
  readonly columns: Column[] = [];
  private readonly table: string;
  private readonly idColumn: string;
  private readonly type: string | undefined;

  constructor(
    private readonly map: TableMapping,
    /** The declared fields of every type in it. */
    types: ReadonlyMap<string, readonly FieldDecl[]>,
    private readonly dialect: Dialect
  ) {
    const own = modelOf(map.model).rtype;
    this.table = q(map.table);
    this.idColumn = map.id ?? 'id';
    this.type = map.type ?? (types.size > 1 ? 'rtype' : undefined);
    const known = new Map<string, Column>();
    for (const [rtype, fields] of types)
      for (const { name, kind } of fields) {
        if (name === 'id') continue;
        const column = map.columns?.[name] ?? snake(name);
        if (column === false) continue;
        const had = known.get(name);
        if (!had) known.set(name, { field: name, column, kind });
        else if (had.kind !== kind)
          throw new Error(
            `${map.table}: '${name}' is a ${had.kind} and, in ${rtype}, a ${kind}; give it no column (false)`
          );
      }
    for (const name of Object.keys(map.columns ?? {}))
      if (![...types.values()].some((f) => f.some((x) => x.name === name)))
        throw new Error(`${map.table}: ${own} has no field '${name}'`);
    this.columns.push(...known.values());
    const all = [
      this.idColumn,
      ...this.columns.map((c) => c.column),
      ...[map.parent, map.order, this.type].filter((c) => c !== undefined),
    ];
    const twice = all.find((c, i) => all.indexOf(c) !== i);
    if (twice)
      throw new Error(`${map.table}: two things for column '${twice}'`);
  }

  schema(): string {
    const { dialect } = this;
    const type: Record<FieldKind, string> = {
      string: 'TEXT',
      uuid: 'TEXT',
      json: 'TEXT',
      number: dialect === 'postgres' ? 'DOUBLE PRECISION' : 'REAL',
      timestamp: dialect === 'postgres' ? 'DOUBLE PRECISION' : 'REAL',
      boolean: dialect === 'postgres' ? 'BOOLEAN' : 'INTEGER',
    };
    const extra = [this.map.parent, this.map.order, this.type]
      .filter((c) => c !== undefined)
      .map((c) => `${q(c)} TEXT`);
    return `CREATE TABLE IF NOT EXISTS ${this.table} (\n  ${[
      `${q(this.idColumn)} TEXT PRIMARY KEY`,
      ...extra,
      ...this.columns.map((c) => `${q(c.column)} ${type[c.kind]}`),
    ].join(',\n  ')}\n)`;
  }

  *save(
    rtype: string,
    id: string,
    doc: Doc,
    parent: NodeRef | null,
    order: string
  ): Steps<Doc | undefined> {
    const values = new Map<string, unknown>([[this.idColumn, id]]);
    const { map } = this;
    if (map.parent) values.set(map.parent, parent?.id ?? null);
    if (map.order) values.set(map.order, order);
    if (this.type) values.set(this.type, rtype);
    const rest: Doc = { ...doc };
    delete rest.id;
    for (const c of this.columns) {
      const v = this.encode(c.kind, doc[c.field]);
      values.set(c.column, v ?? null);
      // (One without a value isn't there either when it is loaded.)
      if (v !== undefined || doc[c.field] === undefined) delete rest[c.field];
    }
    const names = [...values.keys()].map(q);
    yield* run(
      `INSERT INTO ${this.table} (${names.join(', ')}) VALUES (${marks(names)})
       ON CONFLICT (${q(this.idColumn)}) DO UPDATE SET ${names
         .map((n) => `${n} = excluded.${n}`)
         .join(', ')}`,
      ...values.values()
    );
    return Object.keys(rest).length ? rest : undefined;
  }

  *load(
    ids: readonly string[],
    rest: ReadonlyMap<string, Doc>
  ): Steps<Map<string, Doc>> {
    const rows = yield* query(
      `SELECT * FROM ${this.table} WHERE ${q(this.idColumn)} IN (${marks(ids)})`,
      ...ids
    );
    return new Map(
      rows.map((row: Row) => {
        const id = row[this.idColumn] as string;
        const doc: Doc = { id, ...rest.get(id) };
        for (const c of this.columns) {
          const v = row[c.column];
          if (v !== null && v !== undefined)
            doc[c.field] = this.decode(c.kind, v);
        }
        return [id, doc];
      })
    );
  }

  *remove(ids: readonly string[]): Steps {
    yield* run(
      `DELETE FROM ${this.table} WHERE ${q(this.idColumn)} IN (${marks(ids)})`,
      ...ids
    );
  }

  /** `v` for its column; undefined if that can't hold it as it is. */
  private encode(kind: FieldKind, v: unknown): unknown {
    if (v === null || v === undefined) return undefined;
    switch (kind) {
      case 'json':
        return JSON.stringify(v);
      case 'boolean':
        if (typeof v !== 'boolean') return undefined;
        return this.dialect === 'sqlite' ? Number(v) : v;
      case 'number':
      case 'timestamp':
        return typeof v === 'number' ? v : undefined;
      default:
        // (Neither database keeps a NUL in a text for sure.)
        return typeof v === 'string' && !v.includes('\0') ? v : undefined;
    }
  }

  private decode(kind: FieldKind, v: unknown): unknown {
    switch (kind) {
      case 'json':
        return typeof v === 'string' ? JSON.parse(v) : v;
      case 'boolean':
        return typeof v === 'boolean' ? v : Number(v) !== 0;
      case 'number':
      case 'timestamp':
        return Number(v);
      default:
        return String(v);
    }
  }
}

class Tables implements Bodies {
  private readonly tables = new Map<string, Table>();
  private readonly own = new Map<string, OwnMapping<any>>();

  constructor({ models, tables }: TypedOptions<any>, dialect: Dialect) {
    const all = new Map(models.map((m) => [modelOf(m).rtype, modelOf(m).decl]));
    const entries = new Map<string, TableMapping | OwnMapping<any>>();
    const types = new Map<
      TableMapping | OwnMapping<any>,
      Map<string, readonly FieldDecl[]>
    >();
    for (const t of tables) {
      const { rtype } = modelOf(t.model);
      if (!all.has(rtype))
        throw new Error(`tables: '${rtype}' is none of the models`);
      if (entries.has(rtype))
        throw new Error(`tables: '${rtype}' is there twice`);
      entries.set(rtype, t);
      types.set(t, new Map());
    }
    for (const [rtype, decl] of all) {
      let at: string | undefined = rtype;
      while (at !== undefined && !entries.has(at)) at = all.get(at)?.base;
      const entry = at === undefined ? undefined : entries.get(at)!;
      if (entry && !decl.abstract)
        types.get(entry)!.set(rtype, decl.fields ?? []);
    }
    for (const [entry, of] of types) {
      if ('load' in entry)
        for (const rtype of of.keys()) this.own.set(rtype, entry);
      else {
        const table = new Table(entry, of, dialect);
        for (const rtype of of.keys()) this.tables.set(rtype, table);
      }
    }
  }

  schema(): string[] {
    return [...new Set(this.tables.values())].map((t) => t.schema());
  }

  has(rtype: string): boolean {
    return this.tables.has(rtype) || this.own.has(rtype);
  }

  *save(
    rtype: string,
    id: string,
    doc: Doc,
    parent: NodeRef | null,
    order: string
  ): Steps<Doc | undefined> {
    const own = this.own.get(rtype);
    if (!own)
      return yield* this.tables.get(rtype)!.save(rtype, id, doc, parent, order);
    yield* call((db) => own.save(doc, { rtype, parent, order }, db));
    return undefined;
  }

  *load(
    rtype: string,
    ids: readonly string[],
    rest: ReadonlyMap<string, Doc>
  ): Steps<Map<string, Doc>> {
    const own = this.own.get(rtype);
    if (!own) return yield* this.tables.get(rtype)!.load(ids, rest);
    const out = new Map<string, Doc>();
    for (const id of ids) {
      const doc = yield* call((db) => own.load(id, db));
      if (doc) out.set(id, doc);
    }
    return out;
  }

  *remove(rtype: string, ids: readonly string[]): Steps {
    const own = this.own.get(rtype);
    if (!own) return yield* this.tables.get(rtype)!.remove(ids);
    for (const id of ids) yield* call((db) => own.remove(id, db));
  }
}

export function typedStorage(
  db: SyncDatabase,
  opts: TypedOptions<SyncDatabase>
): SyncStorage;
export function typedStorage(
  db: AsyncDatabase,
  opts: TypedOptions<any>
): AsyncStorage;
export function typedStorage(
  db: Database,
  opts: TypedOptions<any>
): SyncStorage | AsyncStorage {
  const tables = new Tables(
    opts,
    db.dialect ?? (db.sync ? 'sqlite' : 'postgres')
  );
  return db.sync
    ? new SyncStorage(db, opts, tables)
    : new AsyncStorage(db, opts, tables);
}

export type {
  AsyncStorage,
  StorageConfig,
  StorageOptions,
  SyncStorage,
} from './storage.js';
export type {
  AsyncConnection,
  AsyncDatabase,
  Connection,
  Database,
  Dialect,
  Row,
  SyncDatabase,
} from './sql.js';
