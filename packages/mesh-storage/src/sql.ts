/**
 * The database as the adapters see it: a few functions the app passes. The
 * adapters write their SQL once, as generators that hand out one step after
 * the other (`Steps`); a synchronous database runs them on the spot, an
 * asynchronous one awaits each.
 */
export type Row = Record<string, unknown>;

/** Which SQL is written: SQLite's or PostgreSQL's. */
export type Dialect = 'sqlite' | 'postgres';

/** A synchronous driver (better-sqlite3, node:sqlite, node-sqlite3-wasm).
 *  Parameters are `?`. A set of writes is stored before it is acked, or
 *  refused if that fails. */
export interface SyncDatabase {
  sync: true;
  /** Default `'sqlite'`. */
  dialect?: Dialect;
  run(sql: string, params: readonly unknown[]): unknown;
  query(sql: string, params: readonly unknown[]): Row[];
}

/** What runs statements, inside a transaction or not. */
export interface AsyncConnection {
  run(sql: string, params: readonly unknown[]): Promise<unknown>;
  query(sql: string, params: readonly unknown[]): Promise<Row[]>;
}

/** An asynchronous driver (pg, postgres.js, or an ORM's raw call). Parameters
 *  are `$1`, `$2`, … with `'postgres'`, `?` with `'sqlite'`. Sets are stored
 *  after they are acked, one after the other, each in a transaction. */
export interface AsyncDatabase extends AsyncConnection {
  sync?: false;
  /** Default `'postgres'`. */
  dialect?: Dialect;
  /** Run `fn` in a transaction on one connection: rolled back if it throws. */
  transaction(fn: (tx: AsyncConnection) => Promise<void>): Promise<void>;
}

export type Database = SyncDatabase | AsyncDatabase;

/** The connection steps run on. */
export type Connection = SyncDatabase | AsyncConnection;

type Step =
  | { sql: string; params: readonly unknown[]; rows: boolean }
  | { call: (db: Connection) => unknown };

/** Work on the database, one step at a time. */
export type Steps<T = void> = Generator<Step, T, any>;

export function* run(sql: string, ...params: unknown[]): Steps {
  yield { sql, params, rows: false };
}

export function* query(sql: string, ...params: unknown[]): Steps<Row[]> {
  return (yield { sql, params, rows: true }) as Row[];
}

/** A step the app does itself. */
export function* call<T>(
  fn: (db: Connection) => T | Promise<T>
): Steps<T> {
  return (yield { call: fn }) as T;
}

/** `?` as the dialect has it. (No statement here has one in a string.) */
function numbered(sql: string, dialect: Dialect): string {
  if (dialect === 'sqlite') return sql;
  let n = 0;
  return sql.replace(/\?/g, () => `$${++n}`);
}

export function runSync<T>(db: SyncDatabase, steps: Steps<T>): T {
  const dialect = db.dialect ?? 'sqlite';
  let r = steps.next();
  while (!r.done) {
    const s = r.value;
    let out: unknown;
    try {
      out =
        'call' in s
          ? s.call(db)
          : s.rows
            ? db.query(numbered(s.sql, dialect), s.params)
            : db.run(numbered(s.sql, dialect), s.params);
    } catch (e) {
      r = steps.throw(e);
      continue;
    }
    r = steps.next(out);
  }
  return r.value;
}

export async function runAsync<T>(
  db: AsyncConnection,
  dialect: Dialect,
  steps: Steps<T>
): Promise<T> {
  let r = steps.next();
  while (!r.done) {
    const s = r.value;
    let out: unknown;
    try {
      out = await ('call' in s
        ? s.call(db)
        : s.rows
          ? db.query(numbered(s.sql, dialect), s.params)
          : db.run(numbered(s.sql, dialect), s.params));
    } catch (e) {
      r = steps.throw(e);
      continue;
    }
    r = steps.next(out);
  }
  return r.value;
}

/** A name as an identifier. */
export function q(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

/** `?, ?, ?` */
export function marks(list: readonly unknown[]): string {
  return list.map(() => '?').join(', ');
}

/** `list` in parts small enough for one statement. */
export function chunks<T>(list: readonly T[], size = 500): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < list.length; i += size) out.push(list.slice(i, i + size));
  return out;
}
