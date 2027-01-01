/**
 * What is in the database, and the work on it, whatever the driver.
 *
 * One table, `mesh_docs`, has a row for every document stored: where it sits,
 * its stamps, and its data as JSON. Three kinds of rows:
 * - documents of this peer's own home (`share` null, `removed_at` null);
 * - cached ones of another home, under the share they were mounted with;
 * - removed ones of its own home (`removed_at` set): the tombstone, and for a
 *   while the data as it was, for an undo.
 * With a table per type (`/typed`), an own document's fields are in that
 * table (`Bodies`), and `data` has what the table can't hold, if anything.
 */
import {
  MAILBOX_RTYPE,
  type HLC,
  type NodeRef,
  type Place,
  type Position,
} from '@fennsorenn/mesh';
import type {
  RemovedDoc,
  StoredMail,
  StoredPosition,
  StoredSibling,
} from '@fennsorenn/mesh/integration';
import {
  chunks,
  marks,
  q,
  query,
  run,
  type Dialect,
  type Row,
  type Steps,
} from './sql.js';

export type Doc = Record<string, unknown>;

/** Where the fields of an own document go, if not into `mesh_docs`. */
export interface Bodies {
  /** What creates the tables. */
  schema(): string[];
  /** Has `rtype` a table of its own? */
  has(rtype: string): boolean;
  /** Store the document; returns what `load` would not give back. */
  save(
    rtype: string,
    id: string,
    doc: Doc,
    parent: NodeRef | null,
    order: string
  ): Steps<Doc | undefined>;
  /** The documents that are there, by id. `rest`: what `save` returned. */
  load(
    rtype: string,
    ids: readonly string[],
    rest: ReadonlyMap<string, Doc>
  ): Steps<Map<string, Doc>>;
  remove(rtype: string, ids: readonly string[]): Steps;
}

export interface Stamps {
  v: HLC;
  paths?: Record<string, HLC>;
}

/** The rest of what is known of a document, one JSON column. */
interface Meta extends Stamps {
  /** The stamp of its place. */
  place?: HLC;
  mountedAt?: number;
}

export interface StoredDoc {
  rtype: string;
  id: string;
  parent: NodeRef | null;
  order: string;
  share?: string;
  meta: Meta;
  doc?: Doc;
  /** It is a tombstone (its stamp: `meta.v`); what it sat in, nearest first. */
  removed?: { ancestors: string[] };
}

export interface Put extends Stamps {
  rtype: string;
  id: string;
  doc: Doc;
  place?: Place;
  mountedAt?: number;
  share?: string;
}

export interface Removal {
  rtype: string;
  id: string;
  v: HLC;
  ancestors: string[];
  /** The removal it is part of. */
  of: { id: string; v: HLC };
}

const COLUMNS =
  'd.id, d.rtype, d.parent_type, d.parent_id, d.ord, d.share, d.meta, d.data, d.removed_at, d.ancestors';

const newer = (a: HLC, b: HLC): boolean =>
  a.t !== b.t ? a.t > b.t : a.c !== b.c ? a.c > b.c : a.n > b.n;

const keyOf = (r: { id: string; v: HLC }): string =>
  JSON.stringify([r.id, r.v.t, r.v.c, r.v.n]);

const parse = <T>(x: unknown): T | undefined =>
  x === null || x === undefined
    ? undefined
    : typeof x === 'string'
      ? (JSON.parse(x) as T)
      : (x as T);

export class Docs {
  private readonly docs: string;
  private readonly mail: string;
  private readonly positions: string;
  private readonly refs: string;

  constructor(
    prefix: string,
    private readonly dialect: Dialect,
    private readonly bodies?: Bodies
  ) {
    this.docs = q(`${prefix}docs`);
    this.mail = q(`${prefix}mail`);
    this.positions = q(`${prefix}mail_positions`);
    this.refs = q(`${prefix}blob_refs`);
    this.prefix = prefix;
  }
  private readonly prefix: string;

  /** What creates the tables, for the app's migrations. */
  schema(): string[] {
    const big = this.dialect === 'postgres' ? 'BIGINT' : 'INTEGER';
    // Order keys and ids are compared byte by byte, as in memory.
    const text = this.dialect === 'postgres' ? 'TEXT COLLATE "C"' : 'TEXT';
    const index = (
      name: string,
      on: string,
      cols: string,
      where = ''
    ): string =>
      `CREATE INDEX IF NOT EXISTS ${q(`${this.prefix}${name}`)} ON ${on} (${cols})${where}`;
    return [
      `CREATE TABLE IF NOT EXISTS ${this.docs} (
  id ${text} PRIMARY KEY,
  rtype TEXT NOT NULL,
  parent_type TEXT,
  parent_id ${text},
  ord ${text} NOT NULL,
  share TEXT,
  meta TEXT NOT NULL,
  data TEXT,
  removed_at ${big},
  removed_by TEXT,
  ancestors TEXT
)`,
      index('docs_parent', this.docs, 'parent_id, ord'),
      index('docs_type', this.docs, 'rtype'),
      index('docs_share', this.docs, 'share', ' WHERE share IS NOT NULL'),
      index(
        'docs_removed',
        this.docs,
        'removed_by',
        ' WHERE removed_by IS NOT NULL'
      ),
      `CREATE TABLE IF NOT EXISTS ${this.mail} (
  box TEXT NOT NULL,
  seq ${big} NOT NULL,
  mail TEXT NOT NULL,
  PRIMARY KEY (box, seq)
)`,
      `CREATE TABLE IF NOT EXISTS ${this.positions} (
  box TEXT NOT NULL,
  peer TEXT NOT NULL,
  name TEXT NOT NULL,
  seq ${big} NOT NULL,
  PRIMARY KEY (box, peer, name)
)`,
      `CREATE TABLE IF NOT EXISTS ${this.refs} (
  id TEXT PRIMARY KEY,
  rtype TEXT NOT NULL,
  hashes TEXT NOT NULL
)`,
      ...(this.bodies?.schema() ?? []),
    ];
  }

  // --- documents: writing ------------------------------------------------------

  *put(p: Put): Steps {
    const { rtype, id, share, place } = p;
    const parent = place?.parent ?? null;
    const order = place?.order ?? '';
    const meta: Meta = { v: p.v };
    if (p.paths) meta.paths = p.paths;
    if (place?.v) meta.place = place.v;
    if (p.mountedAt !== undefined) meta.mountedAt = p.mountedAt;
    const own = share === undefined;
    let data: Doc | undefined = p.doc;
    if (own && this.bodies?.has(rtype))
      data = yield* this.bodies.save(rtype, id, p.doc, parent, order);
    yield* run(
      `INSERT INTO ${this.docs} (id, rtype, parent_type, parent_id, ord, share, meta, data)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (id) DO UPDATE SET
         rtype = excluded.rtype, parent_type = excluded.parent_type,
         parent_id = excluded.parent_id, ord = excluded.ord,
         share = excluded.share, meta = excluded.meta, data = excluded.data,
         removed_at = NULL, removed_by = NULL, ancestors = NULL${
           // A copy of another home's never replaces a document of ours that
           // isn't in memory.
           own
             ? ''
             : ` WHERE ${this.docs}.share IS NOT NULL OR ${this.docs}.removed_at IS NOT NULL`
         }`,
      id,
      rtype,
      parent?.rtype ?? null,
      parent?.id ?? null,
      order,
      share ?? null,
      JSON.stringify(meta),
      data === undefined ? null : JSON.stringify(data)
    );
  }

  /** A document this peer holds no more, though it wasn't removed. */
  *forget(rtype: string, id: string): Steps {
    const [row] = yield* query(
      `SELECT share, removed_at FROM ${this.docs} WHERE id = ? AND rtype = ?`,
      id,
      rtype
    );
    if (!row || row.removed_at !== null) return;
    if (row.share === null && this.bodies?.has(rtype))
      yield* this.bodies.remove(rtype, [id]);
    yield* run(`DELETE FROM ${this.docs} WHERE id = ?`, id);
  }

  *forgetTombstone(rtype: string, id: string): Steps {
    yield* run(
      `DELETE FROM ${this.docs} WHERE id = ? AND rtype = ? AND removed_at IS NOT NULL`,
      id,
      rtype
    );
  }

  /** Remove a document of this peer's home, with everything still stored below
   *  it: what was in memory there was removed before it, each told by itself,
   *  so that is what was not. */
  *remove(r: Removal, at: number): Steps {
    const rows = yield* this.below(r.id, { live: true });
    if (!rows.some((x) => x.id === r.id)) {
      // (Never stored: made and removed in one go.)
      yield* run(
        `INSERT INTO ${this.docs} (id, rtype, ord, meta, removed_at, removed_by, ancestors)
         VALUES (?, ?, '', ?, ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET meta = excluded.meta, ancestors = excluded.ancestors`,
        r.id,
        r.rtype,
        JSON.stringify({ v: r.v }),
        at,
        keyOf(r.of),
        JSON.stringify(r.ancestors)
      );
      return;
    }
    // Their data before any row goes: a foreign key may take more along.
    const docs = yield* this.read(rows);
    const above = new Map<string, string[]>([[r.id, r.ancestors]]);
    if (this.bodies)
      for (const d of [...docs].reverse())
        if (this.bodies.has(d.rtype))
          yield* this.bodies.remove(d.rtype, [d.id]);
    for (const d of docs) {
      const up = d.parent && above.get(d.parent.id);
      if (d.id !== r.id) above.set(d.id, up ? [d.parent!.id, ...up] : []);
      let { v } = d.id === r.id ? r : r.of;
      if (d.id !== r.id)
        for (const s of [
          d.meta.v,
          d.meta.place,
          ...Object.values(d.meta.paths ?? {}),
        ])
          if (s && newer(s, v)) v = s;
      yield* run(
        `UPDATE ${this.docs} SET meta = ?, data = ?, removed_at = ?, removed_by = ?, ancestors = ? WHERE id = ?`,
        JSON.stringify({ v }),
        d.doc === undefined ? null : JSON.stringify(d.doc),
        at,
        keyOf(r.of),
        JSON.stringify(above.get(d.id)),
        d.id
      );
      if (d.rtype === MAILBOX_RTYPE) yield* this.dropBox(d.id);
    }
  }

  /** Tombstones older than `tombstones`, and what is kept of documents removed
   *  before `bodies`, go. Returns the documents whose data went. */
  *purge(tombstones: number, bodies: number): Steps<NodeRef[]> {
    const gone = yield* query(
      `SELECT id, rtype FROM ${this.docs} WHERE removed_at < ? AND data IS NOT NULL`,
      Math.max(tombstones, bodies)
    );
    yield* run(
      `UPDATE ${this.docs} SET data = NULL, removed_by = NULL WHERE removed_at < ? AND data IS NOT NULL`,
      Math.max(tombstones, bodies)
    );
    yield* run(`DELETE FROM ${this.docs} WHERE removed_at < ?`, tombstones);
    return gone.map((r) => ({ rtype: r.rtype as string, id: r.id as string }));
  }

  // --- documents: reading ------------------------------------------------------

  /** Own documents and tombstones of `types`, parents first. */
  *all(types: readonly string[]): Steps<StoredDoc[]> {
    const rows: Row[] = [];
    for (const part of chunks(types))
      rows.push(
        ...(yield* query(
          `SELECT ${COLUMNS} FROM ${this.docs} d WHERE d.share IS NULL AND d.rtype IN (${marks(part)})`,
          ...part
        ))
      );
    return yield* this.read(rows);
  }

  /** Own documents of `types`, with what they sit in. */
  *withPath(types: readonly string[]): Steps<StoredDoc[]> {
    return yield* this.read(
      yield* query(
        `WITH RECURSIVE up(id, parent_id) AS (
           SELECT id, parent_id FROM ${this.docs}
             WHERE rtype IN (${marks(types)}) AND share IS NULL AND removed_at IS NULL
           UNION SELECT p.id, p.parent_id FROM ${this.docs} p JOIN up ON p.id = up.parent_id
         )
         SELECT ${COLUMNS} FROM ${this.docs} d JOIN up ON up.id = d.id`,
        ...types
      )
    );
  }

  *shares(): Steps<string[]> {
    const rows = yield* query(
      `SELECT DISTINCT share FROM ${this.docs} WHERE share IS NOT NULL`
    );
    return rows.map((r) => r.share as string);
  }

  *cached(share: string): Steps<StoredDoc[]> {
    return yield* this.read(
      yield* query(
        `SELECT ${COLUMNS} FROM ${this.docs} d WHERE d.share = ?`,
        share
      )
    );
  }

  *dropCached(share: string): Steps {
    yield* run(`DELETE FROM ${this.docs} WHERE share = ?`, share);
  }

  /** The unit `id` is in: from its nearest lazy document at or above it down to
   *  the next lazy ones, and what that sits in. */
  *unit(id: string, lazy: readonly string[]): Steps<StoredDoc[]> {
    const path = yield* this.path(id);
    const [target] = path;
    if (!target) return [];
    if (target.removed_at !== null) return yield* this.read([target]);
    const root =
      path.find((r) => lazy.includes(r.rtype as string)) ??
      path[path.length - 1];
    const rows = yield* this.below(root.id as string, { until: lazy });
    return yield* this.read([...path, ...rows]);
  }

  /** Everything at and below `id`, and what it sits in. */
  *subtree(id: string): Steps<StoredDoc[]> {
    const path = yield* this.path(id);
    if (!path[0]) return [];
    if (path[0].removed_at !== null) return yield* this.read([path[0]]);
    return yield* this.read([...path, ...(yield* this.below(id, {}))]);
  }

  /** The documents of `types` below `id`, each with what is between. */
  *ofTypes(id: string, types: readonly string[]): Steps<StoredDoc[]> {
    return yield* this.read(
      yield* query(
        `WITH RECURSIVE down(id) AS (
           SELECT id FROM ${this.docs} WHERE id = ? AND share IS NULL AND removed_at IS NULL
           UNION SELECT c.id FROM ${this.docs} c JOIN down ON c.parent_id = down.id
             WHERE c.share IS NULL AND c.removed_at IS NULL
         ), up(id, parent_id) AS (
           SELECT h.id, h.parent_id FROM ${this.docs} h JOIN down ON h.id = down.id
             WHERE h.rtype IN (${marks(types)})
           UNION SELECT p.id, p.parent_id FROM ${this.docs} p
             JOIN up ON p.id = up.parent_id JOIN down ON down.id = p.id
         )
         SELECT ${COLUMNS} FROM ${this.docs} d JOIN up ON up.id = d.id`,
        id,
        ...types
      )
    );
  }

  *siblings(
    parent: string,
    at: Position,
    except: string
  ): Steps<StoredSibling[]> {
    const from = `SELECT id, ord FROM ${this.docs}
      WHERE parent_id = ? AND share IS NULL AND removed_at IS NULL AND ord <> '' AND id <> ?`;
    const out = (rows: Row[]): StoredSibling[] =>
      rows.map((r) => ({ id: r.id as string, order: r.ord as string }));
    if (typeof at === 'string') {
      const way = at === 'start' ? '' : ' DESC';
      return out(
        yield* query(
          `${from} ORDER BY ord${way}, id${way} LIMIT 1`,
          parent,
          except
        )
      );
    }
    const back = 'before' in at;
    const named = out(
      yield* query(
        `${from} AND id = ?`,
        parent,
        except,
        back ? at.before : at.after
      )
    );
    if (!named.length) return [];
    const way = back ? ' DESC' : '';
    const next = yield* query(
      `${from} AND ord ${back ? '<' : '>'} ? ORDER BY ord${way}, id${way} LIMIT 1`,
      parent,
      except,
      named[0].order
    );
    return [...named, ...out(next)];
  }

  /** What removal `v` of `ref` took, while it is kept. */
  *removed(ref: NodeRef, v: HLC): Steps<RemovedDoc[] | undefined> {
    const rows = yield* query(
      `SELECT ${COLUMNS} FROM ${this.docs} d WHERE d.removed_by = ?`,
      keyOf({ id: ref.id, v })
    );
    const docs = inOrder(rows.map(stored)).filter((d) => d.doc);
    if (docs[0]?.id !== ref.id) return undefined;
    return docs.map((d) => ({
      rtype: d.rtype,
      id: d.id,
      doc: d.doc!,
      place: { parent: d.parent, order: d.order },
    }));
  }

  /** `id` and what it sits in, nearest first. */
  private *path(id: string): Steps<Row[]> {
    const rows = yield* query(
      `WITH RECURSIVE up(id, parent_id) AS (
         SELECT id, parent_id FROM ${this.docs} WHERE id = ? AND share IS NULL
         UNION SELECT p.id, p.parent_id FROM ${this.docs} p JOIN up ON p.id = up.parent_id
       )
       SELECT ${COLUMNS} FROM ${this.docs} d JOIN up ON up.id = d.id`,
      id
    );
    const by = new Map(rows.map((r) => [r.id, r]));
    const out: Row[] = [];
    for (let r = by.get(id); r && !out.includes(r); r = by.get(r.parent_id))
      out.push(r);
    return out;
  }

  private *below(
    id: string,
    { until = [], live }: { until?: readonly string[]; live?: boolean }
  ): Steps<Row[]> {
    return yield* query(
      `WITH RECURSIVE down(id) AS (
         SELECT id FROM ${this.docs} WHERE id = ? AND share IS NULL${live ? ' AND removed_at IS NULL' : ''}
         UNION SELECT c.id FROM ${this.docs} c JOIN down ON c.parent_id = down.id
           WHERE c.share IS NULL${live ? ' AND c.removed_at IS NULL' : ''}${
             until.length ? ` AND c.rtype NOT IN (${marks(until)})` : ''
           }
       )
       SELECT ${COLUMNS} FROM ${this.docs} d JOIN down ON down.id = d.id`,
      id,
      ...until
    );
  }

  /** Rows as documents, parents first, with their data from where it is. */
  private *read(rows: Row[]): Steps<StoredDoc[]> {
    const docs = inOrder(rows.map(stored));
    if (!this.bodies) return docs;
    const own = new Map<string, StoredDoc[]>();
    for (const d of docs) {
      if (d.removed || d.share !== undefined || !this.bodies.has(d.rtype))
        continue;
      const list = own.get(d.rtype);
      if (list) list.push(d);
      else own.set(d.rtype, [d]);
    }
    for (const [rtype, list] of own)
      for (const part of chunks(list)) {
        const rest = new Map(
          part.flatMap((d) => (d.doc ? [[d.id, d.doc]] : []))
        );
        const found = yield* this.bodies.load(
          rtype,
          part.map((d) => d.id),
          rest
        );
        for (const d of part) d.doc = found.get(d.id);
      }
    return docs;
  }

  // --- the queues of mailboxes ---------------------------------------------------

  *box(
    box: string
  ): Steps<{ messages: StoredMail[]; positions: StoredPosition[] }> {
    const mail = yield* query(
      `SELECT mail FROM ${this.mail} WHERE box = ? ORDER BY seq`,
      box
    );
    const at = yield* query(
      `SELECT peer, name, seq FROM ${this.positions} WHERE box = ?`,
      box
    );
    return {
      messages: mail.map((r) => parse<StoredMail>(r.mail)!),
      positions: at.map((r) => ({
        peer: r.peer as string,
        name: r.name as string,
        seq: Number(r.seq),
      })),
    };
  }

  *addMail(box: string, mail: StoredMail): Steps {
    yield* run(
      `INSERT INTO ${this.mail} (box, seq, mail) VALUES (?, ?, ?)`,
      box,
      mail.seq,
      JSON.stringify(mail)
    );
  }

  *dropMail(box: string, seqs: readonly number[]): Steps {
    for (const part of chunks(seqs))
      yield* run(
        `DELETE FROM ${this.mail} WHERE box = ? AND seq IN (${marks(part)})`,
        box,
        ...part
      );
  }

  *setPosition(box: string, p: StoredPosition): Steps {
    yield* run(
      `INSERT INTO ${this.positions} (box, peer, name, seq) VALUES (?, ?, ?, ?)
       ON CONFLICT (box, peer, name) DO UPDATE SET seq = excluded.seq`,
      box,
      p.peer,
      p.name,
      p.seq
    );
  }

  *dropPosition(box: string, peer: string, name: string): Steps {
    yield* run(
      `DELETE FROM ${this.positions} WHERE box = ? AND peer = ? AND name = ?`,
      box,
      peer,
      name
    );
  }

  *dropBox(box: string): Steps {
    yield* run(`DELETE FROM ${this.mail} WHERE box = ?`, box);
    yield* run(`DELETE FROM ${this.positions} WHERE box = ?`, box);
  }

  // --- which blobs documents refer to --------------------------------------------

  *allRefs(): Steps<{ doc: NodeRef; hashes: string[] }[]> {
    const rows = yield* query(`SELECT id, rtype, hashes FROM ${this.refs}`);
    return rows.map((r) => ({
      doc: { rtype: r.rtype as string, id: r.id as string },
      hashes: parse<string[]>(r.hashes)!,
    }));
  }

  *setRefs(doc: NodeRef, hashes: readonly string[]): Steps {
    yield* run(
      `INSERT INTO ${this.refs} (id, rtype, hashes) VALUES (?, ?, ?)
       ON CONFLICT (id) DO UPDATE SET rtype = excluded.rtype, hashes = excluded.hashes`,
      doc.id,
      doc.rtype,
      JSON.stringify(hashes)
    );
  }

  /** `doc` refers to none, as far as the peer goes: not while its data is kept
   *  here. Returns whether that is so. */
  *endRefs(doc: NodeRef): Steps<boolean> {
    const kept = yield* query(
      `SELECT id FROM ${this.docs} WHERE id = ? AND removed_at IS NOT NULL AND data IS NOT NULL`,
      doc.id
    );
    if (kept.length) return false;
    yield* run(`DELETE FROM ${this.refs} WHERE id = ?`, doc.id);
    return true;
  }
}

function stored(r: Row): StoredDoc {
  const d: StoredDoc = {
    rtype: r.rtype as string,
    id: r.id as string,
    parent:
      r.parent_id === null
        ? null
        : { rtype: r.parent_type as string, id: r.parent_id as string },
    order: r.ord as string,
    meta: parse<Meta>(r.meta)!,
  };
  if (r.share !== null) d.share = r.share as string;
  const doc = parse<Doc>(r.data);
  if (doc) d.doc = doc;
  if (r.removed_at !== null)
    d.removed = { ancestors: parse<string[]>(r.ancestors) ?? [] };
  return d;
}

/** Each once, parents before their children. */
function inOrder(docs: StoredDoc[]): StoredDoc[] {
  const by = new Map(docs.map((d) => [d.id, d]));
  const out = new Set<StoredDoc>();
  for (const d of by.values()) {
    const up: StoredDoc[] = [];
    for (
      let cur: StoredDoc | undefined = d;
      cur && !out.has(cur) && !up.includes(cur);
      cur = cur.parent ? by.get(cur.parent.id) : undefined
    )
      up.push(cur);
    for (const x of up.reverse()) out.add(x);
  }
  return [...out];
}
