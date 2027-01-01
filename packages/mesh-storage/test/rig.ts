/** A database in memory (node:sqlite), as either kind of driver, and peers that
 *  are stopped and started again on it. */
import { createRequire } from 'node:module';
import type { DatabaseSync } from 'node:sqlite';
import { afterEach } from 'vitest';
import {
  createMeshPeer,
  defineChannel,
  field,
  model,
  type KeyPair,
  type MeshPeer,
  type MeshPeerConfig,
  type ModelClass,
  type NodeRef,
} from '@fennsorenn/mesh';
import {
  createLoopbackPair,
  type LoopbackPair,
} from '@fennsorenn/mesh/integration';
import { jsonStorage, type StorageOptions } from '../src/json.js';
import {
  typedStorage,
  type Connection,
  type OwnMapping,
  type TableMapping,
} from '../src/typed.js';
import type { AsyncStorage, SyncStorage } from '../src/storage.js';
import type { AsyncDatabase, Row, SyncDatabase } from '../src/sql.js';

const { DatabaseSync: Sqlite } = createRequire(import.meta.url)(
  'node:sqlite'
) as { DatabaseSync: typeof DatabaseSync };

export const tick = defineChannel('tick', { type: 'runtime' });

@model('project')
export class Project {
  @field('string') id!: string;
  @field('string') name!: string;
}
@model('scene', { lazy: true, parents: ['project'] })
export class Scene {
  @field('string') id!: string;
  @field('string') name?: string | null;
  @field('boolean') hidden?: boolean;
  @field('number') width?: number;
  @field('json') look?: unknown;
}
@model('node', { parents: ['scene', 'node'], channels: ['committed', tick] })
export class Node {
  @field('string') id!: string;
  @field('string') name?: string;
  @field('json') at?: { x: number; y: number };
}
@model('light')
export class Light extends Node {
  @field('number') power?: number;
}
@model('clip', { parents: ['scene'] })
export class Clip {
  @field('string') id!: string;
  @field('string') name?: string;
  @field('json') keys?: Record<string, number>;
}
@model('mount', { parents: ['project', 'scene', 'home'] })
export class Mount {
  @field('string') id!: string;
  @field('string') home!: string;
  @field('string') root!: string;
  static mountOf(m: Mount) {
    return { home: m.home, root: { rtype: 'project', id: m.root } };
  }
}
@model('cue', {
  message: true,
  channels: ['committed'],
  parents: ['project', 'scene'],
})
export class Cue {
  @field('string') id!: string;
  @field('number') n!: number;
}
export const MODELS: ModelClass[] = [
  Project,
  Scene,
  Node,
  Light,
  Clip,
  Mount,
  Cue,
];

const one = <T>(rows: Row[] | Promise<Row[]>, fn: (rows: Row[]) => T) =>
  Array.isArray(rows) ? fn(rows) : rows.then(fn);
/** A clip in two tables, by hand (for both kinds of driver). */
export const clips: OwnMapping<any> = {
  model: Clip,
  load: (id: string, db: Connection) =>
    one(
      db.query(
        `SELECT c.name, k.name AS k, k.at FROM clips c LEFT JOIN clip_keys k ON k.clip = c.id WHERE c.id = ?`,
        [id]
      ),
      (rows) =>
        rows.length
          ? ({
              id,
              ...(rows[0].name === null ? {} : { name: rows[0].name }),
              ...(rows[0].k === null
                ? {}
                : { keys: Object.fromEntries(rows.map((r) => [r.k, r.at])) }),
            } as Record<string, unknown>)
          : undefined
    ),
  save: (d, _at, db: Connection) => {
    const doc = d as unknown as Clip;
    const steps: [string, unknown[]][] = [
      [
        'INSERT INTO clips (id, name) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = excluded.name',
        [doc.id, doc.name ?? null],
      ],
      ['DELETE FROM clip_keys WHERE clip = ?', [doc.id]],
      ...Object.entries(doc.keys ?? {}).map(([k, at]): [string, unknown[]] => [
        'INSERT INTO clip_keys (clip, name, at) VALUES (?, ?, ?)',
        [doc.id, k, at],
      ]),
    ];
    return steps.reduce<unknown>(
      (p, [sql, params]) =>
        p instanceof Promise
          ? p.then(() => db.run(sql, params))
          : db.run(sql, params),
      undefined
    );
  },
  remove: (id: string, db: Connection) =>
    db.run('DELETE FROM clips WHERE id = ?', [id]),
};

export const TABLES: (TableMapping | OwnMapping<any>)[] = [
  { model: Project, table: 'projects' },
  {
    model: Scene,
    table: 'scenes',
    parent: 'project_id',
    order: 'sort_key',
    columns: { width: 'w' },
  },
  { model: Node, table: 'nodes', parent: 'parent_id' },
  clips,
];
/** (Not of the adapter: see `clips`.) */
export const CLIP_TABLES = [
  `CREATE TABLE IF NOT EXISTS clips (id TEXT PRIMARY KEY, name TEXT)`,
  `CREATE TABLE IF NOT EXISTS clip_keys (clip TEXT REFERENCES clips(id) ON DELETE CASCADE, name TEXT, at REAL)`,
];
/** As an app has them: with foreign keys that take rows along. */
const APP_TABLES = [
  `CREATE TABLE projects (id TEXT PRIMARY KEY, name TEXT NOT NULL)`,
  `CREATE TABLE scenes (id TEXT PRIMARY KEY, project_id TEXT REFERENCES projects(id) ON DELETE CASCADE,
     sort_key TEXT NOT NULL, name TEXT, hidden INTEGER, w REAL, look TEXT)`,
  `CREATE TABLE nodes (id TEXT PRIMARY KEY, rtype TEXT NOT NULL, parent_id TEXT, name TEXT, at TEXT, power REAL)`,
  ...CLIP_TABLES,
];

export type Kind = 'json' | 'typed';
export type Way = 'sync' | 'async';

export class Disk {
  readonly raw = new Sqlite(':memory:');
  /** Statements run, and while set, how writes fail. */
  readonly log: string[] = [];
  failing: string | undefined;
  /** An asynchronous database answers only once this resolves. */
  slow: Promise<void> | undefined;

  constructor(
    readonly kind: Kind,
    readonly way: Way
  ) {
    if (kind === 'typed') for (const sql of APP_TABLES) this.raw.exec(sql);
  }

  schema: (sql: string[]) => Promise<void> = async (sql) => {
    for (const x of sql) this.raw.exec(x);
  };
  rows(sql: string, ...params: unknown[]): Row[] {
    return this.raw.prepare(sql).all(...(params as string[])) as Row[];
  }
  private exec = (sql: string, params: readonly unknown[]) => {
    this.log.push(sql);
    if (this.failing && !/^(SAVEPOINT|ROLLBACK|RELEASE)/.test(sql))
      throw new Error(this.failing);
    this.raw.prepare(sql).run(...(params as string[]));
  };
  private read = (sql: string, params: readonly unknown[]) => {
    this.log.push(sql);
    return this.rows(sql, ...params);
  };

  driver(): SyncDatabase | AsyncDatabase {
    if (this.way === 'sync')
      return { sync: true, run: this.exec, query: this.read };
    // One connection: what is not part of a transaction waits for its end.
    let busy: Promise<unknown> = Promise.resolve();
    const later = async () => {
      await new Promise((r) => setImmediate(r));
      await this.slow;
    };
    const conn = {
      run: async (sql: string, params: readonly unknown[]) => {
        await later();
        this.exec(sql, params);
      },
      query: async (sql: string, params: readonly unknown[]) => {
        await new Promise((r) => setImmediate(r));
        const rows = this.read(sql, params);
        await this.slow;
        return rows;
      },
    };
    const alone = <T>(fn: () => Promise<T>): Promise<T> => {
      const p = busy.then(fn, fn);
      busy = p.catch(() => {});
      return p;
    };
    return {
      dialect: 'sqlite',
      run: (sql, params) => alone(() => conn.run(sql, params)),
      query: (sql, params) => alone(() => conn.query(sql, params)),
      transaction: (fn) =>
        alone(async () => {
          this.raw.exec('BEGIN');
          try {
            await fn(conn);
          } catch (e) {
            this.raw.exec('ROLLBACK');
            throw e;
          }
          this.raw.exec('COMMIT');
        }),
    };
  }
}

export interface Server {
  peer: MeshPeer;
  storage: SyncStorage | AsyncStorage;
  /** Everything it wrote is on disk. */
  stored(): Promise<void>;
  /** The process ends: what is in memory is gone. */
  stop(): Promise<void>;
}

const running = new Set<Server>();
afterEach(async () => {
  for (const s of [...running]) await s.stop();
});

const keys = new Map<string, KeyPair>();

/** A peer without a disk. */
export function plain(id: string, cfg: Partial<MeshPeerConfig> = {}): MeshPeer {
  const k = keys.get(id);
  const peer = createMeshPeer({
    identity: { peerId: id, ...(k ? { keys: k } : {}) },
    models: MODELS,
    ackTimeoutMs: 500,
    ...cfg,
  });
  if (!id.includes('#')) keys.set(id, peer.keys);
  return peer;
}

export async function start(
  disk: Disk,
  cfg: Partial<MeshPeerConfig> & { id?: string; storage?: StorageOptions } = {}
): Promise<Server> {
  const { id = 'S', storage: opts, ...rest } = cfg;
  const db = disk.driver();
  const all = { retryMs: [], ...opts };
  const storage: SyncStorage | AsyncStorage =
    disk.kind === 'json'
      ? jsonStorage(db as never, all)
      : typedStorage(db as never, { ...all, models: MODELS, tables: TABLES });
  await disk.schema(storage.schema());
  const blobStore = rest.blobStore && storage.keepBlobs(rest.blobStore);
  const peer = plain(id, {
    ...storage.config,
    ...rest,
    ...(blobStore ? { blobStore } : {}),
  });
  await storage.open(peer);
  const s: Server = {
    peer,
    storage,
    stored: async () => {
      if (disk.way === 'async')
        await (storage as unknown as AsyncStorage).idle();
    },
    stop: async () => {
      running.delete(s);
      peer.close();
      await storage.close();
    },
  };
  running.add(s);
  return s;
}

/** Links peers over loopbacks until the test ends. */
export class Net {
  private readonly pairs = new Map<string, LoopbackPair>();
  link(a: MeshPeer, b: MeshPeer): void {
    const pair = createLoopbackPair(a.id, b.id);
    this.pairs.set(`${a.id} ${b.id}`, pair);
    a.addTransport(pair.a);
    b.addTransport(pair.b);
  }
  cut(a: string, b: string): void {
    this.pairs.get(`${a} ${b}`)!.disconnect();
    this.pairs.delete(`${a} ${b}`);
  }
  async settle(): Promise<void> {
    for (let i = 0; i < 40; i++) {
      for (const p of this.pairs.values()) await p.flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  }
}

export const RUCD = { read: true, update: true, create: true, delete: true };
export const at = (rtype: string, id: string): { parent: NodeRef } => ({
  parent: { rtype, id },
});
export const col = (p: MeshPeer, t: string) => p.collection(t);
/** What `p` holds of document `id`, as far as a restart is to keep it. */
export const state = (p: MeshPeer, t: string, id: string) => {
  const r = p.collection(t).replica;
  return {
    doc: r.raw(id),
    v: r.rootStamp(id),
    paths: r.pathStampsOf(id),
    place: r.placeOf(id),
  };
};
