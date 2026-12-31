/**
 * @fennsorenn/mesh-storage/json: every document in one table, as JSON. A new
 * type needs no change to the database.
 *
 * ```ts
 * const storage = jsonStorage(db);
 * for (const sql of storage.schema()) await db.run(sql, []); // or a migration
 * const peer = createMeshPeer({ identity, models, ...storage.config });
 * await storage.open(peer);
 * peer.addTransport(transport);
 * ```
 */
import type { AsyncDatabase, Database, SyncDatabase } from './sql.js';
import { AsyncStorage, SyncStorage, type StorageOptions } from './storage.js';

export function jsonStorage(
  db: SyncDatabase,
  opts?: StorageOptions
): SyncStorage;
export function jsonStorage(
  db: AsyncDatabase,
  opts?: StorageOptions
): AsyncStorage;
export function jsonStorage(
  db: Database,
  opts: StorageOptions = {}
): SyncStorage | AsyncStorage {
  return db.sync ? new SyncStorage(db, opts) : new AsyncStorage(db, opts);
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
  Database,
  Dialect,
  Row,
  SyncDatabase,
} from './sql.js';
