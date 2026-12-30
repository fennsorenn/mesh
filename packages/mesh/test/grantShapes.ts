/**
 * Test helpers for the (root, types, rights) grant shape: homes as roots,
 * home parents for collections that would otherwise be parentless, and
 * subscriptions by type.
 */
import type { Collection } from '../src/collection.js';
import type { ModelClass } from '../src/model.js';
import type { MeshPeer } from '../src/peer.js';
import type { GrantInput, NodeRef, Rights } from '../src/sync.js';
import type { SubscriptionRequest } from '../src/wire.js';
import { colOf, declare, type Decls } from './declare.js';

export const RUCD: Rights = {
  read: true,
  update: true,
  create: true,
  delete: true,
};
export const READ: Rights = { read: true };

/** The home node of peer `peerId`. */
export const home = (peerId: string): NodeRef => ({
  rtype: 'home',
  id: peerId,
});

/** A parent function: every document hangs off `peerId`'s home. */
export const homeParent = (peerId: string) => (): NodeRef => home(peerId);

/** A parent function for `parentId` trees whose top level hangs off
 *  `peerId`'s home. */
export const treeParent =
  (peerId: string, rtype = 'node') =>
  (d: { parentId?: string | null }): NodeRef =>
    d.parentId ? { rtype, id: d.parentId } : home(peerId);

/** The types the test trees nest (what `placed` lets a type sit under). */
const TEST_PARENTS = ['home', 'node', 'doc', 'note', 'project', 'scene'];

/** Model classes for types {@link placed} opens. */
export const placedModels = (types: Decls): ModelClass[] =>
  declare(
    Object.fromEntries(
      Object.entries(types).map(([t, d]) => [
        t,
        { parents: TEST_PARENTS, ...d },
      ])
    )
  );

/** A collection whose documents go where `parent` says when they are written
 *  whole (`create`, `set` with no path, `put`), for tests that build a tree
 *  from a field of their documents. The mesh sees an ordinary parent; a null
 *  one is its default, the writer's home. */
export function placed<T extends { id: string }>(
  peer: MeshPeer,
  rtype: string,
  { parent }: { parent: (d: T) => NodeRef | null }
): Collection<T> {
  const col = colOf<T>(peer, rtype);
  const { create, put, set } = {
    create: col.create.bind(col),
    put: col.put.bind(col),
    set: col.set.bind(col),
  };
  const at = (d: T) => parent(d) ?? undefined;
  col.create = (d, o) => create(d, { parent: at(d), ...o });
  col.set = (id, path, v, o) =>
    path === '' ? col.create(v as T, o) : set(id, path, v, o);
  col.put = (d, o) => {
    const p = at(d);
    return put(d, { place: p && { parent: p, order: '' }, ...o });
  };
  return col;
}

/** A grant to `grantee` on `types` everywhere under `peerId`'s home. */
export const atHome = (
  peerId: string,
  grantee: string,
  types: string[],
  rights: Rights,
  extra: Partial<GrantInput> = {}
): GrantInput => ({ grantee, root: home(peerId), types, rights, ...extra });

/** A grant to `grantee` on `types` at and below node `root`. */
export const atNode = (
  root: string,
  grantee: string,
  types: string[],
  rights: Rights,
  rtype = 'node',
  extra: Partial<GrantInput> = {}
): GrantInput => ({
  grantee,
  root: { rtype, id: root },
  types,
  rights,
  ...extra,
});

/** A subscription to `types` (whatever the source lets us read). */
export const subTypes = (
  types: string[],
  extra: Partial<SubscriptionRequest> = {}
): SubscriptionRequest => ({ types, ...extra });

/** A subscription to `types` at and below node `root`. */
export const subAt = (
  root: string,
  types: string[],
  rtype = 'node',
  extra: Partial<SubscriptionRequest> = {}
): SubscriptionRequest => ({ types, root: { rtype, id: root }, ...extra });
