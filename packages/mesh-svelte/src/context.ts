/**
 * The peer as the app's store: provide it once from a root component
 * (`setMeshContext(peer)`), then reach it and its collections from any
 * descendant (`getMesh()`, `getCollection('note')`). Like all Svelte context,
 * these must be called during component initialisation.
 */
import { getContext, hasContext, setContext } from 'svelte';
import type { Collection, MeshPeer } from '@fennsorenn/mesh';
import type { Reactive } from './selector.js';
import { meshCanWrite } from './status.js';

const KEY = Symbol('fennsorenn.mesh');

/** Provide the app's peer to every component below. Returns it. */
export function setMeshContext(peer: MeshPeer): MeshPeer {
  return setContext(KEY, peer);
}

/** The provided peer. Throws when no ancestor called `setMeshContext`. */
export function getMesh(): MeshPeer {
  if (!hasContext(KEY))
    throw new Error('mesh-svelte: no setMeshContext(peer) above this component');
  return getContext<MeshPeer>(KEY);
}

/** A collection of the provided peer, by name. */
export function getCollection<T extends object = Record<string, unknown>>(
  rtype: string
): Collection<T> {
  return getMesh().collection<T>(rtype);
}

/** `meshCanWrite` against the provided peer (mesh-react's `useMeshCanWrite`). */
export function getCanWrite<T extends object>(
  col: Collection<T>
): Reactive<boolean> {
  return meshCanWrite(getMesh(), col);
}
