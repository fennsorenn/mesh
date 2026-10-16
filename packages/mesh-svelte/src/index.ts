/**
 * @fennsorenn/mesh-svelte — Svelte 5 (runes) bindings for the mesh store.
 *
 * The surface mirrors @fennsorenn/mesh-react: every `useMeshX` hook is a
 * `meshX` function returning an object with a reactive `current` (or, for
 * fields, `value`). Bindings subscribe to the replica only while read
 * reactively, and serve referentially stable values between changes. Writes go
 * straight to the collection.
 *
 *   React                         Svelte
 *   useMeshSelector               meshSelector(col, sel, compute, opts).current
 *   useMeshDoc / Subtree /        meshDoc / meshSubtree / meshChildren /
 *     Children / All                meshAll (...).current
 *   useMeshValue → [v, set]       meshValue(...) → { current, set }
 *   useMeshField                  meshField(...) → { value, preview, commit, set, attrs }
 *   useMeshStatus / useCanWrite   meshStatus(peer) / meshCanWrite(peer, col)
 *   MeshProvider / useMesh /      setMeshContext(peer) / getMesh() /
 *     useCollection / useMeshCanWrite  getCollection(rtype) / getCanWrite(col)
 */
export {
  MeshSelector,
  meshAll,
  meshChildren,
  meshDoc,
  meshSelector,
  meshSubtree,
  meshValue,
} from './selector.js';
export type { MeshSelectorOptions, MeshValue, Reactive } from './selector.js';
export { MeshField, meshField } from './field.svelte.js';
export type { MeshFieldAttrs, MeshFieldOptions } from './field.svelte.js';
export { MeshStatusState, meshCanWrite, meshStatus } from './status.js';
export { getCanWrite, getCollection, getMesh, setMeshContext } from './context.js';
