# mesh-svelte — Svelte 5 bindings (`@fennsorenn/mesh-svelte`)

**Status:** implemented. Tests: `packages/mesh-svelte/test/` (runes via
`$effect.root` + `flushSync`, one mounted component under jsdom). Since
4f4fa8b the test helpers (`test/helpers.ts`) use the redesigned mesh API:
notes declare a `parent` (top-level notes under `{ rtype: 'home', id }`), the
server grants `{ grantee, root, types, rights }` and the tab subscribes
`{ types: ['note'] }`. Depends on [mesh](mesh.md) (Collection observe/read/write API, peer status).

Mirrors the `@fennsorenn/mesh-react` surface for Svelte 5 runes. Peer dependency
`svelte ^5.7.0` (`createSubscriber` from `svelte/reactivity`).

## Surface

| mesh-react | mesh-svelte | returns |
|---|---|---|
| `useMeshSelector(col, sel, compute, {skip, deps})` | `meshSelector(col, sel, compute, {skip})` / `new MeshSelector(...)` | `{ current }` |
| `useMeshDoc(col, id)` | `meshDoc(col, id)` | `{ current: T \| undefined }` |
| `useMeshSubtree` / `useMeshChildren` / `useMeshAll` | `meshSubtree` / `meshChildren` / `meshAll` | `{ current: T[] }` |
| `useMeshValue(col, id, path, defaults)` → `[v, set]` | `meshValue(...)` | `{ current (get/set), set(v, opts) }` |
| `useMeshField(col, id, path, fallback, opts)` | `meshField(...)` / `new MeshField(...)` | `{ value (get/set), editing, preview, commit, cancel, set, attrs() }` |
| `useMeshStatus(peer)` | `meshStatus(peer)` | `{ current: MeshStatus }` |
| `useCanWrite(peer, col)` | `meshCanWrite(peer, col)` | `{ current: boolean }` |
| `<MeshProvider peer>` / `useMesh()` / `useCollection(Class)` / `useMeshCanWrite(col)` | `setMeshContext(peer)` / `getMesh()` / `getCollection(Class)` / `getCanWrite(col)` | — |

## Patterns

**Reads subscribe lazily.** `MeshSelector` and `MeshStatusState` wrap
`createSubscriber`: the collection observer is attached when the first reactive
reader (effect, `$derived`, template) reads `current`, and detached (on a
microtask) when the last one is destroyed. The derived value is cached and only
recomputed on a matching change, so `current` is referentially stable between
changes. Read outside a reactive context, `current` is computed fresh and nothing
is subscribed.

**Arguments are plain values; reactivity comes from `$derived`.** For a reactive
id, create the binding inside `$derived`:

```svelte
<script lang="ts">
  import { getCollection, meshDoc, meshField } from '@fennsorenn/mesh-svelte';
  let { id } = $props();
  const notes = getCollection(Note);
  const doc = $derived(meshDoc(notes, id));
  const title = $derived(meshField(notes, id, 'title', ''));
</script>

<h1>{doc.current?.title}</h1>
<input {...title.attrs()} />
<!-- or: <input bind:value={title.value} onblur={() => title.commit()} /> -->
```

A new id gives a new binding (and a field with no stale draft); the old one
unsubscribes when nothing reads it. This replaces React's effect that resets the
draft on `(col, id, path)` change, and it is why `meshSelector` has no `deps`
option: mesh-react's `useMeshSelector` needs `deps` because it caches one
selector per `(rtype, selector)` key across renders, while a Svelte binding is
created anew for new arguments.

**Fields.** `meshField` is the `.svelte.ts` module (`field.svelte.ts`): the draft
is `$state.raw`, so values are not deep-proxied. Semantics are identical to
mesh-react's `useMeshField`: previews on the `preview` channel throttled to
`previewIntervalMs` (default 33ms), the draft wins mid-edit, a commit equal to
the gesture's starting value is skipped, one commit = one undo step,
`livePreview: false` keeps the draft local. `attrs()` returns
`{ value, oninput, onblur }` for spreading; `parse` converts the input string.

A preview stays, on every peer, until a commit or `cancel()` ends it. A commit
that changes nothing cancels it too. A control that can go away mid-edit calls
`cancel` itself, since the binding has no lifecycle of its own (mesh-react's hook
does it on unmount):

```svelte
<script lang="ts">
  import { onDestroy } from 'svelte';
  const title = meshField(notes, id, 'title', '');
  onDestroy(title.cancel);
</script>
```

With the field in a `$derived`, cancel the old one when `id` changes as well: an
`$effect` that reads it and returns its `cancel` covers both.

`commit` takes an optional value — don't pass it directly as an event handler
(`onblur={title.commit}` would commit the event object); wrap it.

## Packaging

Built with plain `tsc` like the other packages: `field.svelte.ts` emits
`dist/field.svelte.js` with runes intact, which the consumer's Svelte compiler
(vite-plugin-svelte) compiles as a rune module. Exports add a `svelte`
condition. `.svelte` files exist only as test fixtures, so no `svelte-package`
or `svelte-check` is needed (the fixtures are type-checked only by compiling).

## Extending

A new binding over another observable (e.g. undo status via
`peer.onUndoChange`) follows `MeshStatusState`: `createSubscriber` whose start
caches the current value and registers the observer, returning its unsubscribe.
Not yet provided: undo status (mesh-react has no hook for it either), and
counterparts of mesh-react's `useMeshLayers`, `useMeshSaved` and `useMeshIsLive`;
`meshSelector(col, id, (c) => c.layers(id, path))` does the same.
