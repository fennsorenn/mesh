# Plan: class-based models

> Branch: `feature/lazy-types` · Status: built (user approved starting, 2026-12-25)
> This plan is the seed context for a cloud worker. It is a starting point, not an
> airtight spec — the worker is interactive and may ask to refine it.
> Since 0.4 (M1) `@parent` and the static `parent` are gone: `@model(rtype, { parents })`
> lists allowed parent types (see [modules/mesh.md](../modules/mesh.md#placement)).
> Since 0.4 (M2) a class is the only form (no `ModelDecl` records), and a subclass without its
> own `@model` can't add fields (see [modules/mesh.md](../modules/mesh.md#model-classes)).
> Order: this plan comes first; [lazy-types.md](lazy-types.md) builds on it, and
> [store-adapters.md](store-adapters.md) on both.

## Goal

Declare a document type once, as a class with decorators, instead of a `ModelDecl`
object next to a separately written document interface. The same declaration feeds the
mesh, the optional class-instance mode, lazy loading (a model's own `load`) and storage
adapters (fields with storage hints), so an app does not declare its documents twice.

## Constraints

- **[decided]** (user, 2026-12-25) Models are classes registered with annotations
  (decorators).
- **[decided]** (user, 2026-12-25) Loading is either a callback of the model class or a
  dedicated loader class that is passed the request; both coexist, and the loader is
  called when the model's load returns nothing. (The exact hand-over value is proposed
  in [lazy-types.md](lazy-types.md).)
- **[decided]** (user, 2026-12-25) Documents can optionally be instances of their model
  class. It is configurable; vspark keeps plain objects for now.
- **[decided]** (user, 2026-12-25) The mesh model should be the one declaration the
  storage side uses too, so documents are not declared twice. Field decorators carry
  storage hints from the start, so per-type tables can be generated later.
- **[proposed]** Standard (TC39) decorators, not `experimentalDecorators`: TypeScript 5
  and the esbuild in consumers' Vite support them. Field decorators use the class's
  decorator metadata (`Symbol.metadata`, TS 5.2+).
- **[proposed]** Decorators only attach metadata; nothing registers globally. A peer
  gets an explicit list: `createMeshPeer({ models: [Campaign, Scene, Note] })`. Reason:
  what a peer knows must not depend on import order, and tests run many peers in one
  process.
- **[proposed]** A decorated class compiles to today's `ModelDecl` inside the mesh.
  Plain `ModelDecl` records keep working, so consumers move over type by type.
- **[proposed]** Model classes stay free of storage code. They live in shared code that
  browsers import; `load` is added by a backend-only subclass or comes from the peer's
  loader (see lazy-types.md).

## Files in scope

- `packages/mesh/src/model.ts` (new) — decorators, metadata, compiling a class to
  `ModelDecl`.
- `packages/mesh/src/collection.ts` — `ModelDecl` gains what the class carries (`lazy`,
  `reads`, `load`, field list); instance mode on reads.
- `packages/mesh/src/peer.ts` — `MeshPeerConfig.models` accepts classes as well as the
  record form; the `instances` setting.
- `packages/mesh/test/` — new tests (see Acceptance).

## Out of scope

- Moving vspark's `shared/src/models.ts` and rpg_manager's models to classes (consumer
  work; vspark keeps plain records and plain documents for now).
- Lazy loading itself ([lazy-types.md](lazy-types.md)) and storage adapters
  ([store-adapters.md](store-adapters.md)).

## Approach (proposed)

### Declaring

```ts
@model('scene', { lazy: true, channels: ['committed', 'preview'] })
export class Scene {
  @field('uuid') id!: string;
  @parent('project') @field('uuid') projectId!: string;
  @field('string') name!: string;
  @field('number') @clockField() startEpoch!: number;
  @field('json') settings!: SceneSettings;

  static validate(doc: Scene, ctx: ValidateContext<Scene>): Scene { … }
  static reads(doc: Scene, ctx): ReadDecl[] { … }        // lazy-types.md, point 5
  static mountOf(doc: Scene) { … }
}
```

- `@model(rtype, options)` — class decorator: the type name and type-level settings
  (`lazy`, `channels`).
- `@field(kind)` — a stored field with its storage hint: `'string' | 'number' |
  'boolean' | 'uuid' | 'json' | 'timestamp'` (the list can grow). TypeScript types are
  erased at run time, so the hint is what an adapter creates columns from.
- `@parent(rtype)` — the field holding the parent's id; replaces the `parent` function
  for the common case. A static `parent(doc)` method stays available for parents that
  depend on the document (vspark's top-level-under-home cases).
- `@clockField()` — replaces `clockFields`.
- Static methods replace the function-valued `ModelDecl` entries: `validate`, `reads`,
  `mountOf`, and `load` (backend subclass, lazy-types.md). They receive the
  document's fields (`ModelFields<T>`), never instances: checks run on stored data.

The `T` of `Collection<T>` comes from the class, so `peer.collection(Scene)` is typed
without a separate interface.

### Instances (optional)

- Setting: `instances: true` per peer, overridable per model with a static
  `instances` on the class (built that way, not as a `@model` option, because
  TypeScript can see a static: reads are typed as instances only when the class
  sets `static instances = true`; otherwise they are typed as the fields
  (`ModelFields<T>`), which instances also have). Default off.
- The replica keeps plain objects; with instances on, reads (`get`, `children`,
  `subtree`, observer payloads) return instances built from them (prototype set, fields
  assigned).
- `get(id)` returns the same instance until the document changes, so React and Svelte
  change checks keep working.
- Assigning to an instance's field writes nothing; writes stay explicit
  (`collection.update`, or a `save()` helper if wanted). No proxies.
- Writes accept instances and store their declared fields only.

## Acceptance / verification

- `pnpm typecheck` and `pnpm test` pass; existing record-form tests unchanged.
- A decorated class and the equivalent `ModelDecl` record behave the same (parent,
  checks, clock fields, mounts) — one test suite run against both forms.
- Two peers in one process with different model lists do not see each other's models.
- Instance mode: reads return instances with working methods; identity is stable until
  a change; assigning a field sends nothing; a plain-mode peer and an instance-mode peer
  replicate the same document.
- The README quick start gains a class-model example, asserted by `readme.test.ts`.

## Output

Not merged into `dev` until the migration session takes it (vspark's switch plan, step
5: the other consumers stay on dev c02a378 until then).
