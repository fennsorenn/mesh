# Decision log (autonomous session, 2026-10-16)

Every non-trivial call made while the user was away, with the commit that carries
it, so each can be reviewed and reverted.

## feature/extract-from-vspark

- **Committed without per-commit confirmation** — the user explicitly authorized autonomous, cleanly revertible commits for this session, overriding CLAUDE.md's "confirm commits" rule. (all commits)
- **Did not spawn the `doc-updater` agent; wrote dev-notes directly** — a background agent editing the same working tree while I commit autonomously risks mixing its edits into unrelated commits. (9f699e4)
- **Also moved `containment.ts` (`ContainmentIndex`) out of `@vspark/shared`** — `peer.ts` depends on it via `sync.ts`'s re-export; not named in the task but required. (a42e3a6)
- **Shared sources go into `packages/mesh/src` (`sync.ts`, `containment.ts`, `fracIndex.ts`), not a separate core package** — nothing else would consume a split-out package; one fewer thing to publish. File name `sync.ts` kept for traceability. (a42e3a6)
- **Dropped from `sync.ts`: `SyncEnvelope`, `ResourceClass`, `SyncOp`, `SYNC_MESSAGE_KIND`, `makeHlcClock`, `keyMatches`, `SubscriptionHub` (+ their tests)** — vspark's legacy envelope bus, unused by any mesh code or test; vspark still uses them, so it keeps its own copy when repointed. (6137232)
- **Kept though unused by mesh: clock-offset helpers (`estimateClockOffset`, `makeOffsetTracker`, `localizeAnchor`, `TemporalAnchor`), `evaluateAccess`, `grantCoversSubscription`** — generic (not vspark-specific), small, and vspark's mesh endpoints use the offset tracker. (6137232)
- **The package index exports the whole core model** (HLC, participant helpers, addressing, grant/subscription matchers, `ContainmentIndex`, fracIndex helpers) and `mesh-transports` imports participant helpers from `@fennsorenn/mesh` — so consumers depend on one package. (6137232)
- **Build = plain `tsc -p tsconfig.build.json` per package, no bundler** — sources already use `.js` import suffixes, so emitted ESM runs in Node as is (smoke-tested). (78d4c52)
- **`exports` carry a `source` condition first (→ `src/*.ts`), then `types`/`import` → `dist`; tsconfig `customConditions: ["source"]` and vitest `resolve.conditions`** — the "dev-friendly path": workspace typecheck/tests run against sources with no build; consumers without the condition get dist. A consumer may opt into sources (e.g. Vite `resolve.conditions`). (78d4c52)
- **`files: ["dist", "src"]`** — ships sources so declaration maps and the `source` condition resolve. (78d4c52)
- **`license: "UNLICENSED"`** — no license was specified; placeholder until the user picks one. (78d4c52)
- **Inter-package deps are `workspace:^`** — pnpm rewrites to `^0.1.0` on publish. (78d4c52)
- **mesh-transports keeps its three subpath exports (`./wsServer`, `./wsClient`, `./webrtc`), no root export** — keeps `ws` (Node-only) out of browser bundles. (78d4c52)
- **mesh.md imported verbatim, then trimmed in a separate commit** — so the trim is reviewable as a diff. (8c8adc0, 21674bf)
- **README quick start is also a test (`test/readme.test.ts`)** — keeps the example honest. (9f699e4)

## feature/svelte-bindings

- **Exported `ModelDecl` from the mesh index** — consumers (and the svelte tests) need it to declare models; it was missing. (ab522cc)
- **Naming: `useMeshX` → `meshX(...)` returning `{ current }`; context via `setMeshContext`/`getMesh`/`getCollection`/`getCanWrite`** — Svelte 5 idiom (`current` like `svelte/reactivity`'s `MediaQuery`); `use*` reads as React. (2cedce4)
- **Reads via `createSubscriber` (svelte ≥5.7, so peer dep `^5.7.0` rather than `^5`)** — observer attached only while read reactively, auto-detached; no `$effect` needed inside the library, so selectors are plain `.ts`. (2cedce4)
- **Plain arguments; reactive args by wrapping the binding in `$derived`** — avoids state mutation inside getters and gives fields a natural draft reset on id change. Rejected: getter arguments (`() => id`), which need resubscribe-on-change bookkeeping. (2cedce4)
- **Field draft is `$state.raw`** — values must not be deep-proxied (they are written back into the replica). (2cedce4)
- **Field input binding: `attrs()` spread + `value` setter (→ preview) for `bind:value`** — React's `bind()` name collides conceptually with Svelte's `bind:`. (2cedce4)
- **`meshValue` returns `{ current (get/set), set }` instead of a tuple** — assignable `current` makes `bind:value` possible. (2cedce4)
- **Built with plain `tsc`, not `@sveltejs/package`** — `.svelte.ts` → `.svelte.js` keeps runes for the consumer's compiler (verified with `compileModule`); no `.svelte` components are shipped. Added a `svelte` export condition. (2cedce4)
- **Tests: vitest + `@sveltejs/vite-plugin-svelte@^6` (vite 7), jsdom for one mounted component** — `.svelte` test fixtures are not type-checked (no svelte-check dependency). (2cedce4)
- **No undo-status binding** — mesh-react has none; kept to mirroring the existing surface. Trivial to add later (`peer.onUndoChange`). (2cedce4)

## feature/on-demand-loading

Full design, decisions and friction: [on-demand-loading.md](on-demand-loading.md).

- **Residency unit = root id + containment subtree; app maps subscriptions to roots (`rootsFor`, default `sub.entityId`)** — app-agnostic, matches "campaign = subtree". (739e40a)
- **Load before admission; block the whole sender (queue its later messages) while its sub loads; reuse `sub_wait`, failure → `sub_err`** — subtree grants need the index populated; queuing keeps per-link order so a write right after subscribe can't overtake the load; no wire change. (739e40a)
- **Holders: incoming subs (admitted or held), own interests, `retain()` handles; idle eviction via timer (`idleEvictMs`), off unless configured** — (739e40a)
- **Eviction is silent (no remove events/taps/fan-out) with an `onEvict` hook; postponed by pending/forwarded acks (forwarded acks now record the doc id); drops this peer's undo/redo groups touching the subtree; keeps mount stamps** — pinning roots for server undo would keep everything resident; dropping is the safe direction. (739e40a)
- **Residency-enabled authority rejects patches to unknown, non-tombstoned docs with `not-resident`** — otherwise they are parked and acked without being persisted (data loss). Upserts/removes still apply (LWW-consistent with storage). (739e40a)
- **Writes do not trigger loads** — documented friction; server code uses `retain()`. (739e40a)
- **Explicit `evict` refused as `pending` re-arms the idle timer** — (ea16fc8)
- **Clock ping/pong bypass the per-sender queue** — (d89bcbd)
- **Tests use real timers with short (10–40ms) windows** — loopback delivery is timer-based; ran the suite 5× without flakes, but these are the tests to look at first if CI is slow. (ea16fc8)

## feature/versioning

Full design and decisions: [versioning.md](versioning.md).

- **Snapshots (committed doc after each change), not an op log** — restore is "write this doc"; replaying patches against per-path LWW stamps would be lossy/complex. (9158719)
- **Peer-local `CollectionConfig.history`, not `ModelDecl`** — only the persisting peer should record. (9158719)
- **Recorded in `runTaps` after the persistence taps** — a throwing tap rolls the write back; recording first would leave phantom revisions. (9158719)
- **Store failures are logged, never reject writes** — history is derived from the document, not the other way round. (9158719)
- **Retention enforced by the store (`prune` called per doc after append); newest always kept; `maxAgeMs` against wall clock at prune** — the mesh can't see app storage. (9158719)
- **Restore writes the whole document (`set(id, '', doc)`) or a remove** — normal write path ⇒ synced, persisted, undoable, itself recorded. Fields added since are dropped (that is what restore means). (9158719)
- **No built-in client↔server history protocol, no coalescing, no subtree restore** — need a reserved rtype/message kind and grant rules worth the user's review; left as follow-ups. (9158719)
- **Revision `op` is the change's `DocOp` (`upsert`/`patch`/`remove`), not created/modified** — the tap can't see the pre-state; honest over guessed. (9158719)

## bugfix/grant-changes (found while integrating rpg_manager)

- **Grant changes re-project live subscriptions (resync snapshot + retraction), on by default** — a newly visible document only arrived with its next write, and a revoked one stayed in the subscriber's replica (a privacy gap for per-player visibility). Changes behaviour that a test pinned ("revoking stops delivery" now also retracts); vspark should be fine with it but note it when repointing.
- **Resync is sent before the grant delivery** — otherwise a subscriber that loses all coverage drops its leg first and ignores the retraction.
- **Retraction is silent storage-wise (no tombstone/taps) but visible to observers (`remove` + `retracted: true`)** — UIs must drop it; persistence must not.
- **Field shape differences adopt the source's copy; value differences stay LWW** — LWW can't remove withdrawn fields or bring back fields under stamps already held; values may be an in-flight local write.
- **Retraction skipped for multi-source subscriptions** — another source may still serve it.
- **`grants.batch(fn)`** — recomputing a player's per-entity grants was O(grants) delivery rounds.
- **`delegateGrants: false` option (default true)** — delegated grants tell every tab which entities other participants can see; only needed for direct links.

## bugfix/retract-order-and-reparent (found while integrating rpg_manager)

- **Resync retraction decides its scope before retracting** — retracting a parent dropped its index entry, so its children no longer matched the subtree and stayed.
- **A guarded write cleared against the authority's grants before applying is sent to it whole** (`clearedWrites` checked in egress) — a reparent out of the granted subtree failed egress's post-apply check and was dropped silently, so the writer only saw a revert after the ack timeout instead of the authority's verdict.
- **Rollbacks restore the containment index too (`Collection.restore`)** — a refused/timed-out reparent left the document filed under the parent it never got, which then denied the writer's next write to it.

## feature/vspark-redesign (2026-12-24)

The standalone repo took vspark's redesigned mesh (4f4fa8b): `packages/mesh`,
`mesh-transports` and `mesh-react` replaced with vspark's copies (vspark
`feature/mesh-home-fixes` 18dffb28), with the `@vspark/shared/sync` pieces put inside
the package. Plan: vspark's `dev-notes/plans/mesh-standalone-switch.md`.

Decided by the user:

- **Other consumers stay on dev** — rpg_manager and volleyball keep using `dev`
  (c02a378) until a separate migration session; this branch doesn't go into `dev`
  before that.
- **Publish publicly to npmjs** (`@fennsorenn` organization), with a local link
  override for vspark development: vspark's committed lockfile names the
  registry version, and `pnpm link` points it at a local checkout on the
  developer's machine. (First decided as GitHub Packages, 2026-12-24; moved to
  npmjs on 2026-12-25 because GitHub Packages needs a token for every install.)
- **Lazy loading is per type, at node/subtree granularity** — replaces residency; see
  [lazy-types.md](lazy-types.md).
- **Subtree deletes stay with the app** — the mesh does no persistence.
  *(Superseded 2026-12-30, see [below](#2026-12-30--the-mesh-manages-the-tree-04-m1).)*
- **Redial backoff cap is a setting** (`maxRedialMs`, default 60 s) — vspark caps it at
  10 s.

Ported from this repo onto the redesign: the doubling WebRTC redial backoff (capped by
`maxRedialMs`), the `browserTransports` helper, and caller cancellation of blob fetches
(`EnsureOptions.signal`). mesh-svelte's tests use the new grant and subscription shapes.
`test/readme.test.ts` asserts the rewritten README quick start.

Not carried over (kept in git history, dev c02a378):

- **Residency** — to be redesigned as per-type lazy loading.
- **Revision history** — deferred; no vspark need.
- **Sibling direct links** — deferred; no gain on a local server.
- **TURN detection** — deferred with sibling links.
- **This repo's own blob transfer** — vspark's is taken instead.
- **The stale preview bench** — stale.

`delegateGrants: false` and the public `grants.batch(fn)` from `bugfix/grant-changes`
were then ported (a669873; **decided**, user, 2026-12-25: rpg_manager uses both).

Breaking: grants are `{ grantee, root, types, rights }`, subscriptions
`{ types, root? }`; `authority` overrides, `beforeTx` and `evict` are gone.

## 2026-12-25 — Class models, lazy loading, storage adapters (planned)

Plans: [class-models.md](class-models.md), [lazy-types.md](lazy-types.md),
[store-adapters.md](store-adapters.md). Decided by the user:

- **Models are classes registered with annotations** (decorators).
- **Loading is a model's callback or a dedicated loader class** that is passed the
  request; they coexist, and the loader is called when the model's load returns
  nothing.
- **Documents can optionally be class instances**, configurable; vspark keeps plain
  objects for now.
- **One declaration**: the mesh model is what the storage side uses, so documents are
  not declared twice; the default load is wired to an ORM, or an ORM is easily wired
  through the loader class.
- **Field decorators carry storage hints** from the start, so per-type tables can be
  generated later.

The concrete shapes in the three plans (standard decorators, explicit model lists,
`undefined` vs `null` hand-over, load scopes, incomplete-by-default, the
`DocumentStore` interface) are proposals awaiting review.

## 2026-12-30 — The mesh manages the tree (0.4, M1)

Plan: vspark's `dev-notes/plans/mesh-0.4-implementation.md` (branch
`feature/mesh-review-2`). Built on `feature/mesh-0.4-tree`, on `dev` since. Decided by
the user:

- **Removing a document removes its whole subtree on every peer; undo restores it
  from the home** — supersedes "Subtree deletes stay with the app" (2026-12-24).
- **The parent and sibling order are mesh-managed**, outside the app's fields; models
  list allowed parent types as plain data.
- **A create without a parent goes under the writing peer's own home** (a tab's own, on
  a tab).
- **Ids are unique across types** — a clash is refused.
- **The undo guard compares per field.**

The decisions of the phases after M1 up to M11 are in the sections of
[modules/mesh.md](../modules/mesh.md) and [modules/mesh-storage.md](../modules/mesh-storage.md)
they are about, marked **Decided**.

## 2027-01-01 — Parts and public surface (0.4, M10)

Built on `feature/mesh-0.4-surface`, on `dev` since. Two decisions of the 0.4 plan:

- **`peer.ts` is split into parts** (97), with no change of behaviour: `MeshPeer` is the
  front, a `Core` holds what is shared, and each part is a file in `src/peer/`. (abb4aaf
  to d586e51; [details](../modules/mesh.md#inside-a-peer-the-parts))
- **Three tiers of exports** (30): the root for apps, `@fennsorenn/mesh/integration` for
  transports, stores and storage adapters, the rest hidden. The bookkeeping of `MeshPeer`
  is hidden too. (99fa6e3; [details](../modules/mesh.md#what-the-package-exports))

Which name goes where, decided by the supervising session:

- **Who decides is a small group, `peer.decider`** (`of`, `isSelf`, `reachable`), in place of
  `isOwnHome`, `homeOf`, `deciderFor` and `reachable`. `connected(peer)` stays on the peer.
- **Helpers from before the mesh had grants and clocks of its own are hidden**:
  `evaluateAccess`, `granteeCandidates`, `subscriptionMatches`, `ContainmentIndex`,
  `parseKey`, `makeOffsetTracker`. `compareHLC` goes to `/integration`.
- **`path`, `getPath`, `setPath` and `REMOVE` are in the root**, as they belong to writing
  fields. `deepEqual` and `flattenToLeaves` are hidden.
- **`createLoopbackPair` is in `/integration`**: apps use it only in tests.

This supersedes "The package index exports the whole core model" (2026-10-16).
