# Architecture

pnpm workspace of publishable TypeScript packages (ESM, `tsc` → `dist/`,
public on npmjs under `@fennsorenn`). Extracted from vspark; since 4f4fa8b it
carries vspark's redesigned mesh (homes and trees). Consumers: vspark (moving
onto the published package), rpg_manager and volleyball (still on this repo's
`dev`, c02a378, until a separate migration session).

## Modules

| Module | Package | Status | Doc |
|---|---|---|---|
| Core store (peer, collection, replica, channels, undo, HLC/sync model, containment, fracIndex) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md) |
| Homes and trees: built-in `home` document per peer; the home of a document's tree decides its writes | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#homes-and-the-tree) |
| Grants as (root, types, rights) with delegation chains, one egress filter | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#grants) |
| Caches follow their subscriptions (complete snapshots, drops) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#caches-follow-their-subscriptions) |
| Shares and mounts (built-in `share` document, `mountOf`) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#shares-and-mounts) |
| Version check (`MESH_PROTOCOL` + a hash of the declarations, with the app's optional `modelsVersion`; hash unreleased) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#compatibility-check-version-message) |
| Blobs: content-addressed, streaming, ranged stores, binary frames with flow control, caller cancellation | `@fennsorenn/mesh`, `@fennsorenn/mesh-transports` (`./pacing`) | implemented | [modules/mesh.md](modules/mesh.md#blobs) |
| Transports: WS server/client, tab↔tab WebRTC (redial backoff, `maxRedialMs`), `browserTransports` helper | `@fennsorenn/mesh-transports` | implemented | [modules/mesh.md](modules/mesh.md#direct-links-tabs) |
| React bindings | `@fennsorenn/mesh-react` | implemented (no tests of its own) | [modules/mesh.md](modules/mesh.md#packages) |
| Svelte 5 bindings | `@fennsorenn/mesh-svelte` | implemented | [modules/mesh-svelte.md](modules/mesh-svelte.md) |
| Per-type lazy loading (`lazy: true`, node/subtree granularity) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#lazy-loading) |
| Class-based models (`@model`, `@field`; optional instances) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#model-classes) |
| Declared types (0.4, M2): classes only, all open at creation, unknown types refused with an error; models that extend each other, abstract models | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#models-that-extend-each-other) |
| Channels as layers (0.4, M3): a base channel per document and a patch per other channel, values that end with their writer, rights by channel, removing keys | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#channels-and-layers) |
| Grants as documents (0.4, M4): built-in `grant` type, tabs issue by what they hold, `grants.types()`, mount times | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#grants) |
| Subscriptions by unit (0.4, M5): what a peer without a loader reads it subscribes, held while observed or read; `subscribe({ unit })` | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#units) |
| Mailboxes (0.4, M6): messages consumed once, `message: true` types, `peer.mailboxes`, requests, queues that survive a restart (`mailStore`); instead of the `control` channel | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#mailboxes) |
| Writes, batches, outcomes (0.4, M7): `peer.onOutcome` and `quiet`, a batch as one set per home | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#write-outcomes-are-visible), [batches](modules/mesh.md#writes-that-travel-together-tx) |
| Signed writes: key pairs, statements of tabs' keys (0.4, M4); the home checks every write unless its channel says `signed: false`, a home's documents only from that home (M8) | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#signed-writes) |
| Wire (0.4, M8): signing, ids of hidden parents, blob lifetime, wire shapes (values that keep their keys as binary frames, `@wire`) | `@fennsorenn/mesh`, `@fennsorenn/mesh-transports` | implemented (on dev, unreleased) | [signing](modules/mesh.md#signed-writes), [hidden parents](modules/mesh.md#parents-the-subscriber-isnt-shown), [blobs](modules/mesh.md#blobs), [wire shapes](modules/mesh.md#wire-shapes) |
| Sibling direct links (same-server tabs, `directSiblings`, off by default) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#sibling-links-tabs-of-one-server) |
| Mesh-managed tree (0.4, M1): a document's parent and sibling order as its place outside its fields, moves, removal of whole subtrees, undo per field, convergence after refused and racing tree writes | `@fennsorenn/mesh` | implemented (on dev, unreleased; includes placement by intent and the other follow-ups of decisions 38–41) | [modules/mesh.md](modules/mesh.md#placement) |
| The parent on the document (0.5): every document handed out carries its parent under a symbol key, `parentOf(doc)`; writes ignore it | `@fennsorenn/mesh` | implemented (unreleased) | [modules/mesh.md](modules/mesh.md#the-parent-on-the-document) |
| Storage adapters (0.4, M9): optional package for peers that store their tree in SQLite or PostgreSQL; one JSON table (`/json`) or a table per type (`/typed`) | `@fennsorenn/mesh-storage` | implemented (on `dev`, unreleased) | [modules/mesh-storage.md](modules/mesh-storage.md); [the core's side](modules/mesh.md#what-the-core-offers-a-storage) |
| Repair by comparison (0.4, M11): linked peers compare hashes of what they hold, on reconnect and when documents were quiet after changes, and send only what differs (`compareAfterMs`, `peer.comparisons`) | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [modules/mesh.md](modules/mesh.md#repair-by-comparison) |
| Public surface (0.4, M10): `peer.ts` split into parts (`src/peer/`), exports in three tiers (root for apps, `/integration` for transports, stores and adapters, the rest hidden), `peer.decider` | `@fennsorenn/mesh` | implemented (on dev, unreleased) | [parts](modules/mesh.md#inside-a-peer-the-parts), [exports](modules/mesh.md#what-the-package-exports) |
| Residency (on-demand loading / eviction) | — | not in the code since 4f4fa8b (history: dev c02a378); superseded by lazy types | [plans/on-demand-loading.md](plans/on-demand-loading.md) |
| Per-document revision history | — | not in the code since 4f4fa8b (history: dev c02a378) | [plans/versioning.md](plans/versioning.md) |
| TURN detection | — | not in the code since 4f4fa8b (history: dev c02a378) | [plans/sibling-direct-links.md](plans/sibling-direct-links.md) |

Plan for 0.4: `dev-notes/plans/mesh-0.4-implementation.md` in the vspark repo, branch `feature/mesh-review-2`.
All its mesh phases (M1 to M11) are built and on `dev`. The five packages are at
version 0.4.0, not published. What apps have to change: [CHANGELOG.md](../CHANGELOG.md).

## How it fits together

- Every participant runs a `MeshPeer` with an in-memory `Replica` per collection.
  Writes apply locally, fan out over links, and converge by per-path HLC LWW.
  What a lost or crossing message leaves different, linked peers find by comparing
  hashes, and the source of the subscription sends it again.
- Every peer has a `home` document; every document hangs off a home, directly
  or through its ancestors. The mesh keeps where each document sits (parent and
  sibling order), with its own stamp; apps give it at `create` and `move` and
  read it through `peer.tree`, or the parent from the document itself (`parentOf`). The **home of a document's tree decides** its
  committed writes (ack / correct / reject); writes travel hop by hop toward it.
  A refused write is taken back by its stamp, and its writer ends up with the
  home's document.
  Every other replica is a **cache** of its subscriptions: a complete snapshot
  from the home replaces it, and what nothing covers is dropped.
- Access is whitelist grants on (root, types, rights), checked per document at
  one egress point (`egress` in `peer/routing.ts`). A grant from another server becomes a
  `share` document on the receiver; a mount document subscribes to it. The
  grants a peer issues are `grant` documents in its home.
- Peers in between only pass writes on. A write carries its writer's signature
  (unless its channel says `signed: false`), which its home checks against the key
  the writer's grant names, or, for a tab, the one its server vouches for.
  Documents are taken only from their home, or by a tab from its own server.
- Durable peers persist through `onCommitted` taps and hydrate with `put` /
  `putTombstone`. The core does no storage: the app writes it, or takes
  `mesh-storage`, which plugs into the peer's loader, taps, `commitSet` and
  `mailStore`.
- A channel is a layer of a document. The one it was created on is its base;
  on each other channel its type lists it can have a patch, and reads show the
  topmost value, field by field. Built in are `committed` (the only one that is
  saved, decided by the home and undoable), `runtime`, `preview` and `local`
  (never sent); apps declare more with `defineChannel`.
- What is consumed once instead of being state (a command, an alert) is a
  message, sent to a mailbox: a document in the tree, whose home keeps the queue.
- `MeshPeer` is a front. What it does is in parts, one file each in `src/peer/`, that share a
  `Core`.
- Transports implement a small SPI (`transport.ts`); `loopback.ts` is the
  reference implementation used throughout the tests.
- UI bindings (React, Svelte) are thin reactive wrappers over
  `Collection.observe` and the peer's status/undo observers.

## Key decisions

- Durability is never in the core (hydrate + tap) — apps own the database.
- Exports come in three tiers, and a test pins the names (**decided**, decision 30 of the
  0.4 plan; the names by the supervising session, 2027-01-01;
  [details](modules/mesh.md#what-the-package-exports)).
- The parts of a peer reach each other through one internal object, not through narrow
  interfaces: most calls go from one part to another (**decided**, decision 97 of the 0.4
  plan; [details](modules/mesh.md#inside-a-peer-the-parts)).
- Storage adapters are one optional package outside the core (**decided**,
  supervising session, 2026-12-31; [details](modules/mesh-storage.md#decisions)):
  - The mesh's own facts decide what is stored where, so there is no rule per type to
    get wrong. Copies of other homes' documents never reach the app's tables.
  - Columns come from the model's fields; overrides are on the server's side, as
    browsers share the model classes.
  - The app passes a small SQL interface and runs the table definitions in its own
    migrations, so there is no new dependency.
  - A synchronous database takes part in deciding a set and can refuse it. An
    asynchronous one stores after the ack, and a crash loses what is still queued.
- The parent is mesh-managed, not an app field; models list allowed parent types
  as plain data, and a document that names no parent goes under the writing
  peer's home (**decided**, user, 2026-12-30).
- Removing a document removes its whole subtree on every peer, and undo restores
  it from the home (**decided**, user, 2026-12-30; supersedes "subtree deletes
  stay with the app", 2026-12-24).
- The home of a document's tree decides it; there is no per-collection
  `authority` override (**decided**, user, 2026-12-23).
- Grants are explicit (root, types, rights) whitelists, per document, with no
  field-level grants and no re-sharing; delegation chains narrow a server's
  grant per tab (**decided**, user, 2026-12-23).
- Peers upgrade together: a link is used only when the protocol and a hash of
  the declarations match (**decided**, user, 2026-12-23; the hash 2026-12-31).
- Channels are layers in the order the model lists them. Each document has a base
  channel, and saving promotes it; `read` and `update` rights can name channels;
  what ends with its writer goes when that link drops (**decided**, user,
  2026-12-31).
- Signatures end at the home: state has no forwarders, so documents aren't signed.
  Relays or offline sources would need documents signed by their home first
  (**decided**, 0.4 M8; [details](modules/mesh.md#who-speaks-for-a-home)).
- The encoder of binary frames lives in the core, not in the transports; servers
  decode a frame once and pass on its bytes (**decided**, 0.4 M8;
  [details](modules/mesh.md#wire-shapes)).
- Lazy loading is a per-type property at node/subtree granularity
  (**decided**, user, 2026-12-24; [plans/lazy-types.md](plans/lazy-types.md)).
- The package carries its own core sync model (`sync.ts`, `containment.ts`,
  `fracIndex.ts`); vspark's legacy envelope bus was left behind.
- Workspace packages resolve each other's sources via a `source` export
  condition; published consumers use `dist/`. Published publicly to npmjs;
  vspark develops against it through a local link override (**decided**, user,
  2026-12-24; npmjs instead of GitHub Packages decided 2026-12-25, so installs
  need no token).
- Decision log: [plans/decision-log.md](plans/decision-log.md). The full
  design, with which parts are decided and which are descriptive:
  [modules/mesh.md](modules/mesh.md).
