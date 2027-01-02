# Mesh — Replicated Store (`@fennsorenn/mesh`, `-react`, `-transports`)

**Status:** implemented. Since 4f4fa8b this repo carries vspark's redesigned mesh
(vspark `feature/mesh-home-fixes` 18dffb28): homes and trees, (root, types,
rights) grants with delegation chains, the home of a document's tree decides it,
caches follow their subscriptions, share and mount documents, runtime patches in
the writer's tree, the version check, and vspark's blob transfer. Tests:
`packages/mesh/test/` (core), `packages/mesh-transports/test/` (WS pair, WebRTC
with a fake `RTCPeerConnection`, binary pacing).

**0.4, phase M1 (on `dev`, unreleased):** the mesh manages the tree. See [Placement](#placement) and [Moving and removing
subtrees](#moving-and-removing-subtrees) and [How peers agree
again](#how-peers-agree-again-after-refused-and-racing-writes).

**0.4, phase M8 (on `dev`):** signed writes
checked at the home, hidden parents, blob lifetime, and values as binary frames. See
[Signed writes](#signed-writes), [Parents the subscriber isn't
shown](#parents-the-subscriber-isnt-shown), [Blobs](#blobs) and [Wire
shapes](#wire-shapes).

**0.4, phase M3 (on `dev`):** a channel is
a layer of a document. See [Channels and layers](#channels-and-layers).

**0.4, phase M9 (on `dev`):** storage adapters, in
a package of their own, and what the core tells and asks them. See [Storage
adapters](#storage-adapters).

**0.4, phase M11 (on `dev`):** linked peers
compare what they hold and repair what differs. See [Repair by
comparison](#repair-by-comparison).

**0.4, phase M10 (on `dev`):** `peer.ts` is split
into parts, and the exports come in three tiers. See [Inside a
peer](#inside-a-peer-the-parts) and [What the package
exports](#what-the-package-exports). All five packages are at 0.4.0, not published
yet; for the apps there is `CHANGELOG.md` at the root of the repo.

A **schema-agnostic in-memory replicated store** with a symmetric read/write API
on every peer (browser tab or server), HLC last-write-wins convergence per path,
whitelist grants checked per document at one egress point, and an ack lifecycle
driven by the peer that decides each document. No durability in the package:
durable peers hydrate from their own storage (`put` / `putTombstone`) and persist
through `onCommitted` taps, by hand or with [mesh-storage](mesh-storage.md).

Related modules: [mesh-svelte](mesh-svelte.md) (Svelte 5 bindings),
[mesh-storage](mesh-storage.md) (storage adapters).

This document is the generic part of vspark's `dev-notes/modules/mesh.md`. Where
a section says "phase N", it means a phase of vspark's
`dev-notes/plans/mesh-home-tree.md`, which records the redesign and its open
questions; vspark's wiring is summarized under [vspark
integration](#vspark-integration). Examples name vspark types (scenes, nodes,
projects) because vspark is where each rule came from.

## Core principles

**Decided by the user, 2026-08-13** (while building vspark). These are
prescriptive: they constrain what may be built, and reversing one needs the
user's agreement. Everything else in this document describes how the code
behaves today and may be changed by whoever has a reason to.

### 1. Sync the inputs, derive the outputs

Stream only what cannot be computed — external sensor data (in vspark: mocap
pose, blendshapes, IK targets). Anything derivable from documents is derived
locally, on every peer, from the same inputs.

Worked example: animation clip playback does **not** stream evaluated
transforms. The clip document and the playback state (`state`, `startEpoch`,
`speed`) sync; every peer derives the playhead from `startEpoch` against the
wall clock (see [Clock fields](#clock-fields)) and evaluates the clip itself. A
"peer that can't evaluate" is a peer that is missing an input — widen its
grant, never reintroduce the stream.

### 2. A document has exactly one truth

Never deliberately different between clients. A document's content is the same
everywhere, whoever is asking. It may be in flight, or divided across
documents — it is never per-client.

If a client needs a diverging view, it takes a **local copy**, or writes a
**local patch document merged at render time**. It does not rewrite the shared
document's fields for itself.

In the package this is held by [shares and mounts](#shares-and-mounts): a
mounted subtree is a cache placed under a `share` document and kept untouched
(the author's ids, the author's parent links); the per-peer relationship ("this
subtree is mounted here") is a document beside it. A durable peer's `persists`
predicate reads "this peer is the document's home, or the document is in a
persisted cache" (`peer.decider.isSelf`). `isSelf` also answers true for a
document whose home this peer can't find at all (*inferred*: a set that
applies a child before its parent still persists the child).

### 3. Mounting is rendering, not merging

A shared tree stays whole and unmodified — the owner's ids, the owner's parent
links. It is **not** spliced into the receiver's tree. The receiver's tree holds
a mount, and the renderer walks into the foreign tree at that point. Two trees,
joined at display time.

The mesh transports trees; it does not merge them.

> **Decided by the user, 2026-12-23** (vspark `mesh-home-tree.md`, constraints
> and design point 2; reverses vspark's 2026-08-15 decision that co-edited
> collab scenes take no container): a mounted tree is a local document (home:
> the mounting peer) that mounts a subtree of another home; read-only placed
> objects work the same way. Deleting the mount ends it; undo recreates it.
> Co-editing stays: the mount is a pointer, and the cached subtree under it is
> still edited in place and decided by its author. See [Shares and
> mounts](#shares-and-mounts).

### 4. A mount is not a reconnect

The concern: a receiver's old delete records must not out-stamp the author's
live tree. Mounting a tree whose ids you once deleted would otherwise let your
tombstones win and the mount lands empty. A mount must still be an **explicit
act** rather than inferred from "we hold no state for this": a dropped socket
and a fresh mount look alike at the transport level.

**The mechanism changed in phase 4** (user, 2026-12-23). The mount stamp that
answered this (`MeshPeer.mount` / `unmount`, a stamp kept beside the document
and compared as `max(write stamp, mount stamp)`) is removed, because caches no
longer keep lasting delete records. The plan asked for a test of whether
stamps were still needed, and for their removal only if it showed they were
not; `packages/mesh/test/cacheRule.test.ts` showed they were not.

What carries this principle now is the cache rule (see [Caches follow their
subscriptions](#caches-follow-their-subscriptions)): a mounting peer's copy of
the author's tree is a cache; its delete records for it are never lasting; and
a snapshot from the author is complete for the tree, so it clears the
receiver's tombstones there and replaces what the receiver holds. The mount is
still an explicit act: it is the subscription (opened by a mount document), not
something inferred from a reconnect. A reconnect renews the same subscription
and is reconciled the same way.

### 5. An external API writes THROUGH the mesh

A server's public API for outside callers (in vspark: REST, for stream tooling,
automation, integrations) stays, but a write endpoint is a thin adapter:
validate, then write the collection, exactly as a client would. It does not
touch storage directly and does not broadcast on its own — persistence and
fan-out both fall out of the mesh write.

The one thing an external caller does not get is undo, and that is correct
rather than a gap: such a write is authored by the SERVER, so it lands on no
client's undo stack. Undo belongs to the peer that made the edit, and an HTTP
client is not one.

What does get deleted is bespoke machinery beside the mesh — in-memory state
that duplicates a collection, messages that re-send what the mesh already fanned
out, and snapshot-on-connect handlers that reimplement retention.

### 6. Seed at create

"Set this only if nobody has set it" is a read-then-write, and last-write-wins
cannot protect the gap between the read and the write — two peers can both
observe "absent" and both write. So defaults are written **when the document is
created**, where there is no gap.

If a field must be backfilled onto documents created before it existed, that is
an ordinary update, and it gets a **single owning writer** so there is no race.

### 7. The mesh is the only client↔server channel

**Decided by the user, 2026-10-04.**

The mesh carries all communication between an app's clients and servers. Its
point is to abstract away shared-state handling entirely, so every other data
stream (an app WS kind, a frontend REST call) is a failure to use it properly.
**A reason not to use the mesh is evidence of a missing mesh feature.** Build
the feature, don't route around it.

- Only traffic with **outside services** stays off the mesh. What they produce
  becomes mesh documents.
- **Files are a mesh matter.** A document that needs a file needs it on local
  and remote peers alike, so bytes travel through the mesh too (see
  [Blobs](#blobs)).
- **New channel types are allowed** when genuinely needed, but the lossy
  `preview` channel already exists for high-frequency data. If it is too heavy,
  optimize it; don't bypass it.
- Principle 5 still holds: an external API stays for outside callers and writes
  through the mesh. Only the app's own clients stop using it.

### 8. Every subscription takes the most direct path

**Decided by the user** (an instruction from the start, first recorded in
vspark's `plans/permissioned-sync-mesh.md` §1; restated 2026-10-04 after the
implementation was found to have dropped it).

A subscription is served over a direct WebRTC link between the two
participants when one can be established: browser↔browser, browser↔remote
server, server↔server. One or two server hops are a **fallback only**, used
while the direct path is unavailable.

- Relays are limited to the two endpoints' own servers. Each client already
  trusts its own server as its grant source of truth, so relayed traffic is not
  end-to-end encrypted. A third server is never a relay.
- A co-located server counts as direct (tabs on one machine meet through it).
- Persisting servers subscribe to what they persist like any other participant;
  guarded writes keep one deciding peer per document.
- When several subscribers sit behind one next hop, the op is sent once.

What the code does today: tabs of **different** servers link directly (see
[Direct links (tabs)](#direct-links-tabs)); tabs of the same server meet
through it, unless the server turns on sibling links (`directSiblings`, see
[Sibling links](#sibling-links-tabs-of-one-server)), which carry no
documents.

### 9. Authenticated participants, whitelist grants

**Decided by the user, 2026-10-04.**

- Every participant authenticates; an unauthenticated connection is refused at
  the handshake.
- Grants are a whitelist with no deny rules, granular to grantee (down to one
  tab) × root node × list of types × right. They are per document: field-level
  grants were cut (**Decided**, user, home-tree plan phase 2); every outgoing
  message passes the recipient's grants at one egress point, which lets a
  document through whole or not at all.
- Nothing is reachable without a grant, and nothing stands in for one: there
  are no collection-declared rights or exempt recipients. **Decided by the
  user, 2026-10-04:** the mesh is project-agnostic, so even a server's own tabs
  get their rights as (very permissive) grants, not as a blank check.
- Grants for a direct link are delivered by the brokering server at link setup.
- Blob grants are derived from the documents that reference the blob
  (at egress, and at a document's home from what it holds, see
  [Blobs](#blobs)).
- Secrets are a grant pattern (own rtype, write-only, never granted to remote
  peers, encrypted at rest), not a separate channel.

## Architecture overview

### Packages

**`@fennsorenn/mesh`** — core replicated store (no framework, no IO, no DB):
- `MeshPeer` (`peer.ts`) — what an app sees of a peer, and nothing else. The work
  is done in `src/peer/`: a `Core` and its parts, see [Inside a
  peer](#inside-a-peer-the-parts).
- `Collection<T>` (`collection.ts`) — typed id-keyed store with parent-child
  hierarchy (containment index), channel-tagged writes, read + write API,
  observe taps for durability; `ModelDecl`, `ValidateContext`, `StoreView`.
- `Replica` (`replica.ts`) — per-path HLC LWW storage, tombstones, each
  document's base channel and layers with a composed-read cache.
- `defineChannel`, `BUILTIN_CHANNELS` (`channels.ts`) — the channels and their
  settings; `LayerOrder`, the layers of one type. See [Channels and
  layers](#channels-and-layers).
- `GrantStore`, subscription overlap and delegation chains (`grants.ts`) — see
  [Grants](#grants).
- Built-in document types: `home` (`home.ts`), `share` (`share.ts`) and
  `grant` (`grant.ts`).
- Blob service (`blobs.ts`) — see [Blobs](#blobs).
- `Shapes` (`shapes.ts`) — values as binary frames; see [Wire shapes](#wire-shapes).
- Core sync model (`sync.ts`): `HLC` / `compareHLC`, participant ids
  (`makeClientParticipantId`, `isClientParticipant`, `participantServer`),
  dotted-path addressing (`makeKey` / `parseKey`), `Grant` / `GrantInput` /
  `GrantOffer` / `Subscription` and their matchers (`grantAllows`,
  `granteeCandidates`, `grantNarrows`, `subscriptionMatches`, `shareIdFor`),
  clock-offset helpers, `randomUUID`. `ContainmentIndex` (`containment.ts`).
  Only some of these are [exported](#what-the-package-exports).
  Fractional order keys (`fracIndex.ts`) are internal: the mesh writes them
  (see [Placement](#placement)). In vspark these lived in `@vspark/shared/sync`; the package carries them itself,
  without vspark's legacy envelope bus.
- Transport SPI (`transport.ts`), wire protocol (`wire.ts`, `MESH_PROTOCOL`),
  loopback transport for tests (`loopback.ts`; it delivers copies, through
  `encode` or as binary frames, like a real link), path helpers (`paths.ts`),
  HLC clock (`clock.ts`).

**`@fennsorenn/mesh-react`** — React hooks (`useSyncExternalStore`), all in
`packages/mesh-react/src/index.ts`:
- `MeshProvider` (`<MeshProvider peer>`), `useMesh()`, `useCollection(Class)` —
  provide the app's peer once, reach any collection by its class (or name).
- `useMeshDoc(collection, id)` — one document, with its layers.
- `useMeshSubtree(collection, rootId)`, `useMeshChildren(collection, parentId)`,
  `useMeshAll(collection)`.
- `useMeshValue(collection, id, path)` — `[value, setValue]`.
- `useMeshLayers(collection, id, path?)`, `useMeshSaved(collection, id, path?)`,
  `useMeshIsLive(collection, id, path?)` — the reads `layers`, `saved` and
  `isLive` (see [Reads](#reads-synchronous-local-replica)).
- `useMeshSelector(collection, selector, compute, opts?)` — the core helper the
  others are built on; serves a referentially stable derived value.
  `opts.skip(change)` ignores changes the value does not depend on.
  `opts.deps` lists the values `compute` captures besides the collection (an
  id, a kind; strings / numbers / booleans / null); they are part of the cache
  key, so a selector closing over an argument recomputes when the argument
  changes. Before `opts.deps` the key was `rtype|selector` only, so a hook
  under `'**'` kept serving the previously selected argument's value (vspark
  audit bug #3). A hook whose `compute` captures an argument passes it in
  `deps`.
  `useMeshSelector` computes once more when React subscribes, because a change between the
  render and the subscription reaches no observer; the cached value is replaced
  only if it differs (`sameItems` for lists). `useMeshStatus` does the same,
  comparing as JSON. Tests: `packages/mesh-react/test/hooks.test.tsx` (vitest,
  jsdom).
- `useMeshField(collection, id, path, fallback, opts)` — bind one control to
  one field: draft while editing, throttled `preview` writes (default 33ms,
  `previewIntervalMs`), one commit on release; `livePreview: false` keeps the
  draft local until commit. An edit that ends unchanged, or whose control
  unmounts, cancels its preview.
- `useMeshStatus(peer)`, `useCanWrite(peer, collection)`,
  `useMeshCanWrite(collection)` — connection/ack status and reachability of
  the deciding peer.

**`@fennsorenn/mesh-storage`** — storage adapters, subpaths `/json` and `/typed`. See
[mesh-storage.md](mesh-storage.md).

**`@fennsorenn/mesh-transports`** — transport implementations, one subpath
export each (no root export, so `ws` stays out of browser bundles):
- `WsServerTransport` (`./wsServer`) — server side of the client socket:
  authenticated hello handshake, participant id `${serverPeerId}#${tabUuid}`;
  see [Client authentication](#client-authentication-ws-transport).
- `WsBackendTransport` (`./wsClient`) — browser side, auto-reconnect, offline
  write gating; sends the token in each hello and calls `onUnauthorized` on
  close code 4401; server info frames go to `onInfo`.
- `WebRtcTransport` (`./webrtc`) — tab↔tab direct links, dialing from the core
  roster; see [Direct links (tabs)](#direct-links-tabs).
- `browserTransports(opts)` (`./browser`) — a tab's transports in one call;
  see [Direct links (tabs)](#direct-links-tabs).
- `BinaryPacer` (`./pacing`) — paces binary frames on a data channel's
  `bufferedAmount`; see [Blobs](#blobs).
- Server↔server transports are app-provided (vspark wraps its own WebRTC
  mesh, `ServerMesh`).

### Inside a peer: the parts

**Decided** (decision 97 of the 0.4 plan; built in M10, no change of behaviour):
`peer.ts` is only the front. `MeshPeer` has the public members and hands each call on to
a `Core` (`src/peer/core.ts`). The core holds what all share (collections, index, links,
configuration) and one instance of each part. A part is a class in a file of its own in
`src/peer/`. It keeps its own state and reaches the others through `this.core.<part>`.

| File | `core.` | What it does |
|---|---|---|
| `links.ts` | `linking` | links: the version check, rosters, signals, what arrives, sibling links |
| `clocks.ts` | `timing` | how far the clocks of linked peers are off |
| `keys.ts` | `keyBook` | keys of other peers, signing and checking what they write |
| `access.ts` | `access` | who may see and say what, by the grants this peer knows (`speaksFor`, `maySay`, `grantsFor`) |
| `grants.ts` | `granting` | grants on their way: issued, delivered, passed on to tabs, lost |
| `homes.ts` | `homes` | whose a document is, also after it is gone; who decides (`peer.decider`) |
| `places.ts` | `places` | the tree of what is held, refusing a place, giving way to the home (`peer.tree`) |
| `order.ts` | `ordering` | the order among siblings (`settlePlace`, `rebalance`) |
| `moves.ts` | `moves` | moves, and who gains or loses the subtree |
| `removals.ts` | `removals` | removing subtrees, taking that back, restoring |
| `writes.ts` | `writes` | writes made here (`localWrite`), and the check of the composed document |
| `sets.ts` | `sets` | batches, sets, their taps, outcomes |
| `incoming.ts` | `incoming` | writes that arrive: deciding them, or taking and passing on. The largest, about 1500 lines |
| `acks.ts` | `acks` | writes waiting for the answer of their home, and taking them back |
| `undo.ts` | `history` | undo and redo |
| `layers.ts` | `layering` | values that aren't saved |
| `endings.ts` | `endings` | what ends with its writer or times out, and what a writer sends again |
| `routing.ts` | `routing` | who gets a write, and what of it may leave (`transmit`, `egress`) |
| `subscribing.ts` | `subs` | this peer's subscriptions: sources, and the snapshots that come |
| `serving.ts` | `serving` | the subscriptions of others, and their snapshots |
| `caches.ts` | `caches` | forgetting what nobody vouches for any more |
| `unitLegs.ts` | `unitLegs` | subscriptions to units, and what lies above what is shown |
| `comparing.ts` | `comparing` | what comparing (`repair.ts`) needs to know of the peer |
| `shares.ts` | `sharing` | share documents and mounts |
| `mail.ts` | `mailing` | mailboxes on the links; what documents refer to as blobs (`noteChanged`) |
| `loading.ts` | `loading` | lazy loading as the peer uses it |

Beside the parts:

- `host.ts`: `CollectionHost`, the `PeerCore` that collections see of their peer.
- `types.ts`: what parts hand each other, and the public types (`MeshPeerConfig`,
  `MeshStatus`, `DeciderApi`, `GrantsApi`).
- `util.ts`: small helpers without state. `value.ts`: `MeshValue`.

**Finding something:** most sections below name the file. Otherwise search for the name in
`src/peer/`: a call says which part has it (`this.core.acks.takeState`).

**Extending:**

- New state goes into the part whose job it is. Make it `private` unless another part
  uses it.
- A new part is a class with `constructor(private readonly core: Core)`, a `readonly`
  field in `core.ts` and a line in its constructor. The parts are made first there, so a
  part must not use the rest of the core in its constructor or field initializers.
- A new public member goes into `MeshPeer`, as a call to the part, and into the list in
  `test/surface.test.ts`.
- What a collection needs of the peer goes into `PeerCore` (`collection.ts`) and
  `host.ts`.
- Tests that look inside go through the core: `peer['core'].acks.pendingAcks`.

### What the package exports

**Decided** (decision 30 of the 0.4 plan; the names by the supervising session,
2027-01-01). There are three tiers. `test/surface.test.ts` has the list of the values of
both entries and of the public members of a `MeshPeer`: a name added on purpose goes in
there.

| Tier | For | What |
|---|---|---|
| `@fennsorenn/mesh` (`src/index.ts`) | apps | peer, collections, models, channels, built-in types, participants, grants, signature schemes, blobs (`BlobRef`, sources), paths (`path`, `getPath`, `setPath`, `REMOVE`), `parentOf` and `withParent` |
| `@fennsorenn/mesh/integration` (`src/integration.ts`) | transports, stores, storage adapters, tests | the transport interface, wire types, `encode`, `MESH_PROTOCOL`, blob stores (`MemoryBlobStore`, `LruStore`, `BlobObjectStore`, `BlobStore`), `MeshLoader`, `MailStore`, `HlcClock`, `compareHLC`, `createLoopbackPair` |
| hidden | the package | everything else |

- No name is in both entries.
- **Hidden on purpose**: `evaluateAccess`, `granteeCandidates`, `subscriptionMatches`,
  `ContainmentIndex`, `parseKey`, `makeOffsetTracker`, `deepEqual`, `flattenToLeaves`, and
  the like. They come from before the mesh had grants and clocks of its own.
- **Members marked `@internal`** are left out of the published types (`stripInternal` in
  `tsconfig.build.json`). They are still there at run time.
- **`Collection.replica`** is public, to read only, for framework and storage adapters.
- **`peer.mountsOf`** stays public, for storage adapters.
- **Who decides** is asked at `peer.decider`, see [Authority](#authority).

### Core invariants

**A channel is a layer of a document.** A document is based on one channel, and
can have a patch on each other channel its type lists. Reads show the topmost
value, field by field (see [Channels and layers](#channels-and-layers)). A type
has at most one persisted channel, and it is the lowest.

**A reader always gets the document itself.** Neither a subscription's
`channels` nor a read right limited to some channels leaves out a document,
whatever channel it is based on. They only select layers.

**Only writes to saved documents are decided.** A write on a persisted channel
is guarded: acked by the home, persisted, undoable. On the other channels the
last write counts and nobody answers (`unguarded`).

**One deciding peer per document**, gated while reachable, with three-outcome
acks (who it is: [Authority](#authority)):
- `acked` — applied + persisted by the deciding peer.
- `corrected` — it applied a normalized/clamped value; the corrected value
  supersedes everywhere.
- `rejected` — it refused; the current value is included in the nack so no
  refetch round-trip is needed.

**Revert on ack timeout, by stamp.** Deciding peer unreachable mid-flight: the
write is taken back like a refused one. Exactly what still carries its HLC
stamp goes; what was written since stands (see [How peers agree
again](#how-peers-agree-again-after-refused-and-racing-writes)). A tab reverts
only itself; a server also restates the document to its subscribers.
Reconciliation from the deciding peer is the real repair. A timed-out write is kept for 10 ack timeouts: a late ack
re-applies it under its original stamp, and a late correction or rejection
converges on the decider's document (vspark 18dffb28). Brief divergence among
other peers during an outage is accepted.

### Authority

Who decides a committed write to a document (acks, corrects or refuses it) is
the **home of the document's tree** (`deciderFor` in `peer/homes.ts`; **Decided**, user,
phase 3). This replaced `authorityFor`'s four steps: the collection's
`authority` override, then a tab's own server, then whoever granted this peer
the write, then this peer. The `authority` field of `CollectionConfig` is gone
with them. Nothing is configured per peer: the answer follows from where the
document sits.

**`peer.decider`** (`DeciderApi`; **decided**, supervising session, 2027-01-01) is how an
app asks. It replaces `isOwnHome`, `homeOf`, `deciderFor` and `reachable` of the peer:

```ts
peer.decider.of(type, id)        // the address of the home, undefined if not known here
peer.decider.isSelf(type, id)    // is it in this peer's home? Also true if no home is known
peer.decider.reachable(type, id) // could a write get to who decides it right now?
```

- **Finding the home** (`homeOf` in `peer/homes.ts`). The peer walks the
  containment index up from the document. The walk ends at a `home` document,
  or at a parent this peer doesn't hold but whose rtype is `home` (a place
  names its parent's type). An example: a tab's documents placed under its
  server's home, which the tab doesn't hold. The walk finds no home at
  a root that isn't a home, at a parent the peer doesn't hold that isn't a
  home, at a document the index lacks, or on a cycle. It does not take the hop
  from a participant to its server that grant coverage takes (`outerParent`,
  see [Grants](#grants)).
- **A tab's home** (short-lived, `<server>#<tab>`) is decided by the tab
  itself, like any other home (since phase 4). Its server holds a cache of it
  while the tab is linked (see [Presence documents](#presence-documents)).
- **A subtree cached from another home**, such as a mounted shared scene. The
  receiving peer places the shared root under its share document in its own
  index (see [Shares and mounts](#shares-and-mounts)), so the walk stops at the
  share document and the home is the share's `home` field (**Decided**, user,
  design point 2). A tab holds its server's share documents and walks the same
  way. When two homes share the same root, the share held first places it and
  so names who decides; the other is listed and never placed, and a warning is
  logged once (*inferred*, phase 5). Whether this peer may make the write at
  all is still the grant check (`grantorOfWrite`): a write to a read-only cache
  is `denied`.
- **No home found** (an ancestor this peer doesn't hold), and
  `canWrite()` without an id: a participant's server, else this peer.

In the two-server case (A authors scene S in its project P, B mounts S, T is
B's tab, TA is A's tab; tests in `packages/mesh/test/homeDecides.test.ts`):

| peer | walk from a node of S | decider |
|---|---|---|
| A | node → S → P → home A (held) | A itself |
| TA | node → S → P → `home A` (not held, parent rtype `home`) | A |
| B, T | node → S → share `share:A:S` (held; S placed under it locally) | A, the share's `home` |
| B / T, a node of B's own | … → project → home B | B |
| B / T, a document under `home B#t` | → home `B#t` (a tab's home) | the tab `B#t` (on T: itself) |

**Routing is separate from deciding.** The decider is often not a link: a tab
never links to another server. A write travels hop by hop toward its decider
(`hopToward` → `nextHop`: the decider if linked, else its server, else this
peer's upstream), and each hop shows it meanwhile. A server on the way passes
it on (`passOn`) and handles the answer as the writer does (`passAck`): it takes
back what was refused or never answered, tells its other subscribers, and
passes the answer on. The same goes for a server's own write to another home.
See [How peers agree
again](#how-peers-agree-again-after-refused-and-racing-writes). A refused write
without an ack is restated by the home under a fresh stamp to every subscriber
(`issueCanonical`).

While no hop reaches the decider:

- A local guarded write is rejected where it is made (`authority-offline`).
  `Collection.canWrite(id?)` reports this ahead of time, as does
  `peer.decider.reachable`, so
  a shared space is read-only on the other side.
- A server whose tab made the write refuses it as soon as it arrives
  (`authority-offline`), with nothing applied. *Inferred; open question Q3 of
  phase 3.*
- Any other peer that receives the write applies it without acking it. It got
  the write as a subscriber, so it never nacks a write the home may still
  accept.

Tests: `packages/mesh/test/homeDecides.test.ts` (share-based deciders, the
two-issuer rule), `sharedSpace.test.ts`, `shares.test.ts`.

## Homes and the tree

Phase 1 (design points 1, 4, 5). **Decided** (user, 2026-12-23): every peer has
a home document matching its peer address, and every document is a child of its
home or a descendant of it — directly, or through a document its content
belongs to (in vspark: a project).

**The built-in `home` type** (`packages/mesh/src/home.ts`: `HOME_RTYPE`,
`HomeDoc`, both exported; `HOME_MODEL`, internal):

- **Id** = the peer's address (`MeshPeer.id`); that is the "peer id" standard
  field, so there is no separate `peerId` field (*inferred*).
- **`kind`**: `'server'` for a peer with no upstream, `'client'` for a
  participant of a server (id `<server>#<tab>`). Vocabulary chosen to match
  `makeClientParticipantId` (*inferred*).
- **`displayName`**: from `MeshPeerConfig.identity.displayName` when given.
- **Channel** `mesh` (`MESH_CHANNEL`), used by homes only: like `runtime`, but
  without `endsWithWriter`. What a dropped link means for a home is said in
  [Presence documents](#presence-documents). Parent: none — a home is a tree
  root.
- **`validate`**: a home op is accepted only from the peer it names
  (`id === origin`) and with a known `kind`.
- The `MeshPeer` constructor opens the collection itself (`HOME_MODEL`), like
  every declared type, and puts the peer's own home, stamped
  with `clock.tick()`, before any transport starts. An app that declares
  `home` in its models gets a constructor error. Accessors: `peer.homeId`
  (= `peer.id`) and `peer.home()`.
- **Lifetime and travel.** A server's home reaches no other peer while no grant
  names the `home` type (in vspark none does). A tab's home (short-lived) travels to its server:
  the tab grants its server read on its home tree itself (`issueHomeGrant`,
  grant id `home:<tab id>`, types `home` plus every type it
  declares that holds documents), and the server caches that tree
  while the tab is linked (see [Presence documents](#presence-documents)).
  `HOME_MODEL.validate` (`id === origin`) still holds on the cache, since a
  relayed op keeps its origin. The tab's home document reaches its server and
  not the server's other tabs. Tests: `packages/mesh/test/home.test.ts`,
  `homePresence.test.ts`.
- "Home" in `src/peer/` and `wire.ts` means only this document; code about a
  participant's upstream server (`directLinks`, `announceLinks`, `nextHop`,
  `LinksMsg`) says server or upstream.

### Placement

**Decided** (user, 2026-12-30): where a document sits is mesh-managed, not an
app field. Tests: `packages/mesh/test/tree.test.ts`, `placement.test.ts`.

- **`Place`** (`containment.ts`) is `{ parent: NodeRef | null, order, v }`: the
  parent, a fractional order key among all children of that parent whatever
  their type, and a stamp of its own. It is one LWW unit: of two concurrent
  moves the later wins whole, and a field write never undoes a move. The
  replica keeps it beside the document (`Replica.placeOf`).
- **On the wire** it travels as `at` on every whole-document upsert, on moves
  and restores, in snapshot documents and in acks that carry a value. An upsert of a document
  without `at` is refused `no-place`; a snapshot
  document without it is skipped with an error.
- **Declaration.** `ModelDecl.parents` lists the types a document may sit
  under, as plain data (default `['home']`; `[]` for `home` itself).
  `ordered: false` turns sibling order off; mailboxes have none.
- **Writing.** `create(doc, { parent, at, before, after })` and
  `move(id, { parent, at, before, after })`: one position, `at: 'start'`,
  `at: 'end'` (the default), right `before` or right `after` a sibling. A
  sibling implies its parent. **Default parent (decided**, user,
  2026-12-30): the writing peer's own home, so on a tab the tab's short-lived
  home. Name a parent for anything the server should decide or keep. A create
  of an id already held replaces the document and moves it only if a place is
  given. Without one the write carries the place the writer knew, with that
  place's stamp, and the home keeps its own instead.
- **Reading.** `peer.tree`: `parentOf`, `children(id, rtype?)`, `subtree`,
  `ancestors`, `isDescendant`; ids in, `{ rtype, id }` out. The root of a
  shared subtree sits under its `share` document here. Checks read
  `ctx.parent` and `ctx.store.parentOf(rtype, id)`. With a document at hand,
  `parentOf(doc)` needs no peer, see [The parent on the
  document](#the-parent-on-the-document).
- **Storing.** `AppliedChange.place` reports the place on every change that
  leaves a committed document; a durable peer stores it and hands it back with
  `put(doc, { v, place })`. Without `place` a hydrated document goes under the
  hydrating peer's home.
- **Ids are unique across types.** The containment index is keyed by id alone;
  a document whose id another type uses is refused `id-in-use`. If the home
  sends a document whose id an unconfirmed create here uses in the same tree,
  the local one makes way at once (`yieldId` in `peer/places.ts`); should the home accept it after
  all, the ack brings it back.
- **The home places by intent (decided**, user, 2026-12-30). A create or move
  carries the position it means (`Place.where`: `'start'`, `'end'`,
  `{ before }`, `{ after }`) beside the key its writer made from the siblings it
  sees. The home keeps that key if it sorts there among all siblings, else picks
  one (`settlePlace`, `orderAt` in `peer/order.ts`). The writer still gets `acked`: it landed where
  it meant to.
  - The home's place is stamped a hair above the write (`settledStamp`: the same
    time and count, `+` after the name). Wherever the writer's key shows
    already, the home's wins by ordinary LWW (`tellPlace` sends it back as a
    move), and it loses to whatever the writer does next, so a second quick
    move isn't undone by the correction of the first. Undo entries take over the
    new place (`noteSettled`).
  - The home looks up neighbours only (first and last child, the ones next to a
    given one: `firstChild`, `lastChild`, `neighbours` in `containment.ts`),
    never the whole list. Under a parent whose children are partly in storage it
    asks the loader for the stored ones too (`MeshLoader.siblings`,
    `storedBeside`). Without that function, "last" is last of the loaded ones.
  - In an open batch of the home itself a loader that answers asynchronously can't
    be waited for: positions among siblings that aren't loaded are worked out from
    memory only.
  - *Inferred:* when the sibling named is gone from there by the time the write
    arrives, the writer's key stands; the write isn't refused.
  - Undo sends the exact key, or a position where the siblings got other keys
    since.
- **Order keys** stay short: appends and prepends count in a fixed width, so
  only repeated inserts into one gap grow a key. Equal keys (concurrent
  inserts) tie by id. The deciding home sets them right after the set
  (`rebalance`: moves off the undo stack; skipped on a loading peer while the
  parent is incomplete). Of siblings that share a key all but the first get one
  right above it, below what the next append would take: a run of appends still
  on its way stays together at the end. Only a key longer than `MAX_ORDER_KEY`
  (40) gives all siblings new ones. A key off the wire that could leave no room
  next to it (one ending in `0`) is refused (`isOrderKey`).

A place is refused with one of these reasons, as a `rejected` outcome (see [Write
outcomes are visible](#write-outcomes-are-visible)):

| Reason | When |
|---|---|
| `id-in-use` | another type's document has the id |
| `parent-not-allowed` | the type may not sit under that type |
| `parent-mismatch` | the parent's id belongs to a document of another type |
| `parent-removed` | the parent was removed |
| `parent-unknown` | the home never saw the parent (**decided**, user, 2026-12-30, for creates as for moves); one created earlier in the same batch counts as known. `incomplete` if the parent may be in storage |
| `two-positions` | more than one of `at`, `before`, `after` |
| `not-a-sibling` | `before` / `after` isn't held by the writer (one that is only in its storage counts as not held), or sits under another parent |
| `not-found` | a move of a document that isn't held (a field write to one is refused with it too) |
| `cycle` | the new parent is the document or sits below it |
| `cross-home` | a held document would leave its home's tree, also in a batch over both homes |
| `parent-ends` | a saved document would sit below one that goes with its creator (`endsWithWriter`), at any depth. Save that one first, or both in one batch |
| `parent-local` | a document that is sent would sit below one on a `local` channel |

The last two also look at what a moved document takes along.

The checks on the state of the tree (`parent-removed`, `parent-unknown`, `cycle`,
`cross-home`, and `not-found` on an incoming move) are final only at the home:
a peer that passes a write on checks ids and types, not the state of the tree.

`cross-home` also covers a place directly under another server's home, by a move
or by creating a held id again: `homeKey` answers a home's own id for a `home`,
held here or not. Test: `crossHome.test.ts`.

### The parent on the document

Since 0.5 (unreleased). Code: `parentSlot.ts`; tests `packages/mesh/test/parentSlot.test.ts`.

- **Every document handed out carries its parent** under the symbol key
  `Symbol.for('mesh.parent')`: reads and lists, whole-document `saved`,
  `effective` and `layers`, observers, taps, bindings, an outcome's `current` and
  `value`, and what `validate`, `StoreView.get`, `reads` and `mountOf` get.
  `parentOf(doc)` reads it: null for a home, undefined on an object that carries
  none. A spread copies it, JSON and `structuredClone` don't.
- **It is what `peer.tree.parentOf` said at that moment**, so a shared root sits
  under its `share` document. Inside checks it is what `ctx.parent` and
  `store.parentOf` say.
- **Writes ignore it**, they don't refuse it: writing back a stale copy, or a
  duplicate under another id, is normal. Only `move` and the options of `create`
  change a parent. `localWrite` and `validateDoc` strip it at any depth
  (`withoutParents`), so it never reaches a replica, a store or the wire.
- **Identity.** The replica keeps documents without it. `handOut` makes one
  object per kept document and parent, so repeated reads give the same object and
  a new parent gives a new one.
- **The sibling order is left out**: lists come in it, order keys are internal,
  and a reorder would change objects that say the same. A reorder under the same
  parent keeps the object.
- **Extending:** a new way to hand a document to the app goes through `handOut`, and
  a new way to take one in through `withoutParents`.
- **In tests**, `withParent(doc, parent)` (exported) makes a document that carries
  one. `packages/mesh/test/setup.ts`, used by mesh, mesh-storage and mesh-svelte, makes
  `toEqual` ignore the key unless the expectation names a parent. `watchParents`
  (`test/parents.ts`) checks the parents in the random tests (tree, batch, units,
  two servers).

## Shares and mounts

Phase 5 (design point 2, **Decided**, user, 2026-12-23, unless marked
*inferred*). Code: `packages/mesh/src/share.ts` and `peer/shares.ts`; tests `packages/mesh/test/shares.test.ts`,
`homeDecides.test.ts`, `cacheRule.test.ts`.

```
Server B (receiving peer)                         Server A (author, home of S)
home(B)
 ├─ project L (B's)                               home(A)
 │   └─ node M  ◄── mount (mountOf → {A, S})       └─ project P
 │                                                     └─ node S (shared root)
 │                                                          └─ … content
 └─ share  "share:A:S"   ◄── cache root (built-in, B's own)
      home: A, root: node S, grants, link
      └─ (B's index only) S  ── cached subtree, content untouched (S still names P)
```

**Share documents** (`SHARE_RTYPE = 'share'` and `ShareDoc`, exported with
`shareIdFor` and `GrantOffer`; `SHARE_MODEL`, internal):

- **What makes one.** A grant delivered from another server is an offer. A
  server keeps one share document per (issuing home, shared root): the mesh
  creates it from grant delivery, updates it as the grants change and removes
  it when they are withdrawn (`syncShares`). App code issues the grant and
  reads the share documents; it writes none. Only `yours` grants count whose
  issuer is the sender, that narrow nothing, and whose grantee is this server
  or `'*'`. Tabs don't make shares; they read their server's.
- **Fields.** `id` = `shareIdFor(home, rootId)` = `share:<home>:<rootId>`
  (deterministic, so a mount can name its share before it exists); `holder`
  (the receiving server; the share's parent is its home); `home` (the issuer:
  who decides the cached subtree); `root`; `types` and `rights` (unions of the
  grants'); `grants` (as delivered, sorted by id); `offer` (the first grant's
  `offer`); `link` (`'up'` / `'down'`, kept current as the link to `home` comes
  and goes).
- **`Grant.offer`** (`sync.ts`, *inferred*): `{ name?, kind? }`, the app's
  description of what a grant offers. The mesh copies it onto the share
  document and never interprets it.
- **Writes.** Committed channel, written by the mesh as one local set off the
  undo stack. `validate` accepts a share only from its holder. An app model
  named `share` is a constructor error, as for `home`.
- **A link drop changes only `link`.** The grants and the share stay, as they
  do for any delivered grant (see [Caches follow their
  subscriptions](#caches-follow-their-subscriptions)).

**The local graft.** The shared root still names its author-side parent
(principle 2), but on the holder it is placed under its share document in the
containment index (`placement`, used by every indexing, and again when a share
appears or goes). So:

- **Who decides** a write to the cached subtree: `homeOf` / `homeKey` stop at
  the share document and return its `home` (see [Authority](#authority)).
- **Coverage through a share** counts only for a grant whose grantee is the
  share's holder (`descFor` / `sharesBetween`): the holder's own tabs reach
  the cache under their ordinary grant on the holder's home, and nothing that
  was shared with a server is shared on (**Decided**, no re-sharing). The rule
  is written against the holder rather than "this peer" so it holds on a tab
  as well, where the tab grant names the server (*inferred* in the build). A
  tab grant lists the `share` type for this.
- **Two homes, one root.** The share held first places the root; another share
  of the same root is listed, not placed, and a warning is logged once
  (*inferred*).

**Mount documents.** A model declares `mountOf(doc) → { home, root } | null`
(`ModelDecl`). A mount is a document of the mounting server's own home; one
share may be mounted in several places. (vspark's `scene_node` reads
`components.remoteRef`: a kind `'scene'` node is a mounted collab scene, a
`remote_object` node a placed object.)

**When it was mounted** (**decided**, user, 2026-12-30): the peer whose home the
mount sits in keeps since when it mounts what it mounts, beside the document and
compared with nothing. `AppliedChange.mountedAt` tells it, for storing it (ms, the stamp
of the write that made it point there); `put(doc, { v, mountedAt })` gives it back.
Inside the peer it is `mountedAt` in `peer/shares.ts`.

`peer.mountsOf(shareId)` lists the documents of this peer's home that mount a share.

**Lazy subscription.** On a server, `noteMount` (called from
`Collection.applyOp`, `forgetLocal` and after rollbacks) counts the mounts of
its own home per share. A share subscribes only while it is held and at least
one mount points at it (`reconcileShare`, an internal interest not listed in
`status()`). The interest opens or closes after the current set commits, so a
refused set opens nothing. With no mount left the interest ends through the
usual unsubscribe → `forgetDocs` → `DropMsg` path: the share stays listed and
its cache goes.

**Deleting a mount** is an ordinary delete of the mounting server's own
document; undo recreates it, which subscribes again.

**Unsharing** removes the grant, so the share document goes and its cache is
forgotten (**Decided**, user, phase 4: no local copy is kept).

## Collection API

### Reads (synchronous, local replica)

```ts
collection.get(id)          // T | undefined, with its layers
collection.all()            // T[]
collection.children(id)     // immediate children (from containment index)
collection.subtree(rootId)  // descendants + flat array [root, ...children]

// one path, by layer ('' = the whole document; see Channels and layers)
collection.effective(id, path)          // the value get() shows there
collection.layers(id, path?)            // [{ channel, value, v }], topmost first; v.n wrote it
collection.saved(id, path?)             // the saved value, whatever lies over it;
                                        // undefined if the document isn't saved
collection.isLive(id, path?)            // has a layer above the document a value there?
collection.get(id, { upTo: channel })   // without the layers above a channel; `all`, `children`,
                                        // `subtree` take it too
collection.resolve(id, path, (layers) => …)  // where the topmost value isn't what counts
collection.baseOf(id)                   // the channel the document is based on
```

`children` and `subtree` return this collection's documents only, in sibling
order; `peer.tree` spans types (see [Placement](#placement)). Reading what
isn't here brings it in, where its type is loaded or subscribed by unit (see
[Units](#units)).

An incoming create of an unsaved document that isn't applied yet is placed in
the index where its op says while it is checked and routed, so subtree
subscriptions and grants match it (`placeUnstored` in `peer/places.ts`). A place its type may not have, or an id another type uses, is
refused. The entry goes again if the write isn't applied. Test:
`packages/mesh/test/ephemeralPlacement.test.ts`.

### Writes (apply local → fan out → ack lifecycle)

```ts
collection.create(doc: T, { parent?, at?, before?, after? }): WriteHandle // see Placement
collection.save(id): WriteHandle             // save a document that isn't (see Channels and layers)
collection.move(id, { parent?, at?, before?, after? }): WriteHandle  // with everything below it
collection.update(id, partial: Partial<T>): WriteHandle  // path merge
collection.set(id, path: string, value): WriteHandle     // single cell
collection.removeKey(id, path): WriteHandle  // the key goes; in a layer: what lies below shows again
collection.remove(id): WriteHandle           // id and everything below it, one write
collection.cancelPreview(id, path?): void    // end this peer's own previews
```

**Removing a key.** `removeKey(id, path)`, `set(id, path, REMOVE)` and
`update(id, { note: REMOVE })` are the same. `undefined` as a value, at any
depth, throws, since JSON would lose it. So does a `REMOVE` inside a value that
is written whole (`set(id, 'x', { a: REMOVE })`): write its own path. The
removed key keeps its stamp, so an older write doesn't bring it back.

**Dotted paths.** A path names one key per level. A dot inside a key is escaped,
which `path('labels', 'v1.2')` does; `update` takes keys as they are.

`WriteOpts` (last argument; `move` and `save` take only `undo` and `quiet`):
`channel` (a name or a `defineChannel` constant; default: the document's base
channel, for a new document the lowest its type lists), `undo: false` (see
[Undo / redo](#undo--redo-per-peer)) and `quiet: true` (see [Write outcomes are
visible](#write-outcomes-are-visible)). A write is never for one recipient:
shared state is the same for all. What is for someone goes to a
[mailbox](#mailboxes).

All writes are subject to:
- Reachability gating: if no link leads toward the peer that decides the write
  (see [Authority](#authority)), a guarded write is rejected synchronously
  (`authority-offline`); UIs consult `canWrite()`.
- Write-grant checks, per document: a write needs the right on the whole
  document, `update` on the channel written (see [Grants](#grants)). A move
  needs `update`, and under another
  parent also `create` there, checked by the decider.
- Ack lifecycle: the deciding peer applies, persists, and acks; timeout
  takes the write back, by stamp. Of a `batch`, each home decides its part whole
  (see [Writes that travel together](#writes-that-travel-together-tx)).
- The document has to be here: a field write on a persisted channel to one that
  isn't is refused `not-found`.

### Hydration (durable peers, boot)

```ts
collection.put(doc: T, { v: HLC, place?, paths? }): void   // apply with HLC stamp; LWW vs live replicas
collection.putTombstone(id, v: HLC, ancestors?: string[]): void  // mark deleted
```

These apply without broadcasting and never trigger acks (the persistent store
is already responsible for ordering). `place` is where the document sat, as
`AppliedChange.place` reported it (see [Placement](#placement)). `paths` restores per-field stamps
(`Replica.restorePathStamps`), which a durable peer needs when it stores a
cached document with its field stamps.

`ancestors` (nearest first) is the chain persisted from the remove's
`AppliedChange.ancestors`; it restores where the deleted entity sat, so
subtree-scoped grants can still decide who may receive the tombstone (see
[Tombstone ancestry](#tombstone-ancestry)). Storing it is the app's job.

### Observation

```ts
collection.observe(selector, callback): Unsubscribe
//   selector: id | { subtree: id } | '**' (all changes)
//   AppliedChange<T> = { op, rtype, id, path?, paths?, doc?, place?, v?, origin, channel }
//   op: 'upsert' | 'patch' | 'move' | 'remove': the document itself
//       'layer': values on another channel written, cleared or gone (`paths`)

collection.onCommitted(callback): Unsubscribe
//   the persistence tap: changes to saved documents, of any origin
```

`doc` is the document with its layers, on the taps without them. The taps never
see a layer, or a document that isn't saved; saving one is an
`upsert`.

A move reaches observers of the subtree it left and of the one it entered, once
for the document and once for each document it carried along (`notifyCarried`).
The taps get only the moved document's change: nothing else changed its place.

The taps get more than observers, for a peer that stores what they say: all stamps of
the document (`stamps`), whether it is a copy of another home's (`cached`, `share`) and
which removal it went with (`removal`). See [What the core offers a
storage](#what-the-core-offers-a-storage).

A remove may carry `dropped: true` (the peer stopped holding the document, it
was not deleted; see [Caches follow their
subscriptions](#caches-follow-their-subscriptions)), `cached: true` (a remove
of another home's document: store no lasting tombstone) or, on the taps only,
`tombstoneCleared: true`.

### Status & authority

```ts
collection.canWrite(id?): boolean  // false while no link leads toward whoever decides (see Authority)
peer.status(): MeshStatus          // peers, incompatible, pendingAcks, subscriptions (+ sources), direct
```

### Config

Document types are declared once, as classes, and handed to every peer:
`createMeshPeer({ models: [Note, Scene] })` (see [Model
classes](#model-classes)). All of them are open when the constructor returns, so
nothing that arrives finds its type missing; there is no other way to open one.
A peer knows the built-in channels and those its models
list; one name declared with different settings throws. `modelOf` compiles a
class to a `ModelDecl`
(`packages/mesh/src/collection.ts`), which holds what a peer knows about a type:
`parents`, `ordered`, `base`, `abstract`, `fields`, `validate`, `channels`, `unit`,
`clockFields`, and `mountOf` (a mount document names the subtree of another home
it mounts; see [Shares and mounts](#shares-and-mounts)).

- `peer.collection(Class)` is typed by the class; there is no type argument to
  give at the call. `peer.collection('name')` is the same collection with
  untyped documents. A type nobody declared throws.
- What arrives for a type or channel that isn't declared here is an error of the
  sender, as peers with different declarations don't talk (`refuseUnknown` in
  `peer/incoming.ts`): it is logged, the whole set is refused (`unknown-type: 'x'`,
  `unknown-channel: 'x'`), and a request is answered with the error. A snapshot
  document of such a type is skipped and logged.

`CollectionConfig` is a type alias of `ModelDecl`: its one peer-local field,
`beforeTx`, went in phase 5 (see [Hooks and swallowing](#hooks-and-swallowing)).
Who decides writes is not config: it is the home of the document's tree (see
[Authority](#authority)). What other participants may do is not collection
config at all: it is grants (see [Grants](#grants)).

Peer-wide config (`MeshPeerConfig` in `peer/types.ts`): `identity { peerId,
displayName?, keys? }` and `signatures` (see [Signed writes](#signed-writes)), `models`, `transports`, `modelsVersion` (see
[Compatibility check](#compatibility-check-version-message)), `ackTimeoutMs`,
`subscribeTimeoutMs`, `clockHandshakeTimeoutMs` (see [Clock
fields](#clock-fields)), `now` (the wall-clock source; it drives both the
peer-clock sampler and the HLC write stamps, so a test can give a peer a skewed
clock), `loader`, `unloadIdleMs` (see [Lazy loading](#lazy-loading)),
`unitIdleMs` (see [Units](#units)), `compareAfterMs` (see [Repair by
comparison](#repair-by-comparison)), `undo { depth, policy, keepRemoved }`, `blobStore`, `maxBlobBytes`, `hasher` (see
[Blobs](#blobs)), and `commitSet` (see [Sending a
set](#sending-a-set-batch-txscope)).

## Undo / redo (per peer)

Undo/redo is a **first-class primitive of the peer** (`MeshPeer`, in
`packages/mesh/src/peer/undo.ts`), so any client that mutates through the mesh gets
it for free, collaboration-safe by construction.

- **Logging.** In `localWrite` (`peer/writes.ts`), every committed (persisted-channel, non-hydrate)
  write this peer *authors* pushes a `{ rtype, id, op, before, after, from, to }`
  entry (a removal also keeps `docs`, the subtree as this peer knew it) —
  `before`/`after` read from the replica (`raw(id)`, without layers) around the
  apply. **Layers and writes to documents that aren't saved are never logged**:
  the commit is the action boundary, so gizmo-drag coalescing is a non-issue.
  Writes another peer
  decides are logged only once it confirms (acked / corrected value); a
  rejected or timed-out optimistic write leaves no entry. Depth-capped
  (default 100).
- **Opting out.** `WriteOpts.undo: false` keeps a committed write off the
  stack. It suppresses the entry only — the write applies, replicates,
  persists and acks like any other. For changes that are not document edits:
  **Decided** (in vspark): transport controls (play / pause / stop, and
  scrub-release) pass `undo: false`, because otherwise pressing Play makes the
  next Ctrl+Z un-pause rather than undo the user's last edit.

  The guard compares values, so it cannot tell a collaborator's edit from a
  non-undoable one: an `undo: false` write **blocks earlier entries that wrote
  the same field**. Other fields are unaffected. Pinned by "an opted-out write
  blocks an undo only on the field it wrote" in
  `packages/mesh/test/undo.test.ts`.
- **Replay, field by field.** `peer.undo()` issues
  the inverse as fresh committed writes, so propagation, persistence and LWW
  fall out of the standard path; a new committed write clears redo.
  - *modified*: only the fields the action changed (`fieldWrites` in
    `paths.ts`), as one checked `op: 'fields'` write, plus a move if it moved
    the document. What others wrote beside them stays. A field the action added
    is removed again: the write carries a `gone` marker, and the replica keeps
    the removed key's stamp so an older write doesn't bring it back.
  - *created*: `remove`; if it was a save, `unsave` (see [The base
    channel](#the-base-channel)). *removed*: `restore`, see [Moving and removing
    subtrees](#moving-and-removing-subtrees).
  - Positions are kept as a `Spot`: the place plus the neighbouring siblings.
    If a rebalance gave the siblings other keys, the document goes back next to
    the same ones.
- **Per-peer stacks.** Undo only ever replays *this peer's* own actions.
- **Grouping (`peer.batch`).** `batch(fn)` groups every committed write `fn`
  *issues* into one `UndoGroup`, undone and redone as a unit; a write outside a
  batch is its own group of one, and nested batches join the outer one. The
  batch's writes also travel as one set per home, and an undo or redo of
  the group goes back the same way (see [Writes that travel
  together](#writes-that-travel-together-tx)). Three properties matter and are
  easy to break:
  - **Membership is bound at ISSUE time, not at log time.** When another peer
    decides, the entry is only pushed on ack, by which point the batch has
    long since closed — so `localWrite` captures `currentGroup` (`peer/sets.ts`) alongside
    the pending ack (`undoGroup`). The consequence for callers: **issue every
    write inside the batch and await the acks afterwards.** Awaiting one
    write's ack before issuing the next puts them in different actions, which
    mesh warns about (see [Sending a set](#sending-a-set-batch-txscope)).
  - **A group reaches the stack on its first CONFIRMED write** (`pushUndo`),
    so a batch whose writes are all rejected leaves no action behind, and
    later confirmations append to the group already placed. What one home
    refuses is not in the group; undo undoes the rest. Entries are replayed in
    reverse issue order (a batch that moves children out and then removes the
    parent needs the parent back first).
  - **A part confirmed after the group was undone is a step of its own**
    (`UndoGroup.rest`): what was undone can still be redone, and the late part
    can be undone.
- **Recorded steps (`peer.recordUndoStep({undo, redo})`, type `UndoStep`).**
  For an action that is not a document write — e.g. a server-side file copy
  asked for by a message — the caller records its own step. It joins the open
  batch's undo group (or forms its own group outside a batch). Undo runs
  recorded steps after the group's document inverses, in reverse order; redo
  runs them in forward order. The guarded policy never checks them.
  **Decided** (user, 2026-12-17): a custom undo step in mesh rather than
  tab-authored asset docs. Tests: "recorded steps" in `undo.test.ts`.
- **Concurrency policy** (`MeshPeerConfig.undo.policy`; comparing per field is
  **decided**, user, 2026-12-30): `guarded` (default)
  skips an action when a field it wrote no longer holds the value the action
  left, when somebody else moved a document it moved, or, for a create, when
  others put persisted documents below it (undoing would take them along).
  `naive` always applies.
- **What isn't here any more** (its [unit](#units) was let go, or unloaded) is
  brought in first (`runSteps`): `undo()` returns true, and steps asked for
  meanwhile wait their turn. If that fails, takes longer than
  `subscribeTimeoutMs`, or the policy then says no, the step is reported as
  refused, as the first write it would have made (`reportStep`), and is gone. A
  new write meanwhile ends what could be redone.
  **Decided** (supervising session, 0.4 M6).
- **A refused undo** (or redo) is all or nothing for each home. What a home
  refuses leaves the step, and there is nothing to redo of it; the rest is undone
  and can be redone. If nothing of it was accepted here, `undo()` returns false.
  That covers what this peer can tell itself, such as undoing a removal without
  the right to create. Where only the home knows, `undo()` has returned true by
  then, and its part goes from the step when the refusal arrives
  (`replayRefused`, `forgetReplayed`). The refused writes are reported like any
  other, with `replay: 'undo'` or `'redo'` (see [Write outcomes are
  visible](#write-outcomes-are-visible)). A step the policy skips at once is not
  reported: `undo()` returns false.
- **An undo (or redo) that times out** is treated the same: its part goes from the
  step, so nothing is left to redo (`expirePending` → `replayRefused`). A late ack
  applies the write again, but doesn't bring the step back.
- **API:** `undo()`, `redo()`, `canUndo()`, `canRedo()`, `undoStatus()`,
  `clearUndoHistory()`, `onUndoChange(cb)`, `recordUndoStep(step)`. Test
  matrix in `packages/mesh/test/undo.test.ts`.

**Who authors decides who can undo.** Undo logs on the peer that *authors* the
committed write, and nowhere else. A UI write that travels over an external API
is authored by the **server** peer — it lands on the server's stack and on
nobody's tab stack, so the user cannot undo it.

**Commit granularity is a UI decision, and it is part of the undo model.**
Every committed write is one undo step, so a control that commits per keystroke
makes undo useless. `useMeshField` (mesh-react) and `meshField` (mesh-svelte)
own that split for bound controls: previews on the `preview` channel while
editing, throttled to 33ms, one commit on release; `set()` for discrete
controls that have no gesture.

## Channels and layers

**Decided** (user, 2026-12-31): the layer order, rights by channel, the base
channel, and what ends with its writer. Code: `channels.ts`, `replica.ts`,
`peer/layers.ts` and `peer/endings.ts`. Tests:
`packages/mesh/test/layers.test.ts`, one `describe` per topic.

A channel is a **layer** of a document. A document is based on the channel it
was created on. On every other channel its type lists it can have a patch:
values by path, each with its own stamp, LWW among themselves. Reads show the
topmost value, field by field, whoever wrote it when.

```ts
const clip = defineChannel('clip', { type: 'local' }); // a constant, shared by the models that list it

@model('node', { channels: ['committed', 'runtime', clip, 'preview'] }) // bottom to top
class Node { … }

nodes.create({ id: 'n', x: 1 });                 // based on 'committed'
nodes.set('n', 'x', 2, { channel: 'runtime' });  // a layer: get('n').x is 2, saved('n', 'x') is 1
nodes.removeKey('n', 'x', { channel: 'runtime' }); // 1 shows again
```

### Declaring channels

`defineChannel(name, { type, ...overrides })` starts from the settings of a
built-in channel. The built-in ones are listed by name; an unknown name throws.
A type that lists none has `['committed', 'preview']`.

| channel | transport | persisted | ends with writer | other | used for |
|---|---|---|---|---|---|
| `committed` | reliable | yes | no | | what is saved: decided by the home, undoable |
| `runtime` | reliable | no | yes | | state that lives while its writer runs, see [Runtime state](#runtime-state-the-runtime-channel) |
| `preview` | lossy | no | yes | `clearedByBase`, `timeoutMs` 60 s | high-frequency, latest wins (a drag, a pose stream) |
| `local` | never sent | no | no | `local` | values this peer works out for itself |

- **`transport`**: `'lossy'` values may get lost. Never sent lossy: the write
  that creates a document, a cleared value, and whatever is sent again.
- **`local`**: nothing on it leaves the peer, and one from another peer is not
  taken. A complete snapshot doesn't touch it.
- **`persisted`**: a document based on it is saved. At most one per type, and
  the lowest.
- **`clearedByBase`**: a newer write to the document clears the layer's values
  at, above and below the path it writes, whoever wrote them. An older value
  that arrives later is ignored.
- **`endsWithWriter`**: see [below](#what-ends-with-its-writer).
- **`timeoutMs`**: a backstop for a writer that hangs while its link is up. A
  value or document nobody renewed for this long goes. The writer renews what it
  still holds after a third of it, which also makes up for a lost last value.
- **`validated`** (default true): the model's `validate` checks its values, see
  [Validation](#validation-one-check-on-the-composed-document). Turn it off for a
  stream that can't afford it. A persisted channel can't.
- **`signed`** (default true): its writes are signed by their writer, and the
  document's home takes no others (see [Signed writes](#signed-writes)). Turn it
  off only for a stream that can't afford it: its values are then only as
  trustworthy as the servers they pass through. A persisted channel can't. Like
  every setting it is in the declaration hash, so peers have to agree on it.
- **`priority`** (default 0): a higher one lies on top, before the order in the
  list; equal ones keep that order.

Commands are not on a channel of their own any more (`control`, until 0.4 M6):
they are messages, see [Mailboxes](#mailboxes).

A model that extends another and lists `channels` names all of the other's, in
the same order, with its own wherever it likes.

`unit: 'document'` on the model makes a whole-document write to a layer one
value: the next replaces it whole. The default, `'field'`, writes a value per
field, so a commit ends only the part it lands on. Either way a layer never
changes `id`.

### The base channel

- **It decides** whether the document is persisted and how long it lives. Writes
  that name no channel go to it, and moves and removals always do. A document
  that isn't saved can be created, moved and removed like any other; none of it
  is acked or undoable.
- **A layer needs its document**: a write to a layer (or a field write on a
  channel that isn't persisted) of a document that isn't held is refused
  `not-found`.
- **Saving** (`save(id)`) makes the persisted channel the base: same id, the
  layers above stay, and the old base's channel is a layer from then on. What
  was written there after the save lies on top. `create` of the same id, or a
  field write on the persisted channel, saves the whole document too. It needs
  `create` besides `update`, is refused `parent-ends` below a document that goes
  with its creator. The home refuses a
  field write to the saved version of a document it doesn't have saved:
  `not-saved`.
- **Undoing a save** makes the document unsaved again: based on the channel it
  had before, its creator's again, and the fields the save changed put back.
  What was written to it since on other channels, and unsaved documents below
  it, stay. If that channel ends with the writer and the creator is gone (its
  link dropped since, and it isn't the one undoing), the document is removed
  instead. Every peer keeps what a saved document was (`Replica.formerOf`)
  until the creator's link drops. A document that was a preview
  (`clearedByBase`) isn't shown again: undoing its save removes it. The undo is
  an `unsave` request
  (`UnsaveRequest`) to the home, not shown before the answer. The home needs
  `delete` for it, like for undoing a create, and refuses it (`parent-ends`)
  while saved documents lie below. A durable peer gets a `dropped` removal in
  `onCommitted`: delete the row, store no tombstone. Redo saves the document as
  it is by then, with what the save had changed. **Decided** (supervising
  session, 2026-12-31).
- **A preview of a new document** (`create(doc, { channel: 'preview' })`) ends
  as the saved one (`create` or `save`) or with `cancelPreview(id)`.
- **Removing** takes the whole document, whatever its base. `remove` with a
  layer's channel throws: use `removeKey` or `cancelPreview`. Its creator may
  remove a document that isn't saved without the `delete` right.

### Previews

A commit clears the previews it lands on, everywhere. If it is refused, the
writer's own previews there end too, on every peer, and the others' come back.
Without a commit, `cancelPreview(id, path?)` ends this peer's own previews at
and below `path`; without a path also a document it created as a preview. The
field bindings do both.

### What ends with its writer

On a channel with `endsWithWriter`, a layer value goes when its writer's link
drops, and a document based on it goes when its creator's does, with everything
below it. Each value and document remembers the peer it came from (`via`). When
that link drops, this peer lets go of them, leaving no tombstone, and tells
whoever it passed them to: a `gone` message for layer values and toward the
home, a `drop` to subscribers for documents (`writersGone`, `dropGone`,
`handleGone`).

The writer, and every peer on its side of the broken link, keeps them whatever a
snapshot says (`outlives`) and sends them again once the link is back
(`sendAgain`). If a comparison shows that the other side still lacks them after
that, they go (see [Repair by comparison](#repair-by-comparison)). So a runtime
value also survives a restart of the home. A server sends its own and its tabs'
again, and signs both itself (see [Signed writes](#signed-writes)).

A saved document can't sit below one that goes with its creator (`parent-ends`,
see [Placement](#placement)). Without the flag, values and documents stay.

### How layers travel

- **Not decided.** Whoever may write the channel does (see [Grants](#grants));
  the home has no say, but takes only what is [signed](#signed-writes), unless
  the channel isn't. The writer's own peer refuses a write no grant allows
  (`denied`) or `validate` throws on, and every peer it reaches checks it again:
  what fails is dropped there. A reliable one is answered with what stands
  there.
- **Wire.** `op: 'layer'` with a list of `LayerWrite` (`{ path, value }` or `{
  path, gone }`, optionally each with its own stamp), as JSON or a [binary
  frame](#wire-shapes). A snapshot document
  carries its base (`ch`), its creator if it isn't saved (`by`) and its
  `layers`. `GoneMsg { t: 'gone', docs, layers }` names what ended, layer values
  by their stamp, so a newer one stays.
- **In a batch** layer writes travel with the set but are no part of its
  decision: a refused set keeps the layer values written in it, and gets back
  those its commits cleared.
- **A document created again** starts without its old layers: only layer values
  newer than its last removal count, in whatever order they arrive. Values that
  arrive while it is removed wait for that.

### Routing to a participant

`nextHop` (`peer/routing.ts`) is where a participant becomes a link: the first one linked of the
participant itself (a direct link), its server (`participantServer`), and this
peer's own server when it is a participant (a tab). Writes toward a home, link
signals and mail use it; mail skips links between tabs of one server (`mailHop`).

### Subscriptions and grant delivery

```ts
const sub = await mesh.subscribe({ types, root?, channels? });
sub.sources();      // the peers currently serving it
sub.unsubscribe();
```

A subscription names **what**, never **from whom**: documents of `types`, at
or below `root` if one is given (`Subscription` in `sync.ts`;
`subscriptionMatches`). Without a root it means every document of those types
the source lets the subscriber read; the source filters each document at
egress. The peer serves it from every linked peer that granted it read
overlapping it (`sourcesFor`), plus that issuer's own participants over a
direct link, who serve on their server's behalf. Another tab of its own server
is a source only over a sibling link that beats the relay, and then not for
documents (see [Sibling links](#sibling-links-tabs-of-one-server)).
`channels` selects which layers to send; the documents always
come. The set of sources follows grants and links as they change (`reconcileInterest`), and the caller
keeps one handle throughout, across reconnects. `subscribe()` resolves when the
first source has sent its snapshot. `subscribe(sub, { signal })` ends the
interest when the `AbortSignal` aborts, also while it still waits for its first
source (the handle only exists once the promise resolves): a snapshot that
arrives later is not applied, and the promise resolves with the ended handle
(`packages/mesh/test/subscribeSignal.test.ts`).

A peer learns its sources from **grant delivery**: when a link comes up, and on
every change, each peer sends the other a `grants` message (`GrantsMsg` in
`wire.ts`) with the grants that concern it, each with its `issuer` and a `kind`
(`DeliveredGrant`):
- `yours`: the grants it issued that cover the recipient (the recipient or its
  server is the grantee); to its own participants (its tabs) also the grants
  it *received* that cover them, so a tab knows that what another server
  shared with its server is readable at that server;
- `delegated`: to its own participants, the grants it issued to others, so a
  tab can check and serve those peers on its server's behalf over a direct
  link. A server created with `delegateGrants: false` leaves these out: its
  tabs then cannot serve each other, and no tab learns what the other
  participants may see (rpg_manager uses it: its tabs never serve each
  other);
- `chain`: to a server, the grants it issued its own tabs that narrow a grant
  that server issued it (see [delegation chains](#delegation-chains)); to its
  own participants, every chain grant it received, so a tab can check the
  peers that write to it directly.

Only `yours` grants count as what others let this peer do (`receivedGrants`:
sources, write grantors, rosters). A chain grant is accepted only from its
issuer or from the peer's own server, which forwards it. On a server, the
`yours` grants another server delivers also make its share documents
(`syncShares`, see [Shares and mounts](#shares-and-mounts)).

Delivered grants outlive a dropped link: a space someone shared with us stays
theirs while they are away. The next delivery replaces them.

Every type it names has to be declared: `subscribe` throws `unknown-type`
otherwise, and one that arrives naming such a type is refused with the same
reason (`sub_err`) and logged, not held. (A share leaves out types this app
doesn't have: a stored grant may name some it dropped.)

A subscription that reaches a source before the source's grant covers it is
**held**, not refused: the source answers `sub_wait` and admits it (`sub_ok`
with the snapshot) when a grant appears. When a subscriber's grants change, the
source sends a fresh complete snapshot for each subscription they affect, so a
widened grant delivers what it newly covers (vspark 18dffb28). Revoking a grant
drops what it no longer covers: the source ends the subscription leg, and the
subscriber forgets the documents no received grant covers any more (see
[Caches follow their subscriptions](#caches-follow-their-subscriptions)).

### Units

**Decided** (0.4 decision 10, and the answers of the M5 build): a peer
subscribes what it reads, by unit. Code: `units.ts` (what is asked for and
why), `peer/unitLegs.ts` (the subscriptions). Tests: `units.test.ts`,
`unitsFuzz.test.ts`, and for a binding `mesh-svelte/test/units.svelte.test.ts`.

A **unit** is a lazy document with the non-lazy ones below it, down to the next
lazy ones. With lazy projects and scenes, a project's unit is the project and
its folders, and each scene is a unit of its own. A document of a type that can
sit below a lazy one but has none above it is in the unit of the topmost
document below its home.

**Reading.** A peer without a loader for the type subscribes the unit; one with
a loader loads it (see [Lazy loading](#lazy-loading)). That is the only
difference: nothing asks whether the peer is a tab or a server.

- A `get` of a document that isn't here, `children` / `subtree` below one, and
  `observe` of an id or a subtree subscribe its unit, once however many ask.
  A `get` of one that is here asks for nothing. Only types that are lazy, or
  can sit below a lazy one, count.
- Not where a subscription by type covers everything asked for, and not for a
  document known to be removed.
- `children` / `subtree` cover that document's unit only. Lazy documents below
  it aren't listed unless a subscription names their type.
- `isLoading(id)` is true until somebody has answered, so also while there is no
  link; `load(id)` waits for the answer. A document that doesn't exist stays
  asked for, and arrives when it is made.
- What this peer creates or moves where it holds nothing counts as a read.

**How long.** Observers (so also the React and Svelte bindings) and writes
awaiting their answer hold a unit. Any read holds it for `unitIdleMs`
(default 30 s) from the last one, and the same time runs after the last
observer goes. Then it is unsubscribed and its documents go. `Units.sweep` runs
every quarter of that time, only while there is such a unit.

**By hand.** `peer.subscribe({ unit: { rtype, id }, channels? }, { signal? })`
holds one until it is unsubscribed: the same handle and listing in `status()` as
any subscription (those made by reading aren't listed). It names no types. It
throws `no-unit` for a type that is never in one, and follows its document
when that moves to another unit.

**On the wire.** The peer asks for the unit of a document (`UnitRequest`). The
source finds the unit's root, loading it if need be (`sub_wait` with `loading`),
and answers with the root (`unit`) and what that sits below (`above`): from then
on it is a subscription rooted there that stops at the next lazy documents
(`SubScope.bounded`). `above` holds ids only, and only of what the
subscriber's grants cover, including types they leave out: without it the peer
couldn't tell whose tree the unit is in. If the peer already gets that unit by
another subscription, the source says which (`same`) and sends nothing. When the
root, or something above it, moves, the source says so again (`tellAbove`).
This is about the unit's root only; for parents left out further down, see
[Parents the subscriber isn't shown](#parents-the-subscriber-isnt-shown).

**Races.** What a peer just let go or moved is news to its source, and the
other way round. Each of these was found by `unitsFuzz.test.ts`:

- What moves in from a unit just let go: the source sends a move of a document
  this peer doesn't have, so it asks for the unit again (`movedInUnheld`).
- What moves out to one just let go, or is created in it, doesn't stay
  (`isStray`).
- News of a unit this peer moved below something it doesn't hold can't be taken
  until the source has answered, as nobody can say whose the unit is: the peer
  notes that and asks again then (`missedInUnit`, `askMissed`).
- A snapshot says nothing about what is there only by a move that is still
  unanswered (`movedInto`), and clears the removal marks of every document it
  carries, wherever that was when it was removed here.
- A unit that went while the link was down is answered by "nothing for you"
  (`sub_wait`): from its home that means it is gone (`unitGone`).

The peers of that test [compare](#repair-by-comparison) what they hold (`compareAfterMs`).
Seed 80741 always runs with it: a tab lost units with its link, and only comparing finds
that.

**Ids are not confidential** (**Decided**, supervising session): a subscriber
learns the ids of what sits above a unit, within its grants, also of types it
may not read. Apps must not put secrets in ids; contents stay protected.

**Cost to know about.** A rooted subscription by type at a source that loads
brings in only the documents of those types, with the path to each, if the loader has
`loadTypes`; else the whole subtree, also when it only lists (`['scene']` below a
project). While it is open, it holds every unit at or below its root in memory that is
loaded, whatever types it names.

#### Parents the subscriber isn't shown

**Decided** (0.4 decision 68). A document can sit below a parent that the
subscriber isn't served, because its type isn't granted or not subscribed. Its
source says what that parent sits below, so such documents, and edits of them,
arrive live like any other. Tests: `hiddenParents.test.ts`, and "what is created
or edited below a parent the tab isn't shown arrives at once" in
`units.test.ts`.

**The source** sends `AboveMsg` (`above`): for each such parent (`of`) what it
sits below (`up`), nearest first up to the home, which ends it.

- It goes out before the first message that needs it (`tellParents`, in
  `transmit`), and again when something in the chain moves (`tellHidden`).
- Each link is told a chain once (`hiddenTold`, cleared when the link drops).
- It holds ids and types only, and leaves out what no grant of the subscriber
  covers ([ids are not confidential](#units)).

**The receiver** keeps it in `hiddenAbove`, which the containment index
(`outerParent`), `aboveUnheld` and `homeKey` consult.

- It takes a chain only from who [speaks for that
  home](#who-speaks-for-a-home), and never one of its own home.
- A changed chain is treated like a move of what is below it (`serveMoved`): a
  server's own subscribers gain or lose documents by it, and hear the new chain.
- Entries are never pruned (ids only).

### Link state

A tab tells its own server which participants it gets data from directly: a
`links` message (`LinksMsg` in `wire.ts`) listing the peers it holds an active
subscription leg with. The server records it per sender (`directLinks`) and,
when relaying a **lossy** op, skips recipients that reach the op's origin
directly — they already have it first-hand. Reliable ops are still relayed, as
the path that survives a direct link dropping silently; the receiver's LWW
absorbs the second copy. Tests:
`packages/mesh/test/links.test.ts`.

### Compatibility check (version message)

**Decided** (user, 2026-12-23; design point 3): peers upgrade together, and
compatibility is checked as a mesh concept. It replaced the `caps` capability
negotiation (`tx`, `evict`) and the model types kept declared only for older
peers.

How it is built (`packages/mesh/src/peer/links.ts`, `wire.ts`; tests in
`packages/mesh/test/compat.test.ts`):

- **Wire.** `VersionMsg { t: 'version', protocol: number, models: string,
  key: string }` (`key`: the sender's [public key](#signed-writes)).
  `protocol` is `MESH_PROTOCOL` (exported from `@fennsorenn/mesh/integration`, currently
  `7`: phases 1 to 5 bumped it to 6; phase 4 replaced `EvictMsg` with `DropMsg` and
  added `SubOkMsg.complete`; phase 5 added the built-in `share` type and
  `Grant.offer`; 7 is 0.4's `at`, `move`, `fields`, `restore`, `unsave`, `layer`,
  `gone` and `shape`); `models` is
  `declarationHash` (`model.ts`): sha256 over every declared type (name, base,
  abstract, parents, channels, `unit`, `ordered`, `lazy`, and each field's name,
  kind, clock flag and `@wire` precision), the settings of every channel, and `modelsVersion`. The
  order of declaration doesn't count, except that of a type's channels, nor does a
  default spelled out.
- **Link setup.** On a new link each side first sends its version message on
  the raw link. The link enters `links` — and clock sync, grant delivery,
  rosters, link state and interests start (`openLink`) — only once the other
  side's message matches both versions. A version message that arrives before
  the transport reports the link is kept (`earlyVersion`) and checked then.
- **Refusal.** A mismatch, or any other message arriving before the version
  message (an older peer that sends none), leaves the link unused
  (`refuseLink`): a `console.warn` and an entry in
  `MeshStatus.incompatible: MeshIncompatible[]` (`{ id, reason: 'protocol' |
  'models', theirs? }`). The entry goes when the link drops; a reconnect runs
  the check again. An app can watch `incompatible` for its own server and ask
  the user to reload (vspark does).
- **What the hash can't see** is code: `validate`, `mountOf`, `reads`, `load`,
  and what a value means. For a change there that an older peer would
  misread, the app sets or changes `MeshPeerConfig.modelsVersion` (optional,
  string or number), which is part of the hash. What differs between peers on
  purpose (one peer's own checks, `instances`) is not in it.
- **Equality is strict (decided**, user, 2026-12-31): a peer with one more field
  doesn't talk to one without it. It stays so in 0.4 (**decided**,
  2026-12-31, looked at again with M8). [Wire shapes](#wire-shapes) don't depend on
  it, since they describe themselves.
- Bump `MESH_PROTOCOL` (`wire.ts`) for a change in the mesh itself (a wire
  message, a built-in type such as `home`, how ops are indexed or routed), not
  for an app type.

### Direct links (tabs)

A tab links over WebRTC to tabs of **other** servers through `WebRtcTransport`
(`packages/mesh-transports/src/webrtc.ts`, export
`@fennsorenn/mesh-transports/webrtc`), passed to the tab's peer next to the WS
transport. Nothing in the app wires a link up: once it is there, the
subscriptions the tab already holds gain the other tab as a source if its
server granted ours read. All channels but `local` ones travel it, committed ones included,
since the deciding peer restates what stands after a refusal.

**Discovery (rosters).** **Decided (user, 2026-10-04):** discovery is a core
mesh feature. A server sends each server it shares with (a grant in either
direction, `sharesWith`) a `roster` message (`RosterMsg {t:'roster', peers}` in
`wire.ts`) listing its connected participants, and sends its own participants
the participants it heard about from those servers (`rosterFor`,
`sendRosters`, `handleRoster`). A tab's `wanted()` is the roster its upstream
server last sent.

**Transport SPI hook.** `TransportHandlers` carries a `directory:
PeerDirectory` (`transport.ts`): `self`, `wanted()`, `onWanted(cb)`,
`signal(to, data)`, `onSignal(cb)`. A dialing transport dials and accepts only
the peers in `wanted()`, and exchanges link-setup data through `signal`.

**Signaling.** Link setup travels as a core `signal` message
(`SignalMsg {t:'signal', to, from, data}`), not as an op on a declared model
(that would need write grants on a signaling rtype across servers — a call
made in vspark's mesh-store-surface step 4, recorded for review).
`routeSignal` forwards it by `nextHop`; a hop accepts it only from the
participant named in `from`, that participant's own server, or (on a tab) its
upstream.

**`WebRtcTransport` behaviour** (current, recorded for review):

- The smaller id dials, the larger only answers.
- **Redial backoff.** A dialer whose link fails while the peer is still wanted
  dials again after `redialMs` (default 2000), doubling the wait for each
  failure in a row, capped at `maxRedialMs` (default 60 000); the count resets
  when a link comes up. So a pair whose networks never connect stops
  re-signaling through the servers every 2 s. Ported from this repo's dev in
  4f4fa8b. vspark caps it at 10 s (**decided**, user, 2026-12-24), which is
  why the cap is an option. Test: "never waits longer than maxRedialMs" in
  `packages/mesh-transports/test/webrtc.test.ts`.
- Two data channels per link: `mesh` (reliable, ordered) and `mesh-lossy`
  (unordered, no retransmits) for `sendLossy`, so a preview frame never waits
  behind a lost one. Values sent as [binary frames](#wire-shapes) take either,
  like their JSON would. Blob bytes go on `mesh`, paced (`BinaryPacer`, see
  [Blobs](#blobs)).
- `iceServers` may be an array or a function, read per connection, so a new
  link always gets current (short-lived TURN) credentials; links already up
  keep theirs. ICE arriving before the remote description is buffered.
- ICE servers come from the tab's own server: `WsServerTransport` sends what
  its `welcome()` option returns in the welcome, and `push(info)` sends
  `{ t: 'info', ... }` frames to every authenticated tab later;
  `WsBackendTransport` hands both to `onInfo`. Where the server gets them is
  the app's business (vspark fetches STUN/TURN from its rendezvous).

**`browserTransports(opts)`** (`packages/mesh-transports/src/browser.ts`,
export `@fennsorenn/mesh-transports/browser`): a tab's transports in one call.
It returns a `WsBackendTransport` built from `opts` (the `WsBackendTransport`
options), whose `onInfo` keeps the latest `iceServers` from the server (and
still calls the caller's `onInfo`), plus a `WebRtcTransport` reading those ICE
servers when `RTCPeerConnection` exists (`opts.webrtc.RTCPeerConnection`, else
`globalThis`). `webrtc: false` gives the server socket only; an object passes
`WebRtcTransportOptions` (its own `iceServers`, `redialMs`, `maxRedialMs`
override the defaults). Whether a direct link ever forms is still the mesh's
call (rosters). Ported from this repo's dev in 4f4fa8b; vspark builds the same
pair by hand.

**Path reporting.** `MeshStatus.subscriptions` lists each subscription with the
peers serving it (its path); `MeshStatus.direct` (on a server) maps each of its
participants to whom it gets data from first-hand (from `links` messages).

- A participant (a tab) is an endpoint: it forwards nothing it receives, so a
  direct subscriber gets from it only what it authored.
- It admits a direct subscriber with the grants its server delegated to it,
  and a revoke at the server reaches it as the next delivery.
- **Asymmetry:** with a space shared one way, the author's tabs serve the
  mounting server's tabs directly, but not the other way round — the mounting
  server granted the author nothing. Previews from a mounting tab reach the
  author's tabs through the two servers. Rosters are symmetric, so both tabs
  still link; only the mounting side's tab uses the link as a source.

Tests: `packages/mesh-transports/test/webrtc.test.ts` (fake
`RTCPeerConnection`), `packages/mesh/test/roster.test.ts`.

#### Sibling links (tabs of one server)

`MeshPeerConfig.directSiblings` (server; off by default, `true` or
`{ minGainMs, idleMs }`) lets two tabs of one server link directly. Ported in
50a58b0 from this repo's pre-redesign `siblings.ts`, for volleyball, whose
server is a remote rendezvous: every relayed message pays two internet legs.

- **Offer.** The server (`SiblingPairs`) counts what it relays between two of
  its tabs: what could take a sibling link (below) and it fans out from one to
  the other (`relay`). At 8 messages
  within 5 s the pair streams; if `rtt(S,A) + rtt(S,B) >= minGainMs`
  (default 10 ms) each gets the other in its roster, with the relay leg's cost
  (`RosterMsg.cost`). A shared collection alone links nobody.
- **Use.** A tab (`DirectRoutes`) prefers the link only while its RTT beats
  `upstream RTT + cost` by 2 ms for 3 clock samples in a row; until then the
  link stays open, unused. `nextHop` (writes toward a tab's home) and `sourcesFor`
  (subscriptions) follow the preference.
- **Idle.** Tabs report the siblings they exchanged traffic with in
  `idleMs` (default 120 s) as `LinksMsg.keep`; a pair nobody keeps and the
  server no longer relays for leaves the rosters, and the transport closes
  it. Rosters and `links` are re-checked every second.
- **What travels.** **Decided** (user, 2026-12-25): what isn't a document. That
  is values on a lossy channel (a layer's, or of a document
  based on one: the frames of a stream), and blobs fetched from a sibling that
  sent the reference. Documents keep going through the server: creates, moves,
  removals, snapshots. So does mail: a mailbox's home is the one place that
  decides who gets it, and in what order. Both ends enforce it. `directOnly` in egress sends a
  sibling nothing else, no `drop`, `gone` or `ack`, and an empty `sub_ok`. On
  receipt a tab ignores the rest, and layer values and frames of a document it
  doesn't hold (`siblingOpOk`); a sibling's `sub_ok` neither applies anything
  nor resolves `subscribe()`.
- **Grants.** A sibling's op is checked as the server would check it: by what
  the sibling may write (`admitOp` skips `isSourceFor` for siblings), with
  `grantsFor` counting, for a sibling, the grants to the server or `'*'` that
  reached us as our own. Its origin must be the sibling itself.
- **Not ported:** `prefer: 'direct'` for bulk requests, TURN detection
  (`PeerLink.info()`), and `allowDirect: false` per tab. Blob bytes take a
  sibling link only when the sibling sent the reference; avatar blobs
  referenced in documents come through the server (pull-through, streamed).

Tests: `packages/mesh/test/siblings.test.ts`.

### Snapshot & apply

On subscription with a matching grant, the subscriber receives:
1. Snapshot of the current documents, on whatever channel they are based, with
   their per-field HLC stamps and those of their layers that the subscription
   selects and the grants allow. Nothing on a `local` channel is in it.
2. A watermark (HLC timestamp) bounding the snapshot's consistency.
3. Live ops after the watermark.

Applying a remote op checks the origin's write grants ([Grants](#grants)),
translates declared clock fields, and runs the collection's `validate` before
touching the replica. The snapshot and every later op pass the subscriber's
read grants on the way out, document by document.

What the receiver does with what the snapshot lacks, and with its own
tombstones there, depends on whether the sender answers for that part
completely: see the next section.

A subscriber that comes back over a new link and still holds documents mostly gets
no full snapshot, but a hash to compare: see [Repair by
comparison](#repair-by-comparison).

### Caches follow their subscriptions

**Decided** (user, 2026-12-23; phase 4, from the review notes' "everywhere else
the replica is a cache"):

1. A peer holds a document if it is the document's home or a subscription
   covers it.
2. A snapshot from the home, or from a cache whose subscription to the home is
   current, is complete for its scope. What it lacks is dropped locally, with
   no delete record, except this peer's own pending writes. A snapshot over a
   direct link (tab to tab) is never complete. (*Inferred* in the build:
   except for the sending tab's own home, which that tab is the home of.)
3. Unsubscribing, or losing a grant, drops what nothing else covers.
4. A cache keeps no lasting delete records for documents of other homes.
5. `persists` is "this peer is the home, or the document is in a persisted
   cache" (see principle 2 above).
6. A cache of a short-lived home (a tab's) goes when the link to that tab
   drops (see [Presence documents](#presence-documents)).

*History:* this replaced vspark's "Resubscribe drops runtime documents"
(**Decided**, user, 2026-12-22, audit round 2), where a tab dropped *runtime*
documents a resubscribe snapshot lacked under seven conditions, and committed
documents were only ever upserted and tombstoned. The rule now covers
documents on every channel, committed included. The goal of that decision still holds
and is met by rule 2: after a server restart an open tab keeps no stale
runtime state, because the restarted server is the home of that state and its
snapshot is complete.

How it is built (in `packages/mesh/src/peer/`: `serving.ts` for the sender,
`subscribing.ts` for the receiver, `caches.ts` for what is dropped; and `wire.ts`; tests `packages/mesh/test/cacheRule.test.ts`,
`homePresence.test.ts`):

**Wire.** `SubOkMsg.complete: SnapshotScope[]`, with `SnapshotScope { home,
root }`: the parts of the snapshot the sender answers for completely, where
every document it holds is in `docs`. `root: null` means the whole tree of
`home`. `SubOkMsg.tombstones` lists only documents outside every complete
scope: inside one, a document's absence says enough. `DropMsg { t: 'drop',
docs: {rtype, id}[] }` tells a subscriber that the sender stopped holding those
documents (they are not deleted). It replaced `EvictMsg`. With `refused: true`
it answers a write instead (see [How peers agree
again](#how-peers-agree-again-after-refused-and-racing-writes)).

**Sender side** (`completeScopes`). Every peer lists its own home
(`{ home: this.id, root: null }`). On a server that scope also covers its
participants' homes, which it caches while they are linked. A server also
lists `{ home: H, root: R }` for each subscription of its own rooted at `R`
whose leg to `R`'s home `H` is active (a mounted subtree). While that leg is
not active (the author is offline), the server vouches for nothing there, and
its tabs keep what they hold. A tab lists only its own home: it relays
nothing, so it never vouches for the caches it holds.

**Receiver side** (`handleSubOk`). `acceptedScopes` takes a whole-home scope
only from that home itself, and a rooted scope from whoever sends it. A held
document is *inside* a scope when it sits at or below the scope's root (also
by its tombstone ancestry), or, for a whole-home scope, when its home
(`homeKey`) is that home or a participant of it. Then, in order:

1. Tombstones this peer holds inside a complete scope (and the leg's
   subscription) are forgotten (`forgetDocs`): the snapshot answers for those
   documents.
2. The snapshot's documents apply (clocks localized, `validate` with
   `decides: false`, upsert, then field patches). Where a held copy inside a
   complete scope is stamped newer than the snapshot's (the sender restarted
   with its clock behind), its stamps are forgotten (`Replica.forgetStamps`)
   so the snapshot's copy applies; a server first sends its own subscribers a
   `DropMsg` for that document, so their newer copies don't block the relayed
   one.
3. Tombstones outside the complete scopes apply as before.
4. Held documents inside a complete scope that the snapshot lacks are
   forgotten.

A document is **kept** whatever the snapshot says when:

- this peer is its home (`isKept`, via `homeKey`);
- a write of ours to it awaits its decider's ack: our own (`pendingAcks`) or
  one this server forwarded for a tab (`forwardedAcks`);
- it changed here after the leg's `sub` went out (`OutSub.touched`): every
  change applied here (local write, op, drop) is noted on each leg that is not
  active yet (`noteTouched`), and the set clears when the leg becomes active.
  This covers relayed ops in flight and an op that arrived over a direct link
  before the server's older snapshot.

- it is based on a `local` channel, or on one with `endsWithWriter` and didn't
  come from the sender of the snapshot (`outlives`): only this side of the link
  knows it, and sends it again (see [What ends with its
  writer](#what-ends-with-its-writer)). It goes only if something above it goes,
  or if the snapshot is the answer to a comparison and it was sent again before.

The layers of a document in the snapshot follow the same rule (`takeLayers`):
values the sender doesn't have go, unless they were written here since the leg's
`sub` went out, or end with a writer on this side.

A write that places a document provisionally (`placeUnstored`: a create not
applied yet) leaves a removed document's recorded place
(`tombChains`, `tombHomes`) alone; applying the write clears it. Otherwise a
write that loses to a tombstone (a hydrate `put` older than the delete record)
would take the tombstone out of its scope, and a complete snapshot could no
longer reset it. A write that does clear them and is then rolled back (a
refused set, a reverted pending write) puts them back: `SetEntry` and
`PendingAck` record the tombstone's prior chain and home, and `restoreEntry` /
`revertPending` restore them and place or un-place the index entry again.

**Finding the home for these decisions** (`homeKey`). It walks like `homeOf`
and stops at a share document, returning its `home`. For a removed document,
the home recorded at the removal (`tombHomes`) or found from its tombstone
ancestry; when no ancestor in the chain is held, the top of the chain is taken
as the home (*inferred*, phase 5: needed for hydrated tombstones).

**One local drop** (`forgetDocs` in `peer/caches.ts`). Each document (or bare tombstone)
is forgotten, children before parents: `Collection.forgetLocal` →
`Replica.forget` removes the document, its stamps, layers, parked patches and
its tombstone, and the index and tombstone-chain entries go. It writes no
tombstone and sends nothing toward the home. Observers get a `remove` with
`dropped: true`, `origin` = the peer that caused it, no `v`. The persistence
taps run too, so a durable peer deletes its stored copy. When only a tombstone
was held, observers see nothing and the taps get `{ op: 'remove',
tombstoneCleared: true }` (documented on `Collection.onCommitted`). Before
forgetting, a server sends each subscriber that its subscription served and
that may read the document a `DropMsg` (`announceDrops`); a tab sends none.
Undo history is left alone.

**Receiving a drop** (`handleDrop`). Accepted only from a peer this peer has a
subscription leg to, and only for documents of a home it [speaks
for](#who-speaks-for-a-home). Each listed document that a leg to that peer selects is
forgotten, and relayed on by the same path, unless this peer keeps it (own
home, pending write) or an active leg to the document's home itself still
serves it. So is one that no subscription here covers any more: it moved out of
what the source serves. A document already gone still has its tombstone cleared,
except by a drop marked `refused`.

**Unsubscribe** (`forgetUncovered`). When an interest ends, what it selected
is forgotten unless this peer keeps it or another interest selects it and a
received read grant covers it. It forgets exactly what the subscription
selected; it doesn't expand to subtrees (*inferred*).

<a id="known-gap-late-write-after-unmount"></a>
**A late write after an unsubscribe** (`forgetLate`). What the source sent before it
knew of the `unsub` still arrives. So a ping goes out right after the `unsub`. Its pong
comes after all of that. Then, and after the loads that were queued for that peer, what
the subscription selected is forgotten once more, along with documents that sit below
nothing. What this peer keeps, or another subscription covers, stays. Tests: "crosses
the last unmount" in `shares.test.ts`, seed 115 of `mesh-storage`'s `fuzz.test.ts`.

**Grant loss** (`handleGrants` → `forgetUnreadable`). On a grant delivery over
a live link, the documents that were readable through that peer's old grants
and that no received read grant covers any more are forgotten (keeping own
home and pending writes). This runs before the share documents are brought in
line (`syncShares`), so tabs get the `DropMsg` while the share document still
places the cache. Narrowing counts: what the narrower grant no longer covers
goes. *Inferred:* a link drop is not a grant loss: the delivered grants and
the caches they cover stay until the next delivery or snapshot, so a persisted
cache survives its author's restart. The short-lived home is the exception
(rule 6).

**Delete records only for this peer's home** (rule 4). A remove change of a
document whose home is another peer carries `AppliedChange.cached: true`. Its
in-memory tombstone stays, so LWW is right against ops still in flight, but it
is not lasting: a restart forgets it, a complete snapshot for its scope clears
it, and so does a drop. A durable peer's persistence tap stores a tombstone
only for a change without `cached`.

vspark's per-collection assessment of what an open tab sees after its server
restarts (spawns, runtime overrides, data fields, statuses, routes, plugins)
is in its own mesh doc.

### Runtime patches in the writer's tree

Phase 6. **Decided** (user, 2026-12-23): runtime documents a peer writes about
another home's documents live in the writer's own tree, as a local patch merged
at render time (principle 2: diverging views are local copies or local patch
documents). The writer decides and keeps them; the author restarting does not
touch them.

Where every reader of the target may see the value and the author grants
`update` on the channel, a [layer](#channels-and-layers) on the document itself
is the simpler way. A patch document is for what only the writer's side shows.

The mesh itself is unchanged by this (no wire change): it is
a modelling pattern, and the home rule does the rest. How vspark builds it
(*inferred*, the spec's choices, refinable):

- **Parent.** A patch sits under the writer's home document (the default parent).
  Not the mount document (one share can be mounted several times) and not the
  share document (its children resolve to the author's home in `homeKey`).
- **Target by field.** Mounted content keeps the author's ids, so a patch names
  its target in a field. Readers merge every patch on a target whatever mount
  shows it.
- **Ids** never collide with the author's own document for the same target
  (vspark prefixes the writer: `~<writer>:<scope>:<field>`).
- **Kept** by the home rule (`isKept`, `homeKey === this.id`), with no
  exception. The writer's tabs read them through their ordinary grant on the
  writer's home.
- **Cleanup** is the app's: when the target leaves the writer's replica (the
  author deletes it, or the cache is dropped), `onCommitted` reports
  `op: 'remove'` (`dropped: true` for a forget) and the app ends its patches of
  that target. When the writer's link drops, its peers let go of its runtime
  documents; when it restarts, they are gone for good.
- **Visibility.** Only the writer and its tabs hold the patches; the author,
  its tabs and other mounters don't (open question Q1 in the plan).

A runtime write into another home's tree is routed like any other. It ends with
its writer's link and is sent again when that is back, also after the home
restarted. Tests: `homeDecides.test.ts` ("runtime writes beside a set"),
`cacheRule.test.ts` ("runtime state in the writer's own tree survives the
author's restart", "runtime state this server wrote into the home is sent again
after the home restarted").

### Validation: one check, on the composed document

`validate(doc, ctx)` always receives the **whole document a write to it
would leave behind**, without layers, whatever shape the write had: a create, a whole-document
upsert, a merge-patch, a single-path `set`, an undo's field writes or a move
(fields unchanged, `ctx.parent` the new parent). Removals are not checked;
the documents a restore brings back are, at the home. The peer composes the patch onto
its current copy first (`composeCandidate` in `peer/writes.ts`), so a check can't be
bypassed by editing one field. It runs on every peer, for local writes (fail
fast), incoming ops and snapshot documents. A write to a layer is checked too:
as the document with its layers up to that one, with `decides: false` and an
`afterCommit` that never runs, since nothing is committed. A correction there
becomes values of the layer. A channel with `validated: false` is not checked
(**decided**, supervising session, 2026-12-31). The
context (`ValidateContext`: `origin`, `channel`, `prev`, `parent`, `decides`, `store`,
`afterCommit`) is described under [Validate in a
set](#validate-in-a-set-store-decides-aftercommit).

- Throwing rejects. On the deciding peer this nacks the author, who rolls back.
- Returning a different document corrects. A corrected write is applied as an
  upsert of the corrected document; on the deciding peer it is issued with a
  fresh stamp as its own write, and the `corrected` ack carries the whole
  document, which the author applies in place of its write.
- A patch to a document this peer doesn't hold yet isn't checked: the replica
  parks it until the document arrives.

### Clock fields

A declaration's `clockFields` lists top-level wall-clock timestamps (ms) that a
writer sets on its own clock (e.g. `startEpoch`). Each peer translates them onto
its own clock as data arrives, using the measured offset to the peer that
**sent** it (`toLocalTime(senderId, t)`): ops, snapshot documents, and the
documents carried by correction and rejection acks. Translation is per hop, so
data on a link is always on its sender's clock, and a relay forwards it already
translated, except a signed write on its way to its home (`OpEnvelope.skew`, see
[Signed writes](#signed-writes)). Local writes keep the writer's frame. A browser tab translates too:
it reads `startEpoch` against its own `Date.now()`, whatever the clock of the
machine its server runs on.

**Connect handshake.** A new link subscribes only after its first clock sample
has landed (`ClockState.ready`, `peer/clocks.ts`; `sourcesFor` skips links that are
not ready), or after `clockHandshakeTimeoutMs` (default 1000 ms) for a peer
that never answers pings. So the clock fields in the first snapshot over a link
are translated with a measured offset, not a 0 fallback. After that, a document
already delivered is not translated again when the offset estimate moves.
Re-translating documents when a link's offset estimate jumps is a possible
later follow-up, not built.

### Presence documents

**Decided** (user, design point 5): presence is a document in the tree of the
page's own home. There is no presence mechanism of its own: per-participant
state that lasts only while its writer is connected is a cache of a
short-lived home (rule 6 of [Caches follow their
subscriptions](#caches-follow-their-subscriptions)). Tests:
`packages/mesh/test/homePresence.test.ts`.

- **The tab decides it.** A document under a tab's home (`<server>#<tab>`) is
  decided by the tab (see [Authority](#authority)), which applies it locally.
- **The server caches it.** Each tab grants its server read on its home tree
  (`issueHomeGrant`, see [Homes and the tree](#homes-and-the-tree)). For each
  linked tab with such a grant the server keeps an internal interest rooted at
  that tab's home (`tabHomes`, `syncTabHome`), in the grant's types that the
  server has open. That interest has no handle and is not listed in
  `status().subscriptions` (*inferred*). The tab's writes fan out to it, and
  the server relays them to its own subscribers under its grants, so a sibling
  tab sees them through the server. *Inferred:* the tab's home grant is not
  passed on to the server's other tabs, and the server's own subscriptions add
  no legs to tabs because of it; it serves only the tab-home interest.
- **The cache goes with the link.** When a link to a participant drops
  (`onPeerDisconnected` → `forgetShortLivedHome`), its server ends the
  tab-home interest and forgets that tab's whole home tree, with no tombstone,
  and tells its subscribers in a `DropMsg`. Any other peer holding it (a
  direct-link tab) forgets what no active subscription to someone else still
  serves, and waits for that peer's `DropMsg` for the rest (*inferred*).
- **Server restart.** The new server subscribes to each tab's home when the tab
  links again, and the tab's snapshot (complete for its own home) brings the
  presence back. Nothing republishes, and no clock move is needed, since the
  server holds no lasting tombstone for it.

*History:* until phase 4 a model declared `presence: true`
(`ModelDecl.presence`); the deciding server removed a writer's presence
documents with a real, tombstoned remove when its link dropped, and the writer
published them again after each reconnect. All of it is deleted. vspark's user
is `viewer_presence`.

## Grants

Implements principle 9's whitelist (`packages/mesh/src/grants.ts`; in `peer/`,
`grants.ts` delivers them and `access.ts` applies them). Tests: `packages/mesh/test/grants.test.ts` (core),
`rootRule.test.ts`, `links.test.ts` (delegation chains). Plan: vspark
`mesh-home-tree.md` phase 2.

**Shape.** A `Grant` (`sync.ts`) is `{ id, issuer, grantee, root, types,
rights, key?, narrows?, offer? }`: `grantee` may do `rights` (`read` / `update` /
`create` / `delete`) on documents of `types` at or below the node `root`.
`read` and `update` are `true` or a list of channels, `create` and `delete` booleans (**decided**, user, 2026-12-31). The
root may be any node of the tree, a [home](#homes-and-the-tree) included;
`types` is an explicit list, the root's own type included when the root is to
be covered. There is no "any id" and no "any type": grants are explicit
whitelists (**Decided**, user, plan design points). `id` is unique per issuer;
issuing a grant with an id already issued replaces it, so callers that others
refer to (a `narrows`, a stored share) pass deterministic ids. A participant's
access is the union of every grant that names it or its server
(`granteeCandidates`: itself, for a tab its server, and `'*'`). A `'*'`
grantee is a grant to everyone (vspark's object share "Everyone connected"
stores one). It reaches every participant directly, not through delegation
chains. *Inferred* (open question for the user): phase 2 keeps it as it was;
whether it stays, or becomes per-contact grants, is not decided. There are no
deny rules.

**A grant is a document** (`grant.ts`; **decided**, user, 2026-12-30): of the
built-in type `grant`, under its issuer's home, the counterpart of the
receiver's [share](#shares-and-mounts). Writing one issues it, changing it
narrows or widens it, removing it revokes it, with every way of writing there
is. It follows the ordinary rules except for these:

- **Who writes one.** The home itself, and its own tabs by the issuing rule
  (`mayIssue` in `peer/grants.ts`, `grantWithin`): a tab grants only what it holds, each
  type and right (and channel) by some grant of its own whose root covers the
  new one's. It needs no `create` right on `grant`. Changing or removing one
  needs the ordinary right on the `grant` type and, by the same rule, all the
  grant gives before and after. A tab writes none that `narrows`. Another
  server and its tabs write none here, whatever they hold: there is no
  re-sharing. *Inferred* (M4): the own-tabs limit, the right to change, and
  `narrows`.
- **Who sees one**: whoever has a grant that names the type `grant`, a contact
  too. Nothing else covers them (a tab's grant on its own home leaves them out).
- **Undo**: never on the undo stack, also as part of a batch: undoing a revoke
  would grant again unseen.
- **Loading**: always in memory on the issuer. A durable peer stores them like
  any document and `put`s them back before it adds a transport; nobody issues
  again. A stored one that names a type dropped since still counts for the rest.
- **Ids** are the issuer's choice and, like every document's, used once in the
  whole mesh. Several grants on one root count together.
- A set that writes grants takes effect once it is in (`flushGrants`); of a
  refused one nobody hears.

Fields an app adds stay on the document and aren't sent to the grantee. A grant
that names a type nobody declared is refused (`unknown-type`), also as its root.
The grants the mesh derives (`home:<tab>`, `via:<issuer>:<id>`) are no
documents: they follow from others and are made again. `grants.list()` has both.

API (`GrantsApi`): `peer.collection('grant')`, or `peer.grants.grant(input) → id` (`GrantInput`:
the grant without `issuer`, id optional; throws for an invalid one, writes
nothing if it says what is there), `revoke(id)`, `list()`, `observe(cb)`, and
`batch(fn)`: the grants issued and revoked inside `fn` reach peers as one change
(a `peer.batch` does the same, and refuses them together). Grants reach
the participants they concern by [grant
delivery](#subscriptions-and-grant-delivery).

**Types are exact** (**decided**, user, 2026-12-30): a grant on a base class
covers the documents created as that class only, and there is no "all types".
`grants.types(...models)` lists the given classes with all that extend them, or
every declared type, as they are when it is called; abstract ones and the
mesh's own types are left out.

```ts
server.grants.grant({
  grantee: 'srv',                       // the server: covers its tabs (srv#…)
  root: { rtype: 'home', id: 'srv' },   // any node; here the server's home
  types: ['note'],                      // explicit list
  rights: { read: true, update: true, create: true, delete: true },
});
```

**The root rule** (**Decided**, user, phase 2): `read` and `update` cover the
root itself and everything below it; `create` covers children of the root and
anything below it; `delete` covers everything below the root and never the
root itself. There is no flag for it (`grantAllows` in `sync.ts`). So a grant
on a shared scene lets the mounting peer edit everything in it and create and
delete inside it, but not delete the scene. The root match compares ids: a
document of another type that reuses its node's id counts as at the node, so
it can be read and updated but not deleted under a grant rooted at that node.

**A participant's home sits under its server's home.** For coverage only, a
containment walk that reaches a participant address (`<server>#<tab>`) the
index does not hold, or holds as a root, goes on at the server's address
(`ContainmentIndex.outerParent`, set in `peer/core.ts`). So a grant rooted at a
server's home covers documents hanging off its tabs' homes. *Inferred* (spec
for phase 2, open question): a pure function of the address, so every peer
applies it the same way. The walk that finds who decides a write (`homeOf`)
doesn't take this hop: it ends at the tab's home.

**Per document.** There are no field-level grants (**Decided**, user, phase 2:
cut; restricted fields move into a child document of a more restrictive type).
A `read` that lists channels limits the layers: whoever may read a
document always gets the document itself, whatever it is based on. An `update`
that lists channels allows writes on those only, also to documents based on
them; a move needs it on the document's base channel. A peer
that may no longer read a layer loses it with the next snapshot, which it is
sent at once.
Every message a peer sends goes through `transmit` → `egress` (`peer/routing.ts`), which
passes a document whole or not at all (`readable`: a read right on the
document). Ops, the docs and tombstones of subscription snapshots (`sub_ok`)
and ack values all pass through it; a `tx` goes out with the ops the recipient
may read. A nack's `value` is kept only for a recipient that may read the
document, so a rejected writer does not learn a value it cannot read. A reply
to a request sits in no tree: it passes egress toward its addressee (to it, its
server, or the sender's own server) without a grant. A guarded write on its way
to its decider passes whole (vspark 18dffb28).

**Writes go to whoever granted them.** A write may go, whole, to a peer that
granted us a write on the document (`grantorOfWrite`): a tab's write to its
server, a mounting server's write to the author. Whether the write is allowed
is the grantor's check. A write no grant allows fails fast with
`rejected: 'denied'` and never leaves the peer.

**Subscription admission.** A subscription is admitted when any read grant
*overlaps* it (`grantOverlapsSubscription`: the types intersect, and the roots
are nested either way), not only when one covers it. A subscription rooted at a
document the peer doesn't hold yet can't be placed, so a read grant on its
types admits it; egress decides per document as always. What it receives is
what its grants let it read, document by document. One that no grant covers
yet is held until one does.

**Admission of writes.** `admitOp` accepts what a **source** sends: the issuer
of a read grant we hold on the document, or one of its own participants
(`isSourceFor`). Anything else must pass the origin's grants on the whole
document: a remove needs `delete`, unless the origin created the document and it
isn't saved; an upsert of an unknown id needs `create`;
any other write (an upsert of an existing document, a patch, a merge-patch, a
layer) needs `update` on its channel; saving a document needs `create` too; a
restore needs `create`. A new document is placed
provisionally where its op puts it before admission, which is what makes `create` cover "children of the
root and below". A write that gives a document a new parent also needs
`create` at the new parent, as for a new child, so a grantee can't move a
document out of its root, nor the root itself (vspark 18dffb28). A refused
guarded write is nacked with `reason: 'denied'`. A write that claims to come
from the receiving peer is refused whatever the grants. At the document's home,
who wrote it is proven by its [signature](#signed-writes). On a channel with
`signed: false` it is taken at its word, except one that claims to be from the
receiver's own participant and comes from elsewhere. Being a source isn't enough
for another home's documents: see [who speaks for a home](#who-speaks-for-a-home).
A write that
would leave something other than an object as the document is refused
(`malformed`). Replies to requests are
handled before admission: they never touch the replica, and the requester
accepts only its addressee's answer.

<a id="delegation-chains"></a>
**Delegation chains** (**Decided**, user, design point 7). A grant to a server
covers its participants, but what each of them may do at the issuer goes
through the grants the server issued them under it. A grant names the grant it
narrows (`narrows`). A server delivers to the issuer of a grant it holds the
grants it issued its own tabs under that grant (`chain`), over their link; the
issuer checks each chain (`applyChains` in `grants.ts`, from `grantsFor`): a
chain grant counts for a participant when its issuer is the participant's
server, its grantee covers the participant, the grant it names is one this
peer applies for the participant, and it is at or inside that grant in root,
types and rights, their channels included (`grantNarrows`). The grant to the
server is then replaced, for that participant, by the valid chain grants naming it; invalid ones are
ignored. What a server delivers of its chain grants is trusted by the
connection; what its tabs write is [signed](#signed-writes). There is no
re-sharing (**Decided**, user, design point 7): a chain grant to a participant
of another server is ignored, and coverage through a share document counts
only for a grant to the share's holder (see [Shares and
mounts](#shares-and-mounts)). A peer's own tabs receive the chain grants it
received, so a tab checks a direct writer the same way.

So that a grant to a server still covers its tabs without app code doing
anything, a server keeps, for each grant another server issued it, a grant of
the same scope to its own tabs that narrows it: id `via:<issuer>:<grant id>`,
grantee the server itself (`narrowForTabs` in `peer/grants.ts`). It is revoked when
the grant it narrows goes. What these grants are for is the issuer's chain
check: the author checks a tab's write into the shared subtree through them.
What the server's tabs may *read* of the cache there they reach under their
ordinary grant on the server's home, through the share document (*inferred*,
design point 2, confirmed while building phase 5). *Inferred* (spec for phase
2): when app code issues its own grant naming a received grant in `narrows`,
the server decides for its tabs itself and keeps no `via:` grant for that
grant.

**Where grants come from** is app code. A server typically grants its own id
(which covers its tabs) grants rooted at its home, per type list, and grants
another server a subtree it shares (with `offer: { name, kind }` for the
receiving server's share document). vspark's bindings are listed in its own
mesh doc.

<a id="tombstone-ancestry"></a>
**Tombstone ancestry.** Whether a rooted grant covers a deleted document
depends on where it sat, which the containment index forgets on removal. The
peer keeps each removed id's chain (`tombChains`, consulted by
`isDescendantOrWas`, also for a document placed under a parent removed in the
same set), `AppliedChange.ancestors` carries it to observers, a durable peer
persists it with the tombstone and rehydrates it via `putTombstone(id, v,
ancestors)`. Snapshot tombstones are filtered by subscription scope with it,
then by egress. A tombstone with a partial chain (one written before its
ancestors were all parented) matches only grants rooted at or below an id the
chain holds; with no type-wide grants left, a tombstone without a chain reaches
nobody (*inferred*). Only documents of this peer's own home get a
lasting tombstone (see [Caches follow their
subscriptions](#caches-follow-their-subscriptions)), so ancestry matters for
the tombstones a peer sends of its own home's documents.

<a id="signed-writes"></a>
### Signed writes

Code: `signing.ts` (`Signer`, `KeyRing`), `peer/keys.ts`. Tests:
`signing.test.ts`, `signedValues.test.ts`. **Decided** (user, 2026-12-30):
forwards are dumb and trust doesn't depend on the path, so a write proves itself
who wrote it. Every write on its way to a document's home is signed, on every
channel, lossy ones included, unless the channel says `signed: false`. The home
checks it before it applies it or passes it on. Signatures end there: they aren't
carried on to subscribers, and the home signs nothing (see [who speaks for a
home](#who-speaks-for-a-home)).

- **Keys.** Every peer has a pair (`peer.keys`), as text that names its
  algorithm: `ed25519:<base64url of the raw key>`. Given in `identity.keys`, or
  made new for each instance, which is right for a tab. A server others name by
  key stores its pair and passes it in.
- **Whose key is whose.** A grant names its grantee's (`Grant.key`), and that
  one alone counts. Issued to a server without one, it gets the key that server
  shows on its first direct link (`pinKeys`; **decided**, user, 2026-12-31:
  trust on first use), at once if it is linked already. The key is written into
  the grant document, so it is stored with it. Nothing passed on by others pins:
  only the version message of a direct link does, and not if another grant for
  the same server names a different key. From then on what is signed with another
  key is refused (`bad-signature`), and the issuer warns when a link shows one.
  So **a server that gets grants from others has to store its key pair** and
  pass it in (`identity.keys`): with a new pair after a restart its writes are
  refused until the issuer takes the old key off (writing the grant document
  without it; the next key shown is pinned). `grants.grant` with the id of an
  issued grant keeps the key while the grantee is the same. *Inferred*: grants
  to a tab aren't pinned (its server states its key, a new one per start), and
  one to `'*'` can't be: a server that only such a grant covers counts by the key
  it shows. A server uses the key each of its tabs showed.
- **Statements** (`KeyStatement`, message `keys`). For everyone else, a tab's
  server signs "this tab has this key", with the time of issue and an end one
  hour on, renewed at half of that while the tab is linked. A peer takes one from
  anybody, but only about a tab in the namespace of the server that signed it,
  checked with that server's key. A write stamped before the end stays valid
  after it. A server sends its own to the servers it shares with, all it knows
  to its tabs, ahead of the tabs' writes; a tab shows its own on a direct link.
  **Decided** (supervising session, 2026-12-31).
- **What is signed**: all fields of the op as its writer sent it, except the ack
  id, as JSON with sorted keys. The writes with an ack that one message carries
  have one signature, repeated on each, so a set that lost, gained or reordered a
  write proves nothing (`Signer.signWrites`). Each write without an ack has its
  own, since each may be passed on alone.
- **When.** An op is signed before it is sent to anyone (`deliver`, `signMine`).
  `encode` keeps the text per object, so a message must not change once it was
  sent: the home could get the text without the signature.
- **`signed: false`.** Such values are only as trustworthy as the servers they
  pass through: any of them can change one or make one up. It is meant for
  streams that can't afford signing. Measured: a check takes about 0.08 ms with
  node:crypto and about 0.33 ms in a browser with the default library. For one
  avatar at 120 frames/s that is about 1 % of a core on a server, 4 % in a
  browser and 17 % on a slow laptop. A signature adds 64 bytes, 88 characters as
  text. vspark will set it on its pose and blendshape streams; its previews stay
  signed.
- **Moves and removals** are signed on every channel, also with `signed: false`:
  they act on the whole document, which may have been saved at the home since. So
  the channel a write names never decides whether something saved may change.
- **Passing on.** A server sends a write toward its home as it came (`asSent`),
  not as it understood it: corrections are made by the home again, and clock
  fields stay on the writer's clock, with `OpEnvelope.skew` saying what to add.
  Its other subscribers get its own version, without the signature. A write
  without an ack that its writer didn't sign for it (it came to the server as a
  subscriber) is not passed on: the home takes it from the writer.
- **Sent again** (`sendAgain`): what a server sends for its tabs after a reconnect
  is put together from several of their writes, so the server signs it. The home
  accepts a server's key only for values of its tabs that nobody saves, not for
  a move or removal.
- **Refusals**: `unsigned`, `unknown-key: '<writer>'`, `bad-signature`; the whole
  set, like for any refusal. A value without an ack is dropped, and on a reliable
  channel its sender is told what stands.
- **Algorithms.** `MeshPeerConfig.signatures` adds one, or replaces the built-in
  Ed25519 (`@noble/curves`; browser WebCrypto is asynchronous and missing on
  plain HTTP). A Node host should pass node:crypto's, as
  `test/nodeEd25519.ts` does: measured on 400 bytes, sign 0.03 ms and verify
  0.09 ms instead of 0.29 and 1.2 ms (in Node; in Chromium the built-in one is
  faster, see `signed: false` above).

<a id="who-speaks-for-a-home"></a>
**Who speaks for a home** (`speaksFor`, `maySay` in `peer/access.ts`). **Decided** (0.4
M8; narrows how far signatures reach, not that a write proves itself whatever
path it took): the home checks every write, and a peer takes a home's documents,
removals, drops, acks and snapshots only from that home (for a tab's home, also
from the tab's server), or, a tab, from its own server. State has no forwarders:
a third server is never a relay ([principle
8](#8-every-subscription-takes-the-most-direct-path)), and a tab's own server is
its trust anchor already. What anyone else sends of them is ignored, also while
the home is away, and also a write its writer signed: the home hasn't said yes to
it. At the home itself a signed write counts whoever brings it.

- **Precondition for relays (decided)**: if relays, or offline sources of a
  home's documents, are ever added, documents signed by their home have to come
  first. `SnapshotDoc.sig` is kept free for that (a signature that names its
  algorithm, like every other) and ignored now, so it needs no protocol break.
- **Direct links**: a peer takes from a writer directly that writer's own values
  that nobody saves.
- **Home not known** (**decided**, supervising session, 2026-12-31): nobody is
  believed, except a tab's own server; the peer keeps what it has until it knows
  whose it is. It seldom comes to that: a peer remembers whose the last 10,000
  documents were that went without a tombstone (`lastHomes`), so what is left below
  one still has a home. Of a parent the peer isn't shown, the source [says whose it
  is](#parents-the-subscriber-isnt-shown). A home document is its own home.
  What remains: after a restart, or past those 10,000, a document whose parent is
  gone can't be dropped even by its home, as it can't be told from another server.
  It stays, unchanged and below nothing, until what it was in is here again.

Blob access is not a stored grant: it is derived from the documents that
reference the blob — see [Blobs](#blobs).

## Wire shapes

Code: `shapes.ts` (`Shapes`, `roundFloats`), `ShapeMsg` / `ShapeCol` and
`encodeFrame` / `decodeFrame` in `wire.ts`, `transmit` in `peer/routing.ts`, `onFrame` /
`onValues` in `peer/links.ts`. Tests: `wireShapes.test.ts`, and one each in the transports'
`ws.test.ts` and `webrtc.test.ts`. 0.4 decision 26: values that keep their keys are
sent as binary frames, the keys once, in a `ShapeMsg`.

- **Frame.** `[u32 BE header length][JSON header][bitmap][numbers][JSON list]`. The
  header is the op's envelope without `data`, plus the number of its `shape`. The
  bitmap says which columns are there; numbers are little-endian, 8 bytes (`n`) or
  4 (`f`); the list holds the rest (`j`). A column that never changed (`c`) has its
  value in the shape.
- **Lossless.** A frame says what the JSON would, so signatures are made and
  checked over the same values. Precision is lost only where the writer rounded
  (`@wire`). The order of keys isn't kept, which signatures don't mind. The order
  of the paths in a list of writes is, as they do mind that: a list in another
  order starts a new shape (`Walk.disordered`).
- **A shape** is the hull of what was seen of one (type, document, operation, path,
  channel), so a key that drops out for a while changes nothing. Per document, not
  per type (chosen in the build): a shape holds the keys and constant values of what
  was seen, and must not show one document's to who may only read another.

**When** (constants in `shapes.ts`):

- From the third frame in a row that fits one shape (`SETTLED`). Each further
  shape has to wait twice as long, up to 256 frames, so what never settles stays
  JSON. Until the new shape is out, what fits the old one still goes by it.
- A column not seen for 1000 frames goes with the next shape.
- JSON: fewer than 3 columns, more than 4096, a `__proto__` key, and lists of writes
  with removals, stamps of their own or paths that overlap.
- Only ops sent alone are framed. `tx`, mail and snapshots are JSON.

**Origin and servers:**

- Only the origin of a write encodes it. It numbers its shapes, from a random start,
  since others may still know those of its last run.
- A server decodes a frame once, on arrival, and passes on the bytes of its values
  unchanged (**decided**, supervising session, 2026-12-31: it holds the document, so
  it needs every value anyway). It may write the header anew: readers get no
  signature. What it got as JSON, or changed (clock fields), goes on as JSON.
- The `ShapeMsg` goes reliably ahead of the first frame on each link, and again
  after a reconnect. A lossy frame that overtakes it waits, up to 32 per link.
- Shapes are kept per link, so one sender can't redefine another's.

**`@wire({ precision, mode, keepOrder })`** on a field (`WireOptions`):

- `precision: 'float32'` rounds its numbers when they are written to a channel that
  isn't saved, at the writer too, since that is what gets signed. What is written to
  a saved channel stays exact. Not allowed with `@clockField`. It is part of the
  [declaration hash](#compatibility-check-version-message); the other two aren't.
- `mode`: `'json'` never frames, `'binary'` from the first one on. In a write of
  several fields, one field's mode counts for all of it.
- `keepOrder`: receivers see an object's keys in the order they were written in. By
  default it may differ.

**Transports.** The encoder lives in the core (**decided**, 2026-12-31): a server needs
the origin's shapes on every link, and transports don't know of each other. They
only get `PeerLink.sendFrame?(frame, lossy)`, in order with `send`, or like
`sendLossy`; it arrives at `TransportHandlers.binary`. Without it, values go as
JSON. Unlike `sendBinary` (bytes of [blobs](#blobs)) it isn't paced. A test that taps
a link must tap `sendFrame` / `binary` too: frames bypass `send` / `message`.

**Measured** (one machine, Node):

| | JSON | full precision | float32 |
|---|---|---|---|
| Pose of 55 bones | 5395 B | 2042 B | 1161 B |
| 52 blendshapes | 2231 B | 677 B | 469 B |

The pose's shape is 6.7 KB, once. Per pose frame its origin takes 18 us (JSON: 20),
a server 14 us to decode it and pass it on (JSON: 39 to parse and write again).

## Mailboxes

Code: `mailbox.ts`; `peer/mail.ts` for the links. Tests: `mailbox.test.ts`,
`control.test.ts` (requests, routing), `mailboxFuzz.test.ts` (random link drops
and restarts). **Decided** (user, 2026-12-30, decisions 23 and 24): what is
consumed once is a message in a mailbox; a stream is state, a document with its
values on a lossy layer. The details marked below were decided by the
supervising session on 2026-12-31.

```ts
@model('obsCommand', { message: true, parents: ['home', 'project'], channels: ['runtime'] })
class ObsCommand { … }

const box = peer.mailboxes.create(ObsCommand, { id, parent, channel, timeoutMs, quiet }); // box.ack
const same = peer.mailboxes.open(ObsCommand, id, { home? });
box.send(data, { id?, quiet? }): { id, ack }   // a refusal is told to onOutcome
box.request(data, { id?, timeoutMs = 5000 }): Promise<RequestOutcome>
//   { status: 'replied', data } | 'timeout' | 'unreachable' | { status: 'error', reason }
box.subscribe((mail) => …, { name?, keepMs = 60_000, signal? }): { state, unsubscribe() }
//   mail: { id, from, at, data, reply? }
```

- **Message types** are models with `message: true`, so fields, `validate`, clock
  fields, inheritance and the declaration hash work as for documents. There are
  no documents of one: `peer.collection(ObsCommand)` throws. `parents` says where
  a *mailbox* of the type may sit. `lazy`, `unit`, `ordered` and `local` channels
  are refused; the default for `channels` is `['runtime']`.
- **A mailbox** is a document of the built-in type `mailbox`, made, moved and
  removed at run time (*decided*). Its message type and its channel stay as they
  were made. `create` with an id that is there sets the timeout and leaves the
  place alone. It isn't on the undo stack.
- **Its home hosts the queue.** All others talk to the home (`MailMsg`), by way of
  the servers between, which only pass on. A tab may host one too.

### Delivery

- **Order and numbers.** The home gives each message a number. They follow the
  clock (`numberAt`), so they don't repeat after a restart that lost the queue. A
  delivery names the number before it (`prev`): a subscriber that sees a gap asks
  again from where it was (`sub` with `after`), and drops what it already has.
- **At least once** (*decided*). A position moves past a message when the callback
  has finished; a callback that throws is logged, and the message counts as
  taken. Callbacks run side by side: the next one doesn't wait. While the peer
  runs, a message comes once; after a restart, the unfinished ones come again.
  `mail.id` tells them apart.
- **How long a message is kept** (*decided*). With `timeoutMs`: that long, also
  for who subscribes later and also if all have it. With `Infinity`: until every
  position is past it, and at least one is there. Default 60 s, on a persisted
  channel `Infinity`. A mailbox without a timeout that nobody subscribes to
  grows; `MeshPeerConfig.mailWarnAt` (default 1000 messages) says from when on
  that is logged. Nothing is dropped.
- **How long a position is kept** (*decided*): `keepMs` after the link to the
  subscriber is gone, default 60 s. `Infinity` needs a `name`, and is stored
  with the queue on a persisted channel. `unsubscribe` always ends it, and is
  repeated until the home has confirmed it (`ended`). A position whose subscriber
  has lost its read right gets nothing and goes after 60 s: a server that has just
  linked says a moment later what its tabs may do. While that server isn't linked
  the position stays, as long as the server itself may read.
- **Lossy channel**: nothing is kept. A message goes to who is subscribed and
  linked, on the lossy way; `ack` is `unguarded`.
- **Requests.** The first reply of all subscribers is the answer; an error a
  callback throws counts as one. The queue keeps a request no longer than its
  sender waits. Only who is subscribed can reply. A reply is plain data; fields
  in it that the message type names as clock fields are translated like those of
  a message.
- **Not reachable.** Sending toward a home no link leads to ends at once
  (`unreachable`), nothing waits at the sender. A subscription waits (`offline`)
  and goes on by itself. Servers between tell both sides (`MailRelay`: `off`,
  `again`, `away`).

### Rights and signatures

Sending needs `create`, subscribing `read` on the *message type*, by a grant
rooted at or above the mailbox. The mailbox document itself is read like any
other (type `mailbox`); who opens it by id with `home` needs no read of it.
The home checks the sender's grant, its signature (see
[Signed writes](#signed-writes)) and the model's `validate`, which the sender ran
too. The mailbox's channel decides whether a message has to be signed, on a lossy
one too; `noAck` in the message only says that it may get lost. A sender that
doesn't hold the mailbox document can't know its channel and always signs. **Known limit**: a tab that hosts a mailbox can check the signature of
another server's tab only if its grant names that tab's key.

### Storage

A mailbox on a persisted channel needs `MeshPeerConfig.mailStore` on its home:
`load`, `add`, `drop`, `setPosition`, `dropPosition`, `remove` (`MailStore`). Each
call takes effect before it returns; if `add` throws, the message is refused.
`test/mailStore.ts` is one in memory; [mesh-storage](mesh-storage.md#mailboxes) has one
in the database. On an asynchronous database that one stores a message only after it was
accepted.
A mailbox that is loaded on demand is loaded by what is sent to it, and stays in
memory while its queue holds anything or it has a position. Unloading it isn't
removing it; removing it removes its queue.

## Blobs

Code: `packages/mesh/src/blobs.ts` (`BlobService`), wired into the peer
(`peer/core.ts`) and the wire (`wire.ts`). This is vspark's blob transfer (taken in
4f4fa8b; this repo's own earlier `BlobStore` transfer is not in the code), with
caller cancellation ported from this repo's dev.

Content-addressed bytes on the mesh links. A document references bytes with a
**`BlobRef`** value anywhere in its body: `{ $blob: <sha256 lowercase hex>,
mime, size }` (`isBlobRef`, `collectBlobRefs`).

```ts
peer.blobs.put(bytes, mime, { ttlMs })             // async: hashes → BlobRef (small blobs)
peer.blobs.putHashed(hash, bytes, mime, { ttlMs })  // sync: caller already hashed (e.g. node:crypto)
peer.blobs.putStream(source, mime, { ttlMs, onProgress }) // large: reads `source` in ranges, hashes as it goes
peer.blobs.ensure(ref | hash, { onProgress, signal }): Promise<BlobStat> // stream into the local store
peer.blobs.fetch(ref | hash): Promise<StoredBlob>   // whole bytes, ≤ 256 MB (MAX_INLINE_BLOB_BYTES)
peer.blobs.stat(hash): BlobStat | undefined         // local only
peer.blobs.read(hash, offset, length): Promise<Uint8Array> // a range of a local blob
```

`blobSource(Blob)` / `bytesSource(Uint8Array)` build a `BlobSource`.

**`ensure` options** (`EnsureOptions`): `onProgress(received, size)` is called
as bytes arrive (not when the blob is already held). `signal` (an
`AbortSignal`) stops waiting: the returned promise rejects with a `cancelled`
`BlobError`. The transfer itself stops (a `blob_cancel` goes to the source)
only once every caller waiting for the same blob has cancelled; a caller
without a signal never does, nor does serving the blob on to another peer.
Tests: "cancelling a fetch" in `packages/mesh/test/blobs.test.ts`.

**How long they stay.** **Decided** (0.4 decision 25). Tests:
`blobLifetime.test.ts`.

- **At a document's home**, the blobs a saved document refers to are kept as long
  as a reference exists, whatever their lifetime and the store's size (they don't
  count toward `maxBytes`). After the last reference they have the default 10
  minutes. A removed subtree the home keeps for an undo (`undo.keepRemoved`, the
  last 1000 by default) still refers to its blobs (`removedBodies` in `peer/removals.ts`).
  That ends with the process, so a store that outlasts it has to end those
  references itself. [mesh-storage](mesh-storage.md#blob-references) does that
  (`keepBlobs`).
- Values on channels that aren't saved, unsaved documents and messages don't
  count: those blobs have their lifetime only.
- **At any other peer** a blob is a copy: LRU with a lifetime, and can be fetched
  again.
- **The home fetches what it lacks** when it takes the reference, and again when
  a source links up or someone sends the reference. It warns once if it can't.
  So a write that refers to a large blob makes the home download it, up to
  `maxBlobBytes`; one larger than the store's whole `maxBytes` (256 MB by
  default) can't be fetched into the built-in stores (`too_large`).

Code: `noteChanged` in `peer/mail.ts` (called by `Collection.notify`), `noteDoc` and
`noteUnloaded` in `blobs.ts`. What the store has to do: `refer`, under Stores
below.

Documents may be hydrated (`put`) in any order: one whose home isn't known yet is
counted once what it is in arrives (`homeless` in `peer/mail.ts`).

**Access — derived at egress.** **Decided (user, 2026-12-07).** In
`transmit`, after the egress filter, a non-lossy message whose content
references a blob grants the recipient fetch access to it (`noteEgress`):
- a **document**, or a layer of one: for as long as the recipient can still
  read that document, or is the document's write grantor (writes go to it
  whole);
- a **message** of a mailbox, or a reply: for 10 minutes from when it was sent
  on (`UNRETAINED_ACCESS_MS`).

A document's home also serves a blob to whoever may read a saved document that
refers to it, though it never sent it that reference (e.g. the peer's own write;
`mayFetch`).

**Routing.** Sources are noted at ingress (`noteIngress`, on `op` and
`sub_ok`): a peer fetches a hash from the peers that sent it a reference, most
recent first, then from its upstream. A document's home, or the server it is
reached through, is one more source for what a peer sends it a reference to,
asked after those that sent one (`keeps`). A peer asked for a blob it doesn't hold
fetches it in its own name and serves it from its cache (**pull-through**), so
bytes only pass the two endpoints' servers (principle 8). The hash is verified
before caching. Idle timeout per source 15 s (`BLOB_IDLE_TIMEOUT_MS`), then the
next source.

Pull-through streams (0fdb004): each chunk goes on to the requesters as soon as
it is written here, read back through `BlobWriter.read` (optional; both
built-in stores have it, a store without it serves after the commit). So the
requester's progress is real and its idle timeout fires only when bytes stop.
Requesters of one blob share one fetch (`pulls`), a failover to another source
continues where each serve stands (same hash, same bytes), and a failed fetch
ends every serve waiting on it with `not_found`. The requester checks the hash
itself. When the peer our own fetch is waiting on asks us for the same blob,
it doesn't have it either: with another source left we take that as its
`not_found`, fail over, and let it join our fetch; with none we answer
`not_found` at once, since otherwise the two would wait on each other until
the idle timeout (1054dfd, refined after a three-tab case). Longer cycles (through several servers) are only broken by that
timeout.

**Hashing.** Incremental SHA-256 (`createSha256`, `@noble/hashes`, a dependency
of `@fennsorenn/mesh`), updated chunk by chunk; injectable via
`MeshPeerConfig.hasher` (a Node host may pass `node:crypto`).

**Stores** (exported from `@fennsorenn/mesh/integration`). `BlobStore` is ranged: `stat` / `read(offset, len)` / `put` (small)
/ `writer(size, mime)` → `BlobWriter` (`write` / `commit` / `abort`). Bytes are
written as they arrive, never preallocated. `LruStore` is the exported base
(TTL per entry, default 10 min `DEFAULT_BLOB_TTL_MS`, LRU cap, `dropped()`
hook). Pluggable via `MeshPeerConfig.blobStore`.

`refer(doc, hashes)` (optional) tells the store which blobs a saved document of
this peer's home refers to: all of them, whenever they change and when the
document is loaded; none when it is gone; nothing when it is only unloaded.
`LruStore` keeps this in memory. A store that outlasts the process has to keep
the references too, since after a restart it hears of a document only once that
is loaded. Whoever deletes documents that aren't loaded has to call it with none for
them. `keepBlobs` of [mesh-storage](mesh-storage.md#blob-references) does both. A store without `refer` behaves as if
nothing referred to its blobs: they end with their lifetime, and the home doesn't
fetch what it lacks.

- `MemoryBlobStore` — default, 256 MB cap.
- `BlobObjectStore` — holds `Blob` / `File` objects (the browser keeps big
  Blobs on disk itself); `putBlob`, `blobOf`.
- A disk-backed store is the host's (vspark's backend has one).

**Limits.** `MAX_BLOB_BYTES` 4 GiB, configurable (`MeshPeerConfig.maxBlobBytes`).
A store without room throws `too_large` from `writer()`; that fetch does not
retry other sources.

**Decided (user, 2026-12-13)** (vspark `plans/project-export-import.md`): a
ranged / streaming `BlobStore`, a disk store on the server, browser blobs as
`Blob` / `File` objects (not OPFS), incremental hashing via `@noble/hashes`
(Node may use `node:crypto`), windowed flow control, a 4 GB configurable cap
with a free-space check before receiving.

**Wire.** JSON `blob_get {rid, hash, offset, window}` / `blob_more {rid, upTo}`
/ `blob_cancel {rid}` / `blob_err {rid, reason}` plus binary frames
`[u32 BE header length][JSON header {t:'blob_chunk', rid, i, n, size, mime}][payload]`
(`encodeFrame` / `decodeFrame` in `wire.ts`), 32 KB chunks (`BLOB_CHUNK_BYTES`, under the
WebRTC 64 KB message limit).

**Flow control.** The receiver grants a window of chunks (`BLOB_WINDOW_CHUNKS`
= 64, 2 MB) and re-grants credit with `blob_more` after half a window is
written, so the sender never queues the whole blob. `offset` lets a fetch
resume from where it stopped. A `blob_get` without `window` gets every chunk at
once.

**Transport SPI.** `PeerLink.sendBinary?(frame)` and
`TransportHandlers.binary?(peerId, frame)` (`transport.ts`). Implemented in the
loopback transport, `WsServerTransport` / `WsBackendTransport` (ws binary
frames, `binaryType = 'arraybuffer'`) and `WebRtcTransport` (paced by
`BinaryPacer` on `bufferedAmount`, `packages/mesh-transports/src/pacing.ts`,
export `@fennsorenn/mesh-transports/pacing`). Blob frames are not ordered
relative to JSON messages (the pacer may hold them); the blob protocol doesn't
depend on that ordering. Document values go through `sendFrame` instead (see [Wire
shapes](#wire-shapes)); both arrive at `binary`, told apart by the header's `t`.

Tests: `packages/mesh/test/blobs.test.ts` (incl. streaming, flow control,
compat, cancellation), `blobLifetime.test.ts`, `packages/mesh-transports/test/{ws,webrtc,pacing}.test.ts`.

## Client authentication (WS transport)

Every tab authenticates before it joins its server's mesh (principle 9).

- **Handshake** (`mesh-transports`): the tab sends
  `{ t: 'hello', participantId, token }`; the server answers
  `{ t: 'welcome', ...welcome() }` or closes with code **4401**
  (`UNAUTHENTICATED`). No mesh message is handled before the welcome, and the
  client announces the server as a peer only after it. `WsServerTransport`'s
  `authenticate` option is required: there is no unauthenticated mode.
- **One socket per participant.** A hello for a connected id replaces the
  older socket, closed with **4409** (`REPLACED`), and a client closed that way
  does not reconnect. **Decided (user, 2026-10-04, in vspark):** the
  participant id (`${serverPeerId}#${tabUuid}`) is new on every page load and
  never stored. It used to live in sessionStorage to survive reloads, but
  browsers copy sessionStorage into a duplicated tab, and two tabs under one id
  shared one server link (the newer tab got the older one's acks, so the older
  one's writes reverted).
- **Credentials**, enrollment and token storage are app concerns.
  `WsBackendTransport` reads the token fresh on every connect (`token()`), and
  a refused hello calls `onUnauthorized`, which the next connect waits for
  (typically: enroll again and store the new token). vspark's credentials and
  pairing codes are described in its own mesh doc.
- Servers authenticate to each other through whatever server↔server transport
  the app provides.

## Committed vs preview — the channel is the discriminator

Every user-visible edit exists in two forms and they ride two different
channels. Getting the split right is what makes gestures smooth.

| | `committed` | `preview` |
|---|---|---|
| transport | reliable | lossy |
| replica | the document itself | a **layer** shown over it, or a document of its own while nothing is saved |
| deciding peer | guarded — ack / correct / nack | none: the last write counts |
| durability | persisted by durable peers' `onCommitted` taps | never persisted; goes with its writer's link, or 60 s after it was last renewed |
| undo | one entry on the authoring peer | never logged |
| meaning | model state | an in-flight gesture |

**The channel is the discriminator — do not re-derive intent from the
payload.** The change handed to `observe()` carries its `channel` and `op`. A
change on `preview` from another peer *is* a gesture by construction, so an app
that smooths remote gestures routes exactly those into its tween and shows
everything else straight from the replica. Two things to know:

- **A snapshot carries previews that are under way**, as `layer` changes after
  the document's `upsert`. Show the first value a page gets as it is.
- **Mid-gesture, a committed value can retarget a running tween** rather than
  snap (vspark does this), because the preview channel is lossy and the last
  preview frame may never have landed.

**A preview ends with the commit that lands on it.** Without a commit it has to
be ended: `cancelPreview(id, path)` (see [Previews](#previews)).

**Previewing several fields** is one `update(id, patch, { channel: 'preview'
})`, or a `set` per field. A `set` with an empty path writes a value per field
too, unless the model has `unit: 'document'`.

## Writes that travel together (`tx`)

**Decided** (user, 2026-12-22; vspark audit P#1, option 3): multi-document
writes made inside one `peer.batch()` travel as ONE wire message, a `tx` is
checked and applied all or nothing, and the deciding peer sees the whole set
before applying or relaying anything. *(Originally peers that didn't support
`tx` got single ops; that fallback went with the `caps` negotiation when the
version check replaced it.)*

**Decided** (user, phase 3, accepted as direction): a batch goes to its home as
one message and is decided whole by it. Since 0.4 M7 a batch over documents of
several homes is one set for each home. What one home refuses doesn't take back
what another accepts, so such a batch can end half applied. On the writing peer
it is one undo step.

How it is built (in `packages/mesh/src/peer/`: `sets.ts` for sending, `incoming.ts` for
receiving; and `wire.ts`; tests in `packages/mesh/test/tx.test.ts`, `homeDecides.test.ts` and `batchFuzz.test.ts`):

- **Wire.** `TxMsg { t: 'tx', ops: OpEnvelope[] }`. Each op keeps its own
  `ack`, so every write still has its own `WriteHandle` and outcome; app code
  calls `batch` as before. A tx's guarded writes have one home,
  which decides the set whole and gives every op the same verdict.
- **No capability gate.** Every linked peer is sent `tx` messages; a link is
  only used once both sides run the same protocol and declarations (see
  [Compatibility check](#compatibility-check-version-message)).
- **What a set is** (`OpenSet` in `peer/types.ts`). A set is what one `batch` issues
  (also an undo or a redo) to the documents of one home, one incoming `tx`, or a
  single committed write, which is a set of one. `OpenBatch` holds the sets of a
  batch, its parts. Only guarded writes take part in the
  decision: those on a persisted channel, and not hydration.
  *Inferred:* layers, writes to documents that aren't saved, hydration and
  messages sent in a batch are no part of it. Where the batch is written, a
  refusal of the set neither refuses them nor rolls them back. Their
  `afterCommit` callbacks run at once.

### Sending a set (`batch`, `txScope`)

- **Holding the ops.** `batch` opens a tx scope (nested batches join the outer
  one). Writes still apply locally as they are issued. The stamped ops they send
  are held per recipient (`deliver`) and go out when the scope closes. Previews
  in a batch wait too. Messages go out at once.
- **One message per part** (`byPart`): a `tx`, or a single op if there is only
  one. An op in no set (a runtime write, say) goes along with the set of its own
  home, in the order written. If that home has no set in what the recipient gets,
  it goes in a message apart from the sets: a home that refuses a message takes
  nothing of it. Egress filters each op of a `tx` as it would filter it alone and
  drops the ops the recipient may not see.
- **Only what `fn` issues synchronously** is in the batch. A write after an
  `await` in `batch(async () => …)` is a set and an undo step of its own. mesh
  warns, once per batch, when a write is made on a persisted channel while the
  promise of a batch is pending (`warnUnbatched`). It can't tell who made the
  write, so an unrelated one can set it off.
- **Which part a write is in** (`partFor`): that of its document's home, for a new
  document the home of where it goes, for one just removed the home it had
  (`partHome`).
- **Any refusal refuses its part, at once.** *Inferred* (the spec named only tap
  failures): that covers a `validate` throw, a refused place, `denied`,
  `authority-offline`, `not-found`, and a tap throw where this peer decides
  (`failSet`):
  - every write of the part applied so far is rolled back here, newest first
    (`restoreState`, observers notified);
  - its pending acks are dropped;
  - what it queued in `txOut` is taken back out, so nothing stamped of it is
    sent;
  - every handle of it settles `rejected` with that reason.

  Later writes of the part are rejected and not applied, as is what would go below
  a document the part had created. The other parts go on. Messages that were
  already sent can't be recalled.
- **A write that belongs to no known home** (a create below a parent nobody knows,
  a change to a document that was never here) refuses the whole batch
  (`failBatch`).
- **Where this peer decides** (a server's own documents, an external API
  write):
  1. `MeshPeerConfig.commitSet(apply)` wraps the whole set, and the taps
     (persistence) run as each write applies. A host runs `apply` inside a
     store transaction (savepoints, since sets nest).
  2. A tap that throws refuses the set. The throw out of `apply` rolls back
     the host's store transaction, and `batch` catches it.
  3. When the set closes, the handles settle together (`acked` /
     `corrected`) and the undo entries are logged.
  4. Then the `afterCommit` callbacks run.

  In a batch over several homes, `commitSet` wraps all of `fn`, but a throw out of
  it refuses only the part this peer decides.
- **Where another home decides** (a tab's writes, a mounted subtree):
  1. The writes are applied optimistically, with one pending ack per op.
  2. The set goes out toward the home as one `tx`.
  3. The home acks or refuses every op of it with one verdict.
- **`fn` throws.** What it issued before the throw is committed, then the error is
  rethrown.
- **Writes issued while a set commits.**
  - Writes a tap issues to this peer's own documents while a set this peer
    decides is committing join that set, as do the removals below a removed
    document and the creates of a restore, whatever their channel. They are
    rolled back with the set and settle with it.
  - What such a tap writes to another home's documents is a part of its own
    (`OpenSet.tap`), refused with what this peer decides: the tap wrote it because
    of that (**decided**, supervising session, 2026-12-31). What the batch itself
    wrote to that home stays, also in the same document (`takeOutWrite`).
    Accepted, both go out as one set.
  - On a peer that doesn't decide the set, a tap's writes are sets of their
    own (*inferred*).
  - Writes from an `afterCommit` callback are a set of their own: the set that
    queued the callback is already in.

### Receiving a set (`handleTx` → `applySet` → `applyTx`)

The writes to documents in a `tx`, on whatever channel, are taken as a set. Its
layers are applied after it, on the documents as it leaves them. If anything
else is in it, all of it is handled op by op. A write to a document that arrives
alone takes the same path as a set of one (`handleOp` → `applySet`), except a
value for a held document on a lossy channel, which is just checked, applied and
passed on (`handleFrame`). Then:

1. *Who decides.* This is worked out before anything is applied, because a
   remove's place in the index is gone afterwards. Creates are placed in the
   containment index where their `at` puts them, so who decides them and the
   subtree grants can see where they sit. The guarded ops must share one
   decider, else the whole set is refused (`cross-home`); a sender makes a message
   per home, so this doesn't come from a batch. *Inferred:* the
   guarded ops here are the ones that carry an ack.
2. *Check.* First who wrote and who sent it (see [Signed
   writes](#signed-writes)). Then, for every op in order, the peer runs:
   - admission (grants, `admitOp`);
   - the place (see [Placement](#placement)), against the tree as the set's
     earlier ops leave it;
   - clock fields;
   - `validate` on the document the **earlier ops of the set** leave behind.
     A field edit of a document the same set creates is checked on the
     composed document. `ctx.store` shows the set's earlier ops, and
     `ctx.decides` is true only where this peer decides.
3. *Not ours to decide.* The set is passed on toward its decider
   (`hopToward`).
   - If this peer is the writer's own server and no link leads toward the
     decider, it refuses the whole set (`authority-offline`) with nothing
     applied. *Inferred; open question Q3* (see [Authority](#authority)).
   - Otherwise every op is applied optimistically and its taps run. A tap
     failure is logged: a peer that doesn't decide can't nack. The acks are
     forwarded, and what is passed on goes out as a `tx` again.
4. *Ours to decide.* The set is opened as a batch of its own (`OpenBatch`), so
   what its taps write to other homes makes parts beside it. It commits inside
   `commitSet`: each op is applied and its taps run.
   - If a tap of a guarded op (or `commitSet` itself) throws, every applied op
     is restored in reverse order and the whole set is refused with that
     reason, along with those other parts.
   - On success every op is acked (`acked` / `corrected`) and the set is
     relayed in the order it was applied. What the home wrote along with it (the
     documents a removal took, a place it set right) goes out between the ops
     it belongs to (`txHold`, each item's `queued` mark), so a document moved
     out before its parent was removed doesn't seem to go with it.

A refusal at any step (a denied op, a `validate` or tap throw, `cross-home`,
`authority-offline`) nacks every op of the set with one reason. Where a
forwarder may already hold the set, the deciding peer restates what stands for
each document (`issueCanonical`). Observers are notified once the whole set is
in (`notifyLater`). The `afterCommit` callbacks run after the set has gone out
and observers have been notified.

### Validate in a set: store, decides, afterCommit

`ValidateContext` (`collection.ts`) is `{ origin, prev, parent, decides, store,
afterCommit }`. `parent` is where the write leaves the document.

- **`store`** (`StoreView { get(rtype, id), parentOf(rtype, id), descendants(rootId,
  rtype?) }`) is
  the store as the write finds it. A check that looks up another document reads
  it here, for example whether a child's parent exists.
  - On a local write it is the replica. The earlier writes of a local set are
    already applied there.
  - In an incoming set, `get` returns the set's staged documents over the
    replica (undefined for a document the set removes). `descendants` reads
    the containment index, which includes the set's creates (placed
    provisionally) and leaves out its removes.
  - `get` returns the document without its layers (*inferred*).
  - `MeshPeer.store()` gives code outside `validate` the same view of the
    replica.

  Nothing of an incoming set is stored while it is checked. So a check that
  read only the replica (or the host's database) would refuse a set that
  creates a parent and its children together.
- **`decides`** is true where this peer decides the write. Checks that only the
  home makes test it. Corrections every peer applies don't. Snapshot documents
  are validated with `decides: false` (*inferred*).
- **`afterCommit(fn)`** runs `fn` once the write has committed on this peer
  (for a set: once all of it is in). It is dropped when the write or its set is
  refused, or when the write loses last-write-wins.
  - It also runs on a peer that doesn't decide the write, where "commit" means
    the local apply and its taps.
  - A hydration write runs it right after the apply.
  - `MeshPeer.afterCommit(fn)` does the same for code outside `validate`, such
    as a persistence tap: it queues `fn` on the set being committed, or runs
    it at once outside a set.

**Decided** (user, phase 3): `validate` only checks and corrects, and side
effects go after commit. (vspark keeps one rewrite, localizing a file path,
until documents reference blobs by hash.)

### Hooks and swallowing

Removed in phase 5: `CollectionConfig.beforeTx`, `TxOp`, `TxVerdict` and its
`swallow`, with all the plumbing that acked swallowed writes. Their last user
(in vspark) turned a delete of a mounted root into a local unlink. A mount is
now a document of the mounting peer's own home, so removing it is an ordinary
delete this peer decides, and the share's subscription ends when no mount
points at it (see [Shares and mounts](#shares-and-mounts)).

### Current behaviour worth knowing (descriptive, not decided)

- A correction is the deciding peer's own, newer write. A correction in the
  middle of a set wins over the later ops of the set on the same document — as
  it does when the ops arrive one by one.
- A `tx` that awaits a verdict and fails a check at a peer that doesn't decide
  it is dropped whole there. One without any ack is news of what was decided
  elsewhere: if it can't be taken whole, it is applied op by op, so one bad op
  doesn't cost the rest.
- On a refusal a forwarder may already have applied the creates of the set.
  The deciding peer places every create of a refused set in the containment
  index (not only those checked before the failing op), so the restated
  removal reaches every subtree subscriber.

<a id="evicting-a-subtree-meshpeerevict"></a>
## Dropping a subtree (formerly `MeshPeer.evict`)

`MeshPeer.evict`, `Replica.evict`, `AppliedChange.evicted` and `EvictMsg` were
removed in phase 4. A peer stops holding a subtree when nothing covers it any
more: an unsubscribe, a lost grant, a complete snapshot that lacks it, a
`DropMsg` from its source, or the link to its short-lived home dropping. All of
these go through one private primitive, `forgetDocs`, described under [Caches
follow their subscriptions](#caches-follow-their-subscriptions). Observers and
taps see a `remove` with `dropped: true`.

The old eviction had two known limits. The first is closed: a write from the home that
is already on its way when the subscription ends is forgotten when it has come (see [A
late write after an unsubscribe](#known-gap-late-write-after-unmount)).

The second still holds in part. A test in `shares.test.ts` that is expected to fail
(`it.fails`) shows it: "a tab that is offline as the last mount goes lets go of its copy
when it is back". A tab is disconnected while its server forgets a cache. It reconnects
after the server stopped caching it, or (*inferred* from the code, not tested) while that
cache's author is offline. The server then answers for nothing there, so those documents
are in no comparison, and the tab keeps its copy. What
[comparisons](#repair-by-comparison) change is how it ends (*inferred*): once the server has
caught up with the author again, it compares with its tabs by itself, and the tab lets
go of what isn't there. Documents whose parents have gone at the tab are compared in any
case. If the server never caches that part again, the copy stays until a drop or an
unsubscribe.

## Moving and removing subtrees

Code: `peer/removals.ts` and `peer/moves.ts`;
tests `packages/mesh/test/tree.test.ts`.

### Moves

`op: 'move'` changes only the place. The home of the tree decides it, it can be
undone, and a refusal takes back only the place (to where the home says the
document is), whatever was written to the fields since. It carries the subtree along, and with it what grants and
subscriptions cover (`beginMove`, `serveMoved`). Subscribers served the
document before and after get the move. Those that lose the subtree get a
`DropMsg` for it; those that gain it get the documents whole, with their
stamps. The mover forgets what no subscription of its own covers any more once
the home has acked (`forgetLeft`).

### Removals

**Decided** (user, 2026-12-30): removing a document removes its whole subtree on
every peer, and undo restores it from the home. This supersedes the decision of
2026-12-24 that subtree deletes stay with the app; `removeTree` is gone.

- **One write.** `remove(id)` is one op and one undo step. It takes everything
  below, of every type and channel. Only `delete` on `id` itself is needed.
- **The home expands it** (`takeBelow`), children first, including what the
  remover can't see, inside the same set: each document gets its own tombstone
  and its own tap call, so a persistence tap needs no sweep of its own. A tap
  that throws refuses all of it.
- **The writer and servers on the way** take what they hold at once
  (`applyCarried`) and put it back if the home refuses or never answers
  (`revertCarried`), except where something newer was written. News that
  arrives for these documents meanwhile is kept, see [How peers agree
  again](#how-peers-agree-again-after-refused-and-racing-writes).
- **It stops at `share` documents:** another home's content is only cached
  below them.
- **Late writes.** A create or move under a removed document is refused
  `parent-removed`. A create or field write older than the document's own
  removal is refused `removed`, any other field write to a document the home
  doesn't have `not-found`. To keep children, move them out first in the same
  batch.
- **A removal can lose.** If the document was written again since, the removal
  takes nothing: it is acked with `lost`, logs no undo step, and the remover
  gets the document as it stands.
- **Undo** sends `op: 'restore'`. The home keeps the persisted documents of the
  last `undo.keepRemoved` (default 1000) subtrees whose removal it decided, in
  memory, and brings them back as it had them, documents the remover never saw
  included. The remover shows its own copy until the answer. Documents that
  exist again by then stay as they are; the ack lists what really came back
  (`back`), and the remover hides the rest again. Documents that weren't saved
  (`runtime`) and layers stay gone until their writer sets them again. Refused
  `not-restorable` when the home no longer has the subtree, `exists` when the
  root is back, or for its place (e.g. `parent-removed`). A restore needs
  `create`.

**Parts that aren't loaded.** The home expands a removal over what it holds in memory. It
does not load the rest of a lazy subtree first: removing that is the storage's job, when
it is told of the removed document. For an undo the home asks the storage what the
removal took (`MeshLoader.removed`, `recall`), if part of the subtree wasn't loaded or
the home has the subtree no more, e.g. after a restart. Without that function, only what
is in memory comes back. [mesh-storage](mesh-storage.md#removing-and-undo) does both and
keeps removed data for a day.

### How peers agree again after refused and racing writes

A writer shows its write before the home has decided it, and others' news
arrives in between. The rule behind all of the following: once every message
has arrived, each peer holds what the home holds. Code: `withoutWrite`,
`remove` and `unpark` in `replica.ts`; the rest in `peer/`: mostly `acks.ts`, with
`removals.ts`, `places.ts` (moves that make way) and `incoming.ts` (the home).

**At the writer** (and at a server that passed the write on):

- **Taking a write back** (`revertPending`, `revertCarried` → `takeOut` →
  `withoutWrite`) removes exactly what carries the write's stamp: the whole
  document, single fields, the place or the removal. Newer writes on top stand.
  Each waiting write remembers the state it goes back to (`pre`), so `takeOut`
  takes the refused write out of those too. A new kind of waiting write needs
  its `pre` in the list there.
- **A refusal carries the home's document** with all its stamps (`value`, `v`,
  `paths`, `at`). `converge` → `takeState` replaces ours with it, whatever the
  stamps, and puts our other unanswered writes to it back on top, each now
  going back to what it was put on.
- **A refusal with nothing to show** is followed by a `drop` with
  `refused: true` (`tellIfGone`), the same whether the document is gone or the
  writer may not read it. The writer forgets the document, but keeps a
  tombstone, and any document another write of its own still waits on.
- **Unanswered moves make way** (`yieldMoves`, `yieldMovesInto`) when the
  home's news, or a write taken back, would close a loop with them, or when
  they sit below a document whose create was refused. No grant covers a
  document in a loop or below nothing, so the home's news about it would be
  refused here. They are marked `yielded` and applied again if the home accepts
  them.
- **News under an unanswered removal** (`noteUnder`) is kept with each hidden
  document (`under`) and applied if the document comes back: the removal is
  refused, or `lost`. If the home had moved a document out before the removal,
  `showSpared` shows it once the removal is acked, or hands it to another
  waiting removal that hides its new parent. Whatever else arrived below the
  removed documents goes with them (`forgetLoose`).
- **A drop for a document we wait on** is kept (`owedDrops`) and made up for
  once nothing waits (`settleOwed`), unless the home took a write of ours that
  shows the document is there.

**At a server between the writer and the home.** Every hop does what the writer
does, so a server's other tabs see the write at once and see it go again:

- **Passing on** (`passOn`): `forwardedAcks` keeps each guarded write of a
  subscriber with the state it goes back to, like `pendingAcks` (both are
  `Waiting`). A write that can't stand on what is here (its parent is gone, a
  loop) is only passed on and shown once the home takes it. So is a write to a
  document this server doesn't hold. The home may know better.
- **Only the home decides.** A document that is gone here, or below something
  that is, still belongs to the home it was in (`knownHome`, `homeKey`), or to
  the home of the parent a write names. `ack` goes only to the hop toward the
  home; subscribers get the write without it.
- **Telling the others** (`restate`): after a refusal, a correction or a
  timeout, each subscriber gets the document as it stands, or a drop. This op
  is an `upsert` with **`state`**, the stamps of its fields. It replaces what
  the receiver holds even where that is stamped newer, since that stamp may
  belong to the write that was refused. `state` is part of `MESH_PROTOCOL` 7.
- **Hidden isn't gone.** While an unanswered removal hides a document here,
  nobody is told that it is gone (`hiddenBy`, `untold`).
- **No answer** (a lost link): after two ack timeouts the write is taken back
  here too, and kept one more period for a late answer.
- **A snapshot** after a reconnect replaces what unanswered writes go back to;
  the writes stay on top until answered or timed out.

**At the home:**

- **Created again over a removal:** the home sends out the place under a new
  stamp (`placeAnew`), since peers may know different ones. Field and place
  writes newer than a removal are parked in the replica (`Replica.remove`) and
  count if the document is created again; `tellParked` then sends the whole
  document to everyone who holds it, as nobody else has those writes.
- **Writes without an ack** (to documents that aren't saved) have no verdict, so
  their writer can't tell that one was dropped. `answerUnacked` sends the
  `refused` drop for a create or move of a document the home doesn't have. It
  sends the whole document back only where the writer may have let go of it: it
  or something above it recently came back from a removal, or had a move that
  didn't hold (`shake`, `shaken`, remembered for two ack timeouts). When a
  document goes, the peers it goes at also forget what sat below it on such
  channels (`unackedBelow`). A server between the two does the same for what it
  told a writer itself.

**Tests.** "peers agree again" in `tree.test.ts` holds named cases.
`packages/mesh/test/treeFuzz.test.ts` makes seeded random edits
(creates, moves, removals, field writes, batches, undo, redo) on a server and
three tabs over links that deliver late; in every third seed the home's tap
refuses some writes. At the end all four must hold the same documents, places
and sibling order. Run it after any change here, with more seeds than the
default 40:

```
TREE_FUZZ_SEEDS=2000 pnpm exec vitest run treeFuzz                       # many
TREE_FUZZ_FROM=<seed> TREE_FUZZ_SEEDS=1 TREE_FUZZ_TRACE=1 pnpm exec vitest run treeFuzz  # one, with its steps
```

`TREE_FUZZ_STEPS` (default 90) sets the edits per seed.

`twoServers.ts` is the same for two servers: A shares a node with B, and both
have tabs. A test is a script of steps (plain data). `passedOn.test.ts` holds
the named ones, and `twoServersFuzz.test.ts` makes random ones, in every third
seed with a tab that subscribes to a part of A's home, in every fourth with
parts that B and its tabs can't see. Each seed runs twice: without layers, and
with documents that have layers and any base channel. `TWO_FUZZ_LAYERS=1` runs
only the layered ones, `0` none of them, unset both. A failure prints its
script and what was repaired: cut it down and add it to `passedOn.test.ts`.

The peers in these worlds compare what they hold after 6 ms of quiet, and the test
waits until no comparison is due. It also checks that no kept hash is out of date.
`compareAfterMs: 0` in `WorldOptions` turns this off, to see what differs without it.

- `divergences.test.ts`: scripts whose peers differ until they compare. Each has to end
  the same **and** have a repair on record, so a script that no longer diverges is
  noticed. Whether the writes cross hangs on when the links deliver, so a script is played
  again (up to 10 times) until they did; every one of these has to end the same.
- `droppedLinks.test.ts`: 100 random seeds of 60 steps, with and without layers, while
  the links are cut and restored. Before M11 about 1 in 10 ended with a difference.

```
TWO_FUZZ_SEEDS=500 TWO_FUZZ_STEPS=15 pnpm exec vitest run twoServersFuzz
TWO_FUZZ_SEEDS=150 TWO_FUZZ_DROPS=ab pnpm exec vitest run twoServersFuzz   # the servers' link drops
TWO_FUZZ_SEEDS=500 TWO_FUZZ_LAYERS=1 pnpm exec vitest run twoServersFuzz   # only with layers
```

Not covered: a third server, direct links between tabs, subscriptions to some
types only.

`batchFuzz.test.ts` makes random batches over two homes, by both servers and a
tab, with refusals, undo and redo, on a clock the test steps. It checks that each
home takes all of its part or nothing, and that all peers end up the same:

```
BATCH_FUZZ_FROM=2001 BATCH_FUZZ_SEEDS=500 BATCH_FUZZ_STEPS=25 pnpm exec vitest run batchFuzz
```

A batch that crosses the refusal of what it is below leaves peers different until they
compare. The seeds that showed it run with the default ones (`KNOWN`, `KNOWN_TAPS`),
unless `BATCH_FUZZ_FROM` is set.

**Two cases that comparing doesn't cover**, as they aren't differences between peers:

- **The id was taken meanwhile** (`idTaken`). A tab removes document `d`, then creates
  one of another type with the same id in another home. If the home refuses the removal,
  `d` is not taken back here: that is logged as `id-in-use`, `d` is forgotten, and the
  acks arrive as usual. The same holds for a refused set and for the state a home sends.
  While a peer remembers that it removed a document of its own home, it takes no other
  home's word on that id (`ownsAgainst`); only a tab's own server may say something.
- **An unsaved document removed in a batch that was refused already** is gone either way,
  since it is no part of what the home decides. What sits below it goes along.

### Repair by comparison

<a id="repair-by-comparison-wip"></a>
0.4, phase M11, on `dev`. Code: `repair.ts` (`Repair`: when
to compare, what to send again), `peer/comparing.ts` (what it needs of the peer),
`digest` in `replica.ts` (the hashes). Tests: `repair.test.ts`, and the random ones
[above](#how-peers-agree-again-after-refused-and-racing-writes).

A message can be lost with a link, or cross the refusal of the write it was about. What
it left behind would stay different until the next write. So the source of a
subscription and its subscriber compare hashes, and only what differs is sent again.

**When:**

- **A link comes back.** The subscriber says in its `sub` that it still holds documents
  (`have`), and gets a hash instead of a snapshot.
- **A server has caught up** with a home over a new subscription: it compares with all
  its subscribers, who may have asked before (`caughtUp`).
- **Documents changed and then were quiet** for `compareAfterMs` (default 2000). Nothing
  is sent while nothing changes. The source starts. The subscriber asks (`sum_ask`) only
  if it changed something and the source didn't compare by itself.

`compareAfterMs: 0` compares only when a link comes back.

**Quiet is judged per document.** What changed a moment ago is left out (`except`), as
what is on its way would look like a difference. So a value that streams doesn't keep the
others from being compared. What was left out is compared later. The source names only
documents the subscriber gets: `except` must not tell of others. After a reconnect nothing
is left out, since nothing sent before is still on its way.

**Messages** (`wire.ts`):

1. `sum`, from the source: one hash for the subscription, the scopes it answers for
   completely, and what it left out. Is the subscriber's hash the same, that is all.
   Has the subscriber a write to one of the documents on its way, it answers `sum_ask`
   with those in `except` instead, and they are compared later.
2. `sums`, from the subscriber: the hash of each document it holds there. An empty one
   asks for the document in any case (a write of the subscriber to it is unanswered).
3. `sub_ok` with `compared: { gone }`, from the source: a snapshot of only the documents
   that differ, and the ids it doesn't have. What is in neither is the same on both sides.

**What the hash covers.** Stamps, which stand for the values: of the document, its
fields, its place and its layer values, plus type, id, parent, order and base channel.
Marks of cleared values are left out, as not every peer has them, and so are `local`
channels. The hash is kept per document until the document next changes (`touch`), and per
layer, so that each subscriber's hash holds only what it may see. They are added up
(`addHash`), so the order doesn't matter. A change to a document in the replica has to go
through `touch`, or the kept hash is out of date.

**Taking the answer** (`handleSubOk`). The source's state of a document replaces ours in
place (`takeState`), without a drop first, so observers see only real changes. What
changed here since `sums` went out stays, and is compared later. Documents that sit below
nothing (`isLoose`, `loose`) are always among those the subscriber names: the source sends
where they are, or that they are gone.

**Unsaved values.** Nobody answers for these, so their writer can't know that one got lost.
Values, clears and documents that this peer or its tabs wrote and the source lacks are
sent again **once** per link (`once`, `layerOnce`, `sendOnce`, `sendAgain`). If a later
comparison finds them missing still, the source's state counts, and they go. So a
**preview that is refused** gets no answer, and goes with the next comparison. With
`compareAfterMs: 0` there is none on a live link, so a peer that sent something again
asks for one right after it (`sum_ask`).

Saved writes keep their acks and timeouts, and the home decides.

**If it doesn't help.** Something may be in the way, such as an unanswered removal of the
parent. The same state of a document is sent up to three times without an extra wait, one
quiet time apart. Then the wait doubles each time, up to 5 minutes. From the 7th time it
counts as `stuck`. It is still tried.

**What was found** is in `peer.comparisons`:

| Field | What it counts |
|---|---|
| `compared`, `unequal` | hashes compared as a subscriber, and how many differed |
| `sent`, `taken` | documents sent again to a subscriber, and taken from a source |
| `stuck` | documents that stayed different after 7 tries |
| `due` | is a comparison still to come? Tests wait for `false` |
| `last` | the last 200 repairs: peer, direction, id, what differed (`whatDiffers`), `back` if a link had come back |

Each repair is also logged with `console.debug` (`[mesh] repair: …`).

**Limits:**

- Only what the source answers for completely is compared (`completeScopes`). On a
  reconnect it sends a full snapshot if anything it would send lies outside
  (`answersWhole`), such as the cache of a home that is offline.
- Subscriptions to a [unit](#units) get a full snapshot on a reconnect, too. On a live link
  they are compared like others.
- [Sibling links](#sibling-links-tabs-of-one-server) aren't compared.

## Data shapes

### Document collection

```ts
@model('node', { parents: ['home', 'node'] })
class Node {
  @field('uuid') id!: string;
  @field('string') name!: string;
}
const nodes = mesh.collection(Node); // Node is listed in `models`

nodes.create({ id, name }, { parent: { rtype: 'home', id: 'srv' } });
nodes.move(id, { after: otherId });
nodes.update(id, { name: 'new' });
nodes.remove(id);
nodes.observe('**', (change) => console.log(change));

// React hooks
const node = useMeshDoc(nodes, id);
const tree = useMeshSubtree(nodes, rootId);
const [pos, setPos] = useMeshValue(nodes, id, 'transform.position');
```

### Stream collection

A type with only the preview channel (`channels: ['preview']`) is never saved.
Create the document once, under the node it is about and with an id of its own,
then write each frame whole:

```ts
frames.create({ id: 'pose:n1', … }, { parent: { rtype: 'node', id: 'n1' } });
frames.set('pose:n1', '', frame);   // replaces the last one; may get lost
```

The latest frame is held, so a late subscriber gets it with its snapshot. It
goes when its writer's link drops, or 60 s after it was last renewed.

## Registering a type

**Failures that don't announce themselves:**

- A type a client never subscribes to stays empty: the panel
  renders nothing, not an error.
- A tab's create that names no parent goes under the tab's own home: it works,
  and is gone when the tab disconnects. Leave `home` out of `parents` for a
  type that must sit under something else, so such a create is refused.

A type declared on only one peer does announce itself: the peers don't talk (see
[Compatibility check](#compatibility-check-version-message)). Change `modelsVersion`
when a value's meaning or a check changes in a way another peer relies on.

**Gate it** with a test asserting the collection exists after init, a
committed write reaches storage, and the containment parent is what you
intended. Those three catch every wiring break above; behaviour tests do not.

### Model classes

A type is a class with standard decorators (`src/model.ts`; original plan:
[class-models.md](../plans/class-models.md)). **Decided** (user, 2026-12-31):
classes only, the `ModelDecl` record form is gone from `models`. The decorators only
attach metadata (`Symbol.metadata`, shimmed by `model.ts` where the runtime lacks
it); `modelOf(cls)` compiles a class to the `ModelDecl` the mesh works with. Tests:
`model.test.ts`, `models.test.ts`.

- `@model(rtype, { lazy?, channels?, unit?, parents?, ordered?, abstract? })` on the class; `@field(kind)` on each
  stored field, with a storage hint (`'string' | 'number' | 'boolean' |
  'uuid' | 'json' | 'timestamp'`) kept in `ModelDecl.fields` for storage
  adapters; `@clockField()` for `clockFields`; `@wire({ precision?, mode?,
  keepOrder? })` for how its values are sent (see [Wire shapes](#wire-shapes)).
- Statics `validate`, `reads`, `mountOf`, `load` become the matching
  `ModelDecl` entries. They receive the document's fields
  (`ModelFields<T>`), never instances. `reads`, `load` and `lazy` drive lazy
  loading (below).
- **One peer's additions (decided**, user, 2026-12-31). A subclass *without* its
  own `@model` is the same type, refined on the peer that lists it in place of
  the shared class: shared code declares `Scene`, a backend lists `SceneStore
  extends Scene` with a `validate`. It isn't in the declaration hash. A
  `validate` replaces the inherited one; call `super.validate(doc, ctx)` to keep
  it. `load`, `reads` and `instances` may be added the same way (*inferred*).
  Fields and `mountOf` may not (it throws), since other peers have to know
  them. `peer.collection(Scene)` gives that type's collection, whichever of the
  two is listed.
- **An app's own annotations.** An app's decorator can put its metadata under a
  key of its own (a symbol) in `context.metadata`, and reads it back with
  `metadataOf(cls)`, inherited ones included. The mesh ignores it and it isn't in
  the hash.
- **Instances (optional).** With `static instances = true` on the class, or
  the peer's `instances: true`, reads (`get`, `all`, `children`, `subtree`,
  observer payloads) return instances of the class, made from the replica's
  plain documents and kept per composed document (the same object until the
  document changes). Writes given an instance store its declared fields as a
  plain object; assigning to an instance writes nothing. Replicas, taps and
  checks only ever hold plain objects. Reads are typed as instances only with
  the static flag (TypeScript sees it); otherwise they are typed as the
  fields, which instances also have. **Decided** (user, 2026-12-25):
  configurable, vspark keeps plain objects for now.

### Models that extend each other

A subclass *with* its own `@model('name')` is another type (0.4 decision 8).
Tests: `inheritance.test.ts`.

- It inherits fields, options and statics. `abstract` is not inherited.
- A document's type is the class it was created as, for good. It has one
  entry, in the replica of its own type. The collection of a base
  (`Collection.members`) reads its own documents and those of every type below
  it: `get`, `all`, `children`, `subtree`, `observe`, `onCommitted`, `load`.
  `change.rtype` tells which type a document is.
- A write through any of these collections goes to the document's own type:
  one op, one undo step, checked by that type's `validate`. `create` makes a
  document of the collection's own type; given an instance of a model class, of
  that class's type, which has to extend the collection's.
- **Abstract (decided**, user, 2026-12-31): `@model('name', { abstract: true })`
  has no documents of its own; every peer refuses one (`abstract: …`). Without
  it a base can have its own.
- A base that isn't listed in `models` is declared along with what extends it.
- Type names elsewhere are exact (*inferred*): `parents`, grants and
  subscriptions that name a base don't cover the types that extend it.
- A base's `onCommitted` also gets the subclasses' documents, so a store that
  taps every collection must tap one or the other, or check `change.rtype`.

### Three constraints on the doc shape

- **A list of things is a keyed map, never an array.** An array field is ONE
  path, so two peers editing different elements write the same path and LWW
  throws one edit away whole. Key by id and each element is its own path
  (`lanes.<laneId>.keyframes.<kfId>`). An element is deleted
  with `removeKey(id, path('lanes', laneId))`, and a map has no order, so order
  must come from the data or a field.
- **Ids are globally unique across rtypes** (`id-in-use`). A companion document
  needs an id of its own; don't reuse its parent's.
- **Parent and sibling order are not fields.** The mesh keeps them (see
  [Placement](#placement)); a move writes one place, so concurrent moves
  converge without renumbering siblings.

## Runtime state: the `runtime` channel

State that is not a document edit and never touches storage (graph-driven
overrides, published data fields, server status) goes on `runtime`: sent
reliably, held by everyone who may read it, so a client that connects an hour
later sees the current value. Nobody acks it and it is not undoable, which
keeps frequent writes off the authoring peer's undo stack. It goes when its
writer's link drops and comes back with it (see [What ends with its
writer](#what-ends-with-its-writer)). For state that is to stay, declare a channel
with `endsWithWriter: false`.

- **An override of a document's field is a layer** on that document. Two writers
  of different fields don't clobber each other, and `removeKey` with the channel
  clears it.
- **State with no document to lie on is a document of its own**, created on
  `runtime`. Put it below the entity it describes (where there is one), so
  subtree grants route it. A clear is a `remove`.
- State about another home's documents that only the writer's side shows goes in
  the writer's own tree (see [Runtime patches in the writer's
  tree](#runtime-patches-in-the-writers-tree)).

**One-shot commands are the counter-example.** They are events, so they go to a
[mailbox](#mailboxes), which each subscriber takes them from once.

## Write outcomes are visible

A committed write is optimistic — the value is in the replica and on screen
before the deciding peer has agreed to it — and a refusal makes the peer
restore the pre-write state. So a rejected edit reads as a field reverting on
its own, which is indistinguishable from a bug. Route all outcomes to one
feedback place, which is what `onOutcome` is for:

```ts
const off = peer.onOutcome((outcome, write) => …);
//   outcome: ReportedOutcome = rejected (reason, current?) | reverted | corrected (value)
//   write: WriteInfo = { rtype, id, path?, op, channel, mailbox?, replay?: 'undo' | 'redo' }
```

- **Told of** every write of this peer's own that ends refused, reverted (no
  answer in time) or corrected, whether that was decided here or at its home.
  Never of `acked` or `unguarded`: an accepted write says nothing.
- **A write to a layer** is not decided by the home. Its outcome is `unguarded`, or
  `rejected` at once where the writer has no right to it (`denied`), `validate`
  throws or the document is gone (`not-found`).
- **`op`** is `upsert`, `patch`, `move`, `remove`, `restore` and `unsave` (an undone
  removal and save) or `send`. `path` is there if one field was written.
- **Each write of a refused set** is reported. A removal is reported once, not for
  what it takes along.
- **Mailboxes:** a refused `send` is reported with `op: 'send'`, the message's type
  and id, and `mailbox`. A `request` isn't: its caller gets the outcome.
- **Undo and redo:** `replay` says which. See [Undo / redo](#undo--redo-per-peer).
- **Without an observer**, refused and reverted writes are logged with
  `console.error`, corrected ones are not: `[mesh] write refused: bad name (patch
  doc 'd' name)`, with `undo` or `redo` in place of `write` for those.
- **`quiet: true`** on a write leaves it out of both, for a caller that looks at
  `ack` itself. `WriteOpts`, `move`, `save`, `mailboxes.create` and a mailbox's
  `send` take it.
- **A callback that throws** is logged and stops no other.

Code: `reportOutcome`, `watch`, `infoOf` in `peer/sets.ts`. Tests:
`packages/mesh/test/outcomes.test.ts`. A new way to refuse a write before it
reaches `localWrite` has to go through `refuseWrite`, or nobody hears of it.

## Lazy loading

A model declared `lazy` is a load boundary on a peer that loads: one with
`createMeshPeer({ loader })` or a model with a static `load`. Other peers
subscribe what they read, by [unit](#units). It replaces the
residency this repo had before 4f4fa8b. **Decided** design points (user,
2026-12-24) and what was inferred while building:
[plans/lazy-types.md](../plans/lazy-types.md).

- **Units.** A type counts as loaded on demand when it is lazy or when any chain
  of its declared `parents` reaches a lazy type. A non-lazy document below a
  lazy one loads with its nearest lazy ancestor. Requests are
  `{ rtype, id, scope: 'node' | 'subtree' }`; a model's `load` answers first,
  `undefined` hands over to the peer's loader, `null` means absent. Loaders put
  documents with `put` / `putTombstone`.
- **Triggers.** A `get` miss starts a `'node'` load (observers hear when it
  arrives; `isLoading(id)`, `await collection.load(id)`); `children` /
  `subtree` of an incomplete node start a `'subtree'` load. A write this peer
  decides — local or incoming — waits for its document, the parent it names and
  its type's declared `reads`; incoming sets from one sender keep their order.
  A rooted subscription waits for the documents of its types below its root
  (`loadTypes`, or a `'subtree'` load without it): `sub_wait`,
  then the snapshot; `sub_err` `'load-failed'` if the load fails. A rootless
  one is served from memory.
- **Where nothing is lazy**, lazy loading is off even with a loader
  (`peer.lazy.active` is false): everything is in memory and nothing waits.
- **While a set is open**, no load starts and nothing is unloaded. A load asked for
  then starts right after: the set may still be refused, and a storage that takes part
  in its transaction would answer with what it wrote.
- **Later writes stay behind.** While a local write waits, later ones about the same
  document go behind it, as do those that name it as parent or sibling
  (`writesWaiting`). A write that still waits when the peer is closed is refused
  `closed`: its storage may be closed too.
- **Checks.** On a write this peer decides, the `StoreView` given to
  `validate` throws on a `get` or `parentOf` of something not loaded and on `descendants`
  below a node that is not complete; the write is refused `'incomplete'`. A
  write whose load failed is refused `'load-failed'`.
- **Completeness.** A node is complete after a `'subtree'` load or
  `peer.lazy.markComplete(ids)`; snapshots are marked complete only for a
  subscription root of whose types everything is in memory (and participants' homes).
  A node can be complete for some types only (`isCompleteFor`, after `loadTypes`). Moving an incomplete
  subtree makes its new ancestors incomplete.
- **Unloading.** `peer.lazy.unload(ref)` or the `unloadIdleMs` sweep drops a
  unit's whole subtree when nothing holds any of it (incoming subscriptions,
  pending writes, `peer.lazy.retain(ref)`, local observers other than `'**'`,
  a busy mailbox, layers or documents that aren't saved),
  without taps, tombstones or messages; its ancestors become incomplete;
  `onUnload` fires. Copies of another home's documents are never unloaded:
  nothing would bring them back.
- **Removals** don't load what they remove (see [Removals](#removals)).

## Storage adapters

**Status:** implemented (0.4, M9), on `dev`.

`@fennsorenn/mesh-storage` is an optional package outside the core, for peers that store
their tree in SQLite or PostgreSQL: one JSON table (`/json`) or a table per type
(`/typed`). How to use it, its tables and its decisions:
[mesh-storage.md](mesh-storage.md).

### What the core offers a storage

Any storage can use this, not only that package. `AppliedChange` is
exported from the root, the rest from `@fennsorenn/mesh/integration`. Tests:
`packages/mesh/test/storageSeam.test.ts`.

**What it is told**, through `onCommitted` (`AppliedChange`; `forTaps` in `peer/writes.ts`):

| On a change that leaves the document | |
|---|---|
| `doc`, `place`, `mountedAt` | as they stand, to store and give back to `put` |
| `stamps` | all stamps, `{ v, paths }`, as `put` takes them. `v` beside it is the stamp of this change alone |
| `cached` | it is a copy of another home's document, or of one whose home isn't known |
| `share` | the share such a copy is under, if any. A tab's own document is under none |

| On a `remove` | Store |
|---|---|
| neither of the flags below | a tombstone, with `v` and `ancestors`. `removal` (`{ id, v }`) names the removed document it went with; what was below comes first, each by itself |
| `cached` | nothing; delete the copy |
| `dropped` | nothing; this peer holds it no more, or its save was undone |
| `tombstoneCleared` | nothing; delete the tombstone |

- **What a server writes into another home's documents** is told once that home has it,
  not when it is written (`tellStanding`). If the write is taken back, the document is
  told as it stands then, or as removed: another change may have been told together with
  it.
- **A document put before what it is in** is told again once its home is known.

**What it is asked** (`MeshLoader`, the peer's `loader`; all but `load` optional):

| | Asked when |
|---|---|
| `load({ rtype, id, scope })` | a unit or a subtree is needed; see [Lazy loading](#lazy-loading) |
| `loadTypes(root, types)` | a rooted subscription names types: only those documents, with the path up to `root` |
| `siblings(parent, at, except)` | a document goes below a parent whose children aren't all loaded: the stored ones next to that place (see [Placement](#placement)) |
| `removed(ref, v)` | an undo wants what a removal took: the document first, parents before children (see [Removals](#removals)) |

`siblings` and `removed` may answer at once or with a promise, which the write waits for.

**Beside those:** `commitSet` for the transaction of a set (see [Sending a
set](#sending-a-set-batch-txscope)), `mailStore` (see [Mailboxes](#storage)),
`BlobStore.refer` (see [Blobs](#blobs)), `peer.types()` (the declared types that have
documents, built-in ones included), `peer.mountsOf(shareId)`, and
`peer.lazy.affected(rtype)`: is the type loaded on demand here? If not, its documents
have to be put at the start.

## Not in the code since 4f4fa8b

These were in this repo's `dev` (c02a378) and are kept in git history there.
4f4fa8b did not carry them over:

- **Residency** (server-side on-demand loading and idle eviction of
  containment subtrees, `residency.ts`) — conflicts with the home deciding;
  replaced by per-type lazy loading
  ([plans/on-demand-loading.md](../plans/on-demand-loading.md), superseded by
  [plans/lazy-types.md](../plans/lazy-types.md)).
- **Revision history** (`history.ts`, opt-in per collection) — deferred; no
  vspark need ([plans/versioning.md](../plans/versioning.md)).
- **TURN detection** (`PeerLink.info()`) and bulk `prefer: 'direct'` —
  deferred. Sibling links themselves are back since 50a58b0 (see
  [Sibling links](#sibling-links-tabs-of-one-server)).
- **This repo's own blob transfer** (`BlobStore` over the then `control` channel) — vspark's is
  taken instead; caller cancellation was ported onto it.
- **The preview bench** (`bench/preview.bench.ts`) — stale.

`delegateGrants: false` and the public `grants.batch(fn)` from dev were
ported (**Decided:** user, 2026-12-25 — port them because rpg_manager uses
both).

## vspark integration

vspark is the first consumer and where this design was built. Its own
`dev-notes/modules/mesh.md` keeps the wiring: backend bindings
(`packages/backend/src/mesh/index.ts`: per-rtype bindings, SQLite hydration via
`put` / `putTombstone`, persistence taps, `mesh_tombstones`, `mesh_shares`,
`mesh_cache`, `commitSet` savepoints, the guards on tab writes), its models
(`@vspark/shared/models`: where each type hangs, `MODELS_VERSION`), tab
authentication (credentials, pairing code, trusted networks), the frontend tab
peer and per-type hooks, the preview smoother, collab scenes and object shares
as grants and mounts, runtime and status collections, and its migration
history. Its plans: `mesh-home-tree.md` (the redesign, phases 0–6) and
`mesh-standalone-switch.md` (moving vspark onto this repo). Older plans that
produced the design: `permissioned-sync-mesh.md`, `mesh-sync-refactor.md` (§8
is the original interface), `mesh-native-undo.md`, `mesh-store-surface.md`,
`mesh-sole-channel.md`.

## Key files

- `packages/mesh/src/index.ts`, `integration.ts` — the two entries, see [What the
  package exports](#what-the-package-exports).
- `packages/mesh/src/peer.ts` — `MeshPeer`, the front.
- `packages/mesh/src/peer/` — what it does, a file for each part, see [Inside a
  peer](#inside-a-peer-the-parts). `types.ts` has `MeshPeerConfig` and `MeshStatus`.
- `packages/mesh/src/collection.ts` — `Collection`, `ModelDecl`,
  `ValidateContext`, `StoreView`, write API, `WriteInfo`, `ReportedOutcome`.
- `packages/mesh/src/replica.ts` — LWW storage, layers, `forget`.
- `packages/mesh/src/repair.ts` — `Repair`, `ComparisonStats`: comparing and repairing.
- `packages/mesh/src/grants.ts` — `GrantStore`, `grantOverlapsSubscription`,
  `applyChains`.
- `packages/mesh/src/units.ts` — `Units`: which units reading holds, and how
  long; `lazy.ts` — loading and unloading, `MeshLoader`.
- `packages/mesh/src/mailbox.ts` — `Mailboxes`: queues, positions, both ends of
  a mailbox; `MailRelay`, `MailStore`.
- `packages/mesh/src/home.ts`, `share.ts`, `grant.ts` — the built-in `home`, `share` and `grant`
  document types.
- `packages/mesh/src/channels.ts` — `defineChannel`, the built-in channels,
  `LayerOrder`.
- `packages/mesh/src/blobs.ts` — `BlobService`, stores, `EnsureOptions`.
- `packages/mesh/src/sync.ts`, `containment.ts` (`Place`, `TreeApi`),
  `fracIndex.ts` — core model.
- `packages/mesh/src/parentSlot.ts` — `parentOf`, `withParent`, `handOut`, `withoutParents`.
- `packages/mesh/src/shapes.ts` — `Shapes`, `WireOptions`, `roundFloats`.
- `packages/mesh/src/wire.ts`, `transport.ts`, `loopback.ts` — protocol
  (`MESH_PROTOCOL`, `encodeFrame`), SPI, test transport.
- `packages/mesh-react/src/index.ts` — hooks.
- `packages/mesh-transports/src/` — `wsServer.ts`, `wsClient.ts`, `webrtc.ts`,
  `browser.ts` (`browserTransports`), `pacing.ts` (`BinaryPacer`).
