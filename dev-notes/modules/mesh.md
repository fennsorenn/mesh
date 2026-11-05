# Mesh — Replicated Store (`@fennsorenn/mesh`, `-react`, `-transports`)

**Status:** implemented. Extracted from vspark (`dev` @ 936e1b9), where it is the
only client↔server channel; see [vspark integration (historical)](#vspark-integration-historical).
Tests: `packages/mesh/test/` (core), `packages/mesh-transports/test/` (WS pair,
WebRTC with a fake `RTCPeerConnection`).

A **schema-agnostic in-memory replicated store** with a symmetric read/write API
on every peer (browser tab or server), HLC last-write-wins convergence per path,
whitelist grants with projection at one egress point, and an authority-driven
ack lifecycle. No durability in the package: durable peers hydrate from their
own storage (`put` / `putTombstone`) and persist through `onCommitted` taps.

Related modules: [mesh-svelte](mesh-svelte.md) (Svelte 5 bindings).

## Core principles

These are prescriptive (decided by the user while building vspark): they
constrain what may be built, and reversing one needs the user's agreement.
Everything else describes how the code behaves and may change. Examples below
come from vspark, the first consumer.

### 1. Sync the inputs, derive the outputs

Stream only what cannot be computed — external sensor data, for instance.
Anything derivable from documents is derived locally, on every peer, from the
same inputs.

Worked example: animation playback does **not** stream evaluated transforms. The
clip document and the playback state (`state`, `startEpoch`, `speed`) sync;
every peer derives the playhead from `startEpoch` against the wall clock (see
[Clock fields](#clock-fields)). A "peer that can't evaluate" is a peer that is
missing an input — widen its grant, never reintroduce the stream.

### 2. A document has exactly one truth

Never deliberately different between clients. A document's content is the same
everywhere, whoever is asking. It may be in flight, or divided across documents
— it is never per-client.

If a client needs a diverging view, it takes a **local copy**, or writes a
**local patch document merged at render time**. It does not rewrite the shared
document's fields for itself. Per-peer relationships ("this tree is mounted into
that project") belong *beside* the documents, never inside them.

### 3. Mounting is rendering, not merging

A shared tree stays whole and unmodified — the owner's ids, the owner's parent
links. It is **not** spliced into the receiver's tree. Where a receiver needs to
show it inside its own tree, it holds a container node and the renderer walks
into the foreign tree at that point. The mesh transports trees; it does not merge
them.

(In vspark this applies to read-only placed objects. Co-edited "collab scenes"
deliberately do not take this shape: they are opened, not nested, under a one-way
RUCD grant from the author.)

### 4. A mount is not a reconnect

Two distinct operations, and they must not be inferred from each other:

- **Reconnect** — peers with shared history, comparable clocks. Reconcile
  normally through last-write-wins.
- **Mount** — no shared history with the incoming tree. The mount records its
  own timestamp as **local metadata**, and reconciliation compares against
  `max(document write stamp, mount stamp)`.

Without this, mounting a tree whose ids you once deleted lets your tombstones
out-stamp the author's live documents and the mount lands empty.

**The mount stamp goes beside the document, never on it.** Re-stamping incoming
documents would violate principle 2. Keeping it beside the document means
nothing can leak back to the author (no receiver-authored stamps to re-publish,
no wrong undo stack), and it expires by itself: once a document's own write stamp
passes the mount stamp, `max` is the write stamp and ordinary LWW resumes.

The mount must be an **explicit act** — a dropped socket and a fresh mount look
alike at the transport level.

**Implemented** as `MeshPeer.mount(rootId, v?)` / `unmount(rootId)`.
`Collection.applyOp` raises an incoming op's stamp to the mount stamp when the
document is in a mounted scope, on the way IN only — what the peer relays onward
still carries the origin's stamp. Two details:

- The scope is resolved from the containment index **and from the parent the
  incoming document declares** — the receiver deleted this subtree, so the index
  forgetting it is exactly what happened.
- Re-mounting moves the stamp forward, deliberately: delete-then-mount is a
  request for the tree to come back.

### 5. An external API writes THROUGH the mesh

A server's public API (REST etc.) for outside callers stays, but a write
endpoint is a thin adapter: validate, then write the collection exactly as a
client would. It does not touch storage directly and does not broadcast on its
own — persistence and fan-out fall out of the mesh write. Such writes are
authored by the server peer, so they land on no client's undo stack, which is
correct: undo belongs to the peer that made the edit.

### 6. Seed at create

"Set this only if nobody has set it" is a read-then-write, and LWW cannot protect
the gap. Defaults are written **when the document is created**. Backfilling a
field onto old documents is an ordinary update with a **single owning writer**.

### 7. The mesh is the only client↔server channel

The mesh abstracts shared-state handling entirely, so any other data stream
between the app's clients and servers is a failure to use it. **A reason not to
use the mesh is evidence of a missing mesh feature** — build the feature, don't
route around it. Only traffic with outside services stays off the mesh; what
they produce becomes mesh documents. New channel types are allowed when genuinely
needed, but the lossy `preview` channel already exists for high-frequency data.

### 8. Every subscription takes the most direct path

A subscription is served over a direct link between the two participants when
one can be established (browser↔browser, browser↔remote server,
server↔server). Server hops are a **fallback only**.

- Relays are limited to the two endpoints' own servers (each client already
  trusts its own server as its grant source of truth, so relayed traffic is not
  end-to-end encrypted). A third server is never a relay.
- A co-located server counts as direct.
- Persisting servers subscribe to what they persist like any other participant.
- When several subscribers sit behind one next hop, the op is sent once.
- Sibling tabs (same server) link **lazily and by cost**: only once the server
  relays a stream between them and the relay round trip is worth avoiding. In
  vspark the servers are local and per user, so a sibling hop is ~1 ms and the
  gate never opens; with a remote server (a public rendezvous) every relayed
  message pays two internet legs, and siblings link. See
  [Sibling links](#sibling-links).

### 9. Authenticated participants, whitelist grants

- Every participant authenticates; an unauthenticated connection is refused at
  the handshake.
- Grants are a whitelist with no deny rules, granular to grantee (down to one
  tab) × rtype × entity × path prefix × right. Read grants may be field-level;
  every outgoing message is projected through the recipient's grants at one
  egress point, and a peer with a partial view never overwrites what it cannot
  see.
- Nothing is reachable without a grant, and nothing stands in for one: no
  collection-declared rights or exempt recipients. Even a server's own tabs get
  their rights as (permissive) grants.
- Grants for a direct link are delivered by the brokering server at link setup.
- Secrets are a grant pattern (own rtype, write-only, never granted to remote
  peers, encrypted at rest), not a separate channel.

## Architecture overview

### Packages

**`@fennsorenn/mesh`** — core replicated store (no framework, no IO, no DB):
- `MeshPeer` (`peer.ts`) — identity, transport registry, subscriptions, grants,
  authority, acks, undo/redo, rosters/signaling, clock sync.
- `Collection<T>` (`collection.ts`) — typed id-keyed store with a parent-child
  hierarchy, channel-tagged writes, read/write API, observe taps.
- `Replica` (`replica.ts`) — per-path HLC LWW storage, tombstones, ephemeral
  overlays with a composed-read cache, snapshot + apply.
- `ChannelRegistry` (`channels.ts`) — named delivery channels; four built in.
- `GrantStore` + pure projection functions (`grants.ts`) — see [Grants](#grants).
- Core sync model (`sync.ts`): `HLC`/`compareHLC`, participant ids
  (`makeClientParticipantId`, `participantServer`), dotted-path addressing
  (`makeKey`/`parseKey`), `Grant`/`Subscription` and their matchers, clock-offset
  helpers. `ContainmentIndex` (`containment.ts`), fractional order keys
  (`fracIndex.ts`: `keyBetween`, `keyAfter`, `keyBefore`, `keysBetween`).
- Sibling links (`siblings.ts`): `SiblingPairs` (server: which of its tabs
  should link), `DirectRoutes` (tab: which links carry traffic). See
  [Sibling links](#sibling-links).
- Blob transfer (`blobs.ts`): `BlobStore`, content-addressed chunked
  fetch over `control`. See [Blob transfer](#blob-transfer).
- Transport SPI (`transport.ts`; optional `PeerLink.info?(): { relayed? }`
  reports a TURN-relayed path), wire protocol (`wire.ts`), loopback transport
  for tests (`loopback.ts`; `LoopbackOptions.delayMs` injects one-way latency,
  `info` fakes `PeerLink.info`).

**`@fennsorenn/mesh-react`** — React hooks (`useSyncExternalStore`), all in
`packages/mesh-react/src/index.ts`:
- `MeshProvider`, `useMesh()`, `useCollection(rtype)`.
- `useMeshDoc(collection, id)` — one document (overlay-aware).
- `useMeshSubtree`, `useMeshChildren`, `useMeshAll`.
- `useMeshValue(collection, id, path)` — `[value, setValue]`.
- `useMeshSelector(collection, selector, compute, opts?)` — the core helper;
  serves a referentially stable derived value; `opts.skip(change)` ignores
  changes the value does not depend on.
- `useMeshField(collection, id, path, fallback, opts)` — bind one control to one
  field: draft while editing, throttled `preview` writes (default 33ms), one
  commit on release; `livePreview: false` keeps the draft local until commit.
- `useMeshStatus(peer)`, `useCanWrite(peer, collection)`, `useMeshCanWrite(collection)`.

**`@fennsorenn/mesh-transports`**:
- `WsServerTransport` (`./wsServer`) — server side of the client socket:
  authenticated hello handshake, participant id `${serverPeerId}#${tabUuid}`.
- `WsBackendTransport` (`./wsClient`) — browser side, auto-reconnect, offline
  write gating; sends the token in each hello and calls `onUnauthorized` on
  close code 4401.
- `WebRtcTransport` (`./webrtc`) — tab↔tab direct links, dialing from the core
  roster; `info()` reports TURN; see [Direct links](#direct-links-tabs).
- `browserTransports(opts)` (`./browser`) — a tab's transports in one call:
  `WsBackendTransport`, plus `WebRtcTransport` when `RTCPeerConnection` exists
  (`iceServers` from the server's welcome info; `webrtc: false` opts out).
- Server↔server transports are app-provided (vspark wraps its own WebRTC mesh).

### Core invariants

**One retained channel per collection.** Retained = what the replica stores,
snapshots serialize, acks guard, durable peers persist. Ephemeral channels are
transient per-key overlays (never snapshotted, acked or persisted).

**Subscribing to ephemeral auto-includes retained.** Preview subscribers always
also get the base state.

**Channels are delivery semantics, not data layers.** A channel declares
reliability, HLC stamping, retention and ack requirements. Composing several
sources into one value happens via app conventions on sub-paths, not channels.
But the channel a write arrived on *is* the authoritative statement of what the
write means — see [Committed vs preview](#committed-vs-preview--the-channel-is-the-discriminator).

**One authority per document**, gated while reachable, with three-outcome acks:
- `acked` — applied + persisted by the authority.
- `corrected` — the authority applied a normalized value; it supersedes everywhere.
- `rejected` — refused; the current value is included in the nack.

**Rollbacks restore the containment index too** (`Collection.restore`), and a
guarded write that was cleared against its authority's grants before applying
is sent to the authority whole even if it moved the document out of the granted
subtree — the authority's validator gives the verdict.

**Recency-gated revert on ack timeout.** Authority unreachable mid-flight: a write
is reverted *only if the current value still carries its HLC stamp*. Revert is
local-only; reconnect reconciliation from the authority is the real repair.

### Authority

Who decides — acks, corrects or refuses — a committed write, in order
(`MeshPeer.authorityFor`):
1. the collection's `authority`, if configured (an override);
2. for a participant (a tab), its own server;
3. whoever granted this peer a write on the document — a space shared with us is
   the sharer's to decide;
4. otherwise this peer.

A server that holds a write for a document someone else decides applies it,
passes it on, and carries their ack back to the writer (`forwardAck`). A refused
write that came through a forwarder is restated by the deciding peer — the
current document, or its removal, under a fresh stamp — to every subscriber
(`issueCanonical`). While the deciding peer is unreachable the write is rejected
(`authority-offline`). Tests: `sharedSpace.test.ts`.

## Collection API

### Reads (synchronous, local replica)

```ts
collection.get(id)          // T | undefined (retained + ephemeral overlay)
collection.all()            // Map<id, T>
collection.children(id)     // immediate children (containment index)
collection.subtree(rootId)  // [root, ...descendants]
```

The containment index is maintained from the declared `parent(doc) → {rtype, id} | null`.

### Writes (apply local → fan out → ack lifecycle)

```ts
collection.create(doc): WriteHandle
collection.update(id, partial): WriteHandle      // path merge
collection.set(id, path, value): WriteHandle     // single cell
collection.remove(id): WriteHandle               // tombstone + broadcast
collection.removeTree(id): WriteHandle[]         // cross-type subtree, one undo action
```

`WriteOpts`: `channel`, `undo: false`, and `to` (addressed delivery — only on
unstamped channels; a stamped write with `to` throws, because shared state is
never per-recipient).

All writes are subject to authority reachability gating (`canWrite()`), per-leaf
write-grant checks on receive, and the ack lifecycle.

**`removeTree(id)`** walks the containment index across rtypes and removes every
document it holds, children first, inside one `batch`. Only document collections
(retained channel with `ack: 'authority'`) take part. Ids the peer no longer holds
are skipped, so a persistence tap can call it on a just-removed doc to sweep
dependents. See [Structural writes](#structural-writes--a-subtree-delete-must-remove-descendants-explicitly).

### Hydration (durable peers)

```ts
collection.put(doc, { v: HLC })                       // LWW vs live replicas
collection.putTombstone(id, v: HLC, ancestors?: string[])
```

These apply without broadcasting and never trigger acks. `ancestors` (nearest
first) is the chain persisted from the remove's `AppliedChange.ancestors`; it
restores where the deleted entity sat so subtree-scoped grants can still decide
who may receive the tombstone (see [Tombstone ancestry](#tombstone-ancestry)).

### Observation

```ts
collection.observe(selector, callback): Unsubscribe
//   selector: id | { subtree: id } | '**'
collection.onCommitted(callback): Unsubscribe
//   only remote-origin, retained-channel changes (persist taps)
```

### Config

Document types are declared once and handed to every peer:
`createMeshPeer({ models, channels })`. A `ModelDecl` (`collection.ts`) holds
what every peer knows about a type: `parent`, `validate`, `channels`,
`clockFields`. Share the declarations between server and client code so the two
can't disagree on a parent or a channel list. `peer.collection(rtype, local)`
opens a declared type; `local` adds what only this peer contributes (a local
`validate` runs after the declared one, on its result; `authority` override).
What other participants may do is not collection config: it is grants.

## Undo / redo (per peer)

Undo/redo is a **first-class primitive of the peer**, so any client that mutates
through the mesh gets it, collaboration-safe by construction.

- **Logging.** Every committed (retained-channel, non-hydrate) write this peer
  *authors* pushes `{ rtype, id, op, before, after }` (overlay-free reads around
  the apply). **Preview writes are never logged**: the commit is the action
  boundary. Remote-authority writes are logged only once confirmed; a rejected or
  timed-out write leaves no entry. Depth-capped (default 100).
- **Opting out.** `WriteOpts.undo: false` keeps a committed write off the stack
  (e.g. transport controls: otherwise pressing Play makes the next Ctrl+Z
  un-pause). Sharp edge: the guarded policy compares values, so an opted-out
  write **guards the doc against its own earlier entries** (skip rather than
  clobber). Pinned in `undo.test.ts` ("SHARP EDGE …").
- **Replay.** `undo()` re-emits the inverse as a fresh committed write; `redo()`
  re-applies the forward direction. Propagation, persistence and convergence fall
  out of the standard path. A new committed write clears redo.
- **Per-peer stacks.** Undo only replays *this peer's* own actions.
- **Grouping (`peer.batch(fn)`).** Every committed write `fn` *issues* forms one
  group, undone/redone as a unit; nested batches join the outer one.
  - **Membership is bound at ISSUE time**, not at log time — so issue every write
    inside the batch and await the acks afterwards.
  - **A group reaches the stack on its first CONFIRMED write**; replay is
    all-or-nothing in reverse issue order (parents come back first).
- **Policy** (`MeshPeerConfig.undo.policy`): `guarded` (default) skips an inverse
  when a collaborator changed the doc since; `naive` is last-writer-wins.
- **API:** `undo()`, `redo()`, `canUndo()`, `canRedo()`, `undoStatus()`,
  `clearUndoHistory()`, `onUndoChange(cb)`.

**Who authors decides who can undo.** A UI write relayed through a server API is
authored by the server and is undoable by nobody's tab. **Commit granularity is a
UI decision**: every committed write is one undo step, so controls should preview
while editing and commit once on release (`useMeshField`).

## Channel mechanics

Four channels are built in (`BUILTIN_CHANNELS`, `channels.ts`):

| channel | transport | stamped | retained | ack | used for |
|---|---|---|---|---|---|
| `committed` | reliable | yes | yes | `authority` | document state: persisted, acked, undoable |
| `preview` | lossy | no | no | — | high-frequency latest-wins data (gestures, sensor streams) |
| `runtime` | reliable | yes | yes | — | retained state that lives only while its author runs — see [Runtime state](#runtime-state-the-runtime-channel) |
| `control` | reliable | no | no | — | commands: delivered once, never retained |

`ChannelRegistry.define` accepts app channels. A write targets a channel via
`set(id, path, value, { channel: 'preview' })`.

### Unstamped ops are applied once

Unstamped ops carry an `(epoch, seq)` identity (`qe` / `q`): `epoch` per
`MeshPeer` instance, `seq` counts up. A receiver keeps, per origin, the current
epoch and a window of seen sequence numbers (`alreadySeen`; window 1024, at most
4096 origins) and drops duplicates and older epochs — so the same op may arrive
over more than one path.

### Addressing and request/reply

`WriteOpts.to` addresses an unstamped write to one participant; the author sends
it to `nextHop(to)` (direct link, then the participant's server, then this
peer's own server) and resolves `unguarded` (or `rejected: 'unreachable'`).
Intermediate peers forward without applying.

```ts
collection.request(id, data, { to, channel?: 'control', timeoutMs?: 5000, prefer?: 'direct' }): Promise<RequestOutcome>
collection.reply(change, data): void   // change.request is set on the receiver
// RequestOutcome: { status: 'replied', data } | 'timeout' | 'unreachable' | { status: 'error', reason }
```

Delivery is at most once. `prefer: 'direct'` marks bulk traffic (wire
`OpEnvelope.pd`; the reply mirrors it) — see [Sibling links](#sibling-links).
Tests: `control.test.ts`.

### Subscriptions and grant delivery

```ts
const sub = await mesh.subscribe({ entityRtype, entityId, includeDescendants, pathPrefix, channels? });
sub.sources();      // the peers currently serving it
sub.unsubscribe();
```

A subscription names **what**, never **from whom**. The peer serves it from
every linked peer that granted it read on any of it (`sourcesFor`), plus that
grantor's own participants over a direct link. The set of sources follows grants
and links as they change (`reconcileInterest`); the caller keeps one handle
across reconnects. `subscribe()` resolves when the first source has sent its
snapshot.

**Grant delivery:** when a link comes up, and on every change, each peer sends
the other a `grants` message (`GrantsMsg`) with the grants that concern it:
grants it issued covering the recipient; to its own participants also the grants
it *received* covering them, and the grants it issued to others marked
`delegated` (so a tab can serve them over a direct link). Delivered grants
outlive a dropped link; the next delivery replaces them.

A subscription that reaches a source before a grant covers it is **held**: the
source answers `sub_wait` and admits it (`sub_ok` + snapshot) when a grant
appears. Revoking a grant drops what it no longer covers.

**Grant changes re-project live subscriptions.** When the grants covering a
subscriber change (`grantsChanged` → `resyncChangedGrants`, compared per
subscriber by a fingerprint of `grantsFor`), the source re-sends each of its
admitted subscriptions as `sub_ok` with `resync: true`, *before* delivering the
new grants. The subscriber applies it and then (`retractOutside`): retracts
documents in the subscription's scope the resync left out
(`Collection.retract`: replica + index entry dropped, observers get a `remove`
with `retracted: true`; no tombstone, no taps), and adopts the source's copy of
a document whose set of fields differs (fields withdrawn or newly granted).
Without this, a newly granted document only arrived with its next write and a
revoked one stayed in the subscriber's replica. Retraction is skipped when the
subscription has more than one source; its scope is decided before anything is
retracted (a retracted parent's children still count as in scope). Tests:
`regrant.test.ts`.

`peer.grants.batch(fn)` applies several grant/revoke calls as one change (one
delivery round, one re-projection). `MeshPeerConfig.delegateGrants: false` stops
a server from delivering the grants it issued to other participants to its own
tabs (needed only for tab↔tab direct links; otherwise it tells every tab which
entities others may see).

### Link state

A tab tells its server which participants it gets data from directly (`links`,
`LinksMsg`). When relaying a **lossy** op, the server skips recipients that reach
the op's origin directly. Reliable ops are still relayed (dedup/LWW absorbs the
second copy). `peers` lists only links the tab actually **uses** (a sibling
link only while preferred), or the server would stop relaying lossy ops the
tab still needs. Tests: `links.test.ts`.

### Direct links (tabs)

A tab links over WebRTC (`WebRtcTransport`) to tabs of other servers, and —
lazily, by cost — to sibling tabs of its own server ([Sibling links](#sibling-links)).

Once a link is up, the tab's existing subscriptions gain the other tab as a
source if its server granted ours read.

- **Discovery (rosters).** A server sends each server it shares with (a grant in
  either direction) a `roster` (`RosterMsg`) of its connected participants, and
  sends its own participants those it heard about. A tab's `wanted()` is the
  roster its upstream last sent.
- **Transport SPI hook.** `TransportHandlers.directory: PeerDirectory` — `self`,
  `wanted()`, `onWanted(cb)`, `signal(to, data)`, `onSignal(cb)`.
- **Signaling** is a core `signal` message routed by `nextHop`; a hop accepts it
  only from the participant in `from`, that participant's server, or its upstream.
- **`WebRtcTransport`**: the smaller id dials; a failed dialer redials while
  still wanted, after `redialMs` (2s) doubling per failure in a row up to
  `maxRedialMs` (60s), so a pair whose NATs never connect stops re-signaling
  every 2 s. Two data channels per link: `mesh` (reliable) and `mesh-lossy`.
  `iceServers` may be a function, read per connection. `info().relayed` comes
  from `getStats()` (selected candidate pair has a `relay` candidate on either
  side), read after connect and every 10 s. Tests: `webrtc.test.ts`,
  `roster.test.ts`.
- **Path reporting.** `MeshStatus.subscriptions` lists sources per subscription;
  `MeshStatus.direct` (on a server) maps participants to their direct sources.
- A participant forwards nothing it receives; it admits a direct subscriber with
  the grants its server delegated to it.

#### Sibling links

Code: `siblings.ts` (`SiblingPairs` server side, `DirectRoutes` tab side), wired
in `peer.ts`; re-checked on a 1 s timer. Tests: `siblings.test.ts`.

- **Trigger.** The server counts messages it relays between two of its own
  tabs: addressed forwarding either way, and fan-out of an origin's ops to a
  sibling — unstamped ops only. A pair "streams" at ≥ 8 relayed messages within
  5 s. A one-off command or a shared collection alone never links anyone (no N²
  mesh in a lobby).
- **Cost gate.** A streaming pair is offered (into each other's `roster`) only
  while `rtt(S,A) + rtt(S,B) ≥ minGainMs`, from the clock-sync RTTs. The roster
  carries each sibling's leg cost (`RosterMsg.cost`); cross-server peers carry
  none.
- **Routing.** A tab prefers a sibling link only while its RTT beats the relay
  (`upstream RTT + cost`) by a 2 ms margin, and flips only after 3 consecutive
  samples agree (losing the link flips at once). A slower link stays open but
  unused; routing never tears links down. `nextHop`, `sourcesFor` and
  `announceLinks` use a sibling link only while preferred. Cross-server links
  are always preferred.
- **Grants.** A tab serves a sibling with its server's grants: besides delegated
  grants, `grantsFor` includes received grants from its upstream whose grantee
  is the server itself or `'*'` (otherwise a server-wide grant would not let a
  tab serve its siblings).
- **Bulk + TURN.** `prefer: 'direct'` (`request`/`reply`, wire `pd`) takes any
  direct link whatever its RTT, but never one whose `PeerLink.info().relayed`
  is true (TURN), so bulk stays off small shared TURN quotas. Game-style
  traffic may still use a TURN link when it measures faster.
- **Idle close (tab-side).** The server can't see traffic that went direct, so
  each tab reports in `LinksMsg.keep` the siblings it exchanged traffic with
  (any path) within `idleMs`. An offered pair stays while either side keeps it;
  once nobody keeps it and the server no longer relays a stream for it, it
  drops out of both rosters and the transports close the link. Being kept
  alone never offers a pair.
- **Opt-outs.** Server: `directSiblings: false` keeps every sibling on the
  relay. Participant: `allowDirect: false` takes no direct links at all
  (`LinksMsg.noDirect`; the server leaves it out of every roster).
- **Fallback.** No link (ICE failure, opt-out, gate closed) → traffic takes the
  relay as before; nothing may depend on a direct link existing.
- **IP exposure — behaviour change on upgrade.** A direct link reveals each
  tab's public IP to the other. The feature is on by default, so consumers with
  remote servers (e.g. rpg_manager) will start linking siblings that stream
  through them; set `directSiblings: false` (server) or `allowDirect: false`
  (participant, e.g. a "hide my IP" toggle) to keep the old behaviour.

Config (`MeshPeerConfig`): `directSiblings?: boolean | { minGainMs?: number
(10); idleMs?: number (120 000) }` (default on; the server reads it for the
gate, tabs for `idleMs`); `allowDirect?: boolean` (default true). Wire (all
optional, additive): `RosterMsg.cost`, `LinksMsg.keep`, `LinksMsg.noDirect`,
`OpEnvelope.pd`. Internal constants (stream threshold, hysteresis) live at the
top of `siblings.ts`.

### Snapshot & apply

On subscription admission the subscriber receives a snapshot of the retained
channel (entries + per-field HLC stamps + tombstones), then live ops. Applying a
remote op checks the origin's write grants, translates clock fields, and runs
`validate`. Snapshot and later ops are projected through the subscriber's read
grants on the way out.

### Validation: one check, on the composed document

`validate(doc, { origin, prev })` always receives the **whole document a
committed write would leave behind** (`MeshPeer.composeCandidate`), whatever the
write's shape, so a check can't be bypassed by editing one field. It runs on
every peer for local writes, incoming ops and snapshot documents. Previews aren't
checked.

- Throwing rejects (on the authority this nacks the author, who rolls back).
- Returning a different document corrects (issued with a fresh stamp; the
  `corrected` ack carries the whole document).
- A patch to a document not held yet isn't checked: the replica parks it.

### Clock fields

`clockFields` lists top-level wall-clock timestamps (ms) a writer sets on its own
clock. Each peer translates them onto its own clock as data arrives, using the
measured offset to the **sending** peer (`toLocalTime(senderId, t)`): ops,
snapshot docs, and documents carried by acks. Translation is per hop; local
writes keep the writer's frame.

## Blob transfer

Code: `blobs.ts` (`BlobStore`, `BlobError`, `sha256Hex`). Tests:
`blobs.test.ts` (tabs relayed through their server; routing is covered by
`siblings.test.ts`).

```ts
const store = new BlobStore(peer, { rtype?: '_blob', maxBytes?: 64 MiB, chunkBytes?: 32 KiB,
                                    inFlight?: 8, timeoutMs?: 10_000, cache?: BlobCache });
await store.put(bytes)                         // → sha256 hex; kept and served from now on
await store.get(hash) / store.has(hash)        // local only, no network
await store.fetch(hash, { from, onProgress?, signal? })
store.close()
// BlobCache: { get(hash), put(hash, bytes) } (sync or async); in memory when absent
// BlobError.code: 'missing' | 'too-large' | 'corrupt' | 'unreachable' | 'timeout' | 'aborted'
```

- **Content-addressed.** Blobs are keyed by sha256 (hex). The assembled bytes
  are verified against the hash before anything accepts them, so fetching from
  any participant is safe. `sha256Hex` uses WebCrypto when present and a plain
  implementation otherwise (pages on plain-http LANs have no `crypto.subtle`).
- **Receiver pulls.** One `meta` request (size, chunk size), then `chunk`
  requests, `inFlight` at a time — that is the backpressure; nothing is pushed.
  A chunk that times out is asked once more before the fetch fails.
- **Plain mesh traffic.** Each request is a `Collection.request` on `control`
  in the `rtype` collection with `prefer: 'direct'` (bulk routing: a direct
  link unless TURN-relayed, else the servers in between — see
  [Sibling links](#sibling-links), [Addressing](#addressing-and-requestreply)).
  Chunks are base64 in the JSON wire (about +33 %); a binary lane is a possible
  refinement.
- **Fetch semantics.** Returns local bytes if present; concurrent fetches of
  one hash share one transfer; fetched blobs are kept and served onward.
  `maxBytes` is enforced on put, serve and fetch.
- **Grants.** The app grants its participants rights on the blob `rtype` like
  any addressed control traffic — e.g. a server grant to itself (grantee = the
  server id) covering its tabs; the test's server also opens the `_blob`
  collection on `control`.

## Grants

Principle 9's whitelist (`grants.ts`, wired in `peer.ts`). Tests: `grants.test.ts`.

**Shape.** A `Grant` gives one `grantee` rights (`read`/`update`/`create`/
`delete`) on `entityRtype × entityId` (optionally `includeDescendants` through
the containment index) `× pathPrefix`. Access is the union of every grant naming
the participant, its server (`participantServer`) or `'*'`
(`granteeCandidates`). API: `peer.grants.grant(g) → gid`, `revoke(gid)`,
`list()`, `observe(cb)`.

**Reads are projected at one egress point.** Every message goes through
`MeshPeer.transmit` → `egress`: `readScope` (`all` / `none` / readable path
prefixes), `projectValue`, `projectOp`. Ops, snapshots and ack values all pass
through it; nacks too. Field-level read grants depend on nothing bypassing
`transmit`.

**Writes go to whoever granted them** (`grantorOfWrite`), whole; whether each
leaf is allowed is the grantor's check. A write no grant allows fails fast with
`rejected: 'denied'`.

**Subscription admission** when any read grant *overlaps* it
(`grantOverlapsSubscription`); delivery is the union of allowed paths.

**Writes are checked per leaf** (`admitOp`). A source's ops (grantor of a read
grant we hold, or one of its participants — `isSourceFor`) are accepted as
already projected. Anything else must pass the origin's write grants: remove →
`delete`; upsert of an unknown id → `create`; patch → `update` on its path
(merge-patch: every leaf). An upsert of an existing doc without whole-doc
`update` is applied as a merge-patch of the writable leaves.

<a id="tombstone-ancestry"></a>
**Tombstone ancestry.** The peer keeps each removed id's ancestor chain
(`tombChains`, `isDescendantOrWas`); `AppliedChange.ancestors` carries it to
observers so durable peers can persist it and rehydrate via
`putTombstone(id, v, ancestors)`. Snapshot tombstones are filtered by
subscription scope with it, then by egress. Tombstones without a chain reach
only rtype-wide grants.

## Client authentication (WS transport)

- **Handshake** (`mesh-transports`): the client sends
  `{ t: 'hello', participantId, token }`; the server answers `{ t: 'welcome' }`
  or closes with **4401**. No mesh message is handled before the welcome.
  The server's `authenticate` callback is app-provided.
- One socket per participant: a hello for a connected id replaces the older
  socket (closed with 4409, which does not reconnect). Mint a fresh participant
  id per page load — never persist it in sessionStorage (duplicated tabs would
  share it).
- Credentials, enrollment and token storage are app concerns.

## Committed vs preview — the channel is the discriminator

| | `committed` | `preview` |
|---|---|---|
| transport / stamping | reliable, HLC-stamped | lossy, unstamped |
| replica | retained: stored, snapshotted, tombstoned | per-key **overlay** composed over the retained doc |
| authority | guarded — ack / correct / nack | ungated |
| durability | persisted by durable `onCommitted` taps | never |
| undo | one entry on the authoring peer | never |
| meaning | model state | an in-flight gesture |

**Do not re-derive intent from the payload.** A change handed to `observe()`
carries `op` and `channel`; an `op === 'ephemeral'` change from another peer
*is* an in-flight gesture (route it into smoothing), a retained op is model
state. Consequences:

- **A cold load cannot animate** — snapshots carry retained channels only.
- **Overlays are cleared by the committed write itself** (`Replica.upsert` drops
  the doc's overlays): committing ends a gesture.
- Smooth remote gestures by playing back from a short buffer of preview samples
  rather than restarting a tween per sample; mid-gesture, the committed value
  retargets the running playback (the last preview may never have landed).

### One overlay per field

An ephemeral write with an **empty path is a ROOT overlay**: the composed read
returns that value *instead of* the retained doc. So write previews one overlay
per field:

```ts
for (const [field, value] of Object.entries(patch))
  col.set(id, field, value, { channel: 'preview' });
```

The root form is only right for pure-stream collections where each frame
replaces the last.

## Structural writes — a subtree delete must remove descendants explicitly

Deleting a document with children is **not** one write: use `removeTree(id)`,
which removes each contained document (each with its own tombstone) before its
parent, as one undo action:

```ts
const outcomes = await Promise.all(col.removeTree(id).map((h) => h.ack));
```

Durable servers should call `peer.removeTree(c.id)` from their persist tap on
every committed remove, before deleting the row, so deletes from any source sweep
dependents through their collections. Leaving children to an SQL cascade *looks*
correct but gives only the root a tombstone and an undo entry. "Delete but keep
children": reparent the children, then remove, in one batch.

## Data shapes

```ts
const nodes = mesh.collection<Node>('node', {
  parent: (doc) => (doc.parentId ? { rtype: 'node', id: doc.parentId } : null),
  channels: ['committed', 'preview'],
}); // normally declared once in `models`

nodes.create({ name, ... });
nodes.update(id, { name: 'new' });
nodes.remove(id);
nodes.observe('**', (change) => console.log(change));
```

Pure stream collection: `channels: ['preview']` (no retention); write
`set(key, '', frame, { channel: 'preview' })`.

### Three constraints on the doc shape

- **A list of things is a keyed map, never an array.** An array field is ONE
  path, so concurrent edits to different elements clobber each other. Key by id
  (`lanes.<laneId>.keyframes.<kfId>`). A deleted element is present as `null`
  (`set` writes a key, it cannot remove one), and a map has no order — order
  comes from the data or a fractional index field (`keyBetween`).
- **Ids are globally unique across rtypes.** The containment index keys by id
  alone; carry a parent as a field, never reuse its id.
- **Sibling order is a fractional key** (`fracIndex.ts`), sorted
  `(orderKey, id)`: a move writes ONE field, so concurrent moves commute under
  LWW. Renumbering integer orders does not.

### Registering a type — failures that don't announce themselves

- An rtype registered on only ONE peer: the receiver drops the op and sends no
  ack, so the write reverts after the ack timeout with nothing logged.
- A collection a client opens but never subscribes to stays empty.
- Gate a new type with a test asserting the collection exists after init, a
  committed write reaches storage, and the containment parent is as intended.

## Residency: on-demand loading and eviction

A durable server with many independent spaces (campaigns) need not hold them
all. With `createMeshPeer({ residency: { load, rootsFor?, idleEvictMs? } })` the
peer loads a **root** (an id and its containment subtree) when something needs
it and drops it from memory when nothing has for `idleEvictMs`. Code:
`residency.ts` (bookkeeping) + `MeshPeer` (`handleSub`/`blockFor`, `evictRoot`).
Plan and decisions: [plans/on-demand-loading.md](../plans/on-demand-loading.md).
Tests: `residency.test.ts`.

- **Loading.** An incoming `sub` resolves its roots (`rootsFor`, default
  `[sub.entityId]`, `[]` for `'*'`). Missing roots are loaded by the app's
  `load(root, ctx)`, which hydrates with `put` / `putTombstone` (pass tombstone
  `ancestors`). Meanwhile the subscriber gets `sub_wait` and every later message
  from that sender is queued, so per-link order holds; then the sub is admitted
  as usual. Load failure → `sub_err`. Loads are deduplicated per root and
  LWW-safe to repeat.
- **Holders** keep a root resident: incoming subscriptions (admitted or held;
  released on `unsub`, disconnect, revocation), this peer's own `subscribe()`
  interests (which also load from local storage), and
  `peer.residency.retain(root)` handles for server-side code.
- **Eviction** (`peer.residency.evict(root)` or idle timer) is memory
  management, not deletion: docs, tombstones (placed by their ancestor chain),
  overlays and parked patches are forgotten with no tombstone, tap, fan-out or
  observer event; `onEvict(root, ids)` reports it. Refused while held or
  loading; postponed while a pending or forwarded ack concerns the subtree.
  This peer's undo/redo actions touching the subtree are dropped. Mount stamps
  stay.
- **Writes don't load.** Server code must `retain` before writing. A
  residency-enabled authority rejects a patch to a document it neither holds
  nor has tombstoned with `not-resident` (otherwise it would be parked and
  acked, never persisted).
- `'*'` subscriptions don't trigger loads; they see what is resident.

## Revision history (opt-in, per collection)

`peer.collection(rtype, { history: { store, retention?, record? } })` records a
`Revision` per committed change on that peer — the committed document after the
change (overlay-free), `op`, `path`, `origin`, stamp (`rev` = sortable
`revKey(v)`), `at`. Configure it on the peer that persists the collection
(normally the deciding server); it is peer-local, not part of `ModelDecl`.
Code: `history.ts`, `Collection.recordHistory`. Plan:
[plans/versioning.md](../plans/versioning.md). Tests: `history.test.ts`.

- **When:** inside `runTaps`, after every persistence tap returned — so
  hydration, rolled-back writes and previews leave no revision. Committed
  channel only (construction throws otherwise).
- **Storage:** app-side `HistoryStore` (`append`, `list` newest-first with
  `limit`/`before`, `get`, optional `prune(rtype, id, retention)` called after
  each append). `memoryHistoryStore()` is the reference implementation. Store
  failures are logged and never reject the write.
- **Restore:** `collection.history.restore(id, rev)` writes the revision's whole
  document (or removes, for a remove revision) as an ordinary committed write:
  validated, acked, persisted, fanned out, on this peer's undo stack, and
  recorded as a new revision. A client restores by writing `rev.doc` itself.
- **Not built in:** reading history from clients (use app request/reply on
  `control`, checking read grants), subtree restore, coalescing.

## Runtime state: the `runtime` channel

State that is not a document edit and never touches storage (graph-driven
overrides, published data fields, server status):

```
runtime : reliable, stamped, retained, NO ack
```

- **retained** — a late joiner sees the current value in its snapshot.
- **no `ack`** — only `ack: 'authority'` writes are logged for undo, so frequent
  runtime writes stay off the undo stack.

Parent runtime docs to the entity they describe so subtree grants route them.
**Commands are the counter-example:** events stay on `control` — retaining them
would replay every past command to a new joiner.

## Write outcomes are visible

A committed write is optimistic; a refusal makes the peer restore the pre-write
state, which reads as a field reverting by itself. Route every write's outcome
(`handle.ack`) to one feedback place; report refusals only (preview writes are
unguarded by construction and never `rejected`).

## vspark integration (historical)

vspark (`../vspark`) is where the mesh was built. The vspark-specific parts of the
original design doc — backend bindings (`packages/backend/src/mesh/index.ts`:
per-rtype `BINDINGS`, SQLite hydration via `put`/`putTombstone`, `onCommitted`
persistence taps through a resource registry, a `mesh_tombstones` table with
`ancestors` and 30-day pruning), tab credentials/pairing codes, the frontend tab
peer and per-type hook modules, the preview smoother, collab-scene/object-share
grant wiring, server status/runtime collections, asset transfer, and the
migration log away from vspark's legacy `SyncEnvelope` bus — stay in vspark's own
`dev-notes/modules/mesh.md`. The plans that produced this design (in vspark's
`dev-notes/plans/`): `permissioned-sync-mesh.md` (design alignment),
`mesh-sync-refactor.md` (the executed spec, §8 = interface), `mesh-native-undo.md`,
`mesh-store-surface.md`, `mesh-sole-channel.md`.

Extraction notes: `@vspark/shared/sync` was inlined as `sync.ts` minus the legacy
envelope bus (`SyncEnvelope`, `ResourceClass`, `SyncOp`, `SYNC_MESSAGE_KIND`,
`makeHlcClock`, `keyMatches`, `SubscriptionHub`); vspark keeps those itself.

## Key files

- `packages/mesh/src/peer.ts` — `MeshPeer`.
- `packages/mesh/src/collection.ts` — `Collection`, `ModelDecl`, write/request API.
- `packages/mesh/src/replica.ts` — LWW storage, overlays, snapshots.
- `packages/mesh/src/grants.ts` — `GrantStore`, `readScope` / `projectValue` / `projectOp`.
- `packages/mesh/src/channels.ts` — built-in channels.
- `packages/mesh/src/residency.ts` — residency bookkeeping (loads, holders, idle eviction).
- `packages/mesh/src/history.ts` — revision types, `HistoryStore`, `memoryHistoryStore`, `revKey`.
- `packages/mesh/src/siblings.ts` — `SiblingPairs` (server gate), `DirectRoutes` (tab routing, idle).
- `packages/mesh/src/blobs.ts` — `BlobStore`, `BlobError`, `sha256Hex` (WebCrypto + plain fallback).
- `packages/mesh/src/sync.ts`, `containment.ts`, `fracIndex.ts` — core model.
- `packages/mesh/src/wire.ts`, `transport.ts`, `loopback.ts` — protocol, SPI, test transport.
- `packages/mesh-react/src/index.ts` — hooks.
- `packages/mesh-transports/src/` — `wsServer.ts`, `wsClient.ts`, `webrtc.ts`, `browser.ts` (`browserTransports`).
