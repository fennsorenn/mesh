# Architecture

pnpm workspace of publishable TypeScript packages (ESM, `tsc` → `dist/`,
GitHub Packages under `@fennsorenn`). Extracted from vspark; consumers are vspark
(later) and rpg_manager (Svelte 5 SPA + Node server + Postgres).

## Modules

| Module | Package | Status | Doc |
|---|---|---|---|
| Core store (peer, collection, replica, channels, grants, undo, HLC/grant model, containment, fracIndex) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md) |
| Transports: WS server/client, tab↔tab WebRTC, `browserTransports` helper | `@fennsorenn/mesh-transports` | implemented | [modules/mesh.md](modules/mesh.md#packages) |
| React bindings | `@fennsorenn/mesh-react` | implemented (no tests of its own) | [modules/mesh.md](modules/mesh.md#packages) |
| Svelte 5 bindings | `@fennsorenn/mesh-svelte` | implemented | [modules/mesh-svelte.md](modules/mesh-svelte.md) |
| On-demand loading / eviction (server peer) | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#residency-on-demand-loading-and-eviction), [plans/on-demand-loading.md](plans/on-demand-loading.md) |
| Per-document revision history (opt-in) | `@fennsorenn/mesh` | implemented (no built-in client read protocol) | [modules/mesh.md](modules/mesh.md#revision-history-opt-in-per-collection), [plans/versioning.md](plans/versioning.md) |
| Sibling direct links (lazy, cost-gated, on by default): same-server tabs link over WebRTC only after relayed traffic and when relay RTT ≥ `minGainMs`; per-message routing with hysteresis; tab-side idle close | `@fennsorenn/mesh`, `@fennsorenn/mesh-transports` | implemented | [modules/mesh.md](modules/mesh.md#sibling-links), [plans/sibling-direct-links.md](plans/sibling-direct-links.md) |
| Blob transfer (`BlobStore`): content-addressed (sha256), receiver-pulled chunks over `control`, prefers truly direct links | `@fennsorenn/mesh` | implemented | [modules/mesh.md](modules/mesh.md#blob-transfer), [plans/sibling-direct-links.md](plans/sibling-direct-links.md#follow-up-featureblob-transfer) |

## How it fits together

- Every participant runs a `MeshPeer` with an in-memory `Replica` per collection.
  Writes apply locally, fan out over links, and converge by per-path HLC LWW.
- The **server** is the authority for its own participants (tabs) and the grant
  source of truth; it persists through `onCommitted` taps and hydrates with
  `put` / `putTombstone` — storage is always app-side.
- Access is whitelist grants, projected at one egress point (`MeshPeer.egress`).
- Channels (`committed`, `preview`, `runtime`, `control`) carry delivery
  semantics; the channel is the discriminator between model state and gestures.
- Transports implement a small SPI (`transport.ts`); `loopback.ts` is the
  reference implementation used throughout the tests.
- UI bindings (React, Svelte) are thin reactive wrappers over
  `Collection.observe` and the peer's status/undo observers.

## Key decisions

- Durability is never in the package (hydrate + tap) — apps own storage. A
  server may load containment subtrees on demand and evict idle ones
  (`residency`), still through app callbacks.
- The package carries its own core sync model (`sync.ts`); vspark's legacy
  envelope bus was left behind (see [modules/mesh.md](modules/mesh.md#vspark-integration-historical)).
- Workspace packages resolve each other's sources via a `source` export
  condition; published consumers use `dist/`.
- Decision log for autonomous work: [plans/decision-log.md](plans/decision-log.md).
