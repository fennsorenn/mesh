# Plan: Lazy, cost-routed direct links between sibling tabs

> **Ported back in 50a58b0** (feature/lazy-types, 2026-12-25) for volleyball, onto the redesigned mesh, with two changes the user decided: off unless the server sets `directSiblings`, and a sibling link carries unretained traffic only (documents keep going through the server). TURN detection, bulk `prefer: 'direct'` and `allowDirect` were not ported. Current behaviour: dev-notes/modules/mesh.md, "Sibling links". The text below describes the original implementation (removed in 4f4fa8b, kept in git history at dev c02a378).

> Branch: `feature/sibling-direct-links` · Status: ready
> Follow-up branch: `feature/blob-transfer` (see the end). First consumer: volleyball
> (`../volleyball`), where every browser is a participant of one remote rendezvous peer.

## Goal

Tabs of the **same** server link directly over WebRTC when their traffic would otherwise take
a costly relay hop, so principle 8 ("every subscription takes the most direct path") holds for
siblings too. Today `rosterFor` / `sourcesFor` exclude siblings on purpose: in vspark the
servers are local and per user, so a sibling relay hop is ~1 ms and a WebRTC link is pure
overhead. The new behaviour must keep that outcome automatically, by measuring cost, not by a
per-app switch — and it is **on by default** so a minimal consumer benefits.

## Decisions (agreed with the user, 2026-11-05)

- **Lazy, traffic-triggered.** No full mesh: a pair of siblings is offered to each other only
  once the server relays traffic between them (addressed ops either way, or ops from one that
  the server fans out to the other). The lobby-style "everyone shares one collection" case must
  not create N² links.
- **Cost gate.** The server offers a pair only when the relay path costs at least `minGainMs`:
  `rtt(S,A) + rtt(S,B)` from the existing clock-sync RTTs. Local servers (~1 ms) never link.
- **Per-message routing with hysteresis.** A tab uses a direct link only while it measures
  faster than the relay (reported relay cost) by a margin, sustained over several samples.
  A slower link stays open but unused; routing never tears links down.
- **Idle close is tab-side.** Once direct, the server no longer sees the traffic. A tab stops
  reporting a link it hasn't used for `idleMs`; the server then drops the pair from both
  rosters and the transports close it.
- **Link type matters.** WebRTC may land on a TURN relay (volleyball shares vspark's coturn:
  500 KB/s per session, small shared quotas). Game traffic may use a TURN link (UDP beats the
  TCP relay under loss). **Bulk** traffic (`prefer: 'direct'`, used by blob transfer) uses a
  direct link regardless of RTT, but only a truly direct one (host/srflx candidate pair), never
  a TURN-relayed one.
- **Opt-outs.** Server: `directSiblings: false`. Participant: `allowDirect: false` (e.g. an app's
  "hide my IP" toggle — a direct link reveals public IPs to the other tab). Document the IP
  exposure as a behaviour change on upgrade (rpg_manager's servers are remote).
- **Fallback.** No link (ICE failure, opt-out, gate closed) → traffic keeps taking the relay,
  exactly as today. Nothing may depend on a direct link existing.

## Constraints

- Default config must leave vspark's observable behaviour unchanged (gate never opens on
  local hops). Existing tests stay green unmodified.
- Wire changes are additive and optional (old peers ignore unknown fields).
- `nextHop` stays the single routing seam; `announceLinks`/`LinksMsg` stays the single
  "server: skip lossy relay to me" signal — it must list only links the tab **uses** for that
  origin, or the server stops relaying lossy ops a tab still needs.
- No WebRTC in `@fennsorenn/mesh` core: the core sees links and an optional link-info hook.

## Files in scope

- `packages/mesh/src/peer.ts`
  - Config: `directSiblings?: boolean | { minGainMs?: number; idleMs?: number }` (default on,
    `minGainMs` 10, `idleMs` 120 000), `allowDirect?: boolean` (participant side, default true).
  - Server: per sibling pair, last relayed-traffic time (hook where `nextHop` forwards for
    others and where fan-out relays an op to a sibling of its origin). Pair "wanted" while
    `relay cost ≥ minGainMs` and (recent relayed traffic, or either tab reports the link in
    use). `rosterFor(ownParticipant)` adds wanted siblings and the relay cost per peer.
  - Tab: `sourcesFor` may include a sibling (drop the `!== ownServer` exclusion) **only while
    the link is preferred**; per-link usage time; preference state with hysteresis;
    `announceLinks` lists only preferred links with an active leg; idle links drop out of it.
  - `grantsFor(sibling)`: a tab must be able to serve a sibling with its server's grants that
    cover the sibling. Today a grant to the server itself (grantee = server id, matched via
    `granteeCandidates`) reaches the tab as a *non*-delegated grant, so the tab can't serve
    siblings with it (volleyball's case). Include received non-delegated grants from the
    upstream whose grantee is the server or `'*'`.
  - `nextHop(to, exclude, opts?)`: direct link first only if preferred (or, for `prefer:
    'direct'`, if it exists and isn't TURN-relayed); then server; then upstream.
- `packages/mesh/src/wire.ts` — `RosterMsg.cost?: Record<string, number>` (relay ms per peer);
  `allowDirect: false` travels in the participant's `links` (or a tiny new field on it).
- `packages/mesh/src/transport.ts` — optional `PeerLink.info?(): { relayed?: boolean }`.
- `packages/mesh/src/collection.ts` — `request(..., { prefer?: 'direct' })` passed to routing.
- `packages/mesh/src/loopback.ts` — optional injected one-way delay per pair, so cost gating,
  hysteresis and idle close are testable without WebRTC.
- `packages/mesh-transports/src/webrtc.ts` — `info()` from `getStats()` (selected candidate pair
  `candidateType === 'relay'` on either side), refreshed after connect and periodically.
- `packages/mesh-transports/src/browser.ts` (new) — `browserTransports({ url, serverPeerId,
  participantId, token, ... })` → `[WsBackendTransport, WebRtcTransport?]`, the WebRTC one only
  when `RTCPeerConnection` exists, with `iceServers` taken from the welcome's info. Export it.
- Tests: `packages/mesh/test/siblings.test.ts` (new); docs in `dev-notes/modules/mesh.md`
  (principle 8 note on siblings + the vspark rationale for the gate, Direct links section,
  config), `ARCHITECTURE.md` status row, README config mention.

## Out of scope

- Blob transfer (next branch). Binary data channels. Server↔server links.
- Changing coturn config (vspark's; its `bps-capacity=8000` looks like a unit slip — reported
  to the user, not ours to change).
- volleyball wiring (its own branch once this lands).

## Approach

1. Loopback delay injection + a sibling test harness (one server, 2–3 tabs, a fake "direct"
   transport that links tabs through loopback when they appear in each other's `wanted()`).
2. Server side: pair traffic tracking, cost gate, roster with siblings + cost. Tests: no link
   with low RTT; link offered after relayed traffic with high RTT; no link from a shared
   collection alone; `directSiblings: false` and `allowDirect: false` respected.
3. Grants: sibling serving with the server's own covering grants. Test: tab B's subscription
   gains sibling A as a source once preferred; B receives A's preview ops directly; the server
   stops relaying A's lossy ops to B (links msg) and resumes when the link goes away.
4. Tab routing: preference with hysteresis, addressed ops (`control`, request/reply) go direct;
   falls back on link loss with no lost request (timeout semantics unchanged).
5. Idle close round trip.
6. Link info + `prefer: 'direct'` (fake link reporting `relayed: true` → relay used).
7. WebRTC `info()`; `browserTransports` helper; extend `webrtc.test.ts` if the existing harness
   allows (it already stubs RTCPeerConnection).
8. Docs.

## Acceptance / verification

- `pnpm -r lint` and `pnpm -r test` green in mesh, existing tests untouched.
- New tests cover each decision above.
- Manual (in volleyball, next branch): two headed Chromes on different networks/ports show a
  direct link in `status().subscriptions` sources and match traffic bypassing the rendezvous.

## Follow-up: `feature/blob-transfer`

`BlobStore` in `@fennsorenn/mesh` (`blobs.ts`): content-addressed (sha256), receiver-pulled
chunk requests over `control` (`collection.request` / `reply`, 64 KiB raw → base64, 4 in
flight), `prefer: 'direct'`, verify-before-accept, `maxBytes` enforced both sides, per-chunk
timeout, dedupe of concurrent fetches, pluggable `cache` (memory default). API:
`put(bytes) → hash`, `has(hash)`, `fetch(hash, { from, onProgress?, signal? })`.

## Output

Merge into `dev` when done (local work, no handoff).
