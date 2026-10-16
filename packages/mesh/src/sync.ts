/**
 * Core sync model shared by every mesh module: hybrid logical clock stamps,
 * participant ids, dotted-path addressing, grants and subscriptions.
 *
 * Domain-agnostic on purpose — knows nothing about any app's entity types.
 * Originally `@vspark/shared/sync`; the vspark-only legacy envelope bus
 * (`SyncEnvelope`, `ResourceClass`, `SYNC_MESSAGE_KIND`, `makeHlcClock`,
 * `keyMatches`, `SubscriptionHub`) was not carried over — the mesh peer
 * supersedes it (see dev-notes/modules/mesh.md).
 */

/** Hybrid logical clock: wall-clock millis + tiebreak counter + origin peer.
 *  Gives a total, machine-agreed ordering without synchronized clocks. */
export interface HLC {
  /** wall-clock milliseconds (best-effort) */
  t: number;
  /** monotonic tiebreak counter within the same millisecond */
  c: number;
  /** originating peer id */
  n: string;
}

// --- Hybrid logical clock ---------------------------------------------------

/** Total order over HLC stamps: returns >0 if `a` happened after `b`, <0 before,
 *  0 if identical. Compares wall-clock, then counter, then peer id (so distinct
 *  peers never tie). */
export function compareHLC(a: HLC, b: HLC): number {
  if (a.t !== b.t) return a.t - b.t;
  if (a.c !== b.c) return a.c - b.c;
  return a.n < b.n ? -1 : a.n > b.n ? 1 : 0;
}

// --- Participants -----------------------------------------------------------
//
// In the live P2P mesh a "participant" is any endpoint: a backend server or a
// browser client. Backends use their stable Ed25519 peer id; a client gets
// `${serverPeerId}#${ephemeralClientUuid}` (one per tab). The participant id is
// the HLC `origin`/`n` and the loop-suppression tag, so it must be unique per
// endpoint.

const CLIENT_SEP = '#';

/** Mint a per-tab client participant id under its server's peer id. */
export function makeClientParticipantId(
  serverPeerId: string,
  clientUuid: string
): string {
  return `${serverPeerId}${CLIENT_SEP}${clientUuid}`;
}

/** Whether a participant id belongs to a browser client (vs a backend server). */
export function isClientParticipant(id: string): boolean {
  return id.includes(CLIENT_SEP);
}

/** RFC-4122 v4 UUID that works in NON-secure browser contexts.
 *
 *  `crypto.randomUUID()` is only defined in a secure context (HTTPS or
 *  `localhost`). Serving the app over plain HTTP on a LAN/Tailscale IP
 *  (e.g. `http://100.x.y.z:5173`) leaves it `undefined`, which previously
 *  threw on the very first line of mesh-peer init and silently killed all live
 *  sync in that tab. `crypto.getRandomValues()` IS available in non-secure
 *  contexts, so fall back to building a v4 UUID from it. */
interface MinimalCrypto {
  randomUUID?: () => string;
  getRandomValues: (array: Uint8Array) => Uint8Array;
}
export function randomUUID(): string {
  const c = (globalThis as unknown as { crypto: MinimalCrypto }).crypto;
  if (typeof c?.randomUUID === 'function') return c.randomUUID();
  const b = c.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40; // version 4
  b[8] = (b[8] & 0x3f) | 0x80; // variant 10
  const h: string[] = [];
  for (let i = 0; i < 16; i++) h.push(b[i].toString(16).padStart(2, '0'));
  return `${h[0]}${h[1]}${h[2]}${h[3]}-${h[4]}${h[5]}-${h[6]}${h[7]}-${h[8]}${h[9]}-${h[10]}${h[11]}${h[12]}${h[13]}${h[14]}${h[15]}`;
}

/** The owning server's peer id for any participant (itself if it's a server). */
export function participantServer(id: string): string {
  const i = id.indexOf(CLIENT_SEP);
  return i < 0 ? id : id.slice(0, i);
}

// --- Shared clock -----------------------------------------------------------
//
// A flat mesh has no single clock, but temporal state ("started at T") needs a
// common base. Each participant tracks a smoothed offset *per origin* from
// ping/pong over the data channel; a remote anchor is converted to local time
// with `localizeAnchor(anchorT, offset)`. This generalises the per-server
// `clockOffsetMs = serverNow − Date.now()` to per-origin offsets.

/** A retained temporal value: "this began (or was anchored) at `anchorT`, in the
 *  origin's clock". Consumers derive the current frame from
 *  `localNow − localizeAnchor(anchorT, offset[origin])`. `paused` carries a
 *  fixed position instead of a running anchor. */
export interface TemporalAnchor {
  /** wall-clock millis in the originating participant's clock */
  anchorT: number;
  /** when set, playback is held at this position (seconds) rather than running */
  pausedAtT?: number;
}

/** Estimate `offset = remoteClock − localClock` from one ping round-trip:
 *  ping sent at `localSendT`, pong (carrying the peer's `remoteT`) received at
 *  `localRecvT`. Assumes symmetric latency (remoteT sampled mid-flight). */
export function estimateClockOffset(
  localSendT: number,
  remoteT: number,
  localRecvT: number
): number {
  return remoteT - (localSendT + localRecvT) / 2;
}

/** A smoothed per-origin clock-offset tracker. `observe()` folds in a fresh
 *  round-trip estimate; `offset()` returns the current best estimate (0 until
 *  the first observation). EMA-smoothed to ride out jitter. */
export function makeOffsetTracker(alpha = 0.2): {
  observe: (localSendT: number, remoteT: number, localRecvT: number) => void;
  offset: () => number;
} {
  let off = 0;
  let seeded = false;
  return {
    observe: (s, r, e) => {
      const sample = estimateClockOffset(s, r, e);
      off = seeded ? off + alpha * (sample - off) : sample;
      seeded = true;
    },
    offset: () => off,
  };
}

/** Convert an origin-clock anchor timestamp into local-clock millis. With
 *  `offset = originClock − localClock`, the local equivalent of an origin
 *  timestamp is `anchorT − offset`. */
export function localizeAnchor(anchorT: number, offsetMs: number): number {
  return anchorT - offsetMs;
}

// --- Dotted-path addressing -------------------------------------------------
//
// A value's identity is `<rtype>:<id>[:<subPath>]`. The `:` separates the
// identity (rtype + id, both dot-free — ids are UUIDs) from an optional dotted
// sub-path (a paramPath like `position.x`). Dots live ONLY inside the sub-path,
// so splitting is unambiguous. Kept a string convention, not a query engine.

/** Build an address. `subPath` is a dotted paramPath (e.g. 'position.x'). */
export function makeKey(rtype: string, id: string, subPath?: string): string {
  return subPath ? `${rtype}:${id}:${subPath}` : `${rtype}:${id}`;
}

/** Split an address back into its parts. */
export function parseKey(key: string): {
  rtype: string;
  id: string;
  subPath?: string;
} {
  const first = key.indexOf(':');
  if (first < 0) return { rtype: key, id: '' };
  const second = key.indexOf(':', first + 1);
  if (second < 0)
    return { rtype: key.slice(0, first), id: key.slice(first + 1) };
  return {
    rtype: key.slice(0, first),
    id: key.slice(first + 1, second),
    subPath: key.slice(second + 1),
  };
}

// --- Grants -----------------------------------------------------------------
//
// A grant is two orthogonal axes × rights, matched independently against a key
// `rtype:id:subPath`:
//   • entity selection — (rtype, id) + includeDescendants  (id/'*'; a scene is
//     just the entity whose subtree is the scene)
//   • path selection   — a dotted sub-path prefix ('' = all paths)
//   • rights ⊆ {read, update, create, delete}; read/update use the path axis,
//     create/delete are structural (entity-scoped, path-independent).
// Per-peer access is the UNION of matching grants. The owning server is the
// grant authority for its own namespaces (self-grants full RUCD); enforcement is
// source-side admission.

export type Right = 'read' | 'update' | 'create' | 'delete';

export interface Grant {
  /** peer id (server OR participant) or '*' */
  grantee: string;
  /** entity type, or '*' for any */
  entityRtype: string;
  /** entity id, or '*' for any of `entityRtype` */
  entityId: string;
  /** also covers everything below `entityId` in the containment tree */
  includeDescendants: boolean;
  /** dotted sub-path prefix; '' = all paths */
  pathPrefix: string;
  rights: { read?: boolean; update?: boolean; create?: boolean; delete?: boolean };
}

/** Resolves containment for the descendants axis (injected by the host: the
 *  scene-node tree, compose tree, …). Returns true if `childId` is at or below
 *  `ancestorId` within `rtype`. */
export type IsDescendant = (
  rtype: string,
  childId: string,
  ancestorId: string
) => boolean;

/** Does a grant's path prefix cover a key's sub-path? '' covers everything. */
export function pathCovers(prefix: string, subPath: string): boolean {
  if (prefix === '') return true;
  if (subPath === prefix) return true;
  return subPath.startsWith(prefix + '.');
}

/** Does a single grant authorize `need` on `key`? (entity ∧ path ∧ right) */
export function grantAllows(
  g: Grant,
  key: string,
  need: Right,
  isDescendant: IsDescendant
): boolean {
  if (!g.rights[need]) return false;
  const { rtype, id, subPath } = parseKey(key);
  if (g.entityRtype !== '*' && g.entityRtype !== rtype) return false;
  const entityOk =
    g.entityId === '*' ||
    g.entityId === id ||
    (g.includeDescendants && isDescendant(rtype, id, g.entityId));
  if (!entityOk) return false;
  // create/delete are structural — scoped to the entity, not a field path.
  if (need === 'create' || need === 'delete') return true;
  return pathCovers(g.pathPrefix, subPath ?? '');
}

/** Union over grants: any grant that allows ⇒ allowed. */
export function evaluateAccess(
  grants: Grant[],
  key: string,
  need: Right,
  isDescendant: IsDescendant
): boolean {
  return grants.some((g) => grantAllows(g, key, need, isDescendant));
}

/** Grantee ids that cover a requester: itself, its owning server, and '*'. */
export function granteeCandidates(requester: string): string[] {
  const server = participantServer(requester);
  return server === requester ? [requester, '*'] : [requester, server, '*'];
}

// --- Subscriptions ----------------------------------------------------------
//
// A subscription is a peer's *interest* — same (entity × path) shape as a grant,
// minus rights. The mesh admits one when a read grant overlaps it and projects
// every outgoing message through the recipient's grants (grants.ts).
// `grantCoversSubscription` below is the stricter full-cover check (admit once,
// never recheck per write). The descendants axis is resolved by the injected
// containment {@link IsDescendant}.

export interface Subscription {
  entityRtype: string;
  entityId: string;
  includeDescendants: boolean;
  pathPrefix: string;
}

/** Does a read grant cover an *entire* subscription (breadth containment), so it
 *  can be admitted once and never rechecked per write? */
export function grantCoversSubscription(
  g: Grant,
  sub: Subscription,
  isDescendant: IsDescendant
): boolean {
  if (!g.rights.read) return false;
  if (g.entityRtype !== '*' && g.entityRtype !== sub.entityRtype) return false;
  const entityCovered =
    g.entityId === '*' ||
    (g.includeDescendants
      ? g.entityId === sub.entityId ||
        isDescendant(sub.entityRtype, sub.entityId, g.entityId)
      : g.entityId === sub.entityId && !sub.includeDescendants);
  if (!entityCovered) return false;
  // grant's path prefix must be at or above the subscription's (covers it).
  return pathCovers(g.pathPrefix, sub.pathPrefix);
}

/** Does a write to `key` fall within a subscription's interest? (reuses the
 *  grant matcher treating the subscription as a read grant). */
export function subscriptionMatches(
  sub: Subscription,
  key: string,
  isDescendant: IsDescendant
): boolean {
  return grantAllows(
    { ...sub, grantee: '', rights: { read: true } },
    key,
    'read',
    isDescendant
  );
}

// --- Typed containment hierarchy (re-exported; see ./containment) -----------
export {
  ContainmentIndex,
  type ContainmentSchema,
  type SchemaProvider,
  type StructuralCheck,
} from './containment.js';
