/**
 * The core sync model: HLC stamps, participant ids, addressing helpers, the
 * (root, types, rights) grant model and subscriptions. Taken from vspark's
 * `@vspark/shared/sync` without its legacy envelope bus (SyncEnvelope,
 * SubscriptionHub), which the mesh does not use.
 */

/** Hybrid logical clock: wall-clock millis + tiebreak counter + origin peer.
 *  Gives a total, machine-agreed ordering without synchronized clocks.
 *  Populated in Phase 4; absent before that. */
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
// endpoint. See dev-notes/plans/live-mesh.md.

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
// A grant is (root node, types, rights): `grantee` may do `rights` on
// documents of `types` at or below `root` in the containment tree. The root
// may be any node, a home root included. Grants are explicit whitelists: there
// is no "any id" and no "any type". Rights rule (Decided): read and update
// cover the root itself and everything below it; create covers children of
// the root and anything below; delete covers everything below the root and
// never the root itself. Per-peer access is the union of matching grants.
// Grants are per document: there are no field-level grants. A grant may name
// the grant it narrows (`narrows`), which forms a delegation chain the root
// issuer checks (packages/mesh/src/grants.ts `applyChains`). See
// dev-notes/modules/mesh.md § Grants.

export type Right = 'read' | 'update' | 'create' | 'delete';
/** What a grant allows. `read` and `update` can be limited to some channels
 *  by listing them. Whoever may read a document always gets its base (see
 *  channels.ts), whatever the list. `create` and `delete` are about the
 *  document as a whole. */
export interface Rights {
  read?: boolean | readonly string[];
  update?: boolean | readonly string[];
  create?: boolean;
  delete?: boolean;
}

/** Does `r` (a right of a grant) reach `channel`? */
export function rightCovers(
  r: Rights[Right],
  channel: string | undefined
): boolean {
  if (!Array.isArray(r)) return r === true;
  return channel === undefined || r.includes(channel);
}

/** A node of a document tree. */
export interface NodeRef {
  rtype: string;
  id: string;
}

/**
 * A grant: `grantee` may do `rights` on documents of `types` at or below
 * `root`. Rights rule: read/update cover the root and below; create covers
 * children of the root and below; delete covers below the root, never the
 * root. A grant to a server covers its participants (granteeCandidates).
 */
export interface Grant {
  /** Unique per issuer; stable where others refer to it (narrows). */
  id: string;
  /** Peer id of the peer that issued it. */
  issuer: string;
  /** Peer id (a server or a participant), or '*' for everyone. */
  grantee: string;
  root: NodeRef;
  /** Document types covered, root included. Non-empty. */
  types: readonly string[];
  rights: Rights;
  /** The grantee's public key (signing.ts): what it, and whatever a server
   *  says of its tabs, is checked with. Left out for a server, the issuer
   *  writes in the one it shows on its first direct link; from then on no
   *  other counts. */
  key?: string;
  /** Id of the grant (issued to `issuer`, by someone else) this one narrows. */
  narrows?: string;
  /** The app's description of what this grant offers, for listing it
   *  ("Shared with you"). The mesh copies it onto the receiving peer's share
   *  document and never interprets it. *Inferred* (phase 5 of
   *  dev-notes/plans/mesh-home-tree.md). */
  offer?: GrantOffer;
}

/** What a grant offers, as the app describes it (see {@link Grant.offer}). */
export interface GrantOffer {
  /** Display name at issue time (e.g. the scene's name). */
  name?: string;
  /** App-defined kind, e.g. 'scene' | 'object'. Grants without an `offer`
   *  still make a share document; the app's list decides what to show. */
  kind?: string;
}

/** Id of the share document for the grants `home` issued on `rootId`: one per
 *  (remote home, shared root). Deterministic, so a mount can name its share
 *  before the share exists. */
export function shareIdFor(home: string, rootId: string): string {
  return `share:${home}:${rootId}`;
}

/** What a peer passes when issuing: id optional (generated), issuer = itself. */
export type GrantInput = Omit<Grant, 'id' | 'issuer'> & { id?: string };

/** The document a right is checked on. `parentId` is for callers that have
 *  not placed a new document in their containment index (legacy path). */
export interface GrantTarget {
  rtype: string;
  id: string;
  parentId?: string | null;
}

/** Resolves containment (injected by the host: the mesh's containment
 *  index). Returns true if `childId` is below `ancestorId`. Containment spans
 *  types (a behavior sits below its scene node, a scene root below its
 *  project); `rtype` is the child's type, which the mesh's walk does not use. */
export type IsDescendant = (
  rtype: string,
  childId: string,
  ancestorId: string
) => boolean;

/** Does a single grant authorize `need` on the target document? The root
 *  match compares ids only: ids are unique across types. */
export function grantAllows(
  g: Grant,
  t: GrantTarget,
  need: Right,
  isDescendant: IsDescendant,
  /** The channel the right is needed on; without one, on any. */
  channel?: string
): boolean {
  if (!rightCovers(g.rights[need], channel) || !g.types.includes(t.rtype))
    return false;
  const atRoot = t.id === g.root.id;
  const below =
    t.parentId !== undefined && need === 'create'
      ? t.parentId !== null &&
        (t.parentId === g.root.id || isDescendant('', t.parentId, g.root.id))
      : isDescendant(t.rtype, t.id, g.root.id);
  if (need === 'read' || need === 'update') return atRoot || below;
  return !atRoot && below;
}

/** Union over grants: any grant that allows ⇒ allowed. */
export function evaluateAccess(
  grants: readonly Grant[],
  t: GrantTarget,
  need: Right,
  isDescendant: IsDescendant
): boolean {
  return grants.some((g) => grantAllows(g, t, need, isDescendant));
}

/** Grantee ids that cover a requester: itself, its owning server, and '*'
 *  (everyone: the "share with everyone connected" share). */
export function granteeCandidates(requester: string): string[] {
  const server = participantServer(requester);
  return server === requester ? [requester, '*'] : [requester, server, '*'];
}

/** Is `child` a valid narrowing of `parent`: it names it, its root is at or
 *  below the parent's root, its types are a subset and its rights a subset.
 *  The root rule is monotone, so this gives the child no right the parent
 *  lacks. */
export function grantNarrows(
  child: Grant,
  parent: Grant,
  isDescendant: IsDescendant
): boolean {
  if (child.narrows !== parent.id) return false;
  if (
    child.root.id !== parent.root.id &&
    !isDescendant(child.root.rtype, child.root.id, parent.root.id)
  )
    return false;
  if (!child.types.every((t) => parent.types.includes(t))) return false;
  return (Object.keys(child.rights) as Right[]).every(
    (r) => {
      const mine = child.rights[r];
      const theirs = parent.rights[r];
      if (!mine || theirs === true) return true;
      return (
        Array.isArray(theirs) &&
        Array.isArray(mine) &&
        mine.every((c) => theirs.includes(c))
      );
    }
  );
}

// --- Subscriptions ----------------------------------------------------------
//
// A subscription is a peer's interest, in the grant vocabulary minus rights:
// documents of `types`, at or below `root` if given. The mesh admits one when
// a read grant overlaps it and filters every outgoing document through the
// recipient's grants (per document; packages/mesh/src/peer.ts `readable`).
// `grantCoversSubscription` below is the stricter full-cover check the legacy
// SubscriptionHub uses. Revalidation drops subscriptions whose covering grant
// was revoked (evict-on-revoke).

/** An interest: documents of `types`, at or below `root` if given; without a
 *  root, every document of those types the source lets the subscriber read
 *  (egress filters per document). */
export interface Subscription {
  types: readonly string[];
  root?: NodeRef;
}

/** Does document (rtype, id) fall within a subscription's interest? */
export function subscriptionMatches(
  sub: Subscription,
  rtype: string,
  id: string,
  isDescendant: IsDescendant
): boolean {
  if (!sub.types.includes(rtype)) return false;
  if (!sub.root) return true;
  return id === sub.root.id || isDescendant(rtype, id, sub.root.id);
}
