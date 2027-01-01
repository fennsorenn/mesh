/**
 * Wire protocol — the messages peers exchange. JSON-serializable; transports
 * carry them opaquely. Reuses the HLC + subscription shapes from
 * ./sync.ts.
 */
import type { Place } from './containment.js';
import type { FieldWrite } from './paths.js';
import type { LayerWrite } from './replica.js';
import type { KeyStatement } from './signing.js';
import type { Grant, HLC, NodeRef, Subscription } from './sync.js';

export type DocOp =
  | 'upsert'
  | 'patch'
  | 'fields'
  | 'layer'
  | 'move'
  | 'remove'
  | 'restore'
  | 'unsave';

/** One write. `op:'patch'` with a `path` sets that path; without a path it is
 *  a merge-patch (`data` is a partial flattened to leaves on apply, all leaves
 *  sharing one stamp). `op:'fields'` writes several paths (`data`: a list of
 *  FieldWrite, paths.ts), which can also remove keys; receivers see it as a
 *  patch. These write the document on the channel it is based on (`ch`);
 *  `op:'layer'` writes or clears values on another one (`data`: a list of
 *  LayerWrite, replica.ts; one with its own stamp keeps it). `op:'move'` changes only where the document sits (`at`,
 *  stamped `v`). `op:'remove'` takes everything below the document too: the
 *  home sends each subscriber a remove for every document it was served.
 *  `op:'restore'` asks the home to bring back the subtree a remove of `id`
 *  took (`data`: that remove's stamp, `at`: where it sat); it answers with
 *  upserts. `op:'unsave'` asks it to undo the save of `id` (`data`: an
 *  UnsaveRequest); it answers with the document's state, or its removal. */
export interface OpEnvelope {
  t: 'op';
  rtype: string;
  op: DocOp;
  id: string;
  path?: string;
  data?: unknown;
  v?: HLC;
  /** Where the document sits. On every whole-document upsert, so a receiver
   *  that doesn't hold the document can place it; its stamp is `v` unless
   *  it carries its own (a replace of a document placed earlier). On a move:
   *  where to. */
  at?: Place;
  /** On an upsert: this is the document's whole state, with the stamps of the
   *  fields written since `v`. The receiver takes it in place of what it
   *  holds, whatever the stamps there (a write it was passed was refused),
   *  and puts its own unanswered writes back on top. */
  state?: Record<string, HLC>;
  /** originating participant (loop suppression; HLC tiebreak id). */
  origin: string;
  /** Who created the document, on an upsert of one that isn't persisted, where
   *  that is not `origin`. */
  by?: string;
  /** channel name. */
  ch: string;
  /** opId — present when the writer wants the authority's ack. */
  ack?: string;
  /** Its writer's signature (signing.ts), on the way to the document's home:
   *  over all writes with an `ack` it sent together, on each of them; one
   *  without has its own. Whoever passes one on leaves it as it came. */
  sig?: string;
  /** With `sig`: what to add to its clock fields (`ModelDecl.clockFields`) to
   *  have them on the sender's clock, since they still are on the writer's. */
  skew?: number;
}

/** Undo a save: the document goes back to the channel it was based on while
 *  `by`, who created it, is still there, and is removed otherwise. */
export interface UnsaveRequest {
  base: string;
  by: string;
  /** Puts back what the save changed. */
  writes: FieldWrite[];
}

/** Subscription interest + optional channel selection: which layers to
 *  send. The documents themselves always are. */
export type SubscriptionRequest =
  | (Subscription & { channels?: string[]; unit?: undefined })
  | UnitRequest;

/** A subscription to the unit document `unit` is in (units.ts): its nearest
 *  lazy ancestor-or-self and the non-lazy documents below that, down to the
 *  next lazy ones, of whatever type. */
export interface UnitRequest {
  unit: NodeRef;
  /** Other types the document may be of, for a source that has to load it. */
  as?: readonly string[];
  channels?: string[];
  types?: undefined;
  root?: undefined;
}

/** What a subscription selects. `bounded`: only down to the next lazy
 *  documents below `root`, a unit. */
export type SubScope = Subscription & {
  channels?: string[];
  bounded?: true;
};

export interface SubscribeMsg {
  t: 'sub';
  subId: string;
  sub: SubscriptionRequest;
  /** The sender still holds documents of it, from before the link: a `sum`
   *  may do as the answer (repair.ts). */
  have?: true;
}

/** From the source of a subscription: one hash over the documents it gives by
 *  it inside `complete` (repair.ts). */
export interface SumMsg {
  t: 'sum';
  subId: string;
  hash: string;
  complete: SnapshotScope[];
  /** Ids left out: they changed just now. */
  except?: string[];
}

/** To the source: its hash isn't ours. Every document held there, with its
 *  hash; '' for one to be sent in any case. */
export interface SumsMsg {
  t: 'sums';
  subId: string;
  docs: Record<string, string>;
  /** As in the `sum` it answers. */
  except?: string[];
}

/** To the source: compare (it answers with a `sum`). */
export interface SumAskMsg {
  t: 'sum_ask';
  subId: string;
  /** Leave these out: a write of ours to them is on its way. */
  except?: string[];
}

export interface SnapshotDoc {
  rtype: string;
  id: string;
  doc: unknown;
  /** The document's root stamp. */
  v?: HLC;
  /** Stamps of fields written after the root (per-path LWW). Without them a
   *  field edit newer than the root — one a subscriber missed while offline —
   *  would lose to the subscriber's copy of the whole document. */
  paths?: Record<string, HLC>;
  /** Where the document sits, with its stamp. */
  at?: Place;
  /** The channel it is based on. */
  ch: string;
  /** Who created it, if it isn't persisted. */
  by?: string;
  /** Its values on other channels. */
  layers?: Record<string, LayerWrite[]>;
  /** Kept free, and not looked at: a signature of the document's home over it,
   *  with its algorithm's name like every other (`ed25519:…`). It is what a
   *  document needs to be taken from anybody else than its home. */
  sig?: string;
}

export interface SnapshotTombstone {
  rtype: string;
  id: string;
  v: HLC;
}

/** Part of a snapshot the sender answers for completely: every document it
 *  holds there (that the subscription selects) is in `docs`, so what the
 *  receiver holds there and the snapshot lacks is gone at the sender.
 *  `root: null` means the whole tree of `home`; on a server that includes
 *  the homes of its participants (tabs), which it caches while they are
 *  linked. With a `root`, the scope is the subtree under it, a cache the
 *  sender holds of another home, listed only while the sender's own
 *  subscription to that home is active. */
export interface SnapshotScope {
  /** A peer address. */
  home: string;
  /** The root of the sender's cached subtree, or null for all of `home`. */
  root: NodeRef | null;
  /** Complete only down to the next lazy documents below `root`. */
  bounded?: true;
}

export interface SubOkMsg {
  t: 'sub_ok';
  subId: string;
  docs: SnapshotDoc[];
  /** Tombstones of documents outside every `complete` scope: inside one,
   *  the document's absence from `docs` says enough. */
  tombstones: SnapshotTombstone[];
  /** Where the snapshot is complete (see SnapshotScope). A peer that is not
   *  a document's home, nor a server caching it under a current
   *  subscription, never vouches for it: a tab lists only its own home. */
  complete: SnapshotScope[];
  /** authority clock at snapshot time. */
  watermark: HLC;
  /** For a subscription to a unit: the unit's root. */
  unit?: NodeRef;
  /** What the unit's root sits below, nearest first, up to its home: the
   *  subscriber may hold none of it, and has to know whose tree it is in and
   *  which grants cover it. What no grant of its covers is left out. */
  above?: NodeRef[];
  /** The subscriber already gets that unit, by this subscription of its:
   *  `docs` is empty. (This one itself: only what is `above` changed.) */
  same?: string;
  /** Only the documents that a comparison found to differ (repair.ts): what
   *  is neither in `docs` nor `gone` is the same on both sides. */
  compared?: { gone: string[] };
}

/** What documents sit below that the receiver isn't shown, but has documents
 *  under (of a type it wasn't granted or doesn't subscribe). Comes before the
 *  first of those, and again when something above changes. */
export interface AboveMsg {
  t: 'above';
  /** `up`: from nearest to the home `of` is in, which ends it. What no grant of
   *  the receiver covers is left out. */
  docs: { of: NodeRef; up: NodeRef[] }[];
}

export interface SubErrMsg {
  t: 'sub_err';
  subId: string;
  reason: string;
}

/** The subscription is held, not refused: no grant covers it yet. It is
 *  admitted — and answered with `sub_ok` — when one appears. */
export interface SubWaitMsg {
  t: 'sub_wait';
  subId: string;
  /** What it asks for is being loaded: the answer follows. */
  loading?: true;
}

/** How a delivered grant concerns the recipient:
 *  'yours'     – it lets the recipient (or its server) do something;
 *  'delegated' – issued by the recipient's upstream to someone else, so the tab
 *                can check direct peers (principle 8);
 *  'chain'     – issued by a server to its own tabs, narrowing a grant the
 *                recipient (or the recipient's upstream) issued, for checking. */
export type DeliveredGrant = Grant & { kind: 'yours' | 'delegated' | 'chain' };

/** Grant delivery: everything the sender knows that concerns the recipient,
 *  replacing what it delivered before. Sent when the link comes up and on
 *  every change. A peer delivers the grants it issued that cover the
 *  recipient ('yours'); to a server, the grants it issued its own tabs that
 *  narrow a grant that server issued ('chain'); to its own participants also
 *  the grants it received that cover them, the grants it issued to others
 *  ('delegated') and the chain grants it received. */
export interface GrantsMsg {
  t: 'grants';
  grants: DeliveredGrant[];
}

/** Which keys tabs have, as their servers state it (signing.ts). A server
 *  sends those of its tabs to the servers it shares with, and its tabs all it
 *  knows; a tab shows its own on a direct link. */
export interface KeysMsg {
  t: 'keys';
  keys: KeyStatement[];
}

export interface UnsubMsg {
  t: 'unsub';
  subId: string;
}

/** Three-outcome ack from the authority. `rejected` carries the authority's
 *  current value (+stamp) so the writer converges without a re-fetch;
 *  `corrected` carries the value the authority applied instead (it also
 *  broadcasts that correction as its own stamped write). */
export interface AckMsg {
  t: 'ack';
  opId: string;
  status: 'acked' | 'corrected' | 'rejected';
  value?: unknown;
  v?: HLC;
  /** An acked removal that took nothing: the document was written anew
   *  since. */
  lost?: true;
  /** An acked restore: the documents that came back. */
  back?: NodeRef[];
  /** The stamps of paths newer than `v`, with a refusal. */
  paths?: Record<string, HLC>;
  /** Where the authority has the document of `value`. */
  at?: Place;
  /** The channel the document of `value` is based on. */
  ch?: string;
  by?: string;
  reason?: string;
  /** The document the ack is about. Lets the egress filter project `value`
   *  down to what the requester may read (a rejected writer must not learn a
   *  value it has no read grant for). */
  rtype?: string;
  id?: string;
}

/** Clock-sync probe (NTP-style): the receiver answers immediately with a
 *  pong echoing `tSent` plus its own receive-time clock reading. */
export interface PingMsg {
  t: 'ping';
  seq: number;
  tSent: number;
}

export interface PongMsg {
  t: 'pong';
  seq: number;
  tSent: number;
  tRemote: number;
}

/** Link state: the participants the sender currently reaches over a direct
 *  link (principle 8). Sent to its server on every change, so the server
 *  stops relaying lossy traffic the sender already receives first-hand. */
export interface LinksMsg {
  t: 'links';
  peers: string[];
  /** Siblings (tabs of the same server) this tab still exchanges traffic
   *  with, over any path: their direct link stays offered (siblings.ts). */
  keep?: string[];
}

/** Who the recipient may open a direct link to (principle 8). A server tells
 *  each server it shares with (a grant either way) which of its own
 *  participants are connected; it tells its own participants everyone the
 *  servers it shares with told it. Replaces what the sender said before. */
export interface RosterMsg {
  t: 'roster';
  peers: string[];
  /** To a server's own participant: for each sibling in `peers`, what the
   *  relay leg from the server to it costs (round trip, ms), to weigh the
   *  direct link against (siblings.ts). */
  cost?: Record<string, number>;
}

/** Link-setup data (e.g. WebRTC offer/answer/ICE) for a participant we have
 *  no link to yet, routed through the servers in between. `from` is checked
 *  hop by hop: only the participant itself or its own server may vouch. */
export interface SignalMsg {
  t: 'signal';
  to: string;
  from: string;
  data: unknown;
}

/** Ask a peer for a blob's bytes (see blobs.ts). They come back as binary
 *  frames carrying `rid`, or as a {@link BlobErrMsg}. */
export interface BlobGetMsg {
  t: 'blob_get';
  rid: string;
  hash: string;
  /** Byte offset to start from (a multiple of the chunk size); default 0. */
  offset?: number;
  /** Chunks the sender may send before it waits for a {@link BlobMoreMsg}.
   *  Absent (an older receiver): send every chunk at once. */
  window?: number;
}

/** Receiver → sender: chunks below `upTo` (absolute index) may be sent. */
export interface BlobMoreMsg {
  t: 'blob_more';
  rid: string;
  upTo: number;
}

/** Receiver → sender: stop this transfer. */
export interface BlobCancelMsg {
  t: 'blob_cancel';
  rid: string;
}

export interface BlobErrMsg {
  t: 'blob_err';
  rid: string;
  reason: 'not_found' | 'denied' | 'too_large' | 'unsupported';
}

/** Several committed writes that belong together — what one
 *  `MeshPeer.batch` issued (a subtree delete, a paste, a multi-select edit) —
 *  as ONE message. Its guarded writes have one home, which decides the set
 *  whole (protocol 4): it checks every op before it applies any, commits an
 *  accepted set as a unit (persistence included) and acks every op with the
 *  same verdict; a set whose writes belong to two homes is refused. Every
 *  receiver applies an accepted set in order with observers notified once it
 *  is all in, so nobody sees half of it. A peer on the way passes the set on
 *  toward its home, or refuses it when it is the writer's way there and
 *  can't reach it. Each op keeps its own `ack`, so writers await their
 *  writes as before. Only stamped ops travel in a tx. */
export interface TxMsg {
  t: 'tx';
  ops: OpEnvelope[];
}

/** "Forget these, they are not deleted": the sender stopped holding these
 *  documents (it dropped a cache: an unsubscribe, a lost grant, a complete
 *  snapshot that lacked them, a short-lived home whose link dropped). Sent
 *  to every subscriber that was served them; the receiver forgets them too,
 *  unless it holds them for another reason, without a tombstone. Accepted
 *  only from a peer the receiver subscribes to. */
export interface DropMsg {
  t: 'drop';
  docs: { rtype: string; id: string }[];
  /** Answers a refused write: only a held document goes, its tombstone
   *  stays. */
  refused?: true;
}

/** The link to who wrote these dropped, so what lives only as long as its
 *  writer goes (`ChannelProps.endsWithWriter`): documents, with everything
 *  below them, and values in layers. Sent by a peer that passed them on, to
 *  whoever it passed them to; accepted only for what came from it. A document
 *  that was saved stays, but can't go back to what it was before. */
export interface GoneMsg {
  t: 'gone';
  /** `by`: who created it. */
  docs: { rtype: string; id: string; by: string }[];
  /** `v`: the stamp of the value that goes; a newer one stays. */
  layers: {
    rtype: string;
    id: string;
    ch: string;
    paths: { path: string; v: HLC }[];
  }[];
}

/** To or from a mailbox (mailbox.ts), routed: `to` is the home that hosts it, or
 *  the participant that sent or subscribed; servers between pass it on. `box`:
 *  the mailbox ('' if it is about all of them). */
export interface MailMsg {
  t: 'mail';
  to: string;
  from: string;
  box: string;
  body: MailBody;
  /** What to add to the times in it to have them on the sender's clock, since
   *  they still are on that of who wrote it. */
  skew?: number;
}

export type MailBody =
  /** A message for the mailbox. `waitMs`: a request, whose sender waits that
   *  long. `sig`: its sender's signature (signing.ts), which the home checks,
   *  unless the mailbox's channel isn't signed. `noAck`: it may get lost, and
   *  only a refusal is said. */
  | {
      k: 'send';
      type: string;
      id: string;
      data: unknown;
      v: HLC;
      waitMs?: number;
      noAck?: boolean;
      sig?: string;
    }
  /** The mailbox has it, or why not. */
  | { k: 'sent'; id: string; reason?: string }
  /** Subscribe, or go on after a gap: `after` is the last message that came,
   *  `done` the last one before which all are handled. `keepMs` null: for
   *  good. */
  | {
      k: 'sub';
      type: string;
      name: string;
      keepMs: number | null;
      after: number;
      done: number;
    }
  | { k: 'unsub'; name: string }
  /** It is: until this comes, `unsub` is sent again. */
  | { k: 'ended'; name: string }
  /** Subscribed: what follows comes after message `at`. `anew`: the numbers
   *  start over. */
  | { k: 'ok'; name: string; at: number; anew?: boolean }
  /** Not (or no longer): no such mailbox, or no grant. `again` follows once
   *  there is. */
  | { k: 'wait'; name: string }
  /** From a server between: the mailbox's home isn't linked. */
  | { k: 'off' }
  /** Subscribe again: it can work now. */
  | { k: 'again' }
  /** A message for a subscriber. `seq`: its number, `prev`: that of the one sent
   *  before it; neither on a lossy mailbox. `asks`: it may be replied to. */
  | {
      k: 'mail';
      name: string;
      id: string;
      by: string;
      at: number;
      data: unknown;
      seq?: number;
      prev?: number;
      asks?: boolean;
    }
  | { k: 'done'; name: string; seq: number }
  | { k: 'reply'; name: string; id: string; data?: unknown; error?: string }
  | { k: 'answer'; id: string; data?: unknown; error?: string }
  /** From a server between: the subscriber's link to it dropped. */
  | { k: 'away' };

/** The first message on every new link, both ways: which mesh protocol and
 *  which document types and channels the sender declares. Nothing else flows over the
 *  link until both sides have sent theirs and they match; on a mismatch the
 *  link stays unused and `MeshStatus.incompatible` reports it. Peers upgrade
 *  together: there is no negotiation of features. */
export interface VersionMsg {
  t: 'version';
  /** {@link MESH_PROTOCOL} of the sender's mesh package. */
  protocol: number;
  /** The hash of the sender's declarations: its document types and channels,
   *  and `MeshPeerConfig.modelsVersion` (see `declarationHash`). */
  models: string;
  /** The sender's public key (signing.ts). */
  key: string;
}

/** Version of the wire protocol. Bump it with any change to the messages or
 *  their meaning that an older peer would misread. */
export const MESH_PROTOCOL = 7;

/** One value of a shape: where it is (keys of objects, indices of arrays;
 *  first the path, in a list of writes), and how it is sent: a number in 8
 *  bytes or, rounded to that by its writer, 4 (`f`); as JSON; or not at all,
 *  being always the same. */
export type ShapeCol =
  | [at: (string | number)[], as: 'n' | 'f' | 'j']
  | [at: (string | number)[], as: 'c', is: unknown];

/** What the frames say that `of` numbers `n` (shapes.ts). Before the first of
 *  them on a link. */
export interface ShapeMsg {
  t: 'shape';
  of: string;
  n: number;
  /** The data is a list of writes. */
  list?: boolean;
  cols: ShapeCol[];
}

export type MeshMessage =
  | ShapeMsg
  | TxMsg
  | DropMsg
  | GoneMsg
  | MailMsg
  | VersionMsg
  | BlobGetMsg
  | BlobMoreMsg
  | BlobCancelMsg
  | BlobErrMsg
  | RosterMsg
  | SignalMsg
  | LinksMsg
  | GrantsMsg
  | KeysMsg
  | SubWaitMsg
  | OpEnvelope
  | SubscribeMsg
  | SumMsg
  | SumsMsg
  | SumAskMsg
  | SubOkMsg
  | AboveMsg
  | SubErrMsg
  | UnsubMsg
  | AckMsg
  | PingMsg
  | PongMsg;

const encoded = new WeakMap<object, string>();

/** Serialize a message for a transport. Cached per message object: a fan-out
 *  hands the SAME envelope to every recipient whose grants let it see all of
 *  it (egress returns the message unchanged), so a frame sent to ten tabs is
 *  serialized once, not ten times. Transports should use this rather than
 *  calling JSON.stringify themselves. Messages are never mutated after
 *  sending, which is what makes the cache safe. */
export function encode(msg: MeshMessage): string {
  let s = encoded.get(msg);
  if (s === undefined) {
    s = JSON.stringify(msg);
    encoded.set(msg, s);
  }
  return s;
}

// --- binary frames ----------------------------------------------------------------

const enc = new TextEncoder();
const dec = new TextDecoder();

/** `[u32 BE header length][header JSON][payload]`. */
export function encodeFrame(header: object, payload: Uint8Array): Uint8Array {
  const h = enc.encode(JSON.stringify(header));
  const out = new Uint8Array(4 + h.length + payload.length);
  new DataView(out.buffer).setUint32(0, h.length);
  out.set(h, 4);
  out.set(payload, 4 + h.length);
  return out;
}

export function decodeFrame(
  frame: Uint8Array
): { header: Record<string, unknown>; payload: Uint8Array } | null {
  if (frame.length < 4) return null;
  const len = new DataView(
    frame.buffer,
    frame.byteOffset,
    frame.byteLength
  ).getUint32(0);
  if (4 + len > frame.length) return null;
  try {
    const header = JSON.parse(dec.decode(frame.subarray(4, 4 + len)));
    if (!header || typeof header !== 'object') return null;
    return { header, payload: frame.subarray(4 + len) };
  } catch {
    return null;
  }
}
