/** Small helpers of the parts of a peer: no state. */
import type { WriteHandle, WriteOutcome } from '../collection.js';
import type { Place, Position } from '../containment.js';
import { isOrderKey } from '../fracIndex.js';
import { LazyRefusal } from '../lazy.js';
import { deepEqual, type FieldWrite, getPath } from '../paths.js';
import type { LayerWrite } from '../replica.js';
import {
  compareHLC,
  type Grant,
  type GrantInput,
  type HLC,
  participantServer,
  randomUUID,
  type Right,
  rightCovers,
} from '../sync.js';
import type {
  DocOp,
  MeshMessage,
  OpEnvelope,
  SnapshotDoc,
  SubScope,
  UnsaveRequest,
} from '../wire.js';
import type {
  AnyCollection,
  Resolved,
  Spot,
  UndoEntry,
  UndoOp,
  UndoStep,
  Waiting,
} from './types.js';

/** How many documents' homes `lastHomes` holds. */
export const MAX_LAST_HOMES = 10_000;

/** Thrown out of `MeshPeerConfig.commitSet`'s `apply` to roll a refused
 *  set back. */
export class SetRefused extends Error {}

/** How often sibling rosters and kept links are re-checked. */
export const SIBLING_TICK_MS = 1_000;

/** How long, in ack timeouts, a timed-out write waits for a late ack. */
export const LATE_ACK_GRACE = 10;

/** One `subscribe()` call: what the caller wants, served by every source
 *  that holds it (see `sourcesFor`). The set of sources follows the grants
 *  and links this peer has; the caller keeps one handle throughout. */
/** What a subscription to a unit selects until a source has placed it. */
export const NO_UNIT_YET: SubScope = { types: [], bounded: true };

/** Connect-time convergence burst: N extra pings, this many ms apart. */
export const CLOCK_BURST = 4;

/** How long a new link waits for its first clock sample before subscribing
 *  anyway (a peer that never answers pings must still get data). */
export const CLOCK_HANDSHAKE_TIMEOUT_MS = 1000;

export const CLOCK_BURST_MS = 250;

/** Steady-state drift-tracking cadence. */
export const CLOCK_INTERVAL_MS = 10_000;

/** Sliding sample window for the minimum-delay filter. */
export const CLOCK_WINDOW = 8;

export const uuid = (): string => randomUUID();

/** Does `g` let its grantee write document (rtype, id) in any way? The
 *  grantor checks the right a write needs itself; this only says whether
 *  writes to the document are its to decide. */
export function writesEntity(
  g: Grant,
  rtype: string,
  id: string,
  isDescendant: (rtype: string, id: string, ancestor: string) => boolean,
  /** Only for a write to this layer. */
  layer?: string
): boolean {
  return (
    (layer !== undefined
      ? rightCovers(g.rights.update, layer)
      : !!g.rights.update ||
        g.rights.create === true ||
        g.rights.delete === true) &&
    g.types.includes(rtype) &&
    (id === g.root.id || isDescendant(rtype, id, g.root.id))
  );
}

/** Do two grants (issued or to issue) say the same? Ids are compared too. */
export function sameGrant(
  a: Grant | GrantInput,
  b: Grant | GrantInput
): boolean {
  return (
    a.id === b.id &&
    a.grantee === b.grantee &&
    a.root.rtype === b.root.rtype &&
    a.root.id === b.root.id &&
    a.narrows === b.narrows &&
    deepEqual(a.offer, b.offer) &&
    a.types.length === b.types.length &&
    a.types.every((t) => b.types.includes(t)) &&
    (['read', 'update', 'create', 'delete'] as Right[]).every((r) =>
      deepEqual(a.rights[r] || false, b.rights[r] || false)
    )
  );
}

/** Longest order key before the siblings' keys are spread anew. */
export const MAX_ORDER_KEY = 40;

/** Dedup window per origin, and how many origins are tracked. */
export const SEEN_WINDOW = 1024;

export const SEEN_ORIGINS = 4096;

/** A participant's grants, compared to see whether they changed. */
export function grantsKey(grants: Grant[]): string {
  return JSON.stringify(grants);
}

export function done(o: WriteOutcome): WriteHandle {
  return { ack: Promise.resolve(o) };
}

export const resolveEntry =
  (collections: Map<string, AnyCollection>) =>
  (e: UndoEntry | UndoStep): Resolved =>
    'undo' in e && typeof e.undo === 'function'
      ? { step: e }
      : { e: e as UndoEntry, col: collections.get((e as UndoEntry).rtype) };

export function makeUndoEntry(
  rtype: string,
  id: string,
  prev: { doc: unknown; spot?: Spot },
  next: { doc: unknown; spot?: Spot }
): UndoEntry {
  const before = prev.doc;
  const after = next.doc;
  const op: UndoOp =
    before === undefined
      ? 'created'
      : after === undefined
        ? 'removed'
        : 'modified';
  return { rtype, id, op, before, after, from: prev.spot, to: next.spot };
}

export function errMsg(e: unknown): string {
  if (e instanceof LazyRefusal) {
    // The reason is the contract; the detail says what to declare or fix.
    console.warn(`[mesh] write refused: ${e.message}`);
    return e.reason;
  }
  return e instanceof Error ? e.message : String(e);
}

/** The write that gives `path` the value it has in `doc`. */
export function fieldAt(doc: unknown, path: string): FieldWrite[] {
  const value = getPath(doc, path);
  return [value === undefined ? { path, gone: true } : { path, value }];
}

/** Are the stamps in `msg` numbers a clock can count on from? */
export function soundStamps(msg: MeshMessage): boolean {
  const ok = (v: HLC | undefined): boolean =>
    v === undefined ||
    (!!v &&
      Number.isSafeInteger(v.t) &&
      Number.isSafeInteger(v.c) &&
      v.t >= 0 &&
      v.c >= 0 &&
      v.t <= MAX_STAMP &&
      v.c <= MAX_STAMP &&
      typeof v.n === 'string');
  const all = (vs: Record<string, HLC> | undefined): boolean =>
    !vs || Object.values(vs).every(ok);
  const layers = (ws: unknown): boolean =>
    isFieldWrites(ws) && ws.every((w: LayerWrite) => ok(w.v));
  const op = (o: OpEnvelope): boolean =>
    ok(o.v) && ok(o.at?.v) && (o.op !== 'layer' || layers(o.data));
  switch (msg.t) {
    case 'op':
      return op(msg);
    case 'tx':
      return Array.isArray(msg.ops) && msg.ops.every(op);
    case 'ack':
      return (
        ok(msg.v) &&
        all(msg.paths) &&
        (!msg.at || (isPlace(msg.at) && ok(msg.at.v)))
      );
    case 'sub_ok':
      return (
        ok(msg.watermark) &&
        msg.docs.every((d) => ok(d.v) && all(d.paths) && ok(d.at?.v)) &&
        msg.tombstones.every((t) => ok(t.v)) &&
        msg.docs.every((d) => Object.values(d.layers ?? {}).every(layers))
      );
    case 'mail':
      return msg.body?.k !== 'send' || ok(msg.body.v);
    default:
      return true;
  }
}

/** Leaves room to count: beyond 2^53 a step up is no longer a new number. */
export const MAX_STAMP = 2 ** 52;

/** A refused write stamped further ahead than this (ms) doesn't set our clock. */
export const FAR_AHEAD = 10 * 60_000;

/** Does it write to fields of a document, not the whole of it? */
export function isFieldWrite({ write }: Pick<Waiting, 'write'>): boolean {
  return write.op === 'patch' || write.op === 'fields';
}

/** The newest stamp among `writes`, which all have one. */
export function newest(writes: readonly LayerWrite[]): HLC {
  return writes
    .map((w) => w.v!)
    .reduce((a, b) => (compareHLC(a, b) > 0 ? a : b));
}

export function isFieldOp(env: OpEnvelope): boolean {
  return (
    env.op === 'patch' ||
    env.op === 'fields' ||
    (env.op === 'upsert' && !!env.path)
  );
}

/** `docs` with each one after the one it sits under. */
export function parentsFirst(docs: readonly SnapshotDoc[]): SnapshotDoc[] {
  const byId = new Map(docs.map((d) => [d.id, d]));
  const out = new Set<SnapshotDoc>();
  for (const d of docs) {
    const up: SnapshotDoc[] = [];
    let cur: SnapshotDoc | undefined = d;
    while (cur && !out.has(cur) && !up.includes(cur)) {
      up.push(cur);
      cur = byId.get(cur.at?.parent?.id ?? '');
    }
    for (const u of up.reverse()) out.add(u);
  }
  return [...out];
}

/** Did `peer` send its own write, or one of its participants'? */
export function cameFrom(peer: string, env: OpEnvelope): boolean {
  return peer === env.origin || peer === participantServer(env.origin);
}

/** What waited, and comes too late. */
export const CLOSED: WriteOutcome = { status: 'rejected', reason: 'closed' };

export function besideKey(
  parentId: string,
  id: string,
  where: Position
): string {
  return JSON.stringify([parentId, id, where]);
}

export function isStamp(v: unknown): v is HLC {
  const s = v as HLC | null | undefined;
  return (
    typeof s?.t === 'number' &&
    typeof s.c === 'number' &&
    typeof s.n === 'string'
  );
}

/** Which removal of `id`: `v` is its stamp (off the wire, for a restore). */
export function removalKey(id: string, v: unknown): string {
  const s = v as HLC | undefined;
  return JSON.stringify([id, s?.t, s?.c, s?.n]);
}

/** Is `x` (off the wire) the data of a `fields` op? */
export function isFieldWrites(x: unknown): x is FieldWrite[] {
  return Array.isArray(x) && x.every((w) => w && typeof w.path === 'string');
}

export function isUnsave(x: unknown): x is UnsaveRequest {
  const r = x as UnsaveRequest | null | undefined;
  return (
    !!r &&
    typeof r.base === 'string' &&
    typeof r.by === 'string' &&
    isFieldWrites(r.writes)
  );
}

/** Is `x` (off the wire) a well-formed place? */
export function isPlace(x: unknown): x is Place {
  const p = x as Place | null | undefined;
  return (
    !!p &&
    typeof p.order === 'string' &&
    (p.order === '' || isOrderKey(p.order)) &&
    (p.parent === null ||
      (typeof p.parent?.rtype === 'string' &&
        typeof p.parent.id === 'string')) &&
    (p.where === undefined || isPosition(p.where))
  );
}

export function isPosition(x: unknown): x is Position {
  const p = x as { before?: unknown; after?: unknown } | null;
  return (
    x === 'start' ||
    x === 'end' ||
    (typeof p === 'object' &&
      p !== null &&
      (typeof p.before === 'string') !== (typeof p.after === 'string'))
  );
}

/** Ends the stamp of a place the home gave another order key (settlePlace):
 *  right above the write's own, below any later one. */
export const SETTLED = '+';

export function isSettled(at: Place | undefined): boolean {
  return !!at?.v?.n.endsWith(SETTLED);
}

export function settledStamp(v: HLC): HLC {
  return { ...v, n: v.n + SETTLED };
}

/** What a write puts in place of a whole document, if it does. */
export function wholeWrites(
  op: DocOp,
  path: string | undefined,
  data: unknown
): unknown[] {
  if (op === 'fields')
    return (data as FieldWrite[]).flatMap((w) =>
      w.path === '' ? [w.gone ? undefined : w.value] : []
    );
  return (op === 'upsert' || op === 'patch') && !path ? [data] : [];
}

/** Is `x` a JSON object? */
export function isObject(x: unknown): x is Record<string, unknown> {
  return typeof x === 'object' && x !== null && !Array.isArray(x);
}

/** The id of the grant a participant issues its server on its home. */
export function homeGrantId(peerId: string): string {
  return 'home:' + peerId;
}

/** The id of the grant a server issues its own tabs under a grant `g`
 *  another server issued it (see `narrowForTabs`). */
export function viaId(g: Grant): string {
  return 'via:' + g.issuer + ':' + g.id;
}
