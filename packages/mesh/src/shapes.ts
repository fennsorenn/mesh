/**
 * Wire shapes: values that keep the same keys are sent as binary frames.
 *
 * Who writes a document's values (`OpEnvelope.origin`) watches the shape of
 * what it sends, per document, operation and path. Once the same keys have
 * come a few times it sends them once, as a `ShapeMsg`, and then frames: a
 * readable header (the envelope without its data) and the values.
 *
 * - A shape is the hull of what was seen: each frame says which of its columns
 *   are there, so a key that drops out for a while changes nothing. A new key
 *   goes as JSON until it has come often enough to be worth a new shape, more
 *   often each time, so data that never settles stays JSON.
 * - Shapes belong to the origin, which numbers them. Whoever passes a frame on
 *   passes on the bytes of its values as they came, and the shape ahead of the
 *   first of them on each link, reliably.
 * - A frame says exactly what the JSON would; precision is lost only where the
 *   writer rounded the value itself (`roundFloats`).
 * - Shapes are per document, since one holds what its frames have in common:
 *   those who may read one document must not learn from it about another.
 */
import type { FieldDecl } from './model.js';
import type { HLC } from './sync.js';
import type { FieldWrite } from './paths.js';
import { splitPath } from './paths.js';
import {
  encodeFrame,
  type MeshMessage,
  type OpEnvelope,
  type ShapeCol,
  type ShapeMsg,
} from './wire.js';

/** How a field's values are sent (`@wire`). */
export interface WireOptions {
  /** All numbers in it are rounded to this when written to a channel that isn't
   *  saved, and take 4 bytes there instead of 8. Saved values stay exact. */
  precision?: 'float32';
  /** `json`: never as a binary frame. `binary`: from the first one on. Default:
   *  once the shape has settled. */
  mode?: 'json' | 'binary';
  /** Receivers see an object's keys in the order they were written in. By
   *  default they may come in the order they were first seen in. */
  keepOrder?: boolean;
}

/** Most columns of a shape; what has more is sent as JSON. */
const MAX_COLS = 4096;
const MAX_DEPTH = 32;
/** What has fewer values is as small as JSON. */
const MIN_COLS = 3;
/** Frames in a row a new shape has to fit before it is sent: the first time,
 *  doubled with every further shape. */
const SETTLED = 2;
const MAX_SETTLED = 256;
/** After this many frames, a shape has proven itself; a column not seen for as
 *  many goes with the next shape. */
const LONG = 1000;
/** Documents (and paths in them) watched at a time. */
const MAX_SLOTS = 512;
/** Shapes kept per link and direction. Both ends drop the oldest alike. */
const MAX_SHAPES = 512;
/** Frames kept, per link, until the shape they overtook is here. */
const MAX_HELD = 32;
/** A longer text isn't taken for one that never changes. */
const MAX_CONST = 256;

type Kind = ShapeCol[1];

interface Leaf {
  segs: (string | number)[];
  kind: Kind;
  /** kind 'c': its value. */
  is?: unknown;
  /** The frame it was last in. */
  seen: number;
  /** Its value in the frame at hand. */
  now?: unknown;
  /** Its column in the shape in use. */
  col: number;
  order: number;
}

interface Node {
  segs: (string | number)[];
  /** The numbers below are rounded. */
  f32: boolean;
  /** A path of a list of writes: which one, in their order. */
  nth?: number;
  keys?: Map<string, Node>;
  items?: Node[];
  leaf?: Leaf;
}

/** A shape as frames are read and written by it. */
interface Shape {
  of: string;
  n: number;
  /** `data` is a list of writes; the first segment is their path. */
  list: boolean;
  cols: ShapeCol[];
  msg: ShapeMsg;
  text: string;
  /** Bytes of the bitmap. */
  bits: number;
  /** A column can hold a blob reference. */
  blobs: boolean;
  build?: Build;
}

interface Slot {
  root: Node;
  leaves: Leaf[];
  /** Frames looked at. */
  frame: number;
  /** Frames in a row that changed nothing about `leaves`. */
  steady: number;
  /** Paths of writes seen, for `Node.nth`. */
  paths: number;
  issued: number;
  shape?: Shape;
  json: boolean;
  eager: boolean;
  keepOrder: boolean;
}

/** Values as they travel. */
interface Body {
  shape: Shape;
  bytes: Uint8Array;
  /** Our own: the stamp it was sent with, in case `data` is written again. */
  v?: HLC;
}

interface LinkShapes {
  /** What it was told, by origin and number. */
  told: Map<string, string>;
  /** What it told us. */
  known: Map<string, Shape>;
  held: Frame[];
}

/** A frame, taken apart (`decodeFrame`). */
export interface Frame {
  header: Record<string, unknown>;
  payload: Uint8Array;
}

const text = new TextEncoder();
const untext = new TextDecoder();
const key = (of: string, n: number): string => `${n} ${of}`;
const NO_BLOBS = new WeakSet<object>();

/** `data` came in a frame that holds no blob reference. */
export const withoutBlobs = (data: unknown): boolean =>
  typeof data === 'object' && data !== null && NO_BLOBS.has(data);

export interface ShapesHost {
  readonly id: string;
  /** The declared fields of a type. */
  fields(rtype: string): readonly FieldDecl[] | undefined;
}

export class Shapes {
  private readonly slots = new Map<string, Slot>();
  private readonly links = new Map<string, LinkShapes>();
  /** By `data`: how it came, or was sent. */
  private readonly bodies = new WeakMap<object, Partial<Body>>();
  private readonly frames = new WeakMap<object, Uint8Array>();
  /** Numbers of an earlier run of this peer may still be known. */
  private next = Math.floor(Math.random() * 2 ** 40);

  constructor(private readonly host: ShapesHost) {}

  /** `msg` as a frame, and the shape `peer` has to be told first, if so.
   *  Undefined: it goes as JSON. */
  encode(
    peer: string,
    msg: MeshMessage
  ): { shape?: ShapeMsg; frame: Uint8Array } | undefined {
    if (msg.t !== 'op' || typeof msg.data !== 'object' || msg.data === null)
      return undefined;
    let body = this.bodies.get(msg.data);
    if (msg.origin === this.host.id && (!body || body.v !== msg.v)) {
      if (!msg.v) return undefined;
      body = { ...this.watch(msg), v: msg.v };
      this.bodies.set(msg.data, body);
    }
    const { shape, bytes } = body ?? {};
    if (!shape || !bytes || shape.of !== msg.origin) return undefined;
    let frame = this.frames.get(msg);
    if (!frame) {
      const { data: _, ...head } = msg;
      frame = encodeFrame({ ...head, shape: shape.n }, bytes);
      this.frames.set(msg, frame);
    }
    const { told } = this.link(peer);
    const k = key(shape.of, shape.n);
    if (told.get(k) === shape.text) return { frame };
    remember(told, k, shape.text);
    return { frame, shape: shape.msg };
  }

  /** `peer` says what its frames of a shape look like. Returns the frames that
   *  waited for it. */
  learn(peer: string, msg: ShapeMsg): OpEnvelope[] {
    const shape = readShape(msg);
    const link = this.link(peer);
    remember(link.known, key(shape.of, shape.n), shape);
    return link.held.splice(0).flatMap((f) => this.decode(peer, f) ?? []);
  }

  /** The operation in a frame from `peer`. Undefined: its shape isn't here yet.
   *  Throws on nonsense. */
  decode(peer: string, frame: Frame): OpEnvelope | undefined {
    const { shape: n, ...head } = frame.header as unknown as OpEnvelope & {
      shape: number;
    };
    const link = this.link(peer);
    const shape = link.known.get(key(head.origin, n));
    if (!shape) {
      link.held.push({ ...frame, payload: frame.payload.slice() });
      if (link.held.length > MAX_HELD) link.held.shift();
      return undefined;
    }
    const bytes = frame.payload.slice();
    const { data, blobs } = readBody(shape, bytes);
    this.bodies.set(data, { shape, bytes });
    if (!blobs) NO_BLOBS.add(data);
    return { ...head, data };
  }

  /** The link to `peer` is gone, and what either end told the other. */
  forget(peer: string): void {
    this.links.delete(peer);
  }

  private link(peer: string): LinkShapes {
    let l = this.links.get(peer);
    if (!l)
      this.links.set(
        peer,
        (l = { told: new Map(), known: new Map(), held: [] })
      );
    return l;
  }

  /** Take note of the shape of what this peer sends; its body once that has
   *  settled. */
  private watch(env: OpEnvelope): Body | null {
    const k = JSON.stringify([env.rtype, env.id, env.op, env.path, env.ch]);
    let slot = this.slots.get(k);
    if (slot) this.slots.delete(k);
    else slot = newSlot();
    this.slots.set(k, slot);
    if (this.slots.size > MAX_SLOTS)
      this.slots.delete(this.slots.keys().next().value!);
    if (slot.json) return null;
    const frame = ++slot.frame;
    const list = env.op === 'layer' || env.op === 'fields';
    const w = new Walk(slot, this.host.fields(env.rtype) ?? []);
    try {
      if (list) w.writes(env.data);
      else w.value(slot.root, env.data, w.optionsOf(env.path));
    } catch (e) {
      if (!(e instanceof Unfit)) throw e;
      if (e.forGood) slot.json = true;
      else if (slot.leaves.length >= MAX_COLS) restart(slot);
      if (w.changed) slot.steady = 0;
      return null;
    }
    if (slot.json) return null;
    // (The order of a list of writes is part of what is signed.)
    if (w.disordered || (w.reordered && slot.keepOrder)) {
      restart(slot);
      return null;
    }
    slot.steady = w.changed ? 0 : slot.steady + 1;
    if (slot.shape && w.fits) {
      if (frame % LONG === 0) slot.issued = Math.min(slot.issued, 1);
      return writeBody(slot.shape, w.present);
    }
    const settled = Math.min(SETTLED << Math.min(slot.issued, 8), MAX_SETTLED);
    if (!slot.eager && slot.steady < settled) return null;
    if (slot.leaves.length < MIN_COLS && !slot.eager) return null;
    this.issue(slot, env.origin, list);
    return writeBody(slot.shape!, w.present);
  }

  private issue(slot: Slot, of: string, list: boolean): void {
    const kept = slot.leaves.filter((l) => slot.frame - l.seen < LONG);
    if (kept.length < slot.leaves.length) {
      prune(slot.root, slot.frame);
      slot.leaves = kept;
    }
    if (list) {
      const nth = (l: Leaf) => slot.root.keys!.get(l.segs[0] as string)!.nth!;
      slot.leaves.sort((a, b) => nth(a) - nth(b));
    }
    slot.leaves.forEach((l, i) => (l.col = l.order = i));
    slot.issued++;
    slot.shape = readShape({
      t: 'shape',
      of,
      n: this.next++,
      ...(list ? { list } : {}),
      cols: slot.leaves.map((l) =>
        l.kind === 'c' ? [l.segs, 'c', l.is] : [l.segs, l.kind]
      ),
    });
  }
}

/** Set, the oldest going when it is full. */
function remember<T>(map: Map<string, T>, k: string, v: T): void {
  map.delete(k);
  map.set(k, v);
  if (map.size > MAX_SHAPES) map.delete(map.keys().next().value!);
}

// --- what is sent ------------------------------------------------------------

const newSlot = (): Slot => ({
  root: { segs: [], f32: false },
  leaves: [],
  frame: 0,
  steady: 0,
  paths: 0,
  issued: 0,
  json: false,
  eager: false,
  keepOrder: false,
});

/** Look at the next frames anew; how often that happened still counts. */
function restart(slot: Slot): void {
  slot.root = { segs: [], f32: false };
  slot.leaves = [];
  slot.shape = undefined;
  slot.steady = 0;
}

function prune(node: Node, frame: number): boolean {
  if (node.leaf && frame - node.leaf.seen >= LONG) node.leaf = undefined;
  for (const [k, n] of node.keys ?? [])
    if (!prune(n, frame)) node.keys!.delete(k);
  if (node.keys && !node.keys.size) node.keys = undefined;
  const dead = node.items?.map((n) => !prune(n, frame));
  while (dead?.pop()) node.items!.pop();
  if (node.items && !node.items.length) node.items = undefined;
  return !!(node.leaf || node.keys || node.items);
}

/** This frame can't be sent by a shape; `forGood`: nor can the next ones. */
class Unfit extends Error {
  constructor(readonly forGood = false) {
    super('unfit');
  }
}

/** One frame, held against what was seen before. */
class Walk {
  readonly present: Leaf[] = [];
  /** It has something new. */
  changed = false;
  /** The shape in use can hold it. */
  fits = true;
  reordered = false;
  /** So are the paths of its writes. */
  disordered = false;
  private last = -1;

  constructor(
    private readonly slot: Slot,
    private readonly fields: readonly FieldDecl[]
  ) {}

  /** The options of the field a path leads into; null: it is the document. */
  optionsOf(path: string | undefined): WireOptions | null {
    return path ? this.field(splitPath(path)[0]) : null;
  }

  private field(name: string): WireOptions {
    const o = this.fields.find((f) => f.name === name)?.wire ?? {};
    if (o.mode === 'json') this.slot.json = true;
    if (o.mode === 'binary') this.slot.eager = true;
    if (o.keepOrder) this.slot.keepOrder = true;
    return o;
  }

  writes(data: unknown): void {
    const { root } = this.slot;
    if (!Array.isArray(data) || !data.length) throw new Unfit();
    const seen = new Set<string>();
    let last = -1;
    for (const w of data as FieldWrite[]) {
      for (const k in w) if (k !== 'path' && k !== 'value') throw new Unfit();
      if (seen.has(w.path)) throw new Unfit();
      seen.add(w.path);
      let node = root.keys?.get(w.path);
      if (!node) {
        // In what order they are made would matter.
        if (w.path === '__proto__') throw new Unfit(true);
        for (const p of root.keys?.keys() ?? [])
          if (overlap(p, w.path)) throw new Unfit(true);
        const o = this.optionsOf(w.path);
        node = this.child(root, w.path, o?.precision === 'float32');
        node.nth = this.slot.paths++;
      }
      if (node.nth! < last) this.disordered = true;
      last = node.nth!;
      this.value(node, w.value, w.path ? {} : null);
    }
  }

  /** `o`: options that start here; null: `v` is a document. */
  value(node: Node, v: unknown, o?: WireOptions | null): void {
    if (o?.precision === 'float32') node.f32 = true;
    if (typeof v !== 'object' || v === null) return this.leaf(node, v);
    if (typeof (v as { toJSON?: unknown }).toJSON === 'function')
      return this.value(node, (v as { toJSON(): unknown }).toJSON());
    if (node.segs.length >= MAX_DEPTH) return this.leaf(node, v);
    if (Array.isArray(v)) {
      if (!v.length) return this.leaf(node, v);
      for (let i = 0; i < v.length; i++) {
        const c = (node.items ??= [])[i] ?? this.child(node, i, node.f32);
        this.value(c, jsonable(v[i]) ? v[i] : null);
      }
      return;
    }
    let any = false;
    for (const k of Object.keys(v)) {
      const x = (v as Record<string, unknown>)[k];
      if (!jsonable(x)) continue;
      any = true;
      let c = node.keys?.get(k);
      if (!c) {
        if (k === '__proto__') throw new Unfit(true);
        const f32 =
          o === null ? this.field(k).precision === 'float32' : node.f32;
        c = this.child(node, k, f32);
      }
      this.value(c, x);
    }
    if (!any) this.leaf(node, v);
  }

  private child(node: Node, seg: string | number, f32: boolean): Node {
    const c: Node = { segs: [...node.segs, seg], f32 };
    if (typeof seg === 'number') node.items![seg] = c;
    else (node.keys ??= new Map()).set(seg, c);
    return c;
  }

  private leaf(node: Node, v: unknown): void {
    const num = typeof v === 'number' && Number.isFinite(v);
    const small = num && Math.fround(v as number) === v;
    const flat = typeof v !== 'object' || v === null;
    let l = node.leaf;
    if (!l) {
      const { leaves, frame } = this.slot;
      if (leaves.length >= MAX_COLS) throw new Unfit();
      const kind: Kind = num
        ? node.f32 && small
          ? 'f'
          : 'n'
        : flat && !(typeof v === 'string' && v.length > MAX_CONST)
          ? 'c'
          : 'j';
      if (kind === 'c' && typeof v === 'number') v = null; // NaN, as in JSON
      l = node.leaf = {
        segs: node.segs,
        kind,
        ...(kind === 'c' ? { is: v } : {}),
        seen: frame,
        col: -1,
        order: leaves.length,
      };
      leaves.push(l);
      this.changed = true;
    } else {
      const now: Kind =
        l.kind === 'j' || (l.kind === 'c' && l.is === v)
          ? l.kind
          : num && l.kind !== 'c'
            ? l.kind === 'f' && !small
              ? 'n'
              : l.kind
            : 'j';
      if (now !== l.kind) {
        // The column of the shape in use can't hold this one.
        l.kind = now;
        l.is = undefined;
        l.col = -1;
        this.changed = true;
      }
    }
    if (l.col < 0) this.fits = false;
    if (l.order < this.last) this.reordered = true;
    this.last = l.order;
    l.seen = this.slot.frame;
    l.now = v;
    this.present.push(l);
  }
}

/** JSON keeps it (in an object; it is null in an array otherwise). */
const jsonable = (v: unknown): boolean =>
  v !== undefined && typeof v !== 'function' && typeof v !== 'symbol';

/** One of the two lies within the other. */
const overlap = (a: string, b: string): boolean =>
  a === '' || b === '' || a.startsWith(`${b}.`) || b.startsWith(`${a}.`);

/** `[presence bitmap][numbers, column by column][JSON list of the rest]`. */
function writeBody(shape: Shape, present: Leaf[]): Body {
  const at: (Leaf | undefined)[] = new Array(shape.cols.length);
  let size = shape.bits;
  for (const l of present) {
    at[l.col] = l;
    const kind = shape.cols[l.col][1];
    size += kind === 'n' ? 8 : kind === 'f' ? 4 : 0;
  }
  const rest: unknown[] = [];
  const head = new Uint8Array(size);
  const view = new DataView(head.buffer);
  let off = shape.bits;
  for (let i = 0; i < at.length; i++) {
    const l = at[i];
    if (!l) continue;
    head[i >> 3] |= 1 << (i & 7);
    const kind = shape.cols[i][1];
    if (kind === 'n') {
      view.setFloat64(off, (l.now as number) + 0, true); // (JSON has no -0)
      off += 8;
    } else if (kind === 'f') {
      view.setFloat32(off, (l.now as number) + 0, true);
      off += 4;
    } else if (kind === 'j') rest.push(l.now);
    l.now = undefined;
  }
  if (!rest.length) return { shape, bytes: head };
  const tail = text.encode(JSON.stringify(rest));
  const bytes = new Uint8Array(size + tail.length);
  bytes.set(head);
  bytes.set(tail, size);
  return { shape, bytes };
}

// --- what is received ----------------------------------------------------------

/** Where the values of a shape's columns go: containers, outermost first, each
 *  with the one it is in; then, by column, a container and its key there. */
interface Build {
  boxes: { array: boolean; up: number; key: string | number }[];
  into: number[];
  keys: (string | number)[];
  /** The paths of a list of writes, in their order. */
  paths: string[];
}

function readShape(msg: ShapeMsg): Shape {
  const { of, n, cols } = msg;
  const list = !!msg.list;
  const bad = (): never => {
    throw new Error(`malformed shape ${n} of '${of}'`);
  };
  if (typeof of !== 'string' || !Number.isSafeInteger(n)) bad();
  if (!Array.isArray(cols) || cols.length > MAX_COLS) bad();
  let blobs = false;
  for (const c of cols) {
    if (!Array.isArray(c) || !Array.isArray(c[0])) bad();
    const [segs, kind] = c;
    if (
      segs.length > MAX_DEPTH + 1 ||
      !'nfjc'.includes(kind) ||
      kind.length !== 1
    )
      bad();
    if (kind === 'c' && typeof c[2] === 'object' && c[2] !== null) bad();
    if (list && typeof segs[0] !== 'string') bad();
    for (const s of segs)
      if (
        typeof s === 'number'
          ? !(Number.isInteger(s) && s >= 0 && s < MAX_COLS)
          : typeof s !== 'string' || s === '__proto__'
      )
        bad();
    if (segs.includes('$blob')) blobs = true;
  }
  return {
    of,
    n,
    list,
    cols,
    msg,
    text: JSON.stringify([list, cols]),
    bits: Math.ceil(cols.length / 8),
    blobs,
  };
}

function buildOf(shape: Shape): Build {
  const boxes: Build['boxes'] = [];
  const into: number[] = [];
  const keys: (string | number)[] = [];
  const found = new Map<string, number>();
  // (-1 is what holds the whole value, under 0.)
  const box = (
    segs: (string | number)[],
    d: number,
    array: boolean
  ): number => {
    const k = JSON.stringify([segs.slice(0, d), array]);
    let i = found.get(k);
    if (i === undefined) {
      const up = d ? box(segs, d - 1, typeof segs[d - 1] === 'number') : -1;
      i = boxes.push({ array, up, key: d ? segs[d - 1] : 0 }) - 1;
      found.set(k, i);
    }
    return i;
  };
  for (const [segs] of shape.cols) {
    const d = segs.length;
    into.push(d ? box(segs, d - 1, typeof segs[d - 1] === 'number') : -1);
    keys.push(d ? segs[d - 1] : 0);
  }
  const paths = shape.list
    ? [...new Set(shape.cols.map((c) => c[0][0] as string))]
    : [];
  return { boxes, into, keys, paths };
}

function readBody(
  shape: Shape,
  bytes: Uint8Array
): { data: object; blobs: boolean } {
  const { cols, bits } = shape;
  const { boxes, into, keys, paths } = (shape.build ??= buildOf(shape));
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const bad = (): never => {
    throw new Error(`malformed frame of shape ${shape.n} of '${shape.of}'`);
  };
  const has = (i: number): boolean => (bytes[i >> 3] & (1 << (i & 7))) !== 0;
  let end = bits;
  let rests = false;
  for (let i = 0; i < cols.length; i++)
    if (has(i)) {
      const kind = cols[i][1];
      if (kind === 'n') end += 8;
      else if (kind === 'f') end += 4;
      else if (kind === 'j') rests = true;
    }
  if (rests ? end >= bytes.length : end !== bytes.length) bad();
  let blobs = shape.blobs;
  let rest: unknown[] = [];
  if (rests) {
    const s = untext.decode(bytes.subarray(end));
    if (s.includes('"$blob"')) blobs = true;
    rest = JSON.parse(s);
    if (!Array.isArray(rest)) bad();
  }
  const top: unknown[] = [];
  const made: (Record<string | number, unknown> | undefined)[] = new Array(
    boxes.length
  );
  /** How many more items the arrays need. */
  let gaps = 0;
  const put = (box: number, k: string | number, v: unknown): void => {
    const o = box < 0 ? top : (made[box] ??= make(box));
    if (Array.isArray(o))
      gaps += Math.max(o.length, (k as number) + 1) - o.length - 1;
    (o as Record<string | number, unknown>)[k] = v;
  };
  const make = (i: number): Record<string | number, unknown> => {
    const b = boxes[i];
    const o = (b.array ? [] : {}) as Record<string | number, unknown>;
    put(b.up, b.key, o);
    return o;
  };
  let off = bits;
  let r = 0;
  for (let i = 0; i < cols.length; i++) {
    if (!has(i)) continue;
    const c = cols[i];
    let v: unknown;
    if (c[1] === 'n' || c[1] === 'f') {
      v =
        c[1] === 'n' ? view.getFloat64(off, true) : view.getFloat32(off, true);
      off += c[1] === 'n' ? 8 : 4;
      if (!Number.isFinite(v)) bad();
    } else if (c[1] === 'j') {
      if (r >= rest.length) bad();
      v = rest[r++];
    } else v = c[2];
    put(into[i], keys[i], v);
  }
  if (r !== rest.length || gaps) bad();
  let data = top[0];
  if (typeof data !== 'object' || data === null) return bad();
  if (shape.list) {
    const by = data as Record<string, unknown>;
    data = paths
      .filter((path) => Object.hasOwn(by, path))
      .map((path) => ({ path, value: by[path] }));
  }
  return { data: data as object, blobs };
}

// --- rounding --------------------------------------------------------------------

/** `data`, as written by `op` at `path`, with the numbers of `float32` fields
 *  rounded; itself, if there are none. */
export function roundFloats(
  fields: readonly FieldDecl[] | undefined,
  op: string,
  path: string | undefined,
  data: unknown
): unknown {
  const small = fields?.filter((f) => f.wire?.precision === 'float32');
  if (!small?.length || data === undefined) return data;
  const names = new Set(small.map((f) => f.name));
  const at = (p: string | undefined, v: unknown): unknown => {
    if (p) return names.has(splitPath(p)[0]) ? rounded(v) : v;
    if (typeof v !== 'object' || v === null) return v;
    let out = v as Record<string, unknown>;
    for (const n of names)
      if (Object.hasOwn(out, n)) out = { ...out, [n]: rounded(out[n]) };
    return out;
  };
  if ((op === 'fields' || op === 'layer') && Array.isArray(data))
    return data.map((w: FieldWrite) =>
      w.gone ? w : { ...w, value: at(w.path, w.value) }
    );
  return at(path, data);
}

function rounded(v: unknown): unknown {
  if (typeof v === 'number') return Math.fround(v);
  if (Array.isArray(v)) return v.map(rounded);
  if (typeof v !== 'object' || v === null) return v;
  const proto = Object.getPrototypeOf(v);
  if (proto !== Object.prototype && proto !== null) return v;
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(v))
    out[k] = rounded((v as Record<string, unknown>)[k]);
  return out;
}
