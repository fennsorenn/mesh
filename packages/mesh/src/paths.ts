/**
 * Dotted-path helpers for the mesh replica.
 *
 * Paths address values inside a document ('' = the whole document,
 * 'transform.position.x' = a nested leaf). Objects are treated as branches;
 * arrays, scalars, null and class instances are leaves — per-index LWW on
 * arrays across peers is chaos, list ordering belongs in the data model
 * (fractional indices), not the path system.
 *
 * A key that contains a dot is written with the dot escaped; `path(...keys)`
 * does that.
 */

/** The path of the value under `keys`, one per level: `path('labels', 'v1.2')`.
 *  Only needed where a key may contain a dot (or a backslash). */
export function path(...keys: string[]): string {
  return keys.map(escapeKey).join('.');
}

export function escapeKey(key: string): string {
  return key.includes('.') || key.includes('\\')
    ? key.replace(/[\\.]/g, '\\$&')
    : key;
}

/** The keys of `path`, still escaped: a prefix of them, joined, is the path of
 *  something above it. */
export function rawKeys(path: string): string[] {
  return path.includes('\\')
    ? (path.match(/(?:\\.|[^.\\])+|(?<=\.|^)(?=\.|$)/gs) ?? [''])
    : path.split('.');
}

/** The keys of `path`. */
export function splitPath(path: string): string[] {
  const keys = rawKeys(path);
  return path.includes('\\')
    ? keys.map((k) => k.replace(/\\(.)/gs, '$1'))
    : keys;
}

/** The path of what holds the value at `path` ('' for a top-level field). */
export function parentPath(path: string): string {
  return rawKeys(path).slice(0, -1).join('.');
}

/** Written in place of a value, it removes the key: `set(id, path, REMOVE)`,
 *  `update(id, { note: REMOVE })`. (`undefined` doesn't: it throws.) */
export const REMOVE: unique symbol = Symbol('mesh.remove');
export type Remove = typeof REMOVE;

export function isPlainObject(v: unknown): v is Record<string, unknown> {
  if (v === null || typeof v !== 'object') return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

/** Read the value at `path` ('' returns `obj` itself). */
export function getPath(obj: unknown, path: string): unknown {
  if (path === '') return obj;
  let cur: unknown = obj;
  for (const seg of splitPath(path)) {
    if (cur === null || typeof cur !== 'object') return undefined;
    cur = (cur as Record<string, unknown>)[seg];
  }
  return cur;
}

/** Immutably set `path` to `value`, copying only the spine. '' replaces the
 *  whole object. Missing intermediate branches are created as plain objects. */
export function setPath<T>(obj: T, path: string, value: unknown): T {
  if (path === '') return value as T;
  const segs = splitPath(path);
  const root: Record<string, unknown> = isPlainObject(obj)
    ? { ...obj }
    : {};
  let cur = root;
  for (let i = 0; i < segs.length - 1; i++) {
    const next = cur[segs[i]];
    cur[segs[i]] = isPlainObject(next) ? { ...next } : {};
    cur = cur[segs[i]] as Record<string, unknown>;
  }
  cur[segs[segs.length - 1]] = value;
  return root as T;
}

/** Is there a value at `path` (`undefined` counts as none)? */
export function hasPath(obj: unknown, path: string): boolean {
  return getPath(obj, path) !== undefined;
}

/** Immutably remove the key at `path`, copying only the spine. */
export function deletePath<T>(obj: T, path: string): T {
  const up = parentPath(path);
  const key = splitPath(path).at(-1)!;
  const at = getPath(obj, up);
  if (!isPlainObject(at) || !(key in at)) return obj;
  const { [key]: _gone, ...rest } = at;
  return setPath(obj, up, rest) as T;
}

/** One path of a write of several (`op: 'fields'`): a value, or none, which
 *  removes the key and leaves its stamp behind. */
export interface FieldWrite {
  path: string;
  value?: unknown;
  gone?: true;
}

/** What must be written to turn `from` into `to`, touching nothing they
 *  share: the topmost paths that differ. */
export function fieldWrites(from: unknown, to: unknown): FieldWrite[] {
  const out: FieldWrite[] = [];
  const walk = (a: unknown, b: unknown, path: string): void => {
    if (isPlainObject(a) && isPlainObject(b)) {
      for (const k of new Set([...Object.keys(a), ...Object.keys(b)]))
        walk(a[k], b[k], below(path, k));
    } else if (!deepEqual(a, b))
      out.push(b === undefined ? { path, gone: true } : { path, value: b });
  };
  walk(from, to, '');
  return out;
}

const below = (path: string, key: string): string =>
  path === '' ? escapeKey(key) : `${path}.${escapeKey(key)}`;

/** What writing `value` at `path` ('': a partial document, leaf by leaf)
 *  comes to, with REMOVE taken out as removals. Throws on `undefined`, which
 *  JSON would lose, and on a REMOVE inside a value that is written whole. */
export function toWrites(path: string, value: unknown): FieldWrite[] {
  const leaves: [string, unknown][] =
    path === ''
      ? flattenToLeaves(value).filter(([p]) => p !== '')
      : [[path, value]];
  return leaves.map(([p, v]) => {
    if (v === REMOVE) return { path: p, gone: true };
    checkValue(v, p);
    return { path: p, value: v };
  });
}

function checkValue(v: unknown, path: string): void {
  if (v === undefined)
    throw new Error(
      `'${path}' is undefined: write REMOVE (or call removeKey) to remove a key`
    );
  if (v === REMOVE)
    throw new Error(`REMOVE inside the value of '${path}': write its own path`);
  if (Array.isArray(v)) v.forEach((x, i) => checkValue(x, `${path}.${i}`));
  else if (isPlainObject(v))
    for (const [k, x] of Object.entries(v)) checkValue(x, below(path, k));
}

/** Flatten a partial into [path, leafValue] pairs. Plain objects recurse;
 *  everything else (arrays, scalars, null, class instances) is a leaf. An
 *  empty plain object is a leaf (it sets `{}`). */
export function flattenToLeaves(
  value: unknown,
  prefix = ''
): [string, unknown][] {
  if (!isPlainObject(value) || Object.keys(value).length === 0)
    return [[prefix, value]];
  const out: [string, unknown][] = [];
  for (const [k, v] of Object.entries(value)) {
    out.push(...flattenToLeaves(v, below(prefix, k)));
  }
  return out;
}

/** Is `a` at or above `b` in the path hierarchy? ('' covers everything.) */
export function pathAtOrAbove(a: string, b: string): boolean {
  return a === '' || a === b || b.startsWith(a + '.');
}

/** Structural deep equality over JSON-ish values (objects, arrays, scalars). */
export function deepEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (a === null || b === null || typeof a !== 'object' || typeof b !== 'object')
    return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length)
      return false;
    return a.every((v, i) => deepEqual(v, b[i]));
  }
  const ka = Object.keys(a as object);
  const kb = Object.keys(b as object);
  if (ka.length !== kb.length) return false;
  return ka.every((k) =>
    deepEqual(
      (a as Record<string, unknown>)[k],
      (b as Record<string, unknown>)[k]
    )
  );
}
