/**
 * The parent on the document: every document the mesh hands out carries where
 * it sits under a symbol key, so code that has the object needs no peer to
 * find out. JSON doesn't see a symbol key, and everything a write takes in
 * goes through `withoutParents`, so it never reaches a replica, a store or
 * the wire. What the mesh keeps itself has none.
 *
 * It is a statement about the moment the object was handed out, never an
 * instruction: writes ignore it, and a parent changes only through `move` (or
 * the placement options of `create`). The sibling order is left out: lists
 * come in it, and a reorder would change objects that say the same.
 */
import type { NodeRef } from './sync.js';
import { isPlainObject } from './paths.js';

/** Registered, so that two copies of the package read each other's. */
const PARENT = Symbol.for('mesh.parent');

type Slotted = { [PARENT]?: NodeRef | null };

/** The parent of a document the mesh handed out, as of then (what
 *  `peer.tree.parentOf` said): null for a home, or for a document whose place
 *  isn't known. Undefined for an object that carries none: one the app made,
 *  or a copy that lost it (JSON, `structuredClone`). A spread copy keeps it. */
export function parentOf(doc: object | null | undefined): NodeRef | null | undefined {
  return (doc as Slotted | null | undefined)?.[PARENT];
}

/** A copy of `doc` that says it sits under `parent`, as if the mesh had handed
 *  it out: for tests of code that reads `parentOf`. In a write it means
 *  nothing. */
export function withParent<T extends object>(
  doc: T,
  parent: NodeRef | null
): T {
  const out = copy(doc) as T & Slotted;
  out[PARENT] = parent && Object.freeze({ rtype: parent.rtype, id: parent.id });
  return out;
}

/** (Spread where it will do: assigning a key named `__proto__` would change
 *  the prototype.) */
function copy<T extends object>(doc: T): T {
  return isPlainObject(doc)
    ? { ...(doc as T) }
    : (Object.assign(Object.create(Object.getPrototypeOf(doc)), doc) as T);
}

/** What was handed out for a document the mesh keeps (which is replaced, not
 *  changed): one object per parent it had. */
const handed = new WeakMap<object, object[]>();

/** @internal `doc`, as kept here, for the app: the same object for the same
 *  document and parent, another once either changes. */
export function handOut<T>(doc: T, parent: NodeRef | null): T {
  if (doc === null || typeof doc !== 'object') return doc;
  let all = handed.get(doc);
  if (!all) handed.set(doc, (all = []));
  let out = all.find((d) => {
    const p = parentOf(d);
    return p?.id === parent?.id && p?.rtype === parent?.rtype;
  });
  if (!out) all.push((out = withParent(doc, parent)));
  return out as T;
}

/** @internal `value` without the parents documents in it carry, at any depth;
 *  the same object when there are none. */
export function withoutParents<T>(value: T): T {
  if (Array.isArray(value)) {
    let out: unknown[] | undefined;
    for (let i = 0; i < value.length; i++) {
      const v = withoutParents(value[i]);
      if (v !== value[i]) (out ??= value.slice())[i] = v;
    }
    return (out ?? value) as T;
  }
  if (value === null || typeof value !== 'object') return value;
  const own = Object.prototype.hasOwnProperty.call(value, PARENT);
  if (!own && !isPlainObject(value)) return value;
  let out: Record<PropertyKey, unknown> | undefined;
  if (own) {
    out = copy(value as object) as Record<PropertyKey, unknown>;
    delete out[PARENT];
  }
  for (const k of Object.keys(value)) {
    const was = (value as Record<string, unknown>)[k];
    const v = withoutParents(was);
    if (v !== was) (out ??= copy(value as Record<string, unknown>))[k] = v;
  }
  return (out ?? value) as T;
}
