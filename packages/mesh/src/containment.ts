/**
 * The containment index: where every document this peer knows sits in the
 * tree. A document's parent is mesh-managed (`Place`), a `{ rtype, id }`
 * outside the app's fields, and may be of another type (a behavior under a
 * scene node). Pure and transport-agnostic; the peer feeds it and asks it for
 * tree reads, grant and subscription coverage, and who decides a write.
 *
 * The index is keyed by id alone, across every type: a document whose id
 * another type's document already uses is refused (`clash`). Siblings are
 * kept sorted by their fractional order key, whatever their type, equal keys
 * tied by id.
 */
import type { HLC, NodeRef } from './sync.js';

/** Where a document sits: its parent and its order key among the parent's
 *  children. One unit with its own stamp, separate from the document's
 *  fields, so the later of two concurrent moves wins whole and a field write
 *  never undoes a move. */
export interface Place {
  /** `null` only for a `home` document, the root of its peer's tree. */
  parent: NodeRef | null;
  /** Fractional order key (fracIndex.ts) among all children of the parent;
   *  '' for types that are not ordered. */
  order: string;
  /** The stamp of the write that placed it. */
  v?: HLC;
  /** On a create or move on its way to its home: what `order` stands for.
   *  The home picks the key from the siblings it has, which may be more than
   *  the writer sees (`settlePlace`, peer/order.ts). Never stored. */
  where?: Position;
}

/** A position among siblings, whatever their type. */
export type Position =
  | 'start'
  | 'end'
  | { before: string }
  | { after: string };

/** Tree reads, `peer.tree`. Ids are unique across types, so an id is enough;
 *  what comes back names the type too. */
export interface TreeApi {
  /** The parent of `id`; null for a home, or a document this peer doesn't
   *  hold. The root of a subtree another home shares with this peer sits
   *  under its `share` document here. */
  parentOf(id: string): NodeRef | null;
  /** The children of `id` in sibling order; optionally of one type. */
  children(id: string, rtype?: string): NodeRef[];
  /** `id` and everything below it, parents before children. */
  subtree(id: string): NodeRef[];
  /** The ancestors of `id`, nearest first. */
  ancestors(id: string): NodeRef[];
  /** Is `id` below `ancestorId`? */
  isDescendant(id: string, ancestorId: string): boolean;
}

interface IndexNode {
  rtype: string;
  id: string;
  parent: NodeRef | null;
  order: string;
}

/** Sibling order: key, then id (the tie of two concurrent inserts). */
function before(a: { order: string; id: string }, b: IndexNode): boolean {
  return a.order !== b.order ? a.order < b.order : a.id < b.id;
}

/** Index of the first of `list` (sorted) that is not before `n`. */
function lowerBound(list: IndexNode[], n: { order: string; id: string }): number {
  let lo = 0;
  let hi = list.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (before(list[mid], n as IndexNode)) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export class ContainmentIndex {
  private readonly nodes = new Map<string, IndexNode>();
  /** parent id → its children, sorted. The parent itself need not be here. */
  private readonly children = new Map<string, IndexNode[]>();
  /** Where a containment walk goes on from an id this index does not hold,
   *  or from a held root (null parent). Set by the host; the mesh maps a
   *  participant address to its server's address, so a participant's home
   *  counts as below its server's home. Affects coverage (isDescendant) only. */
  private readonly outerParent?: (id: string) => string | undefined;

  constructor(opts?: { outerParent?: (id: string) => string | undefined }) {
    this.outerParent = opts?.outerParent;
  }

  /** The type of the document holding `id`, if it isn't `rtype`. */
  clash(rtype: string, id: string): string | undefined {
    const had = this.nodes.get(id)?.rtype;
    return had !== undefined && had !== rtype ? had : undefined;
  }

  /** Place (rtype, id), or move it. Throws if another type holds the id. */
  set(rtype: string, id: string, parent: NodeRef | null, order = ''): void {
    const other = this.clash(rtype, id);
    if (other !== undefined) throw new Error(idInUse(rtype, id, other));
    const prev = this.nodes.get(id);
    if (prev) this.unlink(prev);
    const node: IndexNode = { rtype, id, parent, order };
    this.nodes.set(id, node);
    if (!parent) return;
    let list = this.children.get(parent.id);
    if (!list) this.children.set(parent.id, (list = []));
    list.splice(lowerBound(list, node), 0, node);
  }

  remove(id: string): void {
    const n = this.nodes.get(id);
    if (!n) return;
    this.nodes.delete(id);
    this.unlink(n);
  }

  private unlink(n: IndexNode): void {
    if (!n.parent) return;
    const list = this.children.get(n.parent.id);
    if (!list) return;
    const i = lowerBound(list, n);
    if (list[i] === n) list.splice(i, 1);
    if (!list.length) this.children.delete(n.parent.id);
  }

  has(id: string): boolean {
    return this.nodes.has(id);
  }
  rtypeOf(id: string): string | undefined {
    return this.nodes.get(id)?.rtype;
  }
  /** The parent's id; null for a root, undefined when `id` is not here. */
  parentOf(id: string): string | null | undefined {
    const n = this.nodes.get(id);
    return n && (n.parent?.id ?? null);
  }
  parentRefOf(id: string): NodeRef | null | undefined {
    return this.nodes.get(id)?.parent;
  }
  orderOf(id: string): string | undefined {
    return this.nodes.get(id)?.order;
  }

  /** Direct children of `id` in sibling order; optionally of one type. */
  childrenOf(id: string, type?: string): string[] {
    const out: string[] = [];
    for (const n of this.children.get(id) ?? [])
      if (!type || n.rtype === type) out.push(n.id);
    return out;
  }

  // What picking an order key needs to know of the siblings: the first and
  // last key under a parent, and the keys next to a given child. Never the
  // whole list. (In memory until the storage adapters, 0.4 M9.)

  /** The first child of `id` that has an order key; `except` is skipped. */
  firstChild(id: string, except?: string): string | undefined {
    // Keyless ones ('', of unordered types) sort first.
    const list = this.children.get(id) ?? [];
    let lo = 0;
    let hi = list.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (list[mid].order === '') lo = mid + 1;
      else hi = mid;
    }
    if (list[lo]?.id === except) lo++;
    return list[lo]?.id;
  }

  /** The last child of `id`, of any type; `except` is skipped. */
  lastChild(id: string, except?: string): string | undefined {
    const list = this.children.get(id) ?? [];
    for (let i = list.length - 1; i >= 0; i--)
      if (list[i].id !== except) return list[i].id;
    return undefined;
  }

  /** The siblings right before and after `id`; `except` is skipped. */
  neighbours(id: string, except?: string): { prev?: string; next?: string } {
    const n = this.nodes.get(id);
    const list = (n?.parent && this.children.get(n.parent.id)) || [];
    const i = n ? lowerBound(list, n) : 0;
    if (!n || list[i] !== n) return {};
    let p = i - 1;
    let q = i + 1;
    if (list[p]?.id === except) p--;
    if (list[q]?.id === except) q++;
    return { prev: list[p]?.id, next: list[q]?.id };
  }

  /** The children of `parentId` (without `except`) on either side of order key
   *  `order`, at it or beyond. */
  around(
    parentId: string,
    order: string,
    except: string
  ): { prev?: string; next?: string } {
    const list = this.children.get(parentId) ?? [];
    // (No id sorts before ''.)
    const i = lowerBound(list, { order, id: '' });
    let p = i - 1;
    let q = i;
    if (list[p]?.id === except) p--;
    if (list[q]?.id === except) q++;
    return { prev: list[p]?.id, next: list[q]?.id };
  }

  /** `id` + all descendants, across types, in BFS order. */
  subtree(id: string): string[] {
    if (!this.nodes.has(id)) return [];
    const out = [id];
    // Two optimistic moves can form a cycle until their home refuses one.
    const seen = new Set(out);
    for (let i = 0; i < out.length; i++)
      for (const c of this.children.get(out[i]) ?? [])
        if (!seen.has(c.id)) {
          seen.add(c.id);
          out.push(c.id);
        }
    return out;
  }

  /** `id` and what it sits in, up to where that isn't known any more. */
  *chain(id: string): Generator<string> {
    const seen = new Set<string>();
    for (let cur: string | null = id; cur && !seen.has(cur); cur = this.walkUp(cur)) {
      seen.add(cur);
      yield cur;
    }
  }

  /** The next id up a coverage walk from `id`: its parent, or for an unheld
   *  id or a held root, `outerParent(id)`. */
  private walkUp(id: string): string | null {
    return this.nodes.get(id)?.parent?.id ?? this.outerParent?.(id) ?? null;
  }

  /** Is `childId` below `ancestorId`? (`rtype` is unused: containment spans
   *  types; the argument keeps the `IsDescendant` signature.) */
  isDescendant = (
    _rtype: string,
    childId: string,
    ancestorId: string
  ): boolean => {
    let cur = this.walkUp(childId);
    const seen = new Set<string>([childId]);
    while (cur && !seen.has(cur)) {
      if (cur === ancestorId) return true;
      seen.add(cur);
      cur = this.walkUp(cur);
    }
    return false;
  };
}

/** Why a document whose id another type uses is refused. */
export function idInUse(rtype: string, id: string, other: string): string {
  return `id-in-use: ${rtype} '${id}' uses the id of a ${other}; ids are unique across types`;
}
