/**
 * The built-in `grant` document type: what this peer lets others do
 * (the rights themselves: `./sync.ts` Grant, `./grants.ts`).
 *
 * A grant is a document under the home of the peer that issues it, so a
 * storage adapter keeps it and an app lists what it shares like anything
 * else. Writing one issues it, changing it narrows or widens it, removing it
 * revokes it; a `share` document (share.ts) mirrors it at the receiver. What
 * is particular about it:
 *
 * - who may write one: the home itself, and its own participants by the
 *   issuing rule (grant only what you hold; `MeshPeer.mayIssue`);
 * - its writes are never on the undo stack: undoing a revoke would grant
 *   again without anybody seeing it;
 * - it is always in memory on its issuer: put stored grants in before the
 *   first link.
 *
 * Who sees one is decided by grants, like for any document: a grant has to
 * name the type `grant`. The grants the mesh issues itself (a tab's on its
 * home, a server's narrowing ones for its tabs) follow from others and are no
 * documents.
 */
import type { ModelDecl } from './collection.js';
import { HOME_RTYPE } from './home.js';
import type { Grant, Right } from './sync.js';

/** The built-in document type of a grant (see the module comment). */
export const GRANT_RTYPE = 'grant';

/** A {@link Grant} as a document. `id` is the issuer's choice; like every
 *  document's it must not be in use for another one. An app may keep fields
 *  of its own on it: they stay on the document, the grantee isn't sent
 *  them. */
export interface GrantDoc extends Grant {
  [field: string]: unknown;
}

const RIGHTS: readonly Right[] = ['read', 'update', 'create', 'delete'];

const isText = (x: unknown): x is string => typeof x === 'string' && x !== '';

/** Why `g` is no grant; undefined when it is one. `declared` says which types
 *  there are. */
export function grantProblem(
  g: Partial<Record<keyof Grant, unknown>>,
  declared?: (rtype: string) => boolean
): string | undefined {
  if (!g || typeof g !== 'object') return 'not a grant';
  if (!isText(g.issuer)) return 'a grant names its issuer';
  if (!isText(g.grantee)) return 'a grant names its grantee';
  const root = g.root as Partial<Grant['root']> | undefined;
  if (!root || !isText(root.rtype) || !isText(root.id))
    return 'a grant names its root';
  if (!Array.isArray(g.types) || !g.types.length || !g.types.every(isText))
    return 'a grant lists the types it covers';
  const rights = g.rights as Grant['rights'] | undefined;
  if (!rights || typeof rights !== 'object' || Array.isArray(rights))
    return 'a grant states its rights';
  for (const [r, v] of Object.entries(rights)) {
    if (!RIGHTS.includes(r as Right)) return `unknown right '${r}'`;
    const list = r === 'read' || r === 'update';
    if (v === undefined || typeof v === 'boolean') continue;
    if (!list || !Array.isArray(v) || !v.every(isText))
      return `'${r}' is true or false${list ? ', or a list of channels' : ''}`;
  }
  if (g.key !== undefined && !(isText(g.key) && /^[^:]+:.+/.test(g.key)))
    return "'key' is a public key, '<algorithm>:<key>'";
  if (g.narrows !== undefined && !isText(g.narrows))
    return "'narrows' is the id of a grant";
  if (declared)
    for (const t of [root.rtype, ...(g.types as string[])])
      if (!declared(t)) return `unknown-type: '${t}'`;
  return undefined;
}

/** The grant a document states, without the app's own fields. */
export function grantOf(d: GrantDoc): Grant {
  return {
    id: d.id,
    issuer: d.issuer,
    grantee: d.grantee,
    root: { rtype: d.root.rtype, id: d.root.id },
    types: d.types,
    rights: d.rights,
    ...(d.key !== undefined ? { key: d.key } : {}),
    ...(d.narrows !== undefined ? { narrows: d.narrows } : {}),
    ...(d.offer !== undefined ? { offer: d.offer } : {}),
  };
}

/** The built-in model; MeshPeer opens it itself. That the types it names are
 *  declared, the issuer checks when it is written (`MeshPeer.checkWrite`): a
 *  stored one may name a type the app has dropped since, and covers nothing
 *  of it. */
export const GRANT_MODEL: ModelDecl<GrantDoc> = {
  channels: ['committed'],
  parents: [HOME_RTYPE],
  ordered: false,
  validate: (doc, { parent }) => {
    const d = doc as GrantDoc;
    const why = grantProblem(d);
    if (why) throw new Error(why);
    if (parent && d.issuer !== parent.id)
      throw new Error("a grant sits in its issuer's home");
    return d;
  },
};
