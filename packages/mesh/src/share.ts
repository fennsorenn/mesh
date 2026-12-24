/**
 * The built-in `share` document type: what another home shares with this
 * peer (dev-notes/plans/mesh-home-tree.md, design point 2 and phase 5).
 *
 * A grant delivered from another server is an offer. The receiving server
 * (the holder) keeps one share document per (remote home, shared root): the
 * mesh creates it when the grant is delivered, updates it as the grants
 * change and removes it when they are withdrawn (`MeshPeer.syncShares`). A
 * link dropping is not a grant loss: it only flips `link`. App code issues
 * the grant and reads the share documents; it writes none.
 *
 * A share document sits in its holder's home. The cached subtree of another
 * home is placed under it in the holder's containment index (a local
 * placement: the cached documents are not changed, the shared root still
 * names its author-side parent). So:
 *
 * - who decides a write to the cached subtree: the walk up stops at the
 *   share document and reads its `home` (`MeshPeer.homeOf`);
 * - a grant of the holder that covers its home covers the cache below the
 *   share only when its grantee is the holder itself, i.e. for the holder's
 *   own participants: what was shared with a peer is not shared on.
 *
 * A share subscribes lazily: only while at least one mount document of the
 * holder's home points at it (`ModelDecl.mountOf`). With no mount left it
 * stays listed and its cache goes.
 */
import {
  shareIdFor,
  type Grant,
  type GrantOffer,
  type NodeRef,
  type Rights,
} from './sync.js';
import type { ModelDecl } from './collection.js';
import { HOME_RTYPE } from './home.js';

/** The built-in document type of a share (see the module comment). */
export const SHARE_RTYPE = 'share';

export interface ShareDoc {
  /** `shareIdFor(home, root.id)`. */
  id: string;
  /** The peer this share was delivered to (the receiving server): the home
   *  the share document sits in. */
  holder: string;
  /** The remote home that issued the grants: who decides the cached
   *  subtree. */
  home: string;
  /** The shared root. */
  root: NodeRef;
  /** Union of the grants' types: what the share subscribes to. */
  types: string[];
  /** Union of the grants' rights. */
  rights: Rights;
  /** The grants `home` issued on `root` that cover `holder`, as delivered,
   *  sorted by id. */
  grants: Grant[];
  /** The first `offer` among the grants. */
  offer?: GrantOffer;
  /** Whether `home` is linked to `holder` now. Kept current by the mesh. */
  link: 'up' | 'down';
  [field: string]: unknown;
}

/** The built-in model; MeshPeer opens it itself. Committed channel: an app
 *  binding may persist it like any other type. */
export const SHARE_MODEL: ModelDecl<ShareDoc> = {
  channels: ['committed'],
  parent: (d) => ({ rtype: HOME_RTYPE, id: d.holder }),
  // Only the holder writes its shares (the mesh does, from grant delivery).
  validate: (doc, { origin }) => {
    const d = doc as ShareDoc;
    if (!d || typeof d !== 'object') throw new Error('Not a share.');
    if (typeof d.holder !== 'string' || d.holder !== origin)
      throw new Error('Only its holder writes a share.');
    if (typeof d.home !== 'string' || d.home === '')
      throw new Error('A share names its home.');
    if (
      !d.root ||
      typeof d.root.rtype !== 'string' ||
      typeof d.root.id !== 'string'
    )
      throw new Error('A share names its root.');
    if (d.id !== shareIdFor(d.home, d.root.id))
      throw new Error('A share id is shareIdFor(home, root).');
    if (!Array.isArray(d.types) || !Array.isArray(d.grants))
      throw new Error('A share lists its types and grants.');
    if (!d.rights || typeof d.rights !== 'object')
      throw new Error('A share states its rights.');
    if (d.link !== 'up' && d.link !== 'down')
      throw new Error('Unknown link state.');
    return d;
  },
};
