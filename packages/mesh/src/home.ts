/**
 * The built-in `home` document type: every peer holds one home document, the
 * root of its tree. Its id is the peer's address (`MeshPeer.id`), so the
 * "peer id" of a home is its document id.
 *
 * An application's root-level documents sit under a home: it is where a
 * document goes that names no parent, and what a type may sit under unless
 * its `parents` say otherwise.
 *
 * The home decides: a committed write to a document is decided by the home
 * its tree ends at (`MeshPeer.homeOf` / `deciderFor`), whether this peer holds
 * that home document or only its id as a parent. That includes a
 * participant's home (a tab's, short-lived): the tab decides its own tree.
 *
 * A grant may be rooted at a home (`root: { rtype: 'home', id: peerId }`):
 * it then covers the documents of its types anywhere in that peer's tree. A
 * participant's home counts as below its server's home for that coverage
 * (MeshPeer sets the containment index's `outerParent`).
 *
 * Home documents travel like any other. A participant grants its server
 * read on its home tree (the mesh issues that grant itself), and the server
 * caches it while the participant is linked: what a tab decides in its
 * home — its presence — reaches the server and, through the server's
 * grants, the server's other subscribers. The cache of a short-lived home
 * goes when the link to it drops (dev-notes/plans/mesh-home-tree.md, design
 * points 1 and 5).
 */
import { defineChannel } from './channels.js';
import type { ModelDecl } from './collection.js';

/** The built-in document type every peer has one of: the root of its tree. */
export const HOME_RTYPE = 'home';

export interface HomeDoc {
  /** The peer's address (MeshPeer.id). This is the "peer id" standard field. */
  id: string;
  /** 'server': a lasting peer (no upstream). 'client': a participant of a
   *  server (id `<server>#<tab>`), whose home lives as long as it does. */
  kind: 'server' | 'client';
  /** From MeshPeerConfig.identity.displayName, when given. */
  displayName?: string;
  [field: string]: unknown;
}

export const MESH_CHANNEL = defineChannel('mesh', {
  type: 'runtime',
  endsWithWriter: false,
});

/** The built-in model; MeshPeer opens it itself. On its own channel: kept,
 *  not acked, never persisted, and it stays when the link to its writer drops
 *  (what that means for a home, peer.ts says). */
export const HOME_MODEL: ModelDecl<HomeDoc> = {
  channels: [MESH_CHANNEL],
  // A home is a tree root: the one type with no parent.
  parents: [],
  // Only a peer writes its own home.
  validate: (doc, { origin }) => {
    const d = doc as HomeDoc;
    if (typeof d?.id !== 'string' || d.id !== origin)
      throw new Error('A peer writes only its own home.');
    if (d.kind !== 'server' && d.kind !== 'client')
      throw new Error('Unknown home kind.');
    return d;
  },
};
