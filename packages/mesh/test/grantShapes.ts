/**
 * Test helpers for the (root, types, rights) grant shape: homes as roots,
 * home parents for collections that would otherwise be parentless, and
 * subscriptions by type.
 */
import type { GrantInput, NodeRef, Rights } from '../src/sync.js';
import type { SubscriptionRequest } from '../src/wire.js';

export const RUCD: Rights = {
  read: true,
  update: true,
  create: true,
  delete: true,
};
export const READ: Rights = { read: true };

/** The home node of peer `peerId`. */
export const home = (peerId: string): NodeRef => ({
  rtype: 'home',
  id: peerId,
});

/** A parent function: every document hangs off `peerId`'s home. */
export const homeParent = (peerId: string) => (): NodeRef => home(peerId);

/** A parent function for `parentId` trees whose top level hangs off
 *  `peerId`'s home. */
export const treeParent =
  (peerId: string, rtype = 'node') =>
  (d: { parentId?: string | null }): NodeRef =>
    d.parentId ? { rtype, id: d.parentId } : home(peerId);

/** A grant to `grantee` on `types` everywhere under `peerId`'s home. */
export const atHome = (
  peerId: string,
  grantee: string,
  types: string[],
  rights: Rights,
  extra: Partial<GrantInput> = {}
): GrantInput => ({ grantee, root: home(peerId), types, rights, ...extra });

/** A grant to `grantee` on `types` at and below node `root`. */
export const atNode = (
  root: string,
  grantee: string,
  types: string[],
  rights: Rights,
  rtype = 'node',
  extra: Partial<GrantInput> = {}
): GrantInput => ({
  grantee,
  root: { rtype, id: root },
  types,
  rights,
  ...extra,
});

/** A subscription to `types` (whatever the source lets us read). */
export const subTypes = (
  types: string[],
  extra: Partial<SubscriptionRequest> = {}
): SubscriptionRequest => ({ types, ...extra });

/** A subscription to `types` at and below node `root`. */
export const subAt = (
  root: string,
  types: string[],
  rtype = 'node',
  extra: Partial<SubscriptionRequest> = {}
): SubscriptionRequest => ({ types, root: { rtype, id: root }, ...extra });
