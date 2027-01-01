import {
  createMeshPeer,
  field,
  model,
  type Collection,
} from '@fennsorenn/mesh';
import { createLoopbackPair } from '@fennsorenn/mesh/integration';

/** Notes form a tree. */
@model('note', { parents: ['home', 'note'] })
export class Note {
  @field('string') id!: string;
  @field('string') title!: string;
  @field('number') n?: number;
}
const MODELS = [Note];
export const at = (parentId: string) => ({
  parent: { rtype: 'note', id: parentId },
});

const RUCD = { read: true, update: true, create: true, delete: true };

/** A peer deciding its own notes, no transport: committed writes resolve
 *  inline. */
export function solo() {
  const peer = createMeshPeer({
    identity: { peerId: 'S' },
    models: MODELS,
  });
  const notes = peer.collection(Note);
  return { peer, notes };
}

/** Server `srv` + tab `srv#t`, tab granted RUCD on notes and subscribed. */
export async function serverAndTab() {
  const link = createLoopbackPair('srv', 'srv#t');
  const srv = createMeshPeer({
    identity: { peerId: 'srv' },
    models: MODELS,
    transports: [link.a],
  });
  const tab = createMeshPeer({
    identity: { peerId: 'srv#t' },
    models: MODELS,
    transports: [link.b],
  });
  const srvNotes = srv.collection(Note);
  srv.grants.grant({
    grantee: 'srv',
    root: { rtype: 'home', id: 'srv' },
    types: ['note'],
    rights: RUCD,
  });
  const tabNotes = tab.collection(Note);
  await link.flush();
  await tab.subscribe({ types: ['note'] });
  return { link, srv, tab, srvNotes, tabNotes };
}

/** Number of observers registered on a collection (internal, for leak checks). */
export function observerCount(col: Collection<any>): number {
  return (col as unknown as { observers: unknown[] }).observers.length;
}

/** Let createSubscriber's deferred (microtask) teardown run. */
export const tick = () => new Promise<void>((r) => setTimeout(r, 0));
