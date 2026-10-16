import {
  createLoopbackPair,
  createMeshPeer,
  type Collection,
  type ModelDecl,
} from '@fennsorenn/mesh';

export interface Note {
  id: string;
  title: string;
  parentId?: string | null;
  n?: number;
  [k: string]: unknown;
}

export const MODELS: Record<string, ModelDecl<any>> = {
  note: {
    parent: (d: Note) => (d.parentId ? { rtype: 'note', id: d.parentId } : null),
  },
};

const RUCD = { read: true, update: true, create: true, delete: true };

/** Self-authority peer, no transport: committed writes resolve inline. */
export function solo() {
  const peer = createMeshPeer({ identity: { peerId: 'S' }, models: MODELS });
  const notes = peer.collection<Note>('note', { authority: 'self' });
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
  const srvNotes = srv.collection<Note>('note');
  srv.grants.grant({
    grantee: 'srv',
    entityRtype: 'note',
    entityId: '*',
    includeDescendants: false,
    pathPrefix: '',
    rights: RUCD,
  });
  const tabNotes = tab.collection<Note>('note');
  await link.flush();
  await tab.subscribe({
    entityRtype: 'note',
    entityId: '*',
    includeDescendants: false,
    pathPrefix: '',
  });
  return { link, srv, tab, srvNotes, tabNotes };
}

/** Number of observers registered on a collection (internal, for leak checks). */
export function observerCount(col: Collection<any>): number {
  return (col as unknown as { observers: unknown[] }).observers.length;
}

/** Let createSubscriber's deferred (microtask) teardown run. */
export const tick = () => new Promise<void>((r) => setTimeout(r, 0));
