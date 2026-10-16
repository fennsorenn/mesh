/** Keeps the README quick start honest: same code, asserted. */
import { it, expect } from 'vitest';
import { createLoopbackPair, createMeshPeer } from '../src/index.js';
it('README quick start works as written', async () => {
const models = { note: {} };
const link = createLoopbackPair('srv', 'srv#tab1');
const server = createMeshPeer({ identity: { peerId: 'srv' }, models, transports: [link.a] });
const tab = createMeshPeer({ identity: { peerId: 'srv#tab1' }, models, transports: [link.b] });
server.collection('note');
server.grants.grant({
  grantee: 'srv',
  entityRtype: 'note', entityId: '*', includeDescendants: false, pathPrefix: '',
  rights: { read: true, update: true, create: true, delete: true },
});
const notes = tab.collection<{ id: string; text: string }>('note');
await tab.subscribe({ entityRtype: 'note', entityId: '*', includeDescendants: false, pathPrefix: '' });
const h = notes.create({ id: 'n1', text: 'hello' });
const o = await h.ack;
expect(o.status).toBe('acked');
});
