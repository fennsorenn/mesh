/** What the package shows (decision 30): the app's API at the root, what
 *  transports, stores and storage adapters need in `/integration`, and
 *  nothing else. A name added here on purpose goes into the list. */
import { describe, expect, it } from 'vitest';
import * as root from '../src/index.js';
import * as integration from '../src/integration.js';
import { createLoopbackPair } from '../src/integration.js';
import { declare } from './declare.js';
import { home } from './grantShapes.js';

const members = (o: object) =>
  Object.getOwnPropertyNames(Object.getPrototypeOf(o)).filter(
    (n) => n !== 'constructor'
  );

const mk = (id: string, transports: integration.MeshTransport[] = []) =>
  root.createMeshPeer({
    identity: { peerId: id },
    models: declare({ note: { parents: ['home', 'note'] } }),
    transports,
  });

describe('what the package shows', () => {
  it('the root has what an app uses', () => {
    expect(Object.keys(root).sort()).toEqual([
      'BUILTIN_CHANNELS',
      'BlobError',
      'Collection',
      'ED25519',
      'GRANT_RTYPE',
      'HOME_RTYPE',
      'LazyRefusal',
      'MAILBOX_RTYPE',
      'MAX_BLOB_BYTES',
      'MAX_INLINE_BLOB_BYTES',
      'MeshPeer',
      'MeshValue',
      'REMOVE',
      'SHARE_RTYPE',
      'blobSource',
      'bytesSource',
      'clockField',
      'collectBlobRefs',
      'createMeshPeer',
      'createSha256',
      'defineChannel',
      'field',
      'getPath',
      'isBlobRef',
      'isClientParticipant',
      'isModelClass',
      'makeClientParticipantId',
      'metadataOf',
      'model',
      'modelOf',
      'parentOf',
      'participantServer',
      'path',
      'randomUUID',
      'setPath',
      'sha256Hex',
      'shareIdFor',
      'wire',
      'withParent',
    ]);
  });

  it('the integration entry has what plugs into a peer, and no name twice', () => {
    const names = Object.keys(integration).sort();
    expect(names).toEqual([
      'BLOB_CHUNK_BYTES',
      'BlobObjectStore',
      'HlcClock',
      'LruStore',
      'MESH_PROTOCOL',
      'MemoryBlobStore',
      'compareHLC',
      'createLoopbackPair',
      'encode',
    ]);
    expect(names.filter((n) => n in root)).toEqual([]);
  });

  it('a peer shows no bookkeeping', () => {
    const p = mk('S');
    try {
      expect([...Object.keys(p), ...members(p)].sort()).toEqual([
        'addTransport',
        'afterCommit',
        'batch',
        'blobs',
        'canRedo',
        'canUndo',
        'clearUndoHistory',
        'clock',
        'clockOffset',
        'clockRtt',
        'close',
        'collection',
        'comparisons',
        'connected',
        'core',
        'decider',
        'grants',
        'home',
        'homeId',
        'id',
        'keys',
        'lazy',
        'mailboxes',
        'mountsOf',
        'now',
        'onOutcome',
        'onStatus',
        'onUndoChange',
        'recordUndoStep',
        'redo',
        'status',
        'store',
        'subscribe',
        'toLocalTime',
        'toPeerTime',
        'tree',
        'types',
        'undo',
        'undoStatus',
        'value',
      ]);
    } finally {
      p.close();
    }
  });
});

describe('peer.decider', () => {
  it('names the home a document is in, and whether a write gets there now', async () => {
    const link = createLoopbackPair('S', 'S#t');
    const s = mk('S', [link.a]);
    const t = mk('S#t', [link.b]);
    try {
      s.grants.grant({
        grantee: 'S',
        root: home('S'),
        types: ['note'],
        rights: { read: true, update: true, create: true, delete: true },
      });
      s.collection('note').create({ id: 'a' }, { parent: home('S') });
      s.collection('note').create(
        { id: 'b' },
        { parent: { rtype: 'note', id: 'a' } }
      );
      void t.subscribe({ types: ['note'] });
      for (let i = 0; i < 5; i++) await link.flush();
      t.collection('note').create({ id: 'own' }, { parent: home('S#t') });

      expect(s.decider.of('note', 'b')).toBe('S');
      expect(s.decider.isSelf('note', 'b')).toBe(true);
      expect(s.decider.reachable('note', 'b')).toBe(true);

      expect(t.decider.of('note', 'b')).toBe('S');
      expect(t.decider.isSelf('note', 'b')).toBe(false);
      expect(t.decider.reachable('note', 'b')).toBe(true);
      expect(t.decider.of('note', 'own')).toBe('S#t');
      expect(t.decider.isSelf('note', 'own')).toBe(true);

      link.disconnect();
      expect(t.decider.of('note', 'b')).toBe('S');
      expect(t.decider.reachable('note', 'b')).toBe(false);
      expect(t.decider.reachable('note', 'own')).toBe(true);

      expect(t.decider.of('note', 'nowhere')).toBeUndefined();
    } finally {
      s.close();
      t.close();
    }
  });
});
