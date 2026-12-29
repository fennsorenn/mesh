/** Keeps the README quick start honest: same code, asserted. */
import { expect, it } from 'vitest';
import {
  createLoopbackPair,
  createMeshPeer,
  field,
  model,
  type ModelDecl,
  type ModelFields,
} from '../src/index.js';

it('README quick start works as written', async () => {
  const models: Record<string, ModelDecl<any>> = {
    note: {
      parent: (d: { parentId?: string }) =>
        d.parentId
          ? { rtype: 'note', id: d.parentId }
          : { rtype: 'home', id: 'srv' },
    },
  };
  const link = createLoopbackPair('srv', 'srv#tab1');
  const server = createMeshPeer({
    identity: { peerId: 'srv' },
    models,
    transports: [link.a],
  });
  const tab = createMeshPeer({
    identity: { peerId: 'srv#tab1' },
    models,
    transports: [link.b],
  });

  server.collection('note');
  server.grants.grant({
    grantee: 'srv',
    root: { rtype: 'home', id: 'srv' },
    types: ['note'],
    rights: { read: true, update: true, create: true, delete: true },
  });

  const notes = tab.collection<{ id: string; text: string; parentId?: string }>(
    'note'
  );
  await tab.subscribe({ types: ['note'] });
  const h = notes.create({ id: 'n1', text: 'hello' });
  expect((await h.ack).status).toBe('acked');
});

it('README class models work as written', async () => {
  @model('note')
  class Note {
    @field('uuid') id!: string;
    @field('string') text!: string;
    @field('uuid') parentId?: string;

    static parent(d: ModelFields<Note>) {
      return d.parentId
        ? { rtype: 'note', id: d.parentId }
        : { rtype: 'home', id: 'srv' };
    }
    static validate(d: ModelFields<Note>) {
      if (!d.text) throw new Error('a note needs text');
      return d;
    }
  }

  const link = createLoopbackPair('srv', 'srv#tab1');
  const server = createMeshPeer({
    identity: { peerId: 'srv' },
    models: [Note],
    transports: [link.a],
  });
  const tab = createMeshPeer({
    identity: { peerId: 'srv#tab1' },
    models: [Note],
    transports: [link.b],
  });
  server.collection(Note);
  server.grants.grant({
    grantee: 'srv',
    root: { rtype: 'home', id: 'srv' },
    types: ['note'],
    rights: { read: true, update: true, create: true, delete: true },
  });

  const notes = tab.collection(Note);
  await tab.subscribe({ types: ['note'] });
  expect((await notes.create({ id: 'n1', text: 'hello' }).ack).status).toBe(
    'acked'
  );
  expect((await notes.create({ id: 'n2', text: '' }).ack).status).toBe(
    'rejected'
  );
});
