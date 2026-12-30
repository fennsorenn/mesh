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
    note: { parents: ['home', 'note'] },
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

  const notes = tab.collection<{ id: string; text: string }>('note');
  await tab.subscribe({ types: ['note'] });
  const home = { rtype: 'home', id: 'srv' };
  const h = notes.create({ id: 'n1', text: 'hello' }, { parent: home });
  expect((await h.ack).status).toBe('acked');
  const under = { rtype: 'note', id: 'n1' };
  await notes.create({ id: 'n2', text: 'a reply' }, { parent: under }).ack;
  expect(tab.tree.children('n1')).toEqual([{ rtype: 'note', id: 'n2' }]);
  // "The tree", in short
  await notes.create({ id: 'n3', text: 'x' }, { parent: under, before: 'n2' })
    .ack;
  await notes.move('n3', { after: 'n2' }).ack;
  await notes.move('n2', { parent: home }).ack;
  expect(tab.tree.children('srv').map((c) => c.id)).toEqual(['n1', 'n2']);
  await notes.remove('n1').ack;
  expect(notes.all().map((n) => n.id)).toEqual(['n2']);
});

it('README class models work as written', async () => {
  @model('note', { parents: ['home', 'note'] })
  class Note {
    @field('uuid') id!: string;
    @field('string') text!: string;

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
  const parent = { rtype: 'home', id: 'srv' };
  const n1 = notes.create({ id: 'n1', text: 'hello' }, { parent });
  expect((await n1.ack).status).toBe('acked');
  const n2 = notes.create({ id: 'n2', text: '' }, { parent });
  expect((await n2.ack).status).toBe('rejected');
});
