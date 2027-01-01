/** Keeps the README quick start honest: same code, asserted. */
import { expect, it } from 'vitest';
import {
  createMeshPeer,
  field,
  model,
  type ModelFields,
} from '../src/index.js';
import { createLoopbackPair } from '../src/integration.js';

it('README quick start works as written', async () => {
  @model('note', { parents: ['home', 'note'] })
  class Note {
    @field('uuid') id!: string;
    @field('string') text!: string;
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

  server.grants.grant({
    grantee: 'srv',
    root: { rtype: 'home', id: 'srv' },
    types: ['note'],
    rights: { read: true, update: true, create: true, delete: true },
  });

  const notes = tab.collection(Note);
  await tab.subscribe({ types: ['note'] });
  const home = { rtype: 'home', id: 'srv' };
  const h = notes.create({ id: 'n1', text: 'hello' }, { parent: home });
  expect((await h.ack).status).toBe('acked');
  const under = { rtype: 'note', id: 'n1' };
  await notes.create({ id: 'n2', text: 'a reply' }, { parent: under }).ack;
  expect(tab.tree.children('n1')).toEqual([{ rtype: 'note', id: 'n2' }]);
  expect(tab.decider.of('note', 'n2')).toBe('srv');
  // "The tree", in short
  await notes.create({ id: 'n3', text: 'x' }, { parent: under, before: 'n2' })
    .ack;
  await notes.move('n3', { after: 'n2' }).ack;
  await notes.move('n2', { parent: home }).ack;
  expect(tab.tree.children('srv').map((c) => c.id)).toEqual(['n1', 'n2']);
  await notes.remove('n1').ack;
  expect(notes.all().map((n) => n.id)).toEqual(['n2']);
});

it('README models work as written', async () => {
  @model('note', { parents: ['home', 'note'] })
  class Note {
    @field('uuid') id!: string;
    @field('string') text!: string;
  }
  class StoredNote extends Note {
    static validate(d: ModelFields<Note>) {
      if (!d.text) throw new Error('a note needs text');
      return d;
    }
  }
  @model('todo')
  class Todo extends Note {
    @field('boolean') done?: boolean;
  }

  const link = createLoopbackPair('srv', 'srv#tab1');
  const server = createMeshPeer({
    identity: { peerId: 'srv' },
    models: [StoredNote, Todo],
    transports: [link.a],
  });
  const tab = createMeshPeer({
    identity: { peerId: 'srv#tab1' },
    models: [Note, Todo],
    transports: [link.b],
  });
  server.grants.grant({
    grantee: 'srv',
    root: { rtype: 'home', id: 'srv' },
    types: ['note', 'todo'],
    rights: { read: true, update: true, create: true, delete: true },
  });

  const notes = tab.collection(Note);
  await tab.subscribe({ types: ['note', 'todo'] });
  const home = { rtype: 'home', id: 'srv' };
  const n1 = notes.create({ id: 'n1', text: 'hello' }, { parent: home });
  expect((await n1.ack).status).toBe('acked');
  const n2 = notes.create({ id: 'n2', text: '' }, { parent: home });
  expect((await n2.ack).status).toBe('rejected');

  tab
    .collection(Todo)
    .create({ id: 't1', text: 'write docs' }, { parent: home });
  expect(notes.get('t1')?.text).toBe('write docs');
  const h = notes.update('t1', { text: 'write the docs' });
  expect((await h.ack).status).toBe('acked');
  expect(server.collection(Todo).get('t1')?.text).toBe('write the docs');
  expect(tab.tree.children('srv')).toContainEqual({ rtype: 'todo', id: 't1' });
});
