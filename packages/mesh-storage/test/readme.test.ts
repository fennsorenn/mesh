/** The README's storage example, as written. */
import { createRequire } from 'node:module';
import type * as NodeSqlite from 'node:sqlite';
import { expect, it } from 'vitest';
import { createMeshPeer, field, model } from '@fennsorenn/mesh';
import { createLoopbackPair } from '@fennsorenn/mesh/integration';
import { jsonStorage, type Row } from '../src/json.js';

const { DatabaseSync } = createRequire(import.meta.url)(
  'node:sqlite'
) as typeof NodeSqlite;

it('README storage works as written', async () => {
  @model('note', { parents: ['home', 'note'] })
  class Note {
    @field('uuid') id!: string;
    @field('string') text!: string;
  }
  const models = [Note];
  const sqlite = new DatabaseSync(':memory:');

  const start = () => {
    const storage = jsonStorage({
      sync: true,
      run: (sql, params) => sqlite.prepare(sql).run(...(params as string[])),
      query: (sql, params) =>
        sqlite.prepare(sql).all(...(params as string[])) as Row[],
    });
    for (const sql of storage.schema()) sqlite.exec(sql);
    const link = createLoopbackPair('srv', 'srv#tab1');
    const server = createMeshPeer({
      identity: { peerId: 'srv' },
      models,
      ...storage.config,
    });
    storage.open(server);
    server.addTransport(link.a);
    return {
      server,
      link,
      stop() {
        server.close();
        storage.close();
      },
    };
  };

  const home = { rtype: 'home', id: 'srv' };
  let s = start();
  s.server.grants.grant({
    grantee: 'srv',
    root: home,
    types: ['note'],
    rights: { read: true, update: true, create: true, delete: true },
  });
  const tab = createMeshPeer({
    identity: { peerId: 'srv#tab1' },
    models,
    transports: [s.link.b],
  });
  await tab.subscribe({ types: ['note'] });
  const notes = tab.collection(Note);
  const h = notes.create({ id: 'n1', text: 'hello' }, { parent: home });
  expect((await h.ack).status).toBe('acked');
  tab.close();
  s.stop();

  s = start();
  expect(s.server.collection(Note).get('n1')?.text).toBe('hello');
  expect(s.server.tree.parentOf('n1')).toEqual(home);
  s.stop();
});
