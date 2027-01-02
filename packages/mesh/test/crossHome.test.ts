/** A document stays in its home: putting a held one right below another
 *  server's home, by a move or by creating it again, is refused, whoever
 *  writes it and whatever its home knows of the other. */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import { colOf, declare } from './declare.js';
import { home, RUCD } from './grantShapes.js';

const known = ['unheard of', 'linked', 'with a document held here'] as const;

describe.each(known)('under a foreign home (%s)', (other) => {
  it.each([
    ['create', 'home'],
    ['move', 'home'],
    ['create', 'tab'],
    ['move', 'tab'],
  ] as const)('%s by the %s is refused', async (op, writer) => {
    const tab = createLoopbackPair('S', 'S#t');
    const far = createLoopbackPair('S', 'X');
    const open = (peerId: string, ...transports: MeshTransport[]) =>
      createMeshPeer({
        identity: { peerId },
        models: declare({ doc: {} }),
        transports,
      });
    const s = open('S', tab.a, ...(other === 'unheard of' ? [] : [far.a]));
    const t = open('S#t', tab.b);
    const x = open('X', far.b);
    try {
      const flush = async () => {
        for (let i = 0; i < 6; i++) {
          await tab.flush();
          await far.flush();
          await Promise.resolve();
        }
      };
      for (const p of [s, x])
        p.grants.grant({
          grantee: 'S',
          root: home(p.id),
          types: ['doc'],
          rights: RUCD,
        });
      colOf(s, 'doc').create({ id: 'd', n: 1 });
      if (other === 'with a document held here') {
        colOf(x, 'doc').create({ id: 'theirs' });
        void s.subscribe({ root: { rtype: 'doc', id: 'theirs' }, types: ['doc'] });
      }
      void t.subscribe({ types: ['doc'] });
      await flush();
      expect(colOf(t, 'doc').get('d')).toEqual({ id: 'd', n: 1 });
      if (other === 'with a document held here')
        expect(s.tree.parentOf('theirs')).not.toBeNull();

      const col = colOf(writer === 'home' ? s : t, 'doc');
      const to = { parent: home('X') };
      const { ack } =
        op === 'create' ? col.create({ id: 'd', n: 2 }, to) : col.move('d', to);
      await flush();
      expect(await ack).toMatchObject({
        status: 'rejected',
        reason: 'cross-home',
      });
      for (const p of [s, t]) {
        expect(p.tree.parentOf('d')).toEqual(home('S'));
        expect(colOf(p, 'doc').get('d')).toEqual({ id: 'd', n: 1 });
      }
      expect(colOf(x, 'doc').get('d')).toBeUndefined();
    } finally {
      for (const p of [s, t, x]) p.close();
    }
  });
});

it('the home refuses it too, from a tab that does not check', async () => {
  const tab = createLoopbackPair('S', 'S#t');
  const s = createMeshPeer({
    identity: { peerId: 'S' },
    models: declare({ doc: {} }),
    transports: [tab.a],
  });
  const t = createMeshPeer({
    identity: { peerId: 'S#t' },
    models: declare({ doc: {} }),
    transports: [tab.b],
  });
  try {
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['doc'],
      rights: RUCD,
    });
    colOf(s, 'doc').create({ id: 'd', n: 1 });
    void t.subscribe({ types: ['doc'] });
    await tab.flush();
    t['core'].places.placeRefusal = () => undefined;
    for (const write of [
      () => colOf(t, 'doc').move('d', { parent: home('X') }),
      () => colOf(t, 'doc').create({ id: 'd', n: 2 }, { parent: home('X') }),
    ]) {
      const { ack } = write();
      await tab.flush();
      expect((await ack).status).toBe('rejected');
      expect(s.tree.parentOf('d')).toEqual(home('S'));
      expect(colOf(s, 'doc').get('d')).toEqual({ id: 'd', n: 1 });
    }
  } finally {
    s.close();
    t.close();
  }
});
