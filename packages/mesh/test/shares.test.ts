/**
 * Share documents and mounts (dev-notes/plans/mesh-home-tree.md, phase 5).
 *
 * A grant delivered from another server is an offer: the receiving server
 * holds one share document per (remote home, shared root), made, updated and
 * removed by the mesh from grant delivery. The shared root is placed under
 * it locally, so who decides stops there and reads the share's home, and a
 * grant of the receiving server on its own home covers the cache only for
 * its own participants (no re-sharing). A share subscribes only while a
 * mount document of the receiving server's home points at it.
 *
 * Topology (collabShape.ts): author A holds `space` > `inner` > `leaf` and
 * grants server S on the space; S's tab T reads S's home; C is another
 * server.
 */
import { describe, expect, it } from 'vitest';
import type { AppliedChange } from '../src/replica.js';
import type { MeshMessage } from '../src/wire.js';
import { home } from './grantShapes.js';
import { linked, settle, SHARE_ID, type Doc } from './collabShape.js';
import { withParent } from '../src/parentSlot.js';

const subs = (log: MeshMessage[]) => log.filter((m) => m.t === 'sub');
const ALL = { read: true, update: true, create: true, delete: true };

describe('share documents from grant delivery', () => {
  it('one share per (issuer, root), with the grants merged', async () => {
    const x = await linked({ mount: false });
    try {
      expect(x.shares.get(SHARE_ID)).toEqual({
        id: SHARE_ID,
        holder: 'S',
        home: 'A',
        root: { rtype: 'doc', id: 'space' },
        types: ['doc'],
        rights: ALL,
        grants: [
          {
            id: 'collab',
            issuer: 'A',
            grantee: 'S',
            root: { rtype: 'doc', id: 'space' },
            types: ['doc'],
            rights: ALL,
            offer: { name: 'space', kind: 'scene' },
            key: x.s.keys.public,
          },
        ],
        offer: { name: 'space', kind: 'scene' },
        link: 'up',
      });
      // The tab reads it from S.
      expect(x.t.collection('share').get(SHARE_ID)).toEqual(
        x.shares.get(SHARE_ID)
      );
      // A second grant on the same root: still one share.
      x.a.grants.grant({
        id: 'another',
        grantee: 'S',
        root: { rtype: 'doc', id: 'space' },
        types: ['note'],
        rights: { read: true },
      });
      await x.flush();
      const share = x.shares.get(SHARE_ID)!;
      expect(x.shares.all()).toHaveLength(1);
      expect(share.types.sort()).toEqual(['doc', 'note']);
      expect(share.grants.map((g) => g.id)).toEqual(['another', 'collab']);
      expect(share.offer).toEqual({ name: 'space', kind: 'scene' });
      // Made by the mesh, off the undo stack.
      expect(x.s.canUndo()).toBe(false);
    } finally {
      x.close();
    }
  });

  it('withdrawing the grant removes the share; a link drop only flips link', async () => {
    const x = await linked({ mount: false });
    try {
      x.as.disconnect();
      await x.flush();
      expect(x.shares.get(SHARE_ID)?.link).toBe('down');
      expect(x.t.collection('share').get(SHARE_ID)).toMatchObject({
        link: 'down',
        rights: ALL,
      });
      x.as.connect();
      await x.flush();
      expect(x.shares.get(SHARE_ID)?.link).toBe('up');
      x.a.grants.revoke('collab');
      await x.flush();
      expect(x.shares.get(SHARE_ID)).toBeUndefined();
      expect(x.t.collection('share').get(SHARE_ID)).toBeUndefined();
    } finally {
      x.close();
    }
  });

  it('a grant rooted at a home makes a share that is never placed or subscribed', async () => {
    const x = await linked({ mount: false });
    try {
      x.a.grants.grant({
        id: 'names',
        grantee: 'S',
        root: home('A'),
        types: ['doc'],
        rights: { read: true },
      });
      await x.flush();
      const id = 'share:A:A';
      expect(x.shares.get(id)).toMatchObject({ root: home('A') });
      expect(x.s.tree.parentOf('A')).toBeNull();
      expect(subs(x.atA)).toEqual([]);
    } finally {
      x.close();
    }
  });
});

describe('a share subscribes while a mount points at it', () => {
  it('none before a mount; mounted, the space is cached; the last mount gone, the cache goes and the share stays', async () => {
    const x = await linked({ mount: false });
    try {
      expect(x.sDocs.get('space')).toBeUndefined();
      expect(subs(x.atA)).toEqual([]);
      x.mount();
      await x.flush();
      expect(subs(x.atA)).toHaveLength(1);
      for (const docs of [x.sDocs, x.tDocs])
        for (const id of ['space', 'inner', 'leaf'])
          expect(docs.get(id)).toBeTruthy();
      // The mesh's own interest is not listed.
      expect(x.s.status().subscriptions).toEqual([]);
      x.sDocs.remove(x.mountId);
      await x.flush();
      expect(x.atT.some((m) => m.t === 'drop')).toBe(true);
      for (const docs of [x.sDocs, x.tDocs])
        for (const id of ['space', 'inner', 'leaf']) {
          expect(docs.get(id)).toBeUndefined();
          expect(docs.replica.isTombstoned(id)).toBe(false);
        }
      expect(x.shares.get(SHARE_ID)).toBeTruthy();
      expect(x.aDocs.get('leaf')).toBeTruthy();
    } finally {
      x.close();
    }
  });

  it('a write of its home that crosses the last unmount does not stay here', async () => {
    const x = await linked();
    try {
      await x.flush();
      expect(x.sDocs.get('leaf')).toBeTruthy();
      // Neither has heard of the other's.
      x.aDocs.create({ id: 'late' }, { parent: { rtype: 'doc', id: 'space' } });
      x.aDocs.move('leaf', { parent: { rtype: 'doc', id: 'late' } });
      x.sDocs.remove(x.mountId);
      await x.flush();
      for (const p of [x.sDocs, x.tDocs])
        for (const id of ['space', 'inner', 'leaf', 'late'])
          expect(p.get(id)).toBeUndefined();
      // Mounted again, all of it is there.
      x.mount();
      await x.flush();
      for (const p of [x.sDocs, x.tDocs])
        for (const id of ['space', 'inner', 'leaf', 'late'])
          expect(p.get(id)).toBeTruthy();
    } finally {
      x.close();
    }
  });

  // Known limit (modules/mesh.md, "Dropping a subtree"): its server answers for
  // nothing there any more, so no comparison covers the copy. (If this starts
  // to pass, make it a plain test.)
  it.fails('a tab that is offline as the last mount goes lets go of its copy when it is back', async () => {
    const x = await linked();
    try {
      await x.flush();
      expect(x.tDocs.get('leaf')).toBeTruthy();
      x.st.disconnect();
      await x.flush();
      x.sDocs.remove(x.mountId);
      await x.flush();
      expect(x.sDocs.get('leaf')).toBeUndefined();
      x.st.connect();
      await x.flush();
      for (const id of ['space', 'inner', 'leaf'])
        expect(x.tDocs.get(id)).toBeUndefined();
    } finally {
      x.close();
    }
  });

  it('a mount made before the share subscribes when the grant arrives', async () => {
    const x = await linked({ mount: false });
    try {
      x.a.grants.revoke('collab');
      await x.flush();
      expect(x.shares.get(SHARE_ID)).toBeUndefined();
      x.mount();
      await x.flush();
      expect(x.sDocs.get('space')).toBeUndefined();
      x.a.grants.grant({
        id: 'collab',
        grantee: 'S',
        root: { rtype: 'doc', id: 'space' },
        types: ['doc'],
        rights: ALL,
      });
      await x.flush();
      expect(x.shares.get(SHARE_ID)).toBeTruthy();
      expect(x.sDocs.get('leaf')).toBeTruthy();
      expect(x.tDocs.get('leaf')).toBeTruthy();
    } finally {
      x.close();
    }
  });

  it('a stored grant that names a type the app dropped: the rest is subscribed', async () => {
    const x = await linked({ mount: false });
    try {
      x.a.grants.revoke('collab');
      x.a.collection('grant').put(
        {
          id: 'old',
          issuer: 'A',
          grantee: 'S',
          root: { rtype: 'doc', id: 'space' },
          types: ['gone', 'doc'],
          rights: ALL,
        } as never,
        { v: { t: 1, c: 0, n: 'A' }, place: { parent: home('A'), order: '' } }
      );
      x.as.disconnect();
      await x.flush();
      x.as.connect();
      await x.flush();
      x.mount();
      await x.flush();
      expect(x.shares.get(SHARE_ID)).toMatchObject({ types: ['gone', 'doc'] });
      expect(x.sDocs.get('leaf')).toBeTruthy();
    } finally {
      x.close();
    }
  });

  it('two mounts of one share: one subscription; removing one keeps the cache', async () => {
    const x = await linked({ mount: false });
    try {
      x.mount('m1');
      x.mount('m2');
      await x.flush();
      expect(subs(x.atA)).toHaveLength(1);
      x.sDocs.remove('m1');
      await x.flush();
      expect(x.sDocs.get('leaf')).toBeTruthy();
      expect(x.tDocs.get('leaf')).toBeTruthy();
      x.sDocs.remove('m2');
      await x.flush();
      expect(x.sDocs.get('leaf')).toBeUndefined();
    } finally {
      x.close();
    }
  });

  it('undoing a mount delete subscribes again and the content comes back', async () => {
    const x = await linked();
    try {
      x.s.clearUndoHistory();
      x.sDocs.remove(x.mountId);
      await x.flush();
      expect(x.sDocs.get('space')).toBeUndefined();
      expect(x.s.undo()).toBe(true);
      await x.flush();
      expect(x.sDocs.get(x.mountId)).toBeTruthy();
      for (const docs of [x.sDocs, x.tDocs])
        expect(docs.get('leaf')?.name).toBe('leaf');
    } finally {
      x.close();
    }
  });
});

describe('who decides the cached space', () => {
  it('the share stops the walk: A decides the space; the share is S’s', async () => {
    const x = await linked();
    try {
      expect(x.s.tree.parentOf('space')?.id).toBe(SHARE_ID);
      expect(x.t.tree.parentOf('space')?.id).toBe(SHARE_ID);
      for (const id of ['space', 'leaf']) {
        expect(x.s['core'].homes.deciderFor(x.sDocs, id)).toBe('A');
        expect(x.t['core'].homes.deciderFor(x.tDocs, id)).toBe('A');
      }
      expect(x.s['core'].homes.deciderFor(x.shares, SHARE_ID)).toBe('self');
      expect(x.t['core'].homes.deciderFor(x.t.collection('share'), SHARE_ID)).toBe('S');
      // The mount is S's own document.
      expect(x.s['core'].homes.deciderFor(x.sDocs, x.mountId)).toBe('self');
      // The cached root's content is untouched: it still names A's home.
      expect(x.sDocs.saved('space')).toEqual(
        withParent(x.aDocs.get('space')!, x.s.tree.parentOf('space'))
      );
    } finally {
      x.close();
    }
  });

  it("a tab's create and rename in the space are decided by A through the via: chain; deleting the root is refused", async () => {
    const x = await linked();
    try {
      const out = await settle(
        [
          x.tDocs.create({ id: 'new', p: 'space', name: 'new' }),
          x.tDocs.update('inner', { name: 'renamed' }),
        ],
        x.flush
      );
      expect(out.map((o) => o.status)).toEqual(['acked', 'acked']);
      expect(x.aDocs.get('new')?.p).toBe('space');
      expect(x.aDocs.get('inner')?.name).toBe('renamed');
      // A checked the tab's writes by their origin, through S's via: grant.
      const via = x.s.grants.list().find((g) => g.id.startsWith('via:'));
      expect(via?.narrows).toBe('collab');
      const root = await settle([x.tDocs.remove('space')], x.flush);
      expect(root[0].status).toBe('rejected');
      expect(x.aDocs.get('space')).toBeTruthy();
      expect(x.tDocs.get('space')).toBeTruthy();
    } finally {
      x.close();
    }
  });

  it('a tombstone in the space records A as its home', async () => {
    const x = await linked();
    try {
      const removes: AppliedChange<Doc>[] = [];
      x.sDocs.onCommitted((c) => {
        if (c.op === 'remove') removes.push(c);
      });
      x.aDocs.remove('leaf');
      await x.flush();
      expect(x.sDocs.replica.isTombstoned('leaf')).toBe(true);
      expect(x.s['core'].homes.removedChainOf('leaf')).toEqual([
        'leaf',
        'inner',
        'space',
        SHARE_ID,
        'S',
      ]);
      expect(x.s.decider.isSelf('doc', 'leaf')).toBe(false);
      expect(removes.map((c) => [c.id, c.cached])).toEqual([['leaf', true]]);
    } finally {
      x.close();
    }
  });
});

describe('coverage through a share (no re-sharing)', () => {
  it("the tab reads the space under S's grant on its home, without the via: grant", async () => {
    const x = await linked();
    try {
      // S's app narrows A's grant itself: the mesh keeps no via: grant then.
      x.s.grants.grant({
        id: 'narrow',
        grantee: 'S#other',
        root: { rtype: 'doc', id: 'leaf' },
        types: ['doc'],
        rights: { read: true },
        narrows: 'collab',
      });
      await x.flush();
      expect(x.s.grants.list().some((g) => g.id.startsWith('via:'))).toBe(
        false
      );
      for (const id of ['space', 'inner', 'leaf'])
        expect(x.tDocs.get(id)).toBeTruthy();
      x.aDocs.update('leaf', { name: 'live' });
      await x.flush();
      expect(x.tDocs.get('leaf')?.name).toBe('live');
    } finally {
      x.close();
    }
  });

  it("S's grant to server C on S's home does not reach the space", async () => {
    const x = await linked({ withC: true });
    try {
      x.sDocs.create({ id: 'own', home: 'S', name: 'own' });
      x.s.grants.grant({
        grantee: 'C',
        root: home('S'),
        types: ['doc'],
        rights: { read: true },
      });
      await x.flush();
      await x.c.subscribe({ types: ['doc'] });
      await x.flush();
      expect(x.cDocs.get('own')).toBeTruthy();
      for (const id of ['space', 'inner', 'leaf'])
        expect(x.cDocs.get(id)).toBeUndefined();
      x.aDocs.update('leaf', { name: 'live' });
      await x.flush();
      expect(x.cDocs.get('leaf')).toBeUndefined();
    } finally {
      x.close();
    }
  });
});
