/**
 * The root rule (audit P#1, collab scene delete): a grant's delete right
 * never covers its root (Decided). One collab grant gives full rights inside
 * a scene and only read + update on the scene root itself, so the root's
 * author is never asked to delete it.
 */
import { describe, expect, it } from 'vitest';
import { linked, settle } from './collabShape.js';

describe('the root rule (one collab grant)', () => {
  it('delete is refused on the root and allowed inside', async () => {
    const x = await linked();
    expect(x.sDocs.get('leaf')).toBeTruthy();

    const inner = await settle([x.sDocs.remove('leaf')], x.flush);
    expect(inner.map((o) => o.status)).toEqual(['acked']);
    expect(x.aDocs.get('leaf')).toBeUndefined();

    // A single remove of the root, as an older peer would send it: the
    // author refuses it, and the root comes back here.
    const root = await settle([x.sDocs.remove('space')], x.flush);
    expect(root[0].status).toBe('rejected');
    expect(x.aDocs.get('space')).toBeTruthy();
    expect(x.sDocs.get('space')).toBeTruthy();
  });

  it('update on the root and create inside still pass', async () => {
    const x = await linked();
    const out = await settle(
      [
        x.sDocs.update('space', { name: 'renamed' }),
        x.sDocs.create({ id: 'new', p: 'space', name: 'new' }),
      ],
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked']);
    expect(x.aDocs.get('space')?.name).toBe('renamed');
    expect(x.aDocs.get('new')?.p).toBe('space');
  });
});
