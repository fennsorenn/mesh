/** Where a document that isn't saved (its base channel is a preview) may go. */
import { describe, expect, it, vi } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import { home } from './grantShapes.js';
import { colOf, declare } from './declare.js';

interface Doc {
  id: string;
  [k: string]: unknown;
}

const parents = ['home', 'node'];
const MODELS = {
  node: { parents },
  frame: { channels: ['preview'], parents },
};
const node = (id: string) => ({ rtype: 'node', id });

describe('a document that is not saved', () => {
  it('refuses one whose id another type’s document uses, here and off the wire', async () => {
    const models = declare(MODELS);
    const a = createMeshPeer({ identity: { peerId: 'A' }, models });
    const b = createMeshPeer({ identity: { peerId: 'B' }, models });
    const lb = createLoopbackPair('A', 'B');
    a.addTransport(lb.a);
    b.addTransport(lb.b);
    const nodes = colOf<Doc>(a, 'node');
    nodes.create({ id: 'root' });
    nodes.create({ id: 'child' }, { parent: node('root') });
    nodes.create({ id: 'other' });
    colOf<Doc>(b, 'node');
    const seen: string[] = [];
    colOf<Doc>(b, 'frame').observe('**', (c) => seen.push(c.id));
    a.grants.grant({
      grantee: 'B',
      root: home('A'),
      types: ['frame', 'node'],
      rights: { read: true },
    });
    const sub = b.subscribe({ types: ['frame', 'node'] });
    for (let i = 0; i < 5; i++) await lb.flush();
    await sub;
    expect(b.tree.parentOf('child')?.id).toBe('root');
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    const frames = colOf<Doc>(a, 'frame');
    const own = frames.create(
      { id: 'child' },
      { channel: 'preview', parent: node('other') }
    );
    expect(await own.ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^id-in-use: frame 'child'.* a node/),
    });
    // B holds a node A doesn't: A may send the frame, B drops it.
    colOf<Doc>(b, 'node').create({ id: 'bs' });
    frames.create({ id: 'bs' }, { channel: 'preview', parent: node('other') });
    frames.create({ id: 'f1' }, { channel: 'preview', parent: node('other') });
    for (let i = 0; i < 5; i++) await lb.flush();
    expect(seen).toEqual(['f1']);
    expect(b.tree.parentOf('bs')?.id).toBe('B');
    errors.mockRestore();
    for (const p of [a, b]) {
      expect(p.tree.parentOf('child')?.id).toBe('root');
      expect(p.tree.isDescendant('child', 'root')).toBe(true);
    }
  });
});
