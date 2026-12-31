/**
 * An unstored document (a control command) is placed in the containment index
 * where its op puts it, so a subtree subscription receives it.
 */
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
  cmd: { channels: ['control'], parents },
};
const FRAMES = {
  node: { parents },
  frame: { channels: ['preview'], parents },
};
const node = (id: string) => ({ rtype: 'node', id });

describe('unstored documents in a subtree', () => {
  it('a control write under a subscribed subtree reaches the subscriber', async () => {
    const models = MODELS;
    const a = createMeshPeer({
      identity: { peerId: 'A' },
      models: declare(models),
      transports: [],
    });
    const b = createMeshPeer({
      identity: { peerId: 'B' },
      models: declare(models),
      transports: [],
    });
    const lb = createLoopbackPair('A', 'B');
    a.addTransport(lb.a);
    b.addTransport(lb.b);
    colOf<Doc>(a, 'node').create({ id: 'root' });
    const aCmd = colOf<Doc>(a, 'cmd');
    const seen: string[] = [];
    colOf<Doc>(b, 'node');
    colOf<Doc>(b, 'cmd').observe('**', (c) => seen.push(c.id));
    a.grants.grant({
      grantee: 'B',
      root: { rtype: 'node', id: 'root' },
      types: ['cmd', 'frame', 'node'],
      rights: { read: true },
    });
    const sub = b.subscribe({
      types: ['cmd', 'frame', 'node'],
      root: { rtype: 'node', id: 'root' },
    });
    for (let i = 0; i < 5; i++) await lb.flush();
    await sub;
    aCmd.create(
      { id: 'inside' },
      { channel: 'control', parent: node('root') }
    );
    aCmd.create({ id: 'outside' }, { channel: 'control' });
    for (let i = 0; i < 5; i++) await lb.flush();
    expect(seen).toEqual(['inside']);
    // Placed only while routed: a command is not kept, so neither is its
    // index entry.
    expect(a.tree.parentOf('inside')).toBeNull();
    expect(b.tree.parentOf('inside')).toBeNull();
  });

  it('refuses one whose id another type’s document uses, here and off the wire', async () => {
    const models = declare(FRAMES);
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
      types: ['cmd', 'frame', 'node'],
      rights: { read: true },
    });
    const sub = b.subscribe({ types: ['cmd', 'frame', 'node'] });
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
    expect(errors.mock.calls.flat().join()).toMatch(/dropped an op of A/);
    errors.mockRestore();
    for (const p of [a, b]) {
      expect(p.tree.parentOf('child')?.id).toBe('root');
      expect(p.tree.isDescendant('child', 'root')).toBe(true);
    }
  });

  it('an addressed control write under the subtree reaches only its addressee', async () => {
    const models = MODELS;
    const a = createMeshPeer({
      identity: { peerId: 'A' },
      models: declare(models),
      transports: [],
    });
    colOf<Doc>(a, 'node').create({ id: 'root' });
    const aCmd = colOf<Doc>(a, 'cmd');
    const seen: Record<string, string[]> = {};
    const flushes: (() => Promise<void>)[] = [];
    const subs: Promise<unknown>[] = [];
    for (const id of ['B', 'C']) {
      const peer = createMeshPeer({
        identity: { peerId: id },
        models: declare(models),
        transports: [],
      });
      const lb = createLoopbackPair('A', id);
      a.addTransport(lb.a);
      peer.addTransport(lb.b);
      flushes.push(lb.flush);
      colOf<Doc>(peer, 'node');
      seen[id] = [];
      colOf<Doc>(peer, 'cmd').observe('**', (c) => seen[id].push(c.id));
      a.grants.grant({
        grantee: id,
        root: { rtype: 'node', id: 'root' },
        types: ['cmd', 'frame', 'node'],
        rights: { read: true },
      });
      subs.push(
        peer.subscribe({
          types: ['cmd', 'frame', 'node'],
          root: { rtype: 'node', id: 'root' },
        })
      );
    }
    const flush = async () => {
      for (let i = 0; i < 5; i++) for (const f of flushes) await f();
    };
    await flush();
    await Promise.all(subs);
    aCmd.create(
      { id: 'for-b' },
      { channel: 'control', to: 'B', parent: node('root') }
    );
    await flush();
    expect(seen).toEqual({ B: ['for-b'], C: [] });
    expect(a.tree.parentOf('for-b')).toBeNull();
  });

  it("a control write under a home-rooted grant reaches the server's tab", async () => {
    const models = declare(MODELS);
    const s = createMeshPeer({ identity: { peerId: 'S' }, models });
    const t = createMeshPeer({ identity: { peerId: 'S#t' }, models });
    const lb = createLoopbackPair('S', 'S#t');
    s.addTransport(lb.a);
    t.addTransport(lb.b);
    colOf<Doc>(s, 'node').create({ id: 'n1' });
    const sCmd = colOf<Doc>(s, 'cmd');
    colOf<Doc>(t, 'node');
    const seen: string[] = [];
    colOf<Doc>(t, 'cmd').observe('**', (c) => seen.push(c.id));
    // The server's tabs (grantee: the server) may read commands at home.
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['cmd', 'node'],
      rights: { read: true },
    });
    const sub = t.subscribe({ types: ['cmd', 'node'] });
    for (let i = 0; i < 5; i++) await lb.flush();
    await sub;
    sCmd.create({ id: 'at-home' }, { channel: 'control' });
    sCmd.create(
      { id: 'below' },
      { channel: 'control', parent: node('n1') }
    );
    for (let i = 0; i < 5; i++) await lb.flush();
    // Placed until egress ran, so the grant's root covered both.
    expect(seen).toEqual(['at-home', 'below']);
    expect(s.tree.parentOf('at-home')).toBeNull();
    expect(s.tree.parentOf('below')).toBeNull();
  });
});
