import { createMeshPeer, field, model } from '@fennsorenn/mesh';
import { createLoopbackPair } from '@fennsorenn/mesh/integration';
import { flushSync } from 'svelte';
import { expect, it, vi } from 'vitest';
import { meshChildren, meshDoc } from '../src/index.js';

@model('scene', { lazy: true })
class Scene {
  @field('string') id!: string;
}
@model('node', { parents: ['scene'] })
class Node {
  @field('string') id!: string;
  @field('string') title!: string;
}

it.each(['doc', 'children'] as const)(
  'a binding (%s) brings its unit in, holds it while read, and lets it go',
  async (kind) => {
    const IDLE = 60;
    const link = createLoopbackPair('S', 'S#t');
    const mk = (peerId: string, t: typeof link.a) =>
      createMeshPeer({
        identity: { peerId },
        models: [Scene, Node],
        transports: [t],
        unitIdleMs: IDLE,
      });
    const s = mk('S', link.a);
    const t = mk('S#t', link.b);
    s.grants.grant({
      grantee: 'S',
      root: { rtype: 'home', id: 'S' },
      types: ['scene', 'node'],
      rights: { read: true, update: true, create: true, delete: true },
    });
    s.collection(Scene).create({ id: 's1' });
    s.collection(Node).create(
      { id: 'n1', title: 'one' },
      { parent: { rtype: 'scene', id: 's1' } }
    );
    await link.flush();
    const nodes = t.collection(Node);
    const seen: (string | undefined)[] = [];
    const doc = meshDoc(nodes, 'n1');
    const children = meshChildren(nodes, 's1');
    const stop = $effect.root(() => {
      $effect(() => {
        seen.push(
          kind === 'doc' ? doc.current?.title : children.current[0]?.title
        );
      });
    });
    flushSync();
    await link.flush();
    flushSync();
    expect(seen).toEqual([undefined, 'one']);

    await new Promise((r) => setTimeout(r, IDLE * 3));
    s.collection(Node).set('n1', 'title', 'two');
    await link.flush();
    flushSync();
    expect(seen).toEqual([undefined, 'one', 'two']);

    stop();
    await vi.waitFor(() => expect(nodes.all()).toEqual([]));
    s.close();
    t.close();
  }
);
