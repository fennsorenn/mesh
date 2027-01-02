import { createMeshPeer, field, model } from '@fennsorenn/mesh';
import { act, type ReactElement } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach } from 'vitest';

(globalThis as Record<string, unknown>).IS_REACT_ACT_ENVIRONMENT = true;

@model('note', {
  parents: ['home', 'note'],
  channels: ['committed', 'preview', 'local'],
})
export class Note {
  @field('string') id!: string;
  @field('string') title!: string;
}

/** A peer deciding its own notes, no transport. */
export function solo(peerId = 'S') {
  const peer = createMeshPeer({ identity: { peerId }, models: [Note] });
  return { peer, notes: peer.collection(Note) };
}

const roots: Root[] = [];
afterEach(async () => {
  for (const root of roots.splice(0)) await act(async () => root.unmount());
});

/** Mount `el`; `show` renders something else in its place. */
export async function mount(el: ReactElement) {
  const div = document.createElement('div');
  const root = createRoot(div);
  roots.push(root);
  const show = (next: ReactElement) => act(async () => root.render(next));
  await show(el);
  return { text: () => div.textContent, show };
}
