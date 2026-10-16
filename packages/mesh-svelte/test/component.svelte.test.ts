import { flushSync, mount, unmount } from 'svelte';
import { describe, expect, it } from 'vitest';
import Provider from './Provider.svelte';
import { observerCount, solo, tick } from './helpers.js';

describe('in a component tree', () => {
  it('context + doc + field bound to an <input>', async () => {
    const { peer, notes } = solo();
    notes.create({ id: 'a', title: 'Hello' });
    const target = document.createElement('div');
    const app = mount(Provider, { target, props: { peer, id: 'a' } });
    flushSync();
    const h1 = target.querySelector('h1')!;
    const input = target.querySelector('input')!;
    expect(h1.textContent).toBe('Hello');
    expect(input.value).toBe('Hello');
    expect(input.disabled).toBe(false);

    input.value = 'Hello!';
    input.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    expect(h1.textContent).toBe('Hello!'); // preview overlay shows
    expect(notes.replica.raw('a')?.title).toBe('Hello');

    input.dispatchEvent(new Event('blur'));
    flushSync();
    expect(notes.replica.raw('a')?.title).toBe('Hello!');

    notes.set('a', 'title', 'From elsewhere');
    flushSync();
    expect(h1.textContent).toBe('From elsewhere');
    expect(input.value).toBe('From elsewhere');

    unmount(app);
    await tick();
    expect(observerCount(notes)).toBe(0);
  });
});
