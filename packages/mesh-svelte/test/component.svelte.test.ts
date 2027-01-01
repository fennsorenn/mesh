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

  it('an edit that is open when its component goes, or shows another document, is given up', async () => {
    const { peer, notes } = solo();
    for (const id of ['a', 'b']) notes.create({ id, title: id });
    const target = document.createElement('div');
    const props = $state({ peer, id: 'a' });
    const app = mount(Provider, { target, props });
    flushSync();
    const type = (value: string) => {
      const input = target.querySelector('input')!;
      input.value = value;
      input.dispatchEvent(new Event('input', { bubbles: true }));
      flushSync();
    };
    type('aa');
    expect(notes.get('a')?.title).toBe('aa');
    props.id = 'b';
    flushSync();
    expect(notes.get('a')?.title).toBe('a');
    expect(target.querySelector('input')!.value).toBe('b');
    type('bb');
    expect(notes.get('b')?.title).toBe('bb');
    unmount(app);
    await tick();
    expect(notes.get('b')?.title).toBe('b');
    expect(notes.isLive('b')).toBe(false);
  });
});
