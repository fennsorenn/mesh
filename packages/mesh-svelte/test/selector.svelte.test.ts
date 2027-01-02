import { flushSync } from 'svelte';
import { parentOf } from '@fennsorenn/mesh';
import { describe, expect, it } from 'vitest';
import {
  meshAll,
  meshChildren,
  meshDoc,
  meshSelector,
  meshSubtree,
  meshValue,
} from '../src/index.js';
import { at, observerCount, solo, tick, type Note } from './helpers.js';

/** Run `read` inside an effect root, recording every value it observes. */
function track<R>(read: () => R) {
  const seen: R[] = [];
  const stop = $effect.root(() => {
    $effect(() => {
      seen.push(read());
    });
  });
  flushSync();
  return { seen, stop };
}

describe('the parent on the document', () => {
  it('is on what every binding gives, and a move re-runs its readers', () => {
    const { notes } = solo();
    for (const id of ['a', 'b']) notes.create({ id, title: id });
    notes.create({ id: 'x', title: 'x' }, at('a'));
    const doc = meshDoc(notes, 'x');
    const t = track(() => parentOf(doc.current)?.id);
    const lists = track(() => [
      meshAll(notes).current.map((d) => parentOf(d)?.id),
      meshSubtree(notes, 'b').current.map((d) => parentOf(d)?.id),
      meshChildren(notes, 'a').current.map((d) => parentOf(d)?.id),
    ]);
    notes.move('x', at('b'));
    flushSync();
    expect(t.seen).toEqual(['a', 'b']);
    expect(lists.seen.at(0)).toEqual([['S', 'S', 'a'], ['S'], ['a']]);
    expect(lists.seen.at(-1)).toEqual([['S', 'S', 'b'], ['S', 'b'], []]);
    t.stop();
    lists.stop();
  });
});

describe('meshDoc', () => {
  it('re-runs readers when the document changes', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'one' });
    const doc = meshDoc(notes, 'a');
    const t = track(() => doc.current?.title);
    notes.set('a', 'title', 'two');
    flushSync();
    notes.remove('a');
    flushSync();
    expect(t.seen).toEqual(['one', 'two', undefined]);
    t.stop();
  });

  it('ignores changes to other documents (same reference, no re-run)', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'one' });
    notes.create({ id: 'b', title: 'x' });
    const doc = meshDoc(notes, 'a');
    const t = track(() => doc.current);
    notes.set('b', 'title', 'y');
    flushSync();
    expect(t.seen).toHaveLength(1);
    t.stop();
  });

  it('shows preview overlays, and the commit replaces them', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'one' });
    const doc = meshDoc(notes, 'a');
    const t = track(() => doc.current?.title);
    notes.set('a', 'title', 'draft', { channel: 'preview' });
    flushSync();
    notes.set('a', 'title', 'final');
    flushSync();
    expect(t.seen).toEqual(['one', 'draft', 'final']);
    t.stop();
  });

  it('reads fresh outside a reactive context, without subscribing', () => {
    const { notes } = solo();
    const doc = meshDoc(notes, 'a');
    expect(doc.current).toBeUndefined();
    notes.create({ id: 'a', title: 'one' });
    expect(doc.current?.title).toBe('one');
    expect(observerCount(notes)).toBe(0);
  });

  it('subscribes once per binding and unsubscribes when the last reader goes', async () => {
    const { notes } = solo();
    const doc = meshDoc(notes, 'a');
    const t1 = track(() => doc.current);
    const t2 = track(() => doc.current);
    expect(observerCount(notes)).toBe(1);
    t1.stop();
    await tick();
    expect(observerCount(notes)).toBe(1);
    t2.stop();
    await tick();
    expect(observerCount(notes)).toBe(0);
  });

  it('a binding created in $derived follows a reactive id', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    notes.create({ id: 'b', title: 'B' });
    const seen: (string | undefined)[] = [];
    let id = $state('a');
    const stop = $effect.root(() => {
      const doc = $derived(meshDoc(notes, id));
      $effect(() => {
        seen.push(doc.current?.title);
      });
    });
    flushSync();
    id = 'b';
    flushSync();
    notes.set('a', 'title', 'A2'); // old binding: no longer read
    flushSync();
    notes.set('b', 'title', 'B2');
    flushSync();
    expect(seen).toEqual(['A', 'B', 'B2']);
    stop();
  });
});

describe('collection-shaped bindings', () => {
  it('meshSubtree / meshChildren / meshAll track structure', () => {
    const { notes } = solo();
    notes.create({ id: 'r', title: 'root' });
    notes.create({ id: 'c1', title: 'c1' }, at('r'));
    const sub = meshSubtree(notes, 'r');
    const kids = meshChildren(notes, 'r');
    const all = meshAll(notes);
    const ts = track(() => sub.current.map((n) => n.id));
    const tk = track(() => kids.current.map((n) => n.id));
    const ta = track(() => all.current.length);
    notes.create({ id: 'g1', title: 'g1' }, at('c1'));
    flushSync();
    expect(ts.seen.at(-1)).toEqual(['r', 'c1', 'g1']);
    expect(tk.seen.at(-1)).toEqual(['c1']);
    expect(ta.seen).toEqual([2, 3]);
    [ts, tk, ta].forEach((t) => t.stop());
  });

  it('values are referentially stable between changes', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    const all = meshAll(notes);
    let first: Note[] | undefined;
    let second: Note[] | undefined;
    const stop = $effect.root(() => {
      $effect(() => {
        first = all.current;
        second = all.current;
      });
    });
    flushSync();
    expect(first).toBe(second);
    stop();
  });

  it('meshSelector skip ignores matching changes', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A', n: 0 });
    let computes = 0;
    const sel = meshSelector(
      notes,
      '**',
      (c) => {
        computes++;
        return c.all().map((n) => n.title);
      },
      { skip: (ch) => ch.op === 'layer' }
    );
    const t = track(() => sel.current);
    const before = computes;
    notes.set('a', 'n', 5, { channel: 'preview' });
    flushSync();
    expect(computes).toBe(before);
    expect(t.seen).toHaveLength(1);
    notes.set('a', 'title', 'B');
    flushSync();
    expect(t.seen.at(-1)).toEqual(['B']);
    t.stop();
  });
});

describe('meshValue', () => {
  it('reads a path, writes through set() and through assignment', () => {
    const { notes, peer } = solo();
    notes.create({ id: 'a', title: 'A' });
    const title = meshValue<string, Note>(notes, 'a', 'title');
    const t = track(() => title.current);
    title.set('B');
    flushSync();
    title.current = 'C';
    flushSync();
    expect(t.seen).toEqual(['A', 'B', 'C']);
    expect(notes.get('a')?.title).toBe('C');
    expect(peer.canUndo()).toBe(true);
    t.stop();
  });

  it('defaults apply to every write (e.g. preview)', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    const title = meshValue<string, Note>(notes, 'a', 'title', { channel: 'preview' });
    title.set('P');
    expect(notes.get('a')?.title).toBe('P');
    expect(notes.replica.raw('a')?.title).toBe('A');
  });
});
