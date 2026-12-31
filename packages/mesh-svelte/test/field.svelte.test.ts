import { flushSync } from 'svelte';
import { describe, expect, it } from 'vitest';
import { meshField } from '../src/index.js';
import { serverAndTab, solo } from './helpers.js';

describe('meshField', () => {
  it('previews while editing, commits once (one undo step)', () => {
    const { notes, peer } = solo();
    notes.create({ id: 'a', title: 'A' });
    peer.clearUndoHistory();
    const f = meshField(notes, 'a', 'title', '', { previewIntervalMs: 0 });
    f.preview('AB');
    expect(f.value).toBe('AB');
    expect(f.editing).toBe(true);
    expect(notes.get('a')?.title).toBe('AB'); // preview overlay
    expect(notes.replica.raw('a')?.title).toBe('A'); // not committed
    expect(peer.canUndo()).toBe(false);
    f.preview('ABC');
    f.commit();
    expect(f.editing).toBe(false);
    expect(notes.replica.raw('a')?.title).toBe('ABC');
    expect(peer.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    peer.undo();
    expect(notes.get('a')?.title).toBe('A');
    expect(peer.canUndo()).toBe(false);
  });

  it('a commit that lands where it started is not a write', () => {
    const { notes, peer } = solo();
    notes.create({ id: 'a', title: 'A' });
    peer.clearUndoHistory();
    const f = meshField(notes, 'a', 'title', '', { previewIntervalMs: 0 });
    f.preview('AB');
    f.preview('A');
    f.commit();
    expect(peer.canUndo()).toBe(false);
    expect(notes.isLive('a')).toBe(false); // nor does its preview stay
  });

  it('cancel gives the edit up, here and at everyone who saw it', async () => {
    const { link, srvNotes, tabNotes } = await serverAndTab();
    srvNotes.create({ id: 'a', title: 'A' });
    await link.flush();
    const f = meshField(tabNotes, 'a', 'title', '', { previewIntervalMs: 0 });
    f.preview('AB');
    await link.flush();
    expect(srvNotes.get('a')?.title).toBe('AB');
    f.cancel();
    await link.flush();
    expect(f.editing).toBe(false);
    expect(f.value).toBe('A');
    expect(srvNotes.get('a')?.title).toBe('A');
  });

  it('livePreview: false keeps the draft local until commit', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    const f = meshField(notes, 'a', 'title', '', { livePreview: false });
    f.value = 'draft'; // bind:value path
    expect(f.value).toBe('draft');
    expect(notes.get('a')?.title).toBe('A');
    f.commit();
    expect(notes.get('a')?.title).toBe('draft');
  });

  it('throttles previews; the commit carries the final value', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    const f = meshField(notes, 'a', 'title', '', { previewIntervalMs: 60_000 });
    f.preview('1');
    f.preview('12');
    expect(notes.get('a')?.title).toBe('1'); // second preview throttled
    expect(f.value).toBe('12'); // the control still shows every change
    f.commit();
    expect(notes.get('a')?.title).toBe('12');
  });

  it('tracks the document outside an edit; the draft wins during one', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    const f = meshField(notes, 'a', 'title', '');
    const seen: string[] = [];
    const stop = $effect.root(() => {
      $effect(() => {
        seen.push(f.value);
      });
    });
    flushSync();
    notes.set('a', 'title', 'remote1');
    flushSync();
    f.preview('mine');
    flushSync();
    notes.set('a', 'title', 'remote2'); // concurrent edit mid-gesture
    flushSync();
    expect(seen.at(-1)).toBe('mine');
    f.commit();
    flushSync();
    expect(seen.at(-1)).toBe('mine');
    expect(seen.slice(0, 3)).toEqual(['A', 'remote1', 'mine']);
    expect(notes.get('a')?.title).toBe('mine');
    stop();
  });

  it('falls back when the document or path is missing; ignores writes then', () => {
    const { notes } = solo();
    const f = meshField(notes, 'nope', 'title', 'fallback');
    expect(f.value).toBe('fallback');
    f.set('x');
    expect(notes.get('nope')).toBeUndefined();
  });

  it('set() commits a discrete value directly', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A', n: 1 });
    const f = meshField(notes, 'a', 'n', 0);
    f.set(2);
    expect(notes.replica.raw('a')?.n).toBe(2);
  });

  it('attrs() parses input events and commits on blur', () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A', n: 1 });
    const f = meshField(notes, 'a', 'n', 0, { parse: Number, previewIntervalMs: 0 });
    const a = f.attrs();
    expect(a.value).toBe(1);
    a.oninput({ currentTarget: { value: '42' } } as unknown as Event);
    expect(f.value).toBe(42);
    a.onblur();
    expect(notes.replica.raw('a')?.n).toBe(42);
  });

  it('remote peers see the preview, then the commit', async () => {
    const { link, srvNotes, tabNotes } = await serverAndTab();
    srvNotes.create({ id: 'a', title: 'A' });
    await link.flush();
    const f = meshField(tabNotes, 'a', 'title', '', { previewIntervalMs: 0 });
    f.preview('typing');
    await link.flush();
    expect(srvNotes.get('a')?.title).toBe('typing');
    expect(srvNotes.replica.raw('a')?.title).toBe('A');
    f.commit();
    await link.flush();
    expect(srvNotes.replica.raw('a')?.title).toBe('typing');
  });
});
