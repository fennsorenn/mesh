import { flushSync } from 'svelte';
import { describe, expect, it } from 'vitest';
import { meshCanWrite, meshStatus } from '../src/index.js';
import { serverAndTab } from './helpers.js';

describe('meshStatus / meshCanWrite', () => {
  it('follow connectivity to the authority', async () => {
    const { link, tab, tabNotes } = await serverAndTab();
    const status = meshStatus(tab);
    const can = meshCanWrite(tab, tabNotes);
    const peers: number[] = [];
    const cans: boolean[] = [];
    const stop = $effect.root(() => {
      $effect(() => {
        peers.push(status.current.peers.length);
      });
      $effect(() => {
        cans.push(can.current);
      });
    });
    flushSync();
    link.disconnect();
    flushSync();
    link.connect();
    await link.flush();
    flushSync();
    expect(peers[0]).toBe(1);
    expect(peers).toContain(0);
    expect(peers.at(-1)).toBe(1);
    expect(cans[0]).toBe(true);
    expect(cans).toContain(false);
    expect(cans.at(-1)).toBe(true);
    stop();
  });
});
