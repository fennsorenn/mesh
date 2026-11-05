/**
 * Content-addressed blob transfer (blobs.ts): a server S and tabs S#a, S#b,
 * relayed through S (no direct links here; routing is siblings.test.ts).
 */
import { afterEach, describe, expect, it } from 'vitest';
import { createHash } from 'node:crypto';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { BlobError, BlobStore, sha256Hex } from '../src/blobs.js';

const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
});

function world() {
  const legs: LoopbackPair[] = [];
  const s = createMeshPeer({ identity: { peerId: 'S' } });
  peers.push(s);
  s.grants.grant({
    grantee: 'S',
    entityRtype: '_blob',
    entityId: '*',
    includeDescendants: false,
    pathPrefix: '',
    rights: { read: true, update: true, create: true, delete: true },
  });
  s.collection('_blob', { channels: ['control'] });
  const tab = (name: string) => {
    const id = `S#${name}`;
    const lb = createLoopbackPair('S', id);
    legs.push(lb);
    s.addTransport(lb.a);
    const p = createMeshPeer({ identity: { peerId: id }, transports: [lb.b] });
    peers.push(p);
    return { peer: p, leg: lb };
  };
  const a = tab('a');
  const b = tab('b');
  const flush = async () => {
    for (let i = 0; i < 3; i++) for (const l of legs) await l.flush();
  };
  return { s, a, b, flush, tab };
}

const bytes = (n: number, seed = 1) => {
  const out = new Uint8Array(n);
  let x = seed;
  for (let i = 0; i < n; i++) {
    x = (x * 1103515245 + 12345) >>> 0;
    out[i] = x >>> 24;
  }
  return out;
};

describe('BlobStore', () => {
  it('hashes like sha256 (WebCrypto and the plain fallback)', async () => {
    for (const n of [0, 1, 55, 56, 64, 1000, 100_003]) {
      const b = bytes(n, n + 7);
      const want = createHash('sha256').update(b).digest('hex');
      expect(await sha256Hex(b)).toBe(want);
      const subtle = globalThis.crypto.subtle;
      Object.defineProperty(globalThis.crypto, 'subtle', { value: undefined, configurable: true });
      try {
        expect(await sha256Hex(b)).toBe(want);
      } finally {
        Object.defineProperty(globalThis.crypto, 'subtle', { value: subtle, configurable: true });
      }
    }
  });

  it('fetches a blob in chunks from the tab that put it, verified', async () => {
    const t = world();
    const sa = new BlobStore(t.a.peer, { chunkBytes: 1000, inFlight: 3 });
    const sb = new BlobStore(t.b.peer);
    await t.flush();
    const data = bytes(10_500);
    const hash = await sa.put(data);
    const progress: number[] = [];
    const got = await sb.fetch(hash, {
      from: 'S#a',
      onProgress: (r) => progress.push(r),
    });
    expect(got).toEqual(data);
    expect(progress.at(-1)).toBe(10_500);
    expect(progress.length).toBe(12); // 0, then 11 chunks
    // B serves it now too, and has it without the network.
    expect(await sb.has(hash)).toBe(true);
  });

  it('shares one transfer between concurrent fetches', async () => {
    const t = world();
    const sa = new BlobStore(t.a.peer, { chunkBytes: 1000 });
    const sb = new BlobStore(t.b.peer);
    let asked = 0;
    t.a.peer.collection('_blob').observe('**', (c) => {
      if (c.request) asked++;
    });
    await t.flush();
    const hash = await sa.put(bytes(4000));
    const [x, y] = await Promise.all([
      sb.fetch(hash, { from: 'S#a' }),
      sb.fetch(hash, { from: 'S#a' }),
    ]);
    expect(x).toBe(y);
    expect(asked).toBe(1 + 4);
  });

  it('rejects bytes that are not what the hash says', async () => {
    const t = world();
    const sa = new BlobStore(t.a.peer, { chunkBytes: 1000 });
    const sb = new BlobStore(t.b.peer);
    await t.flush();
    const hash = await sa.put(bytes(3000));
    // A lies: serves other bytes of the same size under that hash.
    (sa as unknown as { memory: Map<string, Uint8Array> }).memory.set(hash, bytes(3000, 99));
    await expect(sb.fetch(hash, { from: 'S#a' })).rejects.toMatchObject({ code: 'corrupt' });
    expect(await sb.has(hash)).toBe(false);
  });

  it('refuses blobs over maxBytes on both sides', async () => {
    const t = world();
    const sa = new BlobStore(t.a.peer, { maxBytes: 5000 });
    const sb = new BlobStore(t.b.peer, { maxBytes: 2000 });
    await t.flush();
    await expect(sa.put(bytes(6000))).rejects.toBeInstanceOf(BlobError);
    const hash = await sa.put(bytes(3000));
    await expect(sb.fetch(hash, { from: 'S#a' })).rejects.toMatchObject({ code: 'too-large' });
  });

  it('reports a hash the owner does not have', async () => {
    const t = world();
    new BlobStore(t.a.peer);
    const sb = new BlobStore(t.b.peer);
    await t.flush();
    await expect(sb.fetch('00'.repeat(32), { from: 'S#a' })).rejects.toMatchObject({ code: 'missing' });
  });

  it('fails when the owner leaves mid-transfer', async () => {
    const t = world();
    const sa = new BlobStore(t.a.peer, { chunkBytes: 100, inFlight: 1 });
    const sb = new BlobStore(t.b.peer, { timeoutMs: 200 });
    await t.flush();
    const hash = await sa.put(bytes(5000));
    const p = sb.fetch(hash, {
      from: 'S#a',
      onProgress: (r) => {
        if (r >= 1000) t.a.leg.disconnect();
      },
    });
    await expect(p).rejects.toBeInstanceOf(BlobError);
    expect(await sb.has(hash)).toBe(false);
  });

  it('keeps blobs in the given cache', async () => {
    const t = world();
    const disk = new Map<string, Uint8Array>();
    const cache = { get: (h: string) => disk.get(h), put: (h: string, b: Uint8Array) => void disk.set(h, b) };
    const sa = new BlobStore(t.a.peer);
    const sb = new BlobStore(t.b.peer, { cache });
    await t.flush();
    const hash = await sa.put(bytes(100));
    await sb.fetch(hash, { from: 'S#a' });
    expect(disk.get(hash)).toEqual(bytes(100));
    // A fresh store over the same cache has it without asking anyone.
    const again = new BlobStore(t.tab('c').peer, { cache });
    expect(await again.fetch(hash, { from: 'nobody' })).toEqual(bytes(100));
  });

  it('reads a cached blob once while serving it chunk by chunk', async () => {
    const t = world();
    const disk = new Map<string, Uint8Array>();
    let reads = 0;
    const cache = {
      get: (h: string) => (reads++, disk.get(h)),
      put: (h: string, b: Uint8Array) => void disk.set(h, b),
    };
    const sa = new BlobStore(t.a.peer, { cache, chunkBytes: 100 });
    const sb = new BlobStore(t.b.peer);
    await t.flush();
    const hash = await sa.put(bytes(2000));
    await sb.fetch(hash, { from: 'S#a' });
    expect(reads).toBe(1);
  });
});
