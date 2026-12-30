/**
 * Blobs (W5 core): content-addressed bytes on the mesh links, access derived
 * at egress, pull-through across servers, verified by hash.
 */
import { describe, expect, it } from 'vitest';
import {
  BLOB_CHUNK_BYTES,
  BLOB_WINDOW_CHUNKS,
  BlobObjectStore,
  BlobService,
  MemoryBlobStore,
  blobSource,
  createSha256,
  type BlobHost,
  UNRETAINED_ACCESS_MS,
  collectBlobRefs,
  decodeFrame,
  encodeFrame,
  isBlobRef,
  sha256Hex,
  type BlobRef,
  type BlobStore,
} from '../src/blobs.js';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Collection } from '../src/collection.js';
import { home, homeParent, placed, placedModels } from './grantShapes.js';
import { colOf } from './declare.js';

const MODELS = placedModels({ cue: { channels: ['control'] }, doc: {}, cmd: { channels: ['control'] } });

interface Doc {
  id: string;
  audio?: BlobRef;
  [k: string]: unknown;
}

const bytesOf = (n: number, seed = 1): Uint8Array => {
  const b = new Uint8Array(n);
  for (let i = 0; i < n; i++) b[i] = (i * 31 + seed) & 0xff;
  return b;
};

/** Await `p` while pumping the loopback links (delivery is macrotask-based and
 *  hashing is async). */
async function settle<T>(
  p: Promise<T>,
  flush: () => Promise<void>
): Promise<T> {
  let done = false;
  const out = p.finally(() => (done = true));
  out.catch(() => {});
  for (let i = 0; i < 5000 && !done; i++) {
    await flush();
    await new Promise((r) => setTimeout(r, 1));
  }
  return out;
}

/** A grant on `rtype` everywhere under `server`'s home. */
const under = (server: string, rtype: string) => ({
  root: home(server),
  types: [rtype],
});

/** Server S with tabs S#t1, S#t2; `cue` on control, `doc` committed. */
function star(opts: { now?: () => number; store?: BlobStore } = {}) {
  const s = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S' },
    transports: [],
    now: opts.now,
    blobStore: opts.store,
  });
  const parent = homeParent('S');
  const sCue = placed<Doc>(s, 'cue', { parent });
  const sDoc = placed<Doc>(s, 'doc', { parent });
  const gids: Record<string, string> = {};
  for (const rtype of ['cue', 'doc'])
    gids[rtype] = s.grants.grant({
      grantee: 'S',
      ...under('S', rtype),
      rights: { read: true },
    });
  const flushes: (() => Promise<void>)[] = [];
  const tabs: Record<string, MeshPeer> = {};
  const cols: Record<string, { cue: Collection<Doc>; doc: Collection<Doc> }> =
    {};
  for (const name of ['t1', 't2']) {
    const id = `S#${name}`;
    const lb = createLoopbackPair('S', id);
    s.addTransport(lb.a);
    const peer = createMeshPeer({
      models: MODELS,
      identity: { peerId: id },
      transports: [lb.b],
    });
    cols[name] = {
      cue: placed<Doc>(peer, 'cue', { parent }),
      doc: placed<Doc>(peer, 'doc', { parent }),
    };
    tabs[name] = peer;
    flushes.push(lb.flush);
  }
  const flush = async () => {
    for (let i = 0; i < 3; i++) for (const f of flushes) await f();
  };
  const subscribe = async (name: string, rtype: string) => {
    const p = tabs[name].subscribe({ types: [rtype] });
    await settle(p, flush);
  };
  return { s, sCue, sDoc, gids, tabs, cols, flush, subscribe };
}

describe('blob refs and frames', () => {
  it('finds references anywhere in a value', () => {
    const ref = { $blob: 'a'.repeat(64), mime: 'audio/wav', size: 3 };
    expect(isBlobRef(ref)).toBe(true);
    expect(isBlobRef({ $blob: 'nothex', mime: 'x', size: 1 })).toBe(false);
    const found = collectBlobRefs({ a: [{ b: ref }], c: 1 });
    expect([...found.keys()]).toEqual(['a'.repeat(64)]);
  });

  it('round-trips a frame', () => {
    const f = encodeFrame(
      { t: 'blob_chunk', rid: 'r' },
      new Uint8Array([1, 2, 3])
    );
    const d = decodeFrame(f)!;
    expect(d.header).toEqual({ t: 'blob_chunk', rid: 'r' });
    expect([...d.payload]).toEqual([1, 2, 3]);
    expect(decodeFrame(new Uint8Array([0, 0, 0, 99]))).toBeNull();
  });
});

describe('MemoryBlobStore', () => {
  it('expires entries and evicts the least recently used past its cap', () => {
    let now = 0;
    const st = new MemoryBlobStore(10, () => now);
    st.put('a', bytesOf(4), 'x', 1000);
    st.put('b', bytesOf(4), 'x', 1000);
    st.stat('a'); // a is now the most recent
    st.put('c', bytesOf(4), 'x', 1000);
    expect(st.stat('b')).toBeUndefined();
    expect(st.stat('a')).toBeDefined();
    now = 2000;
    expect(st.stat('a')).toBeUndefined();
    expect(st.size()).toBe(0);
  });
});

describe('blobs over the mesh', () => {
  it('a tab fetches a multi-chunk blob it was sent a reference to', async () => {
    const { s, sCue, tabs, flush, subscribe } = star();
    await subscribe('t1', 'cue');
    const bytes = bytesOf(BLOB_CHUNK_BYTES * 3 + 17);
    const ref = await s.blobs.put(bytes, 'audio/wav');
    expect(ref).toEqual({
      $blob: await sha256Hex(bytes),
      mime: 'audio/wav',
      size: bytes.length,
    });
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    const got = await settle(tabs.t1.blobs.fetch(ref), flush);
    expect(got.mime).toBe('audio/wav');
    expect(got.bytes).toEqual(bytes);
    // Cached on the tab now.
    expect(await tabs.t1.blobs.read(ref.$blob, 0, bytes.length)).toEqual(bytes);
  });

  it('an empty blob travels as one empty chunk', async () => {
    const { s, sCue, tabs, flush, subscribe } = star();
    await subscribe('t1', 'cue');
    const ref = await s.blobs.put(new Uint8Array(0), 'audio/wav');
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    const got = await settle(tabs.t1.blobs.fetch(ref), flush);
    expect(got.bytes.length).toBe(0);
  });

  it('a peer that was never sent the reference is refused', async () => {
    const { s, sCue, tabs, flush, subscribe } = star();
    await subscribe('t1', 'cue');
    const ref = await s.blobs.put(bytesOf(100), 'audio/wav');
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    // t2 never subscribed, so S never sent it the cue.
    await expect(settle(tabs.t2.blobs.fetch(ref), flush)).rejects.toMatchObject(
      {
        reason: 'denied',
      }
    );
  });

  it('access from an unretained message lapses', async () => {
    let now = 1_000_000;
    const { s, sCue, tabs, flush, subscribe } = star({ now: () => now });
    await subscribe('t1', 'cue');
    const ref = await s.blobs.put(bytesOf(100), 'audio/wav', {
      ttlMs: UNRETAINED_ACCESS_MS * 10,
    });
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    now += UNRETAINED_ACCESS_MS + 1;
    await expect(settle(tabs.t1.blobs.fetch(ref), flush)).rejects.toMatchObject(
      {
        reason: 'denied',
      }
    );
  });

  it('access from a retained document follows the read grant', async () => {
    const { s, sDoc, gids, tabs, flush, subscribe } = star();
    await subscribe('t1', 'doc');
    const ref = await s.blobs.put(bytesOf(100), 'audio/wav');
    sDoc.set('d1', '', { id: 'd1', audio: ref });
    await flush();
    s.grants.revoke(gids.doc);
    await flush();
    await expect(settle(tabs.t1.blobs.fetch(ref), flush)).rejects.toMatchObject(
      {
        reason: 'denied',
      }
    );
  });

  it('a source with bytes that fail the hash check is rejected', async () => {
    const bytes = bytesOf(100);
    const hash = await sha256Hex(bytes);
    const mem = new MemoryBlobStore();
    const liar: BlobStore = {
      stat: (h) => (h === hash ? { size: 100, mime: 'audio/wav' } : undefined),
      read: async (h, o, l) =>
        h === hash ? bytesOf(100, 7).subarray(o, o + l) : mem.read(h, o, l),
      put: () => {},
      writer: (size, mime) => mem.writer(size, mime),
    };
    const { sCue, tabs, flush, subscribe } = star({ store: liar });
    await subscribe('t1', 'cue');
    const ref: BlobRef = { $blob: hash, mime: 'audio/wav', size: 100 };
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    await expect(settle(tabs.t1.blobs.fetch(ref), flush)).rejects.toMatchObject(
      {
        reason: 'corrupt',
      }
    );
  });

  it('a tab of another server gets it through its own server (pull-through)', async () => {
    // A ── B ── B#t
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [] });
    const b = createMeshPeer({ models: MODELS, identity: { peerId: 'B' }, transports: [] });
    const ab = createLoopbackPair('A', 'B');
    a.addTransport(ab.a);
    b.addTransport(ab.b);
    const bt = createLoopbackPair('B', 'B#t');
    b.addTransport(bt.a);
    const t = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'B#t' },
      transports: [bt.b],
    });
    const aCue = colOf<Doc>(a, 'cue');
    colOf<Doc>(b, 'cue');
    const tCue = colOf<Doc>(t, 'cue');
    a.grants.grant({
      grantee: 'B',
      ...under('A', 'cue'),
      rights: { read: true },
    });
    b.grants.grant({
      grantee: 'B',
      ...under('B', 'cue'),
      rights: { read: true },
    });
    const flush = async () => {
      for (let i = 0; i < 3; i++) {
        await ab.flush();
        await bt.flush();
      }
    };
    await settle(b.subscribe({ types: ['cue'] }), flush);
    await settle(t.subscribe({ types: ['cue'] }), flush);

    const seen: Doc[] = [];
    tCue.observe('**', (c) => c.doc && seen.push(c.doc));
    const bytes = bytesOf(BLOB_CHUNK_BYTES + 5);
    const ref = await a.blobs.put(bytes, 'audio/wav');
    aCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    expect(seen.at(-1)?.audio).toEqual(ref);

    const got = await settle(t.blobs.fetch(ref), flush);
    expect(got.bytes).toEqual(bytes);
    // B cached it on the way.
    expect(b.blobs.stat(ref.$blob)?.size).toBe(bytes.length);
  });
});

describe('streaming blobs', () => {
  it('the incremental hasher matches crypto.subtle', async () => {
    const bytes = bytesOf(100_000);
    const h = createSha256();
    h.update(bytes.subarray(0, 12345));
    h.update(bytes.subarray(12345));
    expect(h.digestHex()).toBe(await sha256Hex(bytes));
  });

  it('BlobObjectStore streams a write into a Blob and reads ranges', async () => {
    const st = new BlobObjectStore();
    const bytes = bytesOf(9 * 1024 * 1024 + 3);
    const w = st.writer(bytes.length, 'application/zip');
    for (let o = 0; o < bytes.length; o += 1_000_000)
      await w.write(bytes.subarray(o, o + 1_000_000));
    await w.commit('h1', 1000);
    expect(st.stat('h1')).toEqual({
      size: bytes.length,
      mime: 'application/zip',
    });
    expect(await st.read('h1', 5_000_000, 10)).toEqual(
      bytes.subarray(5_000_000, 5_000_010)
    );
    expect(st.blobOf('h1')?.size).toBe(bytes.length);
  });

  it('a store without room refuses a writer', () => {
    const st = new MemoryBlobStore(100);
    expect(() => st.writer(101, 'x')).toThrow(/too_large/);
  });

  it('a tab uploads a large blob from a Blob and the server streams it in', async () => {
    const { s, tabs, flush } = star();
    await flush(); // links up (hello) and grants delivered before the request
    const sCmd = colOf<Doc>(s, 'cmd');
    s.grants.grant({
      grantee: 'S',
      ...under('S', 'cmd'),
      rights: { read: true, create: true, update: true },
    });
    const progress: number[] = [];
    let got: Uint8Array | undefined;
    sCmd.observe('**', (change) => {
      if (!change.request || !change.doc?.audio) return;
      const ref = change.doc.audio;
      void s.blobs
        .ensure(ref, { onProgress: (g) => progress.push(g) })
        .then(async (st) => {
          got = await s.blobs.read(ref.$blob, 0, st.size);
          sCmd.reply(change, { id: change.id, ok: true });
        });
    });
    const tCmd = colOf<Doc>(tabs.t1, 'cmd');
    // More than one window, not a multiple of the chunk size.
    const bytes = bytesOf(BLOB_CHUNK_BYTES * (BLOB_WINDOW_CHUNKS + 5) + 999, 3);
    const ref = await tabs.t1.blobs.putStream(
      blobSource(new Blob([bytes as Uint8Array<ArrayBuffer>])),
      'application/zip'
    );
    expect(ref.$blob).toBe(await sha256Hex(bytes));
    const out = await settle(
      tCmd.request(
        'c1',
        { id: 'c1', audio: ref },
        { to: 'S', timeoutMs: 10_000 }
      ),
      flush
    );
    expect(out.status).toBe('replied');
    expect(got).toEqual(bytes);
    expect(progress.at(-1)).toBe(bytes.length);
  }, 30_000);
});

describe('blob flow control', () => {
  /** A bare BlobService whose sends are recorded. */
  function bare(store = new MemoryBlobStore()) {
    const sent: unknown[] = [];
    const frames: Uint8Array[] = [];
    const host: BlobHost = {
      id: 'S',
      upstream: () => undefined,
      linked: () => true,
      send: (_p, m) => void sent.push(m),
      sendBinary: (_p, f) => (frames.push(f), true),
      canRead: () => true,
      retained: () => false,
      now: () => Date.now(),
      uuid: () => 'r',
    };
    const svc = new BlobService(host, store);
    return { svc, sent, frames };
  }
  const tick = () => new Promise((r) => setTimeout(r, 5));

  async function servable(n: number) {
    const b = bare();
    const bytes = bytesOf(n);
    const ref = await b.svc.put(bytes, 'x');
    // Grant 'T' access as an unretained reference would.
    b.svc.noteEgress('T', {
      t: 'op',
      ch: 'control',
      rtype: 'cue',
      id: 'c',
      data: { audio: ref },
    } as never);
    return { ...b, ref, bytes };
  }

  it('sends only the window, then more on blob_more', async () => {
    const { svc, frames, ref } = await servable(BLOB_CHUNK_BYTES * 100);
    svc.handleGet('T', {
      t: 'blob_get',
      rid: 'r1',
      hash: ref.$blob,
      window: 10,
    });
    await tick();
    expect(frames.length).toBe(10);
    svc.handleMore('T', { t: 'blob_more', rid: 'r1', upTo: 25 });
    await tick();
    expect(frames.length).toBe(25);
    svc.handleCancel('T', { t: 'blob_cancel', rid: 'r1' });
    svc.handleMore('T', { t: 'blob_more', rid: 'r1', upTo: 100 });
    await tick();
    expect(frames.length).toBe(25);
  });

  it('a receiver without a window (an older peer) gets every chunk', async () => {
    const { svc, frames, ref } = await servable(BLOB_CHUNK_BYTES * 5 + 1);
    svc.handleGet('T', { t: 'blob_get', rid: 'r1', hash: ref.$blob });
    await tick();
    expect(frames.length).toBe(6);
  });

  it('serving can start from an offset', async () => {
    const { svc, frames, ref } = await servable(BLOB_CHUNK_BYTES * 5);
    svc.handleGet('T', {
      t: 'blob_get',
      rid: 'r1',
      hash: ref.$blob,
      offset: BLOB_CHUNK_BYTES * 3,
      window: 64,
    });
    await tick();
    expect(frames.map((f) => decodeFrame(f)!.header.i)).toEqual([3, 4]);
  });
});

describe('cancelling a fetch', () => {
  /** A bare receiver whose only source is its server 'S', which never
   *  answers; its sends are recorded. */
  function receiver() {
    const sent: { t: string }[] = [];
    let n = 0;
    const host: BlobHost = {
      id: 'S#t',
      upstream: () => 'S',
      linked: () => true,
      send: (_p, m) => void sent.push(m as { t: string }),
      sendBinary: () => true,
      canRead: () => true,
      retained: () => false,
      now: () => Date.now(),
      uuid: () => `r${n++}`,
    };
    return { svc: new BlobService(host, new MemoryBlobStore()), sent };
  }
  const HASH = 'a'.repeat(64);

  it('rejects at once and tells the source to stop', async () => {
    const { svc, sent } = receiver();
    const ac = new AbortController();
    const p = svc.ensure(HASH, { signal: ac.signal });
    expect(sent.map((m) => m.t)).toEqual(['blob_get']);
    ac.abort();
    await expect(p).rejects.toMatchObject({ reason: 'cancelled' });
    expect(sent.map((m) => m.t)).toEqual(['blob_get', 'blob_cancel']);
  });

  it('keeps fetching while another caller still waits', async () => {
    const { svc, sent } = receiver();
    const ac = new AbortController();
    const first = svc.ensure(HASH, { signal: ac.signal });
    const second = svc.ensure(HASH, { signal: new AbortController().signal });
    ac.abort();
    await expect(first).rejects.toMatchObject({ reason: 'cancelled' });
    expect(sent.map((m) => m.t)).toEqual(['blob_get']);
    void second.catch(() => {});
  });

  it('an aborted signal rejects without fetching', async () => {
    const { svc, sent } = receiver();
    const ac = new AbortController();
    ac.abort();
    await expect(svc.ensure(HASH, { signal: ac.signal })).rejects.toMatchObject(
      { reason: 'cancelled' }
    );
    expect(sent).toEqual([]);
  });

  it('a blob fetched in full resolves every caller', async () => {
    const { s, sCue, tabs, flush, subscribe } = star();
    await subscribe('t1', 'cue');
    const bytes = bytesOf(BLOB_CHUNK_BYTES * 2 + 5);
    const ref = await s.blobs.put(bytes, 'x');
    sCue.set('p1', '', { id: 'p1', audio: ref }, { channel: 'control' });
    await flush();
    const st = await settle(
      tabs.t1.blobs.ensure(ref, { signal: new AbortController().signal }),
      flush
    );
    expect(st.size).toBe(bytes.length);
  });
});

describe('streamed pull-through', () => {
  /** Server 'S' between an owner 'O' (driven by hand) and requesters. */
  async function middle(size: number) {
    const sent: { to: string; m: { t: string; rid?: string } }[] = [];
    const frames: { to: string; i: number; rid: string }[] = [];
    let n = 0;
    const host: BlobHost = {
      id: 'S',
      upstream: () => undefined,
      linked: () => true,
      send: (to, m) => void sent.push({ to, m: m as { t: string } }),
      sendBinary: (to, f) => {
        const h = decodeFrame(f)!.header as { i: number; rid: string };
        frames.push({ to, i: h.i, rid: h.rid });
        return true;
      },
      canRead: () => true,
      retained: () => false,
      now: () => Date.now(),
      uuid: () => `u${n++}`,
    };
    const svc = new BlobService(host, new MemoryBlobStore());
    const bytes = bytesOf(size, 7);
    const ref: BlobRef = {
      $blob: await sha256Hex(bytes),
      mime: 'model/vrm',
      size,
    };
    const op = {
      t: 'op',
      ch: 'control',
      rtype: 'cue',
      id: 'c',
      data: { audio: ref },
    } as never;
    svc.noteIngress('O', op);
    for (const p of ['T1', 'T2']) svc.noteEgress(p, op);
    const chunks = Math.max(1, Math.ceil(size / BLOB_CHUNK_BYTES));
    /** The owner sends chunks [from, to). */
    const feed = (rid: string, from: number, to: number) => {
      for (let i = from; i < to; i++)
        svc.handleFrame(
          'O',
          encodeFrame(
            { t: 'blob_chunk', rid, i, n: chunks, size, mime: ref.mime },
            bytes.subarray(i * BLOB_CHUNK_BYTES, (i + 1) * BLOB_CHUNK_BYTES)
          )
        );
    };
    const upstreamGets = () =>
      sent.filter((s) => s.to === 'O' && s.m.t === 'blob_get');
    const get = (from: string, rid: string) =>
      svc.handleGet(from, {
        t: 'blob_get',
        rid,
        hash: ref.$blob,
        window: BLOB_WINDOW_CHUNKS,
      });
    const to = (p: string) => frames.filter((f) => f.to === p).map((f) => f.i);
    return { svc, sent, ref, chunks, feed, upstreamGets, get, to };
  }
  const tick = () => new Promise((r) => setTimeout(r, 5));
  const range = (a: number, b: number) =>
    Array.from({ length: b - a }, (_, i) => a + i);

  it('passes chunks on as they arrive, and requesters share one fetch', async () => {
    const m = await middle(BLOB_CHUNK_BYTES * 6 + 100);
    m.get('T1', 'd1');
    expect(m.upstreamGets()).toHaveLength(1);
    const up = m.upstreamGets()[0].m.rid!;
    m.feed(up, 0, 3);
    await tick();
    // T1 has what arrived so far, before the blob is whole here.
    expect(m.to('T1')).toEqual([0, 1, 2]);
    expect(m.svc.stat(m.ref.$blob)).toBeUndefined();
    // A second requester joins the same fetch and catches up.
    m.get('T2', 'd2');
    await tick();
    expect(m.upstreamGets()).toHaveLength(1);
    expect(m.to('T2')).toEqual([0, 1, 2]);
    m.feed(up, 3, m.chunks);
    await tick();
    expect(m.to('T1')).toEqual(range(0, m.chunks));
    expect(m.to('T2')).toEqual(range(0, m.chunks));
    expect(m.svc.stat(m.ref.$blob)?.size).toBe(m.ref.size);
  });

  it('a failed fetch ends the serves waiting on it', async () => {
    const m = await middle(BLOB_CHUNK_BYTES * 4);
    m.get('T1', 'd1');
    const up = m.upstreamGets()[0].m.rid!;
    m.feed(up, 0, 2);
    await tick();
    expect(m.to('T1')).toEqual([0, 1]);
    m.svc.handleErr('O', { t: 'blob_err', rid: up, reason: 'not_found' });
    await tick();
    expect(
      m.sent.filter((s) => s.to === 'T1').map((s) => [s.m.t, s.m.rid])
    ).toEqual([['blob_err', 'd1']]);
  });

  it('the peer our fetch waits on asks too: we move on to another source and serve it', async () => {
    const m = await middle(BLOB_CHUNK_BYTES * 2);
    const op = {
      t: 'op',
      ch: 'control',
      rtype: 'cue',
      id: 'c',
      data: { audio: m.ref },
    } as never;
    // Two sources, O the most recent: our fetch goes to O first.
    m.svc.noteIngress('P', op);
    m.svc.noteIngress('O', op);
    void m.svc.ensure(m.ref.$blob).catch(() => {});
    expect(m.upstreamGets()).toHaveLength(1);
    // O asks us for it: it doesn't have it.
    m.svc.noteEgress('O', op);
    m.svc.handleGet('O', {
      t: 'blob_get',
      rid: 'back',
      hash: m.ref.$blob,
      window: BLOB_WINDOW_CHUNKS,
    });
    await tick();
    const toP = m.sent.filter((s) => s.to === 'P' && s.m.t === 'blob_get');
    expect(toP).toHaveLength(1);
    expect(
      m.sent.filter((s) => s.to === 'O' && s.m.rid === 'back')
    ).toEqual([]);
    // P has it: O gets it through us.
    const bytes = bytesOf(m.ref.size, 7);
    for (let i = 0; i < m.chunks; i++)
      m.svc.handleFrame(
        'P',
        encodeFrame(
          {
            t: 'blob_chunk',
            rid: toP[0].m.rid!,
            i,
            n: m.chunks,
            size: m.ref.size,
            mime: m.ref.mime,
          },
          bytes.subarray(i * BLOB_CHUNK_BYTES, (i + 1) * BLOB_CHUNK_BYTES)
        )
      );
    await tick();
    expect(m.to('O')).toEqual([0, 1]);
  });

  it('the peer our fetch waits on asks, and nothing else has it: refused at once', async () => {
    const m = await middle(BLOB_CHUNK_BYTES * 2);
    void m.svc.ensure(m.ref.$blob).catch(() => {});
    m.svc.noteEgress('O', {
      t: 'op',
      ch: 'control',
      rtype: 'cue',
      id: 'c',
      data: { audio: m.ref },
    } as never);
    m.svc.handleGet('O', {
      t: 'blob_get',
      rid: 'back',
      hash: m.ref.$blob,
      window: BLOB_WINDOW_CHUNKS,
    });
    expect(
      m.sent.filter((s) => s.to === 'O' && s.m.rid === 'back').map((s) => s.m.t)
    ).toEqual(['blob_err']);
    // Our own fetch keeps waiting on O (no cancel sent).
    expect(m.sent.filter((s) => s.m.t === 'blob_cancel')).toEqual([]);
  });

  it('a requester that asks before anything arrived waits for the first chunk', async () => {
    const m = await middle(BLOB_CHUNK_BYTES * 2);
    m.get('T1', 'd1');
    await tick();
    expect(m.to('T1')).toEqual([]);
    m.feed(m.upstreamGets()[0].m.rid!, 0, 1);
    await tick();
    expect(m.to('T1')).toEqual([0]);
  });
});
