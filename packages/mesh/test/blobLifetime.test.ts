/**
 * How long blobs stay (0.4 decision 25): at a document's home as long as
 * something saved refers to them; anywhere else, and for anything else, their
 * lifetime.
 */
import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  onTestFinished,
  vi,
} from 'vitest';
import {
  BlobObjectStore,
  DEFAULT_BLOB_TTL_MS,
  MemoryBlobStore,
  type BlobRef,
  type BlobStore,
} from '../src/blobs.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import {
  createMeshPeer,
  type MeshPeer,
  type MeshPeerConfig,
} from '../src/peer.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  pic?: BlobRef | null;
  pics?: BlobRef[];
  x?: number;
}
const TYPES = ['part', 'doc', 'scene'];
const models = declare({
  scene: { lazy: true },
  doc: {
    parents: ['home', 'doc', 'scene'],
    channels: ['committed', 'runtime'],
  },
  part: { parents: ['doc'] },
} as never);
const docs = (p: MeshPeer, t = 'doc') => colOf<Doc>(p, t);
const LONG = DEFAULT_BLOB_TTL_MS * 3;
let now = 0;
beforeEach(() => void (now = Date.now()));
let warn: ReturnType<typeof vi.spyOn>;
beforeEach(
  () => void (warn = vi.spyOn(console, 'warn').mockImplementation(() => {}))
);
afterEach(() => void warn.mockRestore());

const links: LoopbackPair[] = [];
afterEach(() => void links.splice(0));
const settle = async () => {
  for (let i = 0; i < 40; i++) {
    for (const l of links) await l.flush();
    await new Promise((r) => setTimeout(r, 0));
  }
};
const peer = (id: string, cfg: Partial<MeshPeerConfig> = {}) => {
  const p = createMeshPeer({
    identity: { peerId: id },
    models,
    now: () => now,
    blobStore: new MemoryBlobStore(undefined, () => now),
    ackTimeoutMs: 500,
    ...cfg,
  });
  onTestFinished(() => p.close());
  return p;
};
const join = (x: MeshPeer, y: MeshPeer) => {
  const l = createLoopbackPair(x.id, y.id);
  links.push(l);
  x.addTransport(l.a);
  y.addTransport(l.b);
  return l;
};
const bytes = (n: number, size = 100) => new Uint8Array(size).fill(n);
const put = (p: MeshPeer, n: number, size?: number) =>
  p.blobs.put(bytes(n, size), 'image/png');
const has = (p: MeshPeer, ...refs: BlobRef[]) =>
  refs.map((r) => !!p.blobs.stat(r.$blob));

describe('at the home of what refers to it, a blob stays', () => {
  it('until the last reference goes, and its lifetime after that', async () => {
    const h = peer('H', { undo: { keepRemoved: 0 } });
    const [a, b, free] = await Promise.all([put(h, 1), put(h, 2), put(h, 3)]);
    docs(h).create({ id: 'd1', pic: a, pics: [a, b] });
    docs(h).create({ id: 'd2', pic: a });
    now += LONG;
    expect(has(h, a, b, free)).toEqual([true, true, false]);
    docs(h).set('d1', 'pics', []);
    docs(h).set('d1', 'x', 1);
    now += LONG;
    expect(has(h, a, b)).toEqual([true, false]);
    docs(h).set('d1', 'pic', null);
    now += LONG;
    expect(has(h, a)).toEqual([true]);
    docs(h).remove('d2');
    now += DEFAULT_BLOB_TTL_MS - 1;
    expect(has(h, a)).toEqual([true]);
    now += DEFAULT_BLOB_TTL_MS;
    expect(has(h, a)).toEqual([false]);
  });

  it('through a removal of what is above it, as long as that is kept for an undo', async () => {
    const h = peer('H', { undo: { keepRemoved: 2 } });
    const a = await put(h, 1);
    docs(h).create({ id: 'd' });
    docs(h, 'part').create(
      { id: 'p', pic: a },
      { parent: { rtype: 'doc', id: 'd' } }
    );
    for (const id of ['x', 'y', 'z']) docs(h).create({ id });
    docs(h).remove('d');
    now += LONG;
    h.undo();
    expect(docs(h, 'part').get('p')?.pic).toEqual(a);
    expect(has(h, a)).toEqual([true]);
    docs(h).remove('d');
    // (Back under its old id, without it.)
    docs(h).create({ id: 'd' });
    docs(h).remove('x');
    now += LONG;
    expect(has(h, a)).toEqual([true]);
    docs(h).remove('y');
    docs(h).remove('z');
    now += DEFAULT_BLOB_TTL_MS - 1;
    expect(has(h, a)).toEqual([true]);
    now += DEFAULT_BLOB_TTL_MS;
    expect(has(h, a)).toEqual([false]);
  });

  it('not for a removal that was refused', async () => {
    const h = peer('H', { commitSet: (fn) => fn() });
    const a = await put(h, 1);
    docs(h).create({ id: 'd', pic: a });
    const off = docs(h).onCommitted(() => {
      throw new Error('no');
    });
    docs(h).remove('d');
    off();
    expect(docs(h).get('d')?.pic).toEqual(a);
    docs(h).set('d', 'pic', null);
    now += LONG;
    expect(has(h, a)).toEqual([false]);
  });

  it('put before or after what refers to it', async () => {
    const h = peer('H');
    const ref = await put(peer('X'), 1);
    docs(h).create({ id: 'd', pic: ref });
    await settle();
    expect(warn).toHaveBeenCalledWith(
      expect.stringMatching(/doc 'd' refers to a blob that isn't here/)
    );
    await put(h, 1);
    now += LONG;
    expect(has(h, ref)).toEqual([true]);
  });

  it('not for a write that is refused, an unsaved value or document', async () => {
    const h = peer('H', { commitSet: (fn) => fn() });
    const [a, b, c, d] = await Promise.all([1, 2, 3, 4].map((n) => put(h, n)));
    docs(h).create({ id: 'd', x: 1 });
    docs(h).set('d', 'pic', a, { channel: 'runtime' });
    docs(h).create(
      { id: 'u', pic: b },
      { channel: 'runtime', parent: home('H') }
    );
    docs(h).create(
      { id: 's', pic: d },
      { channel: 'runtime', parent: home('H') }
    );
    const off = docs(h).onCommitted(() => {
      throw new Error('no');
    });
    docs(h).set('d', 'pic', c);
    off();
    docs(h).save('s');
    now += LONG;
    expect(has(h, a, b, c, d)).toEqual([false, false, false, true]);
  });

  it('whatever comes after it: what is kept takes no room from the rest', async () => {
    for (const store of [
      new MemoryBlobStore(250, () => now),
      new BlobObjectStore(250, () => now),
    ]) {
      const h = peer('H', { blobStore: store });
      const kept: BlobRef[] = [];
      for (const n of [1, 2, 3]) kept.push(await put(h, n));
      docs(h).create({ id: 'd', pics: kept.slice(1) });
      const more: BlobRef[] = [];
      for (const n of [4, 5, 6]) more.push(await put(h, n));
      expect(has(h, ...kept.slice(1))).toEqual([true, true]);
      expect(has(h, ...more)).toEqual([false, true, true]);
    }
  });
});

/** H, its tab, S, which H shares with, and S's tab. */
async function world(cfg: Partial<MeshPeerConfig> = {}) {
  const [h, t, s, u] = ['H', 'H#t', 'S', 'S#u'].map((id) => peer(id, cfg));
  h.grants.grant(atHome('H', 'H', TYPES, RUCD));
  h.grants.grant(atHome('H', 'S', TYPES, RUCD));
  const l = { ht: join(h, t), hs: join(h, s), su: join(s, u) };
  for (const p of [t, s, u]) void p.subscribe({ types: TYPES });
  await settle();
  return { h, t, s, u, l };
}

describe('the home fetches what it is to keep', () => {
  it.each(['t', 'u'] as const)('from who wrote it: %s', async (who) => {
    const w = await world();
    const ref = await put(w[who], 1, 100_000);
    const wrote = docs(w[who]).create(
      { id: 'd', pic: ref },
      { parent: home('H') }
    );
    await settle();
    expect((await wrote.ack).status).toBe('acked');
    expect(has(w.h, ref)).toEqual([true]);
    now += LONG;
    expect(has(w.h, ref)).toEqual([true]);
    expect(has(w[who], ref)).toEqual([false]);
    // Anywhere else it is a copy, there for its lifetime, to be had again.
    for (let i = 0; i < 2; i++) {
      const got = w.s.blobs.fetch(ref);
      await settle();
      expect((await got).bytes.length).toBe(100_000);
      expect(has(w.s, ref)).toEqual([true]);
      now += LONG;
      expect(has(w.s, ref)).toEqual([false]);
    }
    expect(warn).not.toHaveBeenCalled();
  });

  it('for others, only who may read what refers to it can have it', async () => {
    const w = await world();
    w.h.grants.grant(atHome('H', 'X', TYPES, { create: true, update: true }));
    const x = peer('X');
    join(w.h, x);
    const secret = await put(w.h, 1);
    docs(w.h).create({ id: 'd', pic: secret });
    await settle();
    const fetched = async (p: MeshPeer) => {
      const got = p.blobs.fetch(secret).then(
        () => true,
        (e) => e.reason
      );
      await settle();
      return got;
    };
    // X knows the hash, and may write it somewhere, but read nothing.
    docs(x).create({ id: 'mine', pic: secret }, { parent: home('H') });
    await settle();
    expect(docs(w.h).get('mine')).toBeDefined();
    x['core'].blobService['sources'].set(secret.$blob, ['H']);
    expect(await fetched(x)).toBe('denied');
    expect(await fetched(w.s)).toBe(true);
  });

  it('when who has it is back, if the link dropped', async () => {
    const w = await world();
    const ref = await put(w.t, 1, 3_000_000);
    docs(w.t).create({ id: 'd', pic: ref }, { parent: home('H') });
    while (!docs(w.h).get('d')) await new Promise((r) => setTimeout(r, 0));
    w.l.ht.disconnect();
    await settle();
    expect(has(w.h, ref)).toEqual([false]);
    w.l.ht.connect();
    await settle();
    await settle();
    expect(has(w.h, ref)).toEqual([true]);
  });

  it('when somebody else sends the reference, though what referred to it first is gone', async () => {
    const w = await world({ undo: { keepRemoved: 0 } });
    const ref = await put(peer('nobody'), 1);
    for (const id of ['d1', 'd2']) docs(w.h).create({ id, pic: ref });
    await settle();
    docs(w.h).remove('d1');
    await settle();
    expect(has(w.h, ref)).toEqual([false]);
    await put(w.t, 1);
    docs(w.t).set('d2', 'pics', [ref]);
    await settle();
    expect(has(w.h, ref)).toEqual([true]);
  });

  it('not what only a message or an unsaved value refers to', async () => {
    const w = await world();
    docs(w.h).create({ id: 'd' });
    await settle();
    const ref = await put(w.t, 1);
    docs(w.t).set('d', 'pic', ref, { channel: 'runtime' });
    await settle();
    expect(docs(w.h).get('d')?.pic).toEqual(ref);
    expect(has(w.h, ref)).toEqual([false]);
  });
});

describe('what the store is told', () => {
  const recording = () => {
    const said: string[] = [];
    const store = new MemoryBlobStore(undefined, () => now);
    const refer = store.refer.bind(store);
    store.refer = (d, hs) => {
      said.push(
        `${d.rtype} ${d.id}: ${hs.map((h) => h.slice(0, 4)).join(' ')}`
      );
      refer(d, hs);
    };
    return { store, said };
  };

  it('each document’s references, when they change; and again when it is loaded, not when it is unloaded', async () => {
    const { store, said } = recording();
    let db: Doc | undefined;
    const undo = { keepRemoved: 1 };
    const h: MeshPeer = peer('H', {
      blobStore: store,
      undo,
      loader: {
        load: async (req) => {
          if (req.id !== 's' && req.id !== 'd') return null;
          docs(h, 'scene').put({ id: 's' }, {
            v: { t: 1, c: 0, n: 'H' },
            place: { parent: home('H'), order: 'V' },
          } as never);
          if (db)
            docs(h).put(db, {
              v: { t: 1, c: 0, n: 'H' },
              place: { parent: { rtype: 'scene', id: 's' }, order: 'V' },
            } as never);
        },
      },
    });
    const [a, b] = [await put(h, 1), await put(h, 2)];
    const [ha, hb] = [a, b].map((r) => r.$blob.slice(0, 4));
    docs(h, 'scene').create({ id: 's' });
    await settle();
    await docs(h).create(
      { id: 'd', pic: a },
      { parent: { rtype: 'scene', id: 's' } }
    ).ack;
    await docs(h).set('d', 'x', 1).ack;
    await docs(h).set('d', 'pics', [b]).ack;
    expect(said.splice(0)).toEqual([
      `doc d: ${ha}`,
      `doc d: ${[ha, hb].sort().join(' ')}`,
    ]);
    db = docs(h).get('d');
    expect(h.lazy.unload({ rtype: 'scene', id: 's' }).unloaded).toBe(true);
    now += LONG;
    expect(said).toEqual([]);
    expect(has(h, a, b)).toEqual([true, true]);
    await h.lazy.ensure({ rtype: 'scene', id: 's' });
    expect(said.splice(0)).toEqual([`doc d: ${[ha, hb].sort().join(' ')}`]);
    await docs(h, 'scene').remove('s').ack;
    expect(said).toEqual([]);
    await docs(h).create({ id: 'x' }).ack;
    await docs(h).remove('x').ack;
    expect(said).toEqual(['doc d: ']);
    now += LONG;
    expect(has(h, a, b)).toEqual([false, false]);
  });

  it('whatever order they are loaded in', async () => {
    const { store, said } = recording();
    const h = peer('H', { blobStore: store });
    const a = await put(h, 1);
    const v = { t: 1, c: 0, n: 'H' };
    const at = (rtype: string, id: string) =>
      ({ v, place: { parent: { rtype, id }, order: 'V' } }) as never;
    docs(h, 'part').put({ id: 'p', pic: a }, at('doc', 'd'));
    docs(h).put({ id: 'd' }, at('doc', 'top'));
    expect(said).toEqual([]);
    docs(h).put({ id: 'top' }, at('home', 'H'));
    expect(said).toEqual([`part p: ${a.$blob.slice(0, 4)}`]);
    now += LONG;
    expect(has(h, a)).toEqual([true]);
  });

  it('nothing at a peer that isn’t the home', async () => {
    const { store, said } = recording();
    const h = peer('H');
    const s = peer('S', { blobStore: store });
    h.grants.grant(atHome('H', 'S', TYPES, RUCD));
    join(h, s);
    void s.subscribe({ types: TYPES });
    const ref = await put(h, 1);
    docs(h).create({ id: 'd', pic: ref });
    await settle();
    docs(s).set('d', 'x', 1);
    docs(h).remove('d');
    await settle();
    expect(said).toEqual([]);
  });

  it('a store that can’t be told works as before', async () => {
    const inner = new MemoryBlobStore(undefined, () => now);
    const store: BlobStore = {
      stat: (h) => inner.stat(h),
      read: (...a) => inner.read(...a),
      put: (...a) => inner.put(...a),
      writer: (...a) => inner.writer(...a),
    };
    const h = peer('H', { blobStore: store });
    const ref = await put(h, 1);
    docs(h).create({ id: 'd', pic: ref });
    expect(has(h, ref)).toEqual([true]);
    now += LONG;
    expect(has(h, ref)).toEqual([false]);
    expect(warn).not.toHaveBeenCalled();
  });
});
