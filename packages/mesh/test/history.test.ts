/**
 * Per-document revision history (dev-notes/plans/versioning.md): recorded on
 * the persisting peer after its taps, committed channel only; restore is an
 * ordinary committed write — synced, persisted, undoable.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { memoryHistoryStore, revKey, type HistoryStore } from '../src/history.js';

interface Sheet {
  id: string;
  name: string;
  hp?: number;
  stats?: { str?: number; dex?: number };
  [k: string]: unknown;
}

const ALL = { read: true, update: true, create: true, delete: true };
const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
});

function solo(opts: { store?: HistoryStore; taps?: boolean } = {}) {
  const store = opts.store ?? memoryHistoryStore();
  const p = createMeshPeer({ identity: { peerId: 'S' } });
  peers.push(p);
  const sheets = p.collection<Sheet>('sheet', {
    authority: 'self',
    history: { store },
  });
  return { p, sheets, store };
}

async function serverAndTab() {
  const lb = createLoopbackPair('srv', 'srv#t');
  const store = memoryHistoryStore();
  const srv = createMeshPeer({ identity: { peerId: 'srv' }, transports: [lb.a] });
  const tab = createMeshPeer({ identity: { peerId: 'srv#t' }, transports: [lb.b] });
  peers.push(srv, tab);
  const srvSheets = srv.collection<Sheet>('sheet', { history: { store } });
  const tabSheets = tab.collection<Sheet>('sheet');
  srv.grants.grant({
    grantee: 'srv',
    entityRtype: 'sheet',
    entityId: '*',
    includeDescendants: false,
    pathPrefix: '',
    rights: ALL,
  });
  await lb.flush();
  await tab.subscribe({
    entityRtype: 'sheet',
    entityId: '*',
    includeDescendants: false,
    pathPrefix: '',
  });
  return { srv, tab, srvSheets, tabSheets, store, flush: () => lb.flush() };
}

describe('history — recording', () => {
  it('records every committed change with the committed doc after it', async () => {
    const { sheets } = solo();
    sheets.create({ id: 'a', name: 'Aria', hp: 10 });
    sheets.set('a', 'hp', 7);
    sheets.update('a', { stats: { str: 3 } });
    sheets.remove('a');
    const revs = await sheets.history!.list('a');
    expect(revs.map((r) => r.op)).toEqual(['remove', 'patch', 'patch', 'upsert']);
    expect(revs[3].doc).toEqual({ id: 'a', name: 'Aria', hp: 10 });
    expect(revs[2]).toMatchObject({ path: 'hp', doc: { hp: 7 } });
    expect(revs[1].path).toBeUndefined(); // merge-patch
    expect(revs[1].doc).toEqual({ id: 'a', name: 'Aria', hp: 7, stats: { str: 3 } });
    expect(revs[0].doc).toBeUndefined();
    expect(revs.every((r) => r.origin === 'S' && r.rev === revKey(r.v))).toBe(true);
  });

  it('records nothing for previews or hydration, and the doc never includes overlays', async () => {
    const { sheets, store } = solo();
    sheets.put({ id: 'a', name: 'Loaded' }, { v: { t: 1, c: 0, n: 'db' } });
    sheets.set('a', 'name', 'drag…', { channel: 'preview' });
    expect(store.list('sheet', 'a')).toEqual([]);
    sheets.set('a', 'hp', 5);
    const [rev] = await sheets.history!.list('a');
    expect(rev.doc).toEqual({ id: 'a', name: 'Loaded', hp: 5 });
  });

  it('a write rejected by a persistence tap leaves no revision', async () => {
    const { sheets } = solo();
    sheets.onCommitted((c) => {
      if (c.doc?.name === 'bad') throw new Error('db constraint');
    });
    sheets.create({ id: 'a', name: 'ok' });
    const out = await sheets.set('a', 'name', 'bad').ack;
    expect(out.status).toBe('rejected');
    expect((await sheets.history!.list('a')).map((r) => r.doc?.name)).toEqual(['ok']);
  });

  it('records remote writes on the server with the tab as origin', async () => {
    const t = await serverAndTab();
    await t.tabSheets.create({ id: 'a', name: 'Aria' }).ack;
    await t.tabSheets.set('a', 'hp', 4).ack;
    const revs = await t.srvSheets.history!.list('a');
    expect(revs.map((r) => [r.op, r.origin])).toEqual([
      ['patch', 'srv#t'],
      ['upsert', 'srv#t'],
    ]);
    expect(t.tabSheets.history).toBeUndefined(); // peer-local feature
  });

  it('list pages newest-first; record() filters', async () => {
    const store = memoryHistoryStore();
    const p = createMeshPeer({ identity: { peerId: 'S' } });
    peers.push(p);
    const sheets = p.collection<Sheet>('sheet', {
      authority: 'self',
      history: { store, record: (c) => c.path !== 'hp' },
    });
    sheets.create({ id: 'a', name: 'v0' });
    for (let i = 1; i <= 4; i++) sheets.set('a', 'name', `v${i}`);
    sheets.set('a', 'hp', 1); // filtered out
    const page1 = await sheets.history!.list('a', { limit: 2 });
    expect(page1.map((r) => r.doc?.name)).toEqual(['v4', 'v3']);
    const page2 = await sheets.history!.list('a', { limit: 2, before: page1[1].rev });
    expect(page2.map((r) => r.doc?.name)).toEqual(['v2', 'v1']);
    expect(await sheets.history!.list('a')).toHaveLength(5);
  });

  it('retention keeps the newest maxRevisions', async () => {
    const store = memoryHistoryStore();
    const p = createMeshPeer({ identity: { peerId: 'S' } });
    peers.push(p);
    const sheets = p.collection<Sheet>('sheet', {
      authority: 'self',
      history: { store, retention: { maxRevisions: 3 } },
    });
    sheets.create({ id: 'a', name: 'v0' });
    for (let i = 1; i <= 5; i++) sheets.set('a', 'name', `v${i}`);
    const revs = await sheets.history!.list('a');
    expect(revs.map((r) => r.doc?.name)).toEqual(['v5', 'v4', 'v3']);
  });

  it('retention by age drops old revisions but always keeps the newest', async () => {
    const store = memoryHistoryStore();
    const now = Date.now();
    const old = { rtype: 'sheet', id: 'a', op: 'upsert' as const, origin: 'S' };
    store.append({ ...old, rev: '1', v: { t: 1, c: 0, n: 'S' }, at: now - 10_000 });
    store.append({ ...old, rev: '2', v: { t: 2, c: 0, n: 'S' }, at: now - 9_000 });
    store.prune!('sheet', 'a', { maxAgeMs: 1_000 });
    expect((store.list('sheet', 'a') as unknown[]).length).toBe(1);
  });

  it('history store failures never reject the write', async () => {
    const broken: HistoryStore = {
      append: () => {
        throw new Error('disk full');
      },
      list: () => [],
      get: () => undefined,
    };
    const asyncBroken: HistoryStore = {
      append: () => Promise.reject(new Error('timeout')),
      list: () => [],
      get: () => undefined,
    };
    for (const store of [broken, asyncBroken]) {
      const { sheets } = solo({ store });
      expect((await sheets.create({ id: 'a', name: 'x' }).ack).status).toBe('acked');
      expect(sheets.get('a')?.name).toBe('x');
    }
  });

  it('is refused on a collection without a committed channel', () => {
    const p = createMeshPeer({ identity: { peerId: 'S' } });
    peers.push(p);
    expect(() =>
      p.collection('status', {
        channels: ['runtime'],
        history: { store: memoryHistoryStore() },
      })
    ).toThrow(/committed/);
  });
});

describe('history — restore', () => {
  it('restores an earlier version as a normal, undoable write', async () => {
    const { p, sheets } = solo();
    sheets.create({ id: 'a', name: 'Aria', hp: 10 });
    sheets.update('a', { hp: 2, stats: { dex: 9 } });
    const [, first] = await sheets.history!.list('a');
    const h = await sheets.history!.restore('a', first.rev);
    expect((await h.ack).status).toBe('acked');
    expect(sheets.get('a')).toEqual({ id: 'a', name: 'Aria', hp: 10 });
    // The restore is itself a revision…
    expect((await sheets.history!.list('a'))[0].doc).toEqual(first.doc);
    // …and an undo step.
    expect(p.undo()).toBe(true);
    expect(sheets.get('a')).toEqual({ id: 'a', name: 'Aria', hp: 2, stats: { dex: 9 } });
  });

  it('restoring a removed document brings it back; a remove revision removes', async () => {
    const { sheets } = solo();
    sheets.create({ id: 'a', name: 'Aria' });
    sheets.remove('a');
    const [removal, created] = await sheets.history!.list('a');
    await (await sheets.history!.restore('a', created.rev)).ack;
    expect(sheets.get('a')?.name).toBe('Aria');
    await (await sheets.history!.restore('a', removal.rev)).ack;
    expect(sheets.get('a')).toBeUndefined();
  });

  it('a server-side restore reaches subscribers', async () => {
    const t = await serverAndTab();
    await t.tabSheets.create({ id: 'a', name: 'Aria' }).ack;
    await t.tabSheets.set('a', 'name', 'Oops').ack;
    const [, original] = await t.srvSheets.history!.list('a');
    await (await t.srvSheets.history!.restore('a', original.rev)).ack;
    await t.flush();
    expect(t.tabSheets.get('a')?.name).toBe('Aria');
  });

  it('a client restores by writing the revision doc: on its own undo stack', async () => {
    const t = await serverAndTab();
    await t.tabSheets.create({ id: 'a', name: 'Aria' }).ack;
    await t.tabSheets.set('a', 'name', 'Oops').ack;
    // (The revision would reach the client through the app's request/reply.)
    const [, original] = await t.srvSheets.history!.list('a');
    await t.tabSheets.set('a', '', original.doc).ack;
    await t.flush();
    expect(t.srvSheets.get('a')?.name).toBe('Aria');
    expect(t.tab.undo()).toBe(true);
    await t.flush();
    expect(t.srvSheets.get('a')?.name).toBe('Oops');
  });

  it('rejects an unknown revision', async () => {
    const { sheets } = solo();
    sheets.create({ id: 'a', name: 'x' });
    await expect(sheets.history!.restore('a', 'nope')).rejects.toThrow(/no revision/);
  });
});
