/**
 * On-demand loading and eviction (dev-notes/plans/on-demand-loading.md).
 *
 * A server with a residency config loads a campaign (a containment subtree)
 * from a fake store when a tab subscribes to it, and drops it from memory once
 * nothing needs it. Storage stays app-side: the loader hydrates through `put` /
 * `putTombstone`, the persistence taps write back.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Collection, ModelDecl } from '../src/collection.js';
import type { AppliedChange } from '../src/replica.js';
import type { ResidencyConfig } from '../src/residency.js';
import type { Grant, HLC } from '../src/sync.js';
import type { SubscriptionRequest } from '../src/wire.js';

interface Doc {
  id: string;
  campaignId: string;
  name?: string;
  [k: string]: unknown;
}

const RTYPES = ['campaign', 'char', 'item'] as const;
const MODELS: Record<string, ModelDecl<any>> = {
  campaign: {},
  char: { parent: (d: Doc) => ({ rtype: 'campaign', id: d.campaignId }) },
  item: { parent: (d: Doc) => ({ rtype: 'char', id: d.charId as string }) },
};
const ALL = { read: true, update: true, create: true, delete: true };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Subtree grant for the server's own tabs on one campaign. */
const campaignGrant = (campaignId: string): Grant => ({
  grantee: 'srv',
  entityRtype: '*',
  entityId: campaignId,
  includeDescendants: true,
  pathPrefix: '',
  rights: ALL,
});
const rtypeGrant = (rtype: string): Grant => ({
  grantee: 'srv',
  entityRtype: rtype,
  entityId: '*',
  includeDescendants: false,
  pathPrefix: '',
  rights: ALL,
});
const campaignSub = (campaignId: string): SubscriptionRequest => ({
  entityRtype: '*',
  entityId: campaignId,
  includeDescendants: true,
  pathPrefix: '',
});

/** The app's storage: rows + tombstones with their ancestor chains. */
class Store {
  rows = new Map<string, { rtype: string; doc: Doc; v: HLC }>();
  tombs = new Map<string, { rtype: string; v: HLC; ancestors: string[] }>();
  seed(rtype: string, doc: Doc): void {
    this.rows.set(doc.id, { rtype, doc, v: { t: 1, c: 0, n: 'seed' } });
  }
  tap = (rtype: string) => (c: AppliedChange<Doc>) => {
    if (c.op === 'remove') {
      this.rows.delete(c.id);
      this.tombs.set(c.id, { rtype, v: c.v!, ancestors: c.ancestors ?? [] });
    } else this.rows.set(c.id, { rtype, doc: c.doc!, v: c.v! });
  };
  hydrate(root: string, cols: Record<string, Collection<Doc>>): void {
    for (const r of this.rows.values())
      if (r.doc.campaignId === root) cols[r.rtype].put(r.doc, { v: r.v });
    for (const [id, t] of this.tombs)
      if (id === root || t.ancestors.includes(root))
        cols[t.rtype].putTombstone(id, t.v, t.ancestors);
  }
}

const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
});

interface SetupOpts {
  idleEvictMs?: number;
  loadDelayMs?: number;
  rootsFor?: ResidencyConfig['rootsFor'];
  grants?: Grant[];
}

function setup(opts: SetupOpts = {}) {
  const store = new Store();
  store.seed('campaign', { id: 'c1', campaignId: 'c1', name: 'Dragons' });
  store.seed('char', { id: 'h1', campaignId: 'c1', name: 'Hero' });
  store.seed('item', { id: 'i1', campaignId: 'c1', charId: 'h1', name: 'Sword' });
  store.seed('campaign', { id: 'c2', campaignId: 'c2', name: 'Spies' });
  store.seed('char', { id: 'h2', campaignId: 'c2', name: 'Agent' });

  const loads: { root: string; reason: string }[] = [];
  let failNext = false;
  const cols = {} as Record<string, Collection<Doc>>;
  const srv = createMeshPeer({
    identity: { peerId: 'srv' },
    models: MODELS,
    ackTimeoutMs: 300,
    residency: {
      load: async (root, ctx) => {
        loads.push({ root, reason: ctx.reason });
        if (opts.loadDelayMs) await sleep(opts.loadDelayMs);
        if (failNext) {
          failNext = false;
          throw new Error('db down');
        }
        store.hydrate(root, cols);
      },
      rootsFor: opts.rootsFor,
      idleEvictMs: opts.idleEvictMs,
    },
  });
  peers.push(srv);
  for (const rtype of RTYPES) {
    cols[rtype] = srv.collection<Doc>(rtype);
    cols[rtype].onCommitted(store.tap(rtype));
  }
  for (const g of opts.grants ?? [campaignGrant('c1'), campaignGrant('c2')])
    srv.grants.grant(g);

  const pairs: LoopbackPair[] = [];
  const addTab = (name: string) => {
    const lb = createLoopbackPair('srv', `srv#${name}`);
    pairs.push(lb);
    const tab = createMeshPeer({
      identity: { peerId: `srv#${name}` },
      models: MODELS,
      transports: [lb.b],
      ackTimeoutMs: 300,
    });
    peers.push(tab);
    srv.addTransport(lb.a);
    const tcols = Object.fromEntries(
      RTYPES.map((r) => [r, tab.collection<Doc>(r)])
    ) as Record<string, Collection<Doc>>;
    return { tab, cols: tcols, link: lb };
  };
  const flush = async () => {
    for (let i = 0; i < 4; i++) {
      for (const p of pairs) await p.flush();
      await sleep((opts.loadDelayMs ?? 0) + 1);
    }
  };
  const held = (id: string) =>
    RTYPES.some(
      (r) => cols[r].replica.has(id) || cols[r].replica.isTombstoned(id)
    );
  return {
    store,
    srv,
    cols,
    loads,
    addTab,
    flush,
    held,
    failNextLoad: () => (failNext = true),
  };
}

describe('residency — loading on subscribe', () => {
  it('a server holds nothing until a subscription asks for a campaign', async () => {
    const t = setup();
    const a = t.addTab('a');
    await t.flush();
    expect(t.held('c1')).toBe(false);
    expect(t.srv.residency.isResident('c1')).toBe(false);

    await a.tab.subscribe(campaignSub('c1'));
    expect(t.loads).toEqual([{ root: 'c1', reason: 'subscribe' }]);
    expect(t.srv.residency.isResident('c1')).toBe(true);
    expect(t.srv.residency.holders('c1')).toBe(1);
    // The snapshot carries the whole campaign; the other campaign stays out.
    expect(a.cols.char.get('h1')?.name).toBe('Hero');
    expect(a.cols.item.get('i1')?.name).toBe('Sword');
    expect(t.held('c2')).toBe(false);
  });

  it('loads a campaign once for concurrent subscribers', async () => {
    const t = setup({ loadDelayMs: 15 });
    const a = t.addTab('a');
    const b = t.addTab('b');
    await t.flush();
    await Promise.all([
      a.tab.subscribe(campaignSub('c1')),
      b.tab.subscribe(campaignSub('c1')),
    ]);
    expect(t.loads.map((l) => l.root)).toEqual(['c1']);
    expect(t.srv.residency.holders('c1')).toBe(2);
    expect(b.cols.campaign.get('c1')?.name).toBe('Dragons');
  });

  it('a slow load does not time the subscription out (sub_wait)', async () => {
    const t = setup({ loadDelayMs: 40 });
    const lb = createLoopbackPair('srv', 'srv#s');
    const tab = createMeshPeer({
      identity: { peerId: 'srv#s' },
      models: MODELS,
      transports: [lb.b],
      subscribeTimeoutMs: 10,
    });
    peers.push(tab);
    t.srv.addTransport(lb.a);
    for (const r of RTYPES) tab.collection<Doc>(r);
    await lb.flush();
    const sub = await tab.subscribe(campaignSub('c1'));
    expect(sub.sources()).toEqual(['srv']);
    expect(tab.collection<Doc>('char').get('h1')).toBeDefined();
  });

  it("keeps the sender's later messages behind the load, in order", async () => {
    const t = setup({ loadDelayMs: 20 });
    const a = t.addTab('a');
    await t.flush();
    // Subscribe and write without waiting: the write (parented in c1) must
    // not overtake the load — the subtree grant can only place it once c1 is
    // indexed.
    const subP = a.tab.subscribe(campaignSub('c1'));
    const h = a.cols.char.create({ id: 'h9', campaignId: 'c1', name: 'New' });
    expect((await h.ack).status).toBe('acked');
    await subP;
    expect(t.cols.char.get('h9')?.name).toBe('New');
    expect(t.store.rows.get('h9')?.doc.name).toBe('New');
  });

  it('maps a subscription to its root through rootsFor (async)', async () => {
    const t = setup({
      grants: [rtypeGrant('char')],
      rootsFor: async (sub) =>
        sub.entityId.startsWith('h') ? [`c${sub.entityId.slice(1)}`] : [sub.entityId],
    });
    const a = t.addTab('a');
    await t.flush();
    await a.tab.subscribe({
      entityRtype: 'char',
      entityId: 'h2',
      includeDescendants: false,
      pathPrefix: '',
    });
    expect(t.loads.map((l) => l.root)).toEqual(['c2']);
    expect(a.cols.char.get('h2')?.name).toBe('Agent');
    expect(a.cols.campaign.get('c2')).toBeUndefined(); // not in the sub's scope
  });

  it("'*' subscriptions load nothing and are served from what is resident", async () => {
    const t = setup({ grants: [rtypeGrant('char')] });
    const a = t.addTab('a');
    await t.flush();
    await a.tab.subscribe({
      entityRtype: 'char',
      entityId: '*',
      includeDescendants: false,
      pathPrefix: '',
    });
    expect(t.loads).toEqual([]);
    expect(a.cols.char.all()).toEqual([]);
    // Loading a campaign for someone else reaches it (hydration fans out).
    const release = await t.srv.residency.retain('c1');
    await t.flush();
    expect(a.cols.char.get('h1')?.name).toBe('Hero');
    release();
  });

  it('a failed load refuses the subscription and can be retried', async () => {
    const t = setup();
    const a = t.addTab('a');
    await t.flush();
    t.failNextLoad();
    void a.tab.subscribe(campaignSub('c1'));
    await t.flush();
    expect(t.srv.residency.isResident('c1')).toBe(false);
    expect(t.srv.residency.holders('c1')).toBe(0);
    expect(a.tab.status().subscriptions[0].sources).toEqual([]);
    await a.tab.subscribe(campaignSub('c1'));
    expect(t.srv.residency.isResident('c1')).toBe(true);
    expect(a.cols.char.get('h1')).toBeDefined();
  });
});

describe('residency — eviction', () => {
  it('evicts an idle campaign after the last subscriber leaves, and reloads it', async () => {
    const t = setup({ idleEvictMs: 20 });
    const a = t.addTab('a');
    await t.flush();
    const evicted: [string, string[]][] = [];
    t.srv.residency.onEvict((root, ids) => evicted.push([root, ids]));
    const sub = await a.tab.subscribe(campaignSub('c1'));
    a.cols.char.set('h1', 'name', 'Renamed');
    await t.flush();
    expect(t.store.rows.get('h1')?.doc.name).toBe('Renamed');

    sub.unsubscribe();
    await t.flush();
    expect(t.srv.residency.holders('c1')).toBe(0);
    await sleep(40);
    expect(t.srv.residency.isResident('c1')).toBe(false);
    expect(t.held('h1') || t.held('i1') || t.held('c1')).toBe(false);
    expect(evicted).toHaveLength(1);
    expect(evicted[0][0]).toBe('c1');
    expect(evicted[0][1].sort()).toEqual(['c1', 'h1', 'i1']);
    // The tab keeps its copy: eviction is not a deletion.
    expect(a.cols.char.get('h1')?.name).toBe('Renamed');

    await a.tab.subscribe(campaignSub('c1'));
    expect(t.loads.map((l) => l.root)).toEqual(['c1', 'c1']);
    expect(t.cols.char.get('h1')?.name).toBe('Renamed');
  });

  it('a new holder within the idle window cancels the eviction', async () => {
    const t = setup({ idleEvictMs: 30 });
    const a = t.addTab('a');
    await t.flush();
    const s1 = await a.tab.subscribe(campaignSub('c1'));
    s1.unsubscribe();
    await t.flush();
    await a.tab.subscribe(campaignSub('c1'));
    await sleep(50);
    expect(t.srv.residency.isResident('c1')).toBe(true);
    expect(t.loads).toHaveLength(1);
  });

  it('explicit evict is refused while held and works once released', async () => {
    const t = setup();
    const a = t.addTab('a');
    await t.flush();
    const sub = await a.tab.subscribe(campaignSub('c1'));
    expect(t.srv.residency.evict('c1')).toEqual({
      evicted: false,
      reason: 'held',
    });
    sub.unsubscribe();
    await t.flush();
    const res = t.srv.residency.evict('c1');
    expect(res.evicted).toBe(true);
    expect(t.held('h1')).toBe(false);
  });

  it('a disconnect releases what the peer held', async () => {
    const t = setup({ idleEvictMs: 10 });
    const a = t.addTab('a');
    await t.flush();
    await a.tab.subscribe(campaignSub('c1'));
    a.link.disconnect();
    expect(t.srv.residency.holders('c1')).toBe(0);
    await sleep(30);
    expect(t.srv.residency.isResident('c1')).toBe(false);
  });

  it('a disconnect during the load drops the queued sub; the root then idles out', async () => {
    const t = setup({ idleEvictMs: 10, loadDelayMs: 20 });
    const a = t.addTab('a');
    await t.flush();
    void a.tab.subscribe(campaignSub('c1'));
    await a.link.flush();
    a.link.disconnect();
    await sleep(25); // load finishes with nobody holding it
    expect(t.srv.residency.isResident('c1')).toBe(true);
    await sleep(30);
    expect(t.srv.residency.isResident('c1')).toBe(false);
  });

  it('retain() loads and holds for server-side code', async () => {
    const t = setup({ idleEvictMs: 10 });
    const release = await t.srv.residency.retain('c2');
    expect(t.loads).toEqual([{ root: 'c2', reason: 'retain' }]);
    expect(t.cols.char.get('h2')?.name).toBe('Agent');
    await sleep(25);
    expect(t.srv.residency.isResident('c2')).toBe(true);
    release();
    release(); // idempotent
    await sleep(25);
    expect(t.srv.residency.isResident('c2')).toBe(false);
  });

  it("drops the server's own undo actions on the evicted subtree", async () => {
    const t = setup();
    const release = await t.srv.residency.retain('c1');
    t.cols.char.set('h1', 'name', 'By REST');
    t.cols.campaign.create({ id: 'c3', campaignId: 'c3', name: 'Other' });
    expect(t.srv.undoStatus().canUndo).toBe(true);
    release();
    expect(t.srv.residency.evict('c1').evicted).toBe(true);
    // c3's action survives; the h1 edit is gone with its subtree.
    expect(t.srv.undo()).toBe(true);
    expect(t.cols.campaign.get('c3')).toBeUndefined();
    expect(t.srv.undoStatus().canUndo).toBe(false);
  });

  it('evicts tombstones placed in the subtree and restores them on reload', async () => {
    const t = setup();
    const a = t.addTab('a');
    await t.flush();
    const sub = await a.tab.subscribe(campaignSub('c1'));
    await a.cols.item.remove('i1').ack;
    await t.flush();
    expect(t.cols.item.replica.isTombstoned('i1')).toBe(true);
    expect(t.store.tombs.get('i1')?.ancestors).toEqual(['h1', 'c1']);
    sub.unsubscribe();
    await t.flush();
    expect(t.srv.residency.evict('c1').ids).toContain('i1');
    expect(t.cols.item.replica.isTombstoned('i1')).toBe(false);

    const b = t.addTab('b');
    await t.flush();
    await b.tab.subscribe(campaignSub('c1'));
    expect(t.cols.item.replica.isTombstoned('i1')).toBe(true);
    expect(b.cols.item.get('i1')).toBeUndefined();
  });

  it('postpones eviction while an ack for a document in it is pending', async () => {
    // S1 shares campaign c1 with srv; srv decides nothing in it, S1 does.
    const t = setup({ idleEvictMs: 10 });
    const lb = createLoopbackPair('S1', 'srv');
    const s1 = createMeshPeer({
      identity: { peerId: 'S1' },
      models: MODELS,
      transports: [lb.a],
    });
    peers.push(s1);
    const s1cols = Object.fromEntries(
      RTYPES.map((r) => [r, s1.collection<Doc>(r)])
    ) as Record<string, Collection<Doc>>;
    s1cols.campaign.create({ id: 'x1', campaignId: 'x1', name: 'Shared' });
    s1.grants.grant({ ...campaignGrant('x1'), grantee: 'srv' });
    t.srv.addTransport(lb.b);
    await lb.flush();
    const sub = await t.srv.subscribe(campaignSub('x1'));
    expect(t.loads).toContainEqual({ root: 'x1', reason: 'interest' });
    expect(t.cols.campaign.get('x1')?.name).toBe('Shared');
    sub.unsubscribe();
    await sleep(15); // idle eviction ran
    // Re-hold via retain so we hold the doc, write, then release while the
    // ack is in flight.
    const release = await t.srv.residency.retain('x1');
    await lb.flush();
    const h = t.cols.campaign.set('x1', 'name', 'Edited by srv');
    release();
    expect(t.srv.residency.evict('x1')).toEqual({
      evicted: false,
      reason: 'pending',
    });
    expect((await h.ack).status).toBe('acked');
    await sleep(25); // re-armed idle timer evicts now
    expect(t.srv.residency.isResident('x1')).toBe(false);
    expect(t.held('x1')).toBe(false);
  });
});

describe('residency — writes outside resident subtrees', () => {
  it("a patch to an evicted document is refused ('not-resident'), not parked and acked", async () => {
    const t = setup({ grants: [rtypeGrant('char'), campaignGrant('c1')] });
    const a = t.addTab('a');
    await t.flush();
    const sub = await a.tab.subscribe(campaignSub('c1'));
    sub.unsubscribe();
    await t.flush();
    t.srv.residency.evict('c1');
    const out = await a.cols.char.set('h1', 'name', 'Lost?').ack;
    expect(out).toMatchObject({ status: 'rejected', reason: 'not-resident' });
    expect(t.store.rows.get('h1')?.doc.name).toBe('Hero');
    // Server-side code gets the same answer without a retain.
    const local = await t.cols.char.set('h1', 'name', 'x').ack;
    expect(local).toMatchObject({ status: 'rejected', reason: 'not-resident' });
  });

  it('without residency config, nothing changes (patches park as before)', async () => {
    const p = createMeshPeer({ identity: { peerId: 'solo' } });
    peers.push(p);
    const c = p.collection<Doc>('char', { authority: 'self' });
    expect((await c.set('ghost', 'name', 'x').ack).status).toBe('unguarded');
    expect(p.residency.isResident('anything')).toBe(false);
  });
});
