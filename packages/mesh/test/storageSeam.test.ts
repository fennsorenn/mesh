/**
 * What the core offers a storage adapter (0.4 M9), apart from any adapter:
 * what taps are told, what a loader is asked, and that nothing is read from
 * storage in the middle of a set. (packages/mesh-storage tests the rest, on
 * databases.)
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { AppliedChange } from '../src/replica.js';
import type { MeshLoader, StoredSibling } from '../src/lazy.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import {
  createMeshPeer,
  type MeshPeer,
  type MeshPeerConfig,
} from '../src/peer.js';
import { shareIdFor } from '../src/index.js';
import { colOf, declare, type Decls } from './declare.js';
import { home, RUCD } from './grantShapes.js';

const TREE: Decls = {
  project: {},
  scene: { lazy: true, parents: ['project'] },
  note: { parents: ['scene', 'note'] },
  mount: {
    mountOf: (m: { to: string; root: string }) => ({
      home: m.to,
      root: { rtype: 'project', id: m.root },
    }),
  },
};
const EAGER: Decls = { ...TREE, scene: { parents: ['project'] } };
type Change = AppliedChange<Record<string, unknown>>;

const peers: MeshPeer[] = [];
afterEach(() => {
  for (const p of peers.splice(0)) p.close();
});
const peer = (id: string, cfg: Partial<MeshPeerConfig> = {}, decls = TREE) => {
  const p = createMeshPeer({
    identity: { peerId: id },
    models: declare(decls),
    transports: [],
    ...cfg,
  });
  peers.push(p);
  return p;
};
/** What the taps of `p` are told of `rtype`. */
const told = (p: MeshPeer, rtype: string) => {
  const out: Change[] = [];
  colOf(p, rtype).onCommitted((c) => void out.push(c as Change));
  return out;
};
const link = (a: MeshPeer, b: MeshPeer, delayMs = 0) => {
  const pair = createLoopbackPair(a.id, b.id, { delayMs });
  a.addTransport(pair.a);
  b.addTransport(pair.b);
  return pair;
};
const settle = async (...pairs: LoopbackPair[]) => {
  for (let i = 0; i < 20; i++) {
    for (const p of pairs) await p.flush();
    await new Promise((r) => setTimeout(r, 0));
  }
};
const at = (rtype: string, id: string) => ({ parent: { rtype, id } });

describe('taps', () => {
  it('get every stamp of the document, not only that of the change', () => {
    const p = peer('S', {}, EAGER);
    const seen = told(p, 'project');
    const col = colOf(p, 'project');
    col.create({ id: 'p1', name: 'a', n: 1 });
    col.update('p1', { name: 'b' });
    col.update('p1', { n: 2 });
    const { stamps } = seen[2];
    expect(stamps!.v).toEqual(seen[0].v);
    expect(stamps!.paths).toEqual({
      name: seen[1].v,
      n: seen[2].v,
    });
    expect(seen[2].doc).toEqual({ id: 'p1', name: 'b', n: 2 });
    expect(seen[2].place).toEqual(col.replica.placeOf('p1'));
    expect(seen[2].share).toBeUndefined();
  });

  it('are told which removal a document went with', () => {
    const p = peer('S', {}, EAGER);
    colOf(p, 'project').create({ id: 'p1' });
    colOf(p, 'scene').create({ id: 's1' }, at('project', 'p1'));
    colOf(p, 'note').create({ id: 'n1' }, at('scene', 's1'));
    const all = ['project', 'scene', 'note'].map((t) => told(p, t));
    colOf(p, 'project').remove('p1');
    const [root, ...below] = all.map((l) => l[0]);
    expect(root.op).toBe('remove');
    for (const c of below) expect(c.removal).toEqual({ id: 'p1', v: root.v });
  });

  it('hear of a document again once it is known whose it is', () => {
    const p = peer('S', {}, EAGER);
    const V = { t: 1, c: 0, n: 'S' };
    // Put before what it is in.
    colOf(p, 'scene').put({ id: 's1', name: 'a' } as never, {
      v: V,
      place: { parent: { rtype: 'project', id: 'p1' }, order: 'V' },
    });
    const seen = told(p, 'scene');
    colOf(p, 'project').put({ id: 'p1' } as never, {
      v: V,
      place: { parent: home('S'), order: 'V' },
    });
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({
      op: 'upsert',
      id: 's1',
      doc: { name: 'a' },
    });
    expect(seen[0].stamps!.v).toEqual(V);
    expect(seen[0].cached).toBeFalsy();
  });
});

describe('what another home shares', () => {
  const SHARE = shareIdFor('H', 'hp');
  const shared = async (cfg: Partial<MeshPeerConfig> = {}, delayMs = 0) => {
    const h = peer('H', cfg, EAGER);
    const s = peer('S', {}, EAGER);
    colOf(h, 'project').create({ id: 'hp', name: 'P' });
    h.grants.grant({
      id: 'g',
      grantee: 'S',
      root: { rtype: 'project', id: 'hp' },
      types: ['project', 'scene', 'note'],
      rights: RUCD,
    });
    const seen = told(s, 'scene');
    const net = link(s, h, delayMs);
    await settle(net);
    expect(s.mountsOf(SHARE)).toEqual([]);
    colOf(s, 'mount').create({ id: 'm', to: 'H', root: 'hp' });
    await settle(net);
    return { h, s, seen, net };
  };

  it('is told as a copy, with the share it is under', async () => {
    const { h, s, seen, net } = await shared();
    expect(s.mountsOf(SHARE)).toEqual([{ rtype: 'mount', id: 'm' }]);
    colOf(h, 'scene').create({ id: 's1', name: 'a' }, at('project', 'hp'));
    await settle(net);
    expect(seen.at(-1)).toMatchObject({ id: 's1', cached: true, share: SHARE });
    colOf(h, 'scene').remove('s1');
    await settle(net);
    expect(seen.at(-1)).toMatchObject({ op: 'remove', id: 's1', cached: true });
  });

  it('what we write there is told once its home has it', async () => {
    const { h, s, seen, net } = await shared();
    const w = colOf(s, 'scene').create(
      { id: 's1', name: 'a' },
      at('project', 'hp')
    );
    await settle(net);
    expect((await w.ack).status).toBe('acked');
    expect(seen.at(-1)).toMatchObject({
      op: 'upsert',
      id: 's1',
      doc: { name: 'a' },
      cached: true,
      share: SHARE,
    });
    expect(seen.at(-1)!.stamps!.v).toEqual(
      colOf(h, 'scene').replica.rootStamp('s1')
    );
    // Refused there: the last thing told is what stands.
    h.grants.grant({
      id: 'g',
      grantee: 'S',
      root: { rtype: 'project', id: 'hp' },
      types: ['project', 'scene', 'note'],
      rights: { read: true },
    });
    colOf(h, 'scene').update('s1', { n: 1 });
    const no = colOf(s, 'scene').update('s1', { name: 'b' });
    await settle(net);
    expect((await no.ack).status).toBe('rejected');
    // (Told in between, with what H changed.)
    expect(seen.some((c) => c.doc?.name === 'b' && c.doc.n === 1)).toBe(true);
    expect(seen.at(-1)!.doc).toEqual({ id: 's1', name: 'a', n: 1 });
  });

  it('nothing is left of what is refused there, though it was told', async () => {
    let refuse = false;
    const { s, seen, net } = await shared(
      {
        commitSet: (apply) => {
          apply();
          if (refuse) throw new Error('no');
        },
      },
      30
    );
    const all = ['project', 'scene', 'note', 'share'];
    s.grants.grant({
      id: 'tabs',
      grantee: 'S',
      root: home('S'),
      types: all,
      rights: RUCD,
    });
    const t = peer('S#t', {}, EAGER);
    const tab = link(s, t);
    await settle(net, tab);
    await t.subscribe({ types: all, root: { rtype: 'project', id: 'hp' } });
    refuse = true;
    const w = colOf(s, 'scene').create(
      { id: 's9', name: 'a' },
      at('project', 'hp')
    );
    // Its tab has it before its home does, and changes it.
    await tab.flush();
    expect(colOf(t, 'scene').get('s9')).toBeDefined();
    const w2 = colOf(t, 'scene').update('s9', { name: 'b' });
    await tab.flush();
    await settle(net, tab);
    expect((await w.ack).status).toBe('rejected');
    expect((await w2.ack).status).toBe('rejected');
    expect(colOf(s, 'scene').get('s9')).toBeUndefined();
    // (Told with what its tab changed.)
    expect(seen.some((c) => c.id === 's9' && c.doc?.name === 'b')).toBe(true);
    expect(seen.at(-1)).toMatchObject({ op: 'remove', id: 's9', cached: true });
  });
});

describe('a loader', () => {
  const V = { t: 1, c: 0, n: 'S' };
  /** S on a storage that answers at once, and takes part in open sets: p1 ⊃
   *  s1 ⊃ n1, scenes in it at `orders`. */
  const stored = (loader: Partial<MeshLoader> = {}) => {
    const rows = new Map<string, { rtype: string; name?: unknown }>([
      ['s1', { rtype: 'scene', name: 'old' }],
    ]);
    const calls: string[] = [];
    let inSet = false;
    const s: MeshPeer = peer('S', {
      loader: {
        load({ id }) {
          calls.push(`${id}${inSet ? ' in a set' : ''}`);
          const r = rows.get(id);
          if (!r) return null;
          colOf(s, r.rtype).put({ id, name: r.name } as never, {
            v: V,
            place: { parent: { rtype: 'project', id: 'p1' }, order: 'V' },
          });
        },
        ...loader,
      },
      commitSet: (apply) => {
        const was = new Map(rows);
        inSet = true;
        try {
          apply();
        } catch (e) {
          rows.clear();
          for (const [k, v] of was) rows.set(k, v);
          throw e;
        } finally {
          inSet = false;
        }
      },
    });
    colOf(s, 'project').put({ id: 'p1' } as never, {
      v: V,
      place: { parent: home('S'), order: 'V' },
    });
    colOf(s, 'scene').onCommitted((c) => {
      if (c.op === 'remove') rows.delete(c.id);
      else rows.set(c.id, { rtype: 'scene', name: c.doc!.name });
    });
    return { s, rows, calls };
  };

  it('is not asked while a set is open, which may yet be refused', async () => {
    const { s, calls, rows } = stored();
    const scenes = colOf(s, 'scene');
    s.batch(() => {
      scenes.create({ id: 's2' }, at('project', 'p1'));
      scenes.create({ id: 's3' }, at('project', 'nowhere'));
      expect(scenes.get('s2')).toBeUndefined();
      expect(scenes.get('s1')).toBeUndefined();
    });
    expect(calls.filter((c) => c.includes('in a set'))).toEqual([]);
    await vi.waitFor(() => expect(scenes.get('s1')).toBeDefined());
    await settle();
    expect(scenes.replica.has('s2')).toBe(false);
    expect([...rows.keys()]).toEqual(['s1']);
  });

  it('nothing is unloaded while a set is open', async () => {
    const { s } = stored();
    await s.lazy.ensure({ rtype: 'scene', id: 's1' });
    s.batch(() => {
      colOf(s, 'scene').update('s1', { name: 'x' });
      expect(s.lazy.unload({ rtype: 'scene', id: 's1' })).toEqual({
        unloaded: false,
        reason: 'held',
      });
    });
    expect(s.lazy.unload({ rtype: 'scene', id: 's1' }).unloaded).toBe(true);
  });

  it('writes about a document go behind one that waits', async () => {
    let answer!: () => void;
    const slow = new Promise<void>((r) => void (answer = r));
    const asked: string[] = [];
    const { s } = stored({
      siblings: async ({ id }): Promise<StoredSibling[]> => {
        asked.push(id);
        await slow;
        return id === 'p1' ? [{ id: 's1', order: 'V' }] : [];
      },
    });
    const done: string[] = [];
    const note = (id: string, w: { ack: Promise<{ status: string }> }) =>
      w.ack.then((o) => void done.push(`${id} ${o.status}`));
    const all = [
      note('make', colOf(s, 'scene').create({ id: 's2' }, at('project', 'p1'))),
      note('below', colOf(s, 'note').create({ id: 'n1' }, at('scene', 's2'))),
      note('change', colOf(s, 'scene').update('s2', { name: 'x' })),
    ];
    await settle();
    expect(done).toEqual([]);
    expect(asked).toEqual(['p1']);
    answer();
    await Promise.all(all);
    expect(done[0]).toBe('make acked');
    expect([...done].sort()).toEqual([
      'below acked',
      'change acked',
      'make acked',
    ]);
    expect(colOf(s, 'scene').get('s2')).toEqual({ id: 's2', name: 'x' });
    // Behind the one it was told of.
    expect(colOf(s, 'scene').replica.placeOf('s2')!.order > 'V').toBe(true);
  });

  it('what waits as the peer is closed is not decided any more', async () => {
    let answer!: () => void;
    const slow = new Promise<void>((r) => void (answer = r));
    const { s, rows } = stored({ siblings: () => slow.then(() => []) });
    const make = colOf(s, 'scene').create({ id: 's2' }, at('project', 'p1'));
    const change = colOf(s, 'scene').update('s2', { name: 'x' });
    await settle();
    s.close();
    answer();
    for (const w of [make, change])
      expect(await w.ack).toEqual({ status: 'rejected', reason: 'closed' });
    expect([...rows.keys()]).toEqual(['s1']);
  });

  it('makes nothing wait where no type is lazy', async () => {
    const load = vi.fn();
    const p = peer('S', { loader: { load } }, EAGER);
    expect(p.lazy.active).toBe(false);
    expect(p.lazy.affected('scene')).toBe(false);
    colOf(p, 'project').create({ id: 'p1' });
    expect(colOf(p, 'scene').get('nope')).toBeUndefined();
    await p.lazy.ensure({ rtype: 'scene', id: 'nope' });
    expect(load).not.toHaveBeenCalled();
    expect(p.types()).toEqual(
      expect.arrayContaining(['project', 'scene', 'note', 'mount'])
    );
  });

  it('brings back what a removal took, though this peer never knew it', async () => {
    const removed = vi.fn<NonNullable<MeshLoader['removed']>>();
    const { s } = stored({ removed });
    const scenes = colOf(s, 'scene');
    await s.lazy.ensure({ rtype: 'scene', id: 's1' });
    let v: unknown;
    scenes.onCommitted((c) => void (c.op === 'remove' && (v = c.v)));
    const place = scenes.replica.placeOf('s1')!;
    await scenes.remove('s1').ack;
    removed.mockImplementation((_ref, at) => {
      expect(at).toEqual(v);
      return [
        { rtype: 'scene', id: 's1', doc: { id: 's1', name: 'old' }, place },
        {
          rtype: 'note',
          id: 'n1',
          doc: { id: 'n1', text: 'kept' },
          place: { parent: { rtype: 'scene', id: 's1' }, order: 'V' },
        },
      ];
    });
    s.undo();
    await vi.waitFor(() => expect(colOf(s, 'note').get('n1')).toBeDefined());
    expect(scenes.get('s1')).toMatchObject({ name: 'old' });
    expect(s.tree.children('s1').map((c) => c.id)).toEqual(['n1']);
  });
});
