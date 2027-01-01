/**
 * The adapters (0.4 decisions 31, 32, 39, 69, 73, 86 and what an undo needs):
 * each on a synchronous and an asynchronous driver, over SQLite in memory.
 * Server S is stopped and started again on its database; S#t is its tab, H
 * another server.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { shareIdFor, type MeshPeer } from '@fennsorenn/mesh';
import { MemoryBlobStore } from '@fennsorenn/mesh/integration';
import {
  at,
  col,
  Cue,
  Disk,
  MODELS,
  Net,
  plain,
  RUCD,
  Scene,
  start,
  state,
  Node as SceneNode,
  type Kind,
  type Server,
  type Way,
} from './rig.js';
import { typedStorage } from '../src/typed.js';

const home = (id: string) => ({ rtype: 'home', id });
const ways: [Kind, Way][] = [
  ['json', 'sync'],
  ['json', 'async'],
  ['typed', 'sync'],
  ['typed', 'async'],
];

let error: ReturnType<typeof vi.spyOn>;
beforeEach(
  () => void (error = vi.spyOn(console, 'error').mockImplementation(() => {}))
);
afterEach(() => void error.mockRestore());

/** p1 ⊃ s1 ⊃ n1 ⊃ n2, k1 (clip); p1 ⊃ s2 ⊃ n3 */
async function tree(s: Server): Promise<void> {
  const { peer: p } = s;
  const all = [
    col(p, 'project').create({ id: 'p1', name: 'P' }),
    col(p, 'scene').create(
      { id: 's1', name: 'One', width: 2.5, hidden: true, look: { a: [1] } },
      at('project', 'p1')
    ),
    col(p, 'node').create(
      { id: 'n1', name: 'a', at: { x: 1, y: 2 } },
      at('scene', 's1')
    ),
    col(p, 'light').create({ id: 'n2', name: 'b', power: 3 }, at('node', 'n1')),
    col(p, 'clip').create(
      { id: 'k1', name: 'k', keys: { u: 1, w: 2 } },
      at('scene', 's1')
    ),
    col(p, 'scene').create({ id: 's2', name: 'Two' }, at('project', 'p1')),
    col(p, 'node').create({ id: 'n3', name: 'c' }, at('scene', 's2')),
  ];
  for (const w of all) expect((await w.ack).status).toBe('acked');
  await s.stored();
}
const again = async (s: Server, disk: Disk, cfg = {}) => {
  await s.stop();
  return start(disk, cfg);
};
const load = (p: MeshPeer, rtype: string, id: string, scope?: 'subtree') =>
  p.lazy.ensure({ rtype, id }, scope);
const has = (p: MeshPeer, rtype: string, id: string) =>
  p.collection(rtype).replica.has(id);
const doc = (p: MeshPeer, rtype: string, id: string) =>
  p.collection(rtype).replica.raw(id);
const acked = async (w: {
  ack: Promise<{ status: string; reason?: string }>;
}) => {
  const r = await w.ack;
  expect([r.status, r.reason]).toEqual(['acked', undefined]);
};
const docsOf = (disk: Disk) =>
  disk.rows('SELECT * FROM mesh_docs ORDER BY id') as Record<string, any>[];
const row = (disk: Disk, id: string) => docsOf(disk).find((r) => r.id === id);

describe.each(ways)('%s, %s', (kind, way) => {
  let disk: Disk;
  let net: Net;
  let s: Server;
  beforeEach(async () => {
    disk = new Disk(kind, way);
    net = new Net();
    s = await start(disk);
  });
  /** S#t, granted everything here. */
  const tab = async () => {
    s.peer.grants.grant({
      id: 'tabs',
      grantee: 'S',
      root: home('S'),
      types: ['project', 'scene', 'node', 'light', 'clip', 'mount'],
      rights: RUCD,
    });
    const t = plain('S#t');
    net.link(s.peer, t);
    await net.settle();
    return t;
  };

  describe('a restart', () => {
    it('keeps documents, where they sit, and every stamp', async () => {
      await tree(s);
      await acked(col(s.peer, 'scene').update('s1', { name: 'Uno' }));
      await acked(col(s.peer, 'node').update('n1', { at: { x: 5, y: 2 } }));
      await acked(col(s.peer, 'scene').move('s2', { at: 'start' }));
      const want = [
        ['project', 'p1'],
        ['scene', 's1'],
        ['node', 'n1'],
        ['light', 'n2'],
        ['clip', 'k1'],
        ['scene', 's2'],
        ['node', 'n3'],
      ].map(([t, id]) => [t, id, state(s.peer, t, id)] as const);
      expect(want[1][2].paths).toBeDefined();
      s = await again(s, disk);
      await load(s.peer, 'project', 'p1', 'subtree');
      for (const [t, id, was] of want)
        expect(state(s.peer, t, id)).toEqual(was);
      expect(s.peer.tree.children('p1').map((c) => c.id)).toEqual(['s2', 's1']);
    });

    it('keeps null apart from nothing, and what a field was not declared to hold', async () => {
      await tree(s);
      const odd = {
        id: 's3',
        name: null,
        hidden: 'maybe',
        width: 0,
        look: null,
        extra: { deep: [null, 'x\u0000y'] },
      };
      await acked(
        col(s.peer, 'scene').create(odd as never, at('project', 'p1'))
      );
      await acked(
        col(s.peer, 'scene').create({ id: 's4' }, at('project', 'p1'))
      );
      s = await again(s, disk);
      await load(s.peer, 'project', 'p1', 'subtree');
      expect(doc(s.peer, 'scene', 's3')).toEqual(odd);
      expect(doc(s.peer, 'scene', 's4')).toEqual({ id: 's4' });
      // Set to a real value after, nothing of the old stays.
      await acked(col(s.peer, 'scene').update('s3', { name: 'now' }));
      s = await again(s, disk);
      await load(s.peer, 'scene', 's3');
      expect(doc(s.peer, 'scene', 's3')).toEqual({ ...odd, name: 'now' });
    });

    it('keeps a removal: what is older stays out', async () => {
      await tree(s);
      const v = col(s.peer, 'node').replica.newestStamp('n1')!;
      const tomb = await col(s.peer, 'node').remove('n1').ack;
      expect(tomb.status).toBe('acked');
      s = await again(s, disk);
      await load(s.peer, 'node', 'n1');
      const nodes = col(s.peer, 'node');
      expect(nodes.replica.has('n1')).toBe(false);
      expect(nodes.replica.isTombstoned('n1')).toBe(true);
      nodes.put(
        { id: 'n1', name: 'old' },
        { v, place: { parent: { rtype: 'scene', id: 's1' }, order: 'a' } }
      );
      expect(nodes.replica.has('n1')).toBe(false);
      expect(JSON.parse(row(disk, 'n2')!.ancestors)).toEqual([
        'n1',
        's1',
        'p1',
        'S',
      ]);
    });

    it('keeps grants, in force', async () => {
      await tree(s);
      await tab();
      s = await again(s, disk);
      expect(s.peer.collection('grant').get('tabs')).toMatchObject({
        grantee: 'S',
      });
      const t = plain('S#u');
      net = new Net();
      net.link(s.peer, t);
      await net.settle();
      await t.subscribe({ types: ['project'] });
      expect(has(t, 'project', 'p1')).toBe(true);
    });

    it('forgets a document whose save was undone', async () => {
      await tree(s);
      const nodes = col(s.peer, 'node');
      nodes.create(
        { id: 'n9', name: 'u' },
        {
          ...at('scene', 's1'),
          channel: 'tick',
        }
      );
      await acked(nodes.save('n9'));
      await s.stored();
      expect(row(disk, 'n9')).toBeDefined();
      s.peer.undo();
      await vi.waitFor(() => expect(nodes.isSaved('n9')).toBe(false));
      await s.stored();
      expect(has(s.peer, 'node', 'n9')).toBe(true);
      expect(row(disk, 'n9')).toBeUndefined();
      if (kind === 'typed')
        expect(disk.rows(`SELECT id FROM nodes WHERE id = 'n9'`)).toEqual([]);
    });

    it('does not store what is not saved, nor a tab’s own documents', async () => {
      await tree(s);
      const before = docsOf(disk).length;
      const t = await tab();
      const grants = docsOf(disk).length;
      expect(grants).toBeGreaterThan(before);
      s.peer.collection('node').create({ id: 'gone' }, {
        ...at('scene', 's1'),
        channel: 'tick',
      } as never);
      t.grants.grant({
        grantee: 'S',
        root: home('S#t'),
        types: ['project'],
        rights: { read: true },
      });
      t.collection('project').create(
        { id: 'mine', name: 'M' },
        at('home', 'S#t')
      );
      void s.peer.subscribe({ types: ['project'], root: home('S#t') });
      await net.settle();
      await s.stored();
      expect(row(disk, 'gone')).toBeUndefined();
      expect(has(s.peer, 'project', 'mine')).toBe(true);
      expect(row(disk, 'mine')).toBeUndefined();
    });
  });

  describe('a set', () => {
    it('is stored whole or not at all', async () => {
      await tree(s);
      const n = docsOf(disk).length;
      const boom = s.peer.collection('node').onCommitted((c) => {
        if (c.id === 'bad') throw new Error('no');
      });
      const acks: Promise<{ status: string }>[] = [];
      s.peer.batch(() => {
        acks.push(
          col(s.peer, 'node').create({ id: 'x1' }, at('scene', 's1')).ack
        );
        acks.push(col(s.peer, 'node').remove('n1').ack);
        acks.push(
          col(s.peer, 'node').create({ id: 'bad' }, at('scene', 's1')).ack
        );
      });
      for (const a of acks) expect((await a).status).toBe('rejected');
      boom();
      await s.stored();
      expect(docsOf(disk)).toHaveLength(n);
      expect(row(disk, 'n1')!.removed_at).toBeNull();
      if (kind === 'typed')
        expect(disk.rows('SELECT id FROM nodes')).toHaveLength(3);
      await acked(col(s.peer, 'node').update('n1', { name: 'still' }));
      s = await again(s, disk);
      await load(s.peer, 'node', 'n1');
      expect(doc(s.peer, 'node', 'n1')).toMatchObject({ name: 'still' });
    });

    it('that is refused is not read back', async () => {
      await tree(s);
      s = await again(s, disk);
      const { peer: p } = s;
      await load(p, 'project', 'p1');
      let refused!: { ack: Promise<{ status: string }> };
      p.batch(() => {
        refused = col(p, 'scene').create({ id: 's9' }, at('project', 'p1'));
        col(p, 'scene').create({ id: 's10' }, at('project', 'nowhere'));
        // Asks the storage for what is not in memory.
        expect(col(p, 'scene').get('s9')).toBeUndefined();
        expect(col(p, 'node').get('n3')).toBeUndefined();
      });
      expect((await refused.ack).status).toBe('rejected');
      await vi.waitFor(() => expect(has(p, 'node', 'n3')).toBe(true));
      await s.stored();
      expect(has(p, 'scene', 's9')).toBe(false);
      expect(row(disk, 's9')).toBeUndefined();
    });

    it('that the database refuses', async () => {
      await tree(s);
      disk.failing = 'disk full';
      const r = await col(s.peer, 'node').update('n1', { name: 'lost' }).ack;
      await s.stored();
      disk.failing = undefined;
      if (way === 'sync') {
        // Refused: nobody has it.
        expect(r).toMatchObject({ status: 'rejected', reason: 'disk full' });
        expect(doc(s.peer, 'node', 'n1')).toMatchObject({ name: 'a' });
      } else {
        // It was acked by then: said aloud, and later sets go on.
        expect(r.status).toBe('acked');
        expect((s.storage as { failedSets: number }).failedSets).toBe(1);
        expect(error).toHaveBeenCalled();
      }
      await acked(col(s.peer, 'node').update('n3', { name: 'kept' }));
      s = await again(s, disk);
      await load(s.peer, 'project', 'p1', 'subtree');
      expect(doc(s.peer, 'node', 'n1')).toMatchObject({ name: 'a' });
      expect(doc(s.peer, 'node', 'n3')).toMatchObject({ name: 'kept' });
    });
  });

  describe('loading', () => {
    beforeEach(async () => {
      await tree(s);
      s = await again(s, disk);
    });

    it('opens with what is always in memory only', () => {
      expect(has(s.peer, 'project', 'p1')).toBe(true);
      expect(has(s.peer, 'scene', 's1')).toBe(false);
      expect(has(s.peer, 'node', 'n1')).toBe(false);
    });

    it('a unit, with the way to it', async () => {
      await s.peer.collection('light').load('n2');
      for (const [t, id] of [
        ['scene', 's1'],
        ['node', 'n1'],
        ['light', 'n2'],
        ['clip', 'k1'],
      ])
        expect(has(s.peer, t, id)).toBe(true);
      expect(has(s.peer, 'scene', 's2')).toBe(false);
      expect(await s.peer.collection('node').load('nowhere')).toBeUndefined();
    });

    it('the documents of a type without what is in them', async () => {
      const t = await tab();
      await t.subscribe({
        types: ['scene'],
        root: { rtype: 'project', id: 'p1' },
      });
      await net.settle();
      expect(
        col(t, 'scene')
          .all()
          .map((d) => d.id)
          .sort()
      ).toEqual(['s1', 's2']);
      expect(has(s.peer, 'scene', 's1')).toBe(true);
      expect(has(s.peer, 'node', 'n1')).toBe(false);
      expect(s.peer.lazy.isComplete('p1')).toBe(false);
      // What is in them comes when it is asked for, and changes arrive.
      await t.subscribe({
        types: ['node'],
        root: { rtype: 'scene', id: 's1' },
      });
      await net.settle();
      expect(has(t, 'node', 'n1')).toBe(true);
      expect(has(s.peer, 'node', 'n3')).toBe(false);
      await acked(
        col(s.peer, 'scene').create({ id: 's9' }, at('project', 'p1'))
      );
      await net.settle();
      expect(has(t, 'scene', 's9')).toBe(true);
    });

    it('puts a new document beside siblings that are not in memory', async () => {
      const order = async () => {
        await load(s.peer, 'project', 'p1', 'subtree');
        return s.peer.tree.children('p1').map((c) => c.id);
      };
      await acked(
        col(s.peer, 'scene').create({ id: 'end' }, at('project', 'p1'))
      );
      await acked(
        col(s.peer, 'scene').create(
          { id: 'first' },
          { ...at('project', 'p1'), at: 'start' }
        )
      );
      expect(has(s.peer, 'scene', 's1')).toBe(false);
      expect(await order()).toEqual(['first', 's1', 's2', 'end']);
    });

    it('takes a writer at its word who names one of those', async () => {
      const t = await tab();
      await t.subscribe({
        types: ['scene'],
        root: { rtype: 'project', id: 'p1' },
      });
      await net.settle();
      // Nothing holds them at S but the subscription.
      s = await again(s, disk);
      const w = col(t, 'scene');
      net.cut('S', 'S#t');
      const waiting = w.create({ id: 'mid' }, { after: 's1' });
      net.link(s.peer, t);
      await net.settle();
      await waiting.ack;
      expect(
        row(disk, 'mid') === undefined ||
          row(disk, 'mid')!.ord > row(disk, 's1')!.ord
      ).toBe(true);
      const w2 = w.create({ id: 'mid2' }, { after: 's1' });
      await net.settle();
      await acked(w2);
      await s.stored();
      const ord = (id: string) => row(disk, id)!.ord as string;
      expect(ord('s1') < ord('mid2') && ord('mid2') < ord('s2')).toBe(true);
    });
  });

  describe('removing', () => {
    it('takes what is not in memory along, and an undo brings it back', async () => {
      await tree(s);
      s = await again(s, disk);
      await s.peer.collection('project').load('p1');
      await acked(col(s.peer, 'project').remove('p1'));
      await s.stored();
      for (const id of ['p1', 's1', 'n1', 'n2', 'k1', 's2', 'n3'])
        expect(row(disk, id)!.removed_at).not.toBeNull();
      if (kind === 'typed')
        for (const t of ['projects', 'scenes', 'nodes', 'clips', 'clip_keys'])
          expect(disk.rows(`SELECT * FROM ${t}`)).toEqual([]);
      expect(JSON.parse(row(disk, 'n2')!.ancestors)).toEqual([
        'n1',
        's1',
        'p1',
        'S',
      ]);
      // It is known to be gone.
      const late = await col(s.peer, 'node').create(
        { id: 'late' },
        at('scene', 's1')
      ).ack;
      expect(late).toMatchObject({ status: 'rejected' });

      expect(s.peer.undo()).toBe(true);
      await vi.waitFor(() => expect(has(s.peer, 'light', 'n2')).toBe(true));
      await s.stored();
      s = await again(s, disk);
      await load(s.peer, 'project', 'p1', 'subtree');
      expect(doc(s.peer, 'scene', 's1')).toEqual({
        id: 's1',
        name: 'One',
        width: 2.5,
        hidden: true,
        look: { a: [1] },
      });
      expect(doc(s.peer, 'light', 'n2')).toEqual({
        id: 'n2',
        name: 'b',
        power: 3,
      });
      expect(doc(s.peer, 'clip', 'k1')).toEqual({
        id: 'k1',
        name: 'k',
        keys: { u: 1, w: 2 },
      });
      expect(s.peer.tree.children('p1').map((c) => c.id)).toEqual(['s1', 's2']);
    });

    it('is undone by a tab after its home was restarted', async () => {
      await tree(s);
      const t = await tab();
      await t.subscribe({
        types: ['scene', 'node', 'light'],
        root: { rtype: 'project', id: 'p1' },
      });
      await net.settle();
      const w = col(t, 'scene').remove('s1');
      await net.settle();
      await acked(w);
      net.cut('S', 'S#t');
      s = await again(s, disk);
      net.link(s.peer, t);
      await net.settle();
      expect(t.undo()).toBe(true);
      await net.settle();
      expect(has(s.peer, 'scene', 's1')).toBe(true);
      // With what the tab never saw.
      expect(doc(s.peer, 'clip', 'k1')).toMatchObject({ keys: { u: 1, w: 2 } });
      expect(doc(t, 'light', 'n2')).toMatchObject({ power: 3 });
      await s.stored();
      expect(row(disk, 'k1')!.removed_at).toBeNull();
    });

    it('takes stored mail along, and counts as newer than all it takes', async () => {
      await tree(s);
      const box = s.peer.mailboxes.create(Cue, {
        ...at('scene', 's1'),
        channel: 'committed',
      });
      await box.ack;
      await acked(s.peer.mailboxes.open(Cue, box.id).send({ n: 1 }));
      s = await again(s, disk);
      expect(disk.rows('SELECT * FROM mesh_mail')).toHaveLength(1);
      // Written by someone whose clock is ahead.
      const late = JSON.parse(row(disk, 'n3')!.meta);
      late.v.t += 1e9;
      disk.raw
        .prepare('UPDATE mesh_docs SET meta = ? WHERE id = ?')
        .run(JSON.stringify(late), 'n3');
      await acked(col(s.peer, 'project').remove('p1'));
      await s.stored();
      expect(has(s.peer, 'scene', 's1')).toBe(false);
      expect(disk.rows('SELECT * FROM mesh_mail')).toEqual([]);
      expect(JSON.parse(row(disk, 'n3')!.meta).v).toEqual(late.v);
    });

    it('leaves what was moved out just before', async () => {
      await tree(s);
      s.peer.batch(() => {
        col(s.peer, 'node').move('n1', at('scene', 's2'));
        col(s.peer, 'scene').remove('s1');
      });
      await s.stored();
      expect(row(disk, 'n1')!.removed_at).toBeNull();
      expect(row(disk, 'n2')!.removed_at).toBeNull();
      expect(row(disk, 'k1')!.removed_at).not.toBeNull();
    });

    it('is forgotten in time: the data first, then that it was', async () => {
      await s.stop();
      let now = Date.now();
      const storage = { now: () => now };
      s = await start(disk, { storage });
      await tree(s);
      await acked(col(s.peer, 'scene').remove('s1'));
      await s.stored();
      expect(row(disk, 'k1')!.data).not.toBeNull();
      now += 25 * 3_600_000;
      s = await again(s, disk, { storage });
      expect(row(disk, 'k1')).toMatchObject({ data: null });
      now += 31 * 24 * 3_600_000;
      s = await again(s, disk, { storage });
      expect(row(disk, 'k1')).toBeUndefined();
      expect(row(disk, 's2')).toBeDefined();
    });
  });

  describe('what another home shares', () => {
    const SHARE = shareIdFor('H', 'hp');
    let h: MeshPeer;
    beforeEach(async () => {
      h = plain('H');
      h.collection('project').create(
        { id: 'hp', name: 'theirs' },
        at('home', 'H')
      );
      h.collection('scene').create(
        { id: 'hs', name: 'S' },
        at('project', 'hp')
      );
      h.grants.grant({
        id: 'g',
        grantee: 'S',
        root: { rtype: 'project', id: 'hp' },
        types: ['project', 'scene', 'node'],
        rights: RUCD,
      });
      net.link(s.peer, h);
      await acked(
        s.peer
          .collection('mount')
          .create({ id: 'm', home: 'H', root: 'hp' }, at('home', 'S'))
      );
      await net.settle();
      await s.stored();
    });
    const restart = async () => {
      net.cut('S', 'H');
      s = await again(s, disk);
    };

    it('is kept as a copy, apart from what is ours', async () => {
      h.collection('scene').update('hs', { name: 'S2' });
      await net.settle();
      expect(row(disk, 'hs')).toMatchObject({ share: SHARE });
      expect(row(disk, SHARE)).toMatchObject({ share: null, rtype: 'share' });
      if (kind === 'typed')
        expect(disk.rows('SELECT * FROM scenes')).toEqual([]);
      const was = state(s.peer, 'scene', 'hs');
      expect(was.paths).toBeDefined();
      const since = s.peer['core'].sharing.mountedAt('mount', 'm');
      expect(since).toBeDefined();
      await restart();
      // Its home is away.
      expect(state(s.peer, 'scene', 'hs')).toEqual(was);
      expect(s.peer.decider.isSelf('scene', 'hs')).toBe(false);
      expect(s.peer['core'].sharing.mountedAt('mount', 'm')).toBe(since);
      // Back, it says what changed meanwhile.
      h.collection('scene').update('hs', { name: 'S3' });
      h.collection('scene').create({ id: 'hs2' }, at('project', 'hp'));
      net.link(s.peer, h);
      await net.settle();
      await s.stored();
      expect(doc(s.peer, 'scene', 'hs')).toMatchObject({ name: 'S3' });
      expect(row(disk, 'hs2')).toMatchObject({ share: SHARE });
    });

    it('is known at once after a restart, wherever it is mounted', async () => {
      await tree(s);
      await acked(
        s.peer.collection('mount').move('m', at('scene', 's1') as never)
      );
      await s.stored();
      await restart();
      expect(s.peer.mountsOf(SHARE)).toEqual([{ rtype: 'mount', id: 'm' }]);
      expect(has(s.peer, 'scene', 'hs')).toBe(true);
      // Its unit isn't all here for that.
      expect(has(s.peer, 'node', 'n1')).toBe(false);
      await load(s.peer, 'node', 'n1');
      expect(has(s.peer, 'node', 'n1')).toBe(true);
    });

    it('removed there, leaves no trace here', async () => {
      h.collection('scene').remove('hs');
      await net.settle();
      await s.stored();
      expect(has(s.peer, 'scene', 'hs')).toBe(false);
      expect(row(disk, 'hs')).toBeUndefined();
      expect(row(disk, 'hp')).toBeDefined();
      // While we are away, too.
      await restart();
      h.collection('project').update('hp', { name: 'x' });
      h.collection('scene').create({ id: 'hs3' }, at('project', 'hp'));
      net.link(s.peer, h);
      await net.settle();
      await s.stored();
      expect(row(disk, 'hs3')).toBeDefined();
      net.cut('S', 'H');
      s = await again(s, disk);
      h.collection('scene').remove('hs3');
      net.link(s.peer, h);
      await net.settle();
      await s.stored();
      expect(row(disk, 'hs3')).toBeUndefined();
    });

    it('goes when nothing mounts it any more', async () => {
      await acked(s.peer.collection('mount').remove('m'));
      await net.settle();
      await s.stored();
      expect(row(disk, 'hs')).toBeUndefined();
      // Even if the process ended in between.
      disk.raw.exec(
        `INSERT INTO mesh_docs (id, rtype, ord, share, meta, data) VALUES ('stray', 'scene', '', '${SHARE}', '{"v":{"t":1,"c":0,"n":"H"}}', '{"id":"stray"}')`
      );
      await restart();
      expect(has(s.peer, 'scene', 'stray')).toBe(false);
      expect(row(disk, 'stray')).toBeUndefined();
    });

    it('a write to it that is taken back is not left on disk', async () => {
      const validate = vi.spyOn(SceneRules, 'check').mockImplementation((d) => {
        if (d.name === 'bad') throw new Error('bad');
      });
      const w = s.peer.collection('scene').update('hs', { name: 'bad' });
      await net.settle();
      await s.stored();
      validate.mockRestore();
      const r = await w.ack;
      expect(r.status).toBe('rejected');
      expect(JSON.parse(row(disk, 'hs')!.data)).toEqual({
        id: 'hs',
        name: 'S',
      });
      // Nor one nobody answers.
      net.cut('S', 'H');
      net.link(s.peer, plain('X'));
      const made = s.peer
        .collection('scene')
        .create({ id: 'never' }, at('project', 'hp'));
      expect((await made.ack).status).not.toBe('acked');
      await s.stored();
      expect(row(disk, 'never')).toBeUndefined();
    });

    it('what we write into it is kept once its home has it, and stays in memory', async () => {
      const mine = s.peer.collection('scene');
      const made = mine.create({ id: 'hs2', name: 'x' }, at('project', 'hp'));
      await s.stored();
      expect(row(disk, 'hs2')).toBeUndefined();
      await net.settle();
      await acked(made);
      const w = mine.update('hs2', { name: 'mine' });
      await net.settle();
      await acked(w);
      const gone = mine.remove('hs');
      await net.settle();
      await acked(gone);
      await s.stored();
      expect(row(disk, 'hs')).toBeUndefined();
      const was = state(s.peer, 'scene', 'hs2');
      expect(was.doc).toMatchObject({ name: 'mine' });
      // Nothing would bring it back while it is mounted.
      expect(s.peer.lazy.unload({ rtype: 'scene', id: 'hs2' })).toMatchObject({
        unloaded: false,
        reason: 'held',
      });
      await restart();
      expect(state(s.peer, 'scene', 'hs2')).toEqual(was);
    });

    it('never replaces a document of ours with the same id', async () => {
      await tree(s);
      s = await (net.cut('S', 'H'), again(s, disk));
      h.collection('node').create(
        { id: 'n3', name: 'theirs' },
        at('scene', 'hs')
      );
      net.link(s.peer, h);
      await net.settle();
      await s.stored();
      expect(row(disk, 'n3')).toMatchObject({ share: null, parent_id: 's2' });
    });
  });

  describe('mailboxes and blobs', () => {
    it('keep a queue over a restart, until its mailbox goes', async () => {
      await tree(s);
      const box = s.peer.mailboxes.create(Cue, {
        ...at('project', 'p1'),
        channel: 'committed',
      });
      await box.ack;
      const send = (n: number) =>
        s.peer.mailboxes.open(Cue, box.id).send({ n });
      await acked(send(1));
      await acked(send(2));
      s = await again(s, disk);
      const got: number[] = [];
      s.peer.mailboxes
        .open(Cue, box.id)
        .subscribe((m) => void got.push(m.data.n), {
          name: 'a',
          keepMs: Infinity,
        });
      await vi.waitFor(() => expect(got).toEqual([1, 2]));
      await acked(send(3));
      await vi.waitFor(() => expect(got).toEqual([1, 2, 3]));
      await s.stored();
      expect(disk.rows('SELECT * FROM mesh_mail_positions')).toHaveLength(1);
      await acked(s.peer.collection('project').remove('p1'));
      await s.stored();
      expect(disk.rows('SELECT * FROM mesh_mail')).toEqual([]);
      expect(disk.rows('SELECT * FROM mesh_mail_positions')).toEqual([]);
    });

    it('tell the blob store who refers to what, loaded or not', async () => {
      await s.stop();
      let now = Date.now();
      const refer = () => {
        const store = new MemoryBlobStore();
        const said = new Map<string, readonly string[]>();
        store.refer = (d, hashes) => void said.set(d.id, hashes);
        return { cfg: { blobStore: store, storage: { now: () => now } }, said };
      };
      const hash = 'a'.repeat(64);
      const first = refer();
      s = await start(disk, first.cfg);
      await tree(s);
      const pic = { $blob: hash, size: 3, mime: 'image/png' };
      await acked(
        col(s.peer, 'scene').update('s1', { look: { pic } } as never)
      );
      expect(first.said.get('s1')).toEqual([hash]);

      const second = refer();
      s = await again(s, disk, second.cfg);
      expect(has(s.peer, 'scene', 's1')).toBe(false);
      expect(second.said.get('s1')).toEqual([hash]);
      // Removed without being loaded: kept for an undo.
      await acked(s.peer.collection('project').remove('p1'));
      await s.stored();
      expect(second.said.get('s1')).toEqual([hash]);
      const third = refer();
      s = await again(s, disk, third.cfg);
      expect(third.said.get('s1')).toEqual([hash]);
      // And that ends though nobody loads it again.
      now += 25 * 3_600_000;
      const fourth = refer();
      s = await again(s, disk, fourth.cfg);
      expect(fourth.said.get('s1') ?? []).toEqual([]);
      expect(disk.rows('SELECT * FROM mesh_blob_refs')).toEqual([]);
    });

    it('a blob is not let go by a removal that is refused, nor by one just made', async () => {
      await s.stop();
      const store = new MemoryBlobStore();
      const said = new Map<string, readonly string[]>();
      store.refer = (d, hashes) => void said.set(d.id, hashes);
      // The peer itself keeps nothing for an undo: the storage does.
      s = await start(disk, { blobStore: store, undo: { keepRemoved: 0 } });
      await tree(s);
      const pic = { $blob: 'b'.repeat(64), size: 3, mime: 'image/png' };
      await acked(
        col(s.peer, 'scene').update('s1', { look: { pic } } as never)
      );
      const stop = s.peer.collection('scene').onCommitted((c) => {
        if (c.op === 'remove') throw new Error('no');
      });
      expect((await col(s.peer, 'scene').remove('s1').ack).status).toBe(
        'rejected'
      );
      stop();
      await s.stored();
      expect(said.get('s1')).toEqual([pic.$blob]);
      await acked(col(s.peer, 'scene').remove('s1'));
      await s.stored();
      expect(said.get('s1')).toEqual([pic.$blob]);
      expect(s.peer.undo()).toBe(true);
      await vi.waitFor(() => expect(has(s.peer, 'scene', 's1')).toBe(true));
    });
  });
});

/** What `Scene` checks (H and S alike). */
const SceneRules = { check(_d: { name?: string | null }): void {} };
(Scene as unknown as { validate: unknown }).validate = (d: Scene) => {
  SceneRules.check(d);
  return d;
};

describe('typed tables', () => {
  it('have a column for each declared field, named as told', async () => {
    const disk = new Disk('typed', 'sync');
    const s = await start(disk);
    await tree(s);
    expect(
      disk.rows('SELECT * FROM scenes WHERE id = ?', 's1')[0]
    ).toMatchObject({
      project_id: 'p1',
      name: 'One',
      hidden: 1,
      w: 2.5,
      look: '{"a":[1]}',
    });
    expect(
      disk
        .rows('SELECT id, rtype, power, parent_id FROM nodes ORDER BY id')
        .map((r) => ({ ...r }))
    ).toEqual([
      { id: 'n1', rtype: 'node', power: null, parent_id: 's1' },
      { id: 'n2', rtype: 'light', power: 3, parent_id: 'n1' },
      { id: 'n3', rtype: 'node', power: null, parent_id: 's2' },
    ]);
    // Nothing is there twice.
    expect(row(disk, 's1')!.data).toBeNull();
    expect(row(disk, 'k1')!.data).toBeNull();
    // A value another program wrote there counts.
    disk.raw.exec(`UPDATE nodes SET name = 'by hand' WHERE id = 'n1'`);
    const t = await again(s, disk);
    await load(t.peer, 'node', 'n1');
    expect(doc(t.peer, 'node', 'n1')).toMatchObject({ name: 'by hand' });
  });

  it('can be made from the models', () => {
    const disk = new Disk('json', 'sync');
    const db = disk.driver() as never;
    const made = typedStorage(db, {
      models: MODELS,
      tables: [
        {
          model: Scene,
          table: 'scene',
          columns: { look: false },
          parent: 'up',
        },
        { model: SceneNode, table: 'node' },
      ],
    });
    for (const sql of made.schema()) disk.raw.exec(sql);
    const cols = (t: string) =>
      disk.rows(`PRAGMA table_info(${t})`).map((r) => r.name);
    expect(cols('scene')).toEqual(['id', 'up', 'name', 'hidden', 'width']);
    expect(cols('node')).toEqual(['id', 'rtype', 'name', 'at', 'power']);
  });

  it('refuse a mapping that can’t be right', () => {
    const db = new Disk('json', 'sync').driver() as never;
    const make = (tables: never[]) => () =>
      typedStorage(db, { models: MODELS, tables });
    const scene = { model: Scene, table: 't' };
    expect(make([{ ...scene, columns: { nmae: 'n' } } as never])).toThrow(
      /no field 'nmae'/
    );
    expect(make([{ ...scene, parent: 'name' } as never])).toThrow(/two things/);
    expect(make([scene as never, scene as never])).toThrow(/twice/);
  });
});

describe('an asynchronous database', () => {
  it('is tried again, in order', async () => {
    const disk = new Disk('json', 'async');
    const s = await start(disk, { storage: { retryMs: [5, 20, 50] } });
    await tree(s);
    disk.failing = 'busy';
    await acked(col(s.peer, 'node').update('n1', { name: '1' }));
    await acked(col(s.peer, 'node').update('n1', { name: '2' }));
    await new Promise((r) => setTimeout(r, 15));
    disk.failing = undefined;
    await s.stored();
    expect(JSON.parse(row(disk, 'n1')!.data)).toMatchObject({ name: '2' });
    expect(error).not.toHaveBeenCalled();
  });

  it('a load waits for what is still to be written, and sees a removal made meanwhile', async () => {
    const disk = new Disk('json', 'async');
    let s = await start(disk);
    await tree(s);
    await acked(col(s.peer, 'node').update('n1', { name: 'late' }));
    expect(s.peer.lazy.unload({ rtype: 'scene', id: 's1' }).unloaded).toBe(
      true
    );
    await load(s.peer, 'node', 'n1');
    expect(doc(s.peer, 'node', 'n1')).toMatchObject({ name: 'late' });
    s = await again(s, disk);
    let go!: () => void;
    const asked = async (sql: string) => {
      while (!disk.log.slice(from).some((l) => l.startsWith(sql)))
        await new Promise((r) => setImmediate(r));
    };
    const from = disk.log.length;
    const loading = load(s.peer, 'scene', 's1');
    await asked('WITH RECURSIVE up');
    disk.slow = new Promise((r) => (go = r));
    await asked('WITH RECURSIVE down');
    // (All of the answer is on its way.)
    const removed = s.peer.collection('project').remove('p1');
    disk.slow = undefined;
    go();
    await loading;
    await acked(removed);
    await s.stored();
    expect(error).not.toHaveBeenCalled();
    expect(has(s.peer, 'scene', 's1')).toBe(false);
    expect(has(s.peer, 'node', 'n1')).toBe(false);
  });
});
