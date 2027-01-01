/**
 * The home decides (dev-notes/plans/mesh-home-tree.md, phase 3): who decides
 * a committed write is the home of the document's tree (`deciderFor`), a
 * batch is one set for each home, decided whole by it, and `validate` reads the
 * store as the set leaves it.
 *
 * Fixture: server A authors project P → scene S → node N and grants server B
 * the scene (the collab shape). B mounts it by subscribing; T is B's tab, TA
 * is A's. B has its own project PB → scene SB → node NB.
 */
import { describe, expect, it, vi } from 'vitest';
import type { ValidateContext, WriteOutcome } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage } from '../src/wire.js';
import { shareIdFor } from '../src/sync.js';
import { SHARE_RTYPE } from '../src/share.js';
import { colOf } from './declare.js';
import { atHome, home, RUCD, placed, placedModels } from './grantShapes.js';

const DECLS = {
  project: {},
  scene: {},
  node: {},
  vp: {},
  doc: {},
  ro: {
    channels: ['runtime'],
    parents: ['home', 'node', 'doc', 'note', 'project', 'scene', 'ro'],
  },
};
const MODELS = placedModels(DECLS);

interface Doc {
  id: string;
  home?: string;
  project?: string;
  scene?: string;
  parentId?: string;
  name?: string;
  [k: string]: unknown;
}

const TYPES = ['project', 'scene', 'node', 'vp', 'ro'];
const projectParent = (d: Doc) => home(String(d.home));
const sceneParent = (d: Doc) => ({ rtype: 'project', id: String(d.project) });
const nodeParent = (d: Doc) =>
  d.parentId
    ? { rtype: 'node', id: d.parentId }
    : { rtype: 'scene', id: String(d.scene) };
/** Viewer presence: hangs off the home of the page that wrote it. */
const vpParent = (d: Doc) => home(String(d.home));
/** A runtime override: runtime channel (stamped, retained, no ack), parented
 *  to the node it overrides. */
const roParent = (d: Doc) => ({ rtype: 'node', id: String(d.node) });

/** Records what arrives at the wrapped side. */
function recording(t: MeshTransport, log: MeshMessage[]): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          log.push(msg);
          h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

const writes = (log: MeshMessage[]) =>
  log.filter((m) => m.t === 'op' || m.t === 'tx').map((m) => m.t);

async function settle(
  handles: { ack: Promise<WriteOutcome> }[],
  flush: () => Promise<void>
): Promise<WriteOutcome[]> {
  const all = Promise.all(handles.map((h) => h.ack));
  await flush();
  return all;
}

interface Seen {
  peer: string;
  id: string;
  decides: boolean;
  parent?: unknown;
  inScene: string[];
  removedThere?: boolean;
}

async function collab() {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const ab = link('A', 'B');
  const bt = link('B', 'B#t');
  const ata = link('A', 'A#ta');
  const atA: MeshMessage[] = [];
  const atB: MeshMessage[] = [];
  const commits: string[] = [];
  const afterLog: string[] = [];
  const seen: Seen[] = [];
  /** What a node's validate sees, on peer `at`. */
  const watch =
    (at: string) =>
    (doc: unknown, ctx: ValidateContext<Doc>): Doc => {
      const d = doc as Doc;
      seen.push({
        peer: at,
        id: d.id,
        decides: ctx.decides,
        parent: d.parentId ? ctx.store.get('node', d.parentId) : undefined,
        inScene: d.scene ? ctx.store.descendants(d.scene, 'node').sort() : [],
        removedThere: d.scene
          ? ctx.store.get('node', 'N2') === undefined
          : undefined,
      });
      if (ctx.decides && d.name === 'refused') throw new Error('refused');
      ctx.afterCommit(() => afterLog.push(`${at}:${d.id}`));
      return d;
    };
  const watched = (at: string) =>
    placedModels({ ...DECLS, node: { validate: watch(at) } });
  const a = createMeshPeer({
    models: watched('A'),
    identity: { peerId: 'A' },
    transports: [recording(ab.a, atA), ata.a],
    ackTimeoutMs: 500,
    commitSet: (apply) => {
      commits.push('begin');
      try {
        apply();
        commits.push('commit');
      } catch (e) {
        commits.push('rollback');
        throw e;
      }
    },
  });
  const b = createMeshPeer({
    models: watched('B'),
    identity: { peerId: 'B' },
    transports: [recording(ab.b, atB), recording(bt.a, atB)],
    ackTimeoutMs: 500,
  });
  const t = createMeshPeer({
    models: watched('B#t'),
    identity: { peerId: 'B#t' },
    transports: [bt.b],
    ackTimeoutMs: 500,
  });
  const ta = createMeshPeer({
    models: watched('A#ta'),
    identity: { peerId: 'A#ta' },
    transports: [ata.b],
    ackTimeoutMs: 500,
  });
  const open = (p: MeshPeer) => ({
    projects: placed<Doc>(p, 'project', { parent: projectParent }),
    scenes: placed<Doc>(p, 'scene', { parent: sceneParent }),
    nodes: placed<Doc>(p, 'node', { parent: nodeParent }),
    vps: placed<Doc>(p, 'vp', { parent: vpParent }),
    ros: placed<Doc>(p, 'ro', { parent: roParent }),
  });
  const A = open(a);
  const B = open(b);
  const T = open(t);
  const TA = open(ta);
  // A's persistence: a node named 'boom' can't be stored.
  A.nodes.onCommitted((c) => {
    if (c.doc?.name === 'boom') throw new Error('boom');
  });

  A.projects.create({ id: 'P', home: 'A', name: 'P' });
  A.scenes.create({ id: 'S', project: 'P', name: 'S' });
  A.nodes.create({ id: 'N', scene: 'S', name: 'n' });
  A.nodes.create({ id: 'N2', scene: 'S', name: 'n2' });
  B.projects.create({ id: 'PB', home: 'B', name: 'PB' });
  B.scenes.create({ id: 'SB', project: 'PB', name: 'SB' });
  B.nodes.create({ id: 'NB', scene: 'SB', name: 'nb' });

  a.grants.grant({
    grantee: 'B',
    root: { rtype: 'scene', id: 'S' },
    types: ['scene', 'node', 'ro'],
    rights: RUCD,
  });
  a.grants.grant(atHome('A', 'A', TYPES, RUCD)); // A's tabs
  // B's tabs, B's share documents included.
  b.grants.grant(atHome('B', 'B', [...TYPES, SHARE_RTYPE], RUCD));
  const flush = async () => {
    for (let i = 0; i < 12; i++) for (const p of pairs) await p.flush();
  };
  await flush();
  void b.subscribe({
    types: ['scene', 'node', 'ro'],
    root: { rtype: 'scene', id: 'S' },
  });
  await flush();
  void t.subscribe({ types: [...TYPES, SHARE_RTYPE] });
  void ta.subscribe({ types: TYPES });
  await flush();
  T.vps.create({ id: 'vp:B#t', home: 'B#t', name: 'here' });
  await flush();
  for (const p of [a, b, t, ta]) p.clearUndoHistory();
  atA.length = 0;
  atB.length = 0;
  seen.length = 0;
  afterLog.length = 0;
  commits.length = 0;
  return {
    a,
    b,
    t,
    ta,
    A,
    B,
    T,
    TA,
    ab,
    atA,
    atB,
    commits,
    afterLog,
    seen,
    flush,
  };
}

describe('homeOf', () => {
  function solo() {
    const p = createMeshPeer({ models: MODELS, identity: { peerId: 'P' } });
    const docs = placed<Doc>(p, 'doc', {
      parent: (d) =>
        d.parentId
          ? { rtype: 'doc', id: d.parentId }
          : d.home
            ? home(d.home)
            : null,
    });
    return { p, docs };
  }

  it('finds the home a chain ends at, held or not', () => {
    const { p, docs } = solo();
    const put = (d: Doc) => docs.put(d, { v: p.clock.tick() });
    put({ id: 'top', home: 'P' });
    put({ id: 'mid', parentId: 'top' });
    put({ id: 'other', home: 'Q' }); // another peer's home
    put({ id: 'under', parentId: 'other' });
    expect(p['core'].homes.homeOf('home', 'P')).toBe('P');
    expect(p['core'].homes.homeOf('doc', 'mid')).toBe('P');
    expect(p['core'].homes.homeOf('doc', 'under')).toBe('Q');
  });

  it('is undefined for a dangling parent and an unknown doc; a cycle is refused', async () => {
    const { p, docs } = solo();
    // From storage: a create below a parent the home never saw is refused.
    docs.put({ id: 'cached', parentId: 'elsewhere' }, { v: p.clock.tick() });
    docs.put({ id: 'x', parentId: 'y' }, { v: p.clock.tick() });
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    expect(await docs.create({ id: 'y', parentId: 'x' }).ack).toMatchObject({
      status: 'rejected',
      reason: expect.stringMatching(/^cycle/),
    });
    errors.mockRestore();
    expect(p['core'].homes.homeOf('doc', 'cached')).toBeUndefined();
    expect(p['core'].homes.homeOf('doc', 'nope')).toBeUndefined();
    expect(p['core'].homes.homeOf('doc', 'x')).toBeUndefined();
  });
});

describe('deciderFor: the home of the tree', () => {
  it('answers per peer as the plan says', async () => {
    const x = await collab();
    // A node in A's scene S.
    expect(x.a['core'].homes.deciderFor(x.A.nodes, 'N')).toBe('self');
    expect(x.ta['core'].homes.deciderFor(x.TA.nodes, 'N')).toBe('A');
    // B and T hold S without its project: a cached subtree, placed under
    // B's share document for it, whose home decides it.
    const shareId = shareIdFor('A', 'S');
    expect(x.b.tree.parentOf('S')?.id).toBe(shareId);
    expect(x.t.tree.parentOf('S')?.id).toBe(shareId);
    expect(x.b['core'].homes.homeOf('node', 'N')).toBe('A');
    expect(x.b['core'].homes.deciderFor(x.B.nodes, 'N')).toBe('A');
    expect(x.t['core'].homes.deciderFor(x.T.nodes, 'N')).toBe('A');
    // The share document itself is B's.
    const shares = x.b.collection(SHARE_RTYPE);
    expect(x.b['core'].homes.deciderFor(shares, shareId)).toBe('self');
    expect(x.t['core'].homes.deciderFor(x.t.collection(SHARE_RTYPE), shareId)).toBe('B');
    // B's own documents.
    expect(x.b['core'].homes.deciderFor(x.B.nodes, 'NB')).toBe('self');
    expect(x.t['core'].homes.deciderFor(x.T.nodes, 'NB')).toBe('B');
    // A tab's own home: the tab decides it.
    expect(x.t['core'].homes.homeOf('vp', 'vp:B#t')).toBe('B#t');
    expect(x.t['core'].homes.deciderFor(x.T.vps, 'vp:B#t')).toBe('self');
    expect(x.b['core'].homes.deciderFor(x.B.vps, 'vp:B#t')).toBe('B#t');
    // No id: a tab's server, a server itself.
    expect(x.t['core'].homes.deciderFor(x.T.nodes)).toBe('B');
    expect(x.b['core'].homes.deciderFor(x.B.nodes)).toBe('self');
  });
});

describe('a write travels toward its home', () => {
  it("a tab's write to another home goes through its server and is acked by the home", async () => {
    const x = await collab();
    const [out] = await settle(
      [x.T.nodes.set('N', 'name', 'renamed')],
      x.flush
    );
    expect(out.status).toBe('acked');
    expect(x.A.nodes.get('N')?.name).toBe('renamed');
    expect(x.TA.nodes.get('N')?.name).toBe('renamed');
    expect(x.commits).toEqual(['begin', 'commit']);
  });

  it('with the home offline the server refuses, and nothing stays applied there', async () => {
    const x = await collab();
    x.ab.disconnect();
    await x.flush();
    expect(x.T.nodes.canWrite('N')).toBe(true); // its next hop is up
    expect(x.B.nodes.canWrite('N')).toBe(false);
    const [out] = await settle(
      [x.T.nodes.set('N', 'name', 'offline')],
      x.flush
    );
    expect(out).toMatchObject({
      status: 'rejected',
      reason: 'authority-offline',
    });
    expect(x.B.nodes.get('N')?.name).toBe('n');
    expect(x.T.nodes.get('N')?.name).toBe('n');
    // B's own write to it is refused where it is made.
    const own = await x.B.nodes.set('N', 'name', 'offline').ack;
    expect(own).toMatchObject({ reason: 'authority-offline' });
  });
});

describe('a batch is one set, decided whole by its home', () => {
  it('a set in one home goes as one tx and every write is acked', async () => {
    const x = await collab();
    const out = await settle(
      x.t.batch(() => [
        x.T.nodes.set('N', 'name', 'one'),
        x.T.nodes.create({ id: 'N3', scene: 'S', name: 'three' }),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked']);
    expect(writes(x.atB)[0]).toBe('tx');
    expect(x.A.nodes.get('N3')?.name).toBe('three');
    expect(x.commits).toEqual(['begin', 'commit']);
  });

  it("the home's tap failing on the 2nd op refuses the whole set and rolls it back", async () => {
    const x = await collab();
    const out = await settle(
      x.t.batch(() => [
        x.T.nodes.set('N', 'name', 'fine'),
        x.T.nodes.create({ id: 'N4', scene: 'S', name: 'boom' }),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['rejected', 'rejected']);
    expect(
      out.every((o) => o.status === 'rejected' && o.reason === 'boom')
    ).toBe(true);
    expect(x.commits).toEqual(['begin', 'rollback']);
    for (const docs of [x.A.nodes, x.B.nodes, x.T.nodes, x.TA.nodes]) {
      expect(docs.get('N')?.name).toBe('n');
      expect(docs.get('N4')).toBeUndefined();
    }
    // Validate's afterCommit ran on the forwarder (its apply is its commit),
    // never on the home that refused.
    expect(x.afterLog.filter((e) => e.startsWith('A:'))).toEqual([]);
  });

  it('a local set this peer decides: a tap failing on the 2nd write refuses both', async () => {
    const x = await collab();
    const handles = x.a.batch(() => [
      x.A.nodes.set('N', 'name', 'fine'),
      x.A.nodes.set('N2', 'name', 'boom'),
    ]);
    const out = await Promise.all(handles.map((h) => h.ack));
    expect(out.map((o) => o.status)).toEqual(['rejected', 'rejected']);
    expect(x.A.nodes.get('N')?.name).toBe('n');
    expect(x.A.nodes.get('N2')?.name).toBe('n2');
    expect(x.commits).toEqual(['begin', 'rollback']);
    await x.flush();
    expect(x.B.nodes.get('N')?.name).toBe('n'); // nothing went out
    expect(x.a.canUndo()).toBe(false);
  });
});

describe('validate in a set: store, decides, afterCommit', () => {
  it("sees the set's earlier create, provisional places included", async () => {
    const x = await collab();
    await settle(
      x.t.batch(() => [
        x.T.nodes.create({ id: 'N5', scene: 'S', name: 'five' }),
        x.T.nodes.create({ id: 'N6', scene: 'S', parentId: 'N5', name: 'six' }),
      ]),
      x.flush
    );
    const atA = x.seen.filter((s) => s.peer === 'A' && s.id === 'N6');
    expect(atA).toHaveLength(1);
    expect(atA[0].parent).toMatchObject({ id: 'N5', name: 'five' });
    expect(atA[0].inScene).toEqual(['N', 'N2', 'N5', 'N6']);
    expect(atA[0].decides).toBe(true);
    // The forwarder and the writer check too, but don't decide.
    expect(x.seen.find((s) => s.peer === 'B' && s.id === 'N6')?.decides).toBe(
      false
    );
    expect(x.seen.find((s) => s.peer === 'B#t' && s.id === 'N6')?.decides).toBe(
      false
    );
    expect(x.afterLog).toContain('A:N5');
    expect(x.afterLog).toContain('A:N6');
  });

  it("doesn't see the set's earlier remove; a refused set runs no afterCommit", async () => {
    const x = await collab();
    await settle(
      x.t.batch(() => [
        x.T.nodes.remove('N2'),
        x.T.nodes.create({ id: 'N7', scene: 'S', name: 'seven' }),
      ]),
      x.flush
    );
    const atA = x.seen.find((s) => s.peer === 'A' && s.id === 'N7');
    expect(atA?.removedThere).toBe(true);
    expect(atA?.inScene).toEqual(['N', 'N7']);
    expect(x.A.nodes.get('N2')).toBeUndefined();

    x.afterLog.length = 0;
    const out = await settle(
      [x.T.nodes.create({ id: 'N8', scene: 'S', name: 'refused' })],
      x.flush
    );
    expect(out[0]).toMatchObject({ status: 'rejected', reason: 'refused' });
    expect(x.afterLog.filter((e) => e.startsWith('A:'))).toEqual([]);
    expect(x.A.nodes.get('N8')).toBeUndefined();
  });
});

describe('a batch across two homes is a set for each', () => {
  const names = (x: { nodes: { get(id: string): Doc | undefined } }) =>
    ['N', 'NB'].map((id) => x.nodes.get(id)?.name);
  const both = (x: Awaited<ReturnType<typeof collab>>, n = 'mine', nb = 'mine') =>
    x.t.batch(() => [
      x.T.nodes.set('N', 'name', n),
      x.T.nodes.set('NB', 'name', nb),
      x.T.nodes.create({ id: 'N3', scene: 'S', name: n }),
      x.T.nodes.create({ id: 'NB3', scene: 'SB', name: nb }),
    ]);

  it('each goes to its home as one tx, and it is one undo step', async () => {
    const x = await collab();
    const out = await settle(both(x), x.flush);
    expect(out.map((o) => o.status)).toEqual(Array(4).fill('acked'));
    const sets = x.atB
      .filter((m) => m.t === 'tx')
      .map((m) => (m as { ops: { id: string }[] }).ops.map((o) => o.id));
    expect(sets.slice(0, 2)).toEqual([
      ['N', 'N3'],
      ['NB', 'NB3'],
    ]);
    expect(x.commits).toEqual(['begin', 'commit']);
    expect([names(x.A)[0], names(x.B), names(x.TA)[0]]).toEqual(['mine', ['mine', 'mine'], 'mine']);
    expect(x.t.undo()).toBe(true);
    await x.flush();
    expect(x.t.undoStatus()).toEqual({ canUndo: false, canRedo: true });
    expect([names(x.A)[0], ...names(x.B)]).toEqual(['n', 'n', 'nb']);
    expect([x.A.nodes.get('N3'), x.B.nodes.get('NB3')]).toEqual([undefined, undefined]);
    expect(x.t.redo()).toBe(true);
    await x.flush();
    expect(x.t.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    expect([names(x.A)[0], ...names(x.B)]).toEqual(['mine', 'mine', 'mine']);
    expect(x.A.nodes.get('N3')?.name).toBe('mine');
  });

  it.each(['A', 'B'])('what %s refuses takes nothing back from the other', async (who) => {
    const x = await collab();
    const seen: string[] = [];
    x.t.onOutcome((o, w) => seen.push(`${w.id} ${o.status}`));
    const handles = who === 'A' ? both(x, 'refused') : both(x, 'mine', 'refused');
    const out = await settle(handles, x.flush);
    const [n, nb] = who === 'A' ? ['rejected', 'acked'] : ['acked', 'rejected'];
    expect(out.map((o) => o.status)).toEqual([n, nb, n, nb]);
    const now = who === 'A' ? ['n', 'mine'] : ['mine', 'nb'];
    for (const p of [x.B, x.T]) expect(names(p)).toEqual(now);
    expect(names(x.A)[0]).toBe(now[0]);
    expect(seen).toEqual(who === 'A' ? ['N rejected', 'N3 rejected'] : ['NB rejected', 'NB3 rejected']);
    // Undo undoes the half that is there.
    expect(x.t.undo()).toBe(true);
    await x.flush();
    for (const p of [x.B, x.T]) expect(names(p)).toEqual(['n', 'nb']);
    expect(seen).toHaveLength(2);
  });

  it('what is refused here is rolled back at once, the rest goes on', async () => {
    const x = await collab();
    x.B.nodes.onCommitted((c) => {
      if (c.doc?.name === 'boom') throw new Error('boom');
    });
    const handles = x.b.batch(() => [
      x.B.nodes.set('N', 'name', 'mine'),
      x.B.nodes.create({ id: 'NB4', scene: 'SB', name: 'fine' }),
      x.B.nodes.set('NB', 'name', 'boom'),
      // Below what goes with the refused set, and in it.
      x.B.nodes.create({ id: 'NB5', parentId: 'NB4', name: 'child' }),
      x.B.nodes.set('NB4', 'name', 'again'),
      x.B.nodes.set('N2', 'name', 'mine'),
    ]);
    expect(names(x.B)).toEqual(['mine', 'nb']);
    const out = await settle(handles, x.flush);
    expect(out.map((o) => (o.status === 'rejected' ? o.reason : o.status))).toEqual([
      'acked', 'boom', 'boom', 'boom', 'boom', 'acked',
    ]);
    expect([names(x.A)[0], x.A.nodes.get('N2')?.name]).toEqual(['mine', 'mine']);
    expect([x.B.nodes.get('NB4'), x.B.nodes.get('NB5')]).toEqual([undefined, undefined]);
  });

  it('a commit that fails here refuses only what is decided here', async () => {
    const x = await collab();
    const handles = x.a.batch(() => {
      x.commits.push('writing');
      return [x.A.nodes.set('N', 'name', 'mine')];
    });
    expect((await settle(handles, x.flush))[0].status).toBe('acked');
    const models = placedModels(DECLS);
    const lb = createLoopbackPair('C', 'D');
    const c = createMeshPeer({
      models,
      identity: { peerId: 'C' },
      transports: [lb.a],
      commitSet: (apply) => {
        rolledBack = true;
        apply();
        rolledBack = false;
        if (full) throw new Error('disk full');
      },
    });
    const d = createMeshPeer({ models, identity: { peerId: 'D' }, transports: [lb.b] });
    let full = false;
    let rolledBack = false;
    const docs = (p: MeshPeer) => placed<Doc>(p, 'project', { parent: projectParent });
    docs(c).create({ id: 'c', home: 'C', name: '0' });
    docs(d).create({ id: 'd', home: 'D', name: '0' });
    d.grants.grant(atHome('D', 'C', TYPES, RUCD));
    const flush = async () => {
      for (let i = 0; i < 8; i++) await lb.flush();
    };
    await flush();
    void c.subscribe({ types: ['project'], root: home('D') });
    await flush();
    full = true;
    const out = await settle(
      c.batch(() => [docs(c).set('c', 'name', '1'), docs(c).set('d', 'name', '1')]),
      flush
    );
    expect(out).toMatchObject([{ status: 'rejected', reason: 'disk full' }, { status: 'acked' }]);
    expect([docs(c).get('c')?.name, docs(d).get('d')?.name]).toEqual(['0', '1']);
    // Nor does what is another's concern this commit.
    full = false;
    const mixed = c.batch(() => [
      docs(c).set('c', 'name', '2'),
      docs(c).move('d', { parent: home('C') }),
    ]);
    expect(rolledBack).toBe(false);
    expect((await settle(mixed, flush)).map((o) => o.status)).toEqual(['acked', 'rejected']);
  });

  it('a change to what it removed refuses that home’s part only', async () => {
    for (const [first, second] of [['N', 'NB'], ['NB', 'N']]) {
      const x = await collab();
      const handles = x.t.batch(() => [
        x.T.nodes.set(second, 'name', 'mine'),
        x.T.nodes.remove(first),
        x.T.nodes.set(first, 'name', 'mine'),
      ]);
      const out = await settle(handles, x.flush);
      const reason = `not-found: node '${first}'`;
      expect(out).toMatchObject([
        { status: 'acked' },
        { status: 'rejected', reason },
        { status: 'rejected', reason },
      ]);
      expect(names(x.B)).toEqual(first === 'N' ? ['n', 'mine'] : ['mine', 'nb']);
    }
  });

  it('a write that belongs to no home refuses all of it', async () => {
    const x = await collab();
    const handles = x.t.batch(() => [
      x.T.nodes.set('N', 'name', 'mine'),
      x.T.nodes.set('NB', 'name', 'mine'),
      x.T.nodes.create({ id: 'lost', scene: 'nowhere', name: 'x' }),
      x.T.nodes.set('N2', 'name', 'mine'),
    ]);
    const out = await settle(handles, x.flush);
    for (const o of out)
      expect(o).toMatchObject({ status: 'rejected', reason: 'denied' });
    expect(names(x.T)).toEqual(['n', 'nb']);
    expect(writes(x.atB)).toEqual([]);
    expect(x.t.canUndo()).toBe(false);
  });

  it('refused in both, nothing of it is sent, in whatever order', async () => {
    const x = await collab();
    const set = x.B.nodes.set.bind(x.B.nodes);
    const handles = x.b.batch(() => [
      set('NB', 'name', 'mine'),
      set('N', 'name', 'mine'),
      x.B.ros.create({ id: 'RB', node: 'N2', name: 'override' }),
      x.B.nodes.move('NB', { parent: { rtype: 'node', id: 'NB' } }),
      x.B.nodes.move('N', { parent: { rtype: 'node', id: 'N' } }),
    ]);
    const out = await settle(handles, x.flush);
    expect(out.map((o) => o.status)).toEqual([
      'rejected', 'rejected', 'unguarded', 'rejected', 'rejected',
    ]);
    expect([names(x.A)[0], names(x.B), names(x.T)]).toEqual(['n', ['n', 'nb'], ['n', 'nb']]);
    expect(x.A.ros.get('RB')?.name).toBe('override');
  });

  it('an undo that one home refuses is undone in the other, and only that is redone', async () => {
    const x = await collab();
    await settle(both(x), x.flush);
    let stuck = true;
    x.A.nodes.onCommitted(() => {
      if (stuck) throw new Error('stuck');
    });
    const seen: string[] = [];
    x.t.onOutcome((o, w) => seen.push(`${w.replay} ${w.op} ${w.id} ${o.status}`));
    expect(x.t.undo()).toBe(true);
    await x.flush();
    expect(names(x.T)).toEqual(['mine', 'nb']);
    expect(seen.sort()).toEqual(['undo patch N rejected', 'undo remove N3 rejected']);
    expect(x.t.undoStatus()).toEqual({ canUndo: false, canRedo: true });
    stuck = false;
    x.A.nodes.set('N', 'name', 'theirs');
    await x.flush();
    expect(x.t.redo()).toBe(true);
    await x.flush();
    expect(names(x.T)).toEqual(['theirs', 'mine']);
    expect(x.t.undo()).toBe(true);
    await x.flush();
    expect(names(x.T)).toEqual(['theirs', 'nb']);
  });

  it('an undo that can’t reach one home is undone in the other', async () => {
    const x = await collab();
    await settle(
      x.b.batch(() => [x.B.nodes.set('NB', 'name', 'mine'), x.B.nodes.set('N', 'name', 'mine')]),
      x.flush
    );
    x.ab.disconnect();
    expect(x.b.undo()).toBe(true);
    expect(names(x.B)).toEqual(['mine', 'nb']);
    x.ab.connect();
    await x.flush();
    x.A.nodes.set('N', 'name', 'theirs');
    await x.flush();
    expect(x.b.redo()).toBe(true);
    await x.flush();
    expect(names(x.B)).toEqual(['theirs', 'mine']);
  });

  it('what a home confirms only after the undo is a step of its own', async () => {
    const x = await collab();
    const handles = x.b.batch(() => [
      x.B.nodes.set('NB', 'name', 'mine'),
      x.B.nodes.set('N', 'name', 'mine'),
      x.B.nodes.set('N2', 'name', 'mine'),
    ]);
    expect(x.b.undo()).toBe(true);
    expect(names(x.B)).toEqual(['mine', 'nb']);
    await settle(handles, x.flush);
    expect(x.b.undoStatus()).toEqual({ canUndo: true, canRedo: true });
    expect(x.b.undo()).toBe(true);
    await x.flush();
    expect([names(x.A)[0], x.A.nodes.get('N2')?.name]).toEqual(['n', 'n2']);
    expect(x.b.canUndo()).toBe(false);
    expect([x.b.redo(), x.b.redo()]).toEqual([true, true]);
    await x.flush();
    expect(names(x.B)).toEqual(['mine', 'mine']);
  });

  it('what a tap writes to another home goes there, unless the set is refused', async () => {
    const x = await collab();
    x.B.nodes.onCommitted((c) => {
      if (c.id !== 'NB' || c.origin === 'B') return;
      x.B.nodes.set('N', 'name', `after ${c.doc?.name}`);
      if (c.doc?.name === 'no') throw new Error('no');
    });
    const [ok] = await settle([x.T.nodes.set('NB', 'name', 'yes')], x.flush);
    expect(ok.status).toBe('acked');
    expect(names(x.A)[0]).toBe('after yes');
    expect(names(x.T)).toEqual(['after yes', 'yes']);
    expect(x.afterLog).toContain('B:N');
    const [no] = await settle([x.T.nodes.set('NB', 'name', 'no')], x.flush);
    expect(no).toMatchObject({ status: 'rejected', reason: 'no' });
    for (const p of [x.B, x.T]) expect(names(p)).toEqual(['after yes', 'yes']);
    expect(names(x.A)[0]).toBe('after yes');
  });

  describe('what a tap writes to another home, when what it ran for is refused here', () => {
    /** B's own NB: its tap writes to A's documents, then fails on 'no'. */
    const tapped = async (tap: (x: Awaited<ReturnType<typeof collab>>) => void) => {
      const x = await collab();
      x.B.nodes.onCommitted((c) => {
        if (c.id !== 'NB') return;
        tap(x);
        if (c.doc?.name === 'no') throw new Error('no');
      });
      return x;
    };
    const statuses = async (x: Awaited<ReturnType<typeof collab>>, h: { ack: Promise<WriteOutcome> }[]) =>
      (await settle(h, x.flush)).map((o) => o.status);

    it('goes with it: a single write', async () => {
      const x = await tapped((x) => void x.B.nodes.set('N', 'name', 'tap'));
      const told: string[] = [];
      x.b.onOutcome((o, w) => void told.push(`${w.id} ${o.status}`));
      expect(await statuses(x, [x.B.nodes.set('NB', 'name', 'no')])).toEqual(['rejected']);
      expect(told.sort()).toEqual(['N rejected', 'NB rejected']);
      for (const p of [x.A, x.B, x.T]) expect(names(p)[0]).toBe('n');
    });

    it('goes with it: in a batch, whose own writes to that home stay', async () => {
      const x = await tapped((x) => void x.B.nodes.set('N', 'name', 'tap'));
      expect(
        await statuses(
          x,
          x.b.batch(() => [
            x.B.nodes.set('N2', 'name', 'mine'),
            x.B.nodes.set('NB', 'name', 'no'),
          ])
        )
      ).toEqual(['acked', 'rejected']);
      for (const p of [x.A, x.B, x.T]) {
        expect(p.nodes.get('N')?.name).toBe('n');
        expect(p.nodes.get('N2')?.name).toBe('mine');
      }
    });

    it.each(['before', 'after', 'both'])(
      'and so for the same document, written by the batch %s',
      async (when) => {
        const x = await tapped((x) => void x.B.nodes.set('N', 'name', 'tap'));
        const h = x.b.batch(() => [
          ...(when !== 'after' ? [x.B.nodes.set('N', 'a', 1)] : []),
          x.B.nodes.set('NB', 'name', 'ok'),
          ...(when !== 'before' ? [x.B.nodes.set('N', 'b', 2)] : []),
          x.B.nodes.set('NB', 'name', 'no'),
        ]);
        await settle(h, x.flush);
        for (const p of [x.A, x.B, x.T])
          expect(p.nodes.get('N')).toMatchObject({
            name: 'n',
            ...(when !== 'after' ? { a: 1 } : {}),
            ...(when !== 'before' ? { b: 2 } : {}),
          });
      }
    );

    it('and the batch’s own then goes back to what was there', async () => {
      const x = await tapped((x) => void x.B.nodes.set('N', 'name', 'tap'));
      const h = x.b.batch(() => [
        x.B.nodes.set('NB', 'name', 'ok'),
        x.B.nodes.set('N', 'b', 2),
        x.B.nodes.set('NB', 'name', 'no'),
        x.B.nodes.move('N2', { parent: { rtype: 'node', id: 'N2' } }),
      ]);
      expect(await statuses(x, h)).toEqual(Array(4).fill('rejected'));
      for (const p of [x.A, x.B, x.T]) {
        expect(p.nodes.get('N')?.name).toBe('n');
        expect(p.nodes.get('N')).not.toHaveProperty('b');
      }
    });

    it('a removal comes back whole, with what the batch wrote below it', async () => {
      const x = await tapped((x) => void x.B.nodes.remove('N2'));
      x.B.nodes.create({ id: 'C' }, { parent: { rtype: 'node', id: 'N2' } });
      await x.flush();
      await settle(
        x.b.batch(() => [
          x.B.nodes.set('C', 'name', 'mine'),
          x.B.nodes.set('NB', 'name', 'no'),
        ]),
        x.flush
      );
      for (const p of [x.A, x.B, x.T]) {
        expect(p.nodes.get('N2')).toBeDefined();
        expect(p.nodes.get('C')?.name).toBe('mine');
      }
    });

    it('and what the batch made anew after such a removal stays', async () => {
      const x = await tapped((x) => void x.B.nodes.remove('N2'));
      x.B.nodes.create({ id: 'C', name: 'old' }, { parent: { rtype: 'node', id: 'N2' } });
      await x.flush();
      const [, made] = await settle(
        x.b.batch(() => [
          x.B.nodes.set('NB', 'name', 'ok'),
          x.B.nodes.create({ id: 'C', name: 'new' }, { parent: { rtype: 'node', id: 'N' } }),
          x.B.nodes.set('NB', 'name', 'no'),
        ]),
        x.flush
      );
      expect(made.status).toBe('acked');
      for (const p of [x.A, x.B, x.T]) {
        expect(p.nodes.get('N2')).toBeDefined();
        expect(p.nodes.get('C')?.name).toBe('new');
      }
    });

    it('accepted, it is one set with the batch’s own for that home', async () => {
      const x = await tapped((x) => void x.B.nodes.set('N', 'name', 'tap'));
      expect(
        await statuses(
          x,
          x.b.batch(() => [
            x.B.nodes.set('N2', 'name', 'mine'),
            x.B.nodes.set('NB', 'name', 'ok'),
          ])
        )
      ).toEqual(['acked', 'acked']);
      expect(writes(x.atA)).toEqual(['tx']);
      expect(x.commits).toEqual(['begin', 'commit']);
    });
  });

  it('an unsaved document removed in it takes along what is below it', async () => {
    const x = await collab();
    const ros = colOf<Doc>(x.b, 'ro');
    const under = (rtype: string, id: string) => ({ parent: { rtype, id } });
    const make = () => {
      ros.create({ id: 'R8' }, under('node', 'NB'));
      ros.create({ id: 'R9' }, under('ro', 'R8'));
      expect(ros.get('R9')).toBeDefined();
    };
    make();
    x.b.batch(() => ros.remove('R8'));
    expect([ros.get('R8'), ros.get('R9')]).toEqual([undefined, undefined]);
    make();
    const [n] = x.b.batch(() => [x.B.nodes.set('N', 'name', 'mine'), ros.remove('R8')]);
    expect([ros.get('R8'), ros.get('R9')]).toEqual([undefined, undefined]);
    expect((await settle([n], x.flush))[0].status).toBe('acked');
  });

  it('runtime writes in it come after what they belong to', async () => {
    const x = await collab();
    const out = await settle(
      x.t.batch(() => [
        x.T.nodes.set('N', 'name', 'mine'),
        x.T.nodes.create({ id: 'NB6', scene: 'SB', name: 'new' }),
        x.T.ros.create({ id: 'R6', node: 'NB6', name: 'override' }),
        x.T.nodes.create({ id: 'N6', scene: 'S', name: 'new' }),
        x.T.ros.create({ id: 'R7', node: 'N6', name: 'override' }),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked', 'unguarded', 'acked', 'unguarded']);
    const sets = x.atB
      .filter((m) => m.t === 'tx')
      .map((m) => (m as { ops: { id: string }[] }).ops.map((o) => o.id));
    expect(sets.slice(0, 2)).toEqual([
      ['N', 'N6', 'R7'],
      ['NB6', 'R6'],
    ]);
    expect(x.A.ros.get('R7')?.name).toBe('override');
    expect(x.B.ros.get('R6')?.name).toBe('override');
  });
});

describe('runtime writes beside a set', () => {
  it('a refused set does not take back the runtime writes issued in it', async () => {
    const x = await collab();
    const handles = x.t.batch(() => [
      x.T.ros.create({ id: 'R1', node: 'N', name: 'override' }),
      x.T.nodes.set('N', 'name', 'mine'),
      x.T.nodes.create({ id: 'lost', scene: 'nowhere', name: 'x' }),
    ]);
    const out = await settle(handles, x.flush);
    expect(out.map((o) => o.status)).toEqual([
      'unguarded',
      'rejected',
      'rejected',
    ]);
    // The committed writes went nowhere; the runtime write went out.
    expect(x.B.nodes.get('N')?.name).toBe('n');
    expect(x.T.ros.get('R1')?.name).toBe('override');
    expect(x.B.ros.get('R1')?.name).toBe('override');
    expect(x.A.ros.get('R1')?.name).toBe('override');
  });

  it('a runtime write to what the set then removes goes with the set', async () => {
    const x = await collab();
    x.B.ros.create({ id: 'R1', node: 'N2', name: 'override' });
    await x.flush();
    const n = x.atB.length;
    await settle(
      x.t.batch(() => [
        x.T.nodes.set('N2', 'name', 'mine'),
        x.T.ros.move('R1', { parent: { rtype: 'node', id: 'N' } }),
        x.T.nodes.remove('N'),
      ]),
      x.flush
    );
    const [sent] = x.atB.slice(n) as { t: string; ops: { id: string }[] }[];
    expect([sent.t, sent.ops.map((o) => o.id)]).toEqual(['tx', ['N2', 'R1', 'N']]);
    for (const s of [x.A, x.B, x.T]) expect(s.ros.get('R1')).toBeUndefined();
  });

  it('a runtime write in a set its server decides still goes on toward its own home', async () => {
    const x = await collab();
    const out = await settle(
      x.t.batch(() => [
        x.T.nodes.set('NB', 'name', 'mine'), // B decides the set
        x.T.ros.create({ id: 'R2', node: 'N', name: 'override' }), // on A's node
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'unguarded']);
    expect(writes(x.atB)[0]).toBe('op'); // (each its own way)
    expect(x.B.nodes.get('NB')?.name).toBe('mine');
    expect(x.B.ros.get('R2')?.name).toBe('override');
    expect(x.A.ros.get('R2')?.name).toBe('override');
    expect(x.TA.ros.get('R2')?.name).toBe('override');
  });
});

describe('a subtree cached under grants from two issuers', () => {
  /** A and C both grant B scene S (inferred rule, open question Q4): B
   *  holds a share document for each; the one held first places S, so its
   *  home decides it, and the overlap is logged once. */
  it('two share documents; the first one held places the root; warned once', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const pairs: LoopbackPair[] = [];
    const link = (x: string, y: string) => {
      const lb = createLoopbackPair(x, y);
      pairs.push(lb);
      return lb;
    };
    const ab = link('A', 'B');
    const cb = link('C', 'B');
    const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [ab.a] });
    const c = createMeshPeer({ models: MODELS, identity: { peerId: 'C' }, transports: [cb.a] });
    const b = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'B' },
      transports: [ab.b, cb.b],
    });
    const flush = async () => {
      for (let i = 0; i < 12; i++) for (const p of pairs) await p.flush();
    };
    const open = (p: MeshPeer) => ({
      scenes: placed<Doc>(p, 'scene', { parent: sceneParent }),
      nodes: placed<Doc>(p, 'node', { parent: nodeParent }),
    });
    const A = open(a);
    const C = open(c);
    const B = open(b);
    for (const p of [a, c])
      p.collection('project').create({ id: 'P' });
    for (const X of [A, C]) {
      X.scenes.create({ id: 'S', project: 'P', name: 'S' });
      X.nodes.create({ id: 'N', scene: 'S', name: 'n' });
    }
    const scene = (grantee: string) => ({
      grantee,
      root: { rtype: 'scene', id: 'S' },
      types: ['scene', 'node'],
      rights: RUCD,
    });
    a.grants.grant(scene('B'));
    await flush();
    c.grants.grant(scene('B'));
    await flush();
    void b.subscribe({
      types: ['scene', 'node'],
      root: { rtype: 'scene', id: 'S' },
    });
    await flush();
    expect(B.nodes.get('N')).toBeTruthy();

    try {
      const shares = b.collection(SHARE_RTYPE);
      expect(shares.get(shareIdFor('A', 'S'))).toBeTruthy();
      expect(shares.get(shareIdFor('C', 'S'))).toBeTruthy();
      expect(b.tree.parentOf('S')?.id).toBe(shareIdFor('A', 'S'));
      expect(b['core'].homes.deciderFor(B.nodes, 'N')).toBe('A');
      expect(b['core'].homes.deciderFor(B.nodes, 'N')).toBe('A');
      const overlaps = warn.mock.calls.filter((args) =>
        String(args[0]).includes('scene:S')
      );
      expect(overlaps).toHaveLength(1);
      expect(String(overlaps[0][0])).toMatch(/shared by A and C; A decides/);
      // A withdraws: C's share places S now.
      a.grants.revoke(a.grants.list()[0].id);
      await flush();
      expect(shares.get(shareIdFor('A', 'S'))).toBeUndefined();
      expect(b.tree.parentOf('S')?.id).toBe(shareIdFor('C', 'S'));
      expect(b['core'].homes.deciderFor(B.nodes, 'N')).toBe('C');
    } finally {
      warn.mockRestore();
    }
  });
});
