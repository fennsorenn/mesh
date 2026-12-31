/**
 * Mesh-native undo/redo. Committed writes are logged per-peer; undo re-emits
 * the inverse as a fresh committed write, so propagation/persistence/LWW fall
 * out of the normal write path. Preview writes are never logged (the commit is
 * the action boundary). Guarded policy (default) skips an inverse on a doc a
 * collaborator changed since. See dev-notes/plans/mesh-native-undo.md.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { Collection } from '../src/collection.js';
import type { MeshTransport } from '../src/transport.js';
import { home, homeParent, RUCD, placed, placedModels } from './grantShapes.js';
import { colOf, declare } from './declare.js';

const MODELS = placedModels({
  node: {},
  beh: {},
  guarded: {
    validate: () => {
      throw new Error('nope');
    },
  },
});

interface Node {
  id: string;
  name: string;
  val?: number;
  [k: string]: unknown;
}

/** A peer that decides its own writes (no home in the chain, no upstream),
 *  no transport — committed local writes resolve inline. */
function solo(undo?: { depth?: number; policy?: 'guarded' | 'naive' }) {
  const p = createMeshPeer({ models: MODELS, identity: { peerId: 'S' }, undo });
  const nodes = colOf<Node>(p, 'node');
  return { p, nodes };
}

describe('mesh undo/redo — core matrix (decided locally)', () => {
  it('create → undo removes; redo re-creates', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: false });

    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toBeUndefined();
    expect(p.undoStatus()).toEqual({ canUndo: false, canRedo: true });

    expect(p.redo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: false });
  });

  it('modify → undo restores the prior committed doc', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    nodes.update('n1', { name: 'b' });
    expect(nodes.get('n1')?.name).toBe('b');

    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });

    expect(p.redo()).toBe(true);
    expect(nodes.get('n1')?.name).toBe('b');
  });

  it('remove → undo re-upserts the removed doc', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a', val: 7 });
    nodes.remove('n1');
    expect(nodes.get('n1')).toBeUndefined();

    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a', val: 7 });

    expect(p.redo()).toBe(true);
    expect(nodes.get('n1')).toBeUndefined();
  });

  it('undoes a multi-step history in LIFO order', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    nodes.update('n1', { name: 'b' });
    nodes.update('n1', { name: 'c' });
    expect(nodes.get('n1')?.name).toBe('c');
    p.undo();
    expect(nodes.get('n1')?.name).toBe('b');
    p.undo();
    expect(nodes.get('n1')?.name).toBe('a');
    p.undo();
    expect(nodes.get('n1')).toBeUndefined();
    expect(p.canUndo()).toBe(false);
  });

  it('preview / ephemeral writes are never logged', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    // A drag stream: many preview writes, no commit.
    nodes.set('n1', 'val', 1, { channel: 'preview' });
    nodes.set('n1', 'val', 2, { channel: 'preview' });
    nodes.set('n1', 'val', 3, { channel: 'preview' });
    // Only the create is on the stack — undo removes the node outright.
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toBeUndefined();
    expect(p.canUndo()).toBe(false);
  });

  it('a new committed write clears the redo stack', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'a', name: 'a' });
    nodes.create({ id: 'b', name: 'b' });
    p.undo(); // undo b → redo has b
    expect(p.canRedo()).toBe(true);
    nodes.create({ id: 'c', name: 'c' }); // new future invalidates redo
    expect(p.canRedo()).toBe(false);
    expect(nodes.get('b')).toBeUndefined();
  });

  it('caps the undo stack at the configured depth', () => {
    const { p, nodes } = solo({ depth: 2 });
    nodes.create({ id: 'a', name: 'a' });
    nodes.create({ id: 'b', name: 'b' });
    nodes.create({ id: 'c', name: 'c' }); // pushes 'a' out
    expect(p.undo()).toBe(true); // c
    expect(p.undo()).toBe(true); // b
    expect(p.undo()).toBe(false); // a's create was dropped
    expect(nodes.get('a')).toEqual({ id: 'a', name: 'a' });
    expect(nodes.get('b')).toBeUndefined();
    expect(nodes.get('c')).toBeUndefined();
  });

  it('undo()/redo() return false with nothing to do', () => {
    const { p } = solo();
    expect(p.undo()).toBe(false);
    expect(p.redo()).toBe(false);
  });

  it('clearUndoHistory drops both stacks', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    p.undo();
    expect(p.canRedo()).toBe(true);
    p.clearUndoHistory();
    expect(p.undoStatus()).toEqual({ canUndo: false, canRedo: false });
  });

  it('onUndoChange fires on every stack transition', () => {
    const { p, nodes } = solo();
    const seen: { canUndo: boolean; canRedo: boolean }[] = [];
    p.onUndoChange((s) => seen.push(s));
    nodes.create({ id: 'n1', name: 'a' });
    expect(seen.at(-1)).toEqual({ canUndo: true, canRedo: false });
    p.undo();
    expect(seen.at(-1)).toEqual({ canUndo: false, canRedo: true });
    p.redo();
    expect(seen.at(-1)).toEqual({ canUndo: true, canRedo: false });
  });
});

describe('mesh undo/redo — concurrency policy', () => {
  it('guarded (default) skips an inverse when the doc changed since', () => {
    const { p, nodes } = solo(); // guarded default
    nodes.create({ id: 'n1', name: 'a' });
    // Someone else lands a newer committed value (simulated via a hydrate put
    // with a fresh stamp — not part of this peer's undo-log).
    nodes.put({ id: 'n1', name: 'ext' }, { v: p.clock.tick() });
    expect(nodes.get('n1')?.name).toBe('ext');

    // Guarded: the create's logged `after` no longer matches → skip, consume.
    expect(p.undo()).toBe(false);
    expect(nodes.get('n1')?.name).toBe('ext');
    expect(p.canUndo()).toBe(false);
  });

  it('naive applies the inverse regardless (last-writer-wins)', () => {
    const { p, nodes } = solo({ policy: 'naive' });
    nodes.create({ id: 'n1', name: 'a' });
    nodes.put({ id: 'n1', name: 'ext' }, { v: p.clock.tick() });

    expect(p.undo()).toBe(true); // remove wins with a fresh stamp
    expect(nodes.get('n1')).toBeUndefined();
  });

  it('guarded redo is gated on the undone-to value', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    nodes.update('n1', { name: 'b' });
    p.undo(); // back to {name:'a'}
    // Concurrent edit lands before the redo.
    nodes.put({ id: 'n1', name: 'ext' }, { v: p.clock.tick() });
    expect(p.redo()).toBe(false); // current ≠ the value undo restored
    expect(nodes.get('n1')?.name).toBe('ext');
  });
});

// --- collaboration (loopback pair) -----------------------------------------

interface Rig {
  a: MeshPeer;
  b: MeshPeer;
  na: Collection<Node>;
  nb: Collection<Node>;
  flush: () => Promise<void>;
}

function pair(opts?: {
  policy?: 'guarded' | 'naive';
  validateA?: (data: unknown) => Node;
}): Rig {
  const lb = createLoopbackPair('A', 'B');
  const a = createMeshPeer({
    models: placedModels({ node: { validate: opts?.validateA } }),
    identity: { peerId: 'A' },
    transports: [lb.a],
    ackTimeoutMs: 60,
    undo: { policy: opts?.policy },
  });
  const b = createMeshPeer({
    models: placedModels({ node: {} }),
    identity: { peerId: 'B' },
    transports: [lb.b],
    ackTimeoutMs: 60,
    undo: { policy: opts?.policy },
  });
  const na = placed<Node>(a, 'node', { parent: homeParent('A') });
  const nb = placed<Node>(b, 'node', { parent: homeParent('A') });
  a.grants.grant({
    grantee: 'B',
    root: home('A'),
    types: ['node'],
    rights: RUCD,
  });
  return { a, b, na, nb, flush: lb.flush };
}

describe('mesh undo/redo — collaboration', () => {
  it('remote-authority write logs only once acked', async () => {
    const r = pair();
    // B subscribes so its writes fan home and it observes the acked state.
    await r.b.subscribe({ types: ['node'] });
    r.nb.create({ id: 'n1', name: 'a' });
    await r.flush();
    expect(r.b.canUndo()).toBe(true);
    expect(r.na.get('n1')).toEqual({ id: 'n1', name: 'a' });

    // Undo re-emits a remove to the authority.
    expect(r.b.undo()).toBe(true);
    await r.flush();
    expect(r.na.get('n1')).toBeUndefined();
    expect(r.nb.get('n1')).toBeUndefined();
  });

  it('a rejected optimistic write leaves no undo entry', async () => {
    // A rejects any name === 'bad'.
    const r = pair({
      validateA: (d) => {
        const n = d as Node;
        if (n.name === 'bad') throw new Error('nope');
        return n;
      },
    });
    r.nb.create({ id: 'n1', name: 'bad' });
    await r.flush();
    expect(r.b.canUndo()).toBe(false); // nacked → not logged
  });

  it('undo stacks are per-peer (A cannot undo B’s action)', async () => {
    const r = pair();
    await r.b.subscribe({ types: ['node'] });
    r.na.create({ id: 'a1', name: 'A-owned' });
    r.nb.create({ id: 'b1', name: 'B-owned' });
    await r.flush();

    // A undoes only its own action.
    expect(r.a.undo()).toBe(true);
    await r.flush();
    expect(r.na.get('a1')).toBeUndefined();
    expect(r.na.get('b1')).toEqual({ id: 'b1', name: 'B-owned' });
    expect(r.a.canUndo()).toBe(false);
    // B's action is still on B's stack.
    expect(r.b.canUndo()).toBe(true);
  });

  it('guarded undo no-ops when a collaborator changed the doc', async () => {
    const r = pair(); // guarded default
    await r.b.subscribe({ types: ['node'] });
    r.na.create({ id: 'n1', name: 'a' });
    await r.flush();
    // B (collaborator) edits the same doc.
    r.nb.update('n1', { name: 'b-edit' });
    await r.flush();
    expect(r.na.get('n1')?.name).toBe('b-edit');

    // A tries to undo its create — guarded skip (doc changed since).
    expect(r.a.undo()).toBe(false);
    expect(r.na.get('n1')?.name).toBe('b-edit');
  });
});

// --- batched actions --------------------------------------------------------

describe('mesh undo/redo — batch()', () => {
  it('groups several writes into one action, undone as a unit', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'parent', name: 'p' });
    nodes.create({ id: 'kid1', name: 'k1' });
    nodes.create({ id: 'kid2', name: 'k2' });

    // Delete a subtree: children first, then the parent.
    p.batch(() => {
      nodes.remove('kid1');
      nodes.remove('kid2');
      nodes.remove('parent');
    });
    expect(nodes.get('parent')).toBeUndefined();
    expect(nodes.get('kid1')).toBeUndefined();

    // ONE undo brings the whole subtree back.
    expect(p.undo()).toBe(true);
    expect(nodes.get('parent')).toEqual({ id: 'parent', name: 'p' });
    expect(nodes.get('kid1')).toEqual({ id: 'kid1', name: 'k1' });
    expect(nodes.get('kid2')).toEqual({ id: 'kid2', name: 'k2' });

    // The three creates before it are still separate actions.
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: true });

    expect(p.redo()).toBe(true);
    expect(nodes.get('parent')).toBeUndefined();
    expect(nodes.get('kid1')).toBeUndefined();
    expect(nodes.get('kid2')).toBeUndefined();
  });

  it('undoes a mixed batch (reparent children, then remove the parent)', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'p1', name: 'p', parentId: null });
    nodes.create({ id: 'c1', name: 'c', parentId: 'p1' });

    p.batch(() => {
      nodes.set('c1', 'parentId', null); // keep the child, detach it
      nodes.remove('p1');
    });
    expect(nodes.get('c1')?.parentId).toBeNull();
    expect(nodes.get('p1')).toBeUndefined();

    expect(p.undo()).toBe(true);
    expect(nodes.get('p1')).toEqual({ id: 'p1', name: 'p', parentId: null });
    expect(nodes.get('c1')?.parentId).toBe('p1');
  });

  it('restores the parent before its children (inverse runs in reverse)', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'root', name: 'r' });
    nodes.create({ id: 'leaf', name: 'l', parentId: 'root' });

    const order: string[] = [];
    nodes.observe('**', (c) => {
      if (c.op === 'upsert') order.push(c.id);
    });

    p.batch(() => {
      nodes.remove('leaf');
      nodes.remove('root');
    });
    p.undo();

    expect(order).toEqual(['root', 'leaf']);
  });

  it('nested batches join the outer action', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'a', name: 'a' });

    p.batch(() => {
      nodes.update('a', { name: 'b' });
      p.batch(() => nodes.update('a', { val: 1 }));
    });

    expect(p.undo()).toBe(true);
    expect(nodes.get('a')).toEqual({ id: 'a', name: 'a' });
  });

  it('a batch of one behaves exactly like an ungrouped write', () => {
    const { p, nodes } = solo();
    p.batch(() => nodes.create({ id: 'a', name: 'a' }));

    expect(p.undo()).toBe(true);
    expect(nodes.get('a')).toBeUndefined();
    expect(p.redo()).toBe(true);
    expect(nodes.get('a')).toEqual({ id: 'a', name: 'a' });
  });

  it('leaves no action behind when every write in the batch is rejected', async () => {
    const { p, nodes } = solo();
    const guarded = colOf<Node>(p, 'guarded');
    nodes.create({ id: 'keep', name: 'k' }); // an earlier, unrelated action

    const outcome = await p.batch(() => guarded.create({ id: 'x', name: 'x' }))
      .ack;

    expect(outcome.status).toBe('rejected');
    // The batch contributed nothing, so undo still points at the create.
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    expect(p.undo()).toBe(true);
    expect(nodes.get('keep')).toBeUndefined();
    expect(p.undoStatus()).toEqual({ canUndo: false, canRedo: true });
  });

  it('groups across async acks from a remote authority', async () => {
    const r = pair();
    await r.b.subscribe({ types: ['node'] });
    r.na.create({ id: 'n1', name: 'a' });
    r.na.create({ id: 'n2', name: 'b' });
    await r.flush();

    // B authors both removes in one batch; the entries are only logged when
    // A's acks come back, well after the batch closed.
    r.b.batch(() => {
      r.nb.remove('n1');
      r.nb.remove('n2');
    });
    await r.flush();

    expect(r.b.undoStatus().canUndo).toBe(true);
    expect(r.b.undo()).toBe(true);
    await r.flush();

    expect(r.na.get('n1')).toEqual({ id: 'n1', name: 'a' });
    expect(r.na.get('n2')).toEqual({ id: 'n2', name: 'b' });
    expect(r.b.undoStatus()).toEqual({ canUndo: false, canRedo: true });
  });
});

describe('mesh undo/redo — the undo:false opt-out', () => {
  /**
   * Some committed writes are not document edits: transport controls change
   * what the user is LOOKING AT, not what the document says. Without an opt-out
   * every retained committed write is logged, so pressing Play would make the
   * next Ctrl+Z un-pause instead of undoing the user's last real edit.
   *
   * The opt-out suppresses the undo ENTRY only. Everything else about the write
   * is unchanged — it applies, replicates, persists and acks like any other.
   */
  it('a committed write with undo:false logs no entry', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' }, { undo: false });

    // Applied...
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });
    // ...but nothing to undo.
    expect(p.undoStatus()).toEqual({ canUndo: false, canRedo: false });
  });

  it('undo takes the last LOGGED write, stepping over the opted-out one', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' }); // logged
    nodes.update('n1', { val: 1 }, { undo: false }); // not logged
    nodes.update('n1', { name: 'b' }); // logged

    expect(p.undo()).toBe(true);
    // name reverted; the opted-out value stays, because it was never an action
    // and so nothing restores or removes it.
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a', val: 1 });
  });

  it('an opted-out write blocks an undo only on the field it wrote', () => {
    // The guard compares values, so it can't tell "a collaborator changed
    // this" from "a non-undoable write changed this", but it looks only at
    // the fields the action wrote.
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    nodes.update('n1', { name: 'b' });
    nodes.update('n1', { val: 1 }, { undo: false });
    expect(p.undo()).toBe(true); // name → 'a', val stays
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a', val: 1 });
    nodes.update('n1', { name: 'c' }, { undo: false });
    expect(p.undo()).toBe(false); // the create wrote `name`, too
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'c', val: 1 });
  });

  it('under the naive policy the same undo goes through', () => {
    const { p, nodes } = solo({ policy: 'naive' });
    nodes.create({ id: 'n1', name: 'a' });
    nodes.update('n1', { name: 'c' }, { undo: false });
    nodes.update('n1', { name: 'b' });

    expect(p.undo()).toBe(true);
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toBeUndefined();
  });

  it('applies to every write method', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' }, { undo: false });
    nodes.update('n1', { name: 'b' }, { undo: false });
    nodes.set('n1', 'val', 3, { undo: false });
    nodes.remove('n1', { undo: false });
    expect(p.undoStatus()).toEqual({ canUndo: false, canRedo: false });
  });

  it('defaults to logging — omitting the option changes nothing', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' }, {});
    nodes.set('n1', 'val', 3, { channel: 'committed' });
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });
  });

  it('an opted-out write still lands on other peers', async () => {
    // The point of the opt-out is undo, not visibility: a Play pressed in one
    // tab has to reach the others.
    const r = pair();
    await r.b.subscribe({ types: ['node'] });
    r.na.create({ id: 'n1', name: 'a' }, { undo: false });
    await r.flush();

    expect(r.nb.get('n1')).toEqual({ id: 'n1', name: 'a' });
    expect(r.a.undoStatus().canUndo).toBe(false);
  });
});

describe('undo of a subtree removal', () => {
  it('removes a node and its cross-type dependents as one undoable action', async () => {
    const lb = createLoopbackPair('S', 'T');
    const s = createMeshPeer({ models: MODELS, identity: { peerId: 'S' }, transports: [lb.a] });
    const t = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'T' },
      transports: [lb.b],
    });
    type D = { id: string; parentId?: string | null; nodeId?: string };
    const nodeParent = (d: D) =>
      d.parentId ? { rtype: 'node', id: d.parentId } : home('S');
    const behParent = (d: D) =>
      d.nodeId ? { rtype: 'node', id: d.nodeId } : null;
    const sn = placed<D>(s, 'node', { parent: nodeParent });
    const sb = placed<D>(s, 'beh', { parent: behParent });
    const tn = placed<D>(t, 'node', { parent: nodeParent });
    const tb = placed<D>(t, 'beh', { parent: behParent });
    const all = (rtype: string) => ({ types: [rtype] });
    s.grants.grant({
      grantee: 'T',
      root: home('S'),
      types: ['beh', 'guarded', 'node'],
      rights: RUCD,
    });
    await t.subscribe(all('node'));
    await t.subscribe(all('beh'));

    tn.create({ id: 'root', parentId: null });
    tn.create({ id: 'child', parentId: 'root' });
    tb.create({ id: 'b1', nodeId: 'child' });
    tb.create({ id: 'b2', nodeId: 'root' });
    await lb.flush();

    expect((await tn.remove('root').ack).status).toBe('acked');
    await lb.flush();
    for (const id of ['root', 'child']) expect(sn.get(id)).toBeUndefined();
    for (const id of ['b1', 'b2']) expect(sb.get(id)).toBeUndefined();

    // One undo restores the whole tree.
    expect(t.undo()).toBe(true);
    await lb.flush();
    expect(sn.get('root')).toBeDefined();
    expect(sn.get('child')?.parentId).toBe('root');
    expect(sb.get('b1')?.nodeId).toBe('child');
    expect(sb.get('b2')?.nodeId).toBe('root');
  });

});

describe('mesh undo/redo — recorded steps', () => {
  it('a step joins its batch: undo runs it after the inverses, redo before', () => {
    const { p, nodes } = solo();
    const log: string[] = [];
    p.batch(() => {
      p.recordUndoStep({
        undo: () => log.push(`undo:${nodes.get('n1') ? 'has' : 'gone'}`),
        redo: () => log.push(`redo:${nodes.get('n1') ? 'has' : 'gone'}`),
      });
      nodes.create({ id: 'n1', name: 'a' });
    });
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toBeUndefined();
    expect(p.redo()).toBe(true);
    expect(nodes.get('n1')?.name).toBe('a');
    // Reverse order on undo (the write's inverse first), forward on redo.
    expect(log).toEqual(['undo:gone', 'redo:gone']);
  });

  it('a step alone is an action; the guarded policy never blocks it', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    let undone = 0;
    p.recordUndoStep({ undo: () => undone++, redo: () => undone-- });
    expect(p.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    expect(p.undo()).toBe(true);
    expect(undone).toBe(1);
    expect(nodes.get('n1')).toBeDefined();
    expect(p.redo()).toBe(true);
    expect(undone).toBe(0);
  });
});

describe('mesh undo/redo — field by field', () => {
  /** Two tabs of S that may do everything. */
  async function tabs() {
    const la = createLoopbackPair('S', 'S#a');
    const lb = createLoopbackPair('S', 'S#b');
    const models = declare({ node: { parents: ['home', 'node'] } });
    const open = (peerId: string, transports: MeshTransport[]) =>
      createMeshPeer({ identity: { peerId }, models, transports });
    const s = open('S', [la.a, lb.a]);
    const a = open('S#a', [la.b]);
    const b = open('S#b', [lb.b]);
    const [sn, an, bn] = [s, a, b].map((p) => colOf<Node>(p, 'node'));
    s.grants.grant({
      grantee: 'S',
      root: home('S'),
      types: ['node'],
      rights: RUCD,
    });
    const flush = async () => {
      for (let i = 0; i < 6; i++) {
        await la.flush();
        await lb.flush();
      }
    };
    await flush();
    void a.subscribe({ types: ['node'] });
    void b.subscribe({ types: ['node'] });
    sn.create({ id: 'n1', name: 'a', pos: { x: 1, y: 1 } });
    await flush();
    const all = (want: object | undefined) => {
      for (const c of [sn, an, bn]) expect(c.get('n1')).toEqual(want);
    };
    return { s, a, b, sn, an, bn, la, lb, flush, all };
  }

  it('undoes its own fields and leaves what others wrote beside them', async () => {
    const t = await tabs();
    t.an.update('n1', { name: 'mine', pos: { x: 5 } });
    await t.flush();
    t.bn.update('n1', { val: 9, pos: { y: 7 } });
    await t.flush();
    expect(t.a.undo()).toBe(true);
    await t.flush();
    t.all({ id: 'n1', name: 'a', val: 9, pos: { x: 1, y: 7 } });
    expect(t.a.redo()).toBe(true);
    await t.flush();
    t.all({ id: 'n1', name: 'mine', val: 9, pos: { x: 5, y: 7 } });
    t.bn.set('n1', 'pos.x', 6);
    await t.flush();
    expect(t.a.undo()).toBe(false); // one of its fields changed: none of it
    await t.flush();
    t.all({ id: 'n1', name: 'mine', val: 9, pos: { x: 6, y: 7 } });
  });

  it('takes a field it added away again, everywhere, for good', async () => {
    const t = await tabs();
    t.an.update('n1', { val: 1, extra: { deep: true } });
    await t.flush();
    t.lb.disconnect();
    const stale = t.sn.replica.stampAt('n1', 'val')!;
    expect(t.a.undo()).toBe(true);
    await t.flush();
    const plain = { id: 'n1', name: 'a', pos: { x: 1, y: 1 } };
    expect(t.sn.get('n1')).toEqual(plain);
    expect(Object.keys(t.sn.get('n1')!)).not.toContain('val');
    // b missed it: the snapshot tells it the field is gone.
    expect(t.bn.get('n1')).toHaveProperty('val', 1);
    t.lb.connect();
    for (let i = 0; i < 20 && 'val' in t.bn.get('n1')!; i++) {
      await t.flush();
      await new Promise((r) => setTimeout(r, 5));
    }
    t.all(plain);
    // An older write of it that arrives late loses.
    for (const c of [t.sn, t.bn])
      expect(
        c.replica.patch('n1', 'val', 2, stale, {
          origin: 'x',
          channel: 'committed',
        })
      ).toBeNull();
    // A replace that is older than the removal doesn't bring it back.
    t.sn.replica.upsert(
      'n1',
      { id: 'n1', name: 'r', val: 3 },
      { ...stale, c: stale.c + 1 },
      { origin: 'x', channel: 'committed' }
    );
    expect(t.sn.get('n1')).not.toHaveProperty('val');
    t.a.redo();
    await t.flush();
    expect(t.bn.get('n1')).toMatchObject({ val: 1, extra: { deep: true } });
  });

  it('is checked as one write: a rule across fields holds', async () => {
    const p = createMeshPeer({
      identity: { peerId: 'S' },
      models: declare({
        span: {
          validate: (d) => {
            const s = d as { id: string; from: number; to: number };
            if (s.from >= s.to) throw new Error('disordered');
            return s;
          },
        },
      }),
    });
    const c = colOf<{ id: string; from: number; to: number }>(p, 'span');
    c.create({ id: 'x', from: 1, to: 2 });
    c.update('x', { from: 5, to: 6 });
    p.undo();
    expect(c.get('x')).toEqual({ id: 'x', from: 1, to: 2 });
    p.redo();
    expect(c.get('x')).toEqual({ id: 'x', from: 5, to: 6 });
  });

  it('several writes of one action to one document', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a' });
    p.batch(() => {
      nodes.set('n1', 'name', 'b');
      nodes.set('n1', '', { id: 'n1', name: 'c', val: 2 });
      nodes.set('n1', 'name', 'd');
    });
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'a' });
    expect(p.redo()).toBe(true);
    expect(nodes.get('n1')).toEqual({ id: 'n1', name: 'd', val: 2 });
  });

  it('a key with a dot in it survives', () => {
    const { p, nodes } = solo();
    nodes.create({ id: 'n1', name: 'a', by: { 'a.b': 1, c: 1 } });
    nodes.set('n1', 'by', { 'a.b': 2, c: 1 });
    expect(p.undo()).toBe(true);
    expect(nodes.get('n1')?.by).toEqual({ 'a.b': 1, c: 1 });
  });

  it('a create stays when others put documents below it', async () => {
    const t = await tabs();
    const under = { parent: { rtype: 'node', id: 'mine' } };
    t.an.create({ id: 'mine', name: 'm' });
    t.an.create({ id: 'child', name: 'c' }, under);
    t.a.clearUndoHistory();
    const create = async (id: string) => {
      t.an.create({ id, name: id }, { parent: { rtype: 'node', id: 'n1' } });
      await t.flush();
    };
    await create('k1');
    expect(t.a.undo()).toBe(true); // nobody's below it
    await create('k2');
    t.bn.create({ id: 'theirs', name: 't' }, { parent: { rtype: 'node', id: 'k2' } });
    await t.flush();
    expect(t.a.undo()).toBe(false);
    await t.flush();
    expect(t.sn.get('k1')).toBeUndefined();
    expect(t.sn.get('k2')).toBeDefined();
    expect(t.sn.get('theirs')).toBeDefined();
  });
});
