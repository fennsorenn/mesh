/**
 * Multi-document writes as one message (`tx`, see wire.ts TxMsg). What one
 * `batch` issues — a subtree delete, a paste, a multi-select edit — travels
 * as ONE tx per recipient. The receiver checks every op before it applies
 * any, then applies it in order and notifies observers once it is all in. One refused op refuses the set.
 * More on who decides a set (its home): homeDecides.test.ts.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { WriteOutcome } from '../src/collection.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage, OpEnvelope } from '../src/wire.js';
import { home, placed, placedModels } from './grantShapes.js';

const MODELS = placedModels({ doc: {} });

interface Doc {
  id: string;
  p?: string;
  name?: string;
  n?: number;
  [k: string]: unknown;
}

const ALL = { read: true, update: true, create: true, delete: true };
/** Everything under the grantee's own home (a server's grant to its tabs). */
const everything = (grantee: string) => ({
  grantee,
  root: home(grantee),
  types: ['doc'],
  rights: ALL,
});
const subAll = { types: ['doc'] };
/** Top-level documents hang off S's home. */
const parent = (d: Doc) => (d.p ? { rtype: 'doc', id: d.p } : home('S'));

/** The deciding peer's rule: 'bad' is refused, names are trimmed. */
const rule = (doc: unknown): Doc => {
  const d = doc as Doc;
  if (d.name === 'bad') throw new Error('bad name');
  return typeof d.name === 'string' ? { ...d, name: d.name.trim() } : d;
};

/** Records what arrives at the wrapped side; `drop` hides a message. */
function recording(
  t: MeshTransport,
  log: MeshMessage[],
  drop?: (m: MeshMessage) => boolean
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          log.push(msg);
          if (!drop?.(msg)) h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

const kinds = (log: MeshMessage[]) =>
  log.filter((m) => m.t === 'op' || m.t === 'tx').map((m) => m.t);

/** Server S with two tabs. S decides; every peer reads everything. */
async function star() {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const sa = link('S', 'S#a');
  const sb = link('S', 'S#b');
  const atS: MeshMessage[] = [];
  const atA: MeshMessage[] = [];
  const atB: MeshMessage[] = [];
  const s: MeshPeer = createMeshPeer({
    models: placedModels({ doc: { validate: rule } }),
    identity: { peerId: 'S' },
    transports: [recording(sa.a, atS), recording(sb.a, atS)],
    ackTimeoutMs: 500,
  });
  const a = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S#a' },
    transports: [recording(sa.b, atA)],
    ackTimeoutMs: 500,
  });
  const b = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S#b' },
    transports: [recording(sb.b, atB)],
    ackTimeoutMs: 500,
  });
  const sDocs = placed<Doc>(s, 'doc', { parent });
  const aDocs = placed<Doc>(a, 'doc', { parent });
  const bDocs = placed<Doc>(b, 'doc', { parent });
  s.grants.grant(everything('S'));
  const flush = async () => {
    for (let i = 0; i < 8; i++) for (const p of pairs) await p.flush();
  };
  await flush();
  void a.subscribe(subAll);
  void b.subscribe(subAll);
  await flush();
  atS.length = 0;
  atB.length = 0;
  return { s, a, b, sDocs, aDocs, bDocs, atS, atA, atB, flush, pairs };
}

async function settle(
  handles: { ack: Promise<WriteOutcome> }[],
  flush: () => Promise<void>
): Promise<WriteOutcome[]> {
  const all = Promise.all(handles.map((h) => h.ack));
  await flush();
  return all;
}

describe('tx: a batch travels as one message', () => {
  it('reaches the server as ONE tx and is relayed to the other tab as one', async () => {
    const t = await star();
    const out = await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c1', p: 'r', name: 'one' }),
        t.aDocs.create({ id: 'c2', p: 'r', name: 'two' }),
      ]),
      t.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked', 'acked']);
    expect(kinds(t.atS)).toEqual(['tx']);
    expect(kinds(t.atB)).toEqual(['tx']);
    expect(t.bDocs.children('r').map((d) => d.id)).toEqual(['c1', 'c2']);
  });

  it('a write outside a batch still travels alone', async () => {
    const t = await star();
    await settle([t.aDocs.create({ id: 'x', name: 'x' })], t.flush);
    expect(kinds(t.atS)).toEqual(['op']);
  });

  it('observers on a receiver see the whole set at once, never half of it', async () => {
    const t = await star();
    const seen: number[] = [];
    t.bDocs.observe('**', () => seen.push(t.bDocs.all().length));
    await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c1', p: 'r', name: 'one' }),
        t.aDocs.create({ id: 'c2', p: 'r', name: 'two' }),
      ]),
      t.flush
    );
    expect(seen).toEqual([3, 3, 3]);
  });

  it('one refused op refuses the whole set, everywhere', async () => {
    const t = await star();
    await settle([t.aDocs.create({ id: 'keep', name: 'kept' })], t.flush);
    t.atB.length = 0;
    const sSaw: string[] = [];
    t.sDocs.observe('**', (c) => sSaw.push(`${c.op}:${c.id}`));
    const out = await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'n1', name: 'fine' }),
        t.aDocs.update('keep', { name: 'changed' }),
        t.aDocs.create({ id: 'n2', name: 'bad' }),
      ]),
      t.flush
    );
    expect(out.map((o) => o.status)).toEqual([
      'rejected',
      'rejected',
      'rejected',
    ]);
    expect(
      out.every((o) => o.status === 'rejected' && o.reason === 'bad name')
    ).toBe(true);
    expect(sSaw).toEqual([]);
    for (const docs of [t.sDocs, t.aDocs, t.bDocs]) {
      expect(docs.get('n1')).toBeUndefined();
      expect(docs.get('n2')).toBeUndefined();
      expect(docs.get('keep')?.name).toBe('kept');
    }
    // Nothing reached the other tab, and the writer's action never landed.
    expect(kinds(t.atB)).toEqual([]);
    expect(t.a.canUndo()).toBe(true); // only the earlier create
    t.a.undo();
    await t.flush();
    expect(t.sDocs.get('keep')).toBeUndefined();
  });

  it('checks each op against what the ops before it leave behind', async () => {
    const t = await star();
    const out = await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'd', name: 'first' }),
        // A field edit of the doc the set just created: checked on the
        // composed document, so the rule still sees — and refuses — it.
        t.aDocs.set('d', 'name', 'bad'),
      ]),
      t.flush
    );
    expect(out.map((o) => o.status)).toEqual(['rejected', 'rejected']);
    expect(t.sDocs.get('d')).toBeUndefined();

    const ok = await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'e', name: 'first' }),
        t.aDocs.update('e', { n: 2 }),
        t.aDocs.set('e', 'name', '  second  '),
      ]),
      t.flush
    );
    // (A correction is the deciding peer's own, newer write; one in the
    // middle of a set would win over the ops after it on the same document,
    // as it does when the ops come one by one.)
    expect(ok.map((o) => o.status)).toEqual(['acked', 'acked', 'corrected']);
    for (const docs of [t.sDocs, t.aDocs, t.bDocs])
      expect(docs.get('e')).toEqual({ id: 'e', name: 'second', n: 2 });
  });

  it('applies in order: a subtree delete removes children before the root', async () => {
    const t = await star();
    await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c', p: 'r', name: 'child' }),
        t.aDocs.create({ id: 'g', p: 'c', name: 'grandchild' }),
      ]),
      t.flush
    );
    const order: string[] = [];
    t.sDocs.onCommitted((c) => order.push(`${c.op}:${c.id}`));
    t.atS.length = 0;
    t.atB.length = 0;
    const out = await settle([t.aDocs.remove('r')], t.flush);
    expect(out.every((o) => o.status === 'acked')).toBe(true);
    expect(kinds(t.atS)).toEqual(['op']); // the home expands it
    expect(kinds(t.atB)).toEqual(['tx']);
    expect(order).toEqual(['remove:g', 'remove:c', 'remove:r']);
    expect(t.bDocs.all()).toEqual([]);
  });

  it('undo of a removal is one action and comes back as one tx', async () => {
    const t = await star();
    await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c', p: 'r', name: 'child' }),
      ]),
      t.flush
    );
    await settle([t.aDocs.remove('r')], t.flush);
    t.atS.length = 0;
    t.atB.length = 0;
    expect(t.a.undo()).toBe(true);
    await t.flush();
    expect(kinds(t.atS)).toEqual(['op']);
    expect(kinds(t.atB)).toEqual(['tx']);
    for (const docs of [t.sDocs, t.bDocs])
      expect(docs.children('r').map((d) => d.id)).toEqual(['c']);
    // The next undo takes the whole create back too.
    expect(t.a.undo()).toBe(true);
    await t.flush();
    expect(t.sDocs.all()).toEqual([]);
  });

  it('a late subscriber gets everything an accepted tx wrote', async () => {
    const t = await star();
    await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c', p: 'r', name: 'child' }),
      ]),
      t.flush
    );
    const lb = createLoopbackPair('S', 'S#late');
    t.pairs.push(lb);
    t.s.addTransport(lb.a);
    const late = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S#late' },
      transports: [lb.b],
    });
    const lateDocs = placed<Doc>(late, 'doc', { parent });
    await t.flush();
    void late.subscribe(subAll);
    await t.flush();
    expect(lateDocs.children('r').map((d) => d.id)).toEqual(['c']);
  });
});

describe('tx: checks see the earlier ops of the set (ValidateContext.store)', () => {
  /** S refuses a child whose parent it doesn't hold, the way a server check
   *  looks up another document; it reads the parent from `ctx.store`, which
   *  inside a tx shows the set's earlier ops. */
  async function guarded() {
    const lb = createLoopbackPair('S', 'S#a');
    const seen: (Doc | undefined)[] = [];
    const s = createMeshPeer({
      models: placedModels({
        doc: {
          validate: (doc, ctx) => {
            const d = doc as Doc;
            if (!d.p) return d;
            const there = ctx.store.get<Doc>('doc', d.p);
            seen.push(there);
            if (!there) throw new Error(`parent ${d.p} not found`);
            return d;
          },
        },
      }),
      identity: { peerId: 'S' },
      transports: [lb.a],
      ackTimeoutMs: 500,
    });
    const a = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S#a' },
      transports: [lb.b],
      ackTimeoutMs: 500,
    });
    const sDocs = placed<Doc>(s, 'doc', { parent });
    const aDocs = placed<Doc>(a, 'doc', { parent });
    s.grants.grant(everything('S'));
    const flush = async () => {
      for (let i = 0; i < 8; i++) await lb.flush();
    };
    await flush();
    void a.subscribe(subAll);
    await flush();
    return { s, a, sDocs, aDocs, seen, flush };
  }

  it('a child whose parent an earlier op creates is accepted', async () => {
    const t = await guarded();
    const out = await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'r', name: 'root' }),
        t.aDocs.create({ id: 'c', p: 'r', name: 'child' }),
      ]),
      t.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked']);
    expect(t.seen[0]).toEqual({ id: 'r', name: 'root' });
    expect(t.sDocs.get('c')).toBeDefined();
  });

  it('a child whose parent an earlier op removes is refused, with the set', async () => {
    const t = await guarded();
    await settle([t.aDocs.create({ id: 'r', name: 'root' })], t.flush);
    const out = await settle(
      t.a.batch(() => [
        t.aDocs.remove('r'),
        t.aDocs.create({ id: 'c', p: 'r', name: 'child' }),
      ]),
      t.flush
    );
    expect(out.every((o) => o.status === 'rejected')).toBe(true);
    // The mesh refuses it for where it sits; the type's check never runs.
    expect(out[1]).toMatchObject({
      reason: expect.stringMatching(/^parent-removed/),
    });
    expect(t.seen).toEqual([]);
    expect(t.sDocs.get('r')).toBeDefined();
  });

  it('outside a tx the view is the committed replica', async () => {
    const t = await guarded();
    await settle([t.aDocs.create({ id: 'r', name: 'root' })], t.flush);
    await settle([t.aDocs.create({ id: 'c', p: 'r', name: 'child' })], t.flush);
    await settle(
      t.a.batch(() => [
        t.aDocs.create({ id: 'x', name: 'other' }),
        t.aDocs.create({ id: 'd', p: 'r', name: 'second' }),
      ]),
      t.flush
    );
    expect(t.seen).toEqual([
      { id: 'r', name: 'root' },
      { id: 'r', name: 'root' },
    ]);
    expect(t.s.store().get('doc', 'd')).toEqual({
      id: 'd',
      p: 'r',
      name: 'second',
    });
    expect(t.s.store().descendants('r', 'doc').sort()).toEqual(['c', 'd']);
  });
});

describe('tx: three hops (a space shared one way)', () => {
  /** S1 holds the documents and grants S2 everything under `space`; S2's tab
   *  writes through S2, which passes the set on to S1. */
  async function shared() {
    const pairs: LoopbackPair[] = [];
    const link = (x: string, y: string) => {
      const lb = createLoopbackPair(x, y);
      pairs.push(lb);
      return lb;
    };
    const s1s2 = link('S1', 'S2');
    const s2t = link('S2', 'S2#t');
    const atS1: MeshMessage[] = [];
    const s1 = createMeshPeer({
      models: placedModels({ doc: { validate: rule } }),
      identity: { peerId: 'S1' },
      transports: [recording(s1s2.a, atS1)],
      ackTimeoutMs: 500,
    });
    const s2 = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S2' },
      transports: [s1s2.b, s2t.a],
      ackTimeoutMs: 500,
    });
    const t = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S2#t' },
      transports: [s2t.b],
      ackTimeoutMs: 500,
    });
    // The space hangs off S1's home: S1 decides it, wherever it is written.
    const s1Parent = (d: Doc) => (d.p ? { rtype: 'doc', id: d.p } : home('S1'));
    const s1Docs = placed<Doc>(s1, 'doc', { parent: s1Parent });
    const s2Docs = placed<Doc>(s2, 'doc', { parent: s1Parent });
    const tDocs = placed<Doc>(t, 'doc', { parent: s1Parent });
    s1Docs.create({ id: 'space', name: 'space' });
    s1Docs.create({ id: 'old', p: 'space', name: 'old' });
    s1.grants.grant({
      grantee: 'S2',
      root: { rtype: 'doc', id: 'space' },
      types: ['doc'],
      rights: ALL,
    });
    s2.grants.grant(everything('S2'));
    const flush = async () => {
      for (let i = 0; i < 10; i++) for (const p of pairs) await p.flush();
    };
    await flush();
    void s2.subscribe({ types: ['doc'], root: { rtype: 'doc', id: 'space' } });
    await flush();
    void t.subscribe(subAll);
    await flush();
    atS1.length = 0;
    return { s1, s2, t, s1Docs, s2Docs, tDocs, atS1, flush };
  }

  it('the forwarder passes the set on as one tx; every op is acked', async () => {
    const x = await shared();
    const out = await settle(
      x.t.batch(() => [
        x.tDocs.create({ id: 'n1', p: 'space', name: 'one' }),
        x.tDocs.create({ id: 'n2', p: 'n1', name: 'two' }),
        x.tDocs.remove('old'),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['acked', 'acked', 'acked']);
    expect(kinds(x.atS1)).toEqual(['tx']);
    expect(x.s1Docs.get('n2')?.p).toBe('n1');
    expect(x.s1Docs.get('old')).toBeUndefined();
  });

  it('the deciding peer refuses the whole set; forwarder and tab converge', async () => {
    const x = await shared();
    const out = await settle(
      x.t.batch(() => [
        x.tDocs.create({ id: 'n1', p: 'space', name: 'one' }),
        x.tDocs.remove('old'),
        x.tDocs.create({ id: 'n2', p: 'space', name: 'bad' }),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual([
      'rejected',
      'rejected',
      'rejected',
    ]);
    for (const docs of [x.s1Docs, x.s2Docs, x.tDocs]) {
      expect(docs.get('n1')).toBeUndefined();
      expect(docs.get('n2')).toBeUndefined();
      expect(docs.get('old')?.name).toBe('old');
    }
  });

  it('a refused op before a create: that create is taken back too', async () => {
    const x = await shared();
    const out = await settle(
      x.t.batch(() => [
        x.tDocs.create({ id: 'n2', p: 'space', name: 'bad' }),
        x.tDocs.create({ id: 'n1', p: 'space', name: 'one' }),
      ]),
      x.flush
    );
    expect(out.map((o) => o.status)).toEqual(['rejected', 'rejected']);
    for (const docs of [x.s1Docs, x.s2Docs, x.tDocs]) {
      expect(docs.get('n1')).toBeUndefined();
      expect(docs.get('n2')).toBeUndefined();
    }
  });
});
