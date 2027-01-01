/**
 * Signed writes (0.4 decision 38): who wrote something is proven by the write,
 * whichever way it came. H is the home; S mounts what H shares and passes its
 * tabs' writes on, through a link the tests can tamper with.
 */
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import type { WriteOutcome } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer, type MeshPeerConfig } from '../src/peer.js';
import {
  canonical,
  ED25519,
  Signer,
  STATEMENT_MS,
  type KeyPair,
  type KeyStatement,
  type SignatureScheme,
} from '../src/signing.js';
import type { MeshTransport } from '../src/transport.js';
import {
  MESH_PROTOCOL,
  type MeshMessage,
  type OpEnvelope,
  type TxMsg,
} from '../src/wire.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';
import { nodeEd25519 } from './nodeEd25519.js';

interface Doc {
  id: string;
  x?: number;
  at?: number;
}
const models = declare({
  node: {
    parents: ['home', 'node'],
    clockFields: ['at'],
    channels: ['committed', 'runtime', 'preview'],
  },
} as never);
const nodes = (p: MeshPeer) => colOf<Doc>(p, 'node');

type Tamper = (m: MeshMessage, from: string) => MeshMessage | MeshMessage[] | null;
/** `t`, with what arrives over it run through `f.on`. */
const tampered = (t: MeshTransport, f: { on: Tamper }): MeshTransport => ({
  start: (h) =>
    t.start({
      ...h,
      message: (from, m) => {
        for (const x of [f.on(structuredClone(m), from) ?? []].flat())
          h.message(from, x);
      },
    }),
  stop: () => t.stop(),
});

interface Opts {
  keyForS?: string;
  sKeys?: KeyPair;
  now?: Record<string, () => number>;
  cfg?: Partial<MeshPeerConfig>;
}
async function world(o: Opts = {}) {
  const make = (id: string, keys?: KeyPair) => {
    const p = createMeshPeer({
      identity: { peerId: id, keys },
      models,
      ackTimeoutMs: 500,
      now: o.now?.[id],
      ...o.cfg,
    });
    onTestFinished(() => p.close());
    return p;
  };
  const [h, a, b] = ['H', 'S#a', 'S#b'].map((id) => make(id));
  const s = make('S', o.sKeys);
  const links: Record<string, LoopbackPair> = {};
  const toH = { on: ((m) => m) as Tamper };
  const toS = { on: ((m) => m) as Tamper };
  const join = (x: MeshPeer, y: MeshPeer, f = { on: ((m) => m) as Tamper }) => {
    const l = (links[`${x.id}-${y.id}`] = createLoopbackPair(x.id, y.id));
    x.addTransport(tampered(l.a, f));
    y.addTransport(l.b);
    return l;
  };
  const flush = async () => {
    for (let i = 0; i < 12; i++)
      for (const l of Object.values(links)) await l.flush();
  };
  h.grants.grant(
    atHome('H', 'S', ['node'], RUCD, { id: 'toS', key: o.keyForS })
  );
  s.grants.grant(atHome('S', 'S', ['node'], RUCD));
  nodes(h).create({ id: 'n', x: 0 });
  join(h, s, toH);
  join(s, a, toS);
  join(s, b);
  for (const p of [s, a, b]) void p.subscribe({ types: ['node'] });
  await flush();
  const outcome = async (w: { ack: Promise<WriteOutcome> }) => {
    await flush();
    const r = await w.ack;
    return r.status === 'rejected' ? r.reason : r.status;
  };
  return { h, s, a, b, links, join, flush, toH, toS, outcome };
}
const all = (w: { h: MeshPeer; s: MeshPeer; a: MeshPeer; b: MeshPeer }) =>
  [w.h, w.s, w.a, w.b].map((p) => nodes(p).get('n')?.x);

describe('keys and signatures', () => {
  it('are text that names the algorithm; the bytes signed don’t depend on key order', () => {
    const s = new Signer();
    expect(s.keys.public).toMatch(/^ed25519:[\w-]{43}$/);
    expect(new Signer(s.keys).keys).toEqual(s.keys);
    expect(canonical({ b: [1, undefined, { d: -0, c: 'ä' }], a: undefined })).toBe(
      '{"b":[1,null,{"c":"ä","d":0}]}'
    );
    expect(() => new Signer({ public: 'x', secret: 'rot13:AAAA' })).toThrow(
      /identity.keys/
    );
  });

  it('node:crypto and the default stand in for each other', () => {
    const js = new Signer();
    const node = new Signer(undefined, [nodeEd25519]);
    const who = { who: 'S#a', key: 'k', from: 1, until: 2 };
    for (const [x, y] of [
      [js, node],
      [node, js],
    ]) {
      const st = x.state(who);
      expect(y.verifyStatement(st, x.keys.public)).toBe(true);
      expect(y.verifyStatement(st, y.keys.public)).toBe(false);
      expect(y.verifyStatement({ ...st, until: 3 }, x.keys.public)).toBe(false);
    }
    // The same key, held by either.
    expect(new Signer(js.keys, [nodeEd25519]).state(who)).toEqual(js.state(who));
  });

  it('another algorithm works beside it, by the name in the key', async () => {
    const other: SignatureScheme = {
      ...ED25519,
      alg: 'other',
      sign: (m, k) => ED25519.sign(m, k).reverse(),
      verify: (s, m, k) => ED25519.verify(Uint8Array.from(s).reverse(), m, k),
    };
    const sKeys = new Signer(undefined, [other]).keys;
    expect(sKeys.public).toMatch(/^other:/);
    const w = await world({
      sKeys,
      keyForS: sKeys.public,
      cfg: { signatures: [other] },
    });
    expect(await w.outcome(nodes(w.s).set('n', 'x', 1))).toBe('acked');
    expect(await w.outcome(nodes(w.a).set('n', 'x', 2))).toBe('acked');
    // Unknown here, it proves nothing.
    expect(
      new Signer().verifyStatement(
        new Signer(sKeys, [other]).state({ who: 'S#a', key: 'k', from: 1, until: 2 }),
        sKeys.public
      )
    ).toBe(false);
  });
});

describe('the home checks who wrote it', () => {
  it('every kind of write, from a server and from a tab through it', async () => {
    const w = await world();
    for (const p of [w.s, w.a]) {
      const n = nodes(p);
      const id = `m${p.id}`;
      const under = { parent: { rtype: 'node', id: 'n' } };
      expect(await w.outcome(n.create({ id, x: 1 }, under))).toBe('acked');
      expect(await w.outcome(n.set(id, 'x', 2))).toBe('acked');
      expect(await w.outcome(n.update(id, { x: 3 }))).toBe('acked');
      expect(await w.outcome(n.move(id, { parent: home('H') }))).toBe('acked');
      const set = p.batch(() => [n.set(id, 'x', 4), n.set('n', 'x', 4)]);
      for (const h of set) expect(await w.outcome(h)).toBe('acked');
      expect(await w.outcome(n.remove(id))).toBe('acked');
      expect(p.undo()).toBe(true); // a restore
      await w.flush();
      expect(nodes(w.h).get(id)?.x).toBe(4);
    }
  });

  const cases: [string, (ops: OpEnvelope[]) => OpEnvelope[], RegExp][] = [
    ['no signature', (ops) => ops.map((o) => ({ ...o, sig: undefined })), /^unsigned/],
    ['another value', ([o, ...r]) => [{ ...o, data: 9 }, ...r], /^bad-signature/],
    ['another document', ([o, ...r]) => [{ ...o, id: 'n2' }, ...r], /^bad-signature/],
    ['another stamp', ([o, ...r]) => [{ ...o, v: { ...o.v!, c: 99 } }, ...r], /^bad-signature/],
    ['a field more', ([o, ...r]) => [{ ...o, by: 'H' }, ...r], /^bad-signature/],
    ['another writer', (ops) => ops.map((o) => ({ ...o, origin: 'S' })), /^bad-signature/],
    ['one it never heard of', (ops) => ops.map((o) => ({ ...o, origin: 'S#z' })), /^unknown-key: 'S#z'/],
    ['another order', (ops) => [...ops].reverse(), /^bad-signature/],
    ['nonsense', (ops) => ops.map((o) => ({ ...o, sig: 'ed25519:~~' })), /^bad-signature/],
  ];
  it.each(cases)('what was changed on the way is refused: %s', async (_, f, why) => {
    const w = await world();
    nodes(w.h).create({ id: 'n2', x: 0 });
    await w.flush();
    w.toH.on = (m) => (m.t === 'tx' ? { ...m, ops: f(m.ops) } : m);
    const set = w.a.batch(() => [
      nodes(w.a).set('n', 'x', 1),
      nodes(w.a).set('n2', 'x', 1),
    ]);
    for (const h of set) expect(await w.outcome(h)).toMatch(why);
    expect(all(w)).toEqual([0, 0, 0, 0]);
    expect(nodes(w.h).get('n2')?.x).toBe(0);
  });

  it.each<[string, Partial<OpEnvelope>]>([
    ['a patch', { op: 'patch', path: 'x', data: 9 }],
    ['a removal', { op: 'remove' }],
    ['a removal said to be of a preview', { op: 'remove', ch: 'runtime' }],
    ['a document', { op: 'upsert', data: { id: 'n', x: 9 }, at: { parent: home('H'), order: 'V' } }],
  ])('asking for no ack is no way around it: %s', async (_, o) => {
    const w = await world();
    w.h['core'].linking.onMessage('S', {
      t: 'op',
      rtype: 'node',
      id: 'n',
      ch: 'committed',
      origin: 'S#a',
      v: { t: Date.now() + 5, c: 0, n: 'S#a' },
      op: 'patch',
      ...o,
    });
    await w.flush();
    expect(all(w)).toEqual([0, 0, 0, 0]);
  });

  it.each(['S#a', 'S#b'] as const)(
    'what moved or removed an unsaved document counts when it was saved meanwhile (%s)',
    async (who) => {
      const w = await world();
      const under = { parent: { rtype: 'node', id: 'n' }, channel: 'runtime' };
      const p = who === 'S#a' ? w.a : w.b;
      for (const id of ['r1', 'r2']) nodes(w.a).create({ id, x: 1 }, under);
      await w.flush();
      w.h.batch(() => ['r1', 'r2'].map((id) => nodes(w.h).set(id, 'x', 2, { channel: 'committed' })));
      nodes(p).move('r1', { parent: home('H') });
      nodes(p).remove('r2');
      await w.flush();
      for (const q of [w.h, w.s, w.a, w.b]) {
        expect(q.tree.parentOf('r1')?.id).toBe('H');
        expect(nodes(q).get('r2')).toBeUndefined();
      }
    }
  );

  it('a set counts whole: with a write taken out, none does', async () => {
    const w = await world();
    w.toH.on = (m) => (m.t === 'tx' ? (m as TxMsg).ops[0] : m);
    const [h] = w.a.batch(() => [
      nodes(w.a).set('n', 'x', 1),
      nodes(w.a).create({ id: 'k' }, { parent: home('H') }),
    ]);
    expect(await w.outcome(h)).toMatch(/^bad-signature/);
    expect(nodes(w.h).get('n')?.x).toBe(0);
  });

  it('who passes a write on can’t write in its writer’s name', async () => {
    const w = await world();
    // S signs a change of its tab's write itself.
    w.toH.on = (m) => {
      if (m.t !== 'op' || !m.ack) return m;
      const op = { ...m, data: 9, sig: undefined };
      w.s['core'].signer.signWrites([op]);
      return op;
    };
    expect(await w.outcome(nodes(w.a).set('n', 'x', 1))).toBe('bad-signature');
    expect(all(w)).toEqual([0, 0, 0, 0]);
  });

  it.each(['H', 'S'] as const)(
    'the way it takes doesn’t matter: to %s',
    async (to) => {
      const w = await world();
      nodes(w.s).create({ id: 'own', x: 0 });
      await w.flush();
      const at = to === 'H' ? w.h : w.s;
      const id = to === 'H' ? 'n' : 'own';
      // S#a's writes reach it over the link of X, which was granted nothing.
      const x = createLoopbackPair(to, 'X');
      let send!: (m: MeshMessage) => void;
      at.addTransport(x.a);
      x.b.start({
        peerConnected: (_id, link) => (send = (m) => link.send(m)),
        peerDisconnected: () => {},
        message: () => {},
        directory: null as never,
      });
      await x.flush();
      send({
        t: 'version',
        protocol: MESH_PROTOCOL,
        models: at['core'].modelsHash,
        key: new Signer().keys.public,
      });
      const detour: Tamper = (m, from) => {
        if (m.t !== 'op' || (to === 'S' && from !== 'S#a')) return m;
        send(m);
        return null;
      };
      w.toH.on = w.toS.on = detour;
      if (to === 'H') w.toS.on = (m) => m;
      nodes(w.a).set(id, 'x', 5);
      await w.flush();
      await x.flush();
      await w.flush();
      expect(nodes(at).get(id)?.x).toBe(5);
      expect(nodes(w.b).get(id)?.x).toBe(5);
      // Those nobody answers, too.
      nodes(w.a).set(id, 'x', 6, { channel: 'runtime' });
      nodes(w.a).create(
        { id: 'u', x: 1 },
        { parent: { rtype: 'node', id }, channel: 'preview' }
      );
      for (let i = 0; i < 3; i++) {
        await w.flush();
        await x.flush();
      }
      expect(nodes(at).get(id)?.x).toBe(6);
      expect(nodes(at).get('u')?.x).toBe(1);
    }
  );

  it('a tab’s own server and its siblings check it too', async () => {
    const w = await world();
    nodes(w.s).create({ id: 'own', x: 0 });
    await w.flush();
    expect(await w.outcome(nodes(w.a).set('own', 'x', 1))).toBe('acked');
    // b lets a write in its own home.
    w.b.grants.grant(atHome('S#b', 'S#a', ['node'], RUCD));
    nodes(w.b).create({ id: 'bs', x: 0 }, { parent: home('S#b') });
    await w.flush();
    expect(w.b['core'].keyRing.of('S#a', 0)).toEqual([w.a.keys.public]);
  });

  it('times on the writer’s clock arrive right, though signed as sent', async () => {
    const t0 = Date.now();
    const at = (skew: number) => () => t0 + skew;
    const w = await world({
      now: { H: at(0), S: at(5000), 'S#a': at(-7000), 'S#b': at(20_000) },
    });
    const h = nodes(w.a).set('n', 'at', t0 - 7000);
    expect(await w.outcome(h)).toBe('acked');
    expect([w.h, w.s, w.a, w.b].map((p) => nodes(p).get('n')?.at! - t0)).toEqual(
      [0, 5000, -7000, 20_000]
    );
  });
});

describe('which key counts', () => {
  it('a grant’s, over the one shown on the link', async () => {
    const good = new Signer().keys;
    const ok = await world({ sKeys: good, keyForS: good.public });
    expect(await ok.outcome(nodes(ok.s).set('n', 'x', 1))).toBe('acked');
    expect(await ok.outcome(nodes(ok.a).set('n', 'x', 2))).toBe('acked');

    const w = await world({ keyForS: good.public });
    expect(await w.outcome(nodes(w.s).set('n', 'x', 1))).toBe('bad-signature');
    // What S says of its tabs is worth nothing then, either.
    expect(await w.outcome(nodes(w.a).set('n', 'x', 1))).toBe("unknown-key: 'S#a'");
    expect(all(w)).toEqual([0, 0, 0, 0]);
    // Corrected, it counts at once.
    const col = w.h.collection('grant');
    col.set('toS', 'key', w.s.keys.public);
    await w.flush();
    expect(await w.outcome(nodes(w.s).set('n', 'x', 1))).toBe('acked');
    expect(await w.outcome(nodes(w.a).set('n', 'x', 2))).toBe('acked');
  });

  describe('a grant that names none (decision 61)', () => {
    const keyOf = (p: MeshPeer, id = 'toS') =>
      (p.collection('grant').get(id) as { key?: string } | undefined)?.key;
    /** S again, with other keys. */
    const again = async (w: Awaited<ReturnType<typeof world>>, keys?: KeyPair) => {
      w.links['H-S'].disconnect();
      const s = createMeshPeer({ identity: { peerId: 'S', keys }, models });
      onTestFinished(() => s.close());
      w.join(w.h, s);
      void s.subscribe({ types: ['node'] });
      await w.flush();
      return s;
    };

    it('takes the one shown on the first direct link, for good', async () => {
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
      onTestFinished(() => warn.mockRestore());
      const w = await world();
      expect(keyOf(w.h)).toBe(w.s.keys.public);
      expect(w.h.canUndo()).toBe(true); // the node's create
      expect(warn).not.toHaveBeenCalled();
      const other = await again(w);
      expect(warn).toHaveBeenCalledWith(expect.stringMatching(/S shows another key/));
      expect(await w.outcome(nodes(other).set('n', 'x', 1))).toBe('bad-signature');
      expect(keyOf(w.h)).toBe(w.s.keys.public);
      // A grant it gets now takes no other key either.
      w.h.grants.grant(atHome('H', 'S', ['node'], RUCD, { id: 'more' }));
      expect(keyOf(w.h, 'more')).toBeUndefined();
      expect(await w.outcome(nodes(other).set('n', 'x', 1))).toBe('bad-signature');
      const same = await again(w, w.s.keys);
      expect(await w.outcome(nodes(same).set('n', 'x', 1))).toBe('acked');
      expect(keyOf(w.h, 'more')).toBe(w.s.keys.public);
    });

    it('takes none from what others pass on', async () => {
      const w = await world();
      const t = new Signer();
      w.h.grants.grant(atHome('H', 'T', ['node'], RUCD, { id: 'toT' }));
      const from = Date.now();
      const st = (who: string) =>
        t.state({ who, key: t.keys.public, from, until: from + 1000 });
      w.h['core'].linking.onMessage('S', { t: 'keys', keys: [st('T'), st('T#a')] });
      w.h['core'].linking.onMessage('S', {
        t: 'version',
        protocol: MESH_PROTOCOL,
        models: w.h['core'].modelsHash,
        key: t.keys.public,
      });
      const op: OpEnvelope = {
        t: 'op',
        rtype: 'node',
        id: 'n',
        ch: 'committed',
        origin: 'T',
        v: { t: from, c: 0, n: 'T' },
        op: 'patch',
        path: 'x',
        data: 9,
        ack: '1',
      };
      t.signWrites([op]);
      w.h['core'].linking.onMessage('S', op);
      await w.flush();
      expect(keyOf(w.h, 'toT')).toBeUndefined();
      expect(keyOf(w.h)).toBe(w.s.keys.public);
      expect(nodes(w.h).get('n')?.x).toBe(0);
    });

    it('issued to a server already linked, takes its key at once; issued again, keeps it', async () => {
      const w = await world();
      const g = atHome('H', 'S', ['node'], RUCD, { id: 'more' });
      w.h.grants.grant(g);
      expect(keyOf(w.h, 'more')).toBe(w.s.keys.public);
      w.links['H-S'].disconnect();
      w.h.grants.grant(g);
      w.h.grants.grant({ ...g, rights: { read: true } });
      expect(keyOf(w.h, 'more')).toBe(w.s.keys.public);
      w.h.grants.grant({ ...g, grantee: 'T' });
      expect(keyOf(w.h, 'more')).toBeUndefined();
    });

    it('to a tab, stays as it is: its server says which key it has', async () => {
      const w = await world();
      w.h.grants.grant(atHome('H', 'S#a', ['node'], RUCD, { id: 'toA' }));
      w.join(w.h, w.a);
      await w.flush();
      expect(keyOf(w.h, 'toA')).toBeUndefined();
    });

    it('takes it also when it names a type the app has dropped', async () => {
      const w = await world();
      w.h.collection('grant').put(
        { ...atHome('H', 'S', ['old', 'node'], RUCD, { id: 'st' }), issuer: 'H' } as never,
        { v: { t: 1, c: 0, n: 'H' }, place: { parent: home('H'), order: '' } }
      );
      await again(w, w.s.keys);
      expect(keyOf(w.h, 'st')).toBe(w.s.keys.public);
    });
  });

  it('a grant names a key by its algorithm', () => {
    const p = createMeshPeer({ identity: { peerId: 'H' }, models });
    onTestFinished(() => p.close());
    expect(() =>
      p.grants.grant(atHome('H', 'S', ['node'], RUCD, { key: 'abc' }))
    ).toThrow(/public key/);
  });

  it('a server speaks for its own tabs only, whoever passes it on', async () => {
    const w = await world();
    const ring = w.h['core'].keyRing;
    const key = new Signer().keys.public;
    const from = Date.now();
    const s = { key, from, until: from + 1000 };
    const by = (p: MeshPeer, who: string) => p['core'].signer.state({ who, ...s });
    expect(ring.take(by(w.s, 'S#new'))).toBe(true);
    expect(ring.of('S#new', from)).toEqual([key]);
    // Not another's, not itself, not in another's name, not the home's tabs.
    for (const bad of [
      by(w.s, 'T#x'),
      by(w.s, 'S'),
      by(w.a, 'S#new2'),
      by(w.s, 'H#t'),
      { ...by(w.s, 'S#new3'), key: w.a.keys.public },
      null as unknown as KeyStatement,
    ])
      expect(ring.take(bad)).toBe(false);
    for (const who of ['T#x', 'S#new2', 'S#new3', 'H#t'])
      expect(ring.of(who, from)).toEqual([]);
  });

  it('a tab shows its statement itself where its server can’t', async () => {
    const w = await world();
    const c = createMeshPeer({ identity: { peerId: 'C' }, models });
    onTestFinished(() => c.close());
    c.grants.grant(atHome('C', 'S', ['node'], RUCD, { key: w.s.keys.public }));
    w.join(c, w.a);
    await w.flush();
    expect(c['core'].keyRing.of('S#a', Date.now())).toEqual([w.a.keys.public]);
  });

  it('a statement ends, and is renewed while the tab is linked', async () => {
    let t = Date.now();
    const now = () => t;
    const w = await world({ now: { H: now, S: now, 'S#a': now, 'S#b': now } });
    const start = t;
    const keys = (at: number) => w.h['core'].keyRing.of('S#a', at);
    expect(keys(start + STATEMENT_MS)).toEqual([w.a.keys.public]);
    expect(keys(start + STATEMENT_MS + 1)).toEqual([]);
    t += STATEMENT_MS / 2;
    w.s['core'].keyBook.renewKeys();
    await w.flush();
    expect(keys(t + STATEMENT_MS)).toEqual([w.a.keys.public]);

    // Gone, it isn't renewed; what it signed before stays good.
    const signed: MeshMessage[] = [];
    w.toH.on = (m) => {
      if (m.t !== 'op' || !m.ack) return m;
      signed.push(m);
      return null;
    };
    nodes(w.a).set('n', 'x', 1);
    await w.flush();
    w.links['S-S#a'].disconnect();
    const end = t + STATEMENT_MS;
    t = end + 1;
    w.s['core'].keyBook.renewKeys();
    await w.flush();
    expect(keys(t)).toEqual([]);
    w.h['core'].linking.onMessage('S', signed[0]);
    expect(nodes(w.h).get('n')?.x).toBe(1);
    w.toH.on = (m) => m;
    // Back, it is stated anew, and its next write counts.
    w.links['S-S#a'].connect();
    await w.flush();
    expect(await w.outcome(nodes(w.a).set('n', 'x', 2))).toBe('acked');
  });

  it('a write passed on after its statement ran out takes a new one along', async () => {
    let t = Date.now();
    const now = () => t;
    const w = await world({ now: { H: now, S: now, 'S#a': now, 'S#b': now } });
    t += STATEMENT_MS * 3; // the machine slept, no timer ran
    expect(await w.outcome(nodes(w.a).set('n', 'x', 2))).toBe('acked');
  });
});
