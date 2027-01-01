/**
 * What signatures reach (0.4 decisions 54, 59, as narrowed in M8). H is the
 * home, S mounts what it shares, S#a and S#b are S's tabs, and T is another
 * server H shares with. Every write is proven to its home, the ones nobody
 * answers too; what a home says is taken from the home, or by a tab from its
 * own server.
 */
import { describe, expect, it, onTestFinished } from 'vitest';
import { defineChannel } from '../src/channels.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage, OpEnvelope } from '../src/wire.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
  at?: number;
}
const free = defineChannel('free', { type: 'preview', signed: false });
const models = declare({
  node: {
    parents: ['home', 'node'],
    clockFields: ['at'],
    channels: ['committed', 'runtime', 'preview', free],
  },
} as never);
const nodes = (p: MeshPeer) => colOf<Doc>(p, 'node');

type Tamper = (m: MeshMessage) => MeshMessage | null;

async function world(now: Record<string, () => number> = {}) {
  const make = (id: string) => {
    const p = createMeshPeer({ identity: { peerId: id }, models, ackTimeoutMs: 500, now: now[id] });
    onTestFinished(() => p.close());
    return p;
  };
  const [h, s, a, b, t] = ['H', 'S', 'S#a', 'S#b', 'T'].map(make);
  const links: LoopbackPair[] = [];
  const toH = { on: ((m) => m) as Tamper, got: [] as OpEnvelope[] };
  const watched = (tr: MeshTransport, toH: { on: Tamper; got: OpEnvelope[] }): MeshTransport => ({
    start: (hd) =>
      tr.start({
        ...hd,
        message: (from, m) => {
          const x = toH.on(structuredClone(m));
          if (x?.t === 'op') toH.got.push(x);
          if (x?.t === 'tx') toH.got.push(...x.ops);
          if (x) hd.message(from, x);
        },
      }),
    stop: () => tr.stop(),
  });
  const join = (x: MeshPeer, y: MeshPeer, tap = false, on?: Tamper) => {
    const l = createLoopbackPair(x.id, y.id);
    links.push(l);
    x.addTransport(tap ? watched(l.a, toH) : l.a);
    y.addTransport(on ? watched(l.b, { on, got: [] }) : l.b);
    return l;
  };
  const flush = async () => {
    for (let i = 0; i < 12; i++) for (const l of links) await l.flush();
  };
  h.grants.grant(atHome('H', 'S', ['node'], RUCD, { id: 'toS' }));
  s.grants.grant(atHome('S', 'S', ['node'], RUCD));
  nodes(h).create({ id: 'n', x: 0 });
  join(h, s, true);
  join(s, a);
  join(s, b);
  for (const p of [s, a, b, t]) void p.subscribe({ types: ['node'] });
  await flush();
  toH.got.length = 0;
  return { h, s, a, b, t, join, flush, toH };
}
const xs = (...ps: MeshPeer[]) => ps.map((p) => nodes(p).get('n')?.x);

describe('values nobody answers are signed too', () => {
  it.each(['preview', 'runtime'])('%s: from a server and from a tab through it', async (channel) => {
    const w = await world();
    for (const [p, x] of [[w.s, 1], [w.a, 2]] as const) {
      nodes(p).set('n', 'x', x, { channel });
      await w.flush();
      expect(xs(w.h, w.s, w.a, w.b)).toEqual([x, x, x, x]);
    }
    expect(w.toH.got.map((o) => [o.origin, !!o.sig])).toEqual([
      ['S', true],
      ['S#a', true],
    ]);
  });

  it.each(['preview', 'runtime'])('%s: one that was changed, or signed by nobody, doesn’t count', async (channel) => {
    for (const change of [
      { data: [{ path: 'x', value: 9 }] },
      { sig: undefined },
      { origin: 'S' },
      { ch: channel === 'preview' ? 'runtime' : 'preview' },
    ]) {
      const w = await world();
      w.toH.on = (m) => (m.t === 'op' ? { ...m, ...change } : m);
      nodes(w.a).set('n', 'x', 1, { channel });
      await w.flush();
      expect(xs(w.h)).toEqual([0]);
    }
  });

  it('an unsaved document: its creation, its fields', async () => {
    const w = await world();
    const under = { parent: home('H'), channel: 'preview' };
    nodes(w.a).create({ id: 'u', x: 0 }, under);
    await w.flush();
    expect(nodes(w.h).get('u')?.x).toBe(0);
    nodes(w.a).set('u', 'x', 1, { channel: 'preview' });
    await w.flush();
    expect(nodes(w.h).get('u')?.x).toBe(1);
    w.toH.on = (m) => (m.t === 'op' ? { ...m, sig: undefined } : m);
    nodes(w.a).set('u', 'x', 2, { channel: 'preview' });
    nodes(w.a).create({ id: 'u2', x: 1 }, under);
    await w.flush();
    expect(nodes(w.h).get('u')?.x).toBe(1);
    expect(nodes(w.h).get('u2')).toBeUndefined();
  });

  it('times on the writer’s clock arrive right, though signed as sent', async () => {
    const t0 = Date.now();
    const at = (skew: number) => () => t0 + skew;
    const w = await world({ H: at(0), S: at(5000), 'S#a': at(-7000), 'S#b': at(20_000), T: at(0) });
    for (const channel of ['preview', 'runtime']) {
      const d = channel === 'preview' ? 0 : 10;
      nodes(w.a).set('n', 'at', t0 - 7000 + d, { channel });
      await w.flush();
      expect([w.h, w.s, w.a, w.b].map((p) => nodes(p).get('n')?.at! - t0 - (channel === 'preview' ? d : 0))).toEqual(
        // A preview lies above runtime values.
        [0, 5000, -7000, 20_000]
      );
    }
    nodes(w.a).create({ id: 'u' }, { parent: home('H'), channel: 'preview' });
    await w.flush();
    nodes(w.a).set('u', 'at', t0 - 7000, { channel: 'preview' });
    await w.flush();
    expect([w.h, w.s, w.a, w.b].map((p) => nodes(p).get('u')?.at! - t0)).toEqual(
      [0, 5000, -7000, 20_000]
    );
  });

  it('who saw a refused one is told what stands', async () => {
    const w = await world();
    w.toH.on = (m) => (m.t === 'op' ? { ...m, sig: undefined } : m);
    nodes(w.a).set('n', 'x', 1, { channel: 'runtime' });
    await w.flush();
    expect(xs(w.h, w.s, w.a, w.b)).toEqual([0, 0, 0, 0]);
  });

  it('one for a document its server just removed goes on to the home', async () => {
    const t0 = Date.now();
    const w = await world({ S: () => t0 + 5000, 'S#a': () => t0 - 7000, H: () => t0 });
    w.toH.on = (m) => (m.t === 'op' && m.op === 'remove' ? null : m);
    nodes(w.s).remove('n');
    nodes(w.a).update('n', { x: 7, at: t0 - 7000 }, { channel: 'runtime' });
    await w.flush();
    expect(nodes(w.s).get('n')).toBeUndefined();
    expect(nodes(w.h).get('n')).toMatchObject({ x: 7, at: t0 });
  });

  it('sent again when the link is back, a tab’s too', async () => {
    const w = await world();
    const under = { parent: home('H'), channel: 'preview' };
    nodes(w.a).set('n', 'x', 5, { channel: 'runtime' });
    nodes(w.a).create({ id: 'u', x: 1 }, under);
    nodes(w.a).set('u', 'x', 2, { channel: 'preview' });
    await w.flush();
    const h2 = createMeshPeer({ identity: { peerId: 'H' }, models });
    onTestFinished(() => h2.close());
    h2.grants.grant(atHome('H', 'S', ['node'], RUCD, { id: 'toS' }));
    nodes(h2).create({ id: 'n', x: 0 });
    w.h.close();
    w.join(h2, w.s, true);
    await w.flush();
    expect(nodes(h2).get('n')?.x).toBe(5);
    expect(nodes(h2).get('u')?.x).toBe(2);
  });
});

it('a server signs its tabs’ unsaved values when it sends them again, and nothing else for them', async () => {
  const w = await world();
  for (const [ch, o] of [
    ['runtime', { op: 'remove' }],
    ['runtime', { op: 'move', at: { parent: home('H'), order: 'A' } }],
    ['committed', { op: 'patch', path: 'x', data: 9 }],
    ['committed', { op: 'patch', path: 'x', data: 9, ack: 'w' }],
  ] as const) {
    const v = { ...w.s.clock.tick(), t: Date.now() + 50, n: 'S#a' };
    const op = { t: 'op', rtype: 'node', id: 'n', ch, origin: 'S#a', v, ...o } as OpEnvelope;
    w.s['core'].signer.signWrites([op]);
    const order = w.h['core'].collections.get('node')!.replica.placeOf('n')?.order;
    w.h['core'].linking.onMessage('S', op);
    await w.flush();
    expect(xs(w.h)).toEqual([0]);
    expect(w.h['core'].collections.get('node')!.replica.placeOf('n')?.order).toBe(order);
  }
});

describe('a channel that isn’t signed', () => {
  it('carries no signature, and is taken at its word', async () => {
    const w = await world();
    nodes(w.a).set('n', 'x', 1, { channel: 'free' });
    await w.flush();
    expect(xs(w.h, w.s, w.a, w.b)).toEqual([1, 1, 1, 1]);
    expect(w.toH.got.map((o) => o.sig)).toEqual([undefined]);
    // The trust consequence: S could have made it up.
    w.toH.on = (m) => (m.t === 'op' ? { ...m, data: [{ path: 'x', value: 9 }] } : m);
    nodes(w.a).set('n', 'x', 2, { channel: 'free' });
    await w.flush();
    expect(xs(w.h)).toEqual([9]);
  });

  it.each(['S', 'S#a', 'H#t'])('changes nothing saved, whatever is said on it: as %s', async (origin) => {
    const w = await world();
    nodes(w.h).create({ id: 'k', x: 0 });
    w.h.grants.grant(atHome('H', 'H', ['node'], RUCD));
    await w.flush();
    const place = { parent: { rtype: 'node', id: 'k' }, order: 'V' };
    const v = () => ({ ...w.s.clock.tick(), t: Date.now() + 50, n: origin });
    for (const o of [
      { op: 'remove' },
      { op: 'move', at: place },
      { op: 'patch', path: 'x', data: 9 },
      { op: 'fields', data: [{ path: 'x', value: 9 }] },
      { op: 'upsert', data: { id: 'n', x: 9 }, at: place },
      { op: 'upsert', data: { id: 'n', x: 9 }, at: place, state: {} },
    ])
      for (const together of [false, true]) {
        const op = { t: 'op', rtype: 'node', id: 'n', ch: 'free', origin, v: v(), ...o };
        w.h['core'].linking.onMessage('S', (together ? { t: 'tx', ops: [op, { ...op, id: 'k', op: 'layer', data: [] }] } : op) as MeshMessage);
        await w.flush();
        const r = w.h['core'].collections.get('node')!.replica;
        expect([o.op, r.has('n'), w.h.tree.parentOf('n')?.id]).toEqual([o.op, true, 'H']);
        expect(w.h['core'].collections.get('node')!.isSaved('n')).toBe(true);
        expect(r.upTo('n', 'committed')?.x).toBe(0);
      }
  });

  it('an unsaved document on it moves and goes, also when it was saved meanwhile', async () => {
    const w = await world();
    const free = { parent: { rtype: 'node', id: 'n' }, channel: 'free' };
    for (const id of ['r1', 'r2', 'r3', 'r4']) nodes(w.a).create({ id, x: 1 }, free);
    await w.flush();
    w.h.batch(() => ['r1', 'r2'].map((id) => nodes(w.h).set(id, 'x', 2, { channel: 'committed' })));
    for (const id of ['r1', 'r3']) nodes(w.a).move(id, { parent: home('H') });
    for (const id of ['r2', 'r4']) nodes(w.a).remove(id);
    await w.flush();
    for (const p of [w.h, w.s, w.a, w.b])
      expect(['r1', 'r2', 'r3', 'r4'].map((id) => nodes(p).get(id) && p.tree.parentOf(id)?.id)).toEqual(
        ['H', undefined, 'H', undefined]
      );
  });

  it('is no saved one', () => {
    expect(() => defineChannel('k', { type: 'committed', signed: false })).toThrow(/signed/);
  });

  it('peers have to agree on it', () => {
    const hash = (signed: boolean) => {
      const ch = defineChannel('c', { type: 'runtime', signed });
      const p = createMeshPeer({
        identity: { peerId: 'P' },
        models: declare({ node: { parents: ['home'], channels: ['committed', ch] } } as never),
      });
      onTestFinished(() => p.close());
      return p['core'].modelsHash;
    };
    expect(hash(true)).not.toBe(hash(false));
  });
});

describe('a home’s documents come from the home', () => {
  /** S lets T read what it has of H, which only code of its own would do. */
  const between = async (linked: boolean) => {
    const w = await world();
    w.s.grants.grant(atHome('H', 'T', ['node'], RUCD, { id: 'odd' }));
    if (linked) w.h.grants.grant(atHome('H', 'T', ['node'], RUCD, { id: 'toT' }));
    const toHome = linked ? w.join(w.h, w.t) : undefined;
    w.join(w.s, w.t);
    await w.flush();
    return { ...w, toHome };
  };

  it('not from a server that holds them: snapshot, writes, removals', async () => {
    const w = await between(false);
    expect(nodes(w.t).get('n')).toBeUndefined();
    nodes(w.h).create({ id: 'later', x: 1 });
    nodes(w.s).set('n', 'x', 1);
    await w.flush();
    expect(nodes(w.t).get('n')).toBeUndefined();
    expect(nodes(w.t).get('later')).toBeUndefined();
  });

  it('nor when it has them from the home as well', async () => {
    const w = await between(true);
    expect(xs(w.t)).toEqual([0]);
    const say = (m: object) => w.t['core'].linking.onMessage('S', m as MeshMessage);
    const v = { t: Date.now() + 50, c: 0, n: 'S' };
    const op = { t: 'op', rtype: 'node', id: 'n', ch: 'committed', origin: 'S', v };
    say({ ...op, op: 'patch', path: 'x', data: 9 });
    say({ ...op, op: 'patch', path: 'x', data: 9, origin: 'H' });
    say({ ...op, op: 'upsert', data: { id: 'n', x: 9 }, at: { parent: home('H'), order: 'V' }, state: {} });
    say({ ...op, op: 'upsert', data: { id: 'n', x: 9 }, at: { parent: home('H'), order: 'V' }, state: {}, ch: 'runtime' });
    say({ ...op, op: 'layer', ch: 'runtime', origin: 'H', data: [{ path: 'x', value: 9 }] });
    say({ ...op, op: 'remove' });
    // Nor signed by who may write there: the home has not said yes to it.
    w.h.grants.grant(atHome('H', 'X', ['node'], RUCD, { id: 'toX', key: w.s.keys.public }));
    w.t['core'].keyRing.show('X', w.s.keys.public);
    for (const o of [
      { op: 'patch', path: 'x', data: 9 },
      { op: 'layer', ch: 'runtime', data: [{ path: 'x', value: 9 }] },
    ]) {
      const signed = { ...op, origin: 'X', v: { ...v, n: 'X' }, ...o } as OpEnvelope;
      w.s['core'].signer.signWrites([signed]);
      say(signed);
    }
    say({ t: 'drop', docs: [{ rtype: 'node', id: 'n' }], refused: true });
    await w.flush();
    expect(xs(w.t, w.h)).toEqual([0, 0]);
    nodes(w.h).set('n', 'x', 3);
    await w.flush();
    expect(xs(w.t)).toEqual([3]);
  });

  it('nor while the home is away: what it said last stays', async () => {
    const w = await between(true);
    w.toHome!.disconnect();
    await w.flush();
    const leg = [...w.t['core'].subs.outSubs.values()].find((l) => l.peer === 'S')!;
    expect(leg).toBeDefined();
    const v = { t: Date.now() + 50, c: 0, n: 'S' };
    const gone = [{ rtype: 'node', id: 'n' }];
    for (const refused of [true, undefined])
      w.t['core'].linking.onMessage('S', { t: 'drop', docs: gone, refused } as MeshMessage);
    w.t['core'].linking.onMessage('S', {
      t: 'sub_ok',
      subId: leg.subId,
      docs: [],
      tombstones: [{ rtype: 'node', id: 'n', v }],
      complete: [],
      watermark: v,
    } as MeshMessage);
    await w.flush();
    expect(xs(w.t)).toEqual([0]);
  });

  it('a server passes on no write that its writer didn’t sign for it', async () => {
    const w = await between(true);
    // S hears of T's values from T, too.
    w.t.grants.grant(atHome('H', 'S', ['node'], RUCD, { id: 'odd too' }));
    await w.flush();
    nodes(w.t).set('n', 'x', 4, { channel: 'runtime' });
    nodes(w.t).create({ id: 'u', x: 1 }, { parent: home('H'), channel: 'runtime' });
    await w.flush();
    expect(w.toH.got.filter((o) => o.origin === 'T')).toEqual([]);
    expect(xs(w.h, w.s, w.t)).toEqual([4, 4, 4]);
    for (const p of [w.h, w.s, w.t]) expect(nodes(p).get('u')?.x).toBe(1);
    // Nor when it sends its own again.
    w.toH.got.length = 0;
    w.s['core'].endings.sendAgain('H');
    await w.flush();
    expect(w.toH.got.filter((o) => o.origin === 'T')).toEqual([]);
  });

  it('a signature on a document is no obstacle, for homes that will sign theirs', async () => {
    const w = await world();
    w.h.grants.grant(atHome('H', 'T', ['node'], RUCD, { id: 'toT' }));
    let snapshots = 0;
    w.join(w.h, w.t, false, (m) => {
      if (m.t !== 'sub_ok' || !m.docs.length) return m;
      snapshots++;
      return { ...m, docs: m.docs.map((d) => ({ ...d, sig: 'ed25519:AAAA' })) };
    });
    await w.flush();
    expect(snapshots).toBeGreaterThan(0);
    expect(xs(w.t)).toEqual([0]);
  });
});

describe('what is above a document is gone here', () => {
  /** `low`, below `n` of H; `p` has forgotten `n`. */
  async function orphan(forget: 's' | 'a', known = true) {
    const w = await world();
    w.t.grants.grant(atHome('T', 'S', ['node'], RUCD));
    nodes(w.h).create({ id: 'low', x: 1 }, { parent: { rtype: 'node', id: 'n' } });
    w.join(w.t, w.s);
    await w.flush();
    const p = w[forget];
    nodes(p).forgetLocal('n', { origin: p.id, channel: 'committed' });
    if (!known) p['core'].homes.lastHomes.clear();
    expect(nodes(p).get('low')?.x).toBe(1);
    expect(p['core'].homes.homeKey('node', 'low')).toBeUndefined();
    const from = (sender: MeshPeer) => {
      p['core'].linking.onMessage(sender.id, { t: 'drop', docs: [{ rtype: 'node', id: 'low' }] });
      return nodes(p).get('low')?.x;
    };
    return { ...w, p, from };
  }

  it('its home is remembered: only that can change it', async () => {
    const { h, t, from } = await orphan('s');
    expect(from(t)).toBe(1);
    expect(from(h)).toBeUndefined();
  });

  it('nobody knows its home: it stays as it is until that is known', async () => {
    const { h, t, s, from, flush } = await orphan('s', false);
    expect([from(t), from(h)]).toEqual([1, 1]);
    // What it is in is back, and says whose it is.
    void s.subscribe({ types: ['node'], root: home('H') });
    await flush();
    expect(s['core'].homes.homeKey('node', 'low')).toBe('H');
    nodes(h).set('low', 'x', 2);
    await flush();
    expect(nodes(s).get('low')?.x).toBe(2);
  });

  it('a tab believes its own server', async () => {
    const { s, from } = await orphan('a', false);
    expect(from(s)).toBeUndefined();
  });

  it('what a refused message claimed isn’t remembered', async () => {
    const { t, s } = await orphan('s');
    s['core'].linking.onMessage('T', {
      t: 'op', rtype: 'node', op: 'upsert', id: 'n', data: { id: 'n', x: 9 }, origin: 'T', ch: 'committed',
      v: { t: 1, c: 0, n: 'T' }, at: { parent: home('H'), order: 'V' },
    } as OpEnvelope);
    expect(s['core'].homes.lastHomes.get('n')).toBe('H');
    s['core'].linking.onMessage('T', {
      t: 'op', rtype: 'node', op: 'upsert', id: 'zz', data: { id: 'zz', x: 9 }, origin: 'T', ch: 'committed',
      v: { t: 1, c: 0, n: 'T' }, at: { parent: home('H'), order: 'V' },
    } as OpEnvelope);
    expect(nodes(s).get('zz')).toBeUndefined();
    expect(s['core'].homes.lastHomes.has('zz')).toBe(false);
    expect(t.id).toBe('T');
  });
});
