/**
 * Wire shapes (0.4 decision 26): what keeps its keys is sent as binary frames,
 * the keys once.
 */
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { defineChannel } from '../src/channels.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { clockField, field, model, modelOf, wire } from '../src/model.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import {
  roundFloats,
  withoutBlobs,
  Shapes,
  type Frame,
} from '../src/shapes.js';
import { canonical } from '../src/signing.js';
import type { MeshTransport } from '../src/transport.js';
import {
  decodeFrame,
  encode,
  type MeshMessage,
  type OpEnvelope,
  type ShapeMsg,
} from '../src/wire.js';
import { atHome, home, RUCD } from './grantShapes.js';

// --- the encoder alone ---------------------------------------------------------

let t = 0;
const op = (data: unknown, over: Partial<OpEnvelope> = {}): OpEnvelope => ({
  t: 'op',
  rtype: 'doc',
  op: 'patch',
  id: 'd',
  path: 'pose',
  ch: 'live',
  origin: 'A',
  v: { t: ++t, c: 0, n: 'A' },
  data,
  ...over,
});
const FIELDS = [
  { name: 'pose', kind: 'json' as const },
  {
    name: 'small',
    kind: 'json' as const,
    wire: { precision: 'float32' as const },
  },
  { name: 'text', kind: 'json' as const, wire: { mode: 'json' as const } },
  { name: 'raw', kind: 'json' as const, wire: { mode: 'binary' as const } },
  {
    name: 'both',
    kind: 'json' as const,
    wire: { precision: 'float32' as const, mode: 'binary' as const },
  },
  { name: 'ordered', kind: 'json' as const, wire: { keepOrder: true } },
];
const shapes = (id: string) => new Shapes({ id, fields: () => FIELDS });
/** Sends from A to B, over a link that delivers. */
function pair() {
  const [a, b] = [shapes('A'), shapes('B')];
  let told = 0;
  const send = (msg: OpEnvelope): 'json' | number => {
    const f = a.encode('B', msg);
    if (!f) return 'json';
    if (f.shape) {
      told++;
      b.learn('A', JSON.parse(JSON.stringify(f.shape)));
    }
    const got = b.decode('A', decodeFrame(f.frame)!);
    expect(got).toEqual(JSON.parse(encode(msg)));
    return decodeFrame(f.frame)!.payload.length;
  };
  /** How each was sent: j(son), b(inary), and B(inary) after a new shape. */
  const run = (...datas: unknown[]) =>
    datas
      .map((d) => {
        const was = told;
        const r = send(op(d));
        return r === 'json' ? 'j' : told > was ? 'B' : 'b';
      })
      .join('');
  return { a, b, send, run };
}
const xyz = (x: number) => ({ x, y: x / 3, z: -x });
const times = <T>(n: number, f: (i: number) => T): T[] =>
  Array.from({ length: n }, (_, i) => f(i));

describe('when values become frames', () => {
  it('once their keys have settled; the keys go once', () => {
    const { run } = pair();
    expect(run(...times(6, xyz))).toBe('jjBbbb');
  });

  it('a key that drops out changes nothing; a new one is JSON until it has settled, then part of it', () => {
    const { run } = pair();
    run(...times(5, xyz));
    expect(run({ x: 1 }, { y: 2, z: 1 }, xyz(1))).toBe('bbb');
    expect(run({ ...xyz(1), w: 1 }, xyz(1), xyz(2))).toBe('jbb');
    const w = times(6, (i) => ({ ...xyz(i), w: i }));
    expect(run(...w)).toMatch(/^j*Bb+$/);
    expect(run(xyz(1), { w: 3 })).toBe('bb');
  });

  it('what never settles stays JSON, and does less and less', () => {
    const { run } = pair();
    expect(run(...times(300, (i) => ({ ...xyz(i), [`k${i}`]: i })))).toBe(
      'j'.repeat(300)
    );
    // Settling a little each time.
    const how = run(
      ...times(3000, (i) => ({ ...xyz(i), [`n${Math.floor(i / 20)}`]: i }))
    );
    expect(how.match(/B/g)!.length).toBeLessThan(8);
  });

  it('a key long gone goes with the next shape', () => {
    const { a, run, send } = pair();
    run(
      ...times(5, (i) => ({ ...xyz(i), old: [i, { deep: i }], arr: [i, i, i] }))
    );
    run(...times(1100, (i) => ({ ...xyz(i), arr: [i] })));
    let shape: ShapeMsg | undefined;
    for (let i = 0; i < 12 && !shape; i++)
      shape = a.encode('C', op({ ...xyz(i), arr: [i], add: i }))?.shape;
    // (C is told what was in use until the new one is.)
    for (let i = 0; i < 12; i++)
      shape =
        a.encode('C', op({ ...xyz(i), arr: [i], add: i }))?.shape ?? shape;
    expect(shape!.cols.map((c) => c[0].join('.'))).toEqual([
      'x',
      'y',
      'z',
      'arr.0',
      'add',
    ]);
    a.forget('B');
    // And comes back like any other.
    for (let i = 0; i < 40; i++)
      send(op({ ...xyz(i), arr: [i, i, i], old: [i, { deep: i }] }));
    expect(run({ ...xyz(1), arr: [1, 2, 3], old: [1, { deep: 2 }] })).toBe('b');
  });

  it('small things and single values are JSON', () => {
    const { run } = pair();
    expect(run(...times(5, (i) => ({ x: i })))).toBe('jjjjj');
    expect(run(...times(5, (i) => i))).toBe('jjjjj');
  });

  it('nothing of one document shows in the shape of another', () => {
    const { a } = pair();
    for (const id of ['secret', 'd'])
      for (let i = 0; i < 4; i++) {
        const f = a.encode('B', op({ ...xyz(i), [id]: `${id}!` }, { id }));
        if (id === 'd' && f?.shape)
          expect(JSON.stringify(f.shape)).not.toContain('secret');
        if (i === 3) expect(f).toBeDefined();
      }
  });

  it('only what this peer wrote itself, or got as a frame', () => {
    const { a } = pair();
    for (let i = 0; i < 6; i++)
      expect(a.encode('B', op(xyz(i), { origin: 'C' }))).toBeUndefined();
  });

  it('data written again after it was changed is sent as it is', () => {
    const { run, send } = pair();
    run(...times(4, xyz));
    const data = xyz(0);
    for (let i = 0; i < 6; i++) {
      data.x = i;
      expect(send(op(data))).not.toBe('json'); // (compares what arrives)
    }
  });
});

describe('a frame says exactly what the JSON would', () => {
  const VALUES: [string, (i: number) => unknown][] = [
    [
      'numbers',
      (i) => ({
        a: 0.1 * i,
        b: -0,
        c: 1e300,
        d: 5e-324,
        e: 2 ** 53 - 1,
        f: NaN,
        g: Infinity,
      }),
    ],
    [
      'one that stops being a number',
      (i) => ({
        ...xyz(i),
        v: [1, 'a', null, { k: 1 }, [], {}, true, NaN][i % 8],
      }),
    ],
    ['empty ones', (i) => ({ ...xyz(i), o: {}, l: [], n: null, s: '' })],
    [
      'texts',
      (i) => ({
        ...xyz(i),
        same: 'ä "x"\n',
        other: `é${i}`,
        long: 'x'.repeat(1000),
      }),
    ],
    [
      'lists',
      (i) => ({
        ...xyz(i),
        l: times(i % 4, (j) => ({ [j % 2 ? 'p' : 'q']: j, i })),
      }),
    ],
    [
      'lists whose items change keys',
      (i) => [i % 2 ? { p: 1 } : { q: 1 }, { p: 2 }, { r: i }],
    ],
    [
      'undefined, functions, holes',
      (i) => ({
        ...xyz(i),
        u: undefined,
        f: () => 1,
        l: [undefined, () => 1, i],
        n: { u: undefined },
      }),
    ],
    [
      'dates and classes',
      (i) => ({
        ...xyz(i),
        d: new Date(i),
        c: new (class {
          z = i;
        })(),
        m: new Map([[1, 2]]),
      }),
    ],
    [
      'odd keys',
      (i) => ({
        '': i,
        '1': i,
        'a.b': i,
        'a\\': i,
        constructor: i,
        toString: i,
        length: i,
      }),
    ],
    ['typed arrays', (i) => ({ ...xyz(i), t: new Float32Array([i, 2]) })],
    [
      'deep',
      (i) => times(60, (x) => x).reduce((a: unknown, x) => ({ x, a, i }), i),
    ],
  ];
  it.each(VALUES)('%s', (_n, make) => {
    const { run } = pair();
    const how = run(...times(200, make)); // (each compared with its JSON)
    expect(how).toMatch(/b{5}/);
  });

  it('whatever it is', () => {
    let seed = 7;
    const rnd = (n: number) => (seed = (seed * 48271) % 2147483647) % n;
    const value = (d: number): unknown => {
      const k = rnd(d > 3 ? 6 : 9);
      if (k < 3) return rnd(2) ? rnd(1000) / 7 : rnd(5) - 2;
      if (k < 6) return [null, true, false, 'x', '', 'yy'][rnd(6)];
      if (k === 6) return times(rnd(4), () => value(d + 1));
      return Object.fromEntries(
        times(rnd(5), () => ['abcdef'[rnd(6)], value(d + 1)])
      );
    };
    let binary = 0;
    for (let s = 0; s < 60; s++) {
      const { run } = pair();
      const base = times(4, () => value(0)).filter(
        (v) => v && typeof v === 'object'
      ) as object[];
      if (!base.length) continue;
      const how = run(
        ...times(80, () => ({
          ...xyz(rnd(9)),
          v: base[rnd(base.length)],
          w: rnd(6) ? 1 : value(1),
        }))
      );
      binary += how.match(/b/gi)?.length ?? 0;
    }
    expect(binary).toBeGreaterThan(1000);
  });

  it('lists of writes, in any order and signed as they are', () => {
    let seed = 11;
    const rnd = (n: number) => (seed = (seed * 48271) % 2147483647) % n;
    let binary = 0;
    for (let s = 0; s < 80; s++) {
      const [a, b] = [shapes('A'), shapes('B')];
      const paths = ['p', 'q.a', '1', '0', 'q.b'].slice(0, 2 + rnd(4));
      let order = paths;
      for (let i = 0; i < 80; i++) {
        if (!rnd(12)) order = [...paths].sort(() => rnd(3) - 1);
        const data = order
          .filter(() => rnd(8))
          .map((path) => ({
            path,
            value: rnd(5)
              ? Object.fromEntries(
                  ['x', 'y', 'z']
                    .filter(() => rnd(9))
                    .map((k) => [k, rnd(99) / 7])
                )
              : rnd(9),
          }));
        const m = op(data, {
          op: rnd(2) ? 'layer' : 'fields',
          path: undefined,
        });
        const f = a.encode('B', m);
        if (!f) continue;
        binary++;
        if (f.shape) b.learn('A', f.shape);
        const got = b.decode('A', decodeFrame(f.frame)!)!;
        expect(canonical(got)).toBe(canonical(m));
      }
    }
    expect(binary).toBeGreaterThan(300);
  });

  it('lists of writes, once the first key of one is long gone', () => {
    const [a, b] = [shapes('A'), shapes('B')];
    let told = 0;
    for (let i = 0; i < 1200; i++) {
      const data = [
        { path: 'p', value: i < 5 ? { old: i, x: i } : { y: i, z: i } },
        { path: 'q', value: i < 1150 ? { x: i } : { x: i, add: i } },
      ];
      const m = op(data, { op: 'layer', path: undefined });
      const f = a.encode('B', m);
      if (f?.shape) (told++, b.learn('A', f.shape));
      if (f) expect(b.decode('A', decodeFrame(f.frame)!)).toEqual(m);
    }
    expect(told).toBe(3);
  });

  it('it is known whether one holds a blob reference', () => {
    const [a, b] = [shapes('A'), shapes('B')];
    const got = (make: (i: number) => object, path: string) =>
      times(4, (i) => a.encode('B', op(make(i), { path })))
        .flatMap((f) => {
          if (f?.shape) b.learn('A', f.shape);
          return f ? [b.decode('A', decodeFrame(f.frame)!)!.data] : [];
        })
        .map(withoutBlobs);
    const ref = { $blob: 'a'.repeat(64), size: 1, mime: 'x/y' };
    expect(got(xyz, 'pose')).toEqual([true, true]);
    expect(got((i) => ({ ...xyz(i), ref }), 'pose.b')).toEqual([false, false]);
    // Deeper than a shape goes.
    const deep = times(40, (x) => x).reduce((o: object) => ({ o }), ref);
    expect(got((i) => ({ ...xyz(i), deep }), 'pose.c')).toEqual([false, false]);
  });

  it('`__proto__` as a key stays JSON', () => {
    const { run } = pair();
    expect(
      run(
        ...times(6, (i) => JSON.parse(`{"a":${i},"b":1,"__proto__":{"c":1}}`))
      )
    ).toBe('jjjjjj');
  });

  it('lists of writes: by path; one that drops out changes nothing', () => {
    const { a, b } = pair();
    const go = (data: unknown) => {
      const m = op(data, { op: 'layer', path: undefined });
      const f = a.encode('B', m);
      if (!f) return 'j';
      if (f.shape) b.learn('A', f.shape);
      expect(b.decode('A', decodeFrame(f.frame)!)).toEqual(m);
      return f.shape ? 'B' : 'b';
    };
    const w = (i: number, ...paths: string[]) =>
      paths.map((path) => ({ path, value: path === 'n' ? i : xyz(i) }));
    expect(times(5, (i) => go(w(i, 'p.a', 'p.b', 'n'))).join('')).toBe('jjBbb');
    expect(go(w(1, 'p.b', 'n'))).toBe('b');
    expect(go([{ path: 'p.a', gone: true }])).toBe('j');
    expect(go([{ path: 'n', value: 1, v: { t: 1, c: 0, n: 'A' } }])).toBe('j');
    expect(go(w(2, 'p.a', 'p.b', 'n'))).toBe('b');
    // The order in which these are made matters.
    expect(times(9, (i) => go(w(i, 'p.a', 'p.a.x', 'n'))).join('')).toBe(
      'j'.repeat(9)
    );
  });
});

describe('what a field can ask for', () => {
  const size = (path: string, make: (i: number) => unknown) => {
    const { send } = pair();
    return times(5, (i) => send(op(make(i), { path })));
  };

  it('float32: 4 bytes a number, if its writer rounded it; else nothing is lost', () => {
    const many = (f: (n: number) => number) => (i: number) =>
      Object.fromEntries(times(50, (k) => [`k${k}`, f((i + k) / 7)]));
    const exact = size('pose', many(Math.fround)).pop() as number;
    const small = size('small', many(Math.fround)).pop() as number;
    expect(exact - small).toBe(50 * 4);
    expect(
      size(
        'small',
        many((n) => n)
      ).pop()
    ).toBeGreaterThanOrEqual(exact);
  });

  it('json: never a frame. binary: from the first one', () => {
    // (Compared with its JSON: what wasn't rounded isn't by the frame.)
    expect(size('both', (i) => ({ a: 0.1 + i }))).not.toContain('json');
    expect(size('text', xyz)).toEqual(times(5, () => 'json'));
    expect(size('raw', xyz)).not.toContain('json');
  });

  it('keepOrder: another order is another shape', () => {
    const { a, b } = pair();
    const go = (data: object, path: string) => {
      const f = a.encode('B', op(data, { path }));
      if (!f) return Object.keys(data).join('');
      if (f.shape) b.learn('A', f.shape);
      return Object.keys(
        b.decode('A', decodeFrame(f.frame)!)!.data as object
      ).join('');
    };
    const orders = [
      ...times(6, () => 'abc'),
      ...times(9, () => 'cab'),
      'ab',
      'cb',
      'cdab',
    ];
    const obj = (o: string) => Object.fromEntries([...o].map((k) => [k, 1.5]));
    expect(orders.map((o) => go(obj(o), 'ordered'))).toEqual(orders);
    expect(orders.map((o) => go(obj(o), 'pose'))).not.toEqual(orders);
  });

  it('rounds only what is in such a field', () => {
    const r = (o: string, p: string | undefined, d: unknown) =>
      roundFloats(FIELDS, o, p, d);
    const f = Math.fround(0.1);
    expect(r('patch', 'small.a', { x: 0.1, l: [0.1, 'a'] })).toEqual({
      x: f,
      l: [f, 'a'],
    });
    expect(r('patch', 'pose', { x: 0.1 })).toEqual({ x: 0.1 });
    expect(r('upsert', undefined, { small: 0.1, pose: 0.1 })).toEqual({
      small: f,
      pose: 0.1,
    });
    expect(
      r('fields', undefined, [
        { path: 'small.x', value: 0.1 },
        { path: 'pose', value: 0.1 },
        { path: 'small.y', gone: true },
      ])
    ).toEqual([
      { path: 'small.x', value: f },
      { path: 'pose', value: 0.1 },
      { path: 'small.y', gone: true },
    ]);
  });

  it('is part of the declaration; a time can’t be float32', () => {
    @model('m')
    class M {
      @field('uuid') id!: string;
      @wire({ precision: 'float32' }) @field('json') p!: object;
    }
    expect(modelOf(M).decl.fields![1]).toEqual({
      name: 'p',
      kind: 'json',
      wire: { precision: 'float32' },
    });
    @model('n')
    class N {
      @field('uuid') id!: string;
      @wire({ precision: 'float32' })
      @clockField()
      @field('timestamp')
      at!: number;
    }
    expect(() => modelOf(N)).toThrow(/a time \('at'\) doesn't fit float32/);
  });
});

describe('nonsense is refused', () => {
  const good = () => {
    const { a } = pair();
    let f;
    for (let i = 0; i < 3; i++)
      f = a.encode('B', op({ ...xyz(1), l: [1, 2], s: i }));
    return { shape: f!.shape!, frame: decodeFrame(f!.frame)! as Frame };
  };
  it.each([
    ['no columns', { cols: 1 }],
    ['a kind there isn’t', { cols: [[['a'], 'q']] }],
    ['a prototype', { cols: [[['__proto__', 'a'], 'n']] }],
    ['an index out of range', { cols: [[[1e9], 'n']] }],
    ['a write without a path', { list: true, cols: [[[0], 'n']] }],
    ['a constant that isn’t one', { cols: [[['a'], 'c', {}]] }],
    ['a number', { n: 'x' }],
  ])('a shape: %s', (_n, over) => {
    expect(() =>
      shapes('B').learn('A', { ...good().shape, ...over } as never)
    ).toThrow(/malformed shape/);
  });

  it('a frame: cut short, too long, not a number, with a gap in a list', () => {
    const { shape, frame } = good();
    const b = shapes('B');
    b.learn('A', shape);
    expect(b.decode('A', frame)).toBeDefined();
    const with_ = (payload: Uint8Array) => () =>
      b.decode('A', { ...frame, payload });
    expect(with_(frame.payload.slice(0, -1))).toThrow(/malformed frame/);
    expect(with_(new Uint8Array([...frame.payload, 0]))).toThrow(
      /malformed frame/
    );
    expect(with_(new Uint8Array(0))).toThrow();
    const nan = frame.payload.slice();
    new DataView(nan.buffer).setFloat64(1, NaN, true);
    expect(with_(nan)).toThrow(/malformed frame/);
    const i = shape.cols.findIndex((c) => c[0][0] === 'l');
    const gap = new Uint8Array([
      ...frame.payload.slice(0, 1 + 8 * i),
      ...frame.payload.slice(9 + 8 * i),
    ]);
    gap[0] &= ~(1 << i);
    expect(with_(gap)).toThrow(/malformed frame/);
  });
});

// --- between peers ---------------------------------------------------------------

const live = defineChannel('live', { type: 'preview', signed: false });
@model('doc', {
  channels: ['committed', 'runtime', 'preview', live],
  parents: ['home', 'doc'],
})
class Doc {
  @field('uuid') id!: string;
  @wire({ precision: 'float32' }) @field('json') pose!: Record<string, unknown>;
  @field('json') other!: Record<string, unknown>;
}

interface Tap {
  /** What went over the link: JSON messages and frames. */
  json: MeshMessage[];
  frames: { frame: Frame; lossy: boolean }[];
  /** Shapes and frames, by number, as they were sent. */
  order: string[];
  /** Lossy frames and shapes wait here while it is set. */
  hold?: (() => void)[];
}
const taps = (): Tap => ({ json: [], frames: [], order: [] });
/** The transport, noting what is sent over it. */
function tapped(inner: MeshTransport, tap: Tap): MeshTransport {
  return {
    stop: () => inner.stop(),
    start: (h) =>
      inner.start({
        ...h,
        peerConnected: (id, link) =>
          h.peerConnected(id, {
            ...link,
            send: (m) => {
              tap.json.push(m);
              if (m.t === 'shape') tap.order.push(`shape ${m.n}`);
              if (m.t === 'shape' && tap.hold)
                tap.hold.push(() => link.send(m));
              else link.send(m);
            },
            sendFrame: (f, lossy) => {
              tap.order.push(`frame ${decodeFrame(f)!.header.shape}`);
              tap.frames.push({ frame: decodeFrame(f.slice())!, lossy });
              link.sendFrame!(f, lossy);
            },
          }),
      }),
  };
}
const links: LoopbackPair[] = [];
afterEach(() => void links.splice(0));
const settle = async () => {
  for (let i = 0; i < 12; i++) {
    for (const l of links) await l.flush();
    await new Promise((r) => setTimeout(r, 0));
  }
};
const peer = (id: string): MeshPeer => {
  const p = createMeshPeer({ identity: { peerId: id }, models: [Doc] });
  onTestFinished(() => p.close());
  return p;
};
const join = (x: MeshPeer, y: MeshPeer) => {
  const l = createLoopbackPair(x.id, y.id);
  links.push(l);
  const [xy, yx] = [taps(), taps()];
  x.addTransport(tapped(l.a, xy));
  y.addTransport(tapped(l.b, yx));
  return { l, xy, yx };
};
const docs = (p: MeshPeer) => p.collection(Doc);
const bones = (i: number, n = 55) =>
  Object.fromEntries(
    times(n, (k) => [`bone${k}`, times(4, (j) => Math.sin(i + k * 4 + j))])
  );

/** Tab T of H writes; S, which H shares with, passes on to its tab U. */
async function world() {
  const [h, tb, s, u] = ['H', 'H#t', 'S', 'S#u'].map(peer);
  h.grants.grant(atHome('H', 'H', ['doc'], RUCD));
  h.grants.grant(atHome('H', 'S', ['doc'], RUCD));
  const ht = join(h, tb);
  const hs = join(h, s);
  const su = join(s, u);
  for (const p of [tb, s, u]) void p.subscribe({ types: ['doc'] });
  await settle();
  docs(h).create({ id: 'd', pose: {}, other: {} } as Doc, {
    parent: home('H'),
  });
  await settle();
  const play = async (from: number, to: number, channel = 'live') => {
    for (let i = from; i < to; i++) {
      docs(tb).set('d', 'pose', bones(i), { channel });
      await settle();
      for (const p of [h, s, u, tb])
        expect(docs(p).get('d')!.pose, p.id).toEqual(docs(tb).get('d')!.pose);
    }
  };
  return { h, tb, s, u, ht, hs, su, play };
}
const shapesIn = (tap: Tap) =>
  tap.json.filter((m) => m.t === 'shape') as ShapeMsg[];

describe('between peers', () => {
  it('servers pass on the bytes as they came, and the shape ahead of them, once', async () => {
    const w = await world();
    await w.play(0, 8);
    const first = w.ht.yx.frames;
    expect(first.length).toBe(6);
    for (const hop of [w.hs.xy, w.su.xy]) {
      expect(hop.frames.map((f) => f.frame.payload)).toEqual(
        first.map((f) => f.frame.payload)
      );
      expect(hop.frames.map((f) => f.frame.header.shape)).toEqual(
        first.map((f) => f.frame.header.shape)
      );
      expect(hop.frames[0].frame.header).toMatchObject({
        t: 'op',
        rtype: 'doc',
        id: 'd',
        ch: 'live',
        origin: 'H#t',
      });
      expect(hop.frames.every((f) => f.lossy)).toBe(true);
      expect(shapesIn(hop)).toEqual(shapesIn(w.ht.yx));
      expect(shapesIn(hop).length).toBe(1);
      const { n } = shapesIn(hop)[0];
      expect(hop.order.slice(0, 2)).toEqual([`shape ${n}`, `frame ${n}`]);
    }
    // Not back to who wrote it.
    expect(w.ht.xy.frames).toEqual([]);
  });

  it('signed ones: the home checks the frame’s values, and readers get no signature', async () => {
    const w = await world();
    await w.play(0, 6, 'preview');
    expect(w.ht.yx.frames.length).toBe(4);
    expect(w.ht.yx.frames[0].frame.header.sig).toEqual(expect.any(String));
    expect(w.hs.xy.frames.map((f) => f.frame.payload)).toEqual(
      w.ht.yx.frames.map((f) => f.frame.payload)
    );
    expect(w.hs.xy.frames[0].frame.header.sig).toBeUndefined();
    // Changed on the way, it is refused.
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const { frame } = w.ht.yx.frames[3];
    const payload = frame.payload.slice();
    payload[payload.length - 2] ^= 1;
    const before = docs(w.h).get('d')!.pose;
    const v = frame.header.v as { t: number };
    w.h['core'].linking.onValues('H#t', () => [
      w.h['core'].shapes.decode('H#t', {
        header: { ...frame.header, v: { ...v, t: v.t + 1 } },
        payload,
      })!,
    ]);
    expect(docs(w.h).get('d')!.pose).toEqual(before);
    warn.mockRestore();
  });

  it('several paths at once, written in another order', async () => {
    const w = await world();
    const [p, o] = [xyz(1), xyz(2)];
    for (let i = 0; i < 16; i++) {
      const [pose, other] = [
        { ...p, x: i },
        { ...o, y: i },
      ];
      docs(w.tb).update('d', i % 8 < 4 ? { pose, other } : { other, pose }, {
        channel: 'preview',
      });
      await settle();
      for (const x of [w.h, w.s, w.u])
        expect(docs(x).get('d'), `${x.id} ${i}`).toEqual(docs(w.tb).get('d'));
    }
    expect(w.ht.yx.frames.length).toBeGreaterThan(0);
  });

  it('a link that comes back is told again', async () => {
    const w = await world();
    await w.play(0, 5);
    for (const { l } of [w.hs, w.ht]) {
      l.disconnect();
      await settle();
      l.connect();
      await settle();
      const n = [shapesIn(w.hs.xy).length, shapesIn(w.ht.yx).length];
      await w.play(5, 9);
      const now = [shapesIn(w.hs.xy).length, shapesIn(w.ht.yx).length];
      expect(now).toEqual(l === w.hs.l ? [n[0] + 1, n[1]] : [n[0], n[1] + 1]);
    }
  });

  it('a frame that overtakes its shape waits for it', async () => {
    const w = await world();
    w.hs.xy.hold = [];
    for (let i = 0; i < 5; i++)
      docs(w.tb).set('d', 'pose', bones(i), { channel: 'live' });
    await settle();
    expect(w.hs.xy.frames.length).toBe(3);
    expect(docs(w.s).get('d')!.pose).not.toEqual(docs(w.tb).get('d')!.pose);
    w.hs.xy.hold.forEach((go) => go());
    await settle();
    expect(docs(w.s).get('d')!.pose).toEqual(docs(w.tb).get('d')!.pose);
    expect(docs(w.u).get('d')!.pose).toEqual(docs(w.tb).get('d')!.pose);
  });

  it('float32 rounds on channels that aren’t saved, at the writer too; saved values stay exact', async () => {
    const w = await world();
    docs(w.tb).set('d', 'pose', { a: 0.1 }, { channel: 'preview' });
    docs(w.tb).set('d', 'other', { a: 0.1 }, { channel: 'preview' });
    await settle();
    for (const p of [w.tb, w.h, w.u]) {
      expect(docs(p).get('d')!.pose).toEqual({ a: Math.fround(0.1) });
      expect(docs(p).get('d')!.other).toEqual({ a: 0.1 });
    }
    docs(w.tb).set('d', 'pose', { a: 0.1 });
    await settle();
    for (const p of [w.tb, w.h, w.u])
      expect(docs(p).get('d')!.pose).toEqual({ a: 0.1 });
  });

  it('saved writes too, once repeated; the order among them stays', async () => {
    const w = await world();
    for (let i = 0; i < 30; i++) {
      docs(w.tb).set('d', 'other', {
        x: i,
        y: i / 3,
        z: `${i % 3}`,
        ...(i % 7 ? {} : { [`k${i}`]: i }),
      });
      docs(w.tb).set('d', 'pose', { n: i });
    }
    await settle();
    expect(w.ht.yx.frames.length).toBeGreaterThan(5);
    expect(w.ht.yx.frames.every((f) => !f.lossy)).toBe(true);
    for (const p of [w.h, w.s, w.u])
      expect(docs(p).get('d')).toEqual(docs(w.tb).get('d'));
  });

  it('a transport that can’t gets JSON', async () => {
    const [h, tb] = ['H', 'H#t'].map(peer);
    h.grants.grant(atHome('H', 'H', ['doc'], RUCD));
    const l = createLoopbackPair('H', 'H#t');
    links.push(l);
    const without = (i: MeshTransport): MeshTransport => ({
      stop: () => i.stop(),
      start: (x) =>
        i.start({
          ...x,
          peerConnected: (id, k) => x.peerConnected(id, { send: k.send }),
        }),
    });
    h.addTransport(without(l.a));
    tb.addTransport(without(l.b));
    void tb.subscribe({ types: ['doc'] });
    docs(h).create({ id: 'd', pose: {}, other: {} } as Doc);
    await settle();
    for (let i = 0; i < 6; i++)
      docs(tb).set('d', 'pose', bones(i), { channel: 'live' });
    await settle();
    expect(docs(h).get('d')!.pose).toEqual(docs(tb).get('d')!.pose);
  });

  it('how large a pose frame is', async () => {
    const w = await world();
    for (let i = 0; i < 6; i++)
      docs(w.tb).set('d', 'pose', bones(i), { channel: 'live' });
    await settle();
    const { frame } = w.ht.yx.frames.at(-1)!;
    const json = w.ht.yx.json.filter((m) => m.t === 'op').at(-1)!;
    // 55 bones of 4 numbers: 880 bytes of float32, and which are there.
    expect(frame.payload.length).toBeLessThanOrEqual(880 + 64);
    expect(encode(json).length).toBeGreaterThan(4000);
  });
});
