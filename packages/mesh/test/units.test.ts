/**
 * Subscriptions by unit (units.ts; 0.4 decision 10). S holds projects ⊃
 * folders ⊃ scenes (lazy) ⊃ nodes; projects are lazy too. Tabs have nothing of
 * their own and read.
 */
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import type { LoadRequest } from '../src/collection.js';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { field, model } from '../src/model.js';
import { createMeshPeer, type MeshPeer, type MeshPeerConfig } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage, SubOkMsg } from '../src/wire.js';
import { colOf, declare } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

interface Doc {
  id: string;
  x?: number;
}
const decls = {
  project: { lazy: true },
  folder: { parents: ['project', 'folder'] },
  scene: { lazy: true, parents: ['project', 'folder'] },
  node: { parents: ['scene', 'node'], channels: ['committed', 'runtime'] },
  tag: { parents: ['node', 'folder'] },
  note: {},
};
const TYPES = Object.keys(decls);
const models = declare(decls as never);
const at = (rtype: string, id: string) => ({ parent: { rtype, id } });
const col = (p: MeshPeer, t: string) => colOf<Doc>(p, t);
const IDLE = 1000;

/** Everything `p` holds of the app's types. */
const held = (p: MeshPeer) =>
  TYPES.flatMap((t) => col(p, t).all().map((d) => d.id)).sort().join(' ');

const tapped = (t: MeshTransport, log: MeshMessage[]): MeshTransport => ({
  start: (h) =>
    t.start({
      ...h,
      message: (from, m) => {
        log.push(m);
        h.message(from, m);
      },
    }),
  stop: () => t.stop(),
});

function net() {
  const links: LoopbackPair[] = [];
  const time = { now: Date.now() };
  const peer = (id: string, cfg: Partial<MeshPeerConfig> = {}) => {
    const p = createMeshPeer({
      identity: { peerId: id },
      models,
      ackTimeoutMs: 500,
      unitIdleMs: IDLE,
      now: () => time.now,
      ...cfg,
    });
    onTestFinished(() => p.close());
    return p;
  };
  /** What each side of a link received. */
  const join = (x: MeshPeer, y: MeshPeer) => {
    const l = createLoopbackPair(x.id, y.id);
    links.push(l);
    const [atX, atY]: MeshMessage[][] = [[], []];
    x.addTransport(tapped(l.a, atX));
    y.addTransport(tapped(l.b, atY));
    return { l, atX, atY };
  };
  const flush = async () => {
    for (let i = 0; i < 12; i++) {
      for (const l of links) await l.flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  /** `ms` pass on `p`, in steps like its timer's. */
  const idle = async (p: MeshPeer, ms: number) => {
    for (let left = ms; left > 0; left -= IDLE / 4) {
      time.now += Math.min(left, IDLE / 4);
      p['core'].units['sweep']();
    }
    await flush();
  };
  return { peer, join, flush, idle, time };
}

/** p1 ⊃ f1 ⊃ (t0, s1 ⊃ n1 ⊃ (n2, t1)); p1 ⊃ s2 ⊃ n3; p2 ⊃ s3 ⊃ n4; note k. */
function fill(s: MeshPeer) {
  const add = (t: string, id: string, up?: [string, string]) =>
    col(s, t).create({ id, x: 0 }, up ? at(...up) : { parent: home(s.id) });
  add('project', 'p1');
  add('folder', 'f1', ['project', 'p1']);
  add('tag', 't0', ['folder', 'f1']);
  add('scene', 's1', ['folder', 'f1']);
  add('node', 'n1', ['scene', 's1']);
  add('node', 'n2', ['node', 'n1']);
  add('tag', 't1', ['node', 'n1']);
  add('scene', 's2', ['project', 'p1']);
  add('node', 'n3', ['scene', 's2']);
  add('project', 'p2');
  add('scene', 's3', ['project', 'p2']);
  add('node', 'n4', ['scene', 's3']);
  add('note', 'k');
}

async function world(types = TYPES, cfg: Partial<MeshPeerConfig> = {}) {
  const w = net();
  const s = w.peer('S');
  fill(s);
  s.grants.grant(atHome('S', 'S', types, RUCD, { id: 'tabs' }));
  const t = w.peer('S#t', cfg);
  const { l, atX: atS, atY: atT } = w.join(s, t);
  await w.flush();
  atS.length = atT.length = 0;
  const subs = () => atS.filter((m) => m.t === 'sub').length;
  const snapshots = () =>
    atT.filter((m): m is SubOkMsg => m.t === 'sub_ok' && m.docs.length > 0).length;
  return { ...w, s, t, l, atS, atT, subs, snapshots };
}

describe('a read subscribes its unit', () => {
  it('whole, whatever the types, down to the next lazy documents', async () => {
    const w = await world();
    expect(held(w.t)).toBe('');
    expect(col(w.t, 'node').get('n2')).toBeUndefined();
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    // Reads in it are synchronous and ask for nothing; it stays current.
    expect(col(w.t, 'node').children('n1').map((d) => d.id)).toEqual(['n2']);
    expect(col(w.t, 'scene').get('s1')).toBeTruthy();
    col(w.s, 'node').set('n2', 'x', 5);
    col(w.s, 'tag').create({ id: 't2' }, at('node', 'n2'));
    await w.flush();
    expect(col(w.t, 'node').get('n2')?.x).toBe(5);
    expect(held(w.t)).toBe('n1 n2 s1 t1 t2');
    expect(w.subs()).toBe(1);

    expect(col(w.t, 'folder').get('f1')).toBeUndefined();
    await w.flush();
    expect(held(w.t)).toBe('f1 n1 n2 p1 s1 t0 t1 t2');
    expect(w.subs()).toBe(2);
  });

  it('once, however many ask, also before the answer', async () => {
    const w = await world();
    for (let i = 0; i < 3; i++)
      for (const id of ['n1', 'n2']) col(w.t, 'node').get(id);
    col(w.t, 'node').subtree('s1');
    col(w.t, 'tag').children('n1');
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    // Which unit an id is in only S knows: one question for each, one answer.
    expect(w.subs()).toBe(3);
    expect(w.snapshots()).toBe(1);
    expect([...w.t['core'].subs.interests.values()]).toHaveLength(1);
    expect(w.s['core'].serving.inSubs.get('S#t')).toHaveLength(1);
  });

  it('listing asks too, also below a document not here; reading one that is, doesn’t', async () => {
    const w = await world();
    void w.t.subscribe({ types: ['scene'] });
    await w.flush();
    expect(held(w.t)).toBe('s1 s2 s3');
    col(w.t, 'scene').get('s1');
    await w.flush();
    expect(held(w.t)).toBe('s1 s2 s3');
    expect(col(w.t, 'node').subtree('s1')).toEqual([]);
    expect(col(w.t, 'node').isComplete('s1')).toBe(false);
    await w.flush();
    expect(col(w.t, 'node').subtree('s1').map((d) => d.id)).toEqual(['n1', 'n2']);
    expect(col(w.t, 'node').isComplete('s1')).toBe(true);
    // Nothing of p1 is here.
    col(w.t, 'folder').children('p1');
    await w.flush();
    expect(col(w.t, 'folder').children('p1').map((d) => d.id)).toEqual(['f1']);
  });

  it('observing does', async () => {
    const w = await world();
    const seen: string[] = [];
    col(w.t, 'node').observe('n1', (c) => seen.push(c.id));
    col(w.t, 'node').observe({ subtree: 's2' }, (c) => seen.push(c.id));
    await w.flush();
    expect(seen.sort()).toEqual(['n1', 'n3']);
  });

  it('not where a subscription by type covers it, nor for types never in one', async () => {
    const w = await world();
    col(w.t, 'note').get('k');
    await w.flush();
    expect(w.subs()).toBe(0);
    void w.t.subscribe({ types: ['node'] });
    void w.t.subscribe({ types: ['tag'], root: { rtype: 'scene', id: 's1' } });
    await w.flush();
    expect(w.subs()).toBe(2);
    col(w.t, 'node').get('nope');
    col(w.t, 'node').children('n3');
    col(w.t, 'tag').children('n1');
    await w.flush();
    expect(w.subs()).toBe(2);
    col(w.t, 'tag').children('n3');
    await w.flush();
    expect(w.subs()).toBe(3);
  });

  it('through a base class too', async () => {
    const w = net();
    @model('thing', { lazy: true })
    class Thing {
      @field('uuid') id!: string;
    }
    @model('scene', { lazy: true })
    class Scene extends Thing {}
    @model('node', { parents: ['scene'] })
    class Node {
      @field('uuid') id!: string;
    }
    const m = [Thing, Scene, Node];
    const s = w.peer('S', { models: m });
    col(s, 'scene').create({ id: 's1' });
    col(s, 'node').create({ id: 'n1' }, at('scene', 's1'));
    s.grants.grant(atHome('S', 'S', ['thing', 'scene', 'node'], RUCD));
    const t = w.peer('S#t', { models: m });
    w.join(s, t);
    await w.flush();
    expect(col(t, 'thing').get('s1')).toBeUndefined();
    await w.flush();
    expect(col(t, 'thing').get('s1')?.id).toBe('s1');
    expect(col(t, 'node').get('n1')?.id).toBe('n1');
  });

  it('brings what the grants let it read, and more once they do', async () => {
    const w = await world(['node']);
    col(w.t, 'node').get('n1');
    await w.flush();
    expect(held(w.t)).toBe('n1 n2');
    w.s.grants.grant(atHome('S', 'S', TYPES, RUCD, { id: 'tabs' }));
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    w.s.grants.revoke('tabs');
    await w.flush();
    expect(held(w.t)).toBe('');
  });
});

describe('what isn’t there', () => {
  it('is told from what is on its way, and arrives once it is made', async () => {
    const w = await world();
    const nodes = col(w.t, 'node');
    expect(nodes.get('new')).toBeUndefined();
    expect(nodes.isLoading('new')).toBe(true);
    expect(await Promise.race([nodes.load('new'), w.flush().then(() => 'flushed')]))
      .toBeUndefined();
    expect(nodes.isLoading('new')).toBe(false);
    expect(await Promise.all([nodes.load('n4'), w.flush()])).toMatchObject([
      { id: 'n4' },
      undefined,
    ]);
    col(w.s, 'node').create({ id: 'new' }, at('scene', 's2'));
    await w.flush();
    expect(nodes.get('new')).toBeTruthy();
    expect(nodes.get('n3')).toBeTruthy();
  });

  it('nobody can say while there is no link', async () => {
    const w = net();
    const s = w.peer('S');
    fill(s);
    s.grants.grant(atHome('S', 'S', TYPES, RUCD));
    const t = w.peer('S#t');
    let got: unknown = 'waiting';
    void col(t, 'node').load('n1').then((d) => (got = d));
    await w.flush();
    expect(got).toBe('waiting');
    w.join(s, t);
    await w.flush();
    expect(got).toMatchObject({ id: 'n1' });
  });
});

describe('how long a unit stays', () => {
  it('for a time after the last read', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    await w.flush();
    await w.idle(w.t, IDLE * 0.75);
    expect(col(w.t, 'tag').get('t1')).toBeTruthy(); // any document of it
    await w.idle(w.t, IDLE * 0.75);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    await w.idle(w.t, IDLE);
    expect(held(w.t)).toBe('');
    expect(w.s['core'].serving.inSubs.get('S#t')).toEqual([]);
    expect(w.t['core'].units['timer']).toBeUndefined();
    // And comes back.
    col(w.t, 'node').get('n1');
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
  });

  it('while something in it is observed; two units don’t hold each other', async () => {
    const w = await world();
    const offs = [
      col(w.t, 'node').observe('n1', () => {}),
      col(w.t, 'node').observe({ subtree: 'n2' }, () => {}),
    ];
    col(w.t, 'node').observe('**', () => {});
    col(w.t, 'folder').get('f1');
    await w.flush();
    await w.idle(w.t, IDLE * 3);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    offs[0]();
    await w.idle(w.t, IDLE * 3);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    offs[1]();
    await w.idle(w.t, IDLE * 0.5);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    await w.idle(w.t, IDLE);
    expect(held(w.t)).toBe('');
  });

  it('until writes to it are answered', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    await w.flush();
    const h = col(w.t, 'node').set('n1', 'x', 9);
    for (let i = 0; i < 12; i++) {
      w.time.now += IDLE / 4;
      w.t['core'].units['sweep']();
    }
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    await w.flush();
    expect(await h.ack).toMatchObject({ status: 'acked' });
    await w.idle(w.t, IDLE * 1.25);
    expect(held(w.t)).toBe('');
  });

  it('on its own timer', async () => {
    const w = await world();
    const t = w.peer('S#u', { unitIdleMs: 100, now: undefined });
    w.join(w.s, t);
    await w.flush();
    col(t, 'node').get('n1');
    await vi.waitFor(() => expect(held(t)).not.toBe(''), { interval: 5 });
    await vi.waitFor(() => expect(held(t)).toBe(''));
  });

  it('asked for again while the old one was ending, it comes whole', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    await w.flush();
    // The second question is answered "you have it", just as it is let go.
    const [first] = w.t['core'].subs.interests.values();
    w.t['core'].units.want({ rtype: 'node', id: 'late' }, []);
    col(w.s, 'node').create({ id: 'late' }, at('scene', 's1'));
    await Promise.resolve();
    first.handle.unsubscribe();
    expect(held(w.t)).toBe('');
    await w.flush();
    expect(held(w.t)).toBe('late n1 n2 s1 t1');
  });
});

describe('subscribe({ unit })', () => {
  const p1 = { unit: { rtype: 'project', id: 'p1' } };

  it('holds a unit until it is unsubscribed; reads in it ask for nothing', async () => {
    const w = await world();
    const [sub] = await Promise.all([w.t.subscribe(p1), w.flush()]);
    expect(held(w.t)).toBe('f1 p1 t0');
    expect(sub.sources()).toEqual(['S']);
    expect(sub.sub).toEqual(p1);
    expect(w.t.status().subscriptions).toEqual([{ sub: p1, sources: ['S'] }]);
    col(w.t, 'folder').children('p1');
    col(w.t, 'scene').children('p1');
    col(w.t, 'tag').subtree('f1');
    await w.idle(w.t, IDLE * 3);
    expect(w.subs()).toBe(1);
    expect(held(w.t)).toBe('f1 p1 t0');
    // A unit that was only read is not the app's.
    col(w.t, 'node').get('n1');
    await w.flush();
    expect(w.t.status().subscriptions).toHaveLength(1);
    sub.unsubscribe();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
  });

  it('beside a read of the same unit, each ends on its own', async () => {
    const w = await world();
    col(w.t, 'tag').get('t0');
    await w.flush();
    const [sub] = await Promise.all([w.t.subscribe(p1), w.flush()]);
    expect(w.snapshots()).toBe(1);
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('f1 p1 t0');
    col(w.s, 'folder').create({ id: 'f2' }, at('project', 'p1'));
    await w.flush();
    expect(held(w.t)).toBe('f1 f2 p1 t0');
    sub.unsubscribe();
    expect(held(w.t)).toBe('');
  });

  it('follows its document to another unit', async () => {
    const w = await world();
    void w.t.subscribe({ unit: { rtype: 'node', id: 'n2' } });
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    col(w.s, 'node').move('n2', { parent: { rtype: 'node', id: 'n3' } });
    await w.flush();
    expect(held(w.t)).toBe('n2 n3 s2');
    // With what it sits below, too.
    col(w.s, 'node').move('n3', { parent: { rtype: 'scene', id: 's3' } });
    await w.flush();
    expect(held(w.t)).toBe('n2 n3 n4 s3');
  });

  it('ends with its signal', async () => {
    const w = await world();
    const stop = new AbortController();
    void w.t.subscribe(p1, { signal: stop.signal });
    await w.flush();
    stop.abort();
    expect(held(w.t)).toBe('');
  });

  it('is refused for what is never in one', async () => {
    const w = await world();
    expect(() => w.t.subscribe({ unit: { rtype: 'odd', id: 'x' } })).toThrow(
      /unknown-type: 'odd'/
    );
    expect(() => w.t.subscribe({ unit: { rtype: 'note', id: 'k' } })).toThrow(
      /no-unit: 'note'/
    );
  });
});

describe('changes while a unit is held', () => {
  it('what moves out goes, and is asked for again where it is now', async () => {
    const w = await world();
    const nodes = col(w.t, 'node');
    nodes.get('n1');
    await w.flush();
    expect(nodes.get('n2')).toBeTruthy();
    col(w.s, 'node').move('n2', { parent: { rtype: 'scene', id: 's2' } });
    await w.flush();
    expect(held(w.t)).toBe('n1 s1 t1');
    expect(nodes.get('n2')).toBeUndefined();
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 n3 s1 s2 t1');
    // A scene that moves takes its unit along; nobody has to ask.
    const subs = w.subs();
    col(w.s, 'scene').move('s2', { parent: { rtype: 'project', id: 'p2' } });
    col(w.s, 'node').set('n2', 'x', 3);
    await w.flush();
    expect(nodes.get('n2')?.x).toBe(3);
    expect(w.subs()).toBe(subs);
  });

  it('a gap in the link is made up for, in this unit only', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    col(w.t, 'folder').get('f1');
    await w.flush();
    w.l.disconnect();
    await w.flush();
    expect(col(w.t, 'node').get('n1')).toBeTruthy();
    col(w.s, 'node').remove('n2');
    col(w.s, 'node').set('n1', 'x', 7);
    col(w.s, 'tag').remove('t0');
    col(w.s, 'node').create({ id: 'n5' }, at('scene', 's1'));
    w.l.connect();
    await w.flush();
    expect(held(w.t)).toBe('f1 n1 n3 n5 p1 s1 s2 t1');
    expect(col(w.t, 'node').get('n1')?.x).toBe(7);
  });

  it('what moves below a parent the tab isn’t shown stays', async () => {
    const parents = { node: ['scene', 'node', 'tag'] };
    const w = net();
    const own = declare({
      ...decls,
      node: { parents: parents.node },
    } as never);
    const s = w.peer('S', { models: own });
    fill(s);
    s.grants.grant(
      atHome('S', 'S', TYPES.filter((t) => t !== 'tag'), RUCD, { id: 'tabs' })
    );
    const t = w.peer('S#t', { models: own });
    w.join(s, t);
    await w.flush();
    col(t, 'node').get('n1');
    await w.flush();
    expect(held(t)).toBe('n1 n2 s1');
    col(s, 'node').move('n2', { parent: { rtype: 'tag', id: 't1' } });
    await w.flush();
    expect(held(t)).toBe('n1 n2 s1');
  });

  it('what is created or edited below a parent the tab isn’t shown arrives at once', async () => {
    const w = net();
    const own = declare({ ...decls, node: { parents: ['scene', 'node', 'tag'] } } as never);
    const s = w.peer('S', { models: own });
    fill(s);
    s.grants.grant(
      atHome('S', 'S', TYPES.filter((t) => t !== 'tag'), RUCD, { id: 'tabs' })
    );
    const t = w.peer('S#t', { models: own });
    w.join(s, t);
    await w.flush();
    col(t, 'node').get('n1');
    await w.flush();
    col(s, 'node').create({ id: 'n7', x: 0 }, at('tag', 't1'));
    await w.flush();
    expect(held(t)).toBe('n1 n2 n7 s1');
    col(s, 'node').set('n7', 'x', 1);
    col(s, 'node').create({ id: 'n8' }, at('node', 'n7'));
    await w.flush();
    expect(held(t)).toBe('n1 n2 n7 n8 s1');
    expect(col(t, 'node').get('n7')?.x).toBe(1);
    // Along with its scene, out of the unit's sight and back.
    col(s, 'scene').move('s1', { parent: { rtype: 'project', id: 'p2' } });
    col(s, 'node').set('n7', 'x', 2);
    await w.flush();
    expect(col(t, 'node').get('n7')?.x).toBe(2);
  });

  it('what comes while a move of it is unanswered isn’t lost', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    await w.flush();
    // p2 isn't held.
    col(w.t, 'scene').move('s1', { parent: { rtype: 'project', id: 'p2' } });
    col(w.s, 'node').set('n1', 'x', 3);
    col(w.s, 'node').create({ id: 'n8' }, at('node', 'n1'));
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 n8 s1 t1');
    expect(col(w.t, 'node').get('n1')?.x).toBe(3);
    // Also where the home put it, which it says after its answer.
    const order = (p: MeshPeer) => col(p, 'scene').replica.placeOf('s1')?.order;
    expect(order(w.t)).toBe(order(w.s));
  });

  it('what is there by an unanswered move isn’t missing from a snapshot', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    await w.flush();
    w.l.disconnect();
    await w.flush();
    // It moves as S is about to answer the second of its two requests.
    let asked = 0;
    w.atS.push = (m) => {
      if (m.t === 'sub' && 'unit' in m.sub && ++asked === 2)
        col(w.t, 'node').move('n1', { parent: { rtype: 'scene', id: 's2' } });
      return 0;
    };
    w.l.connect();
    await w.flush();
    expect(asked).toBeGreaterThanOrEqual(2);
    expect(held(w.t)).toBe('n1 n2 n3 s1 s2 t1');
    expect(w.s.tree.parentOf('n1')?.id).toBe('s2');
  });

  it('what comes for a unit just let go doesn’t stay', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'folder').get('f1');
    await w.flush();
    const p1 = [...w.t['core'].subs.interests.values()].find((i) => i.sub.root?.id === 'p1')!;
    p1.handle.unsubscribe();
    // (Scene s1 says where f1 is.)
    col(w.s, 'folder').create({ id: 'f8' }, at('folder', 'f1'));
    w.s.batch(() => {
      col(w.s, 'tag').set('t0', 'x', 1);
      col(w.s, 'folder').set('f1', 'x', 1);
    });
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
  });

  it('a scene still knows whose it is once what it sits below is let go', async () => {
    const w = await world();
    const stop = col(w.t, 'node').observe('n1', () => {});
    col(w.t, 'folder').get('f1');
    col(w.t, 'project').get('p2');
    await w.flush();
    col(w.t, 'scene').move('s1', { parent: { rtype: 'project', id: 'p2' } });
    for (let i = 0; i < 8; i++) {
      w.time.now += IDLE / 4;
      w.t['core'].units['sweep']();
    }
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    expect(col(w.t, 'scene').get('s1')).toBeTruthy();
    expect(w.s.tree.parentOf('s1')?.id).toBe('p2');
    // Back under a folder this tab no longer has.
    expect(w.t.undo()).toBe(true);
    await w.flush();
    expect(w.s.tree.parentOf('s1')?.id).toBe('f1');
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    stop();
  });

  it('what moves in from a unit just let go isn’t lost', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    await w.flush();
    const s2 = [...w.t['core'].subs.interests.values()].find((i) => i.sub.root?.id === 's2')!;
    s2.handle.unsubscribe();
    // S hasn't heard of that yet.
    col(w.s, 'node').move('n3', { parent: { rtype: 'scene', id: 's1' } });
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 n3 s1 t1');
  });

  it('what moves out to a unit just let go doesn’t stay', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    await w.flush();
    const s2 = [...w.t['core'].subs.interests.values()].find((i) => i.sub.root?.id === 's2')!;
    s2.handle.unsubscribe();
    // S hasn't heard of that yet.
    col(w.s, 'node').move('n1', { parent: { rtype: 'scene', id: 's2' } });
    await w.flush();
    expect(held(w.t)).toBe('s1');
  });

  it.each([
    [false, false],
    [false, true],
    [true, false],
    [true, true],
  ])(
    'what was moved out from under a removal is there to be read (undone: %s, removed first: %s)',
    async (undone, first) => {
      const w = await world();
      col(w.s, 'node').create({ id: 'n5' }, at('node', 'n2'));
      col(w.t, 'node').get('n1');
      col(w.t, 'node').get('n3');
      await w.flush();
      const s2 = [...w.t['core'].subs.interests.values()].find((i) => i.sub.root?.id === 's2')!;
      s2.handle.unsubscribe();
      // Neither has heard of the other's.
      if (first) col(w.t, 'node').remove('n1');
      w.time.now += 10;
      col(w.s, 'node').move('n5', { parent: { rtype: 'scene', id: 's2' } });
      w.time.now += 10;
      if (!first) col(w.t, 'node').remove('n1');
      await w.flush();
      if (undone) {
        expect(w.t.undo()).toBe(true);
        await w.flush();
      }
      expect(held(w.t)).toBe(undone ? 'n1 n2 s1 t1' : 's1');
      col(w.t, 'node').get('n3');
      await w.flush();
      expect(held(w.t)).toBe(undone ? 'n1 n2 n3 n5 s1 s2 t1' : 'n3 n5 s1 s2');
    }
  );

  it('one that went during a gap goes, and is back when it is', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    await w.flush();
    w.l.disconnect();
    await w.flush();
    col(w.s, 'scene').remove('s1');
    w.l.connect();
    await w.flush();
    expect(held(w.t)).toBe('n3 s2');
    expect(w.s.undo()).toBe(true);
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 n3 s1 s2 t1');
  });

  it('what a tab makes or moves where it holds nothing is held too', async () => {
    const w = await world();
    col(w.t, 'tag').get('t0');
    col(w.t, 'node').get('n1');
    await w.flush();
    col(w.t, 'scene').create({ id: 's9' }, at('project', 'p1'));
    col(w.t, 'node').move('n2', { parent: { rtype: 'node', id: 'n3' } });
    col(w.t, 'note').create({ id: 'k2' }, { parent: home('S') });
    await w.flush();
    col(w.s, 'node').create({ id: 'n9' }, at('scene', 's9'));
    col(w.s, 'node').set('n2', 'x', 4);
    await w.flush();
    expect(held(w.t)).toBe('f1 k2 n1 n2 n3 n9 p1 s1 s2 s9 t0 t1');
    expect(col(w.t, 'node').get('n2')?.x).toBe(4);
    // n2 was read just now; the rest goes.
    await w.idle(w.t, IDLE);
    await w.idle(w.t, IDLE * 0.25);
    expect(held(w.t)).toBe('k2');
  });

  it('writes in it are the home’s to decide, like any', async () => {
    const w = await world();
    col(w.t, 'node').get('n1');
    await w.flush();
    const a = col(w.t, 'node').set('n1', 'x', 1);
    const b = col(w.t, 'tag').create({ id: 't9' }, at('node', 'n2'));
    const c = col(w.t, 'node').remove('n2');
    await w.flush();
    for (const h of [a, b, c]) expect((await h.ack).status).toBe('acked');
    expect(held(w.t)).toBe('n1 s1 t1');
    expect(held(w.s)).not.toMatch(/n2|t9/);
    expect(w.t.undo()).toBe(true);
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1 t9');
  });
});

describe('who subscribes and who loads: whether it has a loader', () => {
  it('a server without one asks the servers that share with it', async () => {
    const w = net();
    const [h, s] = [w.peer('H'), w.peer('S')];
    fill(h);
    h.grants.grant({
      grantee: 'S',
      root: { rtype: 'project', id: 'p1' },
      types: TYPES,
      rights: RUCD,
    });
    w.join(h, s);
    await w.flush();
    col(s, 'node').get('n1');
    col(s, 'node').get('n4');
    await w.flush();
    expect(held(s)).toBe('n1 n2 s1 t1');
    expect(col(s, 'node').isLoading('n4')).toBe(false);
    // Its own it knows.
    col(s, 'project').create({ id: 'mine' });
    const n = s['core'].subs.interests.size;
    expect(col(s, 'folder').children('mine')).toEqual([]);
    expect(s['core'].subs.interests.size).toBe(n);
  });

  it('a tab with one loads', async () => {
    const w = net();
    const s = w.peer('S');
    fill(s);
    s.grants.grant(atHome('S', 'S', TYPES, RUCD));
    const asked: string[] = [];
    const t = w.peer('S#t', { loader: { load: (r) => void asked.push(r.id) } });
    const { atX } = w.join(s, t);
    await w.flush();
    atX.length = 0;
    col(t, 'node').get('n1');
    await w.flush();
    expect(atX.filter((m) => m.t === 'sub')).toEqual([]);
  });
});

describe('a source that loads', () => {
  /** S keeps projects and scenes' contents in `db`. */
  async function stored(fail = { on: false }) {
    const w = net();
    const from = w.peer('X');
    fill(from);
    const rows = from.tree.subtree('X').slice(1).filter((r) => r.rtype !== 'note');
    const parent = (id: string) => {
      const p = from.tree.parentOf(id)!;
      return p.rtype === 'home' ? home('S') : p;
    };
    const calls: LoadRequest[] = [];
    const ref: { s?: MeshPeer } = {};
    const put = (r: { rtype: string; id: string }) =>
      col(ref.s!, r.rtype).put(col(from, r.rtype).get(r.id)!, {
        v: { t: 1, c: 0, n: 'S' },
        place: { parent: parent(r.id), order: from['core'].index.orderOf(r.id) ?? '' },
      });
    const s = (ref.s = w.peer('S', {
      loader: {
        load: async (req) => {
          calls.push(req);
          await Promise.resolve();
          if (fail.on) throw new Error('down');
          const row = rows.find((r) => r.id === req.id);
          if (!row) return null;
          const root = from['core'].unitLegs.unitOf(req.id)!;
          for (const a of from.tree.ancestors(root.id).reverse())
            if (a.rtype !== 'home') put(a);
          for (const r of rows)
            if (from['core'].unitLegs.unitOf(r.id)?.id === root.id) put(r);
        },
      },
    }));
    s.grants.grant(atHome('S', 'S', TYPES, RUCD));
    const t = w.peer('S#t');
    const { atY: atT } = w.join(s, t);
    await w.flush();
    calls.length = 0;
    return { ...w, s, t, from, calls, atT, fail };
  }

  it('loads the unit that was asked for, no more, and answers for it', async () => {
    const w = await stored();
    const nodes = col(w.t, 'node');
    nodes.get('n2');
    await w.flush();
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    expect(w.calls).toEqual([{ rtype: 'node', id: 'n2', scope: 'node' }]);
    // p1 and f1 came with it as the way up, without what else is in theirs.
    expect(held(w.s)).toBe('f1 n1 n2 p1 s1 t1');
    expect(col(w.t, 'tag').children('f1')).toEqual([]);
    await w.flush();
    expect(held(w.t)).toBe('f1 n1 n2 p1 s1 t0 t1');
    expect(w.calls.slice(1)).toEqual([{ rtype: 'project', id: 'p1', scope: 'node' }]);
    const ok = w.atT.filter((m): m is SubOkMsg => m.t === 'sub_ok');
    expect(ok.map((m) => m.complete.filter((c) => c.root))).toEqual([
      [{ home: 'S', root: { rtype: 'scene', id: 's1' }, bounded: true }],
      [{ home: 'S', root: { rtype: 'project', id: 'p1' }, bounded: true }],
    ]);
  });

  it('undoes its own edits in what it has unloaded', async () => {
    const w = await stored();
    await col(w.s, 'node').load('n1');
    col(w.s, 'node').set('n1', 'x', 5);
    col(w.from, 'node').set('n1', 'x', 5); // (stored)
    w.s.lazy.unload({ rtype: 'scene', id: 's1' });
    expect(col(w.s, 'node').replica.has('n1')).toBe(false);
    expect(w.s.undo()).toBe(true);
    await w.flush();
    expect(col(w.s, 'node').get('n1')?.x).toBe(0);
    expect(w.s.canRedo()).toBe(true);
  });

  it('finds what is listed by an id alone', async () => {
    const w = await stored();
    col(w.t, 'node').children('s2');
    await w.flush();
    expect(col(w.t, 'node').children('s2').map((d) => d.id)).toEqual(['n3']);
  });

  it('says that it is loading, that there is none, that it can’t', async () => {
    const w = await stored();
    const nodes = col(w.t, 'node');
    await Promise.all([nodes.load('nope'), w.flush()]);
    expect(nodes.isLoading('nope')).toBe(false);
    w.fail.on = true;
    const got = nodes.load('n1').catch((e: Error) => e.message);
    await w.flush();
    expect(await got).toBe('load-failed');
    expect(nodes.isLoading('n1')).toBe(false);
    w.fail.on = false;
    // The next read asks again.
    expect(await Promise.all([nodes.load('n1'), w.flush()])).toMatchObject([
      { id: 'n1' },
      undefined,
    ]);
  });

  it('keeps in memory what is subscribed, and lets the rest go', async () => {
    const w = await stored();
    col(w.t, 'folder').get('f1');
    await w.flush();
    col(w.s, 'node').get('n3');
    await w.flush();
    expect(w.s.lazy.unload({ rtype: 'project', id: 'p1' })).toMatchObject({
      reason: 'held',
    });
    expect(w.s.lazy.unload({ rtype: 'scene', id: 's2' }).unloaded).toBe(true);
    expect(held(w.t)).toBe('f1 p1 t0');
    await w.idle(w.t, IDLE * 1.25);
    expect(w.s.lazy.unload({ rtype: 'project', id: 'p1' }).unloaded).toBe(true);
    expect(held(w.s)).toBe('');
  });
});

describe('reads beside other subscriptions', () => {
  it('an observer takes over when the app’s own subscription ends', async () => {
    const w = await world();
    const sub = await w.t.subscribe({ unit: { rtype: 'scene', id: 's1' } });
    const stop = col(w.t, 'node').observe('n1', () => {});
    await w.flush();
    sub.unsubscribe();
    await w.idle(w.t, IDLE / 4);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('n1 n2 s1 t1');
    stop();
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('');
  });

  it('reading what isn’t shown to the tab asks once, beside its unit', async () => {
    const w = await world(TYPES.filter((t) => t !== 'tag'));
    col(w.t, 'node').get('n1');
    col(w.t, 'tag').get('t1');
    await w.flush();
    const n = w.subs();
    for (let i = 0; i < 3; i++) {
      await w.idle(w.t, IDLE / 4);
      col(w.t, 'tag').get('t1');
      await w.flush();
    }
    expect(w.subs()).toBe(n);
    expect(held(w.t)).toBe('n1 n2 s1');
  });

  it('a load whose unit is let go before an answer doesn’t hang', async () => {
    const w = await world();
    w.l.disconnect();
    await w.flush();
    let done = false;
    void col(w.t, 'node').load('n1').then(
      () => (done = true),
      () => (done = true)
    );
    await w.flush();
    expect(done).toBe(false);
    await w.idle(w.t, IDLE * 2);
    expect(done).toBe(true);
  });
});

describe('undo in a unit let go since', () => {
  /** What `edit` did on the tab, undone and redone with nothing held. */
  const cases: Record<string, (t: MeshPeer) => void> = {
    'an edit': (t) => col(t, 'node').set('n1', 'x', 7),
    'a move': (t) => col(t, 'node').move('n2', { parent: { rtype: 'scene', id: 's1' } }),
    'a move to another unit': (t) =>
      col(t, 'node').move('n1', { parent: { rtype: 'scene', id: 's2' } }),
    'a removal': (t) => col(t, 'node').remove('n1'),
    'a removed unit': (t) => col(t, 'scene').remove('s1'),
    'a create': (t) => col(t, 'node').create({ id: 'n9' }, at('node', 'n1')),
    'edits in two units': (t) =>
      t.batch(() => {
        col(t, 'node').set('n1', 'x', 1);
        col(t, 'node').set('n3', 'x', 1);
      }),
  };
  const state = (p: MeshPeer) =>
    p.tree.subtree('S').map((r) => [r.id, p.tree.parentOf(r.id)?.id, col(p, r.rtype === 'home' ? 'note' : r.rtype).get(r.id)?.x].join());

  it.each(Object.keys(cases))('%s: the unit comes back first', async (what) => {
    const w = await world();
    const err = vi.spyOn(console, 'error').mockImplementation(() => {});
    onTestFinished(() => err.mockRestore());
    col(w.t, 'node').get('n1');
    col(w.t, 'node').get('n3');
    await w.flush();
    const before = state(w.s);
    cases[what](w.t);
    await w.flush();
    const after = state(w.s);
    expect(after).not.toEqual(before);
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('');

    expect(w.t.undo()).toBe(true);
    expect(w.t.undoStatus()).toEqual({ canUndo: false, canRedo: true });
    await w.flush();
    expect(state(w.s)).toEqual(before);
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('');
    expect(w.t.redo()).toBe(true);
    await w.flush();
    expect(state(w.s)).toEqual(after);
    expect(w.t.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    expect(err).not.toHaveBeenCalled();
  });

  /** Two edits of n1's x (0 → 1 → 2), its unit let go. */
  async function edited(cfg?: Partial<MeshPeerConfig>) {
    const w = await world(TYPES, cfg);
    const n = col(w.t, 'node');
    n.get('n1');
    await w.flush();
    n.set('n1', 'x', 1);
    n.set('n1', 'x', 2);
    await w.flush();
    await w.idle(w.t, IDLE * 2);
    const err = vi.spyOn(console, 'error').mockImplementation(() => {});
    onTestFinished(() => err.mockRestore());
    return { ...w, err, x: () => col(w.s, 'node').get('n1')?.x };
  }

  it('steps go in the order they were asked for', async () => {
    const w = await edited();
    expect([w.t.undo(), w.t.undo(), w.t.redo()]).toEqual([true, true, true]);
    expect(w.t.undoStatus()).toEqual({ canUndo: true, canRedo: true });
    await w.flush();
    expect(w.x()).toBe(1);
    expect(w.t.undo()).toBe(true);
    await w.flush();
    expect(w.x()).toBe(0);
  });

  it('one that could go at once waits for the one before it', async () => {
    const w = await world();
    const n = col(w.t, 'node');
    onTestFinished(n.observe('n3', () => {}));
    n.get('n1');
    await w.flush();
    n.set('n3', 'x', 1);
    n.set('n1', 'x', 1);
    await w.flush();
    await w.idle(w.t, IDLE * 2);
    expect(held(w.t)).toBe('n3 s2');
    expect([w.t.undo(), w.t.undo()]).toEqual([true, true]);
    expect(n.get('n3')?.x).toBe(1);
    await w.flush();
    expect([n.get('n1')?.x, n.get('n3')?.x]).toEqual([0, 0]);
  });

  it('what somebody else changed stays, and that is logged', async () => {
    const w = await edited();
    col(w.s, 'node').set('n1', 'x', 9);
    expect([w.t.undo(), w.t.redo()]).toEqual([true, true]);
    await w.flush();
    expect(w.x()).toBe(9);
    expect(w.err.mock.calls).toEqual([
      ["[mesh] undo refused: changed since (patch node 'n1')"],
    ]);
    // Neither to redo nor to undo; the edit before it is still listed.
    expect(w.t.undoStatus()).toEqual({ canUndo: true, canRedo: false });
  });

  it('one that nobody can bring in is given up', async () => {
    const w = await edited({ subscribeTimeoutMs: 30 });
    w.l.disconnect();
    await w.flush();
    expect(w.t.undo()).toBe(true);
    await vi.waitFor(() => expect(w.err).toHaveBeenCalled());
    expect(w.err.mock.calls).toEqual([
      ["[mesh] undo refused: its documents could not be fetched (patch node 'n1')"],
    ]);
    expect(w.t.undoStatus()).toEqual({ canUndo: true, canRedo: false });
    w.l.connect();
    await w.flush();
    expect(w.x()).toBe(2);
  });

  it('clearing the history ends what waits', async () => {
    const w = await edited();
    w.t.undo();
    w.t.clearUndoHistory();
    await w.flush();
    expect(w.x()).toBe(2);
    expect(w.err).not.toHaveBeenCalled();
  });

  it('a new edit ends what could be redone', async () => {
    const w = await edited();
    w.t.undo();
    col(w.t, 'note').create({ id: 'k9' }, { parent: home('S') });
    await w.flush();
    expect(w.x()).toBe(1);
    expect(w.t.canRedo()).toBe(false);
  });
});
