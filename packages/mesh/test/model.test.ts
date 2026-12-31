/**
 * Class-based models (model.ts; plan: dev-notes/plans/class-models.md): a
 * decorated class compiles to a `ModelDecl`, a peer has all of its declared
 * types open and no others, a subclass without `@model` adds statics on one
 * peer, peers in one process keep their own model lists, and documents can
 * optionally be instances of their class. (Types that extend each other:
 * inheritance.test.ts.)
 */
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { ValidateContext } from '../src/collection.js';
import {
  clockField,
  field,
  isModelClass,
  metadataOf,
  model,
  modelOf,
  type ModelClass,
  type ModelFields,
} from '../src/model.js';
import { HOME_RTYPE } from '../src/home.js';
import { declare, hashOf, pretending } from './declare.js';
import { atHome, home, RUCD } from './grantShapes.js';

@model('project')
class Project {
  @field('uuid') id!: string;
  @field('string') name!: string;
}

@model('scene', { channels: ['committed', 'preview'], parents: ['project'] })
class Scene {
  @field('uuid') id!: string;
  @field('string') name!: string;
  @clockField() startEpoch?: number;
  @field('json') settings?: { fps: number };

  /** Not a field: instances get it from the prototype. */
  label(): string {
    return `${this.name} (${this.id})`;
  }

  static validate(
    doc: SceneData,
    _ctx: ValidateContext<SceneData>
  ): SceneData {
    if (typeof doc.name !== 'string' || doc.name.trim() === '')
      throw new Error('a scene needs a name');
    return doc.name === doc.name.trim() ? doc : { ...doc, name: doc.name.trim() };
  }
}

type SceneData = ModelFields<Scene>;
const P1 = { rtype: 'project', id: 'p1' };

function pair(
  models: readonly ModelClass[],
  tabModels = models,
  instances = false
) {
  const lb = createLoopbackPair('S', 'S#t');
  const s = createMeshPeer({ identity: { peerId: 'S' }, transports: [lb.a], models });
  const t = createMeshPeer({
    identity: { peerId: 'S#t' },
    transports: [lb.b],
    models: tabModels,
    instances,
  });
  s.grants.grant(atHome('S', 'S', ['project', 'scene'], RUCD));
  const flush = async () => {
    for (let i = 0; i < 4; i++) await lb.flush();
  };
  return { s, t, flush };
}

describe('compiling a class', () => {
  it('gives its declaration', () => {
    const { rtype, decl } = modelOf(Scene);
    expect(rtype).toBe('scene');
    expect(decl.clockFields).toEqual(['startEpoch']);
    expect(decl.channels).toEqual(['committed', 'preview']);
    expect(decl.parents).toEqual(['project']);
    expect(decl.fields).toEqual([
      { name: 'id', kind: 'uuid' },
      { name: 'name', kind: 'string' },
      { name: 'startEpoch', kind: 'timestamp', clock: true },
      { name: 'settings', kind: 'json' },
    ]);
    expect(decl.ctor).toBe(Scene);
    expect(modelOf(Project).decl.parents).toBeUndefined(); // under a home
  });

  it('a subclass without @model is the same type with more statics', () => {
    class SceneStore extends Scene {
      static async load() {
        return null;
      }
    }
    expect(isModelClass(SceneStore)).toBe(true);
    const sub = modelOf(SceneStore);
    expect(sub.rtype).toBe('scene');
    expect(sub.decl.load).toBeTypeOf('function');
    expect(sub.decl.validate).toBeTypeOf('function'); // inherited static
    expect(sub.decl.fields).toEqual(modelOf(Scene).decl.fields);
    expect(modelOf(Scene).decl.load).toBeUndefined();
  });

  it('such a subclass can’t declare what other peers would have to know', () => {
    class WithField extends Scene {
      @field('string') note?: string;
    }
    class WithMount extends Scene {
      static mountOf() {
        return null;
      }
    }
    class Further extends WithField {}
    expect(() => modelOf(WithField)).toThrow(/adds fields to the type 'scene'/);
    expect(() => modelOf(WithMount)).toThrow(/adds mountOf/);
    expect(() => modelOf(Further)).toThrow(/WithField adds fields/);
    expect(modelOf(Scene).decl.fields!.map((f) => f.name)).not.toContain('note');
    expect(() => {
      @model('scene')
      class Again extends Scene {}
      return Again;
    }).toThrow(/leave out @model/);
  });

  it('refuses what it cannot compile', () => {
    class Plain {}
    expect(() => modelOf(Plain as ModelClass)).toThrow(/not decorated/);
    expect(() =>
      createMeshPeer({ identity: { peerId: 'X' }, models: [Scene, Scene] })
    ).toThrow(/declared twice/);
    expect(() =>
      createMeshPeer({ identity: { peerId: 'X' }, models: [Plain as ModelClass] })
    ).toThrow(/decorated with @model/);
  });
});

describe('a live pair', () => {
  it('replicates, places by parent and runs the checks', async () => {
    const { s, t, flush } = pair([Project, Scene]);
    const sp = s.collection(Project);
    const ss = s.collection(Scene);
    sp.create({ id: 'p1', name: 'P' });
    ss.create({ id: 's1', name: 'One' }, { parent: P1 });
    const ts = t.collection(Scene);
    await t.subscribe({ types: ['project', 'scene'] });
    expect(ts.get('s1')?.name).toBe('One');
    // Placed under its project: the cross-type subtree holds it.
    expect(ss.subtree('p1').map((d) => d.id)).toEqual(['s1']);
    // The check runs on every peer: the tab corrects its own write before
    // sending it, and the server refuses what the tab's check would not fix.
    expect((await ts.update('s1', { name: '  Two ' }).ack).status).toBe(
      'acked'
    );
    await flush();
    expect(ss.get('s1')?.name).toBe('Two');
    expect((await ts.update('s1', { name: ' ' }).ack).status).toBe('rejected');
  });
});

describe('model lists per peer', () => {
  it('two peers in one process keep their own', async () => {
    const a = createMeshPeer({ identity: { peerId: 'A' }, models: [Project, Scene] });
    a.collection(Project).create({ id: 'p1', name: 'P' });
    // B's scenes have no check.
    const b = createMeshPeer({
      identity: { peerId: 'B' },
      models: declare({ scene: {} }),
    });
    const refused = await a
      .collection(Scene)
      .create({ id: 'x', name: '' }, { parent: P1 }).ack;
    expect(refused).toMatchObject({ reason: 'a scene needs a name' });
    expect(a.collection(Scene).get('x')).toBeUndefined();
    b.collection('scene').create({ id: 'x', name: '' });
    expect(b.collection('scene').get('x')).toEqual({ id: 'x', name: '' });
  });

  it('collection(Class) is that of its type, as this peer declared it', () => {
    class SceneStore extends Scene {
      static async load() {
        return null;
      }
    }
    const p = createMeshPeer({ identity: { peerId: 'A' }, models: [SceneStore] });
    // Shared code asks for the shared class; the backend's is what applies.
    expect(p.collection(Scene).cfg.load).toBeTypeOf('function');
    // By name it is the same collection, of untyped documents.
    expect(p.collection('scene')).toBe(p.collection(Scene));
  });

  it('has every declared type open at once, and no other', () => {
    const p = createMeshPeer({
      identity: { peerId: 'A' },
      models: [Project, Scene],
    });
    expect(p.collection('project').rtype).toBe('project');
    expect(p.collection(HOME_RTYPE).get('A')?.kind).toBe('server');
    expect(() => p.collection('note')).toThrow("type 'note' is not declared");
    @model('note')
    class Note {}
    expect(() => p.collection(Note)).toThrow("type 'note' is not declared");
    @model('scene')
    class OtherScene {}
    expect(() => p.collection(OtherScene)).toThrow(/declared by another class/);
  });

  it('what arrives for a type nobody asked for is kept', async () => {
    const { s, t, flush } = pair([Project, Scene]);
    s.collection(Project).create({ id: 'p1', name: 'P' });
    await t.subscribe({ types: ['project'] });
    s.collection(Project).create({ id: 'p2', name: 'Q' });
    await flush();
    expect(t.tree.children('S').map((c) => c.id)).toEqual(['p1', 'p2']);
  });

  it('is typed by the class (0.4 decision 6; checked by tsc)', () => {
    const p = createMeshPeer({
      identity: { peerId: 'A' },
      models: [Project, Scene],
    });
    const scenes = p.collection(Scene);
    const unused = () => {
      // @ts-expect-error a scene has no `title`
      scenes.create({ id: 's1', name: 'One', title: 'x' });
      // @ts-expect-error nor can one be written into it
      scenes.update('s1', { title: 'x' });
      // @ts-expect-error `fps` is a number, at any depth
      scenes.update('s1', { settings: { fps: 'many' } });
      // @ts-expect-error the types come from the class, not from the call
      p.collection<{ id: string }>('scene');
      scenes.update('s1', { settings: { fps: 60 } });
      const name: string | undefined = scenes.get('s1')?.name;
      // By name: untyped.
      const field: unknown = p.collection('scene').get('s1')?.name;
      return [name, field];
    };
    expect(unused).toBeTypeOf('function');
  });

  it('a value is one document of a model with a `value` field', () => {
    @model('volume')
    class Volume {
      @field('string') id!: string;
      @field('number') value!: number;
    }
    const p = createMeshPeer({ identity: { peerId: 'A' }, models: [Volume] });
    const v = p.value(Volume, 'master');
    const seen: (number | undefined)[] = [];
    v.observe((x) => seen.push(x));
    v.set(3);
    expect(v.get()).toBe(3);
    expect(seen).toEqual([3]);
  });
});

describe('types nobody declared', () => {
  const odd = declare({ odd: { channels: ['committed', 'control'] } });
  const more = [Project, ...odd];
  /** S and its tab, one with a type the other doesn't have, which hides that. */
  async function rogue(who: 'S' | 'S#t' = 'S#t') {
    const lb = createLoopbackPair('S', 'S#t');
    const s = createMeshPeer({
      identity: { peerId: 'S' },
      transports: [who === 'S' ? pretending(lb.a, more, [Project]) : lb.a],
      models: who === 'S' ? more : [Project],
    });
    const t = createMeshPeer({
      identity: { peerId: 'S#t' },
      transports: [who === 'S' ? lb.b : pretending(lb.b, more, [Project])],
      models: who === 'S' ? [Project] : more,
      ackTimeoutMs: 200,
    });
    const flush = async () => {
      for (let i = 0; i < 6; i++) await lb.flush();
    };
    const known = who === 'S' ? ['project', 'odd'] : ['project'];
    s.grants.grant(atHome('S', 'S', known, RUCD));
    await flush();
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    onTestFinished(() => {
      errors.mockRestore();
      s.close();
      t.close();
    });
    return { s, t, flush, errors, parent: home('S') };
  }

  /** `t` subscribes; the id `s` knows that by. */
  const subIdOf = async (s: MeshPeer, t: MeshPeer, flush: () => Promise<void>) => {
    void t.subscribe({ types: ['project'] });
    await flush();
    return s['inSubs'].get(t.id)![0].subId;
  };

  it('a subscription to one throws', async () => {
    const { t, s } = await rogue('S');
    expect(() => t.subscribe({ types: ['project', 'odd'] })).toThrow(
      /unknown-type: 'odd'/
    );
    expect(() =>
      t.subscribe({ types: ['project'], root: { rtype: 'odd', id: 'x' } })
    ).toThrow(/unknown-type: 'odd'/);
    expect(t.status().subscriptions).toEqual([]);
    expect(() => s.subscribe({ types: ['project', 'odd'] })).not.toThrow();
  });

  it.each([
    { types: ['project', 'odd'] },
    { types: ['project'], root: { rtype: 'odd', id: 'x' } },
  ])('one that arrives is refused, not left waiting: %j', async (sub) => {
    const { s, t, flush, errors } = await rogue();
    let state = 'open';
    t.subscribe(sub).then(() => (state = 'served'));
    await flush();
    expect(state).toBe('open');
    expect(s['inSubs'].get('S#t') ?? []).toEqual([]);
    expect(s['pendingIn'].get('S#t') ?? []).toEqual([]);
    expect(errors.mock.calls.flat().join()).toMatch(
      /refused a subscription from S#t: unknown-type: 'odd'/
    );
  });

  it('a write of one is refused with an error', async () => {
    const { t, flush, errors, parent } = await rogue();
    const h = t.collection('odd').create({ id: 'x' }, { parent });
    await flush();
    expect(await h.ack).toMatchObject({
      status: 'rejected',
      reason: "unknown-type: 'odd'",
    });
    expect(t.collection('odd').get('x')).toBeUndefined();
    expect(errors.mock.calls.flat().join()).toMatch(/unknown-type: 'odd'/);
  });

  it('a set with one in it is refused whole', async () => {
    const { s, t, flush, parent } = await rogue();
    const acks = t.batch(() => [
      t.collection(Project).create({ id: 'p', name: 'P' }, { parent }).ack,
      t.collection('odd').create({ id: 'x' }, { parent }).ack,
    ]);
    await flush();
    for (const o of await Promise.all(acks))
      expect(o).toMatchObject({ status: 'rejected' });
    expect(s.collection(Project).get('p')).toBeUndefined();
    expect(t.collection(Project).get('p')).toBeUndefined();
  });

  it('a request on one is answered with the error, not left to time out', async () => {
    const { t, flush, parent } = await rogue();
    const r = t
      .collection('odd')
      .request('x', { id: 'x' }, { to: 'S', parent, timeoutMs: 4000 });
    await flush();
    expect(await r).toEqual({
      status: 'error',
      reason: "unknown-type: 'odd'",
    });
  });

  it('a snapshot document of one is skipped with an error, the rest applies', async () => {
    const { s, t, flush, errors } = await rogue('S');
    s.collection('odd').create({ id: 'x' });
    s.collection(Project).create({ id: 'p', name: 'P' });
    const sub = { types: ['project', 'odd'] };
    s['sendSnapshot']('S#t', await subIdOf(s, t, flush), sub);
    await flush();
    expect(t.collection(Project).get('p')?.name).toBe('P');
    expect(errors.mock.calls.flat().join()).toMatch(
      /skipped odd 'x' .*unknown-type/
    );
  });
});

describe('an app’s own annotations (0.4 decision 11)', () => {
  const LIVE = Symbol('app.live');
  /** The app's decorator: its own key beside the mesh's. */
  const live =
    (max: number) => (_v: undefined, ctx: ClassFieldDecoratorContext) => {
      const md = ctx.metadata as Record<PropertyKey, unknown>;
      md[LIVE] = { ...(md[LIVE] as object), [ctx.name]: max };
    };
  const liveOf = (cls: Function) => metadataOf(cls)?.[LIVE];

  @model('lamp')
  class Lamp {
    @field('uuid') id!: string;
    @live(100) @field('number') power!: number;
  }

  it('sit on the class, are inherited, and mean nothing to the mesh', () => {
    expect(liveOf(Lamp)).toEqual({ power: 100 });
    @model('spot')
    class Spot extends Lamp {
      @live(90) @field('number') angle!: number;
    }
    expect(liveOf(Spot)).toEqual({ power: 100, angle: 90 });
    expect(liveOf(Lamp)).toEqual({ power: 100 });
    expect(modelOf(Lamp).decl.fields).toEqual([
      { name: 'id', kind: 'uuid' },
      { name: 'power', kind: 'number' },
    ]);
  });

  it('are no part of the declaration hash, also on one peer’s subclass', () => {
    @model('lamp')
    class Bare {
      @field('uuid') id!: string;
      @field('number') power!: number;
    }
    class Tuned extends Lamp {
      @live(5) override power = 5;
    }
    expect(hashOf([Lamp])).toBe(hashOf([Bare]));
    expect(hashOf([Tuned])).toBe(hashOf([Lamp]));
    expect(liveOf(Tuned)).toEqual({ power: 5 });
  });
});

describe('instances', () => {
  async function seeded(instances: boolean) {
    const r = pair([Project, Scene], [Project, Scene], instances);
    r.s.collection(Project).create({ id: 'p1', name: 'P' });
    r.s.collection(Scene).create({ id: 's1', name: 'One' }, { parent: P1 });
    const ts = r.t.collection(Scene);
    await r.t.subscribe({ types: ['project', 'scene'] });
    return { ...r, ts, ss: r.s.collection(Scene) };
  }

  it('reads return instances that stay the same object until a change', async () => {
    const { ts, ss, flush } = await seeded(true);
    // A peer-wide setting: instances at run time, typed as fields.
    const a = ts.get('s1') as Scene;
    expect(a).toBeInstanceOf(Scene);
    expect(a.label()).toBe('One (s1)');
    expect(ts.get('s1')).toBe(a);
    expect(ts.all()[0]).toBe(a);
    expect(ts.subtree('p1')[0]).toBe(a);
    ss.update('s1', { name: 'Two' });
    await flush();
    const b = ts.get('s1') as Scene;
    expect(b).not.toBe(a);
    expect(b.label()).toBe('Two (s1)');
  });

  it('observers get instances', async () => {
    const { ts, ss, flush } = await seeded(true);
    const seen: unknown[] = [];
    ts.observe('s1', (c) => seen.push(c.doc));
    ss.update('s1', { name: 'Two' });
    await flush();
    expect(seen.at(-1)).toBeInstanceOf(Scene);
    expect(seen.at(-1)).toBe(ts.get('s1'));
  });

  it('assigning to an instance writes nothing', async () => {
    const { ts, ss, flush } = await seeded(true);
    const a = ts.get('s1')!;
    a.name = 'Local only';
    await flush();
    expect(ss.get('s1')?.name).toBe('One');
    expect(ts.replica.raw('s1')?.name).toBe('One');
  });

  it('a write given an instance stores its declared fields as a plain object', async () => {
    const { ts, ss, flush } = await seeded(true);
    const fresh = Object.assign(new Scene(), {
      id: 's2',
      name: 'Two',
      extra: 'not a field',
    });
    expect((await ts.create(fresh, { parent: P1 }).ack).status).toBe('acked');
    await flush();
    const stored = ss.get('s2')!;
    expect(Object.getPrototypeOf(stored)).toBe(Object.prototype);
    expect(stored).toEqual({ id: 's2', name: 'Two' });
  });

  it('a plain peer and an instance peer hold the same document', async () => {
    const { ts, ss } = await seeded(true);
    expect(Object.getPrototypeOf(ss.get('s1'))).toBe(Object.prototype);
    expect({ ...ts.get('s1') }).toEqual(ss.get('s1'));
  });

  it('a class with static instances = true reads as instances, typed', async () => {
    class LiveScene extends Scene {
      static instances = true as const;
    }
    const r = pair([Project, Scene], [Project, LiveScene]);
    r.s.collection(Project).create({ id: 'p1', name: 'P' });
    r.s.collection(Scene).create({ id: 's1', name: 'One' }, { parent: P1 });
    const ts = r.t.collection(LiveScene);
    await r.t.subscribe({ types: ['project', 'scene'] });
    // Typed as the class: label() needs no cast.
    expect(ts.get('s1')!.label()).toBe('One (s1)');
    // The base class opens the same, declared model.
    expect(r.t.collection(Scene).get('s1')).toBeInstanceOf(LiveScene);
  });

  it('are off by default', async () => {
    const { ts } = await seeded(false);
    expect(ts.get('s1')).not.toBeInstanceOf(Scene);
  });
});
