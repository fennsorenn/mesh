/**
 * Class-based models (model.ts; plan: dev-notes/plans/class-models.md): a
 * decorated class compiles to the same `ModelDecl` a record declares and
 * behaves the same on a live pair, subclasses add statics without changing
 * their base, peers in one process keep their own model lists, and documents
 * can optionally be instances of their class.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { ModelDecl, ValidateContext } from '../src/collection.js';
import {
  clockField,
  field,
  isModelClass,
  model,
  modelOf,
  parent,
  type ModelClass,
  type ModelFields,
} from '../src/model.js';
import { atHome, home, RUCD } from './grantShapes.js';

@model('project')
class Project {
  @field('uuid') id!: string;
  @field('string') name!: string;

  static parent() {
    return home('S');
  }
}

@model('scene', { channels: ['committed', 'preview'] })
class Scene {
  @field('uuid') id!: string;
  @parent('project') @field('uuid') projectId!: string;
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

/** The record form of the same two types. */
const RECORD_MODELS: Record<string, ModelDecl<any>> = {
  project: { parent: () => home('S') },
  scene: {
    parent: (d: { projectId?: string }) =>
      d.projectId ? { rtype: 'project', id: d.projectId } : null,
    validate: (doc: any) => Scene.validate(doc, undefined as never),
    clockFields: ['startEpoch'],
    channels: ['committed', 'preview'],
  },
};

function pair(models: MeshPeerModels, tabModels = models, instances = false) {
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
type MeshPeerModels = Record<string, ModelDecl<any>> | readonly ModelClass[];

describe('compiling a class', () => {
  it('declares what the record form declares', () => {
    const { rtype, decl } = modelOf(Scene);
    expect(rtype).toBe('scene');
    expect(decl.clockFields).toEqual(['startEpoch']);
    expect(decl.channels).toEqual(['committed', 'preview']);
    expect(decl.parent!({ projectId: 'p1' } as Scene)).toEqual({
      rtype: 'project',
      id: 'p1',
    });
    expect(decl.parent!({ projectId: '' } as Scene)).toBeNull();
    expect(decl.fields).toEqual([
      { name: 'id', kind: 'uuid' },
      { name: 'projectId', kind: 'uuid', parent: 'project' },
      { name: 'name', kind: 'string' },
      { name: 'startEpoch', kind: 'timestamp', clock: true },
      { name: 'settings', kind: 'json' },
    ]);
    expect(decl.ctor).toBe(Scene);
    expect(modelOf(Project).decl.parent!({} as Project)).toEqual(home('S'));
  });

  it('a subclass adds statics and fields without changing its base', () => {
    class SceneStore extends Scene {
      @field('string') note?: string;
      static async load() {
        return null;
      }
    }
    expect(isModelClass(SceneStore)).toBe(true);
    const sub = modelOf(SceneStore);
    expect(sub.rtype).toBe('scene');
    expect(sub.decl.load).toBeTypeOf('function');
    expect(sub.decl.validate).toBeTypeOf('function'); // inherited static
    expect(sub.decl.fields!.map((f) => f.name)).toContain('note');
    expect(modelOf(Scene).decl.load).toBeUndefined();
    expect(modelOf(Scene).decl.fields!.map((f) => f.name)).not.toContain('note');
  });

  it('refuses what it cannot compile', () => {
    class Plain {}
    expect(() => modelOf(Plain as ModelClass)).toThrow(/not decorated/);
    @model('twoParents')
    class TwoParents {
      @parent('a') a!: string;
      @parent('b') b!: string;
    }
    expect(() => modelOf(TwoParents)).toThrow(/more than one @parent/);
    @model('both')
    class Both {
      @parent('a') a!: string;
      static parent() {
        return null;
      }
    }
    expect(() => modelOf(Both)).toThrow(/both a @parent field/);
    expect(() =>
      createMeshPeer({ identity: { peerId: 'X' }, models: [Scene, Scene] })
    ).toThrow(/declared twice/);
    expect(() =>
      createMeshPeer({ identity: { peerId: 'X' }, models: [Plain as ModelClass] })
    ).toThrow(/decorated with @model/);
  });
});

describe.each([
  ['record', RECORD_MODELS],
  ['class', [Project, Scene] as readonly ModelClass[]],
])('a live pair with %s models', (_form, models) => {
  it('replicates, places by parent and runs the checks', async () => {
    const { s, t, flush } = pair(models);
    const sp = s.collection<Project>('project');
    const ss = s.collection<SceneData>('scene');
    sp.create({ id: 'p1', name: 'P' });
    ss.create({ id: 's1', projectId: 'p1', name: 'One' });
    t.collection<Project>('project');
    const ts = t.collection<SceneData>('scene');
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
    const a = createMeshPeer({ identity: { peerId: 'A' }, models: [Scene] });
    const b = createMeshPeer({ identity: { peerId: 'B' }, models: [] });
    const refused = await a
      .collection(Scene)
      .create({ id: 'x', projectId: '', name: '' }).ack;
    expect(refused.status).toBe('rejected');
    expect(a.collection(Scene).get('x')).toBeUndefined();
    // B declares nothing: its 'scene' has no check.
    b.collection('scene').create({ id: 'x', name: '' });
    expect(b.collection('scene').get('x')).toEqual({ id: 'x', name: '' });
  });

  it('collection(Class) opens the declared model of that type', () => {
    class SceneStore extends Scene {
      static async load() {
        return null;
      }
    }
    const p = createMeshPeer({ identity: { peerId: 'A' }, models: [SceneStore] });
    // Shared code opens the base class; the backend's subclass is what applies.
    expect(p.collection(Scene).cfg.load).toBeTypeOf('function');
    // Not declared: the class itself is the model.
    const q = createMeshPeer({ identity: { peerId: 'B' } });
    expect(q.collection(Scene).cfg.clockFields).toEqual(['startEpoch']);
  });
});

describe('instances', () => {
  async function seeded(instances: boolean) {
    const r = pair([Project, Scene], [Project, Scene], instances);
    r.s.collection(Project).create({ id: 'p1', name: 'P' });
    r.s.collection(Scene).create({ id: 's1', projectId: 'p1', name: 'One' });
    r.t.collection(Project);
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
      projectId: 'p1',
      name: 'Two',
      extra: 'not a field',
    });
    expect((await ts.create(fresh).ack).status).toBe('acked');
    await flush();
    const stored = ss.get('s2')!;
    expect(Object.getPrototypeOf(stored)).toBe(Object.prototype);
    expect(stored).toEqual({ id: 's2', projectId: 'p1', name: 'Two' });
  });

  it('a plain peer and an instance peer hold the same document', async () => {
    const { ts, ss } = await seeded(true);
    expect(Object.getPrototypeOf(ss.get('s1'))).toBe(Object.prototype);
    expect({ ...ts.get('s1') }).toEqual(ss.get('s1'));
  });

  it('a class with static instances = true reads as instances, typed', async () => {
    @model('scene')
    class LiveScene extends Scene {
      static instances = true as const;
    }
    const r = pair([Project, Scene], [Project, LiveScene]);
    r.s.collection(Project).create({ id: 'p1', name: 'P' });
    r.s.collection(Scene).create({ id: 's1', projectId: 'p1', name: 'One' });
    r.t.collection(Project);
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
