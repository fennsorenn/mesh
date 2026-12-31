/**
 * Random work on server S, by S, its tab and a server H that shares a project
 * with it, with S stopped and started again in between. After a restart S holds
 * what it held before: every document (loaded or not), its stamps, its place
 * and the order of siblings. FUZZ_FROM, FUZZ_SEEDS, FUZZ_ROUNDS: which to run.
 *
 * On PostgreSQL with FUZZ_PG (a database this may empty) and FUZZ_PG_MODULE (a
 * file from which `pg` can be found; it is no dependency of this package).
 */
import { createRequire } from 'node:module';
import { afterAll, describe, expect, it, vi } from 'vitest';
import { shareIdFor, type MeshPeer, type WriteHandle } from '@fennsorenn/mesh';
import {
  at,
  CLIP_TABLES,
  Disk,
  Net,
  plain,
  RUCD,
  start,
  state,
  type Kind,
  type Server,
  type Way,
} from './rig.js';
import type { AsyncDatabase, Row } from '../src/sql.js';
import type { AsyncStorage } from '../src/storage.js';

const env = process.env;
const FROM = Number(env.FUZZ_FROM ?? 1);
const SEEDS = Number(env.FUZZ_SEEDS ?? 6);
const ROUNDS = Number(env.FUZZ_ROUNDS ?? 5);

const TYPES = ['project', 'scene', 'node', 'light', 'clip', 'mount'];
const SHARE = shareIdFor('H', 'hp');
const home = (id: string) => ({ rtype: 'home', id });

function random(seed: number) {
  let a = seed * 0x9e3779b1;
  const next = () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const int = (n: number) => Math.floor(next() * n);
  return {
    int,
    chance: (p: number) => next() < p,
    pick: <T>(l: T[]): T => l[int(l.length)],
  };
}

/** Everything S holds, once all of its own tree is loaded. */
async function whole(p: MeshPeer) {
  for (const { id } of p.tree.children('S', 'project'))
    await p.lazy.ensure({ rtype: 'project', id }, 'subtree');
  const docs = new Map<string, unknown>();
  const parents = new Map<string, string>();
  const tombs: string[] = [];
  for (const t of TYPES) {
    const { replica } = p.collection(t);
    for (const id of p.tree
      .subtree('S')
      .filter((r) => r.rtype === t && p.isOwnHome(t, r.id))
      .map((r) => r.id)) {
      docs.set(id, {
        ...state(p, t, id),
        kids: p.tree.children(id).map((c) => c.id),
      });
      parents.set(id, p.tree.parentOf(id)!.id);
    }
    // (Known, for M11: what was on its way as the last mount went stays in
    // memory, see divergences.test.ts of the core.)
    if (p.mountsOf(SHARE).length)
      for (const { id, ...rest } of cachedOf(p, t)) docs.set(id, rest);
    // (Of another home's, none is kept.)
    for (const id of made)
      if (replica.isTombstoned(id) && p.isOwnHome(t, id)) tombs.push(id);
  }
  return { docs, parents, tombs };
}
const cachedOf = (p: MeshPeer, t: string) =>
  p
    .collection(t)
    .all()
    .map((d) => (d as { id: string }).id)
    .filter((id) => !p.isOwnHome(t, id))
    .map((id) => ({ id, ...state(p, t, id) }));

let made = new Set<string>();

/** (The order of keys means nothing.) */
const plainly = (x: unknown): string | undefined =>
  JSON.stringify(x, (_, v) =>
    v && typeof v === 'object' && !Array.isArray(v)
      ? Object.fromEntries(
          Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1))
        )
      : v
  );

/** What differs, one line for each document. */
function diff(is: Map<string, unknown>, was: Map<string, unknown>): string[] {
  const out: string[] = [];
  for (const id of new Set([...is.keys(), ...was.keys()])) {
    const [a, b] = [is, was].map((m) => plainly(m.get(id)));
    if (a !== b) out.push(`${id}: ${a} was ${b}`);
  }
  return out;
}

async function run(seed: number, disk: Disk): Promise<void> {
  const r = random(seed);
  made = new Set();
  let n = 0;
  const id = (p: string) => {
    const x = `${p}${++n}`;
    made.add(x);
    return x;
  };
  let s: Server = await start(disk);
  const h = plain('H');
  let t = plain('S#t');
  const net = new Net();
  const acks: WriteHandle['ack'][] = [];
  /** What S's own home has to have, by what it told (a removal takes all). */
  let tree = new Map<string, string>();
  const watch = () => {
    for (const type of TYPES)
      s.peer.collection(type).onCommitted((c) => {
        if (c.rtype !== type || c.cached || c.dropped) return;
        const up = c.place?.parent?.id;
        s.peer.afterCommit(() => told(c.op === 'remove', c.id, up!));
      });
    const told = (removed: boolean, id: string, up: string) => {
      if (!removed) return void tree.set(id, up);
      const gone = new Set([id]);
      for (let was = 0; was !== gone.size;) {
        was = gone.size;
        for (const [d, up] of tree) if (gone.has(up)) gone.add(d);
      }
      for (const d of gone) tree.delete(d);
    };
    s.peer.collection('node').onCommitted((c) => {
      if ((c.doc as { name?: string })?.name === 'refuse')
        throw new Error('refused');
    });
  };
  watch();
  s.peer.grants.grant({
    id: 'tabs',
    grantee: 'S',
    root: home('S'),
    types: [...TYPES, 'share'],
    rights: RUCD,
  });
  h.collection('project').create({ id: 'hp', name: 'H' }, at('home', 'H'));
  h.grants.grant({
    id: 'g',
    grantee: 'S',
    root: { rtype: 'project', id: 'hp' },
    types: TYPES,
    rights: RUCD,
  });
  const join = async () => {
    net.link(s.peer, h);
    net.link(s.peer, t);
    await net.settle();
    void t.subscribe({ types: ['project', 'scene'], root: home('S') });
  };
  await join();
  s.peer.collection('project').create({ id: id('p'), name: 'P' });
  s.peer
    .collection('mount')
    .create({ id: id('m'), home: 'H', root: 'hp' }, at('home', 'S'));

  const value = () =>
    r.pick<unknown>([null, 1, 'x', '', true, { a: [1, null] }]);
  const step = (p: MeshPeer, own: string) => {
    const all = (type: string) =>
      p.tree
        .subtree(own)
        .filter((x) => x.rtype === type)
        .map((x) => x.id);
    const theirs = p === h ? 'hp' : undefined;
    const projects = theirs ? [theirs] : all('project');
    const scenes = all('scene');
    const nodes = [...all('node'), ...all('light')];
    const where = (): object =>
      r.pick<object>([{}, { at: 'start' }, { at: 'end' }]);
    const keep = (w: WriteHandle) => void acks.push(w.ack);
    const typeOf = (x: string) => (all('light').includes(x) ? 'light' : 'node');
    switch (r.int(10)) {
      case 0:
        if (p !== h && r.chance(0.3))
          keep(
            p
              .collection('project')
              .create({ id: id('p'), name: 'Q' }, at('home', 'S'))
          );
        break;
      case 1:
      case 2:
        if (projects.length)
          keep(
            p
              .collection('scene')
              .create(
                { id: id('s'), name: value(), width: r.int(9) / 4 } as never,
                { ...at('project', r.pick(projects)), ...where() }
              )
          );
        break;
      case 3:
      case 4: {
        if (!scenes.length) break;
        const under = nodes.length && r.chance(0.5) ? r.pick(nodes) : undefined;
        const parent = under
          ? at(typeOf(under), under)
          : at('scene', r.pick(scenes));
        const type = r.pick(['node', 'light', 'clip']);
        if (type === 'clip')
          keep(
            p
              .collection('clip')
              .create(
                { id: id('k'), name: 'k', keys: { a: r.int(5) } },
                at('scene', r.pick(scenes))
              )
          );
        else
          keep(
            p.collection(type).create(
              {
                id: id('n'),
                name: r.chance(0.1) ? 'refuse' : 'n',
                power: value(),
              } as never,
              { ...parent, ...where() }
            )
          );
        break;
      }
      case 5:
        if (scenes.length)
          keep(
            p.collection('scene').update(r.pick(scenes), {
              [r.pick(['name', 'look', 'width', 'odd'])]: value(),
            } as never)
          );
        if (nodes.length) {
          const x = r.pick(nodes);
          keep(
            p
              .collection(typeOf(x))
              .update(x, { at: { x: r.int(9), y: 0 } } as never)
          );
        }
        break;
      case 6:
        if (nodes.length && scenes.length) {
          const x = r.pick(nodes);
          keep(
            p
              .collection(typeOf(x))
              .move(x, { ...at('scene', r.pick(scenes)), ...where() })
          );
        }
        if (scenes.length > 1 && projects.length)
          keep(
            p.collection('scene').move(r.pick(scenes), {
              ...at('project', r.pick(projects)),
              ...where(),
            })
          );
        break;
      case 7: {
        const all = [
          ...nodes.map((x) => [typeOf(x), x]),
          ...scenes.map((x) => ['scene', x]),
        ];
        if (all.length) {
          const [type, x] = r.pick(all);
          keep(p.collection(type).remove(x));
        } else if (p !== h && projects.length > 1)
          keep(p.collection('project').remove(r.pick(projects)));
        if (p === s.peer && projects.length > 2)
          keep(p.collection('project').remove(r.pick(projects)));
        break;
      }
      case 8:
        if (r.chance(0.7)) p.undo();
        else p.redo();
        break;
      case 9:
        p.batch(() => {
          if (scenes.length) {
            const up = r.pick(scenes);
            const x = id('n');
            p.collection('node').create({ id: x, name: 'b' }, at('scene', up));
            p.collection('node').create(
              { id: id('n'), name: r.chance(0.3) ? 'refuse' : 'c' },
              at('node', x)
            );
            if (r.chance(0.3)) p.collection('scene').remove(up);
          }
        });
    }
  };

  for (let round = 0; round < ROUNDS; round++) {
    for (let i = 0; i < 14; i++) {
      const who = r.pick(['S', 'S', 't', 'H']);
      if (who === 'S') step(s.peer, 'S');
      else if (who === 't') step(t, 'S');
      else step(h, 'H');
      if (r.chance(0.3)) await net.settle();
      if (r.chance(0.2))
        for (const { id } of s.peer.tree
          .subtree('S')
          .filter((x) => x.rtype === 'scene'))
          if (r.chance(0.5)) s.peer.lazy.unload({ rtype: 'scene', id });
    }
    await net.settle();
    await vi.waitFor(async () => {
      await s.stored();
      await net.settle();
    });
    const before = await whole(s.peer);
    await s.stored();
    // Nothing was lost on the way, what is not in memory included.
    expect((s.storage as AsyncStorage).failedSets ?? 0).toBe(0);
    expect(diff(before.parents, tree), `seed ${seed}, told`).toEqual([]);
    net.cut('S', 'H');
    net.cut('S', 'S#t');
    await s.stop();
    s = await start(disk);
    const after = await whole(s.peer);
    expect(
      diff(after.docs, before.docs),
      `seed ${seed}, round ${round}`
    ).toEqual([]);
    // (What was removed with a document that is gone is told when asked for.)
    for (const id of before.tombs) {
      const all = TYPES.map((t) => s.peer.collection(t));
      for (const c of all) await c.load(id);
      const known = all.some((c) => c.replica.isTombstoned(id));
      expect(known, `seed ${seed}, round ${round}: ${id}`).toBe(true);
    }
    tree = new Map(after.parents);
    await s.stop();
    s = await start(disk);
    watch();
    if (r.chance(0.3)) t = plain('S#t');
    await join();
  }
  await s.stop();
  t.close();
  h.close();
}

const quiet = () => {
  const e = vi.spyOn(console, 'error').mockImplementation(() => {});
  const w = vi.spyOn(console, 'warn').mockImplementation(() => {});
  return () => (e.mockRestore(), w.mockRestore());
};

const kinds: [Kind, Way][] = [
  ['json', 'sync'],
  ['json', 'async'],
  ['typed', 'sync'],
  ['typed', 'async'],
];
describe.runIf(!env.FUZZ_PG).each(kinds)('random work: %s, %s', (kind, way) => {
  it.each(Array.from({ length: SEEDS }, (_, i) => FROM + i))(
    'seed %i',
    async (seed) => {
      const back = quiet();
      try {
        await run(seed, new Disk(kind, way));
      } finally {
        back();
      }
    },
    60_000
  );
});

describe.runIf(env.FUZZ_PG)('random work on PostgreSQL', () => {
  const pg = env.FUZZ_PG ? createRequire(env.FUZZ_PG_MODULE!)('pg') : undefined;
  const pool = pg && new pg.Pool({ connectionString: env.FUZZ_PG, max: 4 });
  afterAll(() => pool?.end());
  /** (`clips` in the rig writes its statements for SQLite.) */
  const own = (sql: string) => {
    let n = 0;
    return sql.replace(/\?/g, () => `$${++n}`);
  };
  const on = (c: {
    query(sql: string, p?: unknown[]): Promise<{ rows: Row[] }>;
  }) => ({
    run: (sql: string, p: readonly unknown[]) => c.query(own(sql), [...p]),
    query: async (sql: string, p: readonly unknown[]) =>
      (await c.query(own(sql), [...p])).rows,
  });
  const db: AsyncDatabase = pool && {
    ...on(pool),
    transaction: async (fn) => {
      const c = await pool.connect();
      try {
        await c.query('BEGIN');
        await fn(on(c));
        await c.query('COMMIT');
      } catch (e) {
        await c.query('ROLLBACK');
        throw e;
      } finally {
        c.release();
      }
    },
  };
  /** (Its tables are made by the adapter, but for those it isn't told of.) */
  class PgDisk extends Disk {
    override driver() {
      return db;
    }
  }
  it.each(
    (['json', 'typed'] as const).flatMap((k) =>
      Array.from({ length: SEEDS }, (_, i) => [k, FROM + i] as const)
    )
  )(
    '%s, seed %i',
    async (kind, seed) => {
      const back = quiet();
      await pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public');
      const disk = new PgDisk('json', 'async');
      (disk as { kind: Kind }).kind = kind;
      disk.schema = async (sql) => {
        for (const x of [...CLIP_TABLES, ...sql]) await pool.query(x);
      };
      try {
        await run(seed, disk);
      } finally {
        back();
      }
    },
    120_000
  );
});
