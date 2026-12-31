/**
 * Caches follow their subscriptions (dev-notes/plans/mesh-home-tree.md,
 * phase 4): a peer holds a document because it is its home or because a
 * subscription covers it.
 *
 * - A snapshot from the home, or from a server whose subscription to the
 *   home is current (SnapshotScope), is complete for its scope: what the
 *   receiver holds there and the snapshot lacks is forgotten, no delete
 *   record, and so are the receiver's tombstones. Kept: the receiver's own
 *   home, its pending writes, and what changed since the subscription went
 *   out. Runtime state a server writes about another home's documents lives
 *   in its own home (phase 6), so the home's snapshot has no runtime
 *   exception.
 * - A direct link (tab to tab) vouches only for the sending tab's home.
 * - Unsubscribing or losing a grant forgets what nothing else covers.
 * - What a server forgets it tells its subscribers (DropMsg).
 *
 * Topology for most tests: server B subscribes to server A (and A can
 * "restart": a fresh peer with the same id over a second link, holding only
 * what a durable peer hydrates); T is B's tab; C is another server that may
 * serve B too. Every top-level document hangs off A's home unless it names
 * another (`home`).
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import type { ModelDecl } from '../src/collection.js';
import type { AppliedChange } from '../src/replica.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage, SubOkMsg } from '../src/wire.js';
import { home, placed, placedModels, RUCD } from './grantShapes.js';
import {
  linked,
  settle,
  SHARE_ID,
  space,
  writes,
  type Doc as CDoc,
} from './collabShape.js';
import { colOf } from './declare.js';

interface Doc {
  id: string;
  x?: number;
  p?: string;
  home?: string;
  /** Names another document by id (a writer-tree patch's target). */
  ref?: string;
}

const parent = (d: Doc) =>
  d.p ? { rtype: 'note', id: d.p } : home(d.home ?? 'A');
const MODELS: Record<string, ModelDecl<any>> = {
  note: {},
  live: { channels: ['runtime'] },
};
const TYPES = ['note', 'live'];
const READ = { read: true };

/** Wraps a transport: `onSend` sees what the wrapped side sends (return
 *  false to drop it), `onRecv` what it receives. */
function wrap(
  t: MeshTransport,
  hooks: {
    onSend?: (m: MeshMessage) => boolean | void;
    onRecv?: (m: MeshMessage) => void;
  }
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          hooks.onRecv?.(msg);
          h.message(peer, msg);
        },
        peerConnected: (peer, link) =>
          h.peerConnected(peer, {
            ...link,
            send: (msg: MeshMessage) => {
              if (hooks.onSend?.(msg) === false) return;
              link.send(msg);
            },
          }),
      }),
    stop: () => t.stop(),
  };
}

interface Opts {
  withT?: boolean;
  withC?: boolean;
}

async function topology(opts: Opts = {}) {
  const pairs: LoopbackPair[] = [];
  const pair = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const ab1 = pair('A', 'B');
  const ab2 = pair('A', 'B'); // the restarted A's link; idle until then
  const cb = pair('C', 'B');
  const bt = pair('B', 'B#t');
  const flush = async (ms = 20) => {
    for (let i = 0; i < 4; i++) {
      for (const p of pairs) await p.flush();
      await new Promise((r) => setTimeout(r, ms));
    }
  };
  const ctl = {
    /** Drop what B sends A that is a write (it never reaches A). */
    blockWrites: false,
    /** Runs when B sends a `sub` to A. */
    onSub: undefined as (() => void) | undefined,
  };
  const toA = wrap.bind(null);
  const bSide = (t: MeshTransport) =>
    toA(t, {
      onSend: (m) => {
        if (ctl.blockWrites && (m.t === 'op' || m.t === 'tx')) return false;
        if (m.t === 'sub') queueMicrotask(() => ctl.onSub?.());
      },
    });
  const cfg = {
    models: placedModels(MODELS),
    clockHandshakeTimeoutMs: 50,
    ackTimeoutMs: 10_000,
  };
  const startA = (transport: MeshTransport, now?: () => number) => {
    const a = createMeshPeer({
      identity: { peerId: 'A' },
      transports: [transport],
      ...cfg,
      ...(now ? { now } : {}),
    });
    for (const rtype of TYPES) placed<Doc>(a, rtype, { parent });
    a.grants.grant({
      id: 'toB',
      grantee: 'B',
      root: home('A'),
      types: TYPES,
      rights: RUCD,
    });
    // C may write A's runtime state (it reaches A only through B).
    a.grants.grant({
      grantee: 'C',
      root: home('A'),
      types: ['live'],
      rights: RUCD,
    });
    return a;
  };
  let a = startA(ab1.a);
  const c = createMeshPeer({
    identity: { peerId: 'C' },
    transports: opts.withC ? [cb.a] : [],
    ...cfg,
  });
  for (const rtype of TYPES) placed<Doc>(c, rtype, { parent });
  c.grants.grant({
    grantee: 'B',
    root: home('A'),
    types: ['live'],
    rights: READ,
  });
  const b = createMeshPeer({
    identity: { peerId: 'B' },
    transports: [bSide(ab1.b), bSide(ab2.b), cb.b, bt.a],
    ...cfg,
  });
  for (const rtype of TYPES) placed<Doc>(b, rtype, { parent });
  // B's own documents (home B), which its tab may do everything with.
  b.grants.grant({ grantee: 'B', root: home('B'), types: TYPES, rights: RUCD });
  const t = createMeshPeer({
    identity: { peerId: 'B#t' },
    transports: opts.withT ? [bt.b] : [],
    ...cfg,
  });
  for (const rtype of TYPES) placed<Doc>(t, rtype, { parent });
  await flush();
  const subs = TYPES.map((rtype) => b.subscribe({ types: [rtype] }));
  await flush();
  if (opts.withT) {
    for (const rtype of TYPES) void t.subscribe({ types: [rtype] });
    await flush();
  }
  const removes: AppliedChange<Doc>[] = [];
  for (const rtype of TYPES)
    colOf<Doc>(b, rtype).observe('**', (ch) => {
      if (ch.op === 'remove') removes.push(ch);
    });

  return {
    get a() {
      return a;
    },
    b,
    c,
    t,
    ctl,
    flush,
    removes,
    bt,
    ab1,
    /** B's subscriptions to `note` and `live` everywhere. */
    subs,
    note: (p: MeshPeer) => colOf<Doc>(p, 'note'),
    live: (p: MeshPeer) => colOf<Doc>(p, 'live'),
    async restartA(
      hydrate: (a: MeshPeer) => void = () => {},
      now?: () => number
    ) {
      ab1.disconnect();
      a.close();
      a = startA(ab2.a, now);
      hydrate(a);
      await flush();
    },
    close() {
      for (const p of [a, b, c, t]) p.close();
    },
  };
}

describe('a complete snapshot (from the home)', () => {
  it('drops a held document and a held runtime document it lacks, leaving no tombstone', async () => {
    const x = await topology({ withT: true });
    try {
      x.note(x.a).create({ id: 'n1', x: 1 });
      x.live(x.a).create({ id: 'r1', x: 1 });
      await x.flush();
      expect(x.note(x.t).get('n1')).toMatchObject({ x: 1 });
      expect(x.live(x.t).get('r1')).toMatchObject({ x: 1 });

      await x.restartA(); // its store lost n1 (no tombstone), r1 was runtime
      for (const p of [x.b, x.t]) {
        expect(x.note(p).get('n1')).toBeUndefined();
        expect(x.live(p).get('r1')).toBeUndefined();
        expect(x.note(p).replica.isTombstoned('n1')).toBe(false);
        expect(x.live(p).replica.isTombstoned('r1')).toBe(false);
      }
      expect(x.removes.map((r) => [r.id, r.dropped, r.origin]).sort()).toEqual([
        ['n1', true, 'A'],
        ['r1', true, 'A'],
      ]);
      // The author publishing it again brings it back, also with a clock
      // far behind the stamps it had before.
      await x.restartA(undefined, () => Date.now() - 60_000);
      x.live(x.a).create({ id: 'r1', x: 2 });
      await x.flush();
      expect(x.live(x.t).get('r1')).toMatchObject({ x: 2 });
    } finally {
      x.close();
    }
  });

  it('keeps a pending write of our own, and one we forwarded for our tab', async () => {
    const x = await topology({ withT: true });
    try {
      x.ctl.blockWrites = true; // the writes never reach A: no ack comes
      void x.note(x.b).create({ id: 'mine', x: 1 });
      void x.note(x.t).create({ id: 'tabs', x: 1 });
      await x.flush();
      expect(x.b.status().pendingAcks).toBe(1);
      x.ctl.blockWrites = false;
      await x.restartA();
      expect(x.note(x.b).get('mine')).toMatchObject({ x: 1 });
      expect(x.note(x.b).get('tabs')).toMatchObject({ x: 1 });
      expect(x.note(x.t).get('tabs')).toMatchObject({ x: 1 });
    } finally {
      x.close();
    }
  });

  it('keeps what changed here after the subscription went out: our write, or an op over another link', async () => {
    const x = await topology({ withC: true });
    try {
      let wrote = false;
      x.ctl.onSub = () => {
        if (wrote) return;
        wrote = true;
        // Ours, applied before the snapshot arrives…
        x.live(x.b).create({ id: 'p1', x: 1 });
        // …and C's (A lets C write there), which reaches B over its own
        // link first; B passes it on to A.
        x.live(x.c).create({ id: 'fromC', x: 1 });
      };
      await x.restartA();
      x.ctl.onSub = undefined;
      expect(wrote).toBe(true);
      expect(x.live(x.b).get('p1')).toMatchObject({ x: 1 });
      expect(x.live(x.b).get('fromC')).toMatchObject({ x: 1 });
      expect(x.live(x.a).get('fromC')).toMatchObject({ x: 1 });
    } finally {
      x.close();
    }
  });

  it('runtime state this server wrote into the home is sent again after the home restarted', async () => {
    const x = await topology();
    try {
      x.live(x.b).create({ id: 'ours', x: 1 });
      x.live(x.a).create({ id: 'theirs', x: 1 });
      await x.flush();
      expect(x.live(x.a).get('ours')).toMatchObject({ x: 1 });
      await x.restartA(); // A's runtime state is gone; B still has what it wrote
      for (const p of [x.a, x.b]) {
        expect(x.live(p).get('ours')).toMatchObject({ x: 1 });
        expect(x.live(p).get('theirs')).toBeUndefined();
      }
    } finally {
      x.close();
    }
  });

  it("runtime state in the writer's own tree survives the author's restart", async () => {
    const x = await topology({ withT: true });
    try {
      x.note(x.a).create({ id: 'target', x: 1 });
      await x.flush();
      // B's patch about A's document: in B's home, naming the target by id.
      x.live(x.b).create({ id: '~B:target', home: 'B', ref: 'target', x: 2 });
      await x.flush();
      expect(x.live(x.t).get('~B:target')).toMatchObject({ ref: 'target' });
      expect(x.live(x.a).get('~B:target')).toBeUndefined();

      await x.restartA((a) =>
        colOf<Doc>(a, 'note').create({ id: 'target', x: 1 })
      );
      for (const p of [x.b, x.t])
        expect(x.live(p).get('~B:target')).toMatchObject({
          x: 2,
          ref: 'target',
        });
      expect(x.note(x.b).get('target')).toMatchObject({ x: 1 });
    } finally {
      x.close();
    }
  });

  it('replaces a held copy stamped newer (the restarted home’s clock is behind)', async () => {
    const x = await topology({ withT: true });
    try {
      x.note(x.a).create({ id: 'n1', x: 1 });
      x.live(x.a).create({ id: 'r1', x: 1 });
      await x.flush();
      const changes: AppliedChange<Doc>[] = [];
      x.note(x.b).observe('**', (ch) => changes.push(ch));
      const behind = () => Date.now() - 60_000;
      await x.restartA((a) => {
        colOf<Doc>(a, 'note').create({ id: 'n1', x: 5 });
        colOf<Doc>(a, 'live').create({ id: 'r1', x: 5 });
      }, behind);
      for (const p of [x.b, x.t]) {
        expect(x.note(p).get('n1')).toMatchObject({ x: 5 });
        expect(x.live(p).get('r1')).toMatchObject({ x: 5 });
      }
      // Replaced in place at B: an update, not a removal. (B's tab, whose
      // copy is stamped newer too, is told to forget its copy first.)
      expect(changes.map((c) => c.op)).toEqual(['upsert']);
      // Later writes from the home apply again.
      x.note(x.a).set('n1', 'x', 6);
      await x.flush();
      expect(x.note(x.t).get('n1')).toMatchObject({ x: 6 });
    } finally {
      x.close();
    }
  });

  it("clears the receiver's tombstones in its scope, and leaves those of the receiver's own home", async () => {
    const x = await topology();
    try {
      const cleared: AppliedChange<Doc>[] = [];
      x.note(x.b).onCommitted((c) => {
        if (c.tombstoneCleared) cleared.push(c);
      });
      x.note(x.b).putTombstone('gone', { t: 1e15, c: 0, n: 'B' }, ['A']);
      x.note(x.b).putTombstone('own', { t: 1e15, c: 0, n: 'B' }, ['B']);
      await x.restartA((a) =>
        colOf<Doc>(a, 'note').create({ id: 'gone', x: 1 })
      );
      expect(x.note(x.b).replica.isTombstoned('own')).toBe(true);
      // The home's copy, older than the tombstone was, is what stands.
      expect(x.note(x.b).get('gone')).toMatchObject({ x: 1 });
      expect(cleared.map((c) => c.id)).toEqual(['gone']);
    } finally {
      x.close();
    }
  });

  it('removes of a document of another home are marked cached; of our own, not', async () => {
    const x = await topology();
    try {
      const seen: AppliedChange<Doc>[] = [];
      x.note(x.b).onCommitted((c) => {
        if (c.op === 'remove') seen.push(c);
      });
      x.note(x.a).create({ id: 'theirs' });
      x.note(x.b).create({ id: 'own', home: 'B' });
      await x.flush();
      x.note(x.a).remove('theirs');
      await x.note(x.b).remove('own').ack;
      await x.flush();
      expect(seen.map((c) => [c.id, !!c.cached]).sort()).toEqual([
        ['own', false],
        ['theirs', true],
      ]);
      // The in-memory tombstone stays for LWW against ops in flight.
      expect(x.note(x.b).replica.isTombstoned('theirs')).toBe(true);
    } finally {
      x.close();
    }
  });
});

describe('unsubscribing and losing a grant', () => {
  it('unsubscribe forgets what nothing else covers, and tells our subscribers', async () => {
    const x = await topology({ withT: true });
    try {
      x.note(x.a).create({ id: 'n1' });
      x.note(x.a).create({ id: 'n2' });
      x.note(x.b).create({ id: 'own', home: 'B' });
      await x.flush();
      const one = await x.b.subscribe({
        types: ['note'],
        root: { rtype: 'note', id: 'n1' },
      });
      // End the broad `note` subscription made by topology().
      (await x.subs[0]).unsubscribe();
      await x.flush();
      expect(x.note(x.b).get('n1')).toBeDefined(); // the n1 subscription covers it
      expect(x.note(x.b).get('n2')).toBeUndefined();
      expect(x.note(x.b).replica.isTombstoned('n2')).toBe(false);
      expect(x.note(x.b).get('own')).toBeDefined(); // our own home
      expect(x.note(x.t).get('n2')).toBeUndefined(); // told (DropMsg)
      expect(x.note(x.t).get('n1')).toBeDefined();
      expect(x.note(x.a).get('n2')).toBeDefined(); // still there at its home
      one.unsubscribe();
      await x.flush();
      expect(x.note(x.b).get('n1')).toBeUndefined();
    } finally {
      x.close();
    }
  });

  it('withdrawing a grant forgets; narrowing forgets what is no longer readable; a link drop keeps', async () => {
    const x = await topology({ withT: true });
    try {
      x.note(x.a).create({ id: 'n1' });
      x.note(x.a).create({ id: 'k1', p: 'n1' });
      x.note(x.a).create({ id: 'n2' });
      await x.flush();
      // A link drop is not a grant loss.
      x.ab1.disconnect();
      await x.flush();
      expect(x.note(x.b).get('n2')).toBeDefined();
      x.ab1.connect();
      await x.flush();
      // Narrowed to n1's subtree: n2 goes, here and at our tab.
      x.a.grants.grant({
        id: 'toB',
        grantee: 'B',
        root: { rtype: 'note', id: 'n1' },
        types: TYPES,
        rights: RUCD,
      });
      await x.flush();
      expect(x.note(x.b).get('n2')).toBeUndefined();
      expect(x.note(x.t).get('n2')).toBeUndefined();
      expect(x.note(x.b).get('k1')).toBeDefined();
      // Withdrawn: the rest goes too.
      x.a.grants.revoke('toB');
      await x.flush();
      expect(x.note(x.b).get('n1')).toBeUndefined();
      expect(x.note(x.b).get('k1')).toBeUndefined();
      expect(x.note(x.t).get('k1')).toBeUndefined();
      expect(x.note(x.a).get('k1')).toBeDefined();
    } finally {
      x.close();
    }
  });
});

describe('drops (DropMsg)', () => {
  it('a drop from a peer we do not subscribe to for those documents is ignored', async () => {
    const x = await topology({ withC: true });
    try {
      x.note(x.a).create({ id: 'n1' });
      await x.flush();
      // B subscribes to C for `live` only; C "drops" a note.
      (
        x.b as unknown as { onMessage(from: string, m: MeshMessage): void }
      ).onMessage('C', { t: 'drop', docs: [{ rtype: 'note', id: 'n1' }] });
      await x.flush();
      expect(x.note(x.b).get('n1')).toBeDefined();
    } finally {
      x.close();
    }
  });
});

describe('a cached subtree (server B caches A’s space for its tab T)', () => {
  it('B vouches for the cache only while its subscription to A is current', async () => {
    const complete: SubOkMsg['complete'][] = [];
    const xx = await linked();
    try {
      const tDocs = xx.tDocs;
      // T holds a document of the space that S lacks (as an op over a
      // direct link would have left it).
      const put = (id: string) =>
        tDocs.applyOp(
          'upsert',
          id,
          undefined,
          { id, p: 'space', name: id },
          { t: 1, c: 0, n: 'A' },
          { origin: 'A', channel: 'committed' }
        );
      const resub = async () => {
        const s = await xx.t.subscribe({ types: ['doc'] });
        await xx.flush();
        return s;
      };
      const spy = (
        xx.t as unknown as { handleSubOk(from: string, m: SubOkMsg): void }
      ).handleSubOk.bind(xx.t);
      (
        xx.t as unknown as { handleSubOk(from: string, m: SubOkMsg): void }
      ).handleSubOk = (from, m) => {
        complete.push(m.complete);
        spy(from, m);
      };
      // The author is away: S's snapshot answers for S's home only.
      xx.as.disconnect();
      await xx.flush();
      put('extra');
      await resub();
      expect(complete.at(-1)).toEqual([{ home: 'S', root: null }]);
      expect(tDocs.get('extra')).toBeDefined();
      expect(tDocs.get('leaf')).toBeDefined();
    } finally {
      xx.close();
    }
  });

  it('with the subscription current, B’s snapshot answers for the cache', async () => {
    const xx = await linked();
    try {
      const complete: SubOkMsg['complete'][] = [];
      const t = xx.t as unknown as {
        handleSubOk(from: string, m: SubOkMsg): void;
      };
      const orig = t.handleSubOk.bind(xx.t);
      t.handleSubOk = (from, m) => {
        complete.push(m.complete);
        orig(from, m);
      };
      xx.tDocs.applyOp(
        'upsert',
        'extra',
        undefined,
        { id: 'extra', p: 'space', name: 'extra' },
        { t: 1, c: 0, n: 'A' },
        { origin: 'A', channel: 'committed' },
        { parent: space.root, order: '' }
      );
      await xx.t.subscribe({ types: ['doc'] });
      await xx.flush();
      expect(complete.at(-1)).toEqual([
        { home: 'S', root: null },
        { home: 'A', root: space.root },
      ]);
      expect(xx.tDocs.get('extra')).toBeUndefined();
      expect(xx.tDocs.get('leaf')).toBeDefined();
    } finally {
      xx.close();
    }
  });

  it('forgetting a cache runs the taps with dropped, children first', async () => {
    const xx = await linked();
    try {
      const tapped: AppliedChange<CDoc>[] = [];
      xx.sDocs.onCommitted((c) => {
        if (c.dropped) tapped.push(c);
      });
      // The share's last mount goes: its subscription ends.
      xx.sDocs.remove(xx.mountId);
      await xx.flush();
      expect(tapped.map((c) => [c.id, c.dropped, c.v])).toEqual([
        ['leaf', true, undefined],
        ['inner', true, undefined],
        ['space', true, undefined],
      ]);
      expect(xx.tDocs.get('leaf')).toBeUndefined();
      expect(writes(xx.atA)).toEqual([]);
      expect(xx.aDocs.get('leaf')).toBeTruthy();
    } finally {
      xx.close();
    }
  });
});

describe('a direct link (tab to tab) vouches only for the sending tab’s home', () => {
  it('drops nothing of another home, and what the sending tab’s home lacks', async () => {
    // Servers S1 and S2 share S1's docs; S1#a and S2#b are linked directly.
    const pairs: LoopbackPair[] = [];
    const link = (p: string, q: string) => {
      const lb = createLoopbackPair(p, q);
      pairs.push(lb);
      return lb;
    };
    const s1s2 = link('S1', 'S2');
    const s1a = link('S1', 'S1#a');
    const s2b = link('S2', 'S2#b');
    const ab = link('S1#a', 'S2#b');
    const cfg = { models: placedModels(MODELS), clockHandshakeTimeoutMs: 50 };
    const s1 = createMeshPeer({
      identity: { peerId: 'S1' },
      transports: [s1s2.a, s1a.a],
      ...cfg,
    });
    const s2 = createMeshPeer({
      identity: { peerId: 'S2' },
      transports: [s1s2.b, s2b.a],
      ...cfg,
    });
    const a = createMeshPeer({
      identity: { peerId: 'S1#a' },
      transports: [s1a.b],
      ...cfg,
    });
    const b = createMeshPeer({
      identity: { peerId: 'S2#b' },
      transports: [s2b.b],
      ...cfg,
    });
    const flush = async () => {
      for (let i = 0; i < 4; i++) {
        for (const p of pairs) await p.flush();
        await new Promise((r) => setTimeout(r, 20));
      }
    };
    try {
      for (const p of [s1, s2, a, b]) placed<Doc>(p, 'note', { parent });
      // S1 lets S2 (and so S2's tabs) and its own tabs read and write its
      // docs; the tab homes sit below S1's home for coverage.
      s1.grants.grant({
        grantee: 'S2',
        root: home('S1'),
        types: ['note'],
        rights: RUCD,
      });
      s1.grants.grant({
        grantee: 'S1',
        root: home('S1'),
        types: ['note'],
        rights: RUCD,
      });
      s2.grants.grant({
        grantee: 'S2',
        root: home('S2'),
        types: ['note'],
        rights: RUCD,
      });
      colOf<Doc>(s1, 'note').create({ id: 'd1', home: 'S1' });
      await flush();
      await s2.subscribe({ types: ['note'] });
      await a.subscribe({ types: ['note'] });
      await b.subscribe({ types: ['note'] });
      await flush();
      const bn = colOf<Doc>(b, 'note');
      expect(bn.get('d1')).toBeDefined();
      // B holds a doc of S1's home that S1#a lacks, and one of S1#a's home.
      const stamp = { t: 1, c: 0, n: 'S1' };
      const meta = { origin: 'S1', channel: 'committed' };
      bn.applyOp(
        'upsert',
        'onlyB',
        undefined,
        { id: 'onlyB', home: 'S1' },
        stamp,
        meta,
        { parent: home('S1'), order: '' }
      );
      bn.applyOp(
        'upsert',
        'tabHome',
        undefined,
        { id: 'tabHome', home: 'S1#a' },
        stamp,
        meta,
        { parent: home('S1#a'), order: '' }
      );
      a.addTransport(ab.a);
      b.addTransport(ab.b);
      await flush();
      expect(
        b
          .status()
          .subscriptions.find((s) => s.sub.types?.[0] === 'note')
          ?.sources.sort()
      ).toEqual(['S1#a', 'S2']);
      expect(bn.get('onlyB')).toBeDefined();
      expect(bn.get('tabHome')).toBeUndefined();
    } finally {
      for (const p of [s1, s2, a, b]) p.close();
    }
  });
});

describe('mount stamps are not needed (mount again after a local delete)', () => {
  it("a tab deletes the mount; the author edits the space with older stamps; undo mounts it again and brings the author's current space back", async () => {
    const x = await linked();
    try {
      const out = await settle([x.tDocs.remove(x.mountId)], x.flush);
      expect(out.map((o) => o.status)).toEqual(['acked']);
      await x.flush();
      // The mount was the share's last: its cache goes, here and at the tab,
      // without delete records; the author is not asked anything.
      for (const docs of [x.sDocs, x.tDocs]) {
        expect(docs.get(x.mountId)).toBeUndefined();
        for (const id of ['space', 'inner', 'leaf']) {
          expect(docs.get(id)).toBeUndefined();
          expect(docs.replica.isTombstoned(id)).toBe(false);
        }
      }
      expect(writes(x.atA)).toEqual([]);
      expect(x.shares.get(SHARE_ID)).toBeTruthy();
      // The author edits the space, with stamps OLDER than the tab's delete.
      const old = (n: number) => ({ t: 1000 + n, c: 0, n: 'A' });
      x.aDocs.replica.forgetStamps('leaf');
      x.aDocs.applyOp(
        'upsert',
        'leaf',
        undefined,
        { id: 'leaf', p: 'inner', name: 'changed meanwhile' },
        old(1),
        { origin: 'A', channel: 'committed' }
      );
      expect(x.aDocs.get('leaf')?.name).toBe('changed meanwhile');
      // Undo: an ordinary write recreates the mount, which subscribes again.
      expect(x.t.undo()).toBe(true);
      await x.flush();
      for (const docs of [x.sDocs, x.tDocs]) {
        expect(docs.get(x.mountId)).toBeTruthy();
        expect(docs.get('space')).toBeTruthy();
        expect(docs.get('inner')).toBeTruthy();
        expect(docs.get('leaf')?.name).toBe('changed meanwhile');
        for (const id of ['space', 'inner', 'leaf'])
          expect(docs.replica.isTombstoned(id)).toBe(false);
      }
    } finally {
      x.close();
    }
  });
});

describe('a refused write over a tombstone keeps where the tombstone sat', () => {
  /** S holds `top` (its home) with `kid` under it, removed: its tombstone
   *  records its chain and home. */
  async function removedKid(opts: { remote: boolean }) {
    const x = await linked({ mount: false });
    // S refuses (its tap fails) any doc named 'boom'.
    x.sDocs.onCommitted((c) => {
      if (c.doc?.name === 'boom') throw new Error('boom');
    });
    x.sDocs.create({ id: 'top', home: 'S', name: 'top' });
    x.sDocs.create({ id: 'kid', p: 'top', name: 'kid' });
    await x.flush();
    x.sDocs.remove('kid');
    await x.flush();
    const peer = opts.remote ? x.t : x.s;
    const docs = opts.remote ? x.tDocs : x.sDocs;
    expect(docs.replica.isTombstoned('kid')).toBe(true);
    return { x, peer, docs };
  }

  const place = (peer: MeshPeer) => ({
    chain: [...peer.removedChainOf('kid')],
    own: peer.isOwnHome('doc', 'kid'),
  });

  it('a set refused where it is decided', async () => {
    const { x, peer, docs } = await removedKid({ remote: false });
    try {
      const before = place(peer);
      expect(before.chain).toEqual(['kid', 'top', 'S']);
      const out = await settle(
        [docs.create({ id: 'kid', p: 'top', name: 'boom' })],
        x.flush
      );
      expect(out[0].status).toBe('rejected');
      expect(docs.replica.isTombstoned('kid')).toBe(true);
      expect(place(peer)).toEqual(before);
      expect(peer.tree.parentOf('kid')).toBeNull();
    } finally {
      x.close();
    }
  });

  it('a pending write its decider refuses', async () => {
    const { x, peer, docs } = await removedKid({ remote: true });
    try {
      const before = place(peer);
      expect(before.chain).toEqual(['kid', 'top', 'S']);
      expect(before.own).toBe(false);
      const out = await settle(
        [docs.create({ id: 'kid', p: 'top', name: 'boom' })],
        x.flush
      );
      expect(out[0].status).toBe('rejected');
      expect(docs.replica.isTombstoned('kid')).toBe(true);
      expect(place(peer)).toEqual(before);
      expect(peer.tree.parentOf('kid')).toBeNull();
    } finally {
      x.close();
    }
  });
});
