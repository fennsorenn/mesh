/**
 * Direct links and link state (principle 8).
 *
 * Two servers: S1 holds the documents and grants S2 rights on them (a shared
 * space); tab A belongs to S1, tab B to S2. A and B may also hold a direct
 * link — what a WebRTC link will be; here it is just another loopback
 * transport, since the mesh is transport-agnostic.
 *
 * Nothing here subscribes to a particular peer. B learns from S2 which grants
 * concern it (including the one S1 gave S2), so once the direct link is up, A —
 * a participant of the grantor — is a source for B, and A serves B on S1's
 * behalf with the grants S1 delegated to it. B tells S2 it gets A's traffic
 * first-hand, so S2 stops relaying A's LOSSY ops to B; reliable traffic keeps
 * flowing through the servers as the path that survives a direct link
 * dropping silently, and duplicates apply once.
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import {
  type MeshMessage,
  type OpEnvelope,
} from '../src/wire.js';
import type { Rights } from '../src/sync.js';
import type { MeshTransport } from '../src/transport.js';
import { home, homeParent, RUCD, placed, placedModels } from './grantShapes.js';
import { colOf } from './declare.js';
import { rawSigner } from './raw.js';

const MODELS = placedModels({
  doc: {},
  other: {},
  cmd: { message: true },
});

interface Doc {
  id: string;
  x?: number;
  [k: string]: unknown;
}

/** Records what a transport delivers, with the link it came over. */
function recorded(
  t: MeshTransport,
  seen: { from: string; msg: MeshMessage }[]
): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          seen.push({ from: peer, msg });
          h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

/** A grant on `rtype` everywhere under `root`'s home (S1's by default:
 *  every document here hangs off S1's home). */
const grant = (
  grantee: string,
  rtype: string,
  rights: Rights = RUCD,
  root = 'S1'
) => ({ grantee, root: home(root), types: [rtype], rights });
const parent = homeParent('S1');
const sub = (rtype: string, channels?: string[]) => ({
  types: [rtype],
  ...(channels ? { channels } : {}),
});

function square() {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const s1s2 = link('S1', 'S2');
  const s1a = link('S1', 'S1#a');
  const s2b = link('S2', 'S2#b');
  const s1 = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S1' },
    transports: [s1s2.a, s1a.a],
  });
  const s2 = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S2' },
    transports: [s1s2.b, s2b.a],
  });
  const atB: { from: string; msg: MeshMessage }[] = [];
  const a = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S1#a' },
    transports: [s1a.b],
  });
  const b = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S2#b' },
    transports: [recorded(s2b.b, atB)],
  });
  const s1Docs = placed<Doc>(s1, 'doc', { parent });
  const s2Docs = placed<Doc>(s2, 'doc', { parent });
  const aDocs = placed<Doc>(a, 'doc', { parent });
  const bDocs = placed<Doc>(b, 'doc', { parent });
  // Each server's tabs may do everything at home; S1 shares its docs with S2.
  const s2Grant = s1.grants.grant(grant('S2', 'doc'));
  s1.grants.grant(grant('S1', 'doc'));
  s2.grants.grant(grant('S2', 'doc', RUCD, 'S2'));

  let direct: LoopbackPair | undefined;
  const linkDirect = () => {
    direct = link('S1#a', 'S2#b');
    a.addTransport(direct.a);
    b.addTransport(recorded(direct.b, atB));
  };
  const flush = async () => {
    for (let i = 0; i < 6; i++) for (const p of pairs) await p.flush();
  };
  return {
    s1,
    s2,
    a,
    b,
    s1Docs,
    s2Docs,
    aDocs,
    bDocs,
    s2Grant,
    atB,
    linkDirect,
    direct: () => direct!,
    link,
    flush,
  };
}

/** How many ops of `origin` reached B over the link to `from`. */
const arrived = (
  seen: { from: string; msg: MeshMessage }[],
  from: string,
  origin: string,
  ch?: string
) =>
  seen.filter(
    ({ from: f, msg: m }) =>
      f === from &&
      m.t === 'op' &&
      m.origin === origin &&
      (ch === undefined || m.ch === ch)
  ).length;

async function shared() {
  const t = square();
  t.s1Docs.create({ id: 'd1', x: 0 });
  await t.flush();
  await t.s2.subscribe(sub('doc'));
  await t.a.subscribe(sub('doc'));
  const subB = await t.b.subscribe(sub('doc'));
  await t.flush();
  return { ...t, subB };
}

describe('sources follow grants', () => {
  it('a subscription is served by whoever granted it, without naming them', async () => {
    const t = await shared();
    expect(t.bDocs.get('d1')?.x).toBe(0); // S1 → S2 → B
    t.aDocs.set('d1', 'x', 3);
    await t.flush();
    expect(t.bDocs.get('d1')?.x).toBe(3);
  });

  it("a direct link makes the grantor's participant a source too", async () => {
    const t = await shared();
    expect(t.subB.sources()).toEqual(['S2']);
    t.linkDirect();
    await t.flush();
    expect(t.subB.sources().sort()).toEqual(['S1#a', 'S2']);
  });

  it('tabs of one server do not subscribe to each other', async () => {
    const t = await shared();
    const lbZ = t.link('S1', 'S1#z');
    const az = t.link('S1#a', 'S1#z');
    const z = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S1#z' },
      transports: [lbZ.b, az.b],
    });
    t.s1.addTransport(lbZ.a);
    t.a.addTransport(az.a);
    placed<Doc>(z, 'doc', { parent });
    await t.flush();
    const s = await z.subscribe(sub('doc'));
    await t.flush();
    expect(s.sources()).toEqual(['S1']);
  });
});

describe('link state', () => {
  it('the server stops relaying lossy traffic a tab gets directly', async () => {
    const t = await shared();
    // Without a direct link, A's previews reach B through S2.
    t.aDocs.set('d1', 'x', 1, { channel: 'preview' });
    await t.flush();
    expect(arrived(t.atB, 'S2', 'S1#a', 'preview')).toBe(1);
    expect(t.bDocs.get('d1')?.x).toBe(1);

    t.linkDirect();
    await t.flush();
    t.atB.length = 0;
    t.aDocs.set('d1', 'x', 2, { channel: 'preview' });
    await t.flush();
    expect(arrived(t.atB, 'S2', 'S1#a', 'preview')).toBe(0); // not relayed
    expect(arrived(t.atB, 'S1#a', 'S1#a', 'preview')).toBe(1); // first-hand
    expect(t.bDocs.get('d1')?.x).toBe(2);
  });

  it('reliable traffic still flows through the servers', async () => {
    const t = await shared();
    t.linkDirect();
    await t.flush();
    t.atB.length = 0;
    expect((await t.aDocs.set('d1', 'x', 5).ack).status).toBe('acked');
    await t.flush();
    expect(arrived(t.atB, 'S2', 'S1#a')).toBe(1);
    expect(t.bDocs.get('d1')?.x).toBe(5);
  });

  it('relaying resumes when the direct link drops', async () => {
    const t = await shared();
    t.linkDirect();
    await t.flush();
    t.direct().disconnect();
    await t.flush();
    t.atB.length = 0;
    t.aDocs.set('d1', 'x', 9, { channel: 'preview' });
    await t.flush();
    expect(arrived(t.atB, 'S2', 'S1#a', 'preview')).toBe(1);
    expect(t.bDocs.get('d1')?.x).toBe(9);
  });

  it("a message to a mailbox of the other end takes the direct link when there is one", async () => {
    const t = await shared();
    // (B isn't linked to S1, whose word on A's key it would need.)
    t.b.grants.grant({
      ...grant('S1#a', 'cmd', { create: true }, 'S2#b'),
      key: t.a.keys.public,
    });
    const got: string[] = [];
    t.b.mailboxes.create('cmd', { id: 'box' }).subscribe((m) => void got.push(m.id));
    const box = t.a.mailboxes.open('cmd', 'box', { home: 'S2#b' });
    const ways = () =>
      t.atB.filter(({ msg }) => msg.t === 'mail').map(({ from }) => from);
    const relayed = box.send({ id: 'one' }).ack;
    await t.flush();
    expect(await relayed).toEqual({ status: 'acked' });
    expect(ways()).toEqual(['S2']);
    t.linkDirect();
    await t.flush();
    t.atB.length = 0;
    void box.send({ id: 'two' });
    await t.flush();
    expect(ways()).toEqual(['S1#a']);
    expect(got).toEqual(['one', 'two']);
  });
});

describe('direct links and grants', () => {
  it('a tab does not relay what it receives to its own direct subscribers', async () => {
    const t = await shared();
    t.linkDirect();
    await t.flush();
    t.atB.length = 0;
    t.s1Docs.set('d1', 'x', 1, { channel: 'preview' });
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(1);
    expect(arrived(t.atB, 'S1#a', 'S1')).toBe(0); // A forwards nothing
    expect(t.bDocs.get('d1')?.x).toBe(1); // B got it through S2
  });

  it('a peer whose server granted us nothing cannot write into our replica', async () => {
    const t = await shared();
    const lb = t.link('S3#c', 'S2#b');
    t.b.addTransport(lb.b);
    const forged: OpEnvelope = {
      t: 'op',
      rtype: 'doc',
      op: 'patch',
      id: 'd1',
      path: 'x',
      data: 666,
      origin: 'S3#c',
      ch: 'preview',
      v: { t: Date.now(), c: 0, n: 'S3#c' },
    };
    lb.a.start({
      peerConnected: (_id, link) => link.send(forged),
      peerDisconnected: () => {},
      message: () => {},
      directory: {
        self: 'S3#c',
        wanted: () => [],
        onWanted: () => () => {},
        signal: () => {},
        onSignal: () => () => {},
      },
    });
    await t.flush();
    expect(t.bDocs.get('d1')?.x).toBe(0);
  });

  it('a direct subscriber is served under the grants its server delegated, and loses them with the grant', async () => {
    const t = await shared();
    t.linkDirect();
    await t.flush();
    t.atB.length = 0;
    t.aDocs.set('d1', 'x', 4, { channel: 'preview' });
    await t.flush();
    expect(arrived(t.atB, 'S1#a', 'S1#a', 'preview')).toBe(1);

    t.s1.grants.revoke(t.s2Grant); // S1 no longer shares with S2
    await t.flush();
    t.atB.length = 0;
    t.aDocs.set('d1', 'x', 7, { channel: 'preview' });
    await t.flush();
    expect(arrived(t.atB, 'S1#a', 'S1#a')).toBe(0);
    expect(arrived(t.atB, 'S2', 'S1#a')).toBe(0);
    // No grant covers it here any more: B forgets its copy.
    expect(t.bDocs.get('d1')).toBeUndefined();
  });
});

describe('subscriptions survive reconnects', () => {
  it('are renewed when the link returns, and catch up on what was missed', async () => {
    const lb = createLoopbackPair('S', 'S#t');
    const s = createMeshPeer({ models: MODELS, identity: { peerId: 'S' }, transports: [lb.a] });
    const t = createMeshPeer({
      models: MODELS,
      identity: { peerId: 'S#t' },
      transports: [lb.b],
    });
    const sd = placed<Doc>(s, 'doc', { parent: homeParent('S') });
    s.grants.grant(grant('S', 'doc', RUCD, 'S'));
    const td = placed<Doc>(t, 'doc', { parent: homeParent('S') });
    sd.create({ id: 'd1', x: 1 });
    await t.subscribe(sub('doc'));
    expect(td.get('d1')?.x).toBe(1);
    // Nothing in flight when the link drops (the loopback would deliver it
    // over the new link, before the version messages).
    await lb.flush();

    lb.disconnect();
    sd.set('d1', 'x', 2); // missed while offline
    lb.connect();
    await lb.flush();
    await lb.flush();
    expect(td.get('d1')?.x).toBe(2); // snapshot of the renewed subscription

    sd.set('d1', 'x', 3); // and live again
    await lb.flush();
    expect(td.get('d1')?.x).toBe(3);
  });
});

/** A bare peer `self` linked to `target` (id `targetId`): it speaks the
 *  version message, then sends only what the test hands it. */
function rawPeer(
  t: ReturnType<typeof square>,
  self: string,
  target: ReturnType<typeof createMeshPeer>,
  targetId: string
): (m: MeshMessage) => void {
  const lb = t.link(self, targetId);
  const raw = rawSigner(MODELS);
  target.addTransport(lb.b);
  let send: (m: MeshMessage) => void = () => {};
  lb.a.start({
    peerConnected: (_id, link) => {
      link.send(raw.version);
      send = (m) => link.send(raw.signed(m));
    },
    peerDisconnected: () => {},
    message: () => {},
    directory: {
      self,
      wanted: () => [],
      onWanted: () => () => {},
      signal: () => {},
      onSignal: () => () => {},
    },
  });
  return (m) => send(m);
}

let q = 0;
/** A preview patch of d1.x as written by `origin`. */
const patchX = (origin: string, x: number): OpEnvelope => ({
  t: 'op',
  rtype: 'doc',
  op: 'layer',
  id: 'd1',
  data: [{ path: 'x', value: x }],
  origin,
  ch: 'preview',
  v: { t: Date.now(), c: ++q, n: origin },
});

describe('delegation chains', () => {
  it("a server keeps a 'via:' grant for its tabs under each grant it holds", async () => {
    const t = await shared();
    const via = t.s2.grants.list().find((g) => g.id.startsWith('via:'));
    expect(via).toMatchObject({
      id: `via:S1:${t.s2Grant}`,
      issuer: 'S2',
      grantee: 'S2',
      root: home('S1'),
      types: ['doc'],
      narrows: t.s2Grant,
    });
    // Through it, a tab of S2 writing directly to S1's tab is accepted.
    const send = rawPeer(t, 'S2#x', t.a, 'S1#a');
    await t.flush();
    send(patchX('S2#x', 21));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(21);
  });

  it("(a) a narrower grant for one tab holds at the other server's tab", async () => {
    const t = await shared();
    const narrow = (grantee: string, rights: Rights) =>
      t.s2.grants.grant({
        grantee,
        root: home('S1'),
        types: ['doc'],
        rights,
        narrows: t.s2Grant,
      });
    narrow('S2#x', { read: true });
    narrow('S2#y', RUCD);
    await t.flush();
    // The app narrows S1's grant itself: the mesh keeps no via: grant then.
    expect(t.s2.grants.list().some((g) => g.id.startsWith('via:'))).toBe(false);
    const fromX = rawPeer(t, 'S2#x', t.a, 'S1#a');
    const fromY = rawPeer(t, 'S2#y', t.a, 'S1#a');
    await t.flush();
    fromX(patchX('S2#x', 11));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0); // read only: refused
    fromY(patchX('S2#y', 12));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(12);
  });

  it('(b) a chain grant broader than the grant it names is ignored', async () => {
    const t = await shared();
    t.s2.grants.grant({
      grantee: 'S2#x',
      root: home('S1'),
      types: ['doc', 'other'],
      rights: RUCD,
      narrows: t.s2Grant,
    });
    await t.flush();
    const fromX = rawPeer(t, 'S2#x', t.a, 'S1#a');
    await t.flush();
    fromX(patchX('S2#x', 13));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0);
  });

  it("(c) revoking the grant to a server ends its via: grant and its tabs' access", async () => {
    const t = await shared();
    const fromX = rawPeer(t, 'S2#x', t.a, 'S1#a');
    await t.flush();
    t.s1.grants.revoke(t.s2Grant);
    await t.flush();
    expect(t.s2.grants.list().some((g) => g.id.startsWith('via:'))).toBe(false);
    fromX(patchX('S2#x', 14));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0);
  });

  it('(d) a chain grant does not make its issuer a source or a write grantor', async () => {
    const t = await shared();
    // S1 holds S2's via: grant (read and write on S1's docs) as a chain grant.
    const s = t.s1.subscribe(sub('doc'));
    await t.flush();
    expect(t.s1.status().subscriptions[0]?.sources).toEqual([]);
    expect(t.s1['core'].homes.deciderFor(t.s1Docs, 'd1')).toBe('self');
    expect((await t.s1Docs.set('d1', 'x', 2).ack).status).toBe('acked');
    void s;
  });

  /** S1 also grants S3, which links to S1 as a bare peer that delivers the
   *  chain grants it is handed. */
  async function withS3() {
    const t = await shared();
    const s3Grant = t.s1.grants.grant(grant('S3', 'doc'));
    const s3 = rawPeer(t, 'S3', t.s1, 'S1');
    await t.flush();
    const deliverChain = (over: Record<string, unknown>) =>
      s3({
        t: 'grants',
        grants: [
          {
            id: 'n3',
            issuer: 'S3',
            grantee: 'S3',
            root: home('S1'),
            types: ['doc'],
            rights: RUCD,
            narrows: s3Grant,
            kind: 'chain',
            ...over,
          },
        ],
      } as MeshMessage);
    const fromZ = rawPeer(t, 'S3#z', t.a, 'S1#a');
    await t.flush();
    return { ...t, s3Grant, deliverChain, fromZ };
  }

  it('(b2) a chain grant naming a grant its issuer was never given is ignored', async () => {
    const t = await withS3();
    t.deliverChain({ narrows: 'unknown' });
    await t.flush();
    t.fromZ(patchX('S3#z', 16));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0);
  });

  it("(f) a grant to a server reaches its tab only through that server's chain", async () => {
    const t = await withS3();
    // S3 delivered no chain: its tab is refused, though S2's chain is held.
    t.fromZ(patchX('S3#z', 17));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0);
    t.deliverChain({});
    await t.flush();
    t.fromZ(patchX('S3#z', 18));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(18);
  });

  it('(e) a chain grant to a participant of another server is ignored (no re-sharing)', async () => {
    const t = await withS3();
    // S1 granted S3 too, so S3#z has a base grant; a chain grant for it
    // issued by S2 (not its server) does not count, whoever delivers it.
    t.s2.grants.grant({
      grantee: 'S3#z',
      root: home('S1'),
      types: ['doc'],
      rights: RUCD,
      narrows: t.s2Grant,
    });
    t.deliverChain({ issuer: 'S2', grantee: 'S3#z' });
    await t.flush();
    t.fromZ(patchX('S3#z', 15));
    await t.flush();
    expect(t.aDocs.get('d1')?.x).toBe(0);
  });
});
