/**
 * A space shared one way (plans/mesh-store-surface.md step 2): S1 holds the
 * documents and grants S2 rights on them; S1 — their home — decides every
 * write to them, wherever it was made. S2 and its tab B write through S2,
 * which forwards the write — and carries S1's verdict back. Nothing is
 * configured per peer.
 *
 * The shared document sits in a folder only S1 holds. S1's grant makes S2 a
 * share document for it (share.ts), under which S2 — and B, which reads S2's
 * share documents — place it: its home there is the share's home, S1
 * (`MeshPeer.homeOf`).
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import type { AppliedChange } from '../src/replica.js';
import { SHARE_RTYPE } from '../src/share.js';
import {
  atHome,
  atNode,
  home,
  RUCD,
  placed,
  placedModels,
} from './grantShapes.js';

const MODELS = placedModels({ doc: {} });

interface Doc {
  id: string;
  name?: string;
  [k: string]: unknown;
}

/** A document sits in the document named in `in`, or else off the home of
 *  the server that holds it (`home`). */
const parent = (d: Doc) =>
  d.in ? { rtype: 'doc', id: String(d.in) } : home(String(d.home));
const sub = (rtype: string) => ({ types: [rtype] });

/** S1's rule: names are trimmed, and 'forbidden' is refused. */
const s1Rule = (doc: unknown): Doc => {
  const d = doc as Doc;
  if (d.name === 'forbidden') throw new Error('forbidden name');
  return typeof d.name === 'string' ? { ...d, name: d.name.trim() } : d;
};

async function space() {
  const pairs: LoopbackPair[] = [];
  const link = (x: string, y: string) => {
    const lb = createLoopbackPair(x, y);
    pairs.push(lb);
    return lb;
  };
  const s1s2 = link('S1', 'S2');
  const s2b = link('S2', 'S2#b');
  const s1 = createMeshPeer({
    models: placedModels({ doc: { validate: s1Rule } }),
    identity: { peerId: 'S1' },
    transports: [s1s2.a],
    ackTimeoutMs: 500,
  });
  const s2 = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S2' },
    transports: [s1s2.b, s2b.a],
    ackTimeoutMs: 500,
  });
  const b = createMeshPeer({
    models: MODELS,
    identity: { peerId: 'S2#b' },
    transports: [s2b.b],
    ackTimeoutMs: 500,
  });
  const s1Docs = placed<Doc>(s1, 'doc', { parent });
  const s2Docs = placed<Doc>(s2, 'doc', { parent });
  const bDocs = placed<Doc>(b, 'doc', { parent });
  const s1Saved: string[] = [];
  s1Docs.onCommitted((c: AppliedChange<Doc>) =>
    s1Saved.push(`${c.id}:${c.doc?.name}`)
  );
  s1.grants.grant(atNode('shared', 'S2', ['doc'], RUCD, 'doc'));
  s2.grants.grant(atHome('S2', 'S2', ['doc', SHARE_RTYPE], RUCD)); // S2's tabs
  s1Docs.create({ id: 'folder', home: 'S1', name: 'folder' });
  s1Docs.create({ id: 'shared', in: 'folder', name: 'original' });
  s2Docs.create({ id: 'own', home: 'S2', name: 'mine' });
  const flush = async () => {
    for (let i = 0; i < 6; i++) for (const p of pairs) await p.flush();
  };
  await flush();
  await s2.subscribe(sub('doc'));
  await b.subscribe({ types: ['doc', SHARE_RTYPE] });
  await flush();
  return { s1, s2, b, s1Docs, s2Docs, bDocs, s1Saved, s1s2, flush };
}

describe('a space shared one way', () => {
  it('the home decides a write made by a tab of the other server', async () => {
    const t = await space();
    // A cached subtree: its home is its share's home.
    expect(t.s2['core'].homes.homeOf('doc', 'shared')).toBe('S1');
    expect(t.b['core'].homes.homeOf('doc', 'shared')).toBe('S1');
    expect(t.s2['core'].homes.deciderFor(t.s2Docs, 'shared')).toBe('S1');
    expect(t.b['core'].homes.deciderFor(t.bDocs, 'shared')).toBe('S1');
    expect(t.s1['core'].homes.deciderFor(t.s1Docs, 'shared')).toBe('self');
    expect(t.bDocs.get('shared')?.name).toBe('original');
    const h = t.bDocs.set('shared', 'name', 'renamed');
    await t.flush();
    expect((await h.ack).status).toBe('acked');
    expect(t.s1Docs.get('shared')?.name).toBe('renamed');
    expect(t.s1Saved).toContain('shared:renamed');
  });

  it("the home's refusal reaches the writer and every replica", async () => {
    const t = await space();
    const h = t.bDocs.set('shared', 'name', 'forbidden');
    await t.flush();
    expect((await h.ack).status).toBe('rejected');
    expect(t.bDocs.get('shared')?.name).toBe('original');
    expect(t.s2Docs.get('shared')?.name).toBe('original');
    expect(t.s1Docs.get('shared')?.name).toBe('original');
  });

  it("the home's correction reaches the writer and every replica", async () => {
    const t = await space();
    const h = t.bDocs.set('shared', 'name', '  padded  ');
    await t.flush();
    expect((await h.ack).status).toBe('corrected');
    for (const c of [t.bDocs, t.s2Docs, t.s1Docs])
      expect(c.get('shared')?.name).toBe('padded');
  });

  it("the other server's own writes into the space are decided by its home too", async () => {
    const t = await space();
    const h = t.s2Docs.set('shared', 'name', 'forbidden');
    await t.flush();
    expect((await h.ack).status).toBe('rejected');
    expect(t.s2Docs.get('shared')?.name).toBe('original');
  });

  it('what the other server holds of its own stays its own to decide', async () => {
    const t = await space();
    expect((await t.s2Docs.set('own', 'name', 'forbidden').ack).status).toBe(
      'acked'
    );
    expect(t.s2Docs.get('own')?.name).toBe('forbidden'); // S1's rule isn't S2's
    expect(t.s1Docs.get('own')).toBeUndefined(); // never shared with S1
  });

  it('the shared space is read-only while its home is offline', async () => {
    const t = await space();
    t.s1s2.disconnect();
    await t.flush();
    expect(t.bDocs.canWrite()).toBe(true); // B's own server is there
    expect(t.bDocs.canWrite('shared')).toBe(true); // the next hop is up
    expect(t.s2Docs.canWrite('shared')).toBe(false);
    const fromS2 = await t.s2Docs.set('shared', 'name', 'offline edit').ack;
    expect(fromS2).toMatchObject({
      status: 'rejected',
      reason: 'authority-offline',
    });
    expect(t.s2Docs.get('shared')?.name).toBe('original');
  });
});
