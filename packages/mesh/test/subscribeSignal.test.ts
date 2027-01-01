/**
 * Ending a subscription that still waits for its first source
 * (`subscribe(sub, { signal })`). The handle only exists once a source has
 * answered, so without the signal a caller cannot end an interest whose
 * source is offline or has not granted it yet — and the snapshot that comes
 * later is applied after all (a collab scene removed while its author was
 * offline came back when the author connected).
 */
import { describe, expect, it } from 'vitest';
import { createLoopbackPair } from '../src/loopback.js';
import { createMeshPeer } from '../src/peer.js';
import { placed, placedModels } from './grantShapes.js';

const MODELS = placedModels({ doc: {} });

interface Doc {
  id: string;
  p?: string;
  [k: string]: unknown;
}

const parent = (d: Doc) => (d.p ? { rtype: 'doc', id: d.p } : null);
const space = { types: ['doc'], root: { rtype: 'doc', id: 'space' } };

function pair() {
  const lb = createLoopbackPair('A', 'S');
  const a = createMeshPeer({ models: MODELS, identity: { peerId: 'A' }, transports: [lb.a] });
  const s = createMeshPeer({ models: MODELS, identity: { peerId: 'S' }, transports: [lb.b] });
  const aDocs = placed<Doc>(a, 'doc', { parent });
  const sDocs = placed<Doc>(s, 'doc', { parent });
  aDocs.create({ id: 'space' });
  aDocs.create({ id: 'inner', p: 'space' });
  const flush = async () => {
    for (let i = 0; i < 6; i++) {
      await lb.flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  return { a, s, sDocs, flush };
}

describe('subscribe with an abort signal', () => {
  it('aborting while no grant covers it yet: the later grant brings nothing', async () => {
    const { a, s, sDocs, flush } = pair();
    await flush();
    const stop = new AbortController();
    const sub = s.subscribe(space, { signal: stop.signal });
    await flush();
    stop.abort();
    expect(s.status().subscriptions).toEqual([]);
    // The handle comes back, already ended.
    expect((await sub).sources()).toEqual([]);

    a.grants.grant({ grantee: 'S', ...space, rights: { read: true } });
    await flush();
    expect(sDocs.get('space')).toBeUndefined();
    expect(sDocs.get('inner')).toBeUndefined();
  });

  it('without the signal the same interest is served once the grant comes', async () => {
    const { a, s, sDocs, flush } = pair();
    await flush();
    const sub = s.subscribe(space);
    await flush();
    a.grants.grant({ grantee: 'S', ...space, rights: { read: true } });
    await flush();
    expect((await sub).sources()).toEqual(['A']);
    expect(sDocs.get('inner')).toBeTruthy();
  });

  it('an already aborted signal never subscribes', async () => {
    const { a, s, sDocs, flush } = pair();
    a.grants.grant({ grantee: 'S', ...space, rights: { read: true } });
    await flush();
    const stop = new AbortController();
    stop.abort();
    await s.subscribe(space, { signal: stop.signal });
    await flush();
    expect(s.status().subscriptions).toEqual([]);
    expect(sDocs.get('space')).toBeUndefined();
  });

  it('aborting after the snapshot ends it like unsubscribe', async () => {
    const { a, s, flush } = pair();
    a.grants.grant({ grantee: 'S', ...space, rights: { read: true } });
    await flush();
    const stop = new AbortController();
    const sub = s.subscribe(space, { signal: stop.signal });
    await flush();
    expect((await sub).sources()).toEqual(['A']);
    stop.abort();
    expect(s.status().subscriptions).toEqual([]);
    expect((await sub).sources()).toEqual([]);
  });
});
