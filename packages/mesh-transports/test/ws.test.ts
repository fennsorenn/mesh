/**
 * End-to-end over real sockets: a backend mesh peer (with a fake-DB tap; it
 * decides the nodes, which hang off its home) serving a browser-tab peer
 * through WsServerTransport ↔ WsBackendTransport.
 */
import { createServer, type Server } from 'http';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  blobSource,
  createMeshPeer,
  field,
  model,
  type Collection,
  type MeshPeer,
} from '@fennsorenn/mesh';
import { makeClientParticipantId } from '@fennsorenn/mesh';
import { WsServerTransport } from '../src/wsServer.js';
import { WsBackendTransport } from '../src/wsClient.js';

@model('node')
class Node {
  @field('string') id!: string;
  @field('string') name!: string;
  /** A blob each. */
  @field('json') audio?: unknown;
  @field('json') thumb?: unknown;
  @field('json') pack?: unknown;
}

const SERVER_ID = 'srv-1';
/** Every node hangs off the server's home; the server's grant covers it. */
const HOME = { rtype: 'home', id: SERVER_ID };
const under = { parent: HOME };
const GOOD_TOKEN = 'enrolled-token';
const authenticate = ({ token }: { token: string }) => token === GOOD_TOKEN;

async function waitFor(cond: () => boolean, ms = 3000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > ms) throw new Error('waitFor timed out');
    await new Promise((r) => setTimeout(r, 10));
  }
}

let http: Server;
let port = 0;
let backend: MeshPeer;
let tab: MeshPeer;
let serverNodes: Collection<Node>;
let tabNodes: Collection<Node>;
const db = new Map<string, Node>();
let transport: WsServerTransport;
/** Transport info the tab was handed (welcome extras, then pushes). */
const infos: Record<string, unknown>[] = [];
const STUN = [{ urls: 'stun:stun.example:3478' }];

beforeAll(async () => {
  transport = new WsServerTransport(SERVER_ID, {
    authenticate,
    welcome: () => ({ iceServers: STUN }),
  });
  http = createServer();
  http.on('upgrade', (req, socket, head) => {
    if (req.url?.startsWith('/mesh')) transport.upgrade(req, socket, head);
    else socket.destroy();
  });
  await new Promise<void>((r) => http.listen(0, '127.0.0.1', r));
  port = (http.address() as { port: number }).port;

  backend = createMeshPeer({
    identity: { peerId: SERVER_ID },
    models: [Node],
    transports: [transport],
  });
  serverNodes = backend.collection(Node);
  serverNodes.onCommitted((c) => {
    if (c.op === 'remove') db.delete(c.id);
    else db.set(c.id, c.doc as Node);
  });
  // One grant covers every tab of this server (grantee = the server peer id).
  backend.grants.grant({
    grantee: SERVER_ID,
    root: HOME,
    types: ['node'],
    rights: { read: true, update: true, create: true, delete: true },
  });

  const participantId = makeClientParticipantId(SERVER_ID, 'tab-1');
  tab = createMeshPeer({
    identity: { peerId: participantId },
    models: [Node],
    transports: [
      new WsBackendTransport({
        url: `ws://127.0.0.1:${port}/mesh`,
        participantId,
        serverPeerId: SERVER_ID,
        token: () => GOOD_TOKEN,
        onInfo: (i) => infos.push(i),
      }),
    ],
  });
  tabNodes = tab.collection(Node);
  await waitFor(() => tab.status().peers.some((p) => p.id === SERVER_ID));
});

afterAll(async () => {
  tab.close();
  backend.close();
  await new Promise((r) => http.close(r));
});

describe('ws transport pair', () => {
  it('handshakes, snapshots, and streams live ops to the tab', async () => {
    serverNodes.create({ id: 'n1', name: 'first' });
    await tab.subscribe({ types: ['node'] });
    expect(tabNodes.get('n1')?.name).toBe('first');

    serverNodes.set('n1', 'name', 'renamed');
    await waitFor(() => tabNodes.get('n1')?.name === 'renamed');
  });

  it('tab writes ack and persist on the backend', async () => {
    const outcome = await tabNodes.update('n1', { name: 'from-tab' }).ack;
    expect(outcome.status).toBe('acked');
    expect(serverNodes.get('n1')?.name).toBe('from-tab');
    expect(db.get('n1')?.name).toBe('from-tab');
  });

  it('tab creates flow home and removes propagate back', async () => {
    expect(
      (await tabNodes.create({ id: 'n2', name: 'tab-made' }, under).ack).status
    ).toBe('acked');
    expect(db.get('n2')?.name).toBe('tab-made');

    serverNodes.remove('n2');
    await waitFor(() => tabNodes.get('n2') === undefined);
    expect(db.has('n2')).toBe(false);
  });
});

describe('ws transport blobs', () => {
  it('a tab fetches blob bytes in binary frames, both ways', async () => {
    // 100 KB: several chunks.
    const bytes = new Uint8Array(100_000).map((_, i) => (i * 7) & 0xff);
    const ref = await backend.blobs.put(bytes, 'audio/wav');
    serverNodes.set('n1', 'audio', ref);
    await waitFor(() => tabNodes.get('n1')?.audio !== undefined);
    const got = await tab.blobs.fetch(ref);
    expect(got.mime).toBe('audio/wav');
    expect(got.bytes).toEqual(bytes);

    // And a tab's blob, referenced by its write, reaches the server.
    const up = new Uint8Array(40_000).map((_, i) => (i * 3) & 0xff);
    const upRef = await tab.blobs.put(up, 'image/png');
    await tabNodes.update('n1', { thumb: upRef }).ack;
    const back = await backend.blobs.fetch(upRef);
    expect(back.bytes).toEqual(up);
  });

  it('values that keep their keys go as binary frames, both ways', async () => {
    serverNodes.set('n1', 'x', 1);
    await waitFor(() => tabNodes.get('n1') !== undefined);
    for (const [from, to, name] of [
      [tabNodes, backend, 'pose'],
      [serverNodes, tab, 'pose2'],
    ] as const) {
      const frames = vi.spyOn((to as any).core.linking, 'onFrame');
      for (let i = 0; i < 6; i++)
        from.set('n1', name, { a: i, b: i / 3, c: [i, 'x'] }, { channel: 'preview' });
      const at = to === tab ? tabNodes : serverNodes;
      await waitFor(() => (at.get('n1') as any)?.[name]?.a === 5);
      expect((at.get('n1') as any)[name]).toEqual({ a: 5, b: 5 / 3, c: [5, 'x'] });
      expect(frames).toHaveBeenCalledTimes(4);
    }
  });

  it('streams a blob past the old 64 MB cap from a tab to the server', async () => {
    const size = 64 * 1024 * 1024 + 12345;
    const bytes = new Uint8Array(size);
    for (let i = 0; i < size; i += 4096) bytes[i] = (i / 4096) & 0xff;
    const upRef = await tab.blobs.putStream(
      blobSource(new Blob([bytes])),
      'application/zip'
    );
    await tabNodes.update('n1', { pack: upRef }).ack;
    const t0 = performance.now();
    const st = await backend.blobs.ensure(upRef);
    const ms = performance.now() - t0;
    console.log(
      `ws blob ${(size / 1e6).toFixed(0)} MB in ${ms.toFixed(0)} ms = ${(size / 1e3 / ms).toFixed(0)} MB/s`
    );
    expect(st.size).toBe(size);
    const tail = await backend.blobs.read(upRef.$blob, size - 5000, 5000);
    expect(tail).toEqual(bytes.subarray(size - 5000));
  }, 60_000);
});

describe('ws transport authentication', () => {
  it('refuses a hello without a valid token, before any mesh message', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/mesh`);
    const closed = new Promise<number>((resolve) => {
      ws.onclose = (e) => resolve(e.code);
    });
    ws.onopen = () => {
      ws.send(
        JSON.stringify({
          t: 'hello',
          participantId: makeClientParticipantId(SERVER_ID, 'intruder'),
          token: 'guessed',
        })
      );
      // Even if the server read on past the hello, this must never apply.
      ws.send(
        JSON.stringify({
          t: 'op',
          rtype: 'node',
          op: 'upsert',
          id: 'forged',
          data: { id: 'forged', name: 'x' },
          v: { t: Date.now(), c: 0, n: 'intruder' },
          origin: makeClientParticipantId(SERVER_ID, 'intruder'),
          ch: 'committed',
        })
      );
    };
    expect(await closed).toBe(4401);
    expect(serverNodes.get('forged')).toBeUndefined();
  });

  it('a refused tab is told, re-enrolls, and then connects', async () => {
    let token = 'stale';
    let refusals = 0;
    const participantId = makeClientParticipantId(SERVER_ID, 'tab-2');
    const second = createMeshPeer({
      identity: { peerId: participantId },
      models: [Node],
      transports: [
        new WsBackendTransport({
          url: `ws://127.0.0.1:${port}/mesh`,
          participantId,
          serverPeerId: SERVER_ID,
          token: () => token,
          onUnauthorized: () => {
            refusals++;
            token = GOOD_TOKEN; // what enrolling again would hand back
          },
          reconnectDelayMs: 10,
        }),
      ],
    });
    // Never announced while refused.
    expect(second.status().peers).toHaveLength(0);
    await waitFor(() => second.status().peers.some((p) => p.id === SERVER_ID));
    expect(refusals).toBe(1);
    second.close();
  });
});

describe('ws transport info', () => {
  it('hands the tab the welcome extras, then what the server pushes', async () => {
    expect(infos[0]).toEqual({ iceServers: STUN });
    const fresh = [
      { urls: 'turn:turn.example:3478', username: 'u', credential: 'c' },
    ];
    transport.push({ iceServers: fresh });
    await waitFor(() => infos.length === 2);
    expect(infos[1]).toEqual({ iceServers: fresh });
  });

  it('pushes nothing to a socket that has not authenticated', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/mesh`);
    const got: string[] = [];
    ws.onmessage = (e) => got.push(String(e.data));
    await new Promise<void>((r) => (ws.onopen = () => r()));
    transport.push({ iceServers: [{ urls: 'turn:x', credential: 'secret' }] });
    await new Promise((r) => setTimeout(r, 100));
    expect(got).toEqual([]);
    ws.close();
  });
});

describe('ws transport: one socket per participant', () => {
  it('a newer socket under the same id replaces the older one, which stays away', async () => {
    const participantId = makeClientParticipantId(SERVER_ID, 'twin');
    const sub = { types: ['node'] };
    const open = () => {
      const peer = createMeshPeer({
        identity: { peerId: participantId },
        models: [Node],
        transports: [
          new WsBackendTransport({
            url: `ws://127.0.0.1:${port}/mesh`,
            participantId,
            serverPeerId: SERVER_ID,
            token: () => GOOD_TOKEN,
            reconnectDelayMs: 10,
          }),
        ],
      });
      return { peer, nodes: peer.collection(Node) };
    };
    const older = open();
    await older.peer.subscribe(sub);
    const newer = open();
    await newer.peer.subscribe(sub);

    // The older one is told it was replaced and does not reconnect.
    await waitFor(() => older.peer.status().peers.length === 0);
    await new Promise((r) => setTimeout(r, 100));
    expect(older.peer.status().peers).toHaveLength(0);

    // The newer one keeps its link: its writes are acked.
    serverNodes.create({ id: 'tw', name: 'before' });
    await waitFor(() => newer.nodes.get('tw') !== undefined);
    expect((await newer.nodes.update('tw', { name: 'after' }).ack).status).toBe(
      'acked'
    );
    older.peer.close();
    newer.peer.close();
  });
});
