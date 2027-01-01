/**
 * Random runs of a mailbox: links come and go with messages on them, callbacks
 * finish when they like, subscribers and the mailbox's home restart. In the end
 * every subscriber has every message that was taken, each one once and in the
 * order of the queue, and the queue is empty.
 *
 * H has the mailbox (kept until all have it); S beside it, with the tabs S#a and
 * S#b; S#a is linked to H directly too, at times.
 *
 * MAIL_FUZZ_FROM / _SEEDS / _STEPS: other runs than the default ones.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createLoopbackPair, type LoopbackPair } from '../src/loopback.js';
import { createMeshPeer, type MeshPeer } from '../src/peer.js';
import { Signer } from '../src/signing.js';
import { declare } from './declare.js';
import { home } from './grantShapes.js';
import { MemoryMailStore } from './mailStore.js';

const FROM = Number(process.env.MAIL_FUZZ_FROM ?? 1);
const SEEDS = Number(process.env.MAIL_FUZZ_SEEDS ?? 60);
const STEPS = Number(process.env.MAIL_FUZZ_STEPS ?? 60);
const MODELS = declare({ cmd: { message: true, channels: ['runtime', 'committed'] } });
const SUBSCRIBERS = ['H', 'S', 'S#a', 'S#b'];
const LINKS = [
  ['H', 'S'],
  ['S', 'S#a'],
  ['S', 'S#b'],
  ['H', 'S#a'],
] as const;

function random(seed: number) {
  let s = seed >>> 0;
  return (n: number): number => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

const open = new Set<MeshPeer>();
afterEach(() => {
  for (const p of open) p.close();
  open.clear();
  vi.restoreAllMocks();
});

async function run(seed: number): Promise<void> {
  const rnd = random(seed);
  const persisted = rnd(2) === 1;
  const store = new MemoryMailStore();
  const keys = new Map(SUBSCRIBERS.map((id) => [id, new Signer().keys]));
  const peers = new Map<string, MeshPeer>();
  const links = new Map<string, LoopbackPair>();
  /** What each instance of a subscriber got, and what it hasn't finished. */
  const got = new Map<string, string[][]>(SUBSCRIBERS.map((id) => [id, []]));
  const busy = new Map<string, (() => void)[]>();
  const sent: { id: string; taken: Promise<boolean> }[] = [];

  const start = (id: string): void => {
    const p = createMeshPeer({
      models: MODELS,
      identity: { peerId: id, keys: keys.get(id)! },
      transports: [],
      mailStore: store,
      ackTimeoutMs: 60_000,
    });
    open.add(p);
    peers.set(id, p);
    if (id === 'H') {
      for (const grantee of ['S', 'S#a'])
        p.grants.grant({
          id: `to ${grantee}`,
          grantee,
          root: home('H'),
          types: ['cmd'],
          rights: { read: true, create: true },
        });
      p.mailboxes.create('cmd', {
        id: 'box',
        channel: persisted ? 'committed' : 'runtime',
        timeoutMs: Infinity,
      });
    }
    const mine: string[] = [];
    const todo: (() => void)[] = [];
    got.get(id)!.push(mine);
    busy.set(id, todo);
    p.mailboxes.open('cmd', 'box', { home: 'H' }).subscribe(
      (m) => {
        mine.push(m.id);
        if (rnd(3)) return;
        return new Promise<void>((r) => todo.push(r));
      },
      { name: 'main', keepMs: Infinity }
    );
  };
  const key = (a: string, b: string) => `${a} ${b}`;
  const toggle = (a: string, b: string, up?: boolean): void => {
    const k = key(a, b);
    const had = links.get(k);
    if (up === !!had) return;
    if (had) {
      links.delete(k);
      had.disconnect();
      return;
    }
    const pair = createLoopbackPair(a, b, { delayMs: rnd(3) });
    links.set(k, pair);
    peers.get(a)!.addTransport(pair.a);
    peers.get(b)!.addTransport(pair.b);
  };
  const settle = async (): Promise<void> => {
    for (let i = 0; i < 10; i++) {
      for (const l of links.values()) await l.flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  const restart = (id: string): void => {
    for (const [a, b] of LINKS) if (a === id || b === id) toggle(a, b, false);
    peers.get(id)!.close();
    open.delete(peers.get(id)!);
    start(id);
  };

  for (const id of SUBSCRIBERS) start(id);
  for (const [a, b] of LINKS) toggle(a, b, true);
  await settle();
  for (let i = 0; i < STEPS; i++) {
    const n = rnd(20);
    const who = SUBSCRIBERS[rnd(SUBSCRIBERS.length)];
    if (n < 9) {
      const id = `m${sent.length}`;
      const { ack } = peers.get(who)!.mailboxes.open('cmd', 'box', { home: 'H' }).send({ id });
      sent.push({ id, taken: ack.then((o) => o.status === 'acked') });
    } else if (n < 13) {
      const [a, b] = LINKS[rnd(LINKS.length)];
      toggle(a, b);
    }
    else if (n < 16) busy.get(who)!.splice(0, 1 + rnd(3)).forEach((f) => f());
    else if (n === 16 && who !== 'H') restart(who);
    // Without a store, its queue would go with it.
    else if (n === 17 && persisted) restart('H');
    else await new Promise((r) => setTimeout(r, rnd(3)));
  }
  for (const [a, b] of LINKS) toggle(a, b, true);
  await settle();
  for (let i = 0; i < 5; i++) {
    for (const l of busy.values()) l.splice(0).forEach((f) => f());
    await settle();
  }

  const pending = Symbol();
  const taken = new Set<string>();
  for (const { id, taken: t } of sent)
    if ((await Promise.race([t, Promise.resolve().then(() => pending)])) === true) taken.add(id);
  const order = new Map<string, number>();
  for (const [who, runs] of got) {
    for (const run of runs) expect(new Set(run).size, `${who}: twice`).toBe(run.length);
    const all = new Set(runs.flat());
    expect([...taken].filter((id) => !all.has(id)), `${who}: missing`).toEqual([]);
  }
  // One order for all: that of a subscriber that never went.
  const [first] = [...got.values()].filter((r) => r.length === 1);
  first?.[0].forEach((id, i) => order.set(id, i));
  if (first)
    for (const [who, runs] of got)
      for (const run of runs) {
        const at = run.map((id) => order.get(id)!);
        expect(at, `${who}: order`).toEqual([...at].sort((x, y) => x - y));
      }
  const left = peers.get('H')!['core'].mail['boxes'].get('box')!;
  expect(left.queue.map((m) => m.id), 'left').toEqual([]);
  if (persisted) expect(store.boxes.get('box')!.messages).toEqual([]);
}

describe('a mailbox, at random', () => {
  it.each(Array.from({ length: SEEDS }, (_, i) => FROM + i))(
    'seed %i',
    async (seed) => {
      await run(seed);
    },
    20_000
  );
});
