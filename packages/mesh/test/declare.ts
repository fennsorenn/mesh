/**
 * Test helpers: document types written as plain records, turned into the model
 * classes a peer takes, and collections typed at the call site.
 */
import { ChannelRegistry } from '../src/channels.js';
import type { Collection, ModelDecl } from '../src/collection.js';
import { HOME_MODEL } from '../src/home.js';
import {
  clockField,
  compileModels,
  declarationHash,
  model,
  type ModelClass,
  type ModelOptions,
} from '../src/model.js';
import type { MeshPeer } from '../src/peer.js';
import type { MeshTransport } from '../src/transport.js';
import type { MeshMessage } from '../src/wire.js';

export type Decls = Record<string, ModelDecl<any>>;

/** A model class per entry of `types`. */
export function declare(types: Decls): ModelClass[] {
  return Object.entries(types).map(([rtype, decl]) => {
    const { clockFields, validate, mountOf, reads, load, ...options } = decl;
    const cls = class {};
    const metadata = {};
    for (const name of clockFields ?? [])
      clockField()(undefined, { name, metadata } as never);
    model(rtype, options as ModelOptions)(cls, {
      name: rtype,
      metadata,
    } as never);
    return Object.assign(cls, {
      [(Symbol as unknown as { metadata: symbol }).metadata]: metadata,
      validate,
      mountOf,
      reads,
      load,
    }) as ModelClass;
  });
}

/** Collection `rtype` of `peer`, typed by the caller. */
export const colOf = <T extends object = Record<string, unknown>>(
  peer: MeshPeer,
  rtype: string
): Collection<T> => peer.collection(rtype) as unknown as Collection<T>;

/** What a peer with these declarations says of them in its version message. */
export const hashOf = (
  models: readonly ModelClass[] = [],
  version = ''
): string => {
  const all = compileModels(models);
  const reg = new ChannelRegistry(
    [HOME_MODEL, ...all.values()].flatMap((m) => m.channels ?? [])
  );
  return declarationHash(all, reg.all(), version);
};

/** `t` between two ends that declare different things (`mine`: what the
 *  wrapped side has, `theirs`: the other) and yet take each other for the
 *  same: peers that break the rule. */
export const pretending = (
  t: MeshTransport,
  mine: readonly ModelClass[],
  theirs: readonly ModelClass[]
): MeshTransport => {
  const as = (m: MeshMessage, models: readonly ModelClass[]): MeshMessage =>
    m.t === 'version' ? { ...m, models: hashOf(models) } : m;
  /** What it is granted, on the types only it knows too. */
  const names = (l: readonly ModelClass[]) => [...compileModels(l).keys()];
  const extra = names(mine).filter((t) => !names(theirs).includes(t));
  const widened = (m: MeshMessage): MeshMessage =>
    m.t === 'grants'
      ? {
          ...m,
          grants: m.grants.map((g) => ({ ...g, types: [...g.types, ...extra] })),
        }
      : m;
  return {
    start: (h) =>
      t.start({
        ...h,
        peerConnected: (peer, link) =>
          h.peerConnected(peer, {
            ...link,
            send: (m) => link.send(as(m, theirs)),
          }),
        message: (peer, m) => h.message(peer, widened(as(m, mine))),
      }),
    stop: () => t.stop(),
  };
};
