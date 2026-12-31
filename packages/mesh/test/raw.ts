/** A bare link end in a test: it writes messages by hand, and signs them. */
import { MESH_PROTOCOL, type MeshMessage, type OpEnvelope } from '../src/wire.js';
import type { ModelClass } from '../src/model.js';
import { Signer } from '../src/signing.js';
import { hashOf } from './declare.js';

export function rawSigner(models: readonly ModelClass[]) {
  const signer = new Signer();
  return {
    signer,
    version: {
      t: 'version',
      protocol: MESH_PROTOCOL,
      models: hashOf(models),
      key: signer.keys.public,
    } satisfies MeshMessage,
    /** `m` with its writes signed, as a peer sends it. */
    signed<M extends object>(m: M): M {
      const { t, ops } = m as { t?: string; ops?: OpEnvelope[] };
      const copy = (t === 'tx' && Array.isArray(ops)
        ? { ...m, ops: ops.map((o) => ({ ...o })) }
        : { ...m }) as M & { ops?: OpEnvelope[] };
      const all = t === 'tx' ? (copy.ops ?? []) : t === 'op' ? [copy as never] : [];
      signer.signWrites((all as OpEnvelope[]).filter((o) => o?.ack));
      return copy;
    },
  };
}
