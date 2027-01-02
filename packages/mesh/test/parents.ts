/** For the random tests: the parent on the documents (parentSlot.ts). */
import { parentOf } from '../src/parentSlot.js';
import type { MeshPeer } from '../src/peer.js';
import { colOf } from './declare.js';

const KEY = Symbol.for('mesh.parent');
const inside = (x: unknown): boolean =>
  typeof x === 'object' &&
  x !== null &&
  (Object.hasOwn(x, KEY) || Object.values(x).some(inside));

/** Watch what `peer` hands out from now on. The result says what is wrong:
 *  a document whose parent isn't the tree's, an observer (a hook, say) that
 *  was last told of another one, or one the replica keeps. */
export function watchParents(
  peer: MeshPeer,
  types: readonly string[]
): () => string[] {
  const told = new Map<string, string | undefined>();
  const name = (d: object | undefined) => parentOf(d)?.id;
  for (const t of types) {
    for (const d of colOf<{ id: string }>(peer, t).all()) told.set(d.id, name(d));
    colOf(peer, t).observe('**', (c) => told.set(c.id, name(c.doc)));
  }
  return () =>
    types.flatMap((t) => {
      const col = colOf<{ id: string }>(peer, t);
      return col.all().flatMap((d) => {
        const at = peer.tree.parentOf(d.id)?.id;
        const say = (what: string) => `${peer.id} ${t} ${d.id}: ${what}`;
        return [
          ...(name(d) === at ? [] : [say(`on it ${name(d)}, in the tree ${at}`)]),
          ...(told.get(d.id) === at
            ? []
            : [say(`observers know ${told.get(d.id)}, the tree ${at}`)]),
          ...(inside(col.replica.raw(d.id)) ? [say('kept')] : []),
        ];
      });
    });
}
