# mesh

App-agnostic replicated document store: every peer (browser tab or server) holds
an in-memory replica, writes apply locally and fan out over links, convergence is
per-path HLC last-write-wins, access is whitelist grants checked per document at
one egress point, and the home at the root of each document's tree
acks/corrects/rejects committed writes to it. Every other replica is a cache of
its subscriptions. Durability is the app's job: durable peers hydrate with `put`
and persist from `onCommitted`.

| Package | What |
|---|---|
| `@fennsorenn/mesh` | Core: `MeshPeer`, `Collection`, `Replica`, channels, undo/redo, loopback transport. Homes and trees (a built-in `home` document per peer; every document hangs off a home, and the home of its tree decides its writes). The mesh manages the tree (parent, sibling order, moves, subtree removal). Grants as (root, types, rights) with delegation chains. Shares and mounts (a built-in `share` document per offered subtree; caches follow their subscriptions). Version check on every link (`MESH_PROTOCOL` + the app's `modelsVersion`). Content-addressed blobs (`peer.blobs`: streaming, ranged stores, binary frames, windowed flow control). The core sync model (HLC, participants, grant/subscription matchers), `ContainmentIndex` |
| `@fennsorenn/mesh-transports` | `./wsServer` (Node, `ws`), `./wsClient` (browser), `./webrtc` (tab↔tab, doubling redial backoff capped by `maxRedialMs`), `./browser` (`browserTransports`: both for a tab), `./pacing` (`BinaryPacer` for binary frames) |
| `@fennsorenn/mesh-react` | React hooks (`useMeshDoc`, `useMeshField`, …) |
| `@fennsorenn/mesh-svelte` | Svelte 5 rune bindings (`meshDoc(...).current`, `meshField`, …) |

## Quick start

```ts
import { createLoopbackPair, createMeshPeer, type ModelDecl } from '@fennsorenn/mesh';

// A type lists what it may sit under (default: only a home).
const models: Record<string, ModelDecl<any>> = {
  note: { parents: ['home', 'note'] },
};
const link = createLoopbackPair('srv', 'srv#tab1'); // ws/webrtc transports in production
const server = createMeshPeer({ identity: { peerId: 'srv' }, models, transports: [link.a] });
const tab = createMeshPeer({ identity: { peerId: 'srv#tab1' }, models, transports: [link.b] });

server.collection('note');
server.grants.grant({
  grantee: 'srv', // a grant to the server covers its participants (srv#…)
  root: { rtype: 'home', id: 'srv' },
  types: ['note'],
  rights: { read: true, update: true, create: true, delete: true },
});

const notes = tab.collection<{ id: string; text: string }>('note');
await tab.subscribe({ types: ['note'] });
// Under the server's home, so the server decides it. With no parent named, a
// document goes under the writing peer's own home: here, the tab's.
const home = { rtype: 'home', id: 'srv' };
const h = notes.create({ id: 'n1', text: 'hello' }, { parent: home });
await h.ack; // { status: 'acked' } once the server applied it
const under = { rtype: 'note', id: 'n1' };
await notes.create({ id: 'n2', text: 'a reply' }, { parent: under }).ack;
tab.tree.children('n1'); // [{ rtype: 'note', id: 'n2' }]
```

### The tree

Where a document sits is not a field of it: the mesh keeps its parent and its
place among its siblings, on every peer, apart from what the app writes.

```ts
notes.create(doc, { parent, before: 'n3' }); // or { after: 'n3' }, { at: 'start' }; default: last
notes.move('n2', { after: 'n5' });           // next to n5, under n5's parent
notes.move('n2', { parent });                // elsewhere, with everything below it
notes.remove('n1');                          // with everything below it

peer.tree.parentOf(id); // also children(id, type?), subtree, ancestors, isDescendant
```

- Ids are unique across all types. A create with an id another type uses is
  refused (`id-in-use`). With an id of its own type it replaces the whole
  document, which stays where it is unless you name a place.
- A document stays in its home's tree; a move to another home's is refused
  (`cross-home`).
- Reordering needs the `update` right, moving to another parent also `create`
  there, removing `delete` on the document alone.
- `remove` takes documents of every type and channel. Undo brings the persisted
  ones back from the home, which keeps removed subtrees in memory
  (`undo.keepRemoved`).
- Undo turns back only the fields (and the place) an action changed, and skips
  the action if one of those was changed since.
- A durable peer stores `change.place` from `onCommitted` and hands it back:
  `put(doc, { v, place })`.

### Class models

The same type, declared as a class. The decorators only describe it; a peer gets
its models as a list. `@field` kinds are storage hints for adapters. Reads are
plain objects typed as the class's fields; `static instances = true` makes them
instances of the class.

```ts
import { field, model, type ModelFields } from '@fennsorenn/mesh';

@model('note', { parents: ['home', 'note'] })
class Note {
  @field('uuid') id!: string;
  @field('string') text!: string;

  static validate(d: ModelFields<Note>) {
    if (!d.text) throw new Error('a note needs text');
    return d;
  }
}

const server = createMeshPeer({ identity: { peerId: 'srv' }, models: [Note], transports: [link.a] });
const notes = tab.collection(Note); // typed from the class
```

See `packages/mesh/test/*.test.ts` for complete, runnable scenarios and
[dev-notes/modules/mesh.md](dev-notes/modules/mesh.md) for the design.

## Development

```sh
pnpm install
pnpm test        # vitest in every package
pnpm typecheck   # tsc --noEmit everywhere
pnpm build       # tsc → packages/*/dist
```

Workspace packages resolve each other's TypeScript sources through the `source`
export condition (tsconfig `customConditions`, vitest `resolve.conditions`), so
tests and typecheck need no build. Consumers without that condition get `dist/`.

## Publishing (npmjs)

Packages publish publicly to npmjs under the `@fennsorenn` organization, so
consumers install them with no registry setup or token. Publishing needs an
npm login with publish rights in that organization.

`pnpm -r publish` runs `build` via `prepublishOnly`.
