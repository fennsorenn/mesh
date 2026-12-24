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
| `@fennsorenn/mesh` | Core: `MeshPeer`, `Collection`, `Replica`, channels, undo/redo, loopback transport. Homes and trees (a built-in `home` document per peer; every document hangs off a home, and the home of its tree decides its writes). Grants as (root, types, rights) with delegation chains. Shares and mounts (a built-in `share` document per offered subtree; caches follow their subscriptions). Version check on every link (`MESH_PROTOCOL` + the app's `modelsVersion`). Content-addressed blobs (`peer.blobs`: streaming, ranged stores, binary frames, windowed flow control). The core sync model (HLC, participants, grant/subscription matchers), `ContainmentIndex`, fractional order keys |
| `@fennsorenn/mesh-transports` | `./wsServer` (Node, `ws`), `./wsClient` (browser), `./webrtc` (tab↔tab, doubling redial backoff capped by `maxRedialMs`), `./browser` (`browserTransports`: both for a tab), `./pacing` (`BinaryPacer` for binary frames) |
| `@fennsorenn/mesh-react` | React hooks (`useMeshDoc`, `useMeshField`, …) |
| `@fennsorenn/mesh-svelte` | Svelte 5 rune bindings (`meshDoc(...).current`, `meshField`, …) |

## Quick start

```ts
import { createLoopbackPair, createMeshPeer, type ModelDecl } from '@fennsorenn/mesh';

// Every type declares a parent. Top-level notes hang off the server's home
// document ({ rtype: 'home', id: <peerId> }), so the server decides them.
const models: Record<string, ModelDecl<any>> = {
  note: {
    parent: (d: { parentId?: string }) =>
      d.parentId ? { rtype: 'note', id: d.parentId } : { rtype: 'home', id: 'srv' },
  },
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

const notes = tab.collection<{ id: string; text: string; parentId?: string }>('note');
await tab.subscribe({ types: ['note'] });
const h = notes.create({ id: 'n1', text: 'hello' });
await h.ack; // { status: 'acked' } once the server applied it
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

## Publishing (GitHub Packages)

Packages publish to `https://npm.pkg.github.com` under the `@fennsorenn` scope.
A consumer needs an `.npmrc` with:

```
@fennsorenn:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
```

`pnpm -r publish` runs `build` via `prepublishOnly`.
