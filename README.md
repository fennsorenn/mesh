# mesh

App-agnostic replicated document store: every peer (browser tab or server) holds
an in-memory replica, writes apply locally and fan out over links, convergence is
per-path HLC last-write-wins, access is whitelist grants projected at one egress
point, and an authority acks/corrects/rejects committed writes. Durability is the
app's job: durable peers hydrate with `put` and persist from `onCommitted`.

| Package | What |
|---|---|
| `@fennsorenn/mesh` | Core: `MeshPeer`, `Collection`, `Replica`, channels, grants, undo/redo, loopback transport, HLC/grant model, `ContainmentIndex`, fractional order keys, content-addressed blob transfer (`BlobStore`) |
| `@fennsorenn/mesh-transports` | `./wsServer` (Node, `ws`), `./wsClient` (browser), `./webrtc` (tab↔tab), `./browser` (`browserTransports`: both for a tab) |
| `@fennsorenn/mesh-react` | React hooks (`useMeshDoc`, `useMeshField`, …) |
| `@fennsorenn/mesh-svelte` | Svelte 5 rune bindings (`meshDoc(...).current`, `meshField`, …) |

## Quick start

```ts
import { createLoopbackPair, createMeshPeer } from '@fennsorenn/mesh';

const models = { note: {} }; // ModelDecl per rtype: parent, validate, channels, clockFields
const link = createLoopbackPair('srv', 'srv#tab1'); // ws/webrtc transports in production
const server = createMeshPeer({ identity: { peerId: 'srv' }, models, transports: [link.a] });
const tab = createMeshPeer({ identity: { peerId: 'srv#tab1' }, models, transports: [link.b] });

server.collection('note'); // the server decides writes for its own tabs
server.grants.grant({
  grantee: 'srv', // matches the server's own participants (srv#…)
  entityRtype: 'note', entityId: '*', includeDescendants: false, pathPrefix: '',
  rights: { read: true, update: true, create: true, delete: true },
});

const notes = tab.collection<{ id: string; text: string }>('note');
await tab.subscribe({ entityRtype: 'note', entityId: '*', includeDescendants: false, pathPrefix: '' });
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
