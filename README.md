# mesh

App-agnostic replicated document store: every peer (browser tab or server) holds
an in-memory replica, writes apply locally and fan out over links, convergence is
per-path HLC last-write-wins, access is whitelist grants checked per document at
one egress point, and the home at the root of each document's tree
acks/corrects/rejects committed writes to it. Every other replica is a cache of
its subscriptions. Linked peers compare what they hold and repair differences by
themselves. The core keeps everything in memory; a peer that should survive a
restart gets a storage (see [Storage](#storage)).

| Package | What |
|---|---|
| `@fennsorenn/mesh` | Core: `MeshPeer`, `Collection`, channels as layers of a document, undo/redo, loopback transport. Homes and trees (a built-in `home` document per peer; every document hangs off a home, and the home of its tree decides its writes). The mesh manages the tree (parent, sibling order, moves, subtree removal). Grants as (root, types, rights) with delegation chains. Shares and mounts (a built-in `share` document per offered subtree; caches follow their subscriptions). Version check on every link (`MESH_PROTOCOL` + a hash of the declared models). Content-addressed blobs (`peer.blobs`: streaming, ranged stores, binary frames, windowed flow control; kept at a document's home as long as something saved refers to them). Mailboxes (`peer.mailboxes`: messages consumed once, requests, queues). `./integration`: what transports, stores and storage adapters need beside that, and the in-memory link for tests |
| `@fennsorenn/mesh-transports` | `./wsServer` (Node, `ws`), `./wsClient` (browser), `./webrtc` (tab↔tab, doubling redial backoff capped by `maxRedialMs`), `./browser` (`browserTransports`: both for a tab), `./pacing` (`BinaryPacer` for binary frames) |
| `@fennsorenn/mesh-storage` | A peer's documents and mail in SQLite or PostgreSQL: `./json` (one table of JSON documents), `./typed` (a table per type that other SQL can read) |
| `@fennsorenn/mesh-react` | React hooks (`useMeshDoc`, `useMeshField`, …) |
| `@fennsorenn/mesh-svelte` | Svelte 5 rune bindings (`meshDoc(...).current`, `meshField`, …) |

## Quick start

```ts
import { createMeshPeer, field, model } from '@fennsorenn/mesh';
import { createLoopbackPair } from '@fennsorenn/mesh/integration';

// A type is a class. It lists what it may sit under (default: only a home).
@model('note', { parents: ['home', 'note'] })
class Note {
  @field('uuid') id!: string;
  @field('string') text!: string;
}
const models = [Note]; // every type there is, the same on every peer
const link = createLoopbackPair('srv', 'srv#tab1'); // ws/webrtc transports in production
const server = createMeshPeer({ identity: { peerId: 'srv' }, models, transports: [link.a] });
const tab = createMeshPeer({ identity: { peerId: 'srv#tab1' }, models, transports: [link.b] });

server.grants.grant({
  grantee: 'srv', // a grant to the server covers its participants (srv#…)
  root: { rtype: 'home', id: 'srv' },
  types: ['note'],
  rights: { read: true, update: true, create: true, delete: true },
});

const notes = tab.collection(Note);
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

parentOf(doc); // the parent, on every document you get from the mesh
peer.tree.parentOf(id); // also children(id, type?), subtree, ancestors, isDescendant
peer.decider.of('note', id); // whose home it is in; also isSelf, reachable
```

- `parentOf(doc)` says where the document sat when you got it. It is under a
  symbol key: a spread copies it, JSON doesn't, and writes ignore it. In tests,
  `withParent(doc, parent)` builds such an object.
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

### Batches and outcomes

```ts
peer.batch(() => {
  notes.set('n1', 'text', 'one');
  notes.move('n2', { after: 'n5' });
}); // one undo step

const off = peer.onOutcome((outcome, write) => {
  toast(`${write.op} ${write.rtype} ${write.id}: ${outcome.status}`);
});
notes.set('n1', 'text', 'two', { quiet: true }); // its caller looks at `ack`
```

- The home of a batch's documents accepts all of it or nothing. Documents of
  several homes make a part for each: what one home refuses doesn't undo what
  another accepts.
- Issue all writes of a batch before the first `await`; later ones aren't part
  of it.
- `onOutcome` hears of every write that is refused, gets no answer or is corrected
  by its home, and of messages a mailbox refuses. Without an observer, refusals
  are logged.

### Channels

A channel is a layer of a document. A model lists its channels bottom to top;
reads show the topmost value, field by field.

```ts
import { defineChannel, path, REMOVE } from '@fennsorenn/mesh';

const clip = defineChannel('clip', { type: 'local' });

@model('lamp', { channels: ['committed', 'runtime', clip, 'preview'] })
class Lamp {
  @field('uuid') id!: string;
  @field('number') level!: number;
  @field('json') labels?: Record<string, string>;
}

const lamps = peer.collection(Lamp);
lamps.create({ id: 'l1', level: 1 }, { parent: home });
lamps.set('l1', 'level', 5, { channel: 'preview' }); // everyone sees 5
lamps.saved('l1', 'level');                          // 1
lamps.set('l1', 'level', 5);                         // the commit ends the preview
// or, without a commit: lamps.cancelPreview('l1');
```

| Channel | For |
|---|---|
| `committed` | what is saved: decided by the home, persisted, undoable |
| `runtime` | state that lives while its writer is linked (an override, a status) |
| `preview` | high-frequency values where the latest counts (a drag, a pose) |
| `local` | values this peer works out for itself, never sent |

- `defineChannel(name, { type, ...overrides })` makes one of your own from the
  settings of a built-in one. Without `channels` a model has `committed` and
  `preview`.
- Writes are signed by who makes them, and checked by the home. For a stream that
  can't afford it, a channel says `signed: false`: its values are then only as
  trustworthy as the servers they pass through.
- Values that keep their keys (a pose) are sent as binary frames, by themselves.
  `@wire` on a field adjusts that:

  ```ts
  @wire({ precision: 'float32' }) @field('json') pose!: Pose;
  ```

  This rounds its numbers on channels that aren't saved; saved values stay exact.
  `mode: 'json' | 'binary'` forces one or the other, `keepOrder: true` keeps the
  order of an object's keys.
- `get(id, { upTo: 'preview' })` leaves out the layers above a channel (`all`, `children` and
  `subtree` take it too).
- `layers(id, path)` lists what each channel has, `isLive(id, path)` tells
  whether something lies over the document, `resolve(id, path, fn)` combines them.
- A document lives on the channel it was created on. `save(id)` saves one that
  isn't, under the same id. `onCommitted` reports saved documents only.
- A grant can limit `read` and `update` to channels:
  `rights: { read: true, update: ['preview'] }`. Whoever may read a document always
  gets the document itself.
- `removeKey(id, path)`, or `REMOVE` as a value, removes a key; `undefined` throws.
  `path('labels', 'v1.2')` is the path of a key with a dot in it.

### Mailboxes

What should happen once, a command or an alert, is a message, not a document.
Its type is declared like a model, with `message: true`; it is sent to a mailbox,
which is a document in the tree.

```ts
@model('obsCommand', { message: true })
class ObsCommand {
  @field('uuid') id!: string;
  @field('string') scene!: string;
}

server.mailboxes.create(ObsCommand, { id: 'obs' });

// Anywhere, with `create` (send) or `read` (subscribe) on 'obsCommand':
const obs = peer.mailboxes.open(ObsCommand, 'obs');
obs.subscribe(async (mail) => {
  await switchTo(mail.data.scene);
  mail.reply?.({ done: true });
});
obs.send({ scene: 'intro' });
const outcome = await obs.request({ scene: 'outro' }); // { status: 'replied', data }
```

- Every subscriber gets every message, in order, at least once: one whose link
  drops while it handles a message gets it again. Each message has an id.
- A message is kept for `timeoutMs` (default 60 s), also for who subscribes
  later; with `Infinity` until every subscriber, at least one, has it.
- The place of a subscriber in the queue is kept for `keepMs` (default 60 s) once
  its link drops. `subscribe(fn, { name, keepMs: Infinity })` keeps it for good.
- On a persisted channel the queue survives a restart, in the `mailStore` of the
  peer that hosts the mailbox.

### Storage

`@fennsorenn/mesh-storage` keeps the documents of a peer in a database the app
opens. It needs no driver of its own, only a way to run SQL:

```ts
import { DatabaseSync } from 'node:sqlite';
import { jsonStorage, type Row } from '@fennsorenn/mesh-storage/json';

const sqlite = new DatabaseSync('app.db');
const storage = jsonStorage({
  sync: true,
  run: (sql, params) => sqlite.prepare(sql).run(...(params as string[])),
  query: (sql, params) => sqlite.prepare(sql).all(...(params as string[])) as Row[],
});
for (const sql of storage.schema()) sqlite.exec(sql); // or in a migration

const server = createMeshPeer({ identity: { peerId: 'srv' }, models, ...storage.config });
storage.open(server);           // brings in what is stored
server.addTransport(transport); // only now: others find the documents here
```

- What is stored: the saved documents of the peer's own home, and its copies of
  what others share with it. Live values, and what belongs to a tab, are not.
- With a synchronous database, `acked` means stored, and a write that can't be
  stored is refused. With an asynchronous one (`storage.open` is then awaited) a
  write is acked first and stored right after: a crash loses what was still
  waiting.
- Types declared `lazy: true` are loaded as they are read.
- To store documents some other way, hydrate with `put(doc, { v, place })` and
  persist from `onCommitted`.

More in [dev-notes/modules/mesh-storage.md](dev-notes/modules/mesh-storage.md).

### Models

The decorators only describe the class; a peer gets its models as a list, and
all of them are open from the start. Peers talk only if they declare the same
types with the same fields. `@field` kinds are storage hints for adapters. Reads
are plain objects typed as the class's fields; `static instances = true` makes
them instances of the class.

A check or a loader is a static of the class. What only one peer adds goes in a
subclass without its own `@model`, listed there in place of the shared class:

```ts
import type { ModelFields } from '@fennsorenn/mesh';

class StoredNote extends Note {
  static validate(d: ModelFields<Note>) {
    if (!d.text) throw new Error('a note needs text');
    return d;
  }
}

const server = createMeshPeer({ identity: { peerId: 'srv' }, models: [StoredNote], transports: [link.a] });
```

A subclass with its own `@model` is another type. The base's collection shows
its documents too, and can write them:

```ts
@model('todo')
class Todo extends Note {
  @field('boolean') done?: boolean;
}

peer.collection(Todo).create({ id: 't1', text: 'write docs' }, { parent: home });
peer.collection(Note).get('t1');
peer.collection(Note).update('t1', { text: 'write the docs' }); // still a todo
```

With `@model('note', { abstract: true })` there would be no plain notes.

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
