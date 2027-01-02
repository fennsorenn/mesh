# Changelog

All five packages have the same version. Newest first.

## 0.6.0 (2027-01-02)

### Added

- `get`, `all`, `children` and `subtree` take `{ upTo: channel }`: the documents without the
  layers above that channel, for an editor that shows what is saved and being edited but not
  what runs on top of it. mesh-react's `useMeshField` takes it as an option.
- `validate` gets the `channel` a write is on, so a model can refuse a passing value of a field
  that must only change for good.

### Fixed

- mesh-react: a component could miss a change and keep showing the old value until the next
  one. It happened when the change came after the component rendered and before React
  subscribed it, for example a server's first snapshot while the page mounts. All hooks that
  read documents (`useMeshSelector` and those built on it) and `useMeshStatus` now look again
  when they subscribe.

## 0.5.0 (2027-01-02)

### Added

- **A document carries its parent.** `parentOf(doc)` from `@fennsorenn/mesh` reads it from
  any document the mesh hands out: `get` and `load`, the lists, observers and taps, the
  React and Svelte bindings, what `validate` and `reads` get, and the document in an outcome
  (`current`, `value`). No peer is needed, and it is what `peer.tree.parentOf` said at that
  moment.

  ```ts
  parentOf(note); // { rtype: 'note', id: 'n1' }, null for a home, undefined on other objects
  ```

  It sits under a symbol key: a spread copies it, JSON and `structuredClone` don't.
  **Writes ignore it**, at any depth, so it never reaches a store or another peer. Only
  `move` and the options of `create` change a parent.
- `withParent(doc, parent)`: a copy that carries a parent, for tests of code that reads
  `parentOf`.

### Changed

- A move to another parent hands out a new object, so hooks and memoized components see it.
  A move among the same siblings doesn't: the lists come in the new order.
- **Tests that compare whole documents with `toEqual` or `deepStrictEqual` now also see the
  symbol key.** Compare with `withParent({ … }, parent)` or `toMatchObject({ … })`.

### Fixed

- A document could leave its home: put directly under another server's home, by `move` or by
  creating its id again, it was accepted. It is refused now (`cross-home`), as it already was
  below any other document of another home.

## 0.4.0 (2027-01-01)

The mesh now keeps the tree itself, channels are layers of a document, writes are signed,
and peers that differ repair themselves. Much of the API changed.

### Upgrading from 0.3

**Upgrade all peers together.** 0.4 speaks protocol 7 and doesn't talk to 0.3 (protocol 6).
Such a link stays unused and is listed in `peer.status().incompatible`. A tab that is still
open with the old app has to be reloaded. All peers must also declare the same models: a
hash of them is compared on each link, so a forgotten field shows up at once.

#### Models

```ts
// 0.3
const models = { note: { parent: (d) => ({ rtype: 'note', id: d.parentId }) } };
notes.create({ id: 'n2', text: 'hi', parentId: 'n1' });
// 0.4
@model('note', { parents: ['home', 'note'] })
class Note {
  @field('uuid') id!: string;
  @field('string') text!: string;
}
notes.create({ id: 'n2', text: 'hi' }, { parent: { rtype: 'note', id: 'n1' } });
```

| 0.3 | 0.4 |
|---|---|
| `models: { note: {…} }` | classes only, in a list: `models: [Note]` |
| `peer.collection('note', config)`, types opened later | every type is in `models`; all are open from the start, others throw |
| `peer.collection<Note>('note')` | `peer.collection(Note)`; by name it is untyped |
| `useCollection<Note>('note')`, `getCollection<Note>('note')` | `useCollection(Note)`, `getCollection(Note)` |
| a check that only one peer adds | a subclass without its own `@model`, listed in place of the shared class. Its `validate` replaces the shared one: call `super.validate(doc, ctx)` to keep both |
| `peer.value('type', id)` | `peer.value(Class, id)` |
| `modelsVersion`, raised by hand | optional; only for what the hash can't see, such as the meaning of a value |

#### The tree

| 0.3 | 0.4 |
|---|---|
| `parent(doc)`, `@parent` on a field | `parents: [...]` on the model lists the types it may sit under (default: only a home) |
| the parent's id in a field | `create(doc, { parent })`; read `peer.tree.parentOf(id)`, in a check `ctx.parent` |
| changing that field | `move(id, { parent })`, takes everything below along |
| an order field with `keyBetween`, `keyAfter`, … and `compareByOrder` | `{ before }`, `{ after }` or `{ at: 'start' }` at `create` and `move`. `children` and `peer.tree.children` come in order |
| `removeTree(id)` | `remove(id)`: always takes everything below |
| `remove(id)` that left the children | move them out first, in the same batch |
| `peer.childrenIds`, `subtreeIds`, `parentIdOf`, `isDescendant` | `peer.tree.children`, `subtree`, `parentOf`, `isDescendant` |

- **A create without a parent goes under the home of the peer that writes it.** On a tab
  that is the tab's own home: the document is gone when the tab closes. Name the parent, or
  leave `'home'` out of `parents` to have such a create refused.
- **Ids are unique across all types.** A second document with the id of another type is
  refused (`id-in-use`). Give a companion document an id of its own.

#### Channels

| 0.3 | 0.4 |
|---|---|
| `MeshPeerConfig.channels`, `peer.channel(name, props)` | `defineChannel(name, { type, … })`, a constant that models list |
| `retained`, `stamped`, `ack` of a channel | `type: 'committed' \| 'runtime' \| 'preview' \| 'local'`, and overrides such as `endsWithWriter` |
| `channels` in any order | bottom to top: the topmost value is shown |
| `change.op === 'ephemeral'` in `observe` | `'layer'`. New is also `'move'` |
| `runtime` documents stay when their writer goes | they go when its link drops, and come back with it. To keep them: a channel with `endsWithWriter: false` |
| frames of a stream without a document | `create` the document first, then `set(id, '', frame)` |
| a preview nobody commits | end it with `cancelPreview(id, path?)`; the field bindings do it themselves |
| `validate` doesn't see previews | it does; `validated: false` on the channel turns that off |
| a key set to `undefined` | throws: use `removeKey(id, path)` or the value `REMOVE` |
| a path with a dot inside a key | `path('labels', 'v1.2')` |

#### Commands become messages

The `control` channel, `to` on writes, `request` and `reply` are gone. Declare the command
with `message: true` and send it to a mailbox:

```ts
@model('obsCommand', { message: true })
class ObsCommand { … }

server.mailboxes.create(ObsCommand, { id: 'obs' });       // once, where it is handled
const obs = peer.mailboxes.open(ObsCommand, 'obs');
obs.subscribe((mail) => mail.reply?.({ done: true }));
obs.send({ scene: 'intro' });
await obs.request({ scene: 'outro' });                    // outcomes as in 0.3
```

Sending needs `create` on the message type, subscribing `read`. Messages come at least
once, so after a lost link or a restart one may come again: `mail.id` tells.

#### Grants and keys

- **A grant that names a type nobody declared throws**, and so does a subscription. To name
  all types, or a base class with all that extend it, use `grants.types(...)`.
- **Grants are documents** of the built-in type `grant`. `grants.grant` and `revoke` work as
  before. Their ids share the space of all document ids.
- **Writes are signed**, without any work for the app. Only a server that gets grants from
  another server has to do something: store its `peer.keys` and pass them as
  `identity.keys` at the next start. Otherwise the other server refuses its writes after a
  restart.
- The built-in Ed25519 makes keys with the global `crypto`, which Node 18 lacks. **All
  packages now require Node 20 or later** (`engines`). A faster one from `node:crypto` for any Node server is in
  `packages/mesh/test/nodeEd25519.ts`. For a stream that can't afford signatures, set
  `signed: false` on its channel.

#### Writes, batches, reading

- **A batch over several homes** was refused as a whole. Now each home decides its part, so
  such a batch can end half applied. Undo takes back the part that was accepted.
- Only what is written before the first `await` in `batch` belongs to it. Later writes are
  logged.
- **Refused writes are logged** unless you take them: `peer.onOutcome((outcome, write) => …)`.
  `quiet: true` leaves a write out, if its caller looks at `ack`.
- A change to a document that isn't here is refused (`not-found`). It was kept silently.
- **Undo compares and restores field by field**, so a change to another field no longer
  blocks it. It brings back whole removed subtrees.
- **Lazy types:** a peer without a loader now subscribes what it reads, by itself, and lets
  it go 30 s after the last use (`unitIdleMs`). To hold something longer, observe it or use
  `subscribe({ unit: { rtype, id } })`. Peers without lazy types see no difference.

#### Imports

There are two entries now. What is in neither is gone from the public API.

| Name | Now |
|---|---|
| `createLoopbackPair`; `MeshTransport`, `PeerLink`, `PeerDirectory`, `TransportHandlers`; `encode`, `MESH_PROTOCOL` and the message types | `@fennsorenn/mesh/integration` |
| `MemoryBlobStore`, `LruStore`, `BlobObjectStore`, `BlobStore`, `BlobWriter`, `BLOB_CHUNK_BYTES`; `MeshLoader`; `HlcClock`, `compareHLC` | `@fennsorenn/mesh/integration` |
| `getPath`, `setPath`, and everything else not named here | still `@fennsorenn/mesh` |
| `peer.isOwnHome(type, id)` | `peer.decider.isSelf(type, id)` |
| `peer.homeOf(type, id)` | `peer.decider.of(type, id)` |
| `peer.deciderFor(collection, id)` | `peer.decider.of(type, id)`, or `isSelf` instead of comparing with `'self'` |
| `peer.reachable(decider)` | `peer.decider.reachable(type, id)`, or `collection.canWrite(id)` |
| `keyBetween`, `keysBetween`, `keyAfter`, `keyBefore`, `compareOrderKey`, `compareByOrder` | gone: give a position (see [The tree](#the-tree)) |
| `ContainmentIndex` and its types | hidden: `peer.tree` |
| `ChannelRegistry`, `parent` | gone: `defineChannel`, `parents` |
| `makeOffsetTracker`, `estimateClockOffset`, `localizeAnchor`, `TemporalAnchor` | hidden: `peer.clockOffset`, `peer.toLocalTime`, `@clockField` |
| `evaluateAccess`, `grantAllows`, `grantNarrows`, `granteeCandidates`, `subscriptionMatches`, `IsDescendant`, `makeKey`, `parseKey`, `deepEqual`, `flattenToLeaves` | hidden, no replacement: keep a copy if you need one |
| `DocState`, `ApplyMeta`, `HOME_MODEL`, `SHARE_MODEL` | hidden |
| `Replica` | the type only, in `@fennsorenn/mesh/integration`: adapters can read `collection.replica` |

The other methods of `MeshPeer` that were only there for its collections (`indexUpsert`,
`noteTouched`, `notifyLater`, …) are hidden too.

#### Data stored by a 0.3 app

There is no converter. The mesh stores nothing itself, so this is about your own tables and
your code around `put` and `onCommitted`:

- **Give each document its place**: `put(doc, { v, place: { parent: { rtype, id }, order } })`.
  Work the parent out of the field that held it. **Without `place` a document goes under the
  home of the peer that loads it**, whatever its old parent field says. If its type may not
  sit there, it is refused and reported like any refused write.
- **Order keys** made with the helpers of 0.3 can be used as `order`. Others have to be made
  of `0-9A-Za-z`, sort byte by byte, and not end in `0`. For types with `ordered: false` it
  is `''`.
- **Store the place from now on**: `onCommitted` has it as `change.place`, also for moves
  (`op: 'move'`). It no longer tells of `runtime` documents, and it tells of a removal once
  for each document that went.
- Ids that two types share have to be changed first. Stamps and tombstones go in as before.
- Grants can be issued at each start, as before. If they are to keep the key of a server,
  store them like other documents.

Instead of your own code you can use the new `@fennsorenn/mesh-storage`. It has tables of its
own and doesn't read those of a 0.3 app, so bring existing documents in once.

### New

- **`@fennsorenn/mesh-storage`**: documents and mail in SQLite or PostgreSQL, as JSON in one
  table (`/json`) or with a table per type (`/typed`).
- **Repair by comparison**: linked peers compare hashes of what they hold, after a reconnect
  and when documents were quiet for 2 s (`compareAfterMs`), and send again only what differs.
  `peer.comparisons` shows what was found.
- **Models can extend each other**: the collection of a base class shows the documents of all
  that extend it. `abstract: true` for a base without documents of its own.
- **Layers**: `saved`, `layers`, `isLive`, `resolve` on a collection, `save(id)` for a document
  that isn't saved yet; in React `useMeshSaved`, `useMeshLayers`, `useMeshIsLive`.
- **Rights by channel**: `rights: { read: true, update: ['preview'] }`.
- **Mailboxes** with queues that survive a link drop, and a restart with a `mailStore`.
- **Binary frames** for values that keep their keys, by themselves: a pose of 55 bones takes
  about 2 KB instead of 5.4, or 1.2 with `@wire({ precision: 'float32' })`. A transport of
  your own needs `sendFrame` for it.
- **Blobs stay** as long as a saved document refers to them. A blob store of your own needs
  `refer` for it. Blobs fetched through a server are passed on while they still arrive.
- **Direct links between tabs of one server** for streams (`directSiblings`, off by default).

### Fixed

- Peers could stay different after refused, late or racing writes, and after a lost link.
- A server's write that another home refused stayed at the server's own tabs.
- Documents below a parent that the subscriber may not see arrived only with the next
  snapshot.
- What was still on its way when a subscription ended stayed.
- A preview stayed when its control went away in the middle of an edit.
- Order keys grew over long runs of appends.

**Known limit:** a tab that is offline while its server lets go of a shared part for good
keeps its copy until it unsubscribes or is reloaded.
