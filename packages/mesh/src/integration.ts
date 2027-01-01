/**
 * @fennsorenn/mesh/integration: what code that plugs into a peer needs beside
 * the app's API, that is transports, blob and mail stores, and storage
 * adapters. Also the in-memory link, for tests. An app that only uses
 * documents needs none of it.
 */

// Transports.
export type {
  MeshTransport,
  PeerDirectory,
  PeerLink,
  TransportHandlers,
} from './transport.js';
export { createLoopbackPair } from './loopback.js';
export type { LoopbackOptions, LoopbackPair } from './loopback.js';

// The wire.
export { encode, MESH_PROTOCOL } from './wire.js';
export type {
  AckMsg,
  BlobCancelMsg,
  BlobErrMsg,
  BlobGetMsg,
  BlobMoreMsg,
  DeliveredGrant,
  DocOp,
  DropMsg,
  GoneMsg,
  MailBody,
  MailMsg,
  MeshMessage,
  OpEnvelope,
  RosterMsg,
  SignalMsg,
  SnapshotScope,
  SubOkMsg,
  SubscribeMsg,
  TxMsg,
  UnitRequest,
  VersionMsg,
} from './wire.js';
export type { KeyStatement } from './signing.js';

// Storing documents.
export type { MeshLoader, StoredSibling } from './lazy.js';
export type { RemovedDoc } from './collection.js';
export type { Replica } from './replica.js';
export { HlcClock } from './clock.js';
export { compareHLC } from './sync.js';

// Storing mail.
export type { MailStore, StoredMail, StoredPosition } from './mailbox.js';

// Storing blobs.
export {
  BLOB_CHUNK_BYTES,
  BlobObjectStore,
  LruStore,
  MemoryBlobStore,
} from './blobs.js';
export type { BlobStore, BlobWriter } from './blobs.js';
