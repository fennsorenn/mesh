/**
 * @fennsorenn/mesh — schema-agnostic replicated store.
 *
 * In-memory replica + pub/sub on every peer; no durability in the package
 * (durable peers hydrate via `put` and persist via `onCommitted` taps).
 * Design: dev-notes/plans/mesh-sync-refactor.md §8.
 */
export { createMeshPeer, MeshPeer, MeshValue } from './peer.js';
export type {
  MeshPeerConfig,
  MeshStatus,
  MeshSubscription,
  UndoEntry,
  UndoOp,
  UndoPolicy,
  UndoStatus,
} from './peer.js';
export { Collection } from './collection.js';
export { memoryHistoryStore, revKey } from './history.js';
export type {
  HistoryConfig,
  HistoryListOptions,
  HistoryStore,
  RetentionPolicy,
  Revision,
} from './history.js';
export type {
  EvictResult,
  LoadContext,
  ResidencyApi,
  ResidencyConfig,
} from './residency.js';
export type {
  CollectionConfig,
  CollectionHistory,
  ModelDecl,
  RequestOutcome,
  Selector,
  WriteHandle,
  WriteOpts,
  WriteOutcome,
} from './collection.js';
export { ChannelRegistry, BUILTIN_CHANNELS } from './channels.js';
export { projectOp, projectValue, readScope } from './grants.js';
export type { ReadScope } from './grants.js';
export type { ChannelProps } from './channels.js';
export { Replica } from './replica.js';
export type { AppliedChange, ApplyMeta, DocState } from './replica.js';
export { HlcClock } from './clock.js';
export type {
  MeshTransport,
  PeerDirectory,
  PeerLink,
  TransportHandlers,
} from './transport.js';
export { encode } from './wire.js';
export type {
  AckMsg,
  DocOp,
  MeshMessage,
  OpEnvelope,
  RosterMsg,
  SignalMsg,
  SubscribeMsg,
  SubOkMsg,
  SubscriptionRequest,
} from './wire.js';
export { createLoopbackPair } from './loopback.js';
export type { LoopbackPair, LoopbackOptions } from './loopback.js';
export type { DirectSiblingsConfig } from './siblings.js';
export { BlobStore, BlobError, sha256Hex } from './blobs.js';
export type { BlobCache, BlobStoreOptions, FetchOptions } from './blobs.js';
export { deepEqual, flattenToLeaves, getPath, setPath } from './paths.js';
// Core sync model: HLC, participants, addressing, grants, subscriptions.
export {
  compareHLC,
  estimateClockOffset,
  evaluateAccess,
  grantAllows,
  grantCoversSubscription,
  granteeCandidates,
  isClientParticipant,
  localizeAnchor,
  makeClientParticipantId,
  makeKey,
  makeOffsetTracker,
  parseKey,
  participantServer,
  pathCovers,
  randomUUID,
  subscriptionMatches,
  type Grant,
  type HLC,
  type IsDescendant,
  type Right,
  type Subscription,
  type TemporalAnchor,
} from './sync.js';
export {
  ContainmentIndex,
  type ContainmentSchema,
  type SchemaProvider,
  type StructuralCheck,
} from './containment.js';
export { keyAfter, keyBefore, keyBetween, keysBetween } from './fracIndex.js';
