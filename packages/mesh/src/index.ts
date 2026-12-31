/**
 * @fennsorenn/mesh — schema-agnostic replicated store.
 *
 * In-memory replica + pub/sub on every peer; no durability in the package
 * (durable peers hydrate via `put` and persist via `onCommitted` taps).
 * Design: dev-notes/modules/mesh.md.
 */
export { createMeshPeer, MeshPeer, MeshValue } from './peer.js';
export type {
  MeshPeerConfig,
  MeshStatus,
  MeshIncompatible,
  MeshSubscription,
  UndoEntry,
  UndoStep,
  UndoOp,
  UndoPolicy,
  UndoStatus,
} from './peer.js';
export { Collection } from './collection.js';
export { HOME_MODEL, HOME_RTYPE } from './home.js';
export type { HomeDoc } from './home.js';
export { GRANT_MODEL, GRANT_RTYPE, type GrantDoc } from './grant.js';
export {
  ED25519,
  type KeyPair,
  type KeyStatement,
  type SignatureScheme,
} from './signing.js';
export { MAILBOX_RTYPE } from './mailbox.js';
export type {
  Mail,
  Mailbox,
  MailboxApi,
  MailboxDoc,
  MailboxOptions,
  MailData,
  MailStore,
  MailSubscribeOptions,
  MailSubscription,
  RequestOutcome,
  SendHandle,
  StoredMail,
  StoredPosition,
} from './mailbox.js';
export { SHARE_MODEL, SHARE_RTYPE } from './share.js';
export type { ShareDoc } from './share.js';
export {
  model,
  field,
  clockField,
  wire,
  modelOf,
  isModelClass,
  metadataOf,
} from './model.js';
export type { WireOptions } from './shapes.js';
export type {
  FieldKind,
  FieldDecl,
  ModelOptions,
  ModelClass,
  ModelStatics,
  ModelFields,
  ModelRead,
} from './model.js';
export { LazyRefusal } from './lazy.js';
export type {
  LazyApi,
  MeshLoader,
  StoredSibling,
  UnloadResult,
} from './lazy.js';
export type {
  CollectionConfig,
  DocPatch,
  ModelDecl,
  ReadDecl,
  LoadRequest,
  RemovedDoc,
  PlaceOpts,
  ReadsContext,
  Selector,
  StoreView,
  ValidateContext,
  WriteHandle,
  WriteOpts,
  WriteInfo,
  WriteOutcome,
  ReportedOutcome,
} from './collection.js';
export { BUILTIN_CHANNELS, defineChannel } from './channels.js';
export type {
  ChannelDef,
  ChannelProps,
  ChannelRef,
  ChannelType,
} from './channels.js';
export { Replica } from './replica.js';
export type {
  AppliedChange,
  ApplyMeta,
  DocState,
  LayerEntry,
  LayerWrite,
} from './replica.js';
export { HlcClock } from './clock.js';
export type {
  MeshTransport,
  PeerDirectory,
  PeerLink,
  TransportHandlers,
} from './transport.js';
export { encode, MESH_PROTOCOL } from './wire.js';
export type {
  AckMsg,
  BlobCancelMsg,
  BlobErrMsg,
  BlobGetMsg,
  BlobMoreMsg,
  VersionMsg,
  DeliveredGrant,
  DocOp,
  MeshMessage,
  OpEnvelope,
  RosterMsg,
  SignalMsg,
  SubscribeMsg,
  SnapshotScope,
  SubOkMsg,
  SubscriptionRequest,
  UnitRequest,
  TxMsg,
  DropMsg,
  GoneMsg,
  MailMsg,
  MailBody,
} from './wire.js';
export {
  BlobError,
  BlobObjectStore,
  LruStore,
  MemoryBlobStore,
  blobSource,
  bytesSource,
  createSha256,
  MAX_INLINE_BLOB_BYTES,
  collectBlobRefs,
  isBlobRef,
  sha256Hex,
  BLOB_CHUNK_BYTES,
  MAX_BLOB_BYTES,
} from './blobs.js';
export type {
  BlobRef,
  BlobSource,
  BlobStat,
  BlobStore,
  BlobWriter,
  EnsureOptions,
  Hasher,
  MeshBlobs,
  StoredBlob,
} from './blobs.js';
export { createLoopbackPair } from './loopback.js';
export type { LoopbackPair, LoopbackOptions } from './loopback.js';
export type { DirectSiblingsConfig } from './siblings.js';
export {
  deepEqual,
  flattenToLeaves,
  getPath,
  path,
  REMOVE,
  setPath,
} from './paths.js';
export type { Remove } from './paths.js';
// The core sync model: HLC, participants, addressing, grants, subscriptions.
export {
  compareHLC,
  estimateClockOffset,
  evaluateAccess,
  grantAllows,
  granteeCandidates,
  grantNarrows,
  isClientParticipant,
  localizeAnchor,
  makeClientParticipantId,
  makeKey,
  makeOffsetTracker,
  parseKey,
  participantServer,
  randomUUID,
  shareIdFor,
  subscriptionMatches,
  type Grant,
  type GrantInput,
  type GrantOffer,
  type GrantTarget,
  type HLC,
  type IsDescendant,
  type NodeRef,
  type Right,
  type Rights,
  type Subscription,
  type TemporalAnchor,
} from './sync.js';
export { ContainmentIndex } from './containment.js';
export type { Place, Position, TreeApi } from './containment.js';
