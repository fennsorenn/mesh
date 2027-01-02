/**
 * @fennsorenn/mesh: a replicated document store that knows nothing about the
 * app's types. This is what an app uses. Transports, stores and storage
 * adapters find what they need beside it in `@fennsorenn/mesh/integration`;
 * nothing else is public.
 * Design: dev-notes/modules/mesh.md.
 */
export { createMeshPeer, MeshPeer, MeshValue } from './peer.js';
export type {
  DeciderApi,
  GrantsApi,
  MeshIncompatible,
  MeshPeerConfig,
  MeshStatus,
  MeshSubscription,
  UndoEntry,
  UndoOp,
  UndoPolicy,
  UndoStatus,
  UndoStep,
} from './peer.js';
export type { ComparisonStats } from './repair.js';
export type { DirectSiblingsConfig } from './siblings.js';
export type { SubscriptionRequest } from './wire.js';

// Documents: collections, what a write returns, where documents sit.
export { Collection } from './collection.js';
export type {
  CollectionConfig,
  DocPatch,
  LoadRequest,
  ModelDecl,
  PlaceOpts,
  ReadDecl,
  ReadsContext,
  ReportedOutcome,
  ReadOpts,
  Selector,
  StoreView,
  ValidateContext,
  WriteHandle,
  WriteInfo,
  WriteOpts,
  WriteOutcome,
} from './collection.js';
export type { AppliedChange, LayerEntry } from './replica.js';
export { parentOf, withParent } from './parentSlot.js';
export type { Place, Position, TreeApi } from './containment.js';
export { LazyRefusal } from './lazy.js';
export type { LazyApi, UnloadResult } from './lazy.js';
export { getPath, path, REMOVE, setPath } from './paths.js';
export type { Remove } from './paths.js';

// Declaring models and channels.
export {
  clockField,
  field,
  isModelClass,
  metadataOf,
  model,
  modelOf,
  wire,
} from './model.js';
export type {
  FieldDecl,
  FieldKind,
  ModelClass,
  ModelFields,
  ModelOptions,
  ModelRead,
  ModelStatics,
} from './model.js';
export type { WireOptions } from './shapes.js';
export { BUILTIN_CHANNELS, defineChannel } from './channels.js';
export type {
  ChannelDef,
  ChannelProps,
  ChannelRef,
  ChannelType,
} from './channels.js';

// The built-in types.
export { HOME_RTYPE } from './home.js';
export type { HomeDoc } from './home.js';
export { GRANT_RTYPE } from './grant.js';
export type { GrantDoc } from './grant.js';
export { SHARE_RTYPE } from './share.js';
export type { ShareDoc } from './share.js';
export { MAILBOX_RTYPE } from './mailbox.js';
export type {
  Mail,
  Mailbox,
  MailboxApi,
  MailboxDoc,
  MailboxOptions,
  MailData,
  MailSubscribeOptions,
  MailSubscription,
  RequestOutcome,
  SendHandle,
} from './mailbox.js';

// Who is who, and who may do what.
export {
  isClientParticipant,
  makeClientParticipantId,
  participantServer,
  randomUUID,
  shareIdFor,
} from './sync.js';
export type {
  Grant,
  GrantInput,
  GrantOffer,
  GrantTarget,
  HLC,
  NodeRef,
  Right,
  Rights,
  Subscription,
} from './sync.js';
export { ED25519 } from './signing.js';
export type { KeyPair, SignatureScheme } from './signing.js';

// Blobs.
export {
  BlobError,
  blobSource,
  bytesSource,
  collectBlobRefs,
  createSha256,
  isBlobRef,
  MAX_BLOB_BYTES,
  MAX_INLINE_BLOB_BYTES,
  sha256Hex,
} from './blobs.js';
export type {
  BlobRef,
  BlobSource,
  BlobStat,
  EnsureOptions,
  Hasher,
  MeshBlobs,
  StoredBlob,
} from './blobs.js';
