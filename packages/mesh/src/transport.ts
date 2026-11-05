/**
 * Transport SPI. A transport discovers peers and hands the mesh a link per
 * peer; the mesh peer is transport-agnostic. Implementations live in
 * @fennsorenn/mesh-transports (WebRTC backend↔backend, WebRTC to browser tabs,
 * local-clients WS on the server, backend-link WS in the browser) — plus the
 * in-process loopback in this package for tests.
 */
import type { MeshMessage } from './wire.js';

export interface PeerLink {
  /** Reliable, ordered per pair. */
  send(msg: MeshMessage): void;
  /** Lossy, latest-wins (drop on backpressure). Falls back to `send` when a
   *  transport has no lossy lane (plain WS). */
  sendLossy?(msg: MeshMessage): void;
  /** What the transport knows about the path, if anything. `relayed`: the
   *  bytes go through a relay server (WebRTC over TURN), so bulk traffic
   *  gains nothing from this link over the mesh's own relay. */
  info?(): { relayed?: boolean };
}

export interface TransportHandlers {
  peerConnected(peerId: string, link: PeerLink): void;
  peerDisconnected(peerId: string): void;
  message(peerId: string, msg: MeshMessage): void;
  /** For transports that dial peers themselves (direct links): whom to dial,
   *  and a channel to them for link setup before the link exists. */
  directory: PeerDirectory;
}

/** What the mesh tells a dialing transport. `wanted()` is everyone this peer
 *  may link to directly, as its server reported them (see RosterMsg); a
 *  transport dials those and accepts only those. */
export interface PeerDirectory {
  readonly self: string;
  wanted(): string[];
  onWanted(cb: (peers: string[]) => void): () => void;
  /** Send link-setup data to `to` through the mesh. */
  signal(to: string, data: unknown): void;
  onSignal(cb: (from: string, data: unknown) => void): () => void;
}

export interface MeshTransport {
  start(handlers: TransportHandlers): void;
  stop(): void;
}
