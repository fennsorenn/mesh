/**
 * The transports a browser tab needs, in one call: its server socket, plus
 * WebRTC for direct links (principle 8) wherever the platform has it, fed with
 * the ICE servers the server hands out in its welcome (`iceServers`). Whether a
 * direct link ever forms is still the mesh's call (rosters, sibling cost
 * gate); with this helper a minimal client takes part without extra wiring.
 */
import type { MeshTransport } from '@fennsorenn/mesh';
import {
  WsBackendTransport,
  type WsBackendTransportOptions,
} from './wsClient.js';
import { WebRtcTransport, type WebRtcTransportOptions } from './webrtc.js';

export interface BrowserTransportsOptions extends WsBackendTransportOptions {
  /** `false`: server socket only. Otherwise options for the WebRTC transport
   *  (its `iceServers` default to the server's). */
  webrtc?: false | WebRtcTransportOptions;
}

export function browserTransports(
  opts: BrowserTransportsOptions
): MeshTransport[] {
  let ice: RTCIceServer[] = [];
  const { webrtc, ...wsOpts } = opts;
  const ws = new WsBackendTransport({
    ...wsOpts,
    onInfo: (info) => {
      if (Array.isArray(info.iceServers))
        ice = info.iceServers as RTCIceServer[];
      opts.onInfo?.(info);
    },
  });
  const PC =
    webrtc === false
      ? undefined
      : (webrtc?.RTCPeerConnection ??
        (globalThis as { RTCPeerConnection?: typeof RTCPeerConnection })
          .RTCPeerConnection);
  if (!PC) return [ws];
  return [
    ws,
    new WebRtcTransport({
      iceServers: () => ice,
      ...(webrtc || {}),
      RTCPeerConnection: PC,
    }),
  ];
}
