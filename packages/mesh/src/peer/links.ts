import { SHARE_RTYPE } from '../share.js';
import { isClientParticipant, participantServer } from '../sync.js';
import type { PeerDirectory, PeerLink } from '../transport.js';
import {
  decodeFrame,
  type LinksMsg,
  MESH_PROTOCOL,
  type MeshMessage,
  type OpEnvelope,
  type RosterMsg,
  type SignalMsg,
  type VersionMsg,
} from '../wire.js';
import type { Core } from './core.js';
import type { MeshIncompatible } from './types.js';
import { errMsg, soundStamps } from './util.js';

/** Links to other peers: who may dial whom, the handshake, and what arrives. */
export class Links {
  constructor(private readonly core: Core) {}

  /** Per participant whose server we are: who it reaches directly. */
  readonly directLinks = new Map<string, Set<string>>();
  /** Rosters delivered to us, by sender (see RosterMsg). */
  private readonly rosters = new Map<string, string[]>();
  /** The links message we last sent our server, so it isn't resent. */
  private linksSent = '';
  /** What we last told each peer, so an unchanged roster isn't resent. */
  private readonly rosterSent = new Map<string, string>();
  private readonly wantedObservers = new Set<(peers: string[]) => void>();
  private readonly signalObservers = new Set<
    (from: string, data: unknown) => void
  >();

  /** Links up whose version message we haven't matched yet: ours is sent, theirs not
   *  yet seen (see VersionMsg). Nothing else is sent or accepted on them. */
  private readonly opening = new Map<string, PeerLink>();
  /** A version message that arrived before the transport reported its link. */
  private readonly earlyVersion = new Map<string, VersionMsg>();
  /** Links whose versions differ from ours; kept unused. */
  readonly incompatible = new Map<string, MeshIncompatible>();

  /** What a dialing transport needs from us (see PeerDirectory). */
  get directory(): PeerDirectory {
    return {
      self: this.core.id,
      wanted: () => this.wanted(),
      onWanted: (cb) => {
        this.wantedObservers.add(cb);
        return () => this.wantedObservers.delete(cb);
      },
      signal: (to, data) =>
        this.routeSignal({ t: 'signal', to, from: this.core.id, data }),
      onSignal: (cb) => {
        this.signalObservers.add(cb);
        return () => this.signalObservers.delete(cb);
      },
    };
  }

  //
  // A participant links directly to the participants of servers its server
  // shares with (principle 8). Servers know their own participants (their
  // links); they tell each other, and their own participants, in RosterMsg.

  /** Does a grant connect us with server `peer`, either way? */
  sharesWith(peer: string): boolean {
    if (this.core.grantStore.for(peer).length) return true;
    return (this.core.access.received.get(peer) ?? []).some(
      (g) => g.kind === 'yours'
    );
  }

  /** The roster `peer` gets from us: our own participants if it is a server
   *  we share with; everyone the servers we share with reported if it is one
   *  of our participants; nothing otherwise. */
  private rosterFor(peer: string): RosterMsg {
    if (peer === this.core.id || this.core.upstream)
      return { t: 'roster', peers: [] };
    if (participantServer(peer) === this.core.id) {
      const out = new Set<string>();
      for (const [server, list] of this.rosters)
        if (this.core.links.has(server) && this.sharesWith(server))
          for (const p of list) if (participantServer(p) === server) out.add(p);
      // Siblings, when the relay through us costs enough (siblings.ts),
      // with what the relay leg to each costs: the tab weighs its direct
      // link against it.
      let cost: Record<string, number> | undefined;
      if (this.core.pairs)
        for (const q of this.core.pairs.wantedFor(
          peer,
          this.ownParticipants()
        )) {
          const c = this.core.pairs.legCost(q);
          if (c === undefined) continue;
          out.add(q);
          (cost ??= {})[q] = c;
        }
      return { t: 'roster', peers: [...out].sort(), ...(cost && { cost }) };
    }
    if (participantServer(peer) !== peer || !this.sharesWith(peer))
      return { t: 'roster', peers: [] };
    return { t: 'roster', peers: this.ownParticipants().sort() };
  }

  /** Our connected participants. */
  ownParticipants(): string[] {
    return [...this.core.links.keys()].filter(
      (p) => p !== this.core.id && participantServer(p) === this.core.id
    );
  }

  sendRosters(): void {
    for (const peer of this.core.links.keys()) {
      const msg = this.rosterFor(peer);
      const key = `${msg.peers.join('\n')}|${JSON.stringify(msg.cost ?? {})}`;
      if (this.rosterSent.get(peer) === key) continue;
      this.rosterSent.set(peer, key);
      this.core.routing.transmit(peer, msg);
    }
  }

  private handleRoster(senderId: string, msg: RosterMsg): void {
    this.rosters.set(senderId, msg.peers);
    if (senderId === this.core.upstream) {
      this.core.routes.setCosts(msg.cost);
      this.reevaluateRoutes();
      this.notifyWanted();
    } else this.sendRosters();
  }

  /** Re-weigh every sibling link against the relay (after an RTT sample or
   *  a new roster); a flipped choice moves subscriptions and link state. */
  reevaluateRoutes(only?: string): void {
    const up = this.core.upstream;
    if (!up) return;
    let changed = false;
    for (const peer of only ? [only] : [...this.core.links.keys()]) {
      if (peer === up || !this.core.routes.isSibling(peer)) continue;
      if (
        this.core.routes.evaluate(
          peer,
          this.core.timing.clockRtt(peer),
          this.core.timing.clockRtt(up)
        )
      )
        changed = true;
    }
    if (!changed) return;
    this.core.subs.reconcileInterests();
    this.announceLinks();
    this.core.notifyStatus();
  }

  /** Server: we passed messages or lossy values from `a` on to `b`; two of our own
   *  participants streaming through us may be worth a direct link. */
  noteRelay(a: string, b: string): void {
    if (!this.core.pairs || a === b) return;
    if (a === this.core.id || b === this.core.id) return;
    if (
      participantServer(a) !== this.core.id ||
      participantServer(b) !== this.core.id
    )
      return;
    if (this.core.pairs.noteRelay(a, b)) this.sendRosters();
  }

  /** Tab: we exchanged traffic with `peer` (any path), which keeps a
   *  sibling link from going idle. */
  noteSiblingTraffic(peer: string): void {
    if (this.core.routes.isSibling(peer)) this.core.routes.noteTraffic(peer);
  }

  /** Who we may link to directly: what our server reported. */
  wanted(): string[] {
    const up = this.core.upstream;
    return up ? (this.rosters.get(up) ?? []) : [];
  }

  private notifyWanted(): void {
    const peers = this.wanted();
    for (const cb of [...this.wantedObservers]) cb(peers);
  }

  /** Pass link-setup data toward `msg.to`. Only the participant itself or its
   *  own server vouches for `from`; our own server is trusted to have checked. */
  private routeSignal(msg: SignalMsg, senderId?: string): void {
    if (senderId !== undefined) {
      const vouched =
        senderId === msg.from ||
        senderId === participantServer(msg.from) ||
        senderId === this.core.upstream;
      if (!vouched) return;
    }
    if (msg.to === this.core.id) {
      for (const cb of [...this.signalObservers]) cb(msg.from, msg.data);
      return;
    }
    const hop = this.core.routing.nextHop(msg.to, senderId);
    if (hop) this.core.routing.transmit(hop, msg);
  }

  /** A link came up: tell the peer what it may do here. Our subscriptions
   *  reach it once it has told us the same (handleGrants); the snapshot that
   *  answers each reconciles whatever changed while the link was down, so
   *  callers subscribe once and keep their handle. */
  onPeerConnected(peerId: string, link: PeerLink): void {
    // First on the link, before anything else: which protocol and models we
    // speak. The link is used once the other side's version message matches.
    this.incompatible.delete(peerId);
    this.opening.set(peerId, link);
    const mine: VersionMsg = {
      t: 'version',
      protocol: MESH_PROTOCOL,
      models: this.core.modelsHash,
      key: this.core.signer.keys.public,
    };
    link.send(mine);
    const early = this.earlyVersion.get(peerId);
    if (early) {
      this.earlyVersion.delete(peerId);
      this.handleVersion(peerId, early);
    }
  }

  /** The other side's version message: open the link if it speaks our versions, else
   *  keep it unused and report it. */
  private handleVersion(peerId: string, msg: VersionMsg): void {
    const link = this.opening.get(peerId);
    if (!link) {
      // Before the transport told us about the link (or on one already
      // open, which a well-behaved peer never does): keep it for then.
      if (!this.core.links.has(peerId)) this.earlyVersion.set(peerId, msg);
      return;
    }
    this.opening.delete(peerId);
    const theirs = { protocol: msg.protocol, models: String(msg.models) };
    if (
      theirs.protocol !== MESH_PROTOCOL ||
      theirs.models !== this.core.modelsHash
    ) {
      this.refuseLink(peerId, {
        id: peerId,
        reason: theirs.protocol !== MESH_PROTOCOL ? 'protocol' : 'models',
        theirs,
      });
      return;
    }
    this.core.keyRing.show(peerId, msg.key);
    this.openLink(peerId, link);
  }

  private refuseLink(peerId: string, why: MeshIncompatible): void {
    this.opening.delete(peerId);
    this.incompatible.set(peerId, why);
    console.warn(
      `[mesh] not talking to ${peerId}: ${why.reason} version differs` +
        (why.theirs
          ? ` (theirs ${why.theirs.protocol}/${why.theirs.models}, ours ${MESH_PROTOCOL}/${this.core.modelsHash})`
          : ' (it sent no version message)')
    );
    this.core.notifyStatus();
  }

  /** Say so when `peer` shows another key than our grants for it name: what it
   *  writes here will be refused. */
  private warnOtherKey(peer: string): void {
    const key = this.core.keyRing.shownBy(peer);
    const named = this.core.keyBook.namedKeys(peer);
    if (named.length && !named.includes(key ?? ''))
      console.warn(
        `[mesh] ${peer} shows another key than its grants name: its writes are refused (a server keeps its key pair in identity.keys)`
      );
  }

  private openLink(peerId: string, link: PeerLink): void {
    this.core.links.set(peerId, link);
    this.core.granting.batchGrants(() => this.core.keyBook.pinKeys());
    this.warnOtherKey(peerId);
    this.core.timing.startClockSync(peerId);
    this.core.keyBook.keysSent.delete(peerId);
    if (this.core.homes.isOwnParticipant(peerId))
      this.core.keyBook.stateKey(peerId);
    this.core.keyBook.sendKeys();
    this.core.granting.deliverGrants(peerId);
    this.rosterSent.delete(peerId);
    this.sendRosters();
    this.announceLinks();
    this.core.subs.reconcileInterests();
    this.linkChanged(peerId);
    this.core.mailing.mailLink(peerId, true);
    this.core.blobService.peerLinked(peerId);
    this.core.notifyStatus();
  }

  /** The link to `peer` came up or dropped: the shares it is the home of
   *  say so (ShareDoc.link). Nothing else about a share changes: a link
   *  drop is not a grant loss. */
  private linkChanged(peer: string): void {
    if (this.core.upstream) return;
    for (const share of this.core.collection(SHARE_RTYPE).all())
      if (share.home === peer && share.holder === this.core.id)
        this.core.sharing.shareDue(share.id);
  }

  /** Tell our server which participants we get data from directly (see
   *  LinksMsg): a link with an ACTIVE subscription over it. A link alone
   *  isn't enough — if the subscription was refused, nothing flows over it,
   *  and our server must keep relaying. */
  announceLinks(): void {
    const server = this.core.upstream;
    if (!server || !this.core.links.has(server)) return;
    const peers = new Set<string>();
    for (const s of this.core.subs.outSubs.values())
      if (
        s.peer !== server &&
        s.status === 'active' &&
        this.core.links.has(s.peer)
      )
        peers.add(s.peer);
    const msg: LinksMsg = { t: 'links', peers: [...peers].sort() };
    const keep = this.core.routes.kept();
    if (keep.length) msg.keep = keep;
    const key = JSON.stringify(msg);
    if (key === this.linksSent) return;
    this.linksSent = key;
    this.core.routing.transmit(server, msg);
  }

  onPeerDisconnected(peerId: string): void {
    this.opening.delete(peerId);
    this.earlyVersion.delete(peerId);
    if (this.incompatible.delete(peerId)) this.core.notifyStatus();
    if (!this.core.links.has(peerId)) return; // never opened: nothing to undo
    this.core.links.delete(peerId);
    this.core.unitLegs.hiddenTold.delete(peerId);
    this.core.endings.sentOnce.delete(peerId);
    this.core.shapes.forget(peerId);
    for (const s of this.core.serving.inSubs.get(peerId) ?? [])
      this.core.repair.ended(s.subId);
    this.core.serving.inSubs.delete(peerId);
    this.core.serving.pendingIn.delete(peerId);
    this.directLinks.delete(peerId);
    this.core.pairs?.forget(peerId);
    this.core.routes.drop(peerId);
    this.rosterSent.delete(peerId);
    // Our server again (a new link): it has heard nothing from us yet.
    if (peerId === this.core.upstream) this.linksSent = '';
    if (this.rosters.delete(peerId) && peerId === this.core.upstream)
      this.notifyWanted();
    this.sendRosters();
    this.core.timing.stopClockSync(peerId);
    this.core.blobService.peerGone(peerId);
    for (const leg of [...this.core.subs.outSubs.values()])
      if (leg.peer === peerId) this.core.subs.dropLeg(leg, false);
    this.core.endings.writersGone(peerId);
    if (isClientParticipant(peerId))
      this.core.caches.forgetShortLivedHome(peerId);
    // What it granted us stays known (the next delivery replaces it): a space
    // someone shared with us is still theirs to decide while they are away —
    // read-only, not ours.
    this.announceLinks();
    this.core.subs.reconcileInterests();
    this.linkChanged(peerId);
    this.core.mailing.mailLink(peerId, false);
    this.core.notifyStatus();
  }

  /** A binary frame: bytes of a blob, or a document's values (shapes.ts). */
  onFrame(senderId: string, bytes: Uint8Array): void {
    const frame = decodeFrame(bytes);
    if (frame?.header.t !== 'op')
      return this.core.blobService.handleFrame(senderId, bytes);
    this.onValues(senderId, () =>
      [this.core.shapes.decode(senderId, frame) ?? []].flat()
    );
  }

  onValues(senderId: string, read: () => OpEnvelope[]): void {
    let msgs: OpEnvelope[];
    try {
      msgs = read();
    } catch (e) {
      console.warn(`[mesh] dropped a frame from ${senderId}: ${errMsg(e)}`);
      return;
    }
    for (const msg of msgs) this.onMessage(senderId, msg);
  }

  onMessage(senderId: string, msg: MeshMessage): void {
    if (msg.t === 'version') return this.handleVersion(senderId, msg);
    if (!this.core.links.has(senderId)) {
      // A peer that talks before its version message speaks an older protocol.
      if (this.opening.has(senderId))
        this.refuseLink(senderId, { id: senderId, reason: 'protocol' });
      return;
    }
    if (!soundStamps(msg)) {
      console.warn(`[mesh] dropped a malformed '${msg.t}' from ${senderId}`);
      return;
    }
    switch (msg.t) {
      case 'shape':
        return this.onValues(senderId, () =>
          this.core.shapes.learn(senderId, msg)
        );
      case 'blob_get':
        return this.core.blobService.handleGet(senderId, msg);
      case 'blob_err':
        return this.core.blobService.handleErr(senderId, msg);
      case 'blob_more':
        return this.core.blobService.handleMore(senderId, msg);
      case 'blob_cancel':
        return this.core.blobService.handleCancel(senderId, msg);
      case 'links':
        this.directLinks.set(senderId, new Set(msg.peers));
        if (
          this.core.homes.isOwnParticipant(senderId) &&
          this.core.pairs?.setKept(senderId, msg.keep)
        )
          this.sendRosters();
        return;
      case 'grants':
        return this.core.granting.handleGrants(senderId, msg.grants);
      case 'keys':
        return this.core.keyBook.handleKeys(msg.keys);
      case 'roster':
        return this.handleRoster(senderId, msg);
      case 'signal':
        return this.routeSignal(msg, senderId);
      case 'sub_wait': {
        const leg = this.core.subs.outSubs.get(msg.subId);
        if (leg?.peer === senderId && leg.status === 'pending') {
          clearTimeout(leg.timer);
          leg.status = 'waiting';
        }
        if (leg?.peer === senderId) {
          leg.loading = msg.loading;
          if (!msg.loading) this.core.unitLegs.unitGone(leg);
        }
        return;
      }
      case 'op':
        if (this.isDirect(msg)) this.noteSiblingTraffic(msg.origin);
        this.core.blobService.noteIngress(senderId, msg);
        return this.core.incoming.handleOp(senderId, msg);
      case 'tx':
        this.core.blobService.noteIngress(senderId, msg);
        return this.core.incoming.handleTx(senderId, msg.ops);
      case 'above':
        if (this.core.routes.isSibling(senderId)) return;
        return this.core.unitLegs.handleAbove(senderId, msg);
      case 'drop':
        if (this.core.routes.isSibling(senderId)) return;
        return this.core.caches.handleDrop(senderId, msg);
      case 'gone':
        if (this.core.routes.isSibling(senderId)) return;
        return this.core.endings.handleGone(senderId, msg);
      case 'sub':
        return this.core.serving.handleSub(senderId, msg);
      case 'sum':
        if (this.core.routes.isSibling(senderId)) return;
        return this.core.repair.onSum(senderId, msg);
      case 'sums':
        return this.core.repair.onSums(senderId, msg);
      case 'sum_ask':
        return this.core.repair.offer(senderId, msg.subId, msg.except);
      case 'sub_ok':
        this.core.blobService.noteIngress(senderId, msg);
        return this.core.subs.handleSubOk(senderId, msg);
      case 'sub_err': {
        const leg = this.core.subs.outSubs.get(msg.subId);
        if (leg?.peer !== senderId) return;
        this.core.subs.dropLeg(leg, false);
        if (leg.interest.request.unit)
          this.core.unitLegs.unitAnswered(leg.interest, new Error(msg.reason));
        // The next read asks again.
        if (leg.interest.auto && !leg.interest.legs.size) leg.interest.end();
        return;
      }
      case 'unsub': {
        const list = this.core.serving.inSubs.get(senderId);
        if (list)
          this.core.serving.inSubs.set(
            senderId,
            list.filter((s) => s.subId !== msg.subId)
          );
        const waiting = this.core.serving.pendingIn.get(senderId);
        if (waiting)
          this.core.serving.pendingIn.set(
            senderId,
            waiting.filter((s) => s.subId !== msg.subId)
          );
        return;
      }
      case 'ack':
        if (this.core.routes.isSibling(senderId)) return;
        return this.core.acks.handleAck(senderId, msg);
      case 'mail':
        return this.core.mailing.handleMail(senderId, msg);
      case 'ping':
        // Answer immediately — any handling delay inflates the rtt estimate.
        return this.core.routing.sendTo(senderId, {
          t: 'pong',
          seq: msg.seq,
          tSent: msg.tSent,
          tRemote: this.core.now(),
        });
      case 'pong':
        return this.core.timing.handlePong(senderId, msg);
    }
  }

  //
  // Decided (user, 2026-12-25): a direct link between two tabs of one server
  // carries what isn't a document (lossy layers, blobs), and the
  // frames of a stream: writes to a document on a lossy channel that both
  // have. Documents and mail keep going through the server. Both ends enforce it.

  /** May `env` take a sibling link? */
  isDirect(env: OpEnvelope): boolean {
    return (
      this.core.channels.get(env.ch)?.transport === 'lossy' &&
      (env.op === 'layer' || this.isValue(env))
    );
  }

  /** Is it a write of values (not a place, a removal, a verdict asked for)? */
  isValue(env: OpEnvelope): boolean {
    return (
      !env.ack &&
      !env.state &&
      (env.op === 'upsert' || env.op === 'patch' || env.op === 'fields')
    );
  }

  /** What of `msg` may go to a sibling, or null for nothing. */
  directOnly(msg: MeshMessage): MeshMessage | null {
    switch (msg.t) {
      case 'op':
        return this.isDirect(msg) ? msg : null;
      case 'tx': {
        const ops = msg.ops.filter((e) => this.isDirect(e));
        if (!ops.length) return null;
        return ops.length === msg.ops.length ? msg : { ...msg, ops };
      }
      case 'sub_ok':
        // The subscription itself (its layers) stands;
        // its documents come from the server, and so does any claim that a
        // snapshot is complete.
        return { ...msg, docs: [], tombstones: [], complete: [] };
      case 'drop':
      case 'gone':
      case 'ack':
      case 'sum':
      case 'sums':
      case 'sum_ask':
        return null;
      default:
        return msg;
    }
  }

  /** May this op from a sibling be handled at all? Its own (a tab passes
   *  nothing on), and no news of a document. */
  siblingOpOk(senderId: string, env: OpEnvelope): boolean {
    return (
      env.origin === senderId &&
      this.isDirect(env) &&
      !!this.core.collections.get(env.rtype)?.replica.has(env.id)
    );
  }
}
