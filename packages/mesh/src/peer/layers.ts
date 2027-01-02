import type { Collection, LocalWrite, WriteHandle } from '../collection.js';
import {
  deepEqual,
  type FieldWrite,
  fieldWrites,
  flattenToLeaves,
  getPath,
  hasPath,
  pathAtOrAbove,
  setPath,
} from '../paths.js';
import {
  type AppliedChange,
  type DocState,
  docWrites,
  type LayerValue,
  type LayerWrite,
} from '../replica.js';
import { compareHLC, type HLC } from '../sync.js';
import type { GoneMsg, OpEnvelope, SnapshotDoc } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection, OutSub } from './types.js';
import {
  cameFrom,
  done,
  errMsg,
  isFieldWrites,
  isObject,
  newest,
} from './util.js';

/** Values that are not saved: writing them, and passing them on with their documents. */
export class Layering {
  constructor(private readonly core: Core) {}

  //
  // Values on a channel above the one a document is based on (channels.ts).
  // They are no part of what a home decides: whoever may write the channel
  // does, the last write counts, and nobody answers. They reach the other
  // peers the way documents do: to who subscribes, and toward the home.
  //
  // What lives only as long as its writer (`endsWithWriter`) is kept with the
  // peer it came from (`via`). When the link to that one drops, it goes, here
  // and wherever this peer passed it on (GoneMsg). Its writer, and a peer on
  // the writer's side of the broken link, keep it whatever a snapshot says
  // (outlives) and send it again (sendAgain).

  /** Is the document on this peer only? */
  isLocal(col: AnyCollection, id: string): boolean {
    const base = col.replica.baseOf(id);
    return base !== undefined && !!this.core.channels.get(base)?.local;
  }

  /** Writes that open their document on a lossy channel: sent reliably, as
   *  what follows rests on them. */
  readonly firm = new WeakSet<OpEnvelope>();

  /** May `env` get lost on the way? Values only, and not that one is gone. */
  isLossy(env: OpEnvelope): boolean {
    if (this.core.channels.get(env.ch)?.transport !== 'lossy') return false;
    if (!env.v || this.firm.has(env)) return false;
    if (env.op === 'layer' || env.op === 'fields')
      return !(env.data as FieldWrite[]).some((w) => w.gone);
    return this.core.linking.isValue(env);
  }

  /** A local write to a layer. */
  writeLayer(col: AnyCollection, w: LocalWrite): WriteHandle {
    const { id, channel } = w;
    let writes: LayerWrite[];
    if (w.op === 'fields') writes = w.data as FieldWrite[];
    else if (w.path) writes = [{ path: w.path, value: w.data }];
    else if (!isObject(w.data))
      return done({
        status: 'rejected',
        reason: `malformed: ${col.rtype} '${id}' is to be an object`,
      });
    else if (w.op === 'upsert' && col.cfg.unit === 'document')
      writes = [{ path: '', value: { ...w.data, id } }];
    else writes = docWrites(w.data);
    const local = this.core.channels.get(channel)!.local;
    const decider = this.core.homes.deciderFor(col, id);
    if (
      !local &&
      decider !== 'self' &&
      !this.core.access.grantorOfWrite(decider, col.rtype, id, channel)
    )
      return done({ status: 'rejected', reason: 'denied' });
    try {
      writes = this.checkLayer(col, id, channel, writes, this.core.id);
    } catch (e) {
      return done({ status: 'rejected', reason: errMsg(e) });
    }
    this.putLayer(col, id, channel, writes);
    return done({ status: 'unguarded' });
  }

  /** Check a write to a layer: what the document would be with it, without the
   *  layers above. Returns what to write, corrected if need be; throws to
   *  refuse. Nothing is committed by it, so its `afterCommit` is never
   *  called. */
  private checkLayer(
    col: AnyCollection,
    id: string,
    channel: string,
    writes: LayerWrite[],
    origin: string
  ): LayerWrite[] {
    if (!col.cfg.validate || !this.core.channels.get(channel)!.validated)
      return writes;
    const sets = writes.filter((w) => !w.gone);
    if (!sets.length) return writes;
    const prev = col.replica.upTo(id, channel);
    let next: unknown = prev;
    for (const w of sets) next = setPath(next, w.path, w.value);
    if (!isObject(next))
      throw new Error(`malformed: ${col.rtype} '${id}' is to be an object`);
    const checked = col.validateDoc(next, origin, prev, {
      channel,
      parent: col.replica.placeOf(id)?.parent,
      decides: false,
      store: this.core.replicaView,
      afterCommit: () => {},
    });
    if (!isObject(checked))
      throw new Error(
        `malformed: the check of ${col.rtype} '${id}' returned no object`
      );
    if (deepEqual(checked, next)) return writes;
    const v = writes.some((w) => w.v) ? newest(writes) : undefined;
    const covered = (path: string): boolean =>
      sets.some((w) => pathAtOrAbove(w.path, path));
    return [
      ...writes.map((w) =>
        w.gone || !hasPath(checked, w.path)
          ? { path: w.path, gone: true as const, v: w.v }
          : { ...w, value: getPath(checked, w.path) }
      ),
      ...fieldWrites(next, checked)
        .filter((w) => !covered(w.path))
        .map((w) => ({ ...w, v })),
    ];
  }

  /** Write values of this peer's own to a layer, and send them. */
  putLayer(
    col: AnyCollection,
    id: string,
    channel: string,
    writes: LayerWrite[],
    /** Applied here already. */
    applied?: HLC
  ): void {
    if (!writes.length) return;
    const v = applied ?? this.core.clock.tick();
    if (
      !applied &&
      !col.applyLayer(id, channel, writes, v, { origin: this.core.id }) &&
      !writes.some((w) => w.gone)
    )
      return;
    if (!this.core.channels.get(channel)!.local)
      this.core.routing.fanout(
        col,
        this.layerEnv(col, id, channel, writes, v, this.core.id),
        undefined,
        this.core.homes.deciderFor(col, id)
      );
    this.core.endings.startBeat();
  }

  layerEnv(
    col: AnyCollection,
    id: string,
    ch: string,
    data: LayerWrite[],
    v: HLC,
    origin: string
  ): OpEnvelope {
    return { t: 'op', rtype: col.rtype, op: 'layer', id, data, v, origin, ch };
  }

  /** The peer a write to a layer came from. */
  private readonly layerVia = new WeakMap<OpEnvelope, string>();

  applyLayerEnv(
    col: AnyCollection,
    env: OpEnvelope
  ): AppliedChange<Record<string, unknown>> | null {
    return col.applyLayer(env.id, env.ch, env.data as LayerWrite[], env.v!, {
      origin: env.origin,
      via: this.layerVia.get(env),
    });
  }

  /** A write to a layer arrived. */
  handleLayer(senderId: string, env: OpEnvelope, col: AnyCollection): void {
    if (!isFieldWrites(env.data) || this.isLocal(col, env.id)) return;
    const arrived = env;
    if (!this.core.keyBook.isProven(senderId, env)) {
      if (
        cameFrom(senderId, env) &&
        !this.isLossy(env) &&
        col.replica.has(env.id)
      )
        this.answerLayer(senderId, env, col);
      return;
    }
    if (!col.replica.has(env.id)) {
      // Gone, or hidden by a removal that waits for its answer: the values
      // wait with it.
      if (!env.v || !this.core.incoming.admitOp(senderId, env, col, true))
        return;
      this.layerVia.set(env, senderId);
      this.core.removals.noteUnder(env);
      this.applyLayerEnv(col, env);
      // Its home may well have the document.
      const hop = this.core.homes.hopToward(
        this.core.homes.deciderFor(col, env.id),
        senderId
      );
      if (hop && cameFrom(senderId, env)) {
        this.core.routing.towardDecider.set(env, hop);
        if (arrived.sig)
          this.core.incoming.passAsSent(senderId, col, env, arrived);
        this.core.routing.deliver(env, new Set([hop]));
      }
      return;
    }
    if (!this.core.incoming.admitOp(senderId, env, col)) {
      if (cameFrom(senderId, env) && !this.isLossy(env))
        this.answerLayer(senderId, env, col);
      return;
    }
    let writes = env.data as LayerWrite[];
    if (col.cfg.clockFields)
      writes = this.core.timing.localizeClocks(
        col,
        undefined,
        writes,
        senderId,
        env.skew
      ) as LayerWrite[];
    for (const v of [env.v!, ...writes.map((w) => w.v)])
      if (v) this.core.clock.observe(v);
    try {
      writes = this.checkLayer(col, env.id, env.ch, writes, env.origin);
    } catch {
      if (cameFrom(senderId, env) && !this.isLossy(env))
        this.answerLayer(senderId, env, col);
      return;
    }
    env = { ...env, data: writes };
    if (arrived.sig) this.core.incoming.passAsSent(senderId, col, env, arrived);
    this.layerVia.set(env, senderId);
    const change = this.applyLayerEnv(col, env);
    if (!change) return;
    this.core.endings.startBeat();
    this.core.routing.relay(
      col,
      env,
      senderId,
      undefined,
      this.core.homes.deciderFor(col, env.id)
    );
  }

  /** `peer`'s write to a layer was refused, while it shows it: tell it what
   *  stands there. */
  private answerLayer(peer: string, env: OpEnvelope, col: AnyCollection): void {
    const stack = col.replica.layersOf(env.id).get(env.ch);
    const writes = (env.data as LayerWrite[]).map(({ path }): LayerWrite => {
      const e = stack?.get(path);
      return e &&
        !e.gone &&
        this.core.access.readable(peer, col.rtype, env.id, env.ch)
        ? { path, value: e.value }
        : { path, gone: true };
    });
    this.core.clock.observe(env.v!);
    this.core.routing.sendTo(
      peer,
      this.layerEnv(
        col,
        env.id,
        env.ch,
        writes,
        this.core.clock.tick(),
        this.core.id
      )
    );
  }

  /** A write to a held document on a lossy channel arrived: the newest
   *  counts, and nothing is answered. */
  handleFrame(senderId: string, env: OpEnvelope, col: AnyCollection): void {
    if (env.op === 'fields' && !isFieldWrites(env.data)) return;
    if (env.op === 'upsert' && !env.path && !isObject(env.data)) return;
    if (this.isLocal(col, env.id) || !this.core.keyBook.isProven(senderId, env))
      return;
    if (!this.core.incoming.admitOp(senderId, env, col)) return;
    const arrived = env;
    if (col.cfg.clockFields)
      env = {
        ...env,
        data: this.core.timing.localizeClocks(
          col,
          env.path,
          env.data,
          senderId,
          env.skew
        ),
      };
    this.core.clock.observe(env.v!);
    if (this.core.channels.get(env.ch)!.validated)
      try {
        const checked = this.core.writes.checkWrite(
          col,
          env.op,
          env.id,
          env.path,
          env.data,
          env.origin,
          {
            doc: col.replica.raw(env.id),
            channel: env.ch,
            parent: col.replica.placeOf(env.id)?.parent,
            decides: false,
            store: this.core.replicaView,
            afterCommit: () => {},
          }
        );
        if (checked?.corrected)
          env = {
            ...env,
            op: 'upsert',
            path: undefined,
            data: checked.data,
            at: env.at ?? col.replica.placeOf(env.id),
          };
      } catch {
        return;
      }
    const change = col.applyOp(env.op, env.id, env.path, env.data, env.v!, {
      origin: env.origin,
      channel: env.ch,
      via: senderId,
      by: env.by,
    });
    if (!change) return;
    this.core.endings.startBeat();
    if (arrived.sig) this.core.incoming.passAsSent(senderId, col, env, arrived);
    this.core.routing.relay(
      col,
      env,
      senderId,
      undefined,
      this.core.homes.deciderFor(col, env.id)
    );
  }

  /** This peer's own previews that the commit `w` lands on. */
  ownPreviews(
    col: AnyCollection,
    w: LocalWrite
  ): { ch: string; path: string; v: HLC }[] {
    if (!this.core.channels.get(w.channel)?.persisted || w.hydrateV) return [];
    if (w.op !== 'upsert' && w.op !== 'patch' && w.op !== 'fields') return [];
    const layers = col.replica.layersOf(w.id);
    if (!layers.size) return [];
    const paths =
      w.op === 'fields'
        ? (w.data as FieldWrite[]).map((f) => f.path)
        : w.path
          ? [w.path]
          : w.op === 'patch'
            ? flattenToLeaves(w.data).map(([p]) => p)
            : [''];
    return this.ownValues(layers).filter(({ path }) =>
      paths.some((p) => pathAtOrAbove(p, path) || pathAtOrAbove(path, p))
    );
  }

  private ownValues(
    layers: ReadonlyMap<string, ReadonlyMap<string, LayerValue>>
  ): { ch: string; path: string; v: HLC }[] {
    return [...layers].flatMap(([ch, l]) =>
      this.core.channels.get(ch)?.clearedByBase
        ? [...l].flatMap(([path, e]) =>
            e.via === undefined && !e.gone ? [{ ch, path, v: e.v }] : []
          )
        : []
    );
  }

  /** End these previews of ours, unless there is a newer one in the place. */
  endPreviews(
    col: AnyCollection,
    id: string,
    ends: { ch: string; path: string; v: HLC }[]
  ): void {
    if (!col.replica.has(id)) return;
    const layers = col.replica.layersOf(id);
    const by = new Map<string, LayerWrite[]>();
    for (const { ch, path, v } of ends) {
      const e = layers.get(ch)?.get(path);
      if (e && compareHLC(e.v, v) > 0) continue;
      const list = by.get(ch);
      if (list) list.push({ path, gone: true });
      else by.set(ch, [{ path, gone: true }]);
    }
    for (const [ch, writes] of by) this.putLayer(col, id, ch, writes);
  }

  /** PeerCore: see Collection.cancelPreview. */
  cancelPreview(c: Collection<any>, id: string, path: string): void {
    const col = c as AnyCollection;
    const base = col.replica.baseOf(id);
    if (base === undefined) return;
    const mine = col.replica.creatorOf(id);
    if (
      path === '' &&
      this.core.channels.get(base)!.clearedByBase &&
      mine?.by === this.core.id
    ) {
      col.remove(id);
      return;
    }
    this.endPreviews(
      col,
      id,
      this.ownValues(col.replica.layersOf(id)).filter((e) =>
        pathAtOrAbove(path, e.path)
      )
    );
  }

  /** The layers of a document as `peer` may have them, for a snapshot. */
  layersFor(
    peer: string,
    col: AnyCollection,
    id: string,
    wants: (ch: string) => boolean
  ): Record<string, LayerWrite[]> | undefined {
    const out: Record<string, LayerWrite[]> = {};
    for (const [ch, l] of col.replica.layersOf(id)) {
      if (this.core.channels.get(ch)!.local || !wants(ch)) continue;
      if (!this.core.access.readable(peer, col.rtype, id, ch)) continue;
      out[ch] = [...l].map(([path, e]) =>
        e.gone ? { path, gone: true, v: e.v } : { path, value: e.value, v: e.v }
      );
    }
    return Object.keys(out).length ? out : undefined;
  }

  /** Send `peer` the layers of a document it is being sent. */
  sendLayers(col: AnyCollection, id: string, peer: string): void {
    const subs = this.core.serving.inSubs.get(peer) ?? [];
    const layers = this.layersFor(peer, col, id, (ch) =>
      subs.some((s) => this.core.routing.channelOk(s.sub, ch))
    );
    for (const [ch, writes] of Object.entries(layers ?? {})) {
      const env = this.layerEnv(
        col,
        id,
        ch,
        writes,
        newest(writes),
        this.core.id
      );
      this.firm.add(env);
      this.core.routing.deliver(env, new Set([peer]));
    }
  }

  /** A document with layers was written whole. Which of them that write came
   *  after, or replaced as part of the document, isn't the same everywhere:
   *  who has it gets them as they are here. */
  layersAfter(col: AnyCollection, id: string): void {
    if (this.core.upstream || !col.replica.layersOf(id).size) return;
    for (const peer of this.core.routing.holders(col, id))
      this.sendLayers(col, id, peer);
  }

  /** `peer`'s write to `id` was refused: until it heard, it may have cleared
   *  layers, or let go of them with the document. */
  layersAgain(col: AnyCollection, id: string, peer: string): void {
    if (this.core.upstream || !col.replica.layersOf(id).size) return;
    if (this.core.routing.holders(col, id).includes(peer))
      this.sendLayers(col, id, peer);
  }

  /** The removal `env` is older than the document, which was created again:
   *  its layers from before go. */
  layersBefore(
    from: string,
    col: AnyCollection,
    env: OpEnvelope,
    recipients: string[] | undefined
  ): void {
    if (!col.replica.has(env.id)) return;
    this.removedBefore(col, env.id, env.v!, env.origin);
    this.core.routing.relay(
      col,
      { ...env, ack: undefined },
      from,
      recipients,
      undefined
    );
  }

  /** The home took a removal of `id`, which is here again by now: those we
   *  serve it to let go of its layers from before, too. */
  removedAt(col: AnyCollection, id: string, v: HLC, origin: string): void {
    if (!col.replica.has(id)) return;
    this.removedBefore(col, id, v, origin);
    if (this.core.upstream) return;
    this.core.routing.deliver(
      this.core.routing.snapshotEnv(col, 'remove', id, undefined, v, origin),
      new Set(this.core.routing.holders(col, id))
    );
  }

  private removedBefore(
    col: AnyCollection,
    id: string,
    v: HLC,
    origin: string
  ): void {
    for (const change of col.replica.removedBefore(id, v, { origin }))
      this.core.sets.notifyLater(() => col.notify(change));
  }

  /** The layers that came with a document in a snapshot: they apply like any
   *  write; where it is complete, what we have from there beside them goes. */
  takeLayers(
    senderId: string,
    col: AnyCollection,
    d: SnapshotDoc,
    leg: OutSub,
    complete: boolean
  ): void {
    const got = isObject(d.layers) ? d.layers : {};
    if (!col.replica.has(d.id)) return;
    if (complete)
      for (const [ch, l] of col.replica.layersOf(d.id))
        if (
          !this.core.channels.get(ch)!.local &&
          this.core.routing.channelOk(leg.sub, ch)
        )
          this.core.endings.layerOnce(
            col,
            d.id,
            ch,
            l,
            got[ch] ?? [],
            senderId
          );
    const unsent = this.core.endings.unsent.get(col)?.get(d.id);
    for (const [ch, sent] of Object.entries(got)) {
      const props = this.core.channels.get(ch);
      if (!props || props.local || !col.order.has(ch) || !sent.length) continue;
      let writes = this.core.timing.localizeClocks(
        col,
        undefined,
        sent,
        senderId
      ) as LayerWrite[];
      if (writes.some((w) => !w.v)) continue;
      try {
        writes = this.checkLayer(col, d.id, ch, writes, senderId);
      } catch {
        continue; // as a document that fails its check
      }
      const v = newest(writes);
      const meta = { origin: senderId, via: senderId, asIs: complete };
      // Where it answers for the document, its values stand in place of ours,
      // but for those it hasn't heard of.
      if (complete)
        col.replica.dropLayers(
          d.id,
          (c, e, path) =>
            c === ch &&
            e.at < leg.since &&
            !unsent?.get(ch)?.has(path) &&
            writes.some(
              (w) =>
                (pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)) &&
                compareHLC(e.v, w.v!) !== 0
            ),
          meta
        );
      if (!col.applyLayer(d.id, ch, writes, v, meta)) continue;
      const env = this.layerEnv(col, d.id, ch, writes, v, senderId);
      this.firm.add(env);
      this.core.routing.relay(
        col,
        env,
        senderId,
        undefined,
        this.core.homes.deciderFor(col, d.id)
      );
    }
    if (!complete) return;
    const drop: GoneMsg['layers'] = [];
    for (const [ch, l] of col.replica.layersOf(d.id)) {
      const props = this.core.channels.get(ch)!;
      if (props.local || !this.core.routing.channelOk(leg.sub, ch)) continue;
      const paths = [...l].flatMap(([path, e]) =>
        e.at >= leg.since ||
        unsent?.get(ch)?.has(path) ||
        got[ch]?.some(
          (w) => pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)
        )
          ? []
          : [{ path, v: e.v }]
      );
      if (paths.length) drop.push({ rtype: col.rtype, id: d.id, ch, paths });
    }
    this.core.endings.dropGone([], drop, senderId);
  }

  /** What a document that arrives from `from` is based on, as state. */
  baseFrom(
    col: AnyCollection,
    id: string,
    from: string,
    ch: string,
    by = from
  ): Pick<DocState<Record<string, unknown>>, 'base' | 'creator'> {
    if (this.core.channels.get(ch)?.persisted) return { base: ch };
    // Its save was undone: it is its creator's again, wherever that is.
    const had = col.replica.formerOf(id)?.creator ?? col.replica.creatorOf(id);
    const via =
      by === this.core.id ? undefined : had?.by === by ? had.via : from;
    return { base: ch, creator: { by, via, at: this.core.now() } };
  }
}
