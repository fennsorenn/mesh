import { pathAtOrAbove } from '../paths.js';
import type { Creator, LayerValue, LayerWrite } from '../replica.js';
import { compareHLC, type HLC } from '../sync.js';
import type { AckMsg, GoneMsg, OpEnvelope, SnapshotDoc } from '../wire.js';
import type { Core } from './core.js';
import type { AnyCollection } from './types.js';
import { fieldAt, newest } from './util.js';

/** What ends with its writer, what times out, and what a writer sends again. */
export class Endings {
  constructor(private readonly core: Core) {}

  /** Does this peer keep (col, id) although `peer`, who has everything there,
   *  hasn't got it: nobody else can know it, or it was lost there with a link
   *  between us and is sent again? */
  outlives(col: AnyCollection, id: string, peer: string): boolean {
    const base = col.replica.baseOf(id);
    if (base === undefined) return false;
    const props = this.core.channels.get(base)!;
    return (
      props.local ||
      (props.endsWithWriter && col.replica.creatorOf(id)?.via !== peer)
    );
  }

  /** The creator of a document that goes with it, or, once saved, went with
   *  it before. */
  private creatorThere(col: AnyCollection, id: string): Creator | undefined {
    const r = col.replica;
    const former = r.formerOf(id);
    const base = former?.base ?? r.baseOf(id);
    if (base === undefined || !this.core.channels.get(base)?.endsWithWriter)
      return undefined;
    return former?.creator ?? r.creatorOf(id);
  }

  /** The link to `peer` dropped. */
  writersGone(peer: string): void {
    // What came straight from another participant still reaches us through
    // our server, which says so if it doesn't.
    const other =
      this.core.upstream &&
      peer !== this.core.upstream &&
      this.core.links.has(this.core.upstream)
        ? this.core.upstream
        : undefined;
    const docs: GoneMsg['docs'] = [];
    const layers: GoneMsg['layers'] = [];
    for (const [rtype, col] of this.core.collections) {
      /** Is it lost? Else it is kept, as coming from who has it still. */
      const lost = (id: string, by: string): boolean => {
        const via =
          other ?? (by !== peer && this.core.links.has(by) ? by : undefined);
        if (via === undefined) return true;
        col.replica.revia(id, peer, via, by);
        return false;
      };
      for (const id of col.replica.ids()) {
        const c = this.creatorThere(col, id);
        if (c?.via === peer && lost(id, c.by))
          docs.push({ rtype, id, by: c.by });
      }
      for (const id of col.replica.layered())
        for (const [ch, l] of col.replica.layersOf(id)) {
          if (!this.core.channels.get(ch)!.endsWithWriter) continue;
          const paths = [...l].flatMap(([path, e]) =>
            e.via === peer && lost(id, e.v.n) ? [{ path, v: e.v }] : []
          );
          if (paths.length) layers.push({ rtype, id, ch, paths });
        }
    }
    for (const col of this.core.collections.values())
      col.replica.dropWaiting(
        (_id, ch, via) =>
          via === peer && !other && this.core.channels.get(ch)!.endsWithWriter
      );
    this.dropGone(docs, layers, peer);
  }

  /** `from` says that the writers of these are gone: believed of what came
   *  from it, and from our own server of everything we didn't write. */
  handleGone(from: string, msg: GoneMsg): void {
    if (!Array.isArray(msg.docs) || !Array.isArray(msg.layers)) return;
    const said = (via: string | undefined): boolean =>
      via !== undefined && (via === from || from === this.core.upstream);
    const docs = msg.docs.filter((d) => {
      const col = this.core.collections.get(d?.rtype);
      const c = col && this.creatorThere(col, d.id);
      return !!c && c.by === d.by && said(c.via);
    });
    const layers = msg.layers.flatMap((l) => {
      const r = this.core.collections.get(l?.rtype)?.replica;
      r?.dropWaiting(
        (id, ch, via, w) =>
          id === l.id &&
          ch === l.ch &&
          said(via) &&
          l.paths.some((p) => p.path === w.path && compareHLC(w.v!, p.v) <= 0)
      );
      const held = r?.layersOf(l.id).get(l.ch);
      if (!held || !this.core.channels.get(l.ch)?.endsWithWriter) return [];
      const paths = l.paths.filter(({ path, v }) => {
        const e = held.get(path);
        return !!e && said(e.via) && compareHLC(e.v, v) <= 0;
      });
      return paths.length ? [{ ...l, paths }] : [];
    });
    this.dropGone(docs, layers, from);
  }

  /** Let go of these, without a trace: their writers may send them again as
   *  they were. Who got them from us is told: our subscribers, and the home. */
  dropGone(
    docs: GoneMsg['docs'],
    layers: GoneMsg['layers'],
    from: string
  ): void {
    if (!docs.length && !layers.length) return;
    const out = new Map<string, GoneMsg>();
    const tell = (to: string | undefined): GoneMsg | undefined => {
      if (this.core.upstream || !to || to === from) return undefined;
      let m = out.get(to);
      if (!m) out.set(to, (m = { t: 'gone', docs: [], layers: [] }));
      return m;
    };
    const hop = (rtype: string, id: string): string | undefined => {
      const decider = this.core.homes.deciderFor(
        this.core.collections.get(rtype)!,
        id
      );
      return decider === 'self'
        ? undefined
        : this.core.homes.hopToward(decider, from);
    };
    for (const l of layers) {
      const col = this.core.collections.get(l.rtype)!;
      const to = this.core.routing
        .recipients(col, l.id, l.ch)
        .filter((p) => this.core.access.readable(p, l.rtype, l.id, l.ch));
      for (const p of new Set([...to, hop(l.rtype, l.id)]))
        tell(p)?.layers.push(l);
      const paths = new Set(l.paths.map((p) => p.path));
      for (const change of col.replica.dropLayers(
        l.id,
        (ch, _e, path) => ch === l.ch && paths.has(path),
        { origin: from }
      ))
        this.core.sets.notifyLater(() => col.notify(change));
    }
    // The subscribers hear of the documents like of any we stop holding.
    for (const d of docs) tell(hop(d.rtype, d.id))?.docs.push(d);
    docs = docs.filter((d) => {
      const col = this.core.collections.get(d.rtype)!;
      if (!col.isSaved(d.id)) return true;
      col.replica.forgetFormer(d.id);
      return false;
    });
    for (const [to, msg] of out) this.core.routing.transmit(to, msg);
    if (docs.length)
      this.core.caches.forgetDocs(docs, {
        expand: true,
        all: true,
        except: from,
        origin: from,
      });
  }

  /** What a snapshot lacks of what we wrote on channels that nobody answers
   *  for, to send again after it: document → channel → paths; '' is the
   *  document itself. */
  readonly unsent = new Map<
    AnyCollection,
    Map<string, Map<string, Set<string>>>
  >();
  /** What we sent again so, by who it went to. What it lacks still, it doesn't
   *  want: that goes. */
  readonly sentOnce = new Map<string, Set<string>>();

  private once(
    col: AnyCollection,
    id: string,
    ch: string,
    path: string,
    v: HLC,
    peer: string
  ): boolean {
    if (
      v.n === peer ||
      (v.n !== this.core.id && !this.core.homes.isOwnParticipant(v.n))
    )
      return false;
    let sent = this.sentOnce.get(peer);
    if (!sent) this.sentOnce.set(peer, (sent = new Set()));
    const key = JSON.stringify([id, ch, path, v.t, v.c, v.n]);
    if (sent.has(key)) return false;
    sent.add(key);
    let docs = this.unsent.get(col);
    if (!docs) this.unsent.set(col, (docs = new Map()));
    let chs = docs.get(id);
    if (!chs) docs.set(id, (chs = new Map()));
    let paths = chs.get(ch);
    if (!paths) chs.set(ch, (paths = new Set()));
    paths.add(path);
    return true;
  }

  /** `peer` doesn't have document `id`, or an older state of it (`has`). It
   *  isn't saved, and what is newer was written here: is it to be sent again? */
  sendOnce(
    col: AnyCollection,
    id: string,
    peer: string,
    has?: SnapshotDoc
  ): boolean {
    const v = col.replica.newestStamp(id);
    const c = col.replica.creatorOf(id);
    if (!v || !c || (!has && c.via === peer)) return false;
    if (has)
      for (const s of [has.v, has.at?.v, ...Object.values(has.paths ?? {})])
        if (s && compareHLC(v, s) <= 0) return false;
    return this.once(col, id, '', '', v, peer);
  }

  /** Which values of layer `held` `peer` hasn't heard of (`got`: what it has),
   *  or doesn't know to be cleared. */
  layerOnce(
    col: AnyCollection,
    id: string,
    ch: string,
    held: ReadonlyMap<string, LayerValue>,
    got: readonly LayerWrite[],
    peer: string
  ): void {
    for (const [path, e] of held) {
      if (e.via === peer) continue;
      const near = got.filter(
        (w) => pathAtOrAbove(w.path, path) || pathAtOrAbove(path, w.path)
      );
      if (
        e.gone ? !near.some((w) => !w.gone) : near.some((w) => w.path === path)
      )
        continue;
      // The document was written since, which clears it.
      const base =
        this.core.channels.get(ch)?.clearedByBase &&
        col.replica.effectiveStamp(id, path);
      if (base && compareHLC(e.v, base) <= 0) continue;
      this.once(col, id, ch, path, e.v, peer);
    }
  }

  /** `peer` is back: send it what it lost with the link, that is on its way
   *  to its home there. */
  sendAgain(peer: string, onlyUnsent = false): void {
    if (this.core.routes.isSibling(peer)) return;
    const to = new Set([peer]);
    const ours = (who: string) =>
      who === this.core.id || this.core.homes.isOwnParticipant(who);
    const send = (env: OpEnvelope): void => {
      if (!ours(env.origin)) return;
      this.core.routing.again.add(env);
      this.core.layering.firm.add(env);
      this.core.routing.towardDecider.set(env, peer);
      this.core.routing.deliver(env, to);
    };
    const due: { col: AnyCollection; id: string; depth: number }[] = [];
    for (const col of this.core.collections.values())
      for (const id of new Set([
        ...(onlyUnsent
          ? []
          : [
              ...col.replica.ids().filter((d) => this.outlives(col, d, peer)),
              ...col.replica.layered(),
            ]),
        ...(this.unsent.get(col)?.keys() ?? []),
      ])) {
        if (this.core.layering.isLocal(col, id)) continue;
        const decider = this.core.homes.deciderFor(col, id);
        if (decider === 'self' || this.core.homes.hopToward(decider) !== peer)
          continue;
        due.push({ col, id, depth: col.ancestorChain(id).length });
      }
    due.sort((a, b) => a.depth - b.depth);
    for (const { col, id } of due) {
      const r = col.replica;
      const c = r.creatorOf(id);
      const unsent = this.unsent.get(col)?.get(id);
      if (
        c &&
        (unsent?.has('') || (!onlyUnsent && this.outlives(col, id, peer)))
      ) {
        const doc = r.raw(id);
        send({
          ...this.core.routing.snapshotEnv(
            col,
            'upsert',
            id,
            doc,
            r.rootStamp(id)!,
            c.by
          ),
          at: r.placeOf(id),
        });
        for (const [p, v] of Object.entries(r.pathStampsOf(id) ?? {}))
          send(
            this.core.routing.snapshotEnv(
              col,
              'fields',
              id,
              fieldAt(doc, p),
              v,
              c.by
            )
          );
      }
      for (const [ch, l] of r.layersOf(id)) {
        const props = this.core.channels.get(ch)!;
        if (props.local) continue;
        const by = new Map<string, LayerWrite[]>();
        for (const [path, e] of l) {
          if (
            !unsent?.get(ch)?.has(path) &&
            (onlyUnsent || !props.endsWithWriter || e.via === peer || e.gone)
          )
            continue;
          const list = by.get(e.v.n) ?? [];
          list.push(
            e.gone
              ? { path, gone: true, v: e.v }
              : { path, value: e.value, v: e.v }
          );
          by.set(e.v.n, list);
        }
        for (const [writer, writes] of by)
          send(
            this.core.layering.layerEnv(
              col,
              id,
              ch,
              writes,
              newest(writes),
              writer
            )
          );
      }
    }
  }

  beat: ReturnType<typeof setInterval> | undefined;

  /** Something with a time limit may be held: watch it. */
  startBeat(): void {
    if (this.beat) return;
    if (!this.timed().next().value) return;
    const limits = [...this.core.channels.all()].flatMap(
      ([, p]) => p.timeoutMs ?? []
    );
    this.beat = setInterval(() => this.onBeat(), Math.min(...limits) / 6);
    (this.beat as { unref?: () => void }).unref?.();
  }

  /** What is held on channels with a time limit. */
  private *timed(): Generator<{
    col: AnyCollection;
    id: string;
    ch: string;
    limit: number;
    /** The values of a layer; none: the document itself. */
    layer?: ReadonlyMap<string, LayerValue>;
  }> {
    for (const col of this.core.collections.values()) {
      if (
        !col.order.names.some(
          (n) => this.core.channels.get(n)!.timeoutMs !== null
        )
      )
        continue;
      for (const id of col.replica.unsaved()) {
        const ch = col.baseOf(id);
        const limit = this.core.channels.get(ch)!.timeoutMs;
        if (limit !== null) yield { col, id, ch, limit };
      }
      for (const id of col.replica.layered())
        for (const [ch, layer] of col.replica.layersOf(id)) {
          const limit = this.core.channels.get(ch)!.timeoutMs;
          if (limit !== null && [...layer.values()].some((e) => !e.gone))
            yield { col, id, ch, limit, layer };
        }
    }
  }

  /** Renew what we wrote, and let go of what nobody has renewed. */
  onBeat(): void {
    const now = this.core.now();
    const all = [...this.timed()];
    if (!all.length) {
      clearInterval(this.beat);
      this.beat = undefined;
      return;
    }
    for (const { col, id, ch, limit, layer } of all) {
      const r = col.replica;
      if (!r.has(id)) continue;
      const due = (at: number): boolean => now - at >= limit / 3;
      const over = (at: number): boolean => now - at > limit;
      if (!layer) {
        const c = r.creatorOf(id)!;
        if (c.via === undefined) {
          if (!due(c.at)) continue;
          const v = this.core.clock.tick();
          const doc = r.renewBase(id, v);
          const env = {
            ...this.core.routing.snapshotEnv(
              col,
              'upsert',
              id,
              doc,
              v,
              this.core.id
            ),
            at: r.placeOf(id),
          };
          this.core.layering.firm.add(env);
          if (!this.core.layering.isLocal(col, id))
            this.core.routing.fanout(
              col,
              env,
              undefined,
              this.core.homes.deciderFor(col, id)
            );
        } else if (over(c.at))
          this.core.caches.forgetDocs([{ rtype: col.rtype, id }], {
            expand: true,
            all: true,
          });
        continue;
      }
      if (
        [...layer.values()].some(
          (e) => e.via === undefined && !e.gone && due(e.at)
        )
      ) {
        const v = this.core.clock.tick();
        this.core.layering.putLayer(col, id, ch, r.renewLayer(id, ch, v), v);
      }
      for (const change of r.dropLayers(
        id,
        (c, e) => c === ch && e.via !== undefined && over(e.at),
        { origin: this.core.id }
      ))
        col.notify(change);
    }
  }

  /** The document as it stands here, for an answer. */
  standing(
    col: AnyCollection,
    id: string
  ): Pick<AckMsg, 'value' | 'v' | 'paths' | 'at' | 'ch' | 'by'> {
    const value = this.core.layering.isLocal(col, id)
      ? undefined
      : col.replica.raw(id);
    return {
      value,
      v: col.replica.rootStamp(id),
      paths: col.replica.pathStampsOf(id),
      at: col.replica.placeOf(id),
      ch: value && col.baseOf(id),
      by: col.replica.creatorOf(id)?.by,
    };
  }
}
