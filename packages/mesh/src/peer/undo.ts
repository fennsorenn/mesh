import {
  deepEqual,
  deletePath,
  fieldWrites,
  getPath,
  setPath,
} from '../paths.js';
import type { NodeRef } from '../sync.js';
import type { UnsaveRequest } from '../wire.js';
import type { Core } from './core.js';
import type {
  AnyCollection,
  OpenBatch,
  OpenSet,
  Replayed,
  Resolved,
  Spot,
  UndoEntry,
  UndoGroup,
  UndoPolicy,
  UndoStatus,
  UndoStep,
} from './types.js';
import { errMsg, removalKey, resolveEntry } from './util.js';

/** Undo and redo of what this peer wrote. */
export class UndoLog {
  constructor(private readonly core: Core) {
    this.undoDepth = core.cfg.undo?.depth ?? 100;
    this.undoPolicy = core.cfg.undo?.policy ?? 'guarded';
  }

  /** Per-peer undo/redo log (committed writes only), one entry per action. */
  readonly undoStack: UndoGroup[] = [];
  readonly redoStack: UndoGroup[] = [];
  private readonly undoDepth: number;
  private readonly undoPolicy: UndoPolicy;
  /** While replaying an inverse (undo) or forward (redo), local committed
   *  writes are NOT recorded — the stacks are moved explicitly instead. */
  replayMode: 'none' | 'undo' | 'redo' = 'none';
  /** The action being undone or redone. */
  replaying: { group: UndoGroup; entry?: UndoEntry } | undefined;
  private readonly undoObservers: ((s: UndoStatus) => void)[] = [];

  /** Log a step that isn't a document write (see {@link UndoStep}) into the
   *  open batch's action, or as an action of its own. */
  recordUndoStep(step: UndoStep): void {
    this.pushUndo(step, this.core.sets.currentGroup);
  }

  canUndo(): boolean {
    return this.undoStack.length > 0;
  }

  canRedo(): boolean {
    return this.redoStack.length > 0;
  }

  undoStatus(): UndoStatus {
    return { canUndo: this.canUndo(), canRedo: this.canRedo() };
  }

  /** Re-emit the inverse of this peer's last committed action as a fresh
   *  committed write. Returns false when there's nothing to undo, the target
   *  collection is gone, or (guarded policy) a collaborator has since changed
   *  the doc — in which case the action is consumed without applying. True also
   *  when what it changed isn't here any more: then it is brought in first, and
   *  what fails after that is reported (see onOutcome). */
  undo(): boolean {
    return this.step('undo');
  }

  /** Re-apply the last undone action (forward direction). Same policy gate as
   *  `undo`, checked against the value the undo restored. */
  redo(): boolean {
    return this.step('redo');
  }

  private step(mode: 'undo' | 'redo'): boolean {
    const [stack, other] =
      mode === 'undo'
        ? [this.undoStack, this.redoStack]
        : [this.redoStack, this.undoStack];
    const group = stack.pop();
    if (!group) return false;
    if (
      this.steps.length ||
      this.awayFor(mode, group).length ||
      this.recallFor(mode, group).length
    ) {
      // (Steps go in the order they were asked for.)
      other.push(group);
      this.steps.push({ mode, group });
      if (this.steps.length === 1) void this.runSteps();
      this.notifyUndoObservers();
      return true;
    }
    const ok =
      this.stepAllowed(mode, group) && this.replay(mode, group) === undefined;
    if (ok) other.push(group);
    this.notifyUndoObservers();
    return ok;
  }

  /** Undos and redos that wait for documents to come in. */
  private readonly steps: { mode: 'undo' | 'redo'; group: UndoGroup }[] = [];

  private async runSteps(): Promise<void> {
    for (let next = this.steps[0]; next; next = this.steps[0]) {
      const { mode, group } = next;
      let why = await this.bringIn([
        ...this.awayFor(mode, group).map((r) =>
          this.core.loading.lazyFind([r.rtype], r.id)
        ),
        ...this.recallFor(mode, group).map((e) =>
          this.core.removals.recall(e, e.removal)
        ),
      ]);
      // (The history was cleared meanwhile.)
      if (this.core.closed || this.steps[0] !== next) return;
      if (why === undefined && !this.stepAllowed(mode, group))
        why = 'changed since';
      if (why !== undefined) this.reportStep(mode, group, why);
      else why = this.replay(mode, group);
      this.steps.shift();
      if (why === undefined) continue;
      // Nor is there anything to take back of it.
      for (let i = this.steps.length - 1; i >= 0; i--)
        if (this.steps[i].group === group) this.steps.splice(i, 1);
      this.dropStep(group);
    }
  }

  /** An undo (redo) that waited came to nothing before it wrote anything: told
   *  as the first write it would have made. */
  private reportStep(
    mode: 'undo' | 'redo',
    { entries }: UndoGroup,
    reason: string
  ): void {
    const all = entries.filter((e): e is UndoEntry => 'rtype' in e);
    const e = mode === 'undo' ? all[all.length - 1] : all[0];
    if (!e) return;
    const back = mode === 'undo';
    const op =
      e.op === 'modified'
        ? 'patch'
        : e.op === 'removed'
          ? back
            ? 'restore'
            : 'remove'
          : back
            ? e.unsaved
              ? 'unsave'
              : 'remove'
            : 'upsert';
    const channel = this.core.collections.get(e.rtype)?.order.main ?? '';
    this.core.sets.reportOutcome(
      { status: 'rejected', reason },
      { rtype: e.rtype, id: e.id, op, channel, replay: mode }
    );
  }

  /** What undoing (redoing) `group` needs here and isn't: documents of units
   *  let go since, or unloaded. */
  private awayFor(mode: 'undo' | 'redo', group: UndoGroup): NodeRef[] {
    const out = new Map<string, NodeRef>();
    const need = (ref: NodeRef | null | undefined): void => {
      if (!ref || this.core.index.has(ref.id)) return;
      const { rtype, id } = ref;
      if (
        this.core.loading.lazyUnknown(rtype, id) ||
        this.core.unitLegs.toSubscribe([rtype], id, false).length
      )
        out.set(id, { rtype, id });
    };
    for (const e of group.entries) {
      if ('undo' in e) continue;
      const undo = mode === 'undo';
      const absent = undo
        ? e.op === 'removed'
        : e.op === 'created' && !e.unsaved;
      // One that is put back needs what it goes below.
      need(absent ? (undo ? e.from : e.to)?.place.parent : e);
    }
    return [...out.values()];
  }

  /** The removals undoing `group` takes back of which only this peer's storage
   *  has everything. */
  private recallFor(mode: 'undo' | 'redo', group: UndoGroup): UndoEntry[] {
    if (mode === 'redo' || !this.core.cfg.loader?.removed) return [];
    return group.entries.filter(
      (e): e is UndoEntry =>
        'rtype' in e &&
        e.op === 'removed' &&
        !!this.core.removals.removedTrees.get(removalKey(e.id, e.removal))
          ?.partial
    );
  }

  /** Wait for `loads`. Why not, if one fails. */
  private async bringIn(
    loads: (Promise<void> | undefined)[]
  ): Promise<string | undefined> {
    if (!loads.length) return undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        Promise.all(loads).then(() => undefined),
        new Promise<string>((resolve) => {
          timer = setTimeout(
            () => resolve('its documents could not be fetched'),
            this.core.cfg.subscribeTimeoutMs ?? 10_000
          );
        }),
      ]);
    } catch (e) {
      return errMsg(e);
    } finally {
      clearTimeout(timer);
    }
  }

  /** The policy is checked on the action's net effect, not on every write: one
   *  that touched a document twice leaves only its final value there. (Mirrored
   *  for redo: the value before it is the first entry's.) */
  private stepAllowed(mode: 'undo' | 'redo', group: UndoGroup): boolean {
    return this.groupPolicyAllows(
      group.entries.map(resolveEntry(this.core.collections)),
      mode === 'undo' ? 'last' : 'first'
    );
  }

  /** Drop the whole undo/redo history (e.g. on project/scene switch). */
  clearUndoHistory(): void {
    if (!this.undoStack.length && !this.redoStack.length) return;
    this.steps.length = 0;
    this.undoStack.length = 0;
    this.redoStack.length = 0;
    this.notifyUndoObservers();
  }

  /** Fire on every change to `canUndo`/`canRedo` (button enablement). */
  onUndoChange(cb: (s: UndoStatus) => void): () => void {
    this.undoObservers.push(cb);
    return () => {
      const i = this.undoObservers.indexOf(cb);
      if (i >= 0) this.undoObservers.splice(i, 1);
    };
  }

  /** Log one confirmed write into its action. A group reaches the stack on its
   *  first confirmed write, so a batch whose writes all fail leaves no action;
   *  later writes of the same batch append to the group already in place. */
  pushUndo(entry: UndoEntry | UndoStep, group?: UndoGroup | null): void {
    let g: UndoGroup = group ?? { entries: [], placed: false };
    // Undone before another home had confirmed its part of it: that is a step
    // of its own, and what was undone can still be redone.
    if (this.redoStack.includes(g)) {
      if (!g.rest || !this.undoStack.includes(g.rest)) {
        g.rest = { entries: [], placed: true };
        this.undoStack.push(g.rest);
      }
      g = g.rest;
    }
    g.entries.push(entry);
    if (!g.placed) {
      g.placed = true;
      this.undoStack.push(g);
      if (this.undoStack.length > this.undoDepth) this.undoStack.shift();
      // A new action invalidates the redo future — but only when the action
      // starts, not on every write that joins it.
      this.redoStack.length = 0;
    }
    this.notifyUndoObservers();
  }

  /** Issue the writes that undo or redo `group`, for each home all or none: a
   *  partly applied action would leave a state nobody made (half a subtree
   *  restored). Why not, if none was accepted here; what a home refuses comes
   *  later (replayRefused). */
  private replay(mode: 'undo' | 'redo', group: UndoGroup): string | undefined {
    const resolved = group.entries.map(resolveEntry(this.core.collections));
    // Children were removed before their parent, which has to be back first.
    if (mode === 'undo') resolved.reverse();
    this.replayMode = mode;
    let batch!: OpenBatch;
    try {
      // An action travels back as it went out: one set for each home.
      this.core.sets.runLocalSet(() => {
        batch = this.core.sets.currentSet!.batch;
        for (const r of resolved) {
          this.replaying = { group, entry: r.e };
          if (r.step) r.step[mode]();
          else if (mode === 'undo') this.applyInverse(r.col!, r.e!);
          else this.applyForward(r.col!, r.e!);
        }
      });
    } finally {
      this.replayMode = 'none';
      this.replaying = undefined;
    }
    const refused = batch.parts.filter((p) => p.failed !== undefined);
    if (batch.failed !== undefined || refused.length === batch.parts.length)
      return batch.failed ?? refused[0]?.failed;
    for (const p of refused) this.forgetReplayed(group, p);
    return undefined;
  }

  /** A home refused to undo (or redo) its part of an action: there is nothing
   *  to redo (or undo) of that then. */
  replayRefused({ group, part }: Replayed): void {
    this.forgetReplayed(group, part);
    if (!group.entries.some((e) => !('undo' in e))) this.dropStep(group);
  }

  private forgetReplayed(group: UndoGroup, { replayed }: OpenSet): void {
    group.entries = group.entries.filter((e) => !replayed.has(e as UndoEntry));
  }

  /** Take `group` off the history. What had put it there? */
  private dropStep(group: UndoGroup): 'undo' | 'redo' | undefined {
    for (const [stack, what] of [
      [this.redoStack, 'undo'],
      [this.undoStack, 'redo'],
    ] as const) {
      const i = stack.indexOf(group);
      if (i < 0) continue;
      stack.splice(i, 1);
      this.notifyUndoObservers();
      return what;
    }
    return undefined;
  }

  /** created → remove; removed/modified → restore the prior committed doc. */
  private applyInverse(col: AnyCollection, e: UndoEntry): void {
    if (e.op === 'created' && e.unsaved) this.undoSave(col, e, e.unsaved);
    else if (e.op === 'created') col.remove(e.id);
    else if (e.op === 'removed')
      this.core.writes.localWrite(col, {
        op: 'restore',
        id: e.id,
        channel: col.order.main!,
        docs: e.docs,
        data: e.removal,
        place: e.from && this.core.ordering.placeAt(e.id, e.from),
      });
    else this.putBack(col, e.id, e.after, e.before, e.to, e.from);
  }

  /** A saved document goes back to what it was before (see unsave). */
  private undoSave(
    col: AnyCollection,
    e: UndoEntry,
    { base, by, doc }: NonNullable<UndoEntry['unsaved']>
  ): void {
    if (this.core.channels.get(base)!.local) {
      // Only this peer had it.
      const place = col.replica.placeOf(e.id);
      col.remove(e.id);
      this.core.writes.localWrite(col, {
        op: 'upsert',
        id: e.id,
        data: doc,
        channel: base,
        place,
      });
      return;
    }
    const data: UnsaveRequest = { base, by, writes: fieldWrites(e.after, doc) };
    this.core.writes.localWrite(col, {
      op: 'unsave',
      id: e.id,
      channel: col.order.main!,
      data,
    });
  }

  /** created/modified → re-apply the new doc; removed → remove again. */
  private applyForward(col: AnyCollection, e: UndoEntry): void {
    if (e.op === 'removed') {
      e.docs = this.core.removals.removedDocs(col, e.id);
      col.remove(e.id);
      e.removal = col.replica.captureState(e.id).tomb?.v;
    } else if (e.op === 'created') {
      const now = e.unsaved && col.replica.raw(e.id);
      if (e.unsaved && now) {
        // Saved again as it is by now, with what the save changed.
        let data: unknown = now;
        for (const w of fieldWrites(e.unsaved.doc, e.after))
          data = w.gone
            ? deletePath(data, w.path)
            : setPath(data, w.path, w.value);
        e.unsaved = {
          base: col.baseOf(e.id),
          by: col.replica.creatorOf(e.id)?.by ?? e.unsaved.by,
          doc: now,
        };
        e.after = data;
      }
      this.core.writes.localWrite(col, {
        op: 'upsert',
        id: e.id,
        data: e.after,
        channel: col.order.main!,
        place: e.to && this.core.ordering.placeAt(e.id, e.to),
      });
    } else this.putBack(col, e.id, e.before, e.after, e.from, e.to);
  }

  /** Turn what the replayed write changed back (or forward again): only the
   *  fields it wrote, and the place if it moved the document (`cur` is where
   *  it left it). What others wrote since stays. */
  private putBack(
    col: AnyCollection,
    id: string,
    from: unknown,
    to: unknown,
    cur: Spot | undefined,
    back: Spot | undefined
  ): void {
    const channel = col.order.main!;
    const data = fieldWrites(from, to);
    if (data.length)
      this.core.writes.localWrite(col, { op: 'fields', id, data, channel });
    if (
      !back ||
      !cur ||
      (cur.place.parent?.id === back.place.parent?.id &&
        cur.place.order === back.place.order)
    )
      return;
    const place = this.core.ordering.placeAt(id, back);
    const now = col.replica.placeOf(id);
    if (now?.parent?.id !== place.parent?.id || now?.order !== place.order)
      this.core.writes.localWrite(col, { op: 'move', id, channel, place });
  }

  /** Guarded policy for a whole action: what it wrote must still stand,
   *  field by field, for every document it touched; what others wrote beside
   *  it doesn't matter. `edge` picks which end of the action to compare —
   *  'last' (undo: as the action left it) or 'first' (redo: as it was before
   *  the action) — so the states it passed through never count. 'naive'
   *  always applies. */
  private groupPolicyAllows(
    resolved: Resolved[],
    edge: 'first' | 'last'
  ): boolean {
    const byDoc = new Map<string, UndoEntry[]>();
    const keyOf = (d: NodeRef) => `${d.rtype}\0${d.id}`;
    const touched = new Set(resolved.flatMap(({ e }) => (e ? [keyOf(e)] : [])));
    for (const { e, col } of resolved) {
      if (!e) continue; // a step: never checked
      if (!col) return false;
      // What a removal took along is gone by this action too.
      const along = (e.op === 'removed' ? (e.docs ?? []) : [])
        .filter((d) => d.id !== e.id && touched.has(keyOf(d)))
        .map(({ rtype, id, doc }): UndoEntry => {
          return { rtype, id, op: 'removed', before: doc, after: undefined };
        });
      for (const x of [...along, e]) {
        const list = byDoc.get(keyOf(x));
        if (list) list.push(x);
        else byDoc.set(keyOf(x), [x]);
      }
    }
    if (this.undoPolicy !== 'guarded') return true;
    const mine = new Set([...byDoc.values()].map(([e]) => e.id));
    for (const entries of byDoc.values()) {
      const last = edge === 'last';
      const e = entries[last ? entries.length - 1 : 0];
      const left = last ? e.after : e.before;
      const col = this.core.collections.get(e.rtype)!;
      // Before its save, a document counts as not there.
      const unsaved = !last && !!e.unsaved && !col.isSaved(e.id);
      const now = unsaved ? undefined : col.replica.raw(e.id);
      if (left === undefined || now === undefined) {
        if (left !== now) return false;
        continue;
      }
      for (const x of entries)
        for (const { path } of fieldWrites(x.before ?? {}, x.after ?? {}))
          if (!deepEqual(getPath(now, path), getPath(left, path))) return false;
      // Somebody else has moved it since.
      const ends = [entries[0].from, entries[entries.length - 1].end];
      const [was, is] = last ? ends : ends.reverse();
      if (
        was &&
        is &&
        was.place !== is.place &&
        !this.core.ordering.sitsAt(e.rtype, e.id, is)
      )
        return false;
      // Undoing a create would take what others have put below it.
      if (
        last &&
        entries[0].before === undefined &&
        this.othersBelow(e.id, mine)
      )
        return false;
    }
    return true;
  }

  /** Did another participant put persisted documents below `id`? */
  private othersBelow(id: string, mine: ReadonlySet<string>): boolean {
    return this.core.removals
      .below(id)
      .some(
        ({ col, id: d }) =>
          !mine.has(d) &&
          col.isSaved(d) &&
          col.replica.rootStamp(d)?.n !== this.core.id
      );
  }

  private notifyUndoObservers(): void {
    const s = this.undoStatus();
    for (const cb of [...this.undoObservers]) cb(s);
  }
}
