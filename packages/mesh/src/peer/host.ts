/** What collections need of the peer they belong to (`PeerCore`). */
import type { ChannelRegistry } from '../channels.js';
import type { HlcClock } from '../clock.js';
import type {
  Collection,
  LocalWrite,
  PeerCore,
  WriteHandle,
} from '../collection.js';
import type { Place, TreeApi } from '../containment.js';
import type { AppliedChange } from '../replica.js';
import type { Core } from './core.js';

export class CollectionHost implements PeerCore {
  constructor(private readonly core: Core) {}

  get id(): string {
    return this.core.id;
  }

  get clock(): HlcClock {
    return this.core.clock;
  }

  now(): number {
    return this.core.now();
  }

  get channels(): ChannelRegistry {
    return this.core.channels;
  }

  localWrite<T extends object>(col: Collection<T>, w: LocalWrite): WriteHandle {
    return this.core.writes.localWrite(col, w);
  }

  refuseWrite(rtype: string, w: LocalWrite, reason: string): WriteHandle {
    return this.core.sets.refuseWrite(rtype, w, reason);
  }

  connected(peerId: string): boolean {
    return this.core.connected(peerId);
  }

  deciderFor(col: Collection<any>, id?: string): string {
    return this.core.homes.deciderFor(col, id);
  }

  reachable(decider: string): boolean {
    return this.core.homes.reachable(decider);
  }

  get tree(): TreeApi {
    return this.core.places.tree;
  }

  cancelPreview(col: Collection<any>, id: string, path: string): void {
    this.core.layering.cancelPreview(col, id, path);
  }

  forTaps(change: AppliedChange<any>): Partial<AppliedChange<any>> {
    return this.core.writes.forTaps(change);
  }

  isOwnHome(rtype: string, id: string): boolean {
    return this.core.homes.isOwnHome(rtype, id);
  }

  noteTouched(rtype: string, id: string): void {
    this.core.noteTouched(rtype, id);
  }

  noteChanged(rtype: string, change: AppliedChange<any>): void {
    this.core.mailing.noteChanged(rtype, change);
  }

  indexUpsert(rtype: string, id: string, place: Place): void {
    this.core.places.indexUpsert(rtype, id, place);
  }

  beginMove(
    rtype: string,
    id: string,
    place: Place
  ): ((change: AppliedChange<any>) => void) | undefined {
    return this.core.moves.beginMove(rtype, id, place);
  }

  placeUnstored(rtype: string, id: string, place: Place): boolean {
    return this.core.places.placeUnstored(rtype, id, place);
  }

  idClash(rtype: string, id: string): string | undefined {
    return this.core.places.idClash(rtype, id);
  }

  indexRemove(id: string, rtype?: string): void {
    this.core.places.indexRemove(id, rtype);
  }

  noteRemoved(id: string, chain: string[]): void {
    this.core.homes.noteRemoved(id, chain);
  }

  removedChainOf(id: string): readonly string[] {
    return this.core.homes.removedChainOf(id);
  }

  noteMount(rtype: string, id: string, doc: unknown, at?: number): void {
    this.core.sharing.noteMount(rtype, id, doc, at);
  }

  mountedAt(rtype: string, id: string): number | undefined {
    return this.core.sharing.mountedAt(rtype, id);
  }

  noteGrant(id: string): void {
    this.core.granting.noteGrant(id);
  }

  notifyLater(fn: () => void): void {
    this.core.sets.notifyLater(fn);
  }

  lazyRead(id: string): void {
    this.core.loading.lazyRead(id);
  }

  lazyMiss(rtypes: string[], id: string): void {
    this.core.loading.lazyMiss(rtypes, id);
  }

  lazyWatch(rtypes: string[], id: string, below: boolean): void {
    this.core.loading.lazyWatch(rtypes, id, below);
  }

  lazyList(rtypes: string[], id: string): void {
    this.core.loading.lazyList(rtypes, id);
  }

  lazyUnknown(rtype: string, id: string): boolean {
    return this.core.loading.lazyUnknown(rtype, id);
  }

  lazyFind(rtypes: string[], id: string): Promise<void> {
    return this.core.loading.lazyFind(rtypes, id);
  }

  get inSet(): boolean {
    return this.core.sets.inSet;
  }

  lazyIsLoading(id: string): boolean {
    return this.core.loading.lazyIsLoading(id);
  }

  lazyIsComplete(rtypes: string[], id: string): boolean {
    return this.core.loading.lazyIsComplete(rtypes, id);
  }
}
