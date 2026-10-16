/** Reactive peer status and write availability. */
import { createSubscriber } from 'svelte/reactivity';
import type { Collection, MeshPeer, MeshStatus } from '@fennsorenn/mesh';
import type { Reactive } from './selector.js';

/** Live mesh status: connected peers, pending (unacked) writes, subscriptions. */
export class MeshStatusState implements Reactive<MeshStatus> {
  #value: MeshStatus | undefined;
  #live = false;
  readonly #subscribe: () => void;

  constructor(readonly peer: MeshPeer) {
    this.#subscribe = createSubscriber((update) => {
      this.#value = peer.status();
      this.#live = true;
      const off = peer.onStatus((s) => {
        this.#value = s;
        update();
      });
      return () => {
        off();
        this.#live = false;
      };
    });
  }

  get current(): MeshStatus {
    this.#subscribe();
    return this.#live ? this.#value! : this.peer.status();
  }
}

export function meshStatus(peer: MeshPeer): MeshStatusState {
  return new MeshStatusState(peer);
}

/** Whether guarded writes to `col` can currently succeed (its ack authority is
 *  reachable). Re-evaluates on connectivity changes. Use to disable controls. */
export function meshCanWrite<T extends object>(
  peer: MeshPeer,
  col: Collection<T>
): Reactive<boolean> {
  const status = new MeshStatusState(peer);
  return {
    get current() {
      void status.current; // track connectivity
      return col.canWrite();
    },
  };
}
