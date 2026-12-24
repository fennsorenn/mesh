/**
 * Backpressure for binary frames on a data channel: frames go straight out
 * while the channel's send buffer is below `highWater`, and wait in order
 * otherwise. Blob bytes (see @fennsorenn/mesh blobs.ts) can be megabytes; handing
 * them all to a data channel at once would balloon its buffer (and on some
 * implementations fail the send).
 *
 * JSON messages are not paced, so a frame may trail a JSON message sent after
 * it; the blob protocol does not depend on that order.
 */
export interface PacedChannel {
  readonly bufferedAmount: number;
  readonly readyState: string;
  send(data: Uint8Array): void;
}

export class BinaryPacer {
  private readonly queue: Uint8Array[] = [];
  private timer: ReturnType<typeof setTimeout> | null = null;

  constructor(
    private readonly channel: () => PacedChannel | null | undefined,
    private readonly highWater = 1024 * 1024,
    private readonly pollMs = 10
  ) {}

  send(frame: Uint8Array): void {
    this.queue.push(frame);
    this.drain();
  }

  /** Drop what waits (the link went away). */
  clear(): void {
    this.queue.length = 0;
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
  }

  private drain(): void {
    if (this.timer) return;
    const ch = this.channel();
    if (!ch || ch.readyState !== 'open') return this.clear();
    while (this.queue.length && ch.bufferedAmount < this.highWater) {
      try {
        ch.send(this.queue.shift()!);
      } catch {
        return this.clear();
      }
    }
    if (this.queue.length)
      this.timer = setTimeout(() => {
        this.timer = null;
        this.drain();
      }, this.pollMs);
  }
}

/** Bytes of a binary message as a transport hands them over. */
export function asBytes(data: unknown): Uint8Array | null {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data))
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (Array.isArray(data) && data.every((d) => d instanceof Uint8Array)) {
    const total = data.reduce((n, d: Uint8Array) => n + d.length, 0);
    const out = new Uint8Array(total);
    let off = 0;
    for (const d of data as Uint8Array[]) {
      out.set(d, off);
      off += d.length;
    }
    return out;
  }
  return null;
}
