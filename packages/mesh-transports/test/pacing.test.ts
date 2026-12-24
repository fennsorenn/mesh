import { describe, expect, it, vi } from 'vitest';
import { BinaryPacer, asBytes } from '../src/pacing.js';

describe('BinaryPacer', () => {
  it('holds frames while the buffer is high and sends them in order', () => {
    vi.useFakeTimers();
    const sent: number[] = [];
    const ch = {
      bufferedAmount: 0,
      readyState: 'open',
      send: (d: Uint8Array) => {
        sent.push(d[0]);
        ch.bufferedAmount += d.length;
      },
    };
    const pacer = new BinaryPacer(() => ch, 10, 5);
    for (let i = 1; i <= 4; i++) pacer.send(new Uint8Array(6).fill(i));
    expect(sent).toEqual([1, 2]); // 12 ≥ 10: the rest waits
    ch.bufferedAmount = 0;
    vi.advanceTimersByTime(5);
    expect(sent).toEqual([1, 2, 3, 4]);
    vi.useRealTimers();
  });

  it('drops what waits when the channel closes', () => {
    vi.useFakeTimers();
    const ch = { bufferedAmount: 100, readyState: 'open', send: vi.fn() };
    const pacer = new BinaryPacer(() => ch, 10, 5);
    pacer.send(new Uint8Array(1));
    ch.readyState = 'closed';
    vi.advanceTimersByTime(50);
    expect(ch.send).not.toHaveBeenCalled();
    vi.useRealTimers();
  });
});

describe('asBytes', () => {
  it('accepts what transports hand over', () => {
    expect([...asBytes(new Uint8Array([1, 2]).buffer)!]).toEqual([1, 2]);
    expect([...asBytes(Buffer.from([3]))!]).toEqual([3]);
    expect([...asBytes([Buffer.from([1]), Buffer.from([2])])!]).toEqual([1, 2]);
    expect(asBytes('text')).toBeNull();
  });
});
