import { describe, expect, it } from "vitest";
import { ByteQueue } from "../src/byte-queue.js";

describe("ByteQueue", () => {
  it("preserves FIFO byte order across chunk boundaries and isolates caller mutation", () => {
    const queue = new ByteQueue();
    const first = Uint8Array.of(1, 2, 3, 4);
    const second = Uint8Array.of(5, 6, 7);
    queue.push(first);
    queue.push(second);
    first.fill(99);
    second.fill(88);

    expect(queue.length).toBe(7);
    expect(Array.from(queue.take(2))).toEqual([1, 2]);
    expect(queue.shift()).toBe(3);
    expect(Array.from(queue.take(3))).toEqual([4, 5, 6]);
    expect(Array.from(queue.take(10))).toEqual([7]);
    expect(queue.length).toBe(0);
    expect(queue.shift()).toBeUndefined();
    expect(Array.from(queue.take(4))).toEqual([]);
  });

  it("compacts consumed chunks without losing unread data", () => {
    const queue = new ByteQueue();
    for (let i = 0; i < 150; i += 1) {
      queue.push(Uint8Array.of(i & 0xff, (i + 1) & 0xff));
      expect(Array.from(queue.take(2))).toEqual([i & 0xff, (i + 1) & 0xff]);
    }
    expect(queue.length).toBe(0);
  });
});
