import { describe, expect, it, vi } from "vitest";
import { FipsTcpEndpoint, Stack, State, type FipsDatagramEndpoint, type FipsServiceContext } from "../src/index.js";

function deliver(from: Stack, to: Stack, fromName: string, nowMs: number): number {
  const packets = from.drainOutbound();
  for (const packet of packets) {
    to.input(fromName, packet.bytes, nowMs);
  }
  return packets.length;
}

function connectPair(config: ConstructorParameters<typeof Stack>[0] = {}) {
  let now = 10_000;
  const a = new Stack(config, 1n);
  const b = new Stack(config, 2n);
  b.listen(443);
  const client = a.connect("b", 443, now);
  expect(a.nextPollAt(now)).toBe(now + a.config.initialRtoMs);
  deliver(a, b, "a", now);
  expect(b.nextPollAt(now)).toBe(now + b.config.initialRtoMs);
  deliver(b, a, "b", now);
  deliver(a, b, "a", now);
  const server = b.accept(443)!;
  expect(a.state(client)).toBe(State.Established);
  expect(b.state(server)).toBe(State.Established);
  return { a, b, client, server, now };
}

describe("Stack & FipsTcpEndpoint nextPollAt", () => {
  it("returns undefined for idle established streams and exact RTO deadlines while data is unacked", () => {
    const { a, b, client, server, now } = connectPair();
    expect(a.nextPollAt(now)).toBeUndefined();
    expect(b.nextPollAt(now)).toBeUndefined();

    a.write(client, new Uint8Array([1, 2, 3, 4]), now);
    const due = a.nextPollAt(now);
    expect(due).toBeDefined();
    expect(due!).toBeGreaterThan(now);

    // Drop initial packet; poll at due retransmits and advances deadline.
    a.drainOutbound();
    a.poll(due! - 1);
    expect(a.drainOutbound()).toHaveLength(0);
    expect(a.nextPollAt(due! - 1)).toBe(due);

    a.poll(due!);
    expect(a.nextPollAt(due!)).toBeGreaterThan(due!);

    // Deliver retransmission and ACK; both sides return to idle (undefined).
    deliver(a, b, "a", due!);
    deliver(b, a, "b", due!);
    expect(b.read(server, 16, due!)).toEqual(new Uint8Array([1, 2, 3, 4]));
    expect(a.nextPollAt(due!)).toBeUndefined();
    expect(b.nextPollAt(due!)).toBeUndefined();
  });

  it("reports TIME_WAIT close deadline and clears once expired", () => {
    const { a, b, client, server, now } = connectPair({ timeWaitMs: 500 });
    a.close(client, now);
    deliver(a, b, "a", now);
    deliver(b, a, "b", now);
    b.close(server, now);
    deliver(b, a, "b", now);
    deliver(a, b, "a", now);

    expect(a.state(client)).toBe(State.TimeWait);
    expect(a.nextPollAt(now)).toBe(now + 500);
    expect(b.nextPollAt(now)).toBeUndefined();

    a.poll(now + 500);
    expect(a.state(client)).toBeUndefined();
    expect(a.nextPollAt(now + 500)).toBeUndefined();
  });

  it("reports immediate poll deadline for delayed ACKs when ackEverySegments > 1", () => {
    const { a, b, client, now } = connectPair({ ackEverySegments: 2 });
    a.write(client, new Uint8Array(a.config.mss), now);
    deliver(a, b, "a", now);
    expect(b.drainOutbound()).toHaveLength(0);
    expect(b.nextPollAt(now)).toBe(now);

    b.poll(now);
    deliver(b, a, "b", now);
    expect(b.nextPollAt(now)).toBeUndefined();
    expect(a.nextPollAt(now)).toBeUndefined();
  });

  it("exposes nextPollAt on FipsTcpEndpoint matching Stack idle/active state", async () => {
    const handlers = new Map<string, (ctx: FipsServiceContext) => Promise<void> | void>();
    const makeEndpoint = (name: string): FipsDatagramEndpoint => ({
      registerService(_port, handler) {
        handlers.set(name, handler);
        return () => handlers.delete(name);
      },
      async sendDatagram({ dst, srcPort, dstPort, payload }) {
        queueMicrotask(() => {
          void handlers.get(dst)?.({ src: name, srcPort: srcPort ?? dstPort, dstPort, payload });
        });
      },
    });

    const a = new FipsTcpEndpoint(makeEndpoint("a"), 39017);
    const b = new FipsTcpEndpoint(makeEndpoint("b"), 39017);
    try {
      expect(a.nextPollAt(1_000)).toBeUndefined();
      const id = await a.connect("b", 1_000);
      await vi.waitFor(async () => {
        expect(await a.state(id)).toBe(State.Established);
      });
      expect(a.nextPollAt(1_000)).toBeUndefined();
      expect(b.nextPollAt(1_000)).toBeUndefined();
    } finally {
      await a.dispose();
      await b.dispose();
    }
  });
});
