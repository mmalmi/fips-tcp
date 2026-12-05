import { afterEach, describe, expect, test } from "vitest";
import {
  FipsDatagramEndpoint,
  FipsServiceContext,
  FipsTcpEndpoint,
  Segment,
  Stack,
  State,
  TcpOptionKind,
} from "../src/index.js";
import { CrossPair, fromHex, toHex } from "./retry-bound-pair.js";
import { Pair } from "./pair.js";

describe("FIPS/TCP throughput and cross-peer isolation", () => {
  test("a stalled sendDatagram to one peer does not block traffic with healthy peers", async () => {
    let releaseDeadPeer!: () => void;
    const deadBlocked = new Promise<void>((resolve) => { releaseDeadPeer = resolve; });
    const services = new Map<string, Map<number, (ctx: FipsServiceContext) => Promise<void> | void>>();
    const makeEndpoint = (selfId: string): FipsDatagramEndpoint => ({
      registerService(port, handler) {
        let map = services.get(selfId);
        if (!map) { map = new Map(); services.set(selfId, map); }
        map.set(port, handler);
        return () => map?.delete(port);
      },
      async sendDatagram(args) {
        if (args.dst === "dead-peer") {
          await deadBlocked;
          throw new Error("dead peer timed out");
        }
        const handler = services.get(args.dst)?.get(args.dstPort);
        if (!handler) throw new Error(`no handler for ${args.dst}`);
        const ctx: FipsServiceContext = {
          src: selfId, srcPort: args.srcPort ?? 0, dstPort: args.dstPort, payload: args.payload.slice(),
        };
        queueMicrotask(() => void handler(ctx));
      },
    });

    const port = 39_018;
    const a = new FipsTcpEndpoint(makeEndpoint("peer-a"), port, {}, 1n);
    const b = new FipsTcpEndpoint(makeEndpoint("peer-b"), port, {}, 2n);
    try {
      // Start a stalled connect to dead-peer (simulating a 5s FSP lookup timeout).
      const deadConnect = a.connect("dead-peer").catch(() => undefined);

      // Healthy peer-b must still connect and transfer immediately without waiting for dead-peer!
      const started = Date.now();
      const client = await a.connect("peer-b");
      let server: number | undefined;
      for (let i = 0; i < 100 && server === undefined; i += 1) {
        server = await b.accept();
        if (server === undefined) await new Promise((r) => setTimeout(r, 2));
      }
      expect(server).toBeDefined();
      const payload = new Uint8Array(4096).fill(0x5a);
      await a.write(client, payload);
      const received: number[] = [];
      for (let i = 0; i < 100 && received.length < payload.length; i += 1) {
        received.push(...await b.read(server!, payload.length - received.length));
        if (received.length < payload.length) await new Promise((r) => setTimeout(r, 2));
      }
      expect(Uint8Array.from(received)).toEqual(payload);
      expect(Date.now() - started).toBeLessThan(500);

      releaseDeadPeer();
      await deadConnect;
    } finally {
      releaseDeadPeer();
      await Promise.all([a.dispose(), b.dispose()]);
    }
  });

  test("write and writeWithMarker propagate peer sendDatagram errors without breaking other peers", async () => {
    const services = new Map<string, Map<number, (ctx: FipsServiceContext) => Promise<void> | void>>();
    let failPeerB = false;
    const makeEndpoint = (selfId: string): FipsDatagramEndpoint => ({
      registerService(port, handler) {
        let map = services.get(selfId);
        if (!map) { map = new Map(); services.set(selfId, map); }
        map.set(port, handler);
        return () => map?.delete(port);
      },
      async sendDatagram(args) {
        if (selfId === "peer-a" && args.dst === "peer-b" && failPeerB) {
          throw new Error("no route to the recipient");
        }
        const handler = services.get(args.dst)?.get(args.dstPort);
        if (!handler) throw new Error(`no handler for ${args.dst}`);
        queueMicrotask(() => void handler({
          src: selfId, srcPort: args.srcPort ?? 0, dstPort: args.dstPort, payload: args.payload.slice(),
        }));
      },
    });
    const port = 39_019;
    const a = new FipsTcpEndpoint(makeEndpoint("peer-a"), port, {}, 1n);
    const b = new FipsTcpEndpoint(makeEndpoint("peer-b"), port, {}, 2n);
    const c = new FipsTcpEndpoint(makeEndpoint("peer-c"), port, {}, 3n);
    try {
      const connB = await a.connect("peer-b");
      const connC = await a.connect("peer-c");
      for (let i = 0; i < 50 && (await a.state(connB) !== State.Established || await a.state(connC) !== State.Established); i += 1) {
        await new Promise((r) => setTimeout(r, 2));
      }
      failPeerB = true;
      await expect(a.writeWithMarker(connB, new Uint8Array(64).fill(1))).rejects.toThrow("no route to the recipient");
      await expect(a.write(connB, new Uint8Array(64).fill(2))).rejects.toThrow("no route to the recipient");
      // Healthy peer-c continues working unaffected.
      await expect(a.write(connC, new Uint8Array(64).fill(3))).resolves.toBe(64);
    } finally {
      await Promise.all([a.dispose(), b.dispose(), c.dispose()]);
    }
  });

  test("RFC 7323 window scale, IW10, and ACK coalescing expand flight and cut ACK packets", () => {
    const fastConfig = {
      receiveBuffer: 512 * 1024,
      sendBuffer: 1024 * 1024,
      initialCwndSegments: 10,
      windowUpdateMinBytes: 64 * 1024,
      ackEverySegments: 2,
    };
    const pair = new Pair(fastConfig);
    pair.b.listen(443);
    const client = pair.a.connect("b", 443, pair.now);
    const syn = Segment.decode(pair.a.drainOutbound()[0]!.bytes);
    expect(syn.windowScale()).toBe(4);

    pair.b.input("a", syn.encode(), pair.now);
    const synAck = Segment.decode(pair.b.drainOutbound()[0]!.bytes);
    expect(synAck.windowScale()).toBe(4);

    pair.a.input("b", synAck.encode(), pair.now);
    const ack3 = pair.a.drainOutbound()[0]!;
    pair.b.input("a", ack3.bytes, pair.now);
    const server = pair.b.accept(443)!;
    expect(pair.a.state(client)).toBe(State.Established);
    expect(pair.b.state(server)).toBe(State.Established);

    // IW10: first write of 256 KB immediately puts 10 MSS segments on the wire.
    const total = 256 * 1024;
    const payload = Uint8Array.from({ length: total }, (_, i) => i & 0xff);
    expect(pair.a.write(client, payload, pair.now)).toBe(total);
    const firstBurst = pair.a.drainOutbound();
    expect(firstBurst).toHaveLength(10);

    // Pump full 256 KB while counting data vs ACK segments and max flight per RTT!
    let dataPackets = firstBurst.length;
    let ackPackets = 0;
    let maxFlightInRtt = firstBurst.length;
    let pendingToB = firstBurst;
    const chunks: Uint8Array[] = [];
    let receivedBytes = 0;

    for (let rtt = 0; rtt < 20 && receivedBytes < total; rtt += 1) {
      for (const pkt of pendingToB) pair.b.input("a", pkt.bytes, pair.now);
      let fromB = pair.b.drainOutbound();
      const got = pair.b.read(server, 64 * 1024, pair.now);
      if (got.length > 0) {
        chunks.push(got);
        receivedBytes += got.length;
      }
      fromB = [...fromB, ...pair.b.drainOutbound()];
      if (fromB.length === 0 && receivedBytes < total) {
        pair.b.poll(pair.now);
        fromB = pair.b.drainOutbound();
      }
      ackPackets += fromB.length;
      for (const pkt of fromB) pair.a.input("b", pkt.bytes, pair.now);
      pendingToB = pair.a.drainOutbound();
      dataPackets += pendingToB.length;
      maxFlightInRtt = Math.max(maxFlightInRtt, pendingToB.length);
    }

    expect(receivedBytes).toBe(total);
    expect(dataPackets).toBe(256);
    // With 512 KB scaled window, flight grows past 64 KB (64 segments)!
    expect(maxFlightInRtt).toBeGreaterThan(64);
    // Delayed ACK + Clark SWS cuts ACK packets to ~half of data packets (vs >2x baseline!).
    expect(ackPackets).toBeLessThanOrEqual(140);
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const c of chunks) { merged.set(c, offset); offset += c.length; }
    expect(merged).toEqual(payload);
  });

  test("short segments (< MSS) are ACKed immediately even with ackEverySegments > 1", () => {
    const pair = new Pair({ receiveBuffer: 512 * 1024, ackEverySegments: 2, windowUpdateMinBytes: 64 * 1024 });
    const [client, server] = pair.connect();
    pair.a.write(client, new Uint8Array(36).fill(7), pair.now);
    const req = pair.a.drainOutbound();
    expect(req).toHaveLength(1);
    pair.b.input("a", req[0]!.bytes, pair.now);
    const acks = pair.b.drainOutbound();
    expect(acks).toHaveLength(1);
    expect(pair.b.read(server, 36, pair.now)).toHaveLength(36);
  });

  test("window scale falls back cleanly to 64 KB when remote peer does not support it", () => {
    const clientStack = new Stack({ receiveBuffer: 512 * 1024, initialCwndSegments: 10 }, 1n);
    const legacyServer = new Stack({ receiveBuffer: 0xffff }, 2n);
    legacyServer.listen(443);

    const client = clientStack.connect("server", 443, 0);
    const synBytes = clientStack.drainOutbound()[0]!.bytes;
    expect(Segment.decode(synBytes).options.some((o) => o.kind === TcpOptionKind.WindowScale)).toBe(true);

    // Strip WindowScale option as a legacy peer ignoring it would omit it in SYN-ACK
    const legacySyn = Segment.decode(synBytes);
    const synWithoutWs = new Segment({
      srcPort: legacySyn.srcPort,
      dstPort: legacySyn.dstPort,
      seq: legacySyn.seq,
      flags: legacySyn.flags,
      window: legacySyn.window,
      options: legacySyn.options.filter((o) => o.kind !== TcpOptionKind.WindowScale),
      payload: legacySyn.payload,
    });
    legacyServer.input("client", synWithoutWs.encode(), 0);
    const synAckBytes = legacyServer.drainOutbound()[0]!.bytes;
    expect(Segment.decode(synAckBytes).windowScale()).toBeUndefined();

    clientStack.input("server", synAckBytes, 0);
    legacyServer.input("client", clientStack.drainOutbound()[0]!.bytes, 0);
    const server = legacyServer.accept(443)!;

    const payload = Uint8Array.from({ length: 128 * 1024 }, (_, i) => i % 251);
    legacyServer.write(server, payload, 0);
    const received: Uint8Array[] = [];
    let total = 0;
    for (let step = 0; step < 64 && total < payload.length; step += 1) {
      for (const pkt of legacyServer.drainOutbound()) clientStack.input("server", pkt.bytes, step);
      const chunk = clientStack.read(client, 64 * 1024, step);
      if (chunk.length > 0) { received.push(chunk); total += chunk.length; }
      for (const pkt of clientStack.drainOutbound()) legacyServer.input("client", pkt.bytes, step);
    }
    expect(total).toBe(payload.length);
  });

  const pairs: CrossPair[] = [];
  afterEach(async () => {
    await Promise.all(pairs.splice(0).map((p) => p.rust.close()));
  });

  test("TypeScript with window scale + IW10 + ACK coalescing interoperates with live Rust fips-tcp", async () => {
    const pair = new CrossPair({
      receiveBuffer: 512 * 1024,
      sendBuffer: 1024 * 1024,
      initialCwndSegments: 10,
      windowUpdateMinBytes: 64 * 1024,
      ackEverySegments: 2,
    });
    pairs.push(pair);
    await pair.rustCommand({ op: "listen", port: 443 });
    const client = pair.ts.connect("rust", 443, pair.now);
    await pair.settle();
    const server = Number(await pair.rustCommand({ op: "accept", port: 443 }));
    expect(await pair.rustCommand({ op: "state", id: server })).toBe("established");
    expect(pair.ts.state(client)).toBe(State.Established);

    const request = Uint8Array.from({ length: 36 }, (_, i) => i + 1);
    pair.ts.write(client, request, pair.now);
    await pair.settle();
    expect(fromHex(String(await pair.rustCommand({ op: "read", id: server, max: 64, now: pair.now })))).toEqual(request);

    const response = Uint8Array.from({ length: 96 * 1024 }, (_, i) => (i * 7) & 0xff);
    await pair.rustCommand({ op: "write", id: server, bytes: toHex(response), now: pair.now });
    const received = new Uint8Array(response.length);
    let offset = 0;
    for (let i = 0; i < 40 && offset < response.length; i += 1) {
      await pair.settle();
      const got = pair.ts.read(client, 64 * 1024, pair.now);
      if (got.length > 0) {
        received.set(got, offset);
        offset += got.length;
      }
      pair.ts.poll(pair.now);
    }
    expect(offset).toBe(response.length);
    expect(received).toEqual(response);
  }, 30_000);
});
