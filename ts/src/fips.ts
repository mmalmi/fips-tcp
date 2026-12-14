import { Stack } from "./stack.js";
import { Config, ConnectionId, Outbound, State } from "./types.js";
import { MarkerStatus, SendMarker, WriteWithMarkerResult } from "./marker.js";

export interface FipsServiceContext {
  /** Route used to reply. Adapters may expose an x-only key or an opaque name. */
  src: string;
  /** Authenticated x-only Nostr key, when supplied by the FIPS runtime. */
  peerId?: string;
  srcPort: number;
  dstPort: number;
  payload: Uint8Array;
}

export interface FipsDatagramEndpoint {
  registerService(
    port: number,
    handler: (context: FipsServiceContext) => Promise<void> | void,
  ): () => void;
  sendDatagram(args: {
    dst: string;
    srcPort?: number;
    dstPort: number;
    payload: Uint8Array;
  }): Promise<void>;
}

const MAX_PENDING_SENDS_PER_PEER = 2048;

interface QueuedSend {
  bytes: Uint8Array;
  resolve: () => void;
  reject: (error: unknown) => void;
}

interface PeerSendQueue {
  items: QueuedSend[];
  head: number;
  draining: boolean;
  drainPromise: Promise<void>;
}

/** One FSP service with an automatically matching internal TCP listener. */
export class FipsTcpEndpoint {
  private readonly stack: Stack;
  private readonly unregister: () => void;
  private readonly peerQueues = new Map<string, PeerSendQueue>();
  private disposed = false;

  constructor(
    private readonly endpoint: FipsDatagramEndpoint,
    private readonly fspServicePort: number,
    config: Partial<Config> = {},
    isnSeed: bigint | number = 1n,
  ) {
    checkFspServicePort(fspServicePort);
    this.stack = new Stack(config, isnSeed);
    this.stack.listen(fspServicePort);
    this.unregister = endpoint.registerService(fspServicePort, async (context) => {
      if (this.disposed) return;
      const id = fipsPeerId(context.src);
      if (context.peerId !== undefined && context.peerId !== id) return;
      this.stack.input(context.src, context.payload, Date.now(), context.peerId ?? id);
      await this.flush(false);
    });
  }

  async accept(): Promise<ConnectionId | undefined> {
    return this.stack.accept(this.fspServicePort);
  }

  /** Local allocation priority over authenticated identities, not authorization. */
  async setConnectionReservation(slots: number, eligible: (peer: string) => boolean): Promise<void> {
    this.stack.setConnectionReservation(slots, eligible);
  }

  async connect(peer: string, nowMs = Date.now()): Promise<ConnectionId> {
    const id = this.stack.connect(peer, this.fspServicePort, nowMs, fipsPeerId(peer));
    try {
      await this.flush(true);
    } catch (error) {
      // SYN-SENT closes synchronously. The caller never received this ID, so
      // release it before preserving the original endpoint send failure.
      try {
        this.stack.close(id, nowMs);
      } catch {
        // The send failure remains the actionable boundary error.
      }
      throw error;
    }
    return id;
  }

  async write(id: ConnectionId, bytes: Uint8Array, nowMs = Date.now()): Promise<number> {
    const accepted = this.stack.write(id, bytes, nowMs);
    await this.flush(true);
    return accepted;
  }

  /** Accept payload and return an opaque cumulative TCP-ACK boundary. */
  async writeWithMarker(
    id: ConnectionId,
    bytes: Uint8Array,
    nowMs = Date.now(),
  ): Promise<WriteWithMarkerResult> {
    const result = this.stack.writeWithMarker(id, bytes, nowMs);
    await this.flush(true);
    return result;
  }

  async markerStatus(marker: SendMarker): Promise<MarkerStatus> {
    return this.stack.markerStatus(marker);
  }

  async read(id: ConnectionId, max: number, nowMs = Date.now()): Promise<Uint8Array> {
    const bytes = this.stack.read(id, max, nowMs);
    await this.flush(true);
    return bytes;
  }

  async close(id: ConnectionId, nowMs = Date.now()): Promise<void> {
    this.stack.close(id, nowMs);
    await this.flush(true);
  }

  /** Abort a stream after an application-level graceful shutdown deadline. */
  async abort(id: ConnectionId): Promise<void> {
    this.stack.abort(id);
    await this.flush(true);
  }

  /** Earliest millisecond timestamp at which `poll()` has timer work, or `undefined` when idle. */
  nextPollAt(nowMs = Date.now()): number | undefined {
    return this.stack.nextPollAt(nowMs);
  }

  async poll(nowMs = Date.now()): Promise<void> {
    this.stack.poll(nowMs);
    // Dispatch outbound per-peer without stalling poll() behind an unreachable peer's send.
    this.dispatchOutbound(this.stack.drainOutbound());
  }

  async state(id: ConnectionId): Promise<State | undefined> {
    return this.stack.state(id);
  }

  async isReadClosed(id: ConnectionId): Promise<boolean> {
    return this.stack.isReadClosed(id);
  }

  /** Return the authenticated FIPS identity bound to this stream. */
  async peer(id: ConnectionId): Promise<string | undefined> {
    return this.stack.peer(id);
  }

  /** Return the stream's internal `[local, remote]` TCP ports. */
  async ports(id: ConnectionId): Promise<readonly [number, number] | undefined> {
    return this.stack.ports(id);
  }

  async dispose(): Promise<void> {
    this.disposed = true;
    this.unregister();
    const drains: Promise<void>[] = [];
    for (const queue of this.peerQueues.values()) {
      while (queue.head < queue.items.length) {
        queue.items[queue.head++]?.resolve();
      }
      queue.items.length = 0;
      queue.head = 0;
      drains.push(queue.drainPromise);
    }
    this.peerQueues.clear();
    await Promise.allSettled(drains);
  }

  private async flush(propagateErrors: boolean): Promise<void> {
    const promises = this.dispatchOutbound(this.stack.drainOutbound());
    if (promises.length === 0) return;
    if (propagateErrors) {
      await Promise.all(promises);
      return;
    }
    await Promise.allSettled(promises);
  }

  private dispatchOutbound(outbound: Outbound[]): Promise<void>[] {
    if (outbound.length === 0) return [];
    const promises: Promise<void>[] = [];
    for (const packet of outbound) {
      const peer = packet.peer;
      let queue = this.peerQueues.get(peer);
      if (!queue) {
        queue = { items: [], head: 0, draining: false, drainPromise: Promise.resolve() };
        this.peerQueues.set(peer, queue);
      }
      const pendingCount = queue.items.length - queue.head;
      if (pendingCount >= MAX_PENDING_SENDS_PER_PEER) {
        // Bound memory for stalled/dead peers; TCP retransmission recovers drops.
        const dropped = queue.items[queue.head++];
        dropped?.resolve();
        if (queue.head >= 64 && queue.head * 2 >= queue.items.length) {
          queue.items.splice(0, queue.head);
          queue.head = 0;
        }
      }
      let resolve!: () => void;
      let reject!: (error: unknown) => void;
      const done = new Promise<void>((res, rej) => {
        resolve = res;
        reject = rej;
      });
      // Prevent unhandled rejections when caller does not await (e.g. poll()).
      done.catch(() => undefined);
      queue.items.push({ bytes: packet.bytes, resolve, reject });
      promises.push(done);
      if (!queue.draining) {
        queue.drainPromise = this.drainPeerQueue(peer, queue);
      }
    }
    return promises;
  }

  private async drainPeerQueue(peer: string, queue: PeerSendQueue): Promise<void> {
    queue.draining = true;
    try {
      while (!this.disposed && queue.head < queue.items.length) {
        const item = queue.items[queue.head++]!;
        if (queue.head >= 64 && queue.head * 2 >= queue.items.length) {
          queue.items.splice(0, queue.head);
          queue.head = 0;
        }
        try {
          await this.endpoint.sendDatagram({
            dst: peer,
            srcPort: this.fspServicePort,
            dstPort: this.fspServicePort,
            payload: item.bytes,
          });
          item.resolve();
        } catch (error) {
          item.reject(error);
        }
      }
    } finally {
      queue.draining = false;
      if (queue.head >= queue.items.length && this.peerQueues.get(peer) === queue) {
        this.peerQueues.delete(peer);
      }
    }
  }
}

/** Structural endpoints may also use opaque, case-sensitive peer names. */
function fipsPeerId(peer: string): string | undefined {
  return /^(?:02|03)?[0-9a-f]{64}$/i.test(peer) ? peer.slice(-64).toLowerCase() : undefined;
}

function checkFspServicePort(port: number): void {
  if (!Number.isInteger(port) || port <= 0 || port > 0xffff) {
    throw new Error("FIPS service port must be an integer between 1 and 65535");
  }
}
