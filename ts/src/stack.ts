import { Connection } from "./connection.js";
import { ConnectionUpdate } from "./connection-types.js";
import { resetResponse } from "./segment.js";
import { Config, ConnectionId, makeConfig, Outbound, State } from "./types.js";
import { FIPS_VERSION, FlagSet, Flags, Segment } from "./wire.js";
import { markerConnectionId, MarkerStatus, SendMarker, WriteWithMarkerResult } from "./marker.js";

const connectionKey = (peer: string, localPort: number, remotePort: number): string =>
  `${peer.length}:${peer}:${localPort}:${remotePort}`;

export class Stack {
  readonly config: Config;
  private readonly listeners = new Set<number>();
  private readonly accepts = new Map<number, ConnectionId[]>();
  private readonly connections = new Map<ConnectionId, Connection>();
  private readonly timerConnections = new Set<ConnectionId>();
  private readonly lookup = new Map<string, ConnectionId>();
  private outbound: Outbound[] = [];
  private nextConnectionId = 1;
  private nextEphemeralPort = 49_152;
  private isnState: bigint;
  private reservation: { slots: number; eligible: (peer: string) => boolean } | undefined;

  constructor(config: Partial<Config> = {}, isnSeed: bigint | number = 1n) {
    this.config = makeConfig(config);
    const seed = typeof isnSeed === "bigint" ? isnSeed : BigInt(isnSeed);
    this.isnState = seed > 0n ? seed : 1n;
  }

  /**
   * Reserve existing capacity for locally selected peers; per-peer limits remain.
   * Ordinary allocations require retained < maxConnections - slots. The cheap,
   * synchronous classifier affects only new tuples, never existing streams.
   * Zero disables; installing a reservation does not evict retained connections.
   */
  setConnectionReservation(slots: number, eligible: (peer: string) => boolean): void {
    if (!Number.isSafeInteger(slots) || slots < 0 || slots >= this.config.maxConnections) {
      throw new Error("reserved connections must leave ordinary capacity");
    }
    if (typeof eligible !== "function") throw new Error("connection classifier must be a function");
    this.reservation = slots === 0 ? undefined : { slots, eligible };
  }

  listen(port: number): void {
    checkPort(port);
    if (this.listeners.has(port)) throw new Error(`already listening on port ${port}`);
    this.listeners.add(port);
    this.accepts.set(port, []);
  }

  closeListener(port: number): void {
    this.listeners.delete(port);
    this.accepts.delete(port);
  }

  accept(port: number): ConnectionId | undefined {
    const queue = this.accepts.get(port);
    while (queue !== undefined && queue.length > 0) {
      const id = queue.shift()!;
      if (this.connections.has(id)) return id;
    }
    return undefined;
  }

  connect(peer: string, remotePort: number, nowMs: number, peerId = peer): ConnectionId {
    const localPort = this.allocateEphemeralPort(peerId, remotePort);
    return this.connectFromWithIsn(peer, localPort, remotePort, this.nextIsn(), nowMs, peerId);
  }

  connectFromWithIsn(
    peer: string,
    localPort: number,
    remotePort: number,
    isn: number,
    nowMs: number,
    peerId = peer,
  ): ConnectionId {
    checkPeer(peer);
    checkPeer(peerId);
    checkPort(localPort);
    checkPort(remotePort);
    checkNow(nowMs);
    if (!Number.isInteger(isn) || isn < 0 || isn > 0xffff_ffff) throw new Error("ISN must be a u32");
    this.ensureConnectionCapacity(peer, peerId);
    const key = connectionKey(peerId, localPort, remotePort);
    if (this.lookup.has(key)) throw new Error("connection already exists");
    const id = this.allocateConnectionId();
    const [connection, segments] = Connection.client(
      peer,
      localPort,
      remotePort,
      isn,
      nowMs,
      this.config,
      peerId,
    );
    this.lookup.set(key, id);
    this.connections.set(id, connection);
    this.syncTimer(id, connection);
    this.emit(id, segments);
    return id;
  }

  input(peer: string, bytes: Uint8Array, nowMs: number, peerId = peer): void {
    checkPeer(peer);
    checkPeer(peerId);
    checkNow(nowMs);
    const segment = Segment.decode(bytes);
    const key = connectionKey(peerId, segment.dstPort, segment.srcPort);
    let id = this.lookup.get(key);
    if (id === undefined) {
      if (
        segment.flags.has(Flags.Syn) &&
        !segment.flags.has(Flags.Ack) &&
        this.listeners.has(segment.dstPort)
      ) {
        if (!segment.supportsFipsVersion(FIPS_VERSION)) {
          this.emitReset(peer, segment);
          return;
        }
        this.ensureConnectionCapacity(peer, peerId);
        id = this.allocateConnectionId();
        const [connection, segments] = Connection.server(
          peer,
          segment,
          this.nextIsn(),
          nowMs,
          this.config,
          peerId,
        );
        this.lookup.set(key, id);
        this.connections.set(id, connection);
        this.syncTimer(id, connection);
        this.emit(id, segments);
        return;
      }
      if (!segment.flags.has(Flags.Rst)) this.emitReset(peer, segment);
      return;
    }

    const connection = this.connections.get(id);
    if (connection === undefined) throw new Error("connection lookup is inconsistent");
    // RFC 9293 3.10.7.3 and 3.10.7.4: reject stale handshake messages.
    const response = connection.handshakeResponse(segment);
    if (response !== undefined) {
      this.emit(id, [response]);
      return;
    }
    const update = connection.onSegment(segment, nowMs, this.config);
    if (update.accepted) {
      const queue = this.accepts.get(connection.localPort) ?? [];
      queue.push(id);
      this.accepts.set(connection.localPort, queue);
    }
    this.finishUpdate(id, update);
  }

  /**
   * Earliest time at which `poll` can advance a protocol timer.
   *
   * Returns `undefined` when all retained connections can sleep until incoming
   * datagrams or application writes.
   */
  nextPollAt(nowMs: number): number | undefined {
    checkNow(nowMs);
    if (this.timerConnections.size === 0) return undefined;
    let earliest: number | undefined;
    for (const id of this.timerConnections) {
      const connection = this.connections.get(id);
      if (connection === undefined) continue;
      const due = connection.nextPollAt(nowMs, this.config);
      if (due !== undefined && (earliest === undefined || due < earliest)) {
        earliest = due;
      }
    }
    return earliest;
  }

  poll(nowMs: number): void {
    checkNow(nowMs);
    if (this.timerConnections.size === 0) return;
    for (const id of [...this.timerConnections]) {
      const connection = this.connections.get(id);
      if (connection === undefined) {
        this.timerConnections.delete(id);
        continue;
      }
      this.finishUpdate(id, connection.poll(nowMs, this.config));
    }
  }

  write(id: ConnectionId, bytes: Uint8Array, nowMs: number): number {
    return this.writeWithMarker(id, bytes, nowMs).accepted;
  }

  /** Accept payload and return its ACK boundary; an empty payload is a barrier. */
  writeWithMarker(id: ConnectionId, bytes: Uint8Array, nowMs: number): WriteWithMarkerResult {
    checkNow(nowMs);
    const connection = this.requireConnection(id);
    const [accepted, segments] = connection.write(bytes, nowMs, this.config);
    const marker = connection.sendProgress.marker(id);
    this.syncTimer(id, connection);
    this.emit(id, segments);
    return { accepted, marker };
  }

  markerStatus(marker: SendMarker): MarkerStatus {
    const id = markerConnectionId(marker);
    const connection = id === undefined ? undefined : this.connections.get(id);
    return connection?.sendProgress.status(marker) ?? MarkerStatus.ConnectionGone;
  }

  read(id: ConnectionId, max: number, nowMs: number): Uint8Array {
    checkNow(nowMs);
    const connection = this.requireConnection(id);
    const [bytes, segments] = connection.read(max);
    this.syncTimer(id, connection);
    this.emit(id, segments);
    return bytes;
  }

  close(id: ConnectionId, nowMs: number): void {
    checkNow(nowMs);
    this.finishUpdate(id, this.requireConnection(id).close(nowMs, this.config));
  }

  /** Abort one retained tuple, emit one active reset, and release it immediately. */
  abort(id: ConnectionId): void {
    const connection = this.requireConnection(id);
    this.outbound = this.outbound.filter((outbound) => {
      if (outbound.peer !== connection.peer) return true;
      const segment = Segment.decode(outbound.bytes);
      return segment.srcPort !== connection.localPort || segment.dstPort !== connection.remotePort;
    });
    this.emit(id, [connection.resetSegment()]);
    this.removeConnection(id);
  }

  state(id: ConnectionId): State | undefined {
    return this.connections.get(id)?.state;
  }

  isReadClosed(id: ConnectionId): boolean {
    return this.connections.get(id)?.readClosed ?? true;
  }

  peer(id: ConnectionId): string | undefined {
    return this.connections.get(id)?.peer;
  }

  ports(id: ConnectionId): readonly [number, number] | undefined {
    const connection = this.connections.get(id);
    return connection === undefined ? undefined : [connection.localPort, connection.remotePort];
  }

  drainOutbound(): Outbound[] {
    const outbound = this.outbound;
    this.outbound = [];
    return outbound;
  }

  private finishUpdate(id: ConnectionId, update: ConnectionUpdate): void {
    this.emit(id, update.segments);
    if (update.closed) {
      this.removeConnection(id);
      return;
    }
    const connection = this.connections.get(id);
    if (connection !== undefined) this.syncTimer(id, connection);
  }

  private syncTimer(id: ConnectionId, connection: Connection): void {
    if (connection.hasActiveTimer()) this.timerConnections.add(id);
    else this.timerConnections.delete(id);
  }

  private emit(id: ConnectionId, segments: Segment[]): void {
    const peer = this.connections.get(id)?.peer;
    if (peer === undefined) return;
    for (const segment of segments) this.outbound.push({ peer, bytes: segment.encode() });
  }

  private emitReset(peer: string, incoming: Segment): void {
    this.outbound.push({ peer, bytes: resetResponse(incoming).encode() });
  }

  private removeConnection(id: ConnectionId): void {
    const connection = this.connections.get(id);
    if (connection === undefined) return;
    this.connections.delete(id);
    this.timerConnections.delete(id);
    this.lookup.delete(connectionKey(connection.peerId, connection.localPort, connection.remotePort));
  }

  private requireConnection(id: ConnectionId): Connection {
    const connection = this.connections.get(id);
    if (connection === undefined) throw new Error("unknown connection");
    return connection;
  }

  private ensureConnectionCapacity(peer: string, peerId: string): void {
    let peerConnections = 0;
    for (const connection of this.connections.values()) {
      if (connection.peerId === peerId) peerConnections += 1;
    }
    if (
      this.connections.size >= this.config.maxConnections ||
      peerConnections >= this.config.maxConnectionsPerPeer
    ) {
      throw new Error("connection limit reached");
    }
    const reservation = this.reservation;
    if (
      reservation !== undefined &&
      this.connections.size >= this.config.maxConnections - reservation.slots &&
      !reservation.eligible(peer)
    ) {
      throw new Error("connection limit reached");
    }
  }

  private allocateConnectionId(): ConnectionId {
    const id = this.nextConnectionId;
    this.nextConnectionId += 1;
    if (!Number.isSafeInteger(this.nextConnectionId)) this.nextConnectionId = 1;
    return id;
  }

  private allocateEphemeralPort(peer: string, remotePort: number): number {
    checkPeer(peer);
    checkPort(remotePort);
    for (let attempt = 0; attempt < 16_384; attempt += 1) {
      const port = this.nextEphemeralPort;
      this.nextEphemeralPort = port === 0xffff ? 49_152 : port + 1;
      if (!this.lookup.has(connectionKey(peer, port, remotePort))) return port;
    }
    throw new Error("no ephemeral port available");
  }

  private nextIsn(): number {
    const mask = 0xffff_ffff_ffff_ffffn;
    let value = this.isnState;
    value ^= (value << 13n) & mask;
    value ^= value >> 7n;
    value ^= (value << 17n) & mask;
    value &= mask;
    this.isnState = value > 0n ? value : 1n;
    return Number((value ^ (value >> 32n)) & 0xffff_ffffn);
  }
}

const checkPort = (port: number): void => {
  if (!Number.isInteger(port) || port <= 0 || port > 0xffff) {
    throw new Error("TCP/FIPS ports must be non-zero u16 values");
  }
};

const checkPeer = (peer: string): void => {
  if (peer.length === 0) throw new Error("FIPS peer identity must be non-empty");
};

const checkNow = (nowMs: number): void => {
  if (!Number.isSafeInteger(nowMs) || nowMs < 0) throw new Error("clock must be non-negative milliseconds");
};
