import { Config, ConnectionId, State } from "./types.js";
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
    registerService(port: number, handler: (context: FipsServiceContext) => Promise<void> | void): () => void;
    sendDatagram(args: {
        dst: string;
        srcPort?: number;
        dstPort: number;
        payload: Uint8Array;
    }): Promise<void>;
}
/** One FSP service with an automatically matching internal TCP listener. */
export declare class FipsTcpEndpoint {
    private readonly endpoint;
    private readonly fspServicePort;
    private readonly stack;
    private readonly unregister;
    private readonly peerQueues;
    private disposed;
    constructor(endpoint: FipsDatagramEndpoint, fspServicePort: number, config?: Partial<Config>, isnSeed?: bigint | number);
    accept(): Promise<ConnectionId | undefined>;
    /** Local allocation priority over authenticated identities, not authorization. */
    setConnectionReservation(slots: number, eligible: (peer: string) => boolean): Promise<void>;
    connect(peer: string, nowMs?: number): Promise<ConnectionId>;
    write(id: ConnectionId, bytes: Uint8Array, nowMs?: number): Promise<number>;
    /** Accept payload and return an opaque cumulative TCP-ACK boundary. */
    writeWithMarker(id: ConnectionId, bytes: Uint8Array, nowMs?: number): Promise<WriteWithMarkerResult>;
    markerStatus(marker: SendMarker): Promise<MarkerStatus>;
    read(id: ConnectionId, max: number, nowMs?: number): Promise<Uint8Array>;
    close(id: ConnectionId, nowMs?: number): Promise<void>;
    /** Abort a stream after an application-level graceful shutdown deadline. */
    abort(id: ConnectionId): Promise<void>;
    /** Earliest millisecond timestamp at which `poll()` has timer work, or `undefined` when idle. */
    nextPollAt(nowMs?: number): number | undefined;
    poll(nowMs?: number): Promise<void>;
    state(id: ConnectionId): Promise<State | undefined>;
    isReadClosed(id: ConnectionId): Promise<boolean>;
    /** Return the authenticated FIPS identity bound to this stream. */
    peer(id: ConnectionId): Promise<string | undefined>;
    /** Return the stream's internal `[local, remote]` TCP ports. */
    ports(id: ConnectionId): Promise<readonly [number, number] | undefined>;
    dispose(): Promise<void>;
    private flush;
    private dispatchOutbound;
    private drainPeerQueue;
}
