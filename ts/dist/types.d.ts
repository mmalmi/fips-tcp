export interface Config {
    mss: number;
    receiveBuffer: number;
    sendBuffer: number;
    maxConnections: number;
    /** Retained connections allowed for one authenticated carrier peer. */
    maxConnectionsPerPeer: number;
    maxReassemblySegments: number;
    initialRtoMs: number;
    minRtoMs: number;
    maxRtoMs: number;
    /** Total transmissions per tracked segment, including its initial send.
     * Zero-window persistence has a separate probe budget. */
    maxRetransmissions: number;
    /** Maximum retention after the peer ACKs our FIN without sending its FIN. */
    finWait2Ms: number;
    timeWaitMs: number;
    /** Initial congestion window in MSS multiples (default 2; RFC 6928 uses 10). */
    initialCwndSegments: number;
    /** Minimum newly freed receive window before read() emits an unsolicited ACK (default 1). */
    windowUpdateMinBytes: number;
    /** Emit an ACK after this many in-order full-sized data segments (default 1; RFC 9293 uses 2). */
    ackEverySegments: number;
}
export declare const DEFAULT_CONFIG: Readonly<Config>;
export declare const MAX_WINDOW_SCALE_SHIFT = 14;
export declare const MAX_RECEIVE_BUFFER: number;
export declare enum State {
    SynSent = "syn-sent",
    SynReceived = "syn-received",
    Established = "established",
    FinWait1 = "fin-wait-1",
    FinWait2 = "fin-wait-2",
    CloseWait = "close-wait",
    Closing = "closing",
    LastAck = "last-ack",
    TimeWait = "time-wait"
}
export type ConnectionId = number;
export interface Outbound {
    peer: string;
    bytes: Uint8Array;
}
export declare function makeConfig(overrides?: Partial<Config>): Config;
