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

export const DEFAULT_CONFIG: Readonly<Config> = Object.freeze({
  mss: 1024,
  receiveBuffer: 0xffff,
  sendBuffer: 1024 * 1024,
  maxConnections: 1024,
  maxConnectionsPerPeer: Number.MAX_SAFE_INTEGER,
  maxReassemblySegments: 128,
  initialRtoMs: 1000,
  minRtoMs: 200,
  maxRtoMs: 60_000,
  maxRetransmissions: 8,
  finWait2Ms: 60_000,
  timeWaitMs: 30_000,
  initialCwndSegments: 2,
  windowUpdateMinBytes: 1,
  ackEverySegments: 1,
});

export const MAX_WINDOW_SCALE_SHIFT = 14;
export const MAX_RECEIVE_BUFFER = 0xffff << MAX_WINDOW_SCALE_SHIFT;

export enum State {
  SynSent = "syn-sent",
  SynReceived = "syn-received",
  Established = "established",
  FinWait1 = "fin-wait-1",
  FinWait2 = "fin-wait-2",
  CloseWait = "close-wait",
  Closing = "closing",
  LastAck = "last-ack",
  TimeWait = "time-wait",
}

export type ConnectionId = number;

export interface Outbound {
  peer: string;
  bytes: Uint8Array;
}

const positiveInteger = (value: number, name: string): void => {
  if (!Number.isSafeInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer`);
};

export function makeConfig(overrides: Partial<Config> = {}): Config {
  const config = { ...DEFAULT_CONFIG, ...overrides };
  positiveInteger(config.mss, "MSS");
  if (config.mss > 0xffff) throw new Error("MSS must fit in a u16");
  positiveInteger(config.receiveBuffer, "receive buffer");
  if (config.receiveBuffer > MAX_RECEIVE_BUFFER) {
    throw new Error(`receive buffer must be at most ${MAX_RECEIVE_BUFFER} bytes`);
  }
  positiveInteger(config.initialCwndSegments, "initial congestion window");
  if (config.initialCwndSegments > 64) throw new Error("initial congestion window must be at most 64 segments");
  positiveInteger(config.windowUpdateMinBytes, "window update threshold");
  positiveInteger(config.ackEverySegments, "ACK cadence");
  if (config.ackEverySegments > 16) throw new Error("ACK cadence must be at most 16 segments");
  positiveInteger(config.sendBuffer, "send buffer");
  positiveInteger(config.maxConnections, "connection limit");
  positiveInteger(config.maxConnectionsPerPeer, "per-peer connection limit");
  positiveInteger(config.maxReassemblySegments, "reassembly segment limit");
  positiveInteger(config.initialRtoMs, "initial RTO");
  positiveInteger(config.minRtoMs, "minimum RTO");
  positiveInteger(config.maxRtoMs, "maximum RTO");
  positiveInteger(config.maxRetransmissions, "retransmission limit");
  if (config.maxRetransmissions > 0xff) throw new Error("retransmission limit must fit in a u8");
  positiveInteger(config.finWait2Ms, "FIN-WAIT-2 duration");
  if (config.initialRtoMs < config.minRtoMs || config.maxRtoMs < config.initialRtoMs) {
    throw new Error("invalid retransmission timeout bounds");
  }
  if (!Number.isSafeInteger(config.timeWaitMs) || config.timeWaitMs < 0) {
    throw new Error("TIME-WAIT duration must be a non-negative integer");
  }
  return config;
}
