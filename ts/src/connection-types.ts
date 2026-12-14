import { u32 } from "./seq.js";
import { FlagSet, Flags, Segment } from "./wire.js";

export interface TrackedSegment {
  seq: number;
  flags: FlagSet;
  payload: Uint8Array;
  sentAtMs: number;
  transmissions: number;
}

export interface ReassemblySegment {
  seq: number;
  payload: Uint8Array;
  fin: boolean;
}

export interface ConnectionUpdate {
  segments: Segment[];
  accepted: boolean;
  closed: boolean;
}

export interface AckOutcome {
  finAcked: boolean;
  retransmit?: Segment;
}

// Reopening receive capacity is not a loss signal. Existing FIPS peers reduce
// their window while buffering out-of-order data; keep counting those ACKs.
// The caller must pass the scaled window before applying this segment's new value.
export const isDuplicateAckCandidate = (
  segment: Segment,
  sendUna: number,
  remoteWindow: number,
  scaledWindow = segment.window,
): boolean =>
  segment.ack === sendUna && segment.payload.length === 0 &&
  !segment.flags.has(Flags.Syn) && !segment.flags.has(Flags.Fin) &&
  scaledWindow <= remoteWindow;

export const localWindowScaleShift = (receiveBuffer: number): number | undefined => {
  if (receiveBuffer <= 0xffff) return undefined;
  let shift = 1;
  while (shift < 14 && (0xffff << shift) < receiveBuffer) shift += 1;
  return shift;
};

export const shouldSendWindowUpdate = (
  count: number,
  previousWindow: number,
  currentWindow: number,
  lastAdvertisedWindow: number,
  minDelta: number,
  mss: number,
): boolean => {
  if (count <= 0 || currentWindow <= previousWindow) return false;
  if (minDelta <= 1) return true;
  return lastAdvertisedWindow < mss || currentWindow - lastAdvertisedWindow >= minDelta;
};

export const openUpdate = (segments: Segment[] = []): ConnectionUpdate => ({
  segments,
  accepted: false,
  closed: false,
});

export const trackedEnd = (segment: TrackedSegment): number =>
  u32(
    segment.seq +
      segment.payload.length +
      Number(segment.flags.has(Flags.Syn)) +
      Number(segment.flags.has(Flags.Fin)),
  );

export const reassemblyEnd = (segment: ReassemblySegment): number =>
  u32(segment.seq + segment.payload.length + Number(segment.fin));

export interface PollDeadlineState {
  closeDeadline: number | undefined;
  remoteWindow: number;
  closeRequested: boolean;
  hasProbePayload: boolean;
  persistProbeCount: number;
  persistNextProbeMs: number | undefined;
  maxRetransmissions: number;
  oldestUnackedSentAtMs: number | undefined;
  rtoMs: number;
  unackedDataSegments: number;
}

export const computeNextPollAt = (nowMs: number, state: PollDeadlineState): number | undefined => {
  let earliest = state.closeDeadline;
  let transport: number | undefined;
  if (state.remoteWindow === 0 && (state.closeRequested || state.hasProbePayload)) {
    if (state.hasProbePayload || state.persistProbeCount >= state.maxRetransmissions) {
      transport = state.persistNextProbeMs ?? nowMs;
    }
  } else if (state.oldestUnackedSentAtMs !== undefined) {
    transport = state.oldestUnackedSentAtMs + state.rtoMs;
  }
  if (transport !== undefined && (earliest === undefined || transport < earliest)) earliest = transport;
  if (state.unackedDataSegments > 0 && (earliest === undefined || nowMs < earliest)) earliest = nowMs;
  return earliest;
};

export const buildReassemblyChunk = (
  seq: number,
  payload: Uint8Array,
  fin: boolean,
  recvNxt: number,
  window: number,
  beforeFn: (a: number, b: number) => boolean,
  afterFn: (a: number, b: number) => boolean,
  distanceFn: (a: number, b: number) => number,
): ReassemblySegment | undefined => {
  const originalEnd = u32(seq + payload.length);
  let start = seq;
  let data = payload;
  if (beforeFn(start, recvNxt)) {
    const trim = distanceFn(start, recvNxt);
    data = trim >= data.length ? new Uint8Array() : data.subarray(trim);
    start = recvNxt;
  }
  const offset = distanceFn(recvNxt, start);
  if (afterFn(start, recvNxt) && offset >= window) return undefined;
  const allowed = Math.min(data.length, Math.max(0, window - offset));
  const keptFin = fin && allowed === data.length && originalEnd === u32(start + data.length);
  const chunk: ReassemblySegment = { seq: start, payload: data.slice(0, allowed), fin: keptFin };
  return chunk.payload.length === 0 && !chunk.fin ? undefined : chunk;
};
