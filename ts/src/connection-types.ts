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
