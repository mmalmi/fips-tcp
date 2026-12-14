import { FlagSet, Segment } from "./wire.js";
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
export declare const isDuplicateAckCandidate: (segment: Segment, sendUna: number, remoteWindow: number, scaledWindow?: number) => boolean;
export declare const localWindowScaleShift: (receiveBuffer: number) => number | undefined;
export declare const shouldSendWindowUpdate: (count: number, previousWindow: number, currentWindow: number, lastAdvertisedWindow: number, minDelta: number, mss: number) => boolean;
export declare const openUpdate: (segments?: Segment[]) => ConnectionUpdate;
export declare const trackedEnd: (segment: TrackedSegment) => number;
export declare const reassemblyEnd: (segment: ReassemblySegment) => number;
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
export declare const computeNextPollAt: (nowMs: number, state: PollDeadlineState) => number | undefined;
export declare const buildReassemblyChunk: (seq: number, payload: Uint8Array, fin: boolean, recvNxt: number, window: number, beforeFn: (a: number, b: number) => boolean, afterFn: (a: number, b: number) => boolean, distanceFn: (a: number, b: number) => number) => ReassemblySegment | undefined;
