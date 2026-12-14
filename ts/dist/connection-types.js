import { u32 } from "./seq.js";
import { Flags } from "./wire.js";
// Reopening receive capacity is not a loss signal. Existing FIPS peers reduce
// their window while buffering out-of-order data; keep counting those ACKs.
// The caller must pass the scaled window before applying this segment's new value.
export const isDuplicateAckCandidate = (segment, sendUna, remoteWindow, scaledWindow = segment.window) => segment.ack === sendUna && segment.payload.length === 0 &&
    !segment.flags.has(Flags.Syn) && !segment.flags.has(Flags.Fin) &&
    scaledWindow <= remoteWindow;
export const localWindowScaleShift = (receiveBuffer) => {
    if (receiveBuffer <= 0xffff)
        return undefined;
    let shift = 1;
    while (shift < 14 && (0xffff << shift) < receiveBuffer)
        shift += 1;
    return shift;
};
export const shouldSendWindowUpdate = (count, previousWindow, currentWindow, lastAdvertisedWindow, minDelta, mss) => {
    if (count <= 0 || currentWindow <= previousWindow)
        return false;
    if (minDelta <= 1)
        return true;
    return lastAdvertisedWindow < mss || currentWindow - lastAdvertisedWindow >= minDelta;
};
export const openUpdate = (segments = []) => ({
    segments,
    accepted: false,
    closed: false,
});
export const trackedEnd = (segment) => u32(segment.seq +
    segment.payload.length +
    Number(segment.flags.has(Flags.Syn)) +
    Number(segment.flags.has(Flags.Fin)));
export const reassemblyEnd = (segment) => u32(segment.seq + segment.payload.length + Number(segment.fin));
export const computeNextPollAt = (nowMs, state) => {
    let earliest = state.closeDeadline;
    let transport;
    if (state.remoteWindow === 0 && (state.closeRequested || state.hasProbePayload)) {
        if (state.hasProbePayload || state.persistProbeCount >= state.maxRetransmissions) {
            transport = state.persistNextProbeMs ?? nowMs;
        }
    }
    else if (state.oldestUnackedSentAtMs !== undefined) {
        transport = state.oldestUnackedSentAtMs + state.rtoMs;
    }
    if (transport !== undefined && (earliest === undefined || transport < earliest))
        earliest = transport;
    if (state.unackedDataSegments > 0 && (earliest === undefined || nowMs < earliest))
        earliest = nowMs;
    return earliest;
};
export const buildReassemblyChunk = (seq, payload, fin, recvNxt, window, beforeFn, afterFn, distanceFn) => {
    const originalEnd = u32(seq + payload.length);
    let start = seq;
    let data = payload;
    if (beforeFn(start, recvNxt)) {
        const trim = distanceFn(start, recvNxt);
        data = trim >= data.length ? new Uint8Array() : data.subarray(trim);
        start = recvNxt;
    }
    const offset = distanceFn(recvNxt, start);
    if (afterFn(start, recvNxt) && offset >= window)
        return undefined;
    const allowed = Math.min(data.length, Math.max(0, window - offset));
    const keptFin = fin && allowed === data.length && originalEnd === u32(start + data.length);
    const chunk = { seq: start, payload: data.slice(0, allowed), fin: keptFin };
    return chunk.payload.length === 0 && !chunk.fin ? undefined : chunk;
};
