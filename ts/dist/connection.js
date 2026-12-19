import { Reno } from "./reno.js";
import { RttEstimator } from "./rtt.js";
import { buildSegment, resetResponse } from "./segment.js";
import { after, before, beforeOrEqual, distance, inClosedInterval, u32 } from "./seq.js";
import { State } from "./types.js";
import { FIPS_VERSION, FlagSet, Flags } from "./wire.js";
import { buildReassemblyChunk, computeNextPollAt, isDuplicateAckCandidate, localWindowScaleShift, openUpdate, reassemblyEnd, shouldSendWindowUpdate, trackedEnd, } from "./connection-types.js";
import { PersistTimer } from "./persist.js";
import { resetAction } from "./reset.js";
import { SendProgress } from "./marker.js";
import { ByteQueue } from "./byte-queue.js";
export class Connection {
    peerId;
    state;
    peer;
    localPort;
    remotePort;
    readClosed = false;
    sendUna;
    sendNxt;
    recvNxt;
    remoteWindow = 0xffff;
    mss;
    receiveCapacity;
    maxTransmissions;
    windowUpdateMinBytes;
    ackEverySegments;
    offeredWindowScale;
    synAckWindowScale;
    recvWindowShift = 0;
    sendWindowShift = 0;
    lastAdvertisedWindow = 0;
    unackedDataSegments = 0;
    unackedBytes = 0;
    sendQueue = new ByteQueue();
    recvQueue = new ByteQueue();
    reassembly = [];
    unacked = [];
    rtt;
    reno;
    duplicateAcks = 0;
    rtoRecoveryUntil;
    closeRequested = false;
    persist = new PersistTimer();
    sendProgress = new SendProgress();
    finWait2UntilMs;
    timeWaitUntilMs;
    constructor(peer, localPort, remotePort, state, sendIsn, recvNxt, config, peerId) {
        this.peerId = peerId;
        this.peer = peer;
        this.localPort = localPort;
        this.remotePort = remotePort;
        this.state = state;
        this.sendUna = sendIsn;
        this.sendNxt = sendIsn;
        this.recvNxt = recvNxt;
        this.mss = config.mss;
        this.receiveCapacity = config.receiveBuffer;
        this.maxTransmissions = config.maxRetransmissions;
        this.windowUpdateMinBytes = config.windowUpdateMinBytes;
        this.ackEverySegments = config.ackEverySegments;
        this.offeredWindowScale = localWindowScaleShift(config.receiveBuffer);
        this.rtt = new RttEstimator(config.initialRtoMs, config.minRtoMs, config.maxRtoMs);
        this.reno = new Reno(this.mss, config.initialCwndSegments, Math.min(2, config.ackEverySegments));
    }
    static client(peer, localPort, remotePort, isn, nowMs, config, peerId = peer) {
        const connection = new Connection(peer, localPort, remotePort, State.SynSent, isn, 0, config, peerId);
        return [connection, [connection.sendTracked(new FlagSet(Flags.Syn), new Uint8Array(), nowMs)]];
    }
    static server(peer, syn, isn, nowMs, config, peerId = peer) {
        const connection = new Connection(peer, syn.dstPort, syn.srcPort, State.SynReceived, isn, u32(syn.seq + 1), config, peerId);
        const remoteShift = syn.windowScale();
        if (remoteShift !== undefined) {
            const localShift = connection.offeredWindowScale ?? 0;
            connection.sendWindowShift = remoteShift;
            connection.recvWindowShift = localShift;
            connection.synAckWindowScale = localShift;
        }
        connection.updateRemoteWindow(syn.window, nowMs);
        connection.negotiateMss(syn, config);
        return [connection, [connection.sendTracked(new FlagSet(Flags.Syn | Flags.Ack), new Uint8Array(), nowMs)]];
    }
    handshakeResponse(segment) {
        if (segment.flags.has(Flags.Rst))
            return undefined;
        if (this.state === State.SynSent) {
            if (segment.ack !== undefined && (!after(segment.ack, this.sendUna) || after(segment.ack, this.sendNxt))) {
                return resetResponse(segment);
            }
        }
        else if (segment.flags.has(Flags.Syn) && (this.state !== State.SynReceived || u32(segment.seq + 1) !== this.recvNxt)) {
            return this.ackSegment();
        }
        return undefined;
    }
    onSegment(segment, nowMs, config) {
        if (segment.flags.has(Flags.Rst)) {
            const action = resetAction(this.state, segment.seq, segment.ack, this.sendUna, this.sendNxt, this.recvNxt, this.availableWindow());
            if (action === "close")
                return { segments: [], accepted: false, closed: true };
            return openUpdate(action === "challenge" ? [this.ackSegment()] : []);
        }
        if (this.state === State.SynSent) {
            if (segment.flags.has(Flags.Syn) && segment.flags.has(Flags.Ack) &&
                segment.ack === this.sendNxt && segment.supportsFipsVersion(FIPS_VERSION)) {
                const remoteShift = segment.windowScale();
                if (this.offeredWindowScale !== undefined && remoteShift !== undefined) {
                    this.recvWindowShift = this.offeredWindowScale;
                    this.sendWindowShift = remoteShift;
                }
                this.updateRemoteWindow(segment.window, nowMs);
                this.negotiateMss(segment, config);
                this.applyAck(this.sendNxt, nowMs, false);
                this.recvNxt = u32(segment.seq + 1);
                this.state = State.Established;
                return openUpdate([this.ackSegment()]);
            }
            return openUpdate();
        }
        if (this.state === State.SynReceived) {
            if (segment.flags.has(Flags.Syn) && !segment.flags.has(Flags.Ack) && u32(segment.seq + 1) === this.recvNxt) {
                const retransmit = this.retransmitOldest(nowMs, false);
                return openUpdate(retransmit === undefined ? [] : [retransmit]);
            }
            if (segment.ack !== this.sendNxt)
                return openUpdate();
            this.applyAck(this.sendNxt, nowMs, false);
            this.updateRemoteWindow(this.scaledWindow(segment.window), nowMs);
            this.state = State.Established;
            const update = openUpdate();
            update.accepted = true;
            if (segment.payload.length > 0 || segment.flags.has(Flags.Fin)) {
                this.receiveStreamData(segment, nowMs, config, update.segments);
            }
            update.segments.push(...this.flushData(nowMs));
            return update;
        }
        const output = [];
        if (segment.ack !== undefined) {
            const previousUna = this.sendUna;
            const remoteWin = this.scaledWindow(segment.window);
            const duplicate = isDuplicateAckCandidate(segment, this.sendUna, this.remoteWindow, remoteWin);
            const outcome = this.applyAck(segment.ack, nowMs, duplicate);
            if (outcome.retransmit !== undefined)
                output.push(outcome.retransmit);
            if (outcome.finAcked) {
                if (this.state === State.FinWait1) {
                    this.state = State.FinWait2;
                    this.finWait2UntilMs = deadlineAfter(nowMs, config.finWait2Ms);
                }
                else if (this.state === State.Closing)
                    this.enterTimeWait(nowMs, config);
                else if (this.state === State.LastAck)
                    return { segments: output, accepted: false, closed: true };
            }
            if (inClosedInterval(segment.ack, this.sendUna, this.sendNxt)) {
                this.updateRemoteWindow(remoteWin, nowMs);
            }
            const oldest = this.unacked[0];
            if (after(this.sendUna, previousUna) && this.rtoRecoveryUntil !== undefined &&
                this.remoteWindow > 0 && oldest !== undefined && oldest.transmissions < config.maxRetransmissions) {
                output.push(this.retransmitOldest(nowMs, false));
            }
        }
        if (segment.payload.length > 0 || segment.flags.has(Flags.Fin)) {
            this.receiveStreamData(segment, nowMs, config, output);
        }
        output.push(...this.flushData(nowMs));
        return openUpdate(output);
    }
    write(bytes, nowMs, config) {
        if ((this.state !== State.Established && this.state !== State.CloseWait) || this.closeRequested) {
            throw new Error(`write is invalid in ${this.state}`);
        }
        const accepted = Math.min(bytes.length, Math.max(0, config.sendBuffer - (this.sendQueue.length + this.unackedBytes)));
        this.sendQueue.push(bytes.subarray(0, accepted));
        this.sendProgress.accept(accepted);
        return [accepted, this.flushData(nowMs)];
    }
    read(max) {
        if (!Number.isSafeInteger(max) || max < 0)
            throw new Error("read maximum must be non-negative");
        const previousWindow = this.availableWindow();
        const count = Math.min(max, this.recvQueue.length);
        const bytes = this.recvQueue.take(count);
        const currentWindow = this.availableWindow();
        const shouldUpdate = this.state !== State.SynSent && this.state !== State.SynReceived && this.state !== State.TimeWait &&
            shouldSendWindowUpdate(count, previousWindow, currentWindow, this.lastAdvertisedWindow, this.windowUpdateMinBytes, this.mss);
        return [bytes, shouldUpdate ? [this.ackSegment()] : []];
    }
    close(nowMs, config) {
        if (this.state === State.Established || this.state === State.CloseWait) {
            this.closeRequested = true;
            return openUpdate(this.flushData(nowMs));
        }
        if (this.state === State.SynSent || this.state === State.SynReceived) {
            return { segments: [], accepted: false, closed: true };
        }
        void config;
        return openUpdate();
    }
    closeDeadline() {
        return this.state === State.FinWait2 ? this.finWait2UntilMs : this.state === State.TimeWait ? this.timeWaitUntilMs : undefined;
    }
    hasActiveTimer() {
        return this.unacked.length > 0 || this.sendQueue.length > 0 || this.unackedDataSegments > 0 ||
            this.closeDeadline() !== undefined || (this.remoteWindow === 0 && this.closeRequested);
    }
    nextPollAt(nowMs, config) {
        return computeNextPollAt(nowMs, {
            closeDeadline: this.closeDeadline(), remoteWindow: this.remoteWindow, closeRequested: this.closeRequested,
            hasProbePayload: this.sendQueue.length > 0 || this.unackedBytes > 0,
            persistProbeCount: this.persist.probeCount(), persistNextProbeMs: this.persist.nextProbeMs(),
            maxRetransmissions: config.maxRetransmissions, oldestUnackedSentAtMs: this.unacked[0]?.sentAtMs,
            rtoMs: this.rtt.timeoutMs(), unackedDataSegments: this.unackedDataSegments,
        });
    }
    poll(nowMs, config) {
        const closeDeadline = this.closeDeadline();
        if (closeDeadline !== undefined && nowMs >= closeDeadline) {
            return { segments: [], accepted: false, closed: true };
        }
        const segments = [];
        if (this.remoteWindow === 0 && this.hasZeroWindowWork()) {
            const action = this.persist.action(nowMs, config);
            if (action === "abort")
                return { segments, accepted: false, closed: true };
            if (action === "probe") {
                const probe = this.zeroWindowProbe(nowMs);
                if (probe !== undefined) {
                    segments.push(probe);
                    this.persist.onProbe(nowMs, config);
                }
            }
            return openUpdate(segments);
        }
        const oldest = this.unacked[0];
        if (oldest !== undefined && nowMs >= oldest.sentAtMs + this.rtt.timeoutMs()) {
            if (oldest.transmissions >= config.maxRetransmissions) {
                return { segments, accepted: false, closed: true };
            }
            this.rtoRecoveryUntil ??= this.sendNxt;
            this.reno.onTimeout(distance(this.sendUna, this.sendNxt));
            this.rtt.onTimeout();
            const retransmit = this.retransmitOldest(nowMs, true);
            if (retransmit !== undefined)
                segments.push(retransmit);
        }
        segments.push(...this.flushData(nowMs));
        if (this.unackedDataSegments > 0 && segments.length === 0)
            segments.push(this.ackSegment());
        return openUpdate(segments);
    }
    applyAck(ack, nowMs, duplicateCandidate) {
        if (after(ack, this.sendNxt) || before(ack, this.sendUna))
            return { finAcked: false };
        if (ack === this.sendUna) {
            if (duplicateCandidate && this.unacked.length > 0) {
                this.duplicateAcks = Math.min(0xff, this.duplicateAcks + 1);
                this.reno.onDuplicateAck();
                if (this.duplicateAcks === 3) {
                    this.reno.onFastLoss(distance(this.sendUna, this.sendNxt));
                    const retransmit = this.retransmitOldest(nowMs, false);
                    return retransmit === undefined ? { finAcked: false } : { finAcked: false, retransmit };
                }
            }
            else
                this.duplicateAcks = 0;
            return { finAcked: false };
        }
        this.duplicateAcks = 0;
        let ackedPayload = 0;
        let finAcked = false;
        let rttSample;
        while (this.unacked[0] !== undefined && beforeOrEqual(trackedEnd(this.unacked[0]), ack)) {
            const tracked = this.unacked.shift();
            ackedPayload += tracked.payload.length;
            this.unackedBytes -= tracked.payload.length;
            finAcked ||= tracked.flags.has(Flags.Fin);
            if (this.rtt.canSample(trackedEnd(tracked)))
                rttSample = Math.max(0, nowMs - tracked.sentAtMs);
        }
        const first = this.unacked[0];
        if (first !== undefined && before(first.seq, ack) && before(ack, trackedEnd(first)) &&
            !first.flags.has(Flags.Syn) && !first.flags.has(Flags.Fin)) {
            const count = Math.min(distance(first.seq, ack), first.payload.length);
            first.payload = first.payload.slice(count);
            first.seq = ack;
            ackedPayload += count;
            this.unackedBytes -= count;
        }
        this.sendUna = ack;
        if (this.rtoRecoveryUntil !== undefined && !before(ack, this.rtoRecoveryUntil))
            this.rtoRecoveryUntil = undefined;
        if (rttSample !== undefined)
            this.rtt.sample(rttSample);
        this.reno.onAck(ackedPayload);
        this.sendProgress.acknowledge(ackedPayload);
        return { finAcked };
    }
    receiveStreamData(segment, nowMs, config, output) {
        const previousRecvNxt = this.recvNxt;
        this.insertReceived(segment.seq, segment.payload, segment.flags.has(Flags.Fin), config, nowMs);
        this.drainReassembly(nowMs, config);
        const mustAck = this.ackEverySegments <= 1 || segment.flags.has(Flags.Fin) || this.readClosed ||
            this.recvNxt === previousRecvNxt || this.reassembly.length > 0 ||
            segment.payload.length < this.mss || this.unackedDataSegments + 1 >= this.ackEverySegments;
        if (mustAck)
            output.push(this.ackSegment());
        else
            this.unackedDataSegments += 1;
    }
    insertReceived(seq, payload, fin, config, nowMs) {
        const chunk = buildReassemblyChunk(seq, payload, fin, this.recvNxt, this.availableWindow(), before, after, distance);
        if (chunk === undefined)
            return;
        // A gap filler needs no free out-of-order slot. The chunk already fits the receive window.
        if (chunk.seq === this.recvNxt) {
            this.recvQueue.push(chunk.payload);
            this.recvNxt = reassemblyEnd(chunk);
            if (chunk.fin)
                this.onRemoteFin(nowMs, config);
            return;
        }
        if (this.reassembly.some((existing) => existing.seq === chunk.seq && reassemblyEnd(existing) === reassemblyEnd(chunk)))
            return;
        if (this.reassembly.length < config.maxReassemblySegments)
            this.reassembly.push(chunk);
    }
    drainReassembly(nowMs, config) {
        for (;;) {
            for (let index = this.reassembly.length - 1; index >= 0; index -= 1) {
                const segment = this.reassembly[index];
                if (beforeOrEqual(reassemblyEnd(segment), this.recvNxt) &&
                    !(segment.fin && reassemblyEnd(segment) === u32(this.recvNxt + 1))) {
                    this.reassembly.splice(index, 1);
                }
            }
            const index = this.reassembly.findIndex((segment) => segment.seq === this.recvNxt || before(segment.seq, this.recvNxt));
            if (index < 0)
                break;
            const segment = this.reassembly.splice(index, 1)[0];
            if (before(segment.seq, this.recvNxt)) {
                const trim = Math.min(distance(segment.seq, this.recvNxt), segment.payload.length);
                segment.payload = segment.payload.slice(trim);
                segment.seq = this.recvNxt;
            }
            const accepted = Math.min(config.receiveBuffer - this.recvQueue.length, segment.payload.length);
            this.recvQueue.push(segment.payload.subarray(0, accepted));
            this.recvNxt = u32(this.recvNxt + accepted);
            segment.payload = segment.payload.slice(accepted);
            if (segment.payload.length > 0) {
                segment.seq = this.recvNxt;
                this.reassembly.push(segment);
                break;
            }
            if (segment.fin) {
                this.recvNxt = u32(this.recvNxt + 1);
                this.onRemoteFin(nowMs, config);
            }
        }
    }
    onRemoteFin(nowMs, config) {
        this.readClosed = true;
        if (this.state === State.Established)
            this.state = State.CloseWait;
        else if (this.state === State.FinWait1)
            this.state = State.Closing;
        else if (this.state === State.FinWait2)
            this.enterTimeWait(nowMs, config);
    }
    enterTimeWait(nowMs, config) {
        this.state = State.TimeWait;
        this.finWait2UntilMs = undefined;
        this.timeWaitUntilMs = deadlineAfter(nowMs, config.timeWaitMs);
    }
    resetSegment() {
        return buildSegment(this.localPort, this.remotePort, this.sendNxt, this.recvNxt, 0, this.mss, new FlagSet(Flags.Rst), new Uint8Array());
    }
    sendTracked(flags, payload, nowMs) {
        const tracked = {
            seq: this.sendNxt, flags, payload: payload.slice(), sentAtMs: nowMs, transmissions: 1,
        };
        this.sendNxt = trackedEnd(tracked);
        const segment = this.segmentFor(tracked);
        this.unacked.push(tracked);
        this.unackedBytes += tracked.payload.length;
        return segment;
    }
    retransmitOldest(nowMs, timeout) {
        const tracked = this.unacked[0];
        if (tracked === undefined || tracked.transmissions >= this.maxTransmissions)
            return undefined;
        this.rtt.onRetransmit(this.sendNxt);
        tracked.sentAtMs = nowMs;
        tracked.transmissions = Math.min(0xff, tracked.transmissions + 1);
        if (timeout)
            this.duplicateAcks = 0;
        return this.segmentFor(tracked);
    }
    flushData(nowMs) {
        if (this.state !== State.Established && this.state !== State.CloseWait)
            return [];
        const output = [];
        for (;;) {
            const inFlight = distance(this.sendUna, this.sendNxt);
            const available = Math.max(0, Math.min(this.remoteWindow, this.reno.window()) - inFlight);
            if (available === 0 || this.sendQueue.length === 0)
                break;
            const count = Math.min(available, this.mss, this.sendQueue.length);
            output.push(this.sendTracked(new FlagSet(Flags.Ack | Flags.Psh), this.sendQueue.take(count), nowMs));
        }
        if (this.closeRequested && this.sendQueue.length === 0) {
            const inFlight = distance(this.sendUna, this.sendNxt);
            if (Math.max(0, Math.min(this.remoteWindow, this.reno.window()) - inFlight) > 0) {
                this.closeRequested = false;
                this.state = this.state === State.Established ? State.FinWait1 : State.LastAck;
                output.push(this.sendTracked(new FlagSet(Flags.Fin | Flags.Ack), new Uint8Array(), nowMs));
            }
        }
        return output;
    }
    hasZeroWindowWork() {
        return this.closeRequested || this.sendQueue.length > 0 || this.unackedBytes > 0;
    }
    zeroWindowProbe(nowMs) {
        const unacked = this.unacked.find((segment) => segment.payload.length > 0);
        if (unacked !== undefined) {
            this.rtt.onRetransmit(this.sendNxt);
            return this.segment(unacked.seq, new FlagSet(Flags.Ack | Flags.Psh), unacked.payload.slice(0, 1));
        }
        const byte = this.sendQueue.shift();
        return byte === undefined ? undefined : this.sendTracked(new FlagSet(Flags.Ack | Flags.Psh), Uint8Array.of(byte), nowMs);
    }
    updateRemoteWindow(window, nowMs) {
        this.remoteWindow = window;
        this.persist.update(window, nowMs, this.rtt.timeoutMs());
    }
    scaledWindow(rawWindow) {
        return rawWindow * (1 << this.sendWindowShift);
    }
    segment(seq, flags, payload) {
        const isSyn = flags.has(Flags.Syn);
        const windowU16 = this.availableWindowU16(isSyn);
        if (flags.has(Flags.Ack)) {
            this.unackedDataSegments = 0;
            this.lastAdvertisedWindow = isSyn ? windowU16 : windowU16 * (1 << this.recvWindowShift);
        }
        const windowScale = isSyn
            ? (flags.has(Flags.Ack) ? this.synAckWindowScale : this.offeredWindowScale)
            : undefined;
        return buildSegment(this.localPort, this.remotePort, seq, this.recvNxt, windowU16, this.mss, flags, payload, windowScale);
    }
    ackSegment() {
        return this.segment(this.sendNxt, new FlagSet(Flags.Ack), new Uint8Array());
    }
    segmentFor(tracked) {
        return this.segment(tracked.seq, tracked.flags, tracked.payload);
    }
    negotiateMss(segment, config) {
        this.mss = Math.max(1, Math.min(segment.maxSegmentSize() ?? 1024, config.mss));
        this.reno.setMss(this.mss);
    }
    availableWindow() {
        const reassemblyBytes = this.reassembly.length === 0
            ? 0
            : this.reassembly.reduce((sum, segment) => sum + segment.payload.length, 0);
        return Math.max(0, this.receiveCapacity - this.recvQueue.length - reassemblyBytes);
    }
    availableWindowU16(isSyn = false) {
        const avail = this.availableWindow();
        if (isSyn || this.recvWindowShift === 0)
            return Math.min(0xffff, avail);
        return Math.min(0xffff, Math.floor(avail / (1 << this.recvWindowShift)));
    }
}
const deadlineAfter = (nowMs, durationMs) => Math.min(Number.MAX_SAFE_INTEGER, nowMs + durationMs);
