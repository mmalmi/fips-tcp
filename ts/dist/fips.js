import { Stack } from "./stack.js";
const MAX_PENDING_SENDS_PER_PEER = 2048;
/** One FSP service with an automatically matching internal TCP listener. */
export class FipsTcpEndpoint {
    endpoint;
    fspServicePort;
    stack;
    unregister;
    peerQueues = new Map();
    disposed = false;
    constructor(endpoint, fspServicePort, config = {}, isnSeed = 1n) {
        this.endpoint = endpoint;
        this.fspServicePort = fspServicePort;
        checkFspServicePort(fspServicePort);
        this.stack = new Stack(config, isnSeed);
        this.stack.listen(fspServicePort);
        this.unregister = endpoint.registerService(fspServicePort, async (context) => {
            if (this.disposed)
                return;
            const id = fipsPeerId(context.src);
            if (context.peerId !== undefined && context.peerId !== id)
                return;
            this.stack.input(context.src, context.payload, Date.now(), context.peerId ?? id);
            await this.flush(false);
        });
    }
    async accept() {
        return this.stack.accept(this.fspServicePort);
    }
    /** Local allocation priority over authenticated identities, not authorization. */
    async setConnectionReservation(slots, eligible) {
        this.stack.setConnectionReservation(slots, eligible);
    }
    async connect(peer, nowMs = Date.now()) {
        const id = this.stack.connect(peer, this.fspServicePort, nowMs, fipsPeerId(peer));
        try {
            await this.flush(true);
        }
        catch (error) {
            // SYN-SENT closes synchronously. The caller never received this ID, so
            // release it before preserving the original endpoint send failure.
            try {
                this.stack.close(id, nowMs);
            }
            catch {
                // The send failure remains the actionable boundary error.
            }
            throw error;
        }
        return id;
    }
    async write(id, bytes, nowMs = Date.now()) {
        const accepted = this.stack.write(id, bytes, nowMs);
        await this.flush(true);
        return accepted;
    }
    /** Accept payload and return an opaque cumulative TCP-ACK boundary. */
    async writeWithMarker(id, bytes, nowMs = Date.now()) {
        const result = this.stack.writeWithMarker(id, bytes, nowMs);
        await this.flush(true);
        return result;
    }
    async markerStatus(marker) {
        return this.stack.markerStatus(marker);
    }
    async read(id, max, nowMs = Date.now()) {
        const bytes = this.stack.read(id, max, nowMs);
        await this.flush(true);
        return bytes;
    }
    async close(id, nowMs = Date.now()) {
        this.stack.close(id, nowMs);
        await this.flush(true);
    }
    /** Abort a stream after an application-level graceful shutdown deadline. */
    async abort(id) {
        this.stack.abort(id);
        await this.flush(true);
    }
    /** Earliest millisecond timestamp at which `poll()` has timer work, or `undefined` when idle. */
    nextPollAt(nowMs = Date.now()) {
        return this.stack.nextPollAt(nowMs);
    }
    async poll(nowMs = Date.now()) {
        this.stack.poll(nowMs);
        // Dispatch outbound per-peer without stalling poll() behind an unreachable peer's send.
        this.dispatchOutbound(this.stack.drainOutbound());
    }
    async state(id) {
        return this.stack.state(id);
    }
    async isReadClosed(id) {
        return this.stack.isReadClosed(id);
    }
    /** Return the authenticated FIPS identity bound to this stream. */
    async peer(id) {
        return this.stack.peer(id);
    }
    /** Return the stream's internal `[local, remote]` TCP ports. */
    async ports(id) {
        return this.stack.ports(id);
    }
    async dispose() {
        this.disposed = true;
        this.unregister();
        const drains = [];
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
    async flush(propagateErrors) {
        const promises = this.dispatchOutbound(this.stack.drainOutbound());
        if (promises.length === 0)
            return;
        if (propagateErrors) {
            await Promise.all(promises);
            return;
        }
        await Promise.allSettled(promises);
    }
    dispatchOutbound(outbound) {
        if (outbound.length === 0)
            return [];
        const promises = [];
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
            let resolve;
            let reject;
            const done = new Promise((res, rej) => {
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
    async drainPeerQueue(peer, queue) {
        queue.draining = true;
        try {
            while (!this.disposed && queue.head < queue.items.length) {
                const item = queue.items[queue.head++];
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
                }
                catch (error) {
                    item.reject(error);
                }
            }
        }
        finally {
            queue.draining = false;
            if (queue.head >= queue.items.length && this.peerQueues.get(peer) === queue) {
                this.peerQueues.delete(peer);
            }
        }
    }
}
/** Structural endpoints may also use opaque, case-sensitive peer names. */
function fipsPeerId(peer) {
    return /^(?:02|03)?[0-9a-f]{64}$/i.test(peer) ? peer.slice(-64).toLowerCase() : undefined;
}
function checkFspServicePort(port) {
    if (!Number.isInteger(port) || port <= 0 || port > 0xffff) {
        throw new Error("FIPS service port must be an integer between 1 and 65535");
    }
}
