const EMPTY = new Uint8Array(0);
/** O(1)-amortized FIFO byte queue backed by owned Uint8Array chunks. */
export class ByteQueue {
    chunks = [];
    head = 0;
    offset = 0;
    total = 0;
    get length() {
        return this.total;
    }
    push(bytes) {
        if (bytes.length === 0)
            return;
        this.chunks.push(bytes.slice());
        this.total += bytes.length;
    }
    take(count) {
        const n = Math.min(count, this.total);
        if (n <= 0)
            return new Uint8Array(0);
        const first = this.chunks[this.head];
        const firstAvail = first.length - this.offset;
        if (n === firstAvail && this.offset === 0) {
            this.chunks[this.head] = EMPTY;
            this.head += 1;
            this.total -= n;
            this.compact();
            return first;
        }
        if (n <= firstAvail) {
            const out = first.slice(this.offset, this.offset + n);
            this.offset += n;
            if (this.offset === first.length) {
                this.chunks[this.head] = EMPTY;
                this.head += 1;
                this.offset = 0;
                this.compact();
            }
            this.total -= n;
            return out;
        }
        const out = new Uint8Array(n);
        let written = 0;
        while (written < n) {
            const chunk = this.chunks[this.head];
            const avail = chunk.length - this.offset;
            const takeNow = Math.min(avail, n - written);
            out.set(chunk.subarray(this.offset, this.offset + takeNow), written);
            written += takeNow;
            this.offset += takeNow;
            if (this.offset === chunk.length) {
                this.chunks[this.head] = EMPTY;
                this.head += 1;
                this.offset = 0;
            }
        }
        this.total -= n;
        this.compact();
        return out;
    }
    shift() {
        if (this.total === 0)
            return undefined;
        const chunk = this.chunks[this.head];
        const byte = chunk[this.offset];
        this.offset += 1;
        this.total -= 1;
        if (this.offset === chunk.length) {
            this.chunks[this.head] = EMPTY;
            this.head += 1;
            this.offset = 0;
            this.compact();
        }
        return byte;
    }
    compact() {
        if (this.head === this.chunks.length) {
            this.chunks.length = 0;
            this.head = 0;
        }
        else if (this.head >= 64 && this.head * 2 >= this.chunks.length) {
            this.chunks.splice(0, this.head);
            this.head = 0;
        }
    }
}
