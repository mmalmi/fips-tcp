/** O(1)-amortized FIFO byte queue backed by owned Uint8Array chunks. */
export declare class ByteQueue {
    private readonly chunks;
    private head;
    private offset;
    private total;
    get length(): number;
    push(bytes: Uint8Array): void;
    take(count: number): Uint8Array;
    shift(): number | undefined;
    private compact;
}
