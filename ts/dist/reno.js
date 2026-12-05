export class Reno {
    mss;
    initialCwndSegments;
    maxSlowStartIncrementMss;
    cwnd;
    ssthresh = Number.MAX_SAFE_INTEGER;
    inFastRecovery = false;
    inRtoRecovery = false;
    constructor(mss, initialCwndSegments = 2, maxSlowStartIncrementMss = 1) {
        this.mss = mss;
        this.initialCwndSegments = initialCwndSegments;
        this.maxSlowStartIncrementMss = maxSlowStartIncrementMss;
        this.cwnd = mss * initialCwndSegments;
    }
    window() {
        return Math.max(this.cwnd, this.mss);
    }
    setMss(mss) {
        const atInitial = this.cwnd === this.mss * this.initialCwndSegments;
        this.mss = Math.max(1, mss);
        this.cwnd = atInitial ? this.mss * this.initialCwndSegments : Math.max(this.cwnd, this.mss);
    }
    onAck(acked) {
        if (acked === 0)
            return;
        this.inRtoRecovery = false;
        if (this.inFastRecovery) {
            this.inFastRecovery = false;
            this.cwnd = this.ssthresh;
            return;
        }
        const caSegments = Math.max(1, Math.min(this.maxSlowStartIncrementMss, Math.floor(acked / this.mss)));
        const increment = this.cwnd < this.ssthresh
            ? Math.min(acked, this.mss * this.maxSlowStartIncrementMss)
            : Math.max(1, Math.floor((this.mss * this.mss * caSegments) / this.cwnd));
        this.cwnd = Math.max(this.mss, this.cwnd + increment);
    }
    onDuplicateAck() {
        if (this.inFastRecovery)
            this.cwnd += this.mss;
    }
    onFastLoss(inFlight) {
        if (this.inFastRecovery)
            return;
        this.ssthresh = Math.max(Math.floor(inFlight / 2), this.mss * 2);
        this.cwnd = this.ssthresh + this.mss * 3;
        this.inFastRecovery = true;
    }
    onTimeout(inFlight) {
        if (!this.inRtoRecovery) {
            this.ssthresh = Math.max(Math.floor(inFlight / 2), this.mss * 2);
            this.inRtoRecovery = true;
        }
        this.cwnd = this.mss;
        this.inFastRecovery = false;
    }
}
