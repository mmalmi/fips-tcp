export class Reno {
  private cwnd: number;
  private ssthresh = Number.MAX_SAFE_INTEGER;
  private inFastRecovery = false;
  private inRtoRecovery = false;

  constructor(
    private mss: number,
    private readonly initialCwndSegments = 2,
    private readonly maxSlowStartIncrementMss = 1,
  ) {
    this.cwnd = mss * initialCwndSegments;
  }

  window(): number {
    return Math.max(this.cwnd, this.mss);
  }

  setMss(mss: number): void {
    const atInitial = this.cwnd === this.mss * this.initialCwndSegments;
    this.mss = Math.max(1, mss);
    this.cwnd = atInitial ? this.mss * this.initialCwndSegments : Math.max(this.cwnd, this.mss);
  }

  onAck(acked: number): void {
    if (acked === 0) return;
    this.inRtoRecovery = false;
    if (this.inFastRecovery) {
      this.inFastRecovery = false;
      this.cwnd = this.ssthresh;
      return;
    }
    const caSegments = Math.max(1, Math.min(this.maxSlowStartIncrementMss, Math.floor(acked / this.mss)));
    const increment =
      this.cwnd < this.ssthresh
        ? Math.min(acked, this.mss * this.maxSlowStartIncrementMss)
        : Math.max(1, Math.floor((this.mss * this.mss * caSegments) / this.cwnd));
    this.cwnd = Math.max(this.mss, this.cwnd + increment);
  }

  onDuplicateAck(): void {
    if (this.inFastRecovery) this.cwnd += this.mss;
  }

  onFastLoss(inFlight: number): void {
    if (this.inFastRecovery) return;
    this.ssthresh = Math.max(Math.floor(inFlight / 2), this.mss * 2);
    this.cwnd = this.ssthresh + this.mss * 3;
    this.inFastRecovery = true;
  }

  onTimeout(inFlight: number): void {
    if (!this.inRtoRecovery) {
      this.ssthresh = Math.max(Math.floor(inFlight / 2), this.mss * 2);
      this.inRtoRecovery = true;
    }
    this.cwnd = this.mss;
    this.inFastRecovery = false;
  }
}
