/**
 * Counts the requests that left this host and have no result yet, so that host shutdown can wait
 * for their replies.
 */
export class ZLinkSentRequests {
  private count = 0;
  private wait?: { readonly answered: Promise<void>; readonly end: () => void };

  begin(): void {
    this.count += 1;
  }

  end(): void {
    this.count -= 1;
    if (this.count === 0) {
      this.wait?.end();
      this.wait = undefined;
    }
  }

  /**
   * Waits until every request that left has its result. A request still waiting to be sent is not
   * included. Host shutdown asks after it refuses new requests, and sets the deadline.
   */
  answered(): Promise<void> {
    if (this.count === 0) return Promise.resolve();
    if (this.wait === undefined) {
      let end!: () => void;
      const answered = new Promise<void>((resolve) => {
        end = resolve;
      });
      this.wait = { answered, end };
    }
    return this.wait.answered;
  }
}
