// The activation, including its Actor turns, shares one worker lifetime.
export class SpotWorkers {
  private running = 0;
  private closed = false;
  private waiting?: Promise<void>;
  private resolve?: () => void;

  constructor(readonly id: unknown) {}

  start(): boolean {
    if (this.closed) return false;
    this.running++;
    return true;
  }

  finish(): void {
    if (--this.running === 0) this.resolve?.();
  }

  drain(): Promise<void> {
    this.closed = true;
    if (this.running === 0) return Promise.resolve();
    return (this.waiting ??= new Promise((resolve) => {
      this.resolve = resolve;
    }));
  }
}
