// The activation, including its Actor turns, shares one worker lifetime.
export class SpotWorkers {
  private running = 0;
  private waiting?: Promise<void>;
  private resolve?: () => void;

  constructor(readonly id: unknown) {}

  start(): void {
    this.running++;
  }

  finish(): void {
    if (--this.running === 0) this.resolve?.();
  }

  drain(): Promise<void> {
    if (this.running === 0) return Promise.resolve();
    return (this.waiting ??= new Promise((resolve) => {
      this.resolve = resolve;
    }));
  }
}
