// The activation, including its Actor turns, shares one worker lifetime.
export class SpotWorkers {
  private running = 0;
  private waiting?: Promise<void>;
  private resolve?: () => void;

  constructor(
    readonly id: unknown,
    private readonly onFinish?: () => void
  ) {}

  get hasRunning(): boolean {
    return this.running > 0;
  }

  start(): void {
    this.running++;
  }

  finish(): void {
    this.onFinish?.();
    if (--this.running === 0) {
      const resolve = this.resolve;
      this.resolve = undefined;
      this.waiting = undefined;
      resolve?.();
    }
  }

  drain(): Promise<void> {
    if (this.running === 0) return Promise.resolve();
    return (this.waiting ??= new Promise((resolve) => {
      this.resolve = resolve;
    }));
  }
}
