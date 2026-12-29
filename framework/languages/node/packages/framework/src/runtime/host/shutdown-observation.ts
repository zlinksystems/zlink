export interface RunningApplication {
  readonly owner: string;
  readonly kind: string;
  readonly name: string;
  readonly started: number;
}

type Diagnostic = Omit<RunningApplication, 'started'> & { readonly elapsedMs: number };

export class ShutdownObservation {
  private timer?: NodeJS.Timeout;

  constructor(
    private readonly collect: () => RunningApplication[],
    private readonly report: (record: Diagnostic[]) => void,
    private readonly now = () => performance.now()
  ) {}

  start(): void {
    if (this.timer !== undefined) return;
    this.timer = setInterval(this.observe, 30_000);
    this.observe();
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  private readonly observe = (): void => {
    const running = this.collect();
    if (running.length === 0) return;
    const now = this.now();
    this.report(
      running.map(({ owner, kind, name, started }) => ({
        owner,
        kind,
        name,
        elapsedMs: Math.max(0, Math.trunc(now - started))
      }))
    );
  };
}
