// Public status is polled during setup; a probe call itself is never retried (perf §21).
export const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

export async function until(
  condition: () => boolean | Promise<boolean>,
  timeoutMs: number,
  what: string,
  intervalMs = 10
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() >= deadline)
      throw new Error(`Timed out after ${timeoutMs} ms waiting for ${what}.`);
    await sleep(intervalMs);
  }
}

export type ComparisonLaneOptions = {
  streams: number;
  endTicks: bigint;
  isSealed: () => boolean;
  now: () => bigint;
  onError: (error: unknown) => void;
} & (
  | {
      kind: 'send';
      submit: (stream: number, issued: bigint) => Promise<void> | undefined;
      complete: (issued: bigint, error?: unknown) => void;
    }
  | {
      kind: 'request';
      submit: (stream: number, issued: bigint) => Promise<void> | undefined;
    }
);

// §11.4 comparison lanes match bindings/node/perf/comparison/window.js: one async loop per stream,
// one clock read at the head of each iteration, and no wrapper async layers.
export function runComparisonStreams(options: ComparisonLaneOptions): Promise<void> {
  const { streams, endTicks, isSealed, now, onError } = options;
  if (streams <= 0) return Promise.resolve();
  let completedInRound = 0;
  let yieldTurn: Promise<void> | undefined;
  // Yield once per round of admissions so immediate completions cannot starve reply handling.
  const yieldAfterRound = (): Promise<void> | undefined => {
    if (isSealed() || now() >= endTicks) return undefined;
    if (yieldTurn !== undefined) return yieldTurn;
    if (++completedInRound < streams) return undefined;
    completedInRound = 0;
    yieldTurn = new Promise<void>((resolve) =>
      setImmediate(() => {
        yieldTurn = undefined;
        resolve();
      })
    );
    return yieldTurn;
  };
  return Promise.all(
    Array.from({ length: streams }, async (_, stream) => {
      for (let issued = now(); issued < endTicks && !isSealed(); issued = now()) {
        if (options.kind === 'request') {
          let admitted: Promise<void> | undefined;
          try {
            admitted = options.submit(stream, issued);
          } catch (error) {
            onError(error);
            continue;
          }
          if (admitted === undefined) return;
          try {
            await admitted;
          } catch {
            // The reply handler owns the outcome when admission and reply both fail.
          }
          const pause = yieldAfterRound();
          if (pause !== undefined) await pause;
        } else {
          let pending: Promise<void> | undefined;
          try {
            pending = options.submit(stream, issued);
          } catch (error) {
            onError(error);
            continue;
          }
          if (pending === undefined) return;
          let error: unknown;
          try {
            await pending;
          } catch (caught) {
            error = caught;
          }
          options.complete(issued, error);
        }
      }
    })
  ).then(() => undefined);
}

// Non-comparison request scenarios: one call at a time across the streams, each after the previous
// admission (§4.3); replies are observed independently. Comparison cells use runComparisonStreams.
export async function runRequestStreams(
  streams: number,
  canIssue: () => boolean,
  issue: (stream: number) => Promise<void> | { admitted: Promise<void>; completed: Promise<void> },
  onError: (error: unknown) => void
): Promise<void> {
  if (streams <= 0) return;
  let stream = 0;
  while (canIssue()) {
    try {
      const operation = issue(stream);
      await ('admitted' in operation ? operation.admitted : operation);
    } catch (error) {
      onError(error);
    }
    if (++stream === streams) {
      stream = 0;
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  }
}

// Each stream advances after the supplied call terminal: local reply or remote one-way admission.
export function runTerminalStreams(
  streams: number,
  canIssue: () => boolean,
  submit: (stream: number) => Promise<boolean | void>
): Promise<void> {
  return Promise.all(
    Array.from({ length: streams }, async (_, stream) => {
      while (canIssue()) {
        if ((await submit(stream)) === false) return;
      }
    })
  ).then(() => undefined);
}
