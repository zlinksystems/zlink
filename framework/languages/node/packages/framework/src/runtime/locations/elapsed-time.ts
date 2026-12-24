/** One reading of both local clocks, in milliseconds. */
export interface ZLinkClockPoint {
  readonly monotonicMs: number;
  readonly wallMs: number;
}

export interface ZLinkElapsedClock {
  monotonicMs(): number;
  wallMs(): number;
}

/**
 * The monotonic clock of Node.js counts the time a host is suspended on Windows and macOS but not
 * on Linux. Location runtime §5.1 therefore uses the larger of the monotonic and the wall-clock
 * elapsed time.
 */
export const systemElapsedClock: ZLinkElapsedClock = {
  monotonicMs: () => performance.now(),
  wallMs: () => Date.now()
};

/** The larger elapsed time of the two clocks, never negative. */
export function elapsedMs(from: ZLinkClockPoint, to: ZLinkClockPoint): number {
  return Math.max(0, to.monotonicMs - from.monotonicMs, to.wallMs - from.wallMs);
}

export function clockPointAfter(from: ZLinkClockPoint, delayMs: number): ZLinkClockPoint {
  return {
    monotonicMs: from.monotonicMs + delayMs,
    wallMs: from.wallMs + Math.ceil(delayMs)
  };
}

/** The earlier time of each clock. */
export function earliestClockPoint(
  left: ZLinkClockPoint | undefined,
  right: ZLinkClockPoint
): ZLinkClockPoint {
  return left === undefined
    ? right
    : {
        monotonicMs: Math.min(left.monotonicMs, right.monotonicMs),
        wallMs: Math.min(left.wallMs, right.wallMs)
      };
}
