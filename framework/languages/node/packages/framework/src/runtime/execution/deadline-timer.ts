export const NODE_MAX_TIMER_DELAY_MS = 2_147_483_647;

interface ZLinkDeadlineTimer {
  cancel(): void;
  unref(): void;
}

/**
 * Schedules a one-shot delay without shortening it to Node's timer range.
 * A non-finite delay (Infinity, NaN) never fires.
 */
export function scheduleDeadline(callback: () => void, delayMs: number): ZLinkDeadlineTimer {
  if (!Number.isFinite(delayMs)) return { cancel: () => undefined, unref: () => undefined };

  let timer: ReturnType<typeof setTimeout>;
  let referenced = true;

  if (delayMs > NODE_MAX_TIMER_DELAY_MS) {
    const deadline = performance.now() + delayMs;
    const scheduleSegment = (remainingMs: number): void => {
      timer = setTimeout(
        () => {
          const remaining = deadline - performance.now();
          if (remaining <= 0) callback();
          else scheduleSegment(remaining);
        },
        Math.min(NODE_MAX_TIMER_DELAY_MS, Math.ceil(remainingMs))
      );
      if (!referenced) timer.unref();
    };
    scheduleSegment(delayMs);
  } else {
    timer = setTimeout(callback, Math.ceil(delayMs));
  }

  return {
    cancel: () => clearTimeout(timer),
    unref: () => {
      referenced = false;
      timer.unref();
    }
  };
}

/**
 * Schedules against an absolute wall-clock deadline, rechecking the clock after
 * every wake so an early timer cannot expire the deadline prematurely.
 */
export function scheduleWallClockDeadline(
  deadlineAtMs: number,
  callback: () => void
): ZLinkDeadlineTimer {
  let timer: ZLinkDeadlineTimer | undefined;
  let cancelled = false;
  let referenced = true;

  const check = (): void => {
    if (cancelled) return;
    const nowMs = Date.now();
    if (isWallClockDeadlineExpired(deadlineAtMs, nowMs)) {
      callback();
      return;
    }
    timer = scheduleDeadline(check, deadlineAtMs - nowMs);
    if (!referenced) timer.unref();
  };

  check();
  return {
    cancel: () => {
      cancelled = true;
      timer?.cancel();
    },
    unref: () => {
      referenced = false;
      timer?.unref();
    }
  };
}

export function isWallClockDeadlineExpired(deadlineAtMs: number, nowMs = Date.now()): boolean {
  return nowMs >= deadlineAtMs;
}
