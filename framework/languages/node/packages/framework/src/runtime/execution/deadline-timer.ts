export const NODE_MAX_TIMER_DELAY_MS = 2_147_483_647;

interface ZLinkDeadlineTimer {
  cancel(): void;
  unref(): void;
}

/** Schedules a one-shot delay without shortening it to Node's timer range. */
export function scheduleDeadline(callback: () => void, delayMs: number): ZLinkDeadlineTimer {
  let timer: ReturnType<typeof setTimeout>;
  let referenced = true;

  if (Number.isFinite(delayMs) && delayMs > NODE_MAX_TIMER_DELAY_MS) {
    const deadline = performance.now() + delayMs;
    const scheduleSegment = (remainingMs: number): void => {
      timer = setTimeout(() => {
        const remaining = deadline - performance.now();
        if (remaining <= 0) callback();
        else scheduleSegment(remaining);
      }, Math.min(NODE_MAX_TIMER_DELAY_MS, Math.ceil(remainingMs)));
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
