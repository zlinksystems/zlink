import { addAbortListener } from 'node:events';
import { createDeadlineExceededError } from '../abort';
import { scheduleDeadline } from '../execution/deadline-timer';
import { ZLinkSpotCloseReason, type ZLinkSpotClosingContext } from '../../contracts';

const DEFAULT_CLEANUP_TIMEOUT_MS = 30_000;

export interface SpotClosingDeadline {
  readonly at?: number;
  readonly wallTime: Date;
  readonly signal: AbortSignal;
}

export interface ExplicitCloseDeadlineSpec {
  readonly timeoutMs: number;
  readonly queuedWallTime: Date;
}

export async function withLocalSpotClosingDeadline<T>(
  operation: (deadline: SpotClosingDeadline) => Promise<T>,
  timeoutMs = DEFAULT_CLEANUP_TIMEOUT_MS,
  deadline?: Date
): Promise<T> {
  const now = Date.now();
  const wallTime = deadline ?? new Date(now + timeoutMs);
  const controller = new AbortController();
  const timer = scheduleDeadline(() => controller.abort(), Math.max(0, wallTime.getTime() - now));
  try {
    return await operation({ wallTime, signal: controller.signal });
  } finally {
    timer.cancel();
  }
}

export async function invokeSpotClosing(
  callback:
    ((context: ZLinkSpotClosingContext, cleanupSignal: AbortSignal) => Promise<void>) | undefined,
  reason: ZLinkSpotClosingContext['reason'],
  { wallTime, signal, at }: SpotClosingDeadline,
  awaitAfterAbort = false
): Promise<void> {
  if (reason === ZLinkSpotCloseReason.HostShutdown || awaitAfterAbort) {
    const closingSignal =
      !signal.aborted && at !== undefined && performance.now() >= at
        ? AbortSignal.abort(createDeadlineExceededError('Shutdown deadline exceeded.'))
        : signal;
    await callback?.({ reason, deadline: new Date(wallTime.getTime()) }, closingSignal);
    return;
  }
  const cleanup = new AbortController();
  const closing = callback?.({ reason, deadline: new Date(wallTime.getTime()) }, cleanup.signal);
  let resolveExpiry!: () => void;
  const expired = new Promise<void>((resolve) => {
    resolveExpiry = resolve;
  });
  const subscription = addAbortListener(signal, () => {
    cleanup.abort();
    resolveExpiry();
  });
  try {
    await Promise.race([closing, expired]);
  } finally {
    subscription[Symbol.dispose]();
  }
}
