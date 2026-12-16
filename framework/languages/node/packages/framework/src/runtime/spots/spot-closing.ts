import { scheduleDeadline } from '../execution/deadline-timer';
import { ZLinkSpotCloseReason, type ZLinkSpotClosingContext } from '../../contracts';

const DEFAULT_CLEANUP_TIMEOUT_MS = 30_000;

export type SpotClosingDeadline = Date | { readonly wallTime: Date; readonly signal: AbortSignal };

export async function invokeSpotClosing(
  callback:
    ((context: ZLinkSpotClosingContext, cleanupSignal: AbortSignal) => Promise<void>) | undefined,
  reason: ZLinkSpotCloseReason,
  cleanupDeadline: SpotClosingDeadline | number = DEFAULT_CLEANUP_TIMEOUT_MS
): Promise<void> {
  if (callback === undefined) return;
  if (typeof cleanupDeadline !== 'number' && !(cleanupDeadline instanceof Date)) {
    const { wallTime: deadline, signal } = cleanupDeadline;
    const controller = new AbortController();
    let resolveExpiry: () => void;
    const expired = new Promise<void>((resolve) => {
      resolveExpiry = resolve;
    });
    const onAbort = () => {
      controller.abort();
      resolveExpiry();
    };
    try {
      const closing = callback({ reason, deadline }, controller.signal);
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) onAbort();
      await Promise.race([closing, expired]);
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
    return;
  }
  const deadline = new Date(
    cleanupDeadline instanceof Date ? cleanupDeadline.getTime() : Date.now() + cleanupDeadline
  );
  const timeoutMs = Math.max(
    0,
    cleanupDeadline instanceof Date ? cleanupDeadline.getTime() - Date.now() : cleanupDeadline
  );
  const controller = new AbortController();
  let timer: ReturnType<typeof scheduleDeadline> | undefined;
  const expired = new Promise<void>((resolve) => {
    timer = scheduleDeadline(() => {
      controller.abort();
      resolve();
    }, timeoutMs);
  });
  try {
    const operation = callback({ reason, deadline }, controller.signal);
    await Promise.race([operation, expired]);
  } finally {
    if (timer !== undefined) timer.cancel();
  }
}
