import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { StoreHandoffError } from './store-provider-lifetime';

/** Location Store §6: caller validation is terminal; provider failures may lose a result. */
export function isIndeterminateLocationStoreFailure(error: unknown, signal?: AbortSignal): boolean {
  return (
    !(
      error instanceof TypeError ||
      error instanceof RangeError ||
      error instanceof StoreHandoffError
    ) && signal?.aborted !== true
  );
}

/** Ends an operation that was cancelled or whose deadline passed before it submits a write. */
export function throwIfOperationExpired(signal?: AbortSignal, deadlineUnixMs?: bigint): void {
  signal?.throwIfAborted();
  if (deadlineUnixMs !== undefined && Date.now() >= Number(deadlineUnixMs)) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DeadlineExceeded,
      'Operation deadline exceeded.'
    );
  }
}
