import type { ZLinkAuthorityKey } from '../locations/internal-location-contracts';
import type { ZLinkAuthorityStore } from '../locations/internal-store-contracts';
import { scheduleDeadline } from '../execution/deadline-timer';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';

export const DEFAULT_CREATION_CLEANUP_TIMEOUT_MS = 1_000;

export function createObjectOperationDeadline(
  timeoutMs: number,
  operation: 'Actor creation' | 'Actor destroy' | 'User Spot creation' | 'Instance Spot activation',
  parent?: AbortSignal
): { readonly signal: AbortSignal; close(): void } {
  const deadline = new AbortController();
  const timer = scheduleDeadline(
    () =>
      deadline.abort(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
          `${operation} exceeded its end-to-end deadline.`
        )
      ),
    timeoutMs
  );
  return {
    signal: parent === undefined ? deadline.signal : AbortSignal.any([parent, deadline.signal]),
    close: () => timer.cancel()
  };
}

/** A cancelled read still needs the current fence to identify the reservation to abort. */
export async function readCreationAuthority(
  store: ZLinkAuthorityStore,
  key: ZLinkAuthorityKey,
  operation: 'Actor creation' | 'User Spot creation',
  signal?: AbortSignal
) {
  try {
    signal?.throwIfAborted();
    return await store.readAuthority(key, signal);
  } catch (error) {
    if (signal?.aborted !== true) throw error;
  }
  const cleanup = createObjectOperationDeadline(DEFAULT_CREATION_CLEANUP_TIMEOUT_MS, operation);
  try {
    return await store.readAuthority(key, cleanup.signal);
  } finally {
    cleanup.close();
  }
}
