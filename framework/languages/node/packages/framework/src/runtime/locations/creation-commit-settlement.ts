import { waitForAuthorityChange } from './authority-observation';
import { isIndeterminateLocationStoreFailure } from './location-store-failure';

export type ZLinkCreationCommitObservation<T> =
  | { readonly kind: 'settled'; readonly value: T }
  | { readonly kind: 'reservation' }
  | { readonly kind: 'lost' };

/**
 * Resolves a Ready write whose reply was lost. Read failures are transient while the host is
 * running; an open reservation is aborted and observed again before its outcome is decided.
 */
export async function settleCreationCommit<T>(
  observe: () => Promise<ZLinkCreationCommitObservation<T>>,
  abortReservation: () => Promise<boolean>,
  signal?: AbortSignal
): Promise<ZLinkCreationCommitObservation<T>> {
  for (;;) {
    signal?.throwIfAborted();
    try {
      const observation = await observe();
      if (observation.kind !== 'reservation') return observation;
      if (await abortReservation()) return { kind: 'lost' };
    } catch (error) {
      if (signal?.aborted === true) throw signal.reason ?? error;
      if (!isIndeterminateLocationStoreFailure(error, signal)) throw error;
    }
    await waitForAuthorityChange(signal);
  }
}
