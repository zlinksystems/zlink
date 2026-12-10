/** Node Location Maintenance §3 identifies cancellation by the caller's signal reason. */
export function isLocationStoreCancellation(error: unknown, signal?: AbortSignal): boolean {
  return signal?.aborted === true && Object.is(error, signal.reason);
}

export function isIndeterminateLocationStoreFailure(error: unknown, signal?: AbortSignal): boolean {
  return (
    !(error instanceof TypeError || error instanceof RangeError) &&
    !isLocationStoreCancellation(error, signal)
  );
}
