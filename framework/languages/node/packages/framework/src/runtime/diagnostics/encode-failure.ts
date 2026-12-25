const payloadEncodeFailures = new WeakSet<object>();

/**
 * Marks an error a payload encoder threw and returns the same error, so the
 * caller still receives it unchanged. Send paths read the mark to tell this
 * failure from the others an outbound call can end with.
 */
export function markPayloadEncodeFailure(error: unknown): unknown {
  if (isObject(error)) payloadEncodeFailures.add(error);
  return error;
}

export function isPayloadEncodeFailure(error: unknown): boolean {
  return isObject(error) && payloadEncodeFailures.has(error);
}

/**
 * The verdict for an error caught directly around an encoder. The Framework
 * throws only objects there, so any other value came from an application codec.
 */
export function isEncoderPayloadFailure(error: unknown): boolean {
  return !isObject(error) || payloadEncodeFailures.has(error);
}

function isObject(error: unknown): error is object {
  return (typeof error === 'object' && error !== null) || typeof error === 'function';
}
