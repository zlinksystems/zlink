const encoderErrors = new WeakSet<object>();

/**
 * The object that one outbound call already owns. Whether its payload could be
 * encoded is noted here: the application may hand the same error to other calls.
 */
export interface ZLinkOutboundCall {
  /** Set when this call's failure has its own `encode_error` record. */
  payloadEncodeFailed?: boolean;
}

/** Marks an error a payload encoder threw and returns it unchanged. */
export function markPayloadEncodeFailure(error: unknown): unknown {
  if (isObject(error)) encoderErrors.add(error);
  return error;
}

/**
 * Tells a payload that could not be encoded from the other errors of an envelope
 * encoder. Only the code that called the encoder may ask. The Framework throws only
 * objects there, so any other value came from an application codec.
 */
export function isEncoderPayloadFailure(error: unknown): boolean {
  return !isObject(error) || encoderErrors.has(error);
}

function isObject(error: unknown): error is object {
  return (typeof error === 'object' && error !== null) || typeof error === 'function';
}
