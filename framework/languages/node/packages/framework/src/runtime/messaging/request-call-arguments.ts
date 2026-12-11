import type { Type } from '../../contracts/Common/CoreTypes';

export function resolveRequestCallArguments<TReply>(
  replyTypeOrSignal: Type<TReply> | AbortSignal | undefined,
  signal?: AbortSignal
): { readonly replyType?: Type<TReply>; readonly signal?: AbortSignal } {
  return typeof replyTypeOrSignal === 'function'
    ? { replyType: replyTypeOrSignal, signal }
    : { signal: replyTypeOrSignal };
}
