import type { Type } from '../../contracts/Common/CoreTypes';

export function resolveRequestCallArguments<TReply>(
  replyTypeOrSignal?: Type<TReply> | AbortSignal,
  signal?: AbortSignal
): { replyType?: Type<TReply>; signal?: AbortSignal } {
  return typeof replyTypeOrSignal === 'function'
    ? { replyType: replyTypeOrSignal, signal }
    : { replyType: undefined, signal: replyTypeOrSignal };
}
