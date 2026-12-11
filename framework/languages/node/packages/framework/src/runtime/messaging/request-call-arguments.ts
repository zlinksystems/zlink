import type { Type } from '../../contracts/Common/CoreTypes';

export function isRequestReplyType<TReply>(
  value: Type<TReply> | AbortSignal | undefined
): value is Type<TReply> {
  return typeof value === 'function';
}
