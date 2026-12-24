import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import { ZLinkConfigurationException } from '../configuration';

export interface ZLinkMultipartOperation<TNext> {
  message(message: MessageLike): TNext;
}

export interface ZLinkMultipartSubmitOperation extends ZLinkMultipartOperation<ZLinkMultipartSubmitOperation> {
  submit(): unknown;
}

/**
 * Binding submit()은 제출 스냅샷을 돌려준다. admission을 기다리려면 `.admitted`를
 * await 한다. binding 타입과 구조적으로 호환되므로 import 하지 않는다.
 */
export interface ZLinkMultipartSubmission {
  readonly admitted: Promise<void>;
}

export interface ZLinkMultipartAsyncSubmitOperation extends ZLinkMultipartOperation<ZLinkMultipartAsyncSubmitOperation> {
  submit(): ZLinkMultipartSubmission;
}

export type ZLinkMultipartReplyOperation = ZLinkMultipartSubmitOperation;

export function appendParts<TNext extends ZLinkMultipartOperation<TNext>>(
  operation: ZLinkMultipartOperation<TNext>,
  parts: readonly MessageLike[]
): TNext {
  if (parts.length === 0) {
    throw new ZLinkConfigurationException(
      'Channel multipart envelope must contain at least one part.'
    );
  }
  let current: TNext = operation.message(parts[0]);
  for (let index = 1; index < parts.length; index++) {
    current = current.message(parts[index]);
  }
  return current;
}
