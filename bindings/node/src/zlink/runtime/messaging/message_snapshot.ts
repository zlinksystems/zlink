// SPDX-License-Identifier: MPL-2.0

import {
  Message,
  acquireMessageWrapper,
  consumeSubmittedNativeMessage,
  isMessageOpen,
  nativeMessageOf
} from '../../contracts/messaging/message';
import { SubmitResult } from '../../contracts/errors/errors';
import { createError } from '../errors/error_mapping';

export interface MessageSnapshot {
  data?: Buffer;
  nativeMessage?: unknown;
  refCount?: number;
  metadata?: Readonly<Map<number, Buffer>>;
}

export function messageFromSnapshot(snapshot: MessageSnapshot): Message {
  const message = acquireMessageWrapper(
    snapshot.data,
    snapshot.refCount ?? 1,
    snapshot.nativeMessage,
    snapshot.metadata,
    snapshot.data === undefined && snapshot.nativeMessage !== undefined
  );
  return message;
}

export function messageFromOwnedBuffer(data: Buffer, nativeMessage?: unknown): Message {
  return acquireMessageWrapper(data, 1, nativeMessage);
}

export function messageFromNativeFrame(
  nativeMessage: unknown,
  nativeReadOnly = false
): Message {
  return acquireMessageWrapper(undefined, 1, nativeMessage, undefined, nativeReadOnly);
}

export function messageToSnapshot(message: Message): MessageSnapshot {
  const state = message as unknown as {
    _buffer: Buffer | undefined;
    _refCount: number;
    _metadata: Readonly<Map<number, Buffer>>;
  };
  const nativeMessage = nativeMessageOf(message);
  return {
    ...(state._buffer === undefined ? {} : { data: state._buffer }),
    refCount: state._refCount,
    metadata: state._metadata,
    ...(nativeMessage === undefined ? {} : { nativeMessage })
  };
}

export function messageToNativeValue(message: Message): unknown {
  if (!isMessageOpen(message)) {
    throw createError('submit', 0, 'cannot submit a closed Message', SubmitResult.InvalidHandle);
  }
  const state = message as unknown as { _buffer: Buffer | undefined };
  const nativeMessage = nativeMessageOf(message);
  if (state._buffer === undefined && nativeMessage !== undefined) {
    return nativeMessage;
  }
  return messageToSnapshot(message);
}

// The addon releases the native handle before returning an accepted operation.
export function consumeAcceptedNativeMessage(message: Message): void {
  consumeSubmittedNativeMessage(message);
}
