import { constants as osConstants } from 'node:os';
import type { OperationHandle, PendingOperation } from '../../foundation/operation-registry';
import { remainingRequestTimeout } from '../../messaging/request-deadline';
import {
  requireClassicFanoutCompletion,
  ZLinkSubmitStatus
} from '../../messaging/submission-result';
import { loadBinding } from '../node-backend-adapter';
import { SubmitResult, ZLinkBackendResultError } from '../runtime-values';
const nativeErrnoValues = osConstants.errno;
const completedSend: Promise<void> = Promise.resolve();
/** Set by the binding's CompletionOwner on a submission that waits for room. */
const WITHDRAW_OPERATION = Symbol.for('@zlink-systems/zlink:withdraw-request');

export type ZLinkBindingModule = typeof import('@zlink-systems/zlink');
export const zlink = loadBinding() as ZLinkBindingModule;

export type ZLinkBindingOperation = { [key: string]: (...args: unknown[]) => unknown };

export interface ZLinkBindingAsyncSendOperation {
  message(message: unknown): ZLinkBindingAsyncSendSubmitOperation;
}

export interface ZLinkBindingPublishOperation {
  message(message: unknown): ZLinkBindingPublishSubmitOperation;
}

export interface ZLinkBindingReplyOperation {
  message(message: unknown): ZLinkBindingReplySubmitOperation;
}

interface ZLinkBindingPublishSubmitOperation {
  message(message: unknown): ZLinkBindingPublishSubmitOperation;
  submit(): void;
}

interface ZLinkBindingReplySubmitOperation {
  message(message: unknown): ZLinkBindingReplySubmitOperation;
  submit(): void;
}

interface ZLinkBindingAsyncSendSubmitOperation {
  message(message: unknown): ZLinkBindingAsyncSendSubmitOperation;
  submit(): import('@zlink-systems/zlink').SendSubmission;
  submit_sync(): void;
}

export interface ZLinkBindingRequestOperation {
  message(message: unknown): ZLinkBindingRequestSubmitOperation;
}

interface ZLinkBindingRequestSubmitOperation {
  message(message: unknown): ZLinkBindingRequestSubmitOperation;
  timeout(timeoutMs: number): ZLinkBindingRequestSubmitOperation;
  submit(): import('@zlink-systems/zlink').RequestSubmission;
}

export { isBindingNotFound } from '../binding-error-results';

function isNonBlockingRecvEmpty(error: unknown): boolean {
  return error instanceof zlink.RecvError && error.result === zlink.RecvResult.NoData;
}

export function isRouteRecvRetryable(error: unknown): boolean {
  return (
    isNonBlockingRecvEmpty(error) ||
    (error instanceof zlink.RecvError &&
      (error.result === zlink.RecvResult.InternalError ||
        error.result === zlink.RecvResult.InvalidHandle) &&
      isNativeBadAddress(error))
  );
}

function isNativeBadAddress(error: { nativeErrno?: unknown; message?: unknown }): boolean {
  return (
    error.nativeErrno === nativeErrnoValues.EFAULT ||
    /Bad address/i.test(String(error.message ?? ''))
  );
}

export function submitBindingPublish(
  operation: ZLinkBindingPublishOperation,
  payload: unknown
): void {
  try {
    let current: ZLinkBindingPublishSubmitOperation | undefined;
    const parts = Array.isArray(payload) ? payload : [payload];
    for (const part of parts.length === 0 ? [Buffer.alloc(0)] : parts) {
      const nativePart = toNativeMessageLike(part);
      current = current === undefined ? operation.message(nativePart) : current.message(nativePart);
    }
    current!.submit();
  } catch (error) {
    const translated = translateBindingResultError(error);
    if (
      translated instanceof ZLinkBackendResultError &&
      translated.operation === 'submit' &&
      (translated.result === SubmitResult.Backpressured ||
        translated.result === SubmitResult.NotAdmitted)
    ) {
      requireClassicFanoutCompletion(
        { status: ZLinkSubmitStatus.Backpressured },
        'Classic fanout publish'
      );
    }
    throw translated;
  }
}

export function submitBindingReply(operation: ZLinkBindingReplyOperation, payload: unknown): void {
  try {
    let current: ZLinkBindingReplySubmitOperation | undefined;
    const parts = Array.isArray(payload) ? payload : [payload];
    for (const part of parts.length === 0 ? [Buffer.alloc(0)] : parts) {
      const nativePart = toNativeMessageLike(part);
      current = current === undefined ? operation.message(nativePart) : current.message(nativePart);
    }
    current!.submit();
  } catch (error) {
    throw translateBindingResultError(error, 'submit');
  }
}

export function submitBindingAsyncSend(
  operation: ZLinkBindingAsyncSendOperation,
  payload: unknown
): Promise<void> {
  try {
    const submission = submitBindingSend(operation, payload);
    return submission.result === SubmitResult.Backpressured ? submission.admitted : completedSend;
  } catch (error) {
    return Promise.reject(error);
  }
}

export function submitBindingSend(
  operation: ZLinkBindingAsyncSendOperation,
  payload: unknown
): import('../raw-binding-port').ZLinkRawSendSubmission {
  let submission: import('@zlink-systems/zlink').SendSubmission;
  try {
    let current: ZLinkBindingAsyncSendSubmitOperation | undefined;
    if (Array.isArray(payload)) {
      for (let i = 0; i < payload.length; i += 1) {
        const nativePart = toNativeMessageLike(payload[i]);
        current =
          current === undefined ? operation.message(nativePart) : current.message(nativePart);
      }
    } else if (payload !== undefined) {
      current = operation.message(toNativeMessageLike(payload));
    }
    current ??= operation.message(Buffer.alloc(0));
    submission = current.submit();
  } catch (error) {
    throw translateBindingResultError(error, 'submit');
  }
  if (submission.result === SubmitResult.Backpressured) {
    const withdraw = (submission as { readonly [WITHDRAW_OPERATION]?: () => boolean })[
      WITHDRAW_OPERATION
    ];
    return {
      result: submission.result,
      admitted: submission.admitted.catch((error) => {
        throw translateBindingResultError(error, 'completion');
      }),
      ...(withdraw === undefined ? {} : { withdraw })
    };
  }
  // Binding SendSubmission is the closed OK | BACKPRESSURED snapshot.
  return submission as import('../raw-binding-port').ZLinkRawSendSubmission;
}

export function submitBindingRawRequest(
  operation: ZLinkBindingRequestOperation,
  payload: unknown,
  timeoutMs: number | undefined,
  deadlineMs?: number
): import('@zlink-systems/zlink').RequestSubmission {
  try {
    let current: ZLinkBindingRequestSubmitOperation | undefined;
    if (Buffer.isBuffer(payload)) {
      current = operation.message(payload);
    } else if (Array.isArray(payload)) {
      for (let i = 0; i < payload.length; i += 1) {
        const nativePart = toNativeMessageLike(payload[i]);
        current =
          current === undefined ? operation.message(nativePart) : current.message(nativePart);
      }
    } else if (payload !== undefined) {
      current = operation.message(toNativeMessageLike(payload));
    }
    current ??= operation.message(Buffer.alloc(0));
    if (timeoutMs !== undefined || deadlineMs !== undefined) {
      const remaining =
        deadlineMs === undefined ? undefined : remainingRequestTimeout('Request', deadlineMs);
      const effectiveTimeout =
        timeoutMs === undefined
          ? remaining
          : remaining === undefined
            ? timeoutMs
            : Math.min(timeoutMs, remaining);
      if (effectiveTimeout !== undefined) {
        current = current.timeout(effectiveTimeout);
      }
    }
    return current.submit();
  } catch (error) {
    throw translateBindingResultError(error, 'submit');
  }
}

export function submitBindingSyncSend(
  operation: ZLinkBindingAsyncSendOperation,
  payload: unknown
): void {
  try {
    let current: ZLinkBindingAsyncSendSubmitOperation | undefined;
    const parts = Array.isArray(payload) ? payload : [payload];
    for (const part of parts) {
      const nativePart = toNativeMessageLike(part);
      current = current === undefined ? operation.message(nativePart) : current.message(nativePart);
    }
    current ??= operation.message(Buffer.alloc(0));
    current.submit_sync();
  } catch (error) {
    throw translateBindingResultError(error);
  }
}

export function submitBindingRequest(
  operation: ZLinkBindingRequestOperation,
  payload: unknown,
  timeoutMs: number | undefined,
  recordReceived: (() => void) | undefined,
  onAdmitted: (() => void) | undefined,
  pending: PendingOperation<unknown>,
  receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
): void {
  let submission: import('@zlink-systems/zlink').RequestSubmission;
  try {
    let current: ZLinkBindingRequestSubmitOperation | undefined;
    if (Array.isArray(payload)) {
      for (const part of payload) {
        const nativePart = toNativeMessageLike(part);
        current =
          current === undefined ? operation.message(nativePart) : current.message(nativePart);
      }
    } else {
      current = operation.message(toNativeMessageLike(payload));
    }
    current ??= operation.message(Buffer.alloc(0));
    if (timeoutMs !== undefined) {
      current = current.timeout(
        Math.min(timeoutMs, remainingRequestTimeout('Request', pending.deadlineMs) ?? timeoutMs)
      );
    }
    submission = current.submit();
  } catch (error) {
    throw translateBindingResultError(error, 'submit');
  }
  bindingRequestReply(submission, receiver, pending, recordReceived, onAdmitted);
}

/** Lets the end of the operation take back its request while that waits for room. */
export function withdrawWithOperation(
  submission: import('@zlink-systems/zlink').RequestSubmission,
  operation: Pick<OperationHandle<unknown>, 'withdraw'>
): void {
  operation.withdraw = (submission as { readonly [WITHDRAW_OPERATION]?: () => boolean })[
    WITHDRAW_OPERATION
  ];
}

export function bindingRequestReply(
  submission: import('@zlink-systems/zlink').RequestSubmission,
  receiver: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>,
  pending: PendingOperation<unknown>,
  recordReceived?: () => void,
  onAdmitted?: () => void
): void {
  // The physical receiver remains reachable independently of admission failure.
  void submission.reply.then(
    (replies) => {
      try {
        recordReceived?.();
      } catch (error) {
        receiver.operationFailed(pending.id, error, undefined);
      }
      receiver.operationCompleted(pending.id, replies, undefined);
    },
    (error) => receiver.operationFailed(pending.id, translateBindingResultError(error), undefined)
  );
  if (submission.result === SubmitResult.Backpressured) {
    withdrawWithOperation(submission, pending);
    void submission.admitted.then(
      () => {
        try {
          onAdmitted?.();
        } catch (error) {
          receiver.operationFailed(pending.id, error, undefined);
        }
      },
      (error) =>
        receiver.operationFailed(
          pending.id,
          translateBindingResultError(error, 'completion'),
          undefined
        )
    );
  } else {
    try {
      onAdmitted?.();
    } catch (error) {
      receiver.operationFailed(pending.id, error, undefined);
    }
  }
}

export function closeBindingReply(
  replies: readonly import('@zlink-systems/zlink').Message[]
): void {
  for (const reply of replies) reply.close();
}

/**
 * Closes a binding handle once. An already closed or terminated handle counts as
 * closed. A busy close propagates to the caller.
 */
export function closeBindingHandle(target: { close(): void }): void {
  try {
    target.close();
  } catch (error) {
    if (!isSuccessfulOrAlreadyShutdownCloseError(error)) throw error;
  }
}

function isSuccessfulOrAlreadyShutdownCloseError(error: unknown): boolean {
  return (
    isContextTerminatedError(error) ||
    (error instanceof Error &&
      'code' in error &&
      (
        [
          zlink.CloseResult.Ok,
          zlink.CloseResult.Shutdown,
          zlink.CloseResult.InvalidHandle
        ] as readonly number[]
      ).includes((error as { code: number }).code))
  );
}

export function isContextTerminatedError(error: unknown): boolean {
  return error instanceof Error && /context was terminated/i.test(error.message);
}

export function toNativeRoutingId(routingId: unknown): unknown {
  if (routingId instanceof zlink.RoutingId) return routingId;
  if (typeof routingId === 'string') return zlink.RoutingId.from(routingId);
  const toHex = (routingId as { readonly toHex?: unknown } | null)?.toHex;
  return typeof toHex === 'function' ? zlink.RoutingId.fromHex(toHex.call(routingId)) : routingId;
}

export function toNativeMessageLike(message: unknown): unknown {
  if (
    message instanceof zlink.Message ||
    Buffer.isBuffer(message) ||
    message instanceof Uint8Array ||
    typeof message === 'string'
  ) {
    return message;
  }
  const data = (message as { readonly data?: unknown } | null)?.data;
  if (typeof data === 'function') {
    const bytes = data.call(message);
    if (bytes instanceof Uint8Array) return Buffer.from(bytes);
  }
  return message;
}

export function translateBindingResultError(
  error: unknown,
  phase: 'submit' | 'completion' = 'completion'
): unknown {
  if (error instanceof zlink.SubmitError) {
    return new ZLinkBackendResultError('submit', error.result, error.nativeErrno, {
      cause: error,
      phase
    });
  }
  if (error instanceof zlink.RequestError) {
    return new ZLinkBackendResultError('request', error.result, error.nativeErrno, {
      cause: error
    });
  }
  return error;
}

export function toNativeActorRef(actor: unknown): unknown {
  if (typeof actor !== 'object' || actor === null || !('nodeRid' in actor)) {
    return actor;
  }
  return {
    ...(actor as Record<string, unknown>),
    nodeRid: toNativeRoutingId((actor as { nodeRid: unknown }).nodeRid)
  };
}
