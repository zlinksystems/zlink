import { constants as osConstants } from 'node:os';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  requestResultToPublicErrorKind
} from '../framework-errors-internal';
import { ZLinkFrameworkException } from '../../contracts';
import {
  RequestResult,
  SubmitResult,
  isZLinkBackendResultError
} from '../backend/runtime-values';

const EMSGSIZE_ERRNO = osConstants.errno.EMSGSIZE;

export function isMessageSizeExceededSubmitFailure(
  result: number,
  nativeErrno?: number
): boolean {
  return result === SubmitResult.InvalidArgument && nativeErrno === EMSGSIZE_ERRNO;
}
export enum ZLinkSubmitStatus {
  Submitted = 'submitted',
  Backpressured = 'backpressured',
  TimedOut = 'timedOut',
  TargetNotFound = 'targetNotFound',
  RouteNotConnected = 'routeNotConnected',
  Shutdown = 'shutdown'
}

export interface ZLinkSubmitResult {
  readonly status: ZLinkSubmitStatus;
}

export const submittedResult: ZLinkSubmitResult = Object.freeze({
  status: ZLinkSubmitStatus.Submitted
});

/** Projects typed submit failure; capacity refusal has no admission wait token. */
export function submitToRequestResult(
  result: number,
  phase: 'submit' | 'completion',
  nativeErrno?: number
): number {
  if (isMessageSizeExceededSubmitFailure(result, nativeErrno)) {
    return RequestResult.Rejected;
  }
  switch (result) {
    case SubmitResult.Ok:
      return RequestResult.Ok;
    case SubmitResult.Backpressured:
      return RequestResult.NotConnected;
    case SubmitResult.NotConnected:
      return RequestResult.NotConnected;
    case SubmitResult.NotFound:
      return phase === 'submit' ? RequestResult.NotFound : RequestResult.NotConnected;
    case SubmitResult.NotAdmitted:
      return RequestResult.Rejected;
    case SubmitResult.InvalidHandle:
    case SubmitResult.InvalidArgument:
    case SubmitResult.ThreadViolation:
      return RequestResult.InvalidArgument;
    case SubmitResult.InvalidState:
      return RequestResult.InvalidState;
    case SubmitResult.NotSupported:
      return RequestResult.NotSupported;
    case SubmitResult.Terminated:
      return RequestResult.Terminated;
    default:
      return RequestResult.InternalError;
  }
}

export function classifySubmitResult(
  result: number,
  operation: string,
  phase: 'submit' | 'completion' = 'submit',
  cause?: unknown,
  nativeErrno?: number
): ZLinkSubmitResult {
  const effectiveErrno =
    nativeErrno ?? (isZLinkBackendResultError(cause) ? cause.nativeErrno : undefined);
  const terminal = submitToRequestResult(result, phase, effectiveErrno);
  switch (terminal) {
    case RequestResult.Ok:
      return submittedResult;
    case RequestResult.TimedOut:
      return { status: ZLinkSubmitStatus.TimedOut };
    case RequestResult.NotFound:
      return { status: ZLinkSubmitStatus.TargetNotFound };
    case RequestResult.NotConnected:
      return { status: ZLinkSubmitStatus.RouteNotConnected };
    case RequestResult.Terminated:
      return { status: ZLinkSubmitStatus.Shutdown };
    default:
      throw new ZLinkFrameworkException(
        requestResultToPublicErrorKind(terminal),
        `${operation} failed with submit result ${result}.`,
        cause
      );
  }
}

export function requireOneWayCompletion(
  result: ZLinkSubmitResult,
  operation: string,
  notFoundKind: ZLinkFrameworkInternalErrorKind = ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
): void {
  switch (result.status) {
    case ZLinkSubmitStatus.Submitted:
      return;
    case ZLinkSubmitStatus.TimedOut:
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        `${operation} did not obtain admission before its deadline.`,
        true
      );
    case ZLinkSubmitStatus.Backpressured:
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `${operation} has no admission wait token.`,
        true
      );
    case ZLinkSubmitStatus.TargetNotFound:
      throw createInternalFrameworkException(notFoundKind, `${operation} target was not found.`);
    case ZLinkSubmitStatus.RouteNotConnected:
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `${operation} route is not connected.`,
        true
      );
    case ZLinkSubmitStatus.Shutdown:
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        `${operation} was rejected because the runtime is shutting down.`
      );
  }
}

export function requirePublishCompletion(result: ZLinkSubmitResult, operation: string): void {
  requireOneWayCompletion(result, operation);
}

export function requireClassicFanoutCompletion(result: ZLinkSubmitResult, operation: string): void {
  requireOneWayCompletion(
    result.status === ZLinkSubmitStatus.Backpressured
      ? { status: ZLinkSubmitStatus.TimedOut }
      : result,
    operation
  );
}

export function throwAlreadySubmitted(operation: string): never {
  throw createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.AlreadySubmitted,
    `${operation} has already been submitted.`
  );
}
