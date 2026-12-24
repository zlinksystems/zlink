import type { Type } from '../../contracts/Common/CoreTypes';
import type { Message } from '../../contracts/Common/Message';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkRuntimeMessageFlowResult
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { RequestResult, isZLinkBackendResultError } from '../backend/runtime-values';
import type { ZLinkBackendRequestSubmission } from '../backend/contracts';
import {
  bindingRequestReply,
  translateBindingResultError
} from '../backend/node/node-backend-adapter-support';
import type { OperationHandle, OperationObserver } from '../foundation/operation-registry';
import { isAbortError } from '../abort';
import { requestResultToPublicErrorKind } from '../framework-errors-internal';
import {
  isMessageSizeExceededSubmitFailure,
  submitToRequestResult
} from '../messaging/submission-result';
import { requestTerminalError } from '../messaging/request-deadline';
import { runWithFlow, type ZLinkFlowContextValue } from '../diagnostics/flow-context';
import {
  closeMessages,
  decodeChannelReply,
  type ZLinkChannelEnvelopeCodecRegistry
} from './channel-envelope';
import type { ZLinkChannelDispatchServices } from './channel-dispatch-services';

type RequestCallerPlace = Pick<
  OperationHandle<unknown>,
  'id' | 'complete' | 'fail' | 'mapCaller' | 'setSignal'
>;

const ignoreLateReplyError = (): void => {};

/**
 * Receives the physical result of one ClientServer request and records the
 * request's end. It keeps no terminal state: the caller's place decides who
 * ends the request and calls `succeeded` or `failed` once.
 */
export class ChannelRequestReceiver<TReply> implements OperationObserver<unknown, unknown> {
  correlationId: string | undefined;
  private caller?: RequestCallerPlace;

  constructor(
    private readonly channelName: string,
    private readonly packetName: string | undefined,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly replyType: Type<unknown> | undefined,
    private readonly signal: AbortSignal | undefined,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly ambientFlow: ZLinkFlowContextValue | undefined,
    private readonly counter: { count: number }
  ) {
    counter.count += 1;
  }

  /** Nothing competes with the binding's result, so that result ends the request. */
  receive(submission: ZLinkBackendRequestSubmission): Promise<TReply> {
    return submission.reply.then(
      (parts) => {
        let value: TReply;
        try {
          value = this.decode(parts);
        } catch (error) {
          throw this.failed(error);
        }
        return this.succeeded(value);
      },
      (error) => {
        throw this.failed(mapClientServerRequestError(this.channelName, error));
      }
    );
  }

  /**
   * The caller can end before the binding does. The end is connected before the
   * signal, and the reply always gets its receiver, so a request cancelled
   * during its submit ends like any other.
   */
  deliverTo(
    caller: RequestCallerPlace,
    submission: ZLinkBackendRequestSubmission,
    onAdmitted: (() => void) | undefined
  ): void {
    this.caller = caller;
    caller.mapCaller(
      (value) => this.succeeded(value as TReply),
      (error) => this.failed(error)
    );
    caller.setSignal(this.signal);
    bindingRequestReply(
      submission as unknown as import('@zlink-systems/zlink').RequestSubmission,
      this,
      caller,
      undefined,
      onAdmitted
    );
  }

  /** The caller got another error after the submit; its reply is still decoded once and closed. */
  discard(submission: ZLinkBackendRequestSubmission): void {
    void submission.admitted.catch(ignoreLateReplyError);
    void submission.reply.then((parts) => this.decode(parts)).catch(ignoreLateReplyError);
  }

  operationCompleted(_id: bigint, parts: unknown): void {
    let value: TReply;
    try {
      value = this.decode(parts as readonly Message[]);
    } catch (error) {
      this.caller!.fail(error);
      return;
    }
    this.caller!.complete(value);
  }

  operationFailed(_id: bigint, error: unknown): void {
    this.caller!.fail(mapClientServerRequestError(this.channelName, error));
  }

  failed(error: unknown): unknown {
    this.counter.count -= 1;
    if (this.isCancellation(error)) this.trace('cancelled');
    else if (!isRemoteChannelErrorReply(error)) this.trace(requestTerminalResult(error));
    return error;
  }

  /** The caller received the signal's reason, or the AbortError that replaces an empty one. */
  private isCancellation(error: unknown): boolean {
    if (this.signal?.aborted !== true) return false;
    const reason: unknown = this.signal.reason;
    return Object.is(error, reason) || (reason == null && isAbortError(error));
  }

  private succeeded(value: TReply): TReply {
    this.counter.count -= 1;
    this.trace('succeeded');
    return value;
  }

  private decode(parts: readonly Message[]): TReply {
    try {
      return decodeChannelReply<TReply>(parts, this.codecs, this.replyType, undefined, true);
    } finally {
      closeMessages(parts);
    }
  }

  private trace(result: ZLinkRuntimeMessageFlowResult): void {
    if (this.ambientFlow !== undefined) runWithFlow(this.ambientFlow, () => this.emit(result));
    else this.emit(result);
  }

  private emit(result: ZLinkRuntimeMessageFlowResult): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
      surface: ZLinkDispatchErrorSurface.Channel,
      messageKind: ZLinkDispatchMessageKind.Request,
      channelName: this.channelName,
      channelRouteKind: 'client_server',
      serverRid: undefined,
      packetName: this.packetName,
      correlationId: this.correlationId,
      result
    });
  }
}

export function requestTerminalResult(
  error: unknown,
  signal?: AbortSignal
): ZLinkRuntimeMessageFlowResult {
  if (signal?.aborted === true) return 'cancelled';
  if (
    error instanceof ZLinkFrameworkException &&
    error.kind === ZLinkFrameworkErrorKind.ShuttingDown
  )
    return 'shutdown';
  return 'failed';
}

export function isRemoteChannelErrorReply(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    'origin' in error &&
    (error as { readonly origin?: unknown }).origin !== undefined
  );
}

export function mapClientServerRequestError(channelName: string, error: unknown): unknown {
  const failure = requestTerminalError(
    `Channel request '${channelName}'`,
    translateBindingResultError(error)
  );
  if (!isZLinkBackendResultError(failure)) return failure;
  const terminal =
    failure.operation === 'request'
      ? failure.result
      : isMessageSizeExceededSubmitFailure(failure.result, failure.nativeErrno)
        ? RequestResult.Rejected
        : submitToRequestResult(failure.result, failure.phase);
  const publicKind =
    terminal === RequestResult.NotFound
      ? ZLinkFrameworkErrorKind.Unavailable
      : requestResultToPublicErrorKind(terminal);
  // Spec 03-client-server-channel.ko.md:505,563: a request to the
  // disconnected Server finishes as Unavailable, without affecting other Servers.
  return new ZLinkFrameworkException(
    publicKind,
    `Channel '${channelName}' request failed with result ${failure.result}.`,
    failure
  );
}
