import type { Type } from '../../contracts/Common/CoreTypes';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import { RequestCaller } from '../foundation/request-caller';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind
} from '../framework-errors-internal';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import { SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  isMessageSizeExceededSubmitFailure,
  submittedResult,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import {
  identityRequestReply,
  rejectZLinkRequestReply,
  type ZLinkRequestResult
} from '../messaging/request-result';
import {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  type ZLinkRuntimeMessageFlowResult,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { createAbortError, throwIfAborted } from '../abort';
import {
  closeMessages,
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  encodeChannelRecordBufferAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import { requirePublicFanoutTopic } from './fanout-service-wire';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkRouteDisconnectedError } from './route-disconnected-error';
import { currentFlowContext, runWithFlow, runWithOutboundFlow } from '../diagnostics/flow-context';
import {
  ChannelRequestReceiver,
  isRemoteChannelErrorReply,
  mapClientServerRequestError,
  requestTerminalResult
} from './channel-request-terminal';

const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();
// Registry IDs start at 1; an unregistered request has none.
const UNREGISTERED_REQUEST = 0n;

export class ZLinkChannelOutboundOperations {
  private readonly pendingCounters = new Map<string, { count: number }>();
  constructor(
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly requests = new RequestRuntime()
  ) {}

  private pendingCounter(channelName: string): { count: number } {
    let counter = this.pendingCounters.get(channelName);
    if (counter === undefined) {
      counter = { count: 0 };
      this.pendingCounters.set(channelName, counter);
    }
    return counter;
  }

  pendingRequestCount(channelName: string): number {
    return this.pendingCounters.get(channelName)?.count ?? 0;
  }

  send(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    // Call-scoped flow (spec 27 §4): the envelope encoder and the trace
    // points below share one ambient flow that does not outlive this call.
    try {
      return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
        this.sendScoped(channelName, packetName, message, metadata)
      );
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private sendScoped(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    const dealer = this.sockets.clientDealerForOutbound(channelName);
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    const payload = encodeChannelRecordBufferAtDeadline(
      ZLinkChannelMessageKind.Command,
      channelName,
      packetName,
      message,
      undefined,
      undefined,
      this.codecs,
      undefined,
      flowEnabled,
      metadata
    );
    let submission: import('../backend/raw-binding-port').ZLinkRawSendSubmission;
    try {
      submission = dealer.submitSend(payload);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifyClientServerSubmitFailure(error, 'One-way send');
      }
      throw error;
    }
    if (submission.result !== SubmitResult.Backpressured) {
      this.traceSend(channelName, packetName, undefined);
      return submittedResult;
    }
    const flow = flowEnabled ? currentFlowContext() : undefined;
    return submission.admitted.then(
      () => {
        if (flow !== undefined)
          runWithFlow(flow, () => this.traceSend(channelName, packetName, undefined));
        else this.traceSend(channelName, packetName, undefined);
        return submittedResult;
      },
      (error: unknown) => {
        if (isZLinkBackendResultError(error) && error.operation === 'submit') {
          return classifyClientServerSubmitFailure(error, 'One-way send');
        }
        throw error;
      }
    );
  }

  private traceSend(
    channelName: string,
    packetName: string | undefined,
    serverRid: string | undefined
  ): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
      surface: ZLinkDispatchErrorSurface.Channel,
      messageKind: ZLinkDispatchMessageKind.Send,
      channelName,
      channelRouteKind: 'client_server',
      serverRid,
      packetName,
      correlationId: undefined
    });
  }

  /**
   * ClientServer request fast path (spec 01-submit-and-completion.ko.md §10.1:476-482):
   * an immediately accepted (`SubmitResult.Ok`) request registers nothing in
   * `RequestRuntime` / `OperationRegistry` and creates no timer or AbortController.
   * Only `SubmitResult.Backpressured` registers a single `RequestRuntime` entry
   * bounded by the original absolute deadline.
   */
  requestResult<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    if (!flowEnabled)
      return this.requestInFlow<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        replyType,
        false
      );
    return runWithOutboundFlow(true, () =>
      this.requestInFlow<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        replyType,
        true
      )
    );
  }

  private requestInFlow<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    metadata: ReadonlyMap<string, string> | undefined,
    onAdmitted: (() => void) | undefined,
    replyType: Type<TReply> | undefined,
    flowEnabled: boolean
  ): ZLinkRequestResult<TReply> {
    const receiver = new ChannelRequestReceiver<TReply>(
      channelName,
      packetName,
      this.codecs,
      replyType,
      signal,
      this.dispatchServices,
      flowEnabled ? currentFlowContext() : undefined,
      this.pendingCounter(channelName)
    );
    try {
      if (signal?.aborted === true) throw signal.reason ?? createAbortError();
      const dealer = this.sockets.clientDealerForOutbound(channelName);
      const deadlineMs = timeoutMs === undefined ? undefined : performance.now() + timeoutMs;
      const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
      const correlationId = (receiver.correlationId = newChannelCorrelationId());
      const payload = encodeChannelRecordBufferAtDeadline(
        ZLinkChannelMessageKind.Request,
        channelName,
        packetName,
        request,
        deadlineUnixMs,
        undefined,
        this.codecs,
        correlationId,
        flowEnabled,
        metadata ?? EMPTY_OUTBOUND_METADATA
      );
      this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
        surface: ZLinkDispatchErrorSurface.Channel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName,
        channelRouteKind: 'client_server',
        serverRid: undefined,
        packetName,
        correlationId
      });
      const submitTimeoutMs = remainingRequestTimeout(
        `Channel request '${channelName}'`,
        deadlineMs
      );
      let submission: import('../backend/contracts').ZLinkBackendRequestSubmission;
      try {
        submission = dealer.submitRequest(payload, submitTimeoutMs, deadlineMs);
      } catch (error) {
        throw mapClientServerRequestError(channelName, error);
      }
      let operation: PendingOperation<TReply> | undefined;
      try {
        // One logical entry, bounded by the original deadline, ends a waiting request. A request
        // accepted at once has no OperationRegistry entry, timer or AbortController.
        if (submission.result === SubmitResult.Backpressured)
          operation = this.requests.begin<TReply>(timeoutMs, undefined, undefined, deadlineMs);
        else if (signal === undefined) onAdmitted?.();
      } catch (error) {
        receiver.discard(submission);
        throw error;
      }
      let pending: Promise<TReply>;
      if (operation !== undefined) {
        pending = operation.promise;
        receiver.deliverTo(operation, submission, onAdmitted);
      } else if (signal === undefined) {
        pending = receiver.receive(submission);
      } else {
        const caller = new RequestCaller<TReply>(UNREGISTERED_REQUEST);
        pending = caller.open();
        receiver.deliverTo(caller, submission, onAdmitted);
      }
      return {
        immediatelyAdmitted: operation === undefined,
        pending,
        decode: identityRequestReply<TReply>,
        mapFailure: identityRequestReply,
        operation
      };
    } catch (error) {
      return rejectZLinkRequestReply(receiver.failed(error));
    }
  }

  request<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void
  ): Promise<TReply> {
    return this.requestResult<TReply>(
      channelName,
      packetName,
      request,
      timeoutMs,
      signal,
      metadata,
      onAdmitted
    ).pending as Promise<TReply>;
  }

  tryPublish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): ZLinkSubmitResult {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.tryPublishScoped(channelName, topic, packetName, event, metadata)
    );
  }

  private tryPublishScoped(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata: ReadonlyMap<string, string>
  ): ZLinkSubmitResult {
    requirePublicFanoutTopic(topic);
    const publisher = this.sockets['publisher'](channelName);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Publish,
      channelName,
      packetName,
      event,
      undefined,
      topic,
      this.codecs,
      undefined,
      // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
      // while tracing is enabled; Off suppresses envelope flow fields (§4).
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    publisher.publish(topic, parts);
    return publishResult(ZLinkSubmitStatus.Submitted);
  }

  publish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    signal?: AbortSignal,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.publishScoped(channelName, topic, packetName, event, signal, metadata)
    );
  }

  private async publishScoped(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    signal?: AbortSignal,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    requirePublicFanoutTopic(topic);
    const publisher = this.sockets['publisher'](channelName);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Publish,
      channelName,
      packetName,
      event,
      undefined,
      topic,
      this.codecs,
      undefined,
      // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
      // while tracing is enabled; Off suppresses envelope flow fields (§4).
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    throwIfAborted(signal);
    publisher.publish(topic, parts);
    return publishResult(ZLinkSubmitStatus.Submitted);
  }

  routeSubmit(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.routeSubmitScoped(routerChannelId, targetNodeRid, packetName, message, metadata)
    );
  }

  private async routeSubmitScoped(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA
  ): Promise<ZLinkSubmitResult> {
    const router = this.sockets.routeRouter(routerChannelId);
    const parts = encodeChannelEnvelopeParts(
      ZLinkChannelMessageKind.Command,
      routerChannelId,
      packetName,
      message,
      undefined,
      undefined,
      codecsForFrameworkPacket(packetName, this.codecs),
      undefined,
      this.dispatchServices.flowCreationEnabled(),
      metadata
    ) as readonly Message[];
    try {
      await router.send(targetNodeRid, parts);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifySubmitResult(error.result, 'One-way send', error.phase, error);
      }
      throw error;
    }
    this.traceRouteSend(routerChannelId, targetNodeRid, packetName);
    return { status: ZLinkSubmitStatus.Submitted };
  }

  private traceRouteSend(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined
  ): void {
    this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
      surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
      messageKind: ZLinkDispatchMessageKind.Send,
      channelName: routerChannelId,
      packetName,
      correlationId: undefined,
      targetRid: targetNodeRid
    });
  }

  routeRequest<TReply>(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.routeRequestScoped<TReply>(
        routerChannelId,
        targetNodeRid,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        requestOperation
      )
    );
  }

  private routeRequestScoped<TReply>(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>
  ): Promise<TReply> {
    let correlationId: string | undefined;
    const traceTerminal = (result: ZLinkRuntimeMessageFlowResult): void => {
      this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
        surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName: routerChannelId,
        channelRouteKind: 'route_mesh',
        packetName,
        correlationId,
        targetRid: targetNodeRid,
        result
      });
    };
    try {
      if (signal?.aborted === true) {
        throw signal.reason ?? createAbortError();
      }
      const operation = this.requests.begin(timeoutMs, signal, existing);
      const reply = this.requests.run<TReply>(
        operation,
        (receiver) => {
          this.measureRequest(routerChannelId, operation);
          operation.mapCaller(
            (value) => {
              traceTerminal('succeeded');
              return value;
            },
            (error) => {
              if (!isRemoteChannelErrorReply(error))
                traceTerminal(requestTerminalResult(error, signal));
              throw error;
            }
          );

          const requestOperation = operation;
          const router = this.sockets.routeRouter(routerChannelId);
          if (this.sockets.routeMemberStatus(routerChannelId, targetNodeRid) === 'missing') {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
              `Route channel '${routerChannelId}' has no member '${targetNodeRid}'.`
            );
          }
          correlationId = newChannelCorrelationId();
          const parts = encodeChannelEnvelopeParts(
            ZLinkChannelMessageKind.Request,
            routerChannelId,
            packetName,
            request,
            timeoutMs,
            undefined,
            codecsForFrameworkPacket(packetName, this.codecs),
            correlationId,
            this.dispatchServices.flowCreationEnabled(),
            metadata
          ) as readonly Message[];
          this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
            surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            messageKind: ZLinkDispatchMessageKind.Request,
            channelName: routerChannelId,
            channelRouteKind: 'route_mesh',
            packetName,
            correlationId,
            targetRid: targetNodeRid
          });
          router.request(targetNodeRid, parts, timeoutMs, onAdmitted, requestOperation, receiver);
        },
        (raw) => {
          const replyParts = raw as readonly Message[];
          try {
            return decodeChannelReply<TReply>(replyParts, this.codecs, operation.replyType);
          } finally {
            closeMessages(replyParts);
          }
        },
        (error) => {
          if (
            this.sockets.routeMemberStatus(routerChannelId, targetNodeRid) === 'disconnected' &&
            (isSubmitDeadline(error) || error instanceof ZLinkRouteDisconnectedError)
          ) {
            return createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RouteNotConnected,
              `Route channel '${routerChannelId}' member '${targetNodeRid}' is not connected.`,
              true,
              error
            );
          }
          return error;
        }
      );
      return reply;
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return Promise.reject(error);
    }
  }

  private measureRequest(channel: string, operation: PendingOperation<unknown>): void {
    const counter = this.pendingCounter(channel);
    counter.count += 1;
    operation.mapCaller(
      (value) => {
        counter.count -= 1;
        return value;
      },
      (error) => {
        counter.count -= 1;
        throw error;
      }
    );
  }
}

function isSubmitDeadline(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
  );
}

function publishResult(status: ZLinkSubmitStatus): ZLinkSubmitResult {
  return { status };
}

function classifyClientServerSubmitFailure(
  error: import('../backend/runtime-values').ZLinkBackendResultError,
  operation: string
): ZLinkSubmitResult {
  if (isMessageSizeExceededSubmitFailure(error.result, error.nativeErrno)) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Rejected,
      `${operation} failed because the message exceeded the receiver max message size.`,
      error
    );
  }
  return classifySubmitResult(error.result, operation, error.phase, error);
}
