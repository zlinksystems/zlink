import type { Type } from '../../contracts/Common/CoreTypes';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  requestResultToPublicErrorKind
} from '../framework-errors-internal';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import { RequestResult, SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  isMessageSizeExceededSubmitFailure,
  submitToRequestResult,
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
  encodeChannelEnvelopePartsAtDeadline,
  encodeChannelRecordBufferAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import {
  bindingRequestReply,
  translateBindingResultError
} from '../backend/node/node-backend-adapter-support';
import { requirePublicFanoutTopic } from './fanout-service-wire';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkRouteDisconnectedError } from './route-disconnected-error';
import { currentFlowContext, runWithFlow, runWithOutboundFlow } from '../diagnostics/flow-context';

const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();
const ignoreLateReplyError = (): void => {};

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
    if (dealer.submitSend !== undefined) {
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
    return this.sendAsyncFallback(channelName, packetName, dealer, [payload]);
  }

  private async sendAsyncFallback(
    channelName: string,
    packetName: string | undefined,
    dealer: ReturnType<ZLinkChannelSocketRegistry['clientDealerForOutbound']>,
    payload: readonly Buffer[]
  ): Promise<ZLinkSubmitResult> {
    try {
      await dealer.send(payload);
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return classifyClientServerSubmitFailure(error, 'One-way send');
      }
      throw error;
    }
    this.traceSend(channelName, packetName, undefined);
    return submittedResult;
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
    existing?: PendingOperation<unknown>,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.requestResultScoped<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        existing,
        replyType
      )
    );
  }

  private requestResultScoped<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    existing?: PendingOperation<unknown>,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    let correlationId: string | undefined;
    const flowEnabled = this.dispatchServices.flowCreationEnabled();
    const ambientFlow = flowEnabled ? currentFlowContext() : undefined;
    const traceTerminal = (result: ZLinkRuntimeMessageFlowResult): void => {
      const emit = (): void => {
        this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.ReplyReceived, result)?.trace({
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind: ZLinkDispatchMessageKind.Request,
          channelName,
          channelRouteKind: 'client_server',
          serverRid: undefined,
          packetName,
          correlationId,
          result
        });
      };
      if (ambientFlow !== undefined) runWithFlow(ambientFlow, emit);
      else emit();
    };
    try {
      if (signal?.aborted === true) {
        throw signal.reason ?? createAbortError();
      }
      const dealer = this.sockets.clientDealerForOutbound(channelName);
      if (dealer.submitRequest !== undefined && existing === undefined) {
        const deadlineMs = timeoutMs === undefined ? undefined : performance.now() + timeoutMs;
        const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
        correlationId = newChannelCorrelationId();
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
          throw mapClientServerRequestError(channelName, error, signal);
        }
        if (submission.result !== SubmitResult.Backpressured) {
          // Immediate Ok: zero OperationRegistry registration, zero timer, zero AbortController.
          try {
            onAdmitted?.();
          } catch (error) {
            consumeAbandonedSubmission(submission);
            throw error;
          }
          if (signal?.aborted === true) {
            consumeAbandonedSubmission(submission);
            throw signal.reason ?? createAbortError();
          }
          const counter = this.pendingCounter(channelName);
          counter.count += 1;
          let callerSettled = false;
          const finishPending = (): boolean => {
            if (callerSettled) return false;
            callerSettled = true;
            counter.count -= 1;
            return true;
          };
          const decodedReply = submission.reply.then(
            (replyParts) => {
              if (!finishPending()) {
                closeMessages(replyParts);
                return undefined as unknown as TReply;
              }
              try {
                const value = decodeChannelReply<TReply>(
                  replyParts,
                  this.codecs,
                  replyType,
                  undefined,
                  true
                );
                traceTerminal('succeeded');
                return value;
              } catch (error) {
                if (!isRemoteChannelErrorReply(error))
                  traceTerminal(requestTerminalResult(error, signal));
                throw error;
              } finally {
                closeMessages(replyParts);
              }
            },
            (error: unknown) => {
              if (!finishPending()) {
                return undefined as unknown as TReply;
              }
              const mapped = mapClientServerRequestError(channelName, error, signal);
              if (!isRemoteChannelErrorReply(mapped))
                traceTerminal(requestTerminalResult(mapped, signal));
              throw mapped;
            }
          );
          const pending =
            signal === undefined
              ? decodedReply
              : raceWithAbortSignal(decodedReply, signal, () => {
                  if (finishPending()) {
                    traceTerminal('cancelled');
                  }
                });
          return {
            immediatelyAdmitted: true,
            pending,
            decode: identityRequestReply<TReply>,
            mapFailure: identityRequestReply
          };
        }
        // Backpressured slow path: register one logical entry bounded by the original deadline.
        let boundToRuntime = false;
        try {
          const remaining = remainingRequestTimeout(`Channel request '${channelName}'`, deadlineMs);
          const operation = this.requests.begin(remaining, signal, undefined, undefined, replyType);
          const pending = this.requests.run<TReply>(
            operation,
            (receiver) => {
              this.measureRequest(channelName, operation);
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
              boundToRuntime = true;
              bindingRequestReply(
                submission as unknown as import('@zlink-systems/zlink').RequestSubmission,
                receiver,
                operation,
                undefined,
                onAdmitted
              );
            },
            (raw) => {
              const replyParts = raw as readonly Message[];
              try {
                return decodeChannelReply<TReply>(
                  replyParts,
                  this.codecs,
                  operation.replyType,
                  undefined,
                  true
                );
              } finally {
                closeMessages(replyParts);
              }
            },
            (error) => mapClientServerRequestError(channelName, error, signal)
          );
          return {
            pending,
            decode: identityRequestReply<TReply>,
            mapFailure: identityRequestReply,
            operation: operation as PendingOperation<TReply>
          };
        } catch (error) {
          if (!boundToRuntime) consumeAbandonedSubmission(submission);
          throw error;
        }
      }

      // Fallback path for test/custom dealers without direct submitRequest or explicit existing operation.
      const operation = this.requests.begin(timeoutMs, signal, existing, undefined, replyType);
      const pending = this.requestScopedWithOperation<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        operation,
        traceTerminal,
        (cid) => {
          correlationId = cid;
        }
      );
      return {
        pending,
        decode: identityRequestReply<TReply>,
        mapFailure: identityRequestReply,
        operation: operation as PendingOperation<TReply>
      };
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return rejectZLinkRequestReply(error);
    }
  }

  request<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<TReply> {
    return runWithOutboundFlow(this.dispatchServices.flowCreationEnabled(), () =>
      this.requestScoped<TReply>(
        channelName,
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

  private requestScoped<TReply>(
    channelName: string,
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
        surface: ZLinkDispatchErrorSurface.Channel,
        messageKind: ZLinkDispatchMessageKind.Request,
        channelName,
        channelRouteKind: 'client_server',
        serverRid: undefined,
        packetName,
        correlationId,
        result
      });
    };
    try {
      if (signal?.aborted === true) {
        throw signal.reason ?? createAbortError();
      }
      const operation = this.requests.begin(timeoutMs, signal, existing);
      return this.requestScopedWithOperation<TReply>(
        channelName,
        packetName,
        request,
        timeoutMs,
        signal,
        metadata,
        onAdmitted,
        operation,
        traceTerminal,
        (cid) => {
          correlationId = cid;
        }
      );
    } catch (error) {
      if (!isRemoteChannelErrorReply(error)) traceTerminal(requestTerminalResult(error, signal));
      return Promise.reject(error);
    }
  }

  private requestScopedWithOperation<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    metadata: ReadonlyMap<string, string> | undefined,
    onAdmitted: (() => void) | undefined,
    operation: PendingOperation<unknown>,
    traceTerminal: (result: ZLinkRuntimeMessageFlowResult) => void,
    setCorrelationId: (cid: string) => void
  ): Promise<TReply> {
    return this.requests.run<TReply>(
      operation,
      (receiver) => {
        this.measureRequest(channelName, operation);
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
        const deadlineMs = requestOperation.deadlineMs;
        const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
        const dealer = this.sockets.clientDealerForOutbound(channelName);
        const correlationId = newChannelCorrelationId();
        setCorrelationId(correlationId);
        const parts = encodeChannelEnvelopePartsAtDeadline(
          ZLinkChannelMessageKind.Request,
          channelName,
          packetName,
          request,
          deadlineUnixMs,
          undefined,
          this.codecs,
          correlationId,
          this.dispatchServices.flowCreationEnabled(),
          metadata,
          'record'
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
        dealer.request(
          parts,
          remainingRequestTimeout(`Channel request '${channelName}'`, deadlineMs),
          onAdmitted,
          requestOperation,
          receiver
        );
      },
      (raw) => {
        const replyParts = raw as readonly Message[];
        try {
          return decodeChannelReply<TReply>(
            replyParts,
            this.codecs,
            operation.replyType,
            undefined,
            true
          );
        } finally {
          closeMessages(replyParts);
        }
      },
      (error) => mapClientServerRequestError(channelName, error, signal)
    );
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
        return classifySubmitResult(
          error.result,
          'One-way send',
          error.phase,
          error,
          error.nativeErrno
        );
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
    let completed = false;
    const complete = (): void => {
      if (completed) return;
      completed = true;
      counter.count -= 1;
    };
    operation.mapCaller(
      (value) => {
        complete();
        return value;
      },
      (error) => {
        complete();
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

export function requestTerminalResult(
  error: unknown,
  signal: AbortSignal | undefined
): ZLinkRuntimeMessageFlowResult {
  if (signal?.aborted === true) return 'cancelled';
  if (error instanceof ZLinkFrameworkException) {
    if (error.kind === ZLinkFrameworkErrorKind.ShuttingDown) return 'shutdown';
  }
  return 'failed';
}

export function isRemoteChannelErrorReply(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    'origin' in error &&
    (error as { readonly origin?: unknown }).origin !== undefined
  );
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

function mapClientServerRequestError(
  channelName: string,
  error: unknown,
  signal: AbortSignal | undefined
): unknown {
  const translated = translateBindingResultError(error);
  if (signal?.aborted !== true && isZLinkBackendResultError(translated)) {
    const terminal =
      translated.operation === 'request'
        ? translated.result
        : isMessageSizeExceededSubmitFailure(translated.result, translated.nativeErrno)
          ? RequestResult.Rejected
          : submitToRequestResult(translated.result, translated.phase);
    // Spec 03-client-server-channel.ko.md:505,563: an in-flight ClientServer
    // request whose selected Server disconnects finishes with Unavailable.
    const publicKind =
      terminal === RequestResult.NotFound
        ? ZLinkFrameworkErrorKind.Unavailable
        : requestResultToPublicErrorKind(terminal);
    return new ZLinkFrameworkException(
      publicKind,
      `Channel '${channelName}' request failed with result ${translated.result}.`,
      translated
    );
  }
  return translated;
}

function consumeAbandonedSubmission(
  submission: import('../backend/contracts').ZLinkBackendRequestSubmission
): void {
  void submission.admitted.catch(ignoreLateReplyError);
  void submission.reply.then((replyParts) => {
    closeMessages(replyParts);
  }, ignoreLateReplyError);
}

function raceWithAbortSignal<TReply>(
  decodedReply: Promise<TReply>,
  signal: AbortSignal,
  onCancelled: () => void
): Promise<TReply> {
  if (signal.aborted) {
    onCancelled();
    void decodedReply.catch(ignoreLateReplyError);
    return Promise.reject(signal.reason ?? createAbortError());
  }
  return new Promise<TReply>((resolve, reject) => {
    const onAbort = (): void => {
      onCancelled();
      void decodedReply.catch(ignoreLateReplyError);
      reject(signal.reason ?? createAbortError());
    };
    signal.addEventListener('abort', onAbort, { once: true });
    decodedReply.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      }
    );
  });
}
