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
  encodeChannelRecordBufferAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import {
  translateBindingResultError,
  withdrawWithOperation
} from '../backend/node/node-backend-adapter-support';
import { requirePublicFanoutTopic } from './fanout-service-wire';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { ZLinkRouteDisconnectedError } from './route-disconnected-error';
import { isEncoderPayloadFailure, type ZLinkOutboundCall } from '../diagnostics/encode-failure';
import { currentFlowContext, runWithFlow, runWithOutboundFlow } from '../diagnostics/flow-context';

const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();
const ignoreLateReplyError = (): void => {};
const OUTBOUND_ENVELOPE_KINDS = Object.freeze({
  [ZLinkDispatchMessageKind.Request]: ZLinkChannelMessageKind.Request,
  [ZLinkDispatchMessageKind.Send]: ZLinkChannelMessageKind.Command,
  [ZLinkDispatchMessageKind.Publish]: ZLinkChannelMessageKind.Publish
});

interface ClientServerDrainWaiter {
  readonly channel: ClientServerDrainChannelState;
  readonly onNoServingServer: () => void;
}

interface ClientServerDrainChannelState {
  readonly channelName: string;
  readonly signalState: ClientServerDrainSignalState;
  readonly waiters: Set<ClientServerDrainWaiter>;
  observation?: ReturnType<ZLinkChannelSocketRegistry['clientServerMonitoringSource']>;
  checking: boolean;
  revision: number;
}

interface ClientServerDrainSignalState {
  readonly signal: AbortSignal;
  readonly channels: Map<string, ClientServerDrainChannelState>;
  readonly onAbort: () => void;
}

export class ZLinkChannelOutboundOperations {
  private readonly pendingCounters = new Map<string, { count: number }>();
  private readonly clientServerDrainStates = new Map<AbortSignal, ClientServerDrainSignalState>();
  constructor(
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly codecs: ZLinkChannelEnvelopeCodecRegistry,
    private readonly dispatchServices: ZLinkChannelDispatchServices,
    private readonly requests = new RequestRuntime(),
    private readonly outboundDrainingSignal?: () => AbortSignal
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
    const payload = this.encodeClientServerRecord(
      ZLinkDispatchMessageKind.Send,
      channelName,
      packetName,
      message,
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
    let withdrawnForDrain = false;
    const stopWatching = this.watchClientServerDrain(
      channelName,
      this.outboundDrainingSignal?.(),
      submission.admitted,
      () => {
        withdrawnForDrain = submission.withdraw?.() === true;
      }
    );
    return submission.admitted.then(
      () => {
        stopWatching();
        if (flow !== undefined)
          runWithFlow(flow, () => this.traceSend(channelName, packetName, undefined));
        else this.traceSend(channelName, packetName, undefined);
        return submittedResult;
      },
      (error: unknown) => {
        stopWatching();
        if (withdrawnForDrain) throw this.drainingShutdownError();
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

  private registerClientServerDrainWaiter(
    channelName: string,
    signal: AbortSignal | undefined,
    onNoServingServer: () => void
  ): ClientServerDrainWaiter | undefined {
    if (signal === undefined) return undefined;
    let signalState = this.clientServerDrainStates.get(signal);
    if (signalState === undefined) {
      const channels = new Map<string, ClientServerDrainChannelState>();
      const created: ClientServerDrainSignalState = {
        signal,
        channels,
        onAbort: () => {
          for (const channel of channels.values()) this.startClientServerDrainObservation(channel);
          if (
            channels.size === 0 &&
            this.clientServerDrainStates.get(signal)?.channels === channels
          )
            this.clientServerDrainStates.delete(signal);
        }
      };
      signalState = created;
      this.clientServerDrainStates.set(signal, created);
      if (!signal.aborted) signal.addEventListener('abort', created.onAbort, { once: true });
    }

    let channel = signalState.channels.get(channelName);
    if (channel === undefined) {
      channel = {
        channelName,
        signalState,
        waiters: new Set(),
        checking: false,
        revision: 0
      };
      signalState.channels.set(channelName, channel);
    }
    const waiter: ClientServerDrainWaiter = { channel, onNoServingServer };
    channel.waiters.add(waiter);
    if (signal.aborted) signalState.onAbort();
    return waiter;
  }

  private disposeClientServerDrainWaiter(waiter: ClientServerDrainWaiter | undefined): void {
    if (waiter === undefined) return;
    const channelState = waiter.channel;
    if (!channelState.waiters.delete(waiter)) return;
    if (channelState.waiters.size === 0) this.disposeClientServerDrainChannel(channelState);
  }

  private watchClientServerDrain(
    channelName: string,
    signal: AbortSignal | undefined,
    admitted: Promise<unknown>,
    onNoServingServer: () => void
  ): () => void {
    const waiter = this.registerClientServerDrainWaiter(channelName, signal, onNoServingServer);
    if (waiter === undefined) return () => {};
    const dispose = (): void => this.disposeClientServerDrainWaiter(waiter);
    void admitted.then(dispose, dispose);
    return dispose;
  }

  private startClientServerDrainObservation(channel: ClientServerDrainChannelState): void {
    if (channel.waiters.size === 0) return;
    if (channel.observation === undefined) {
      const observation = this.sockets.clientServerMonitoringSource(channel.channelName);
      channel.observation = observation;
      observation.onChange(() => this.checkClientServerDrain(channel));
    }
    this.checkClientServerDrain(channel);
  }

  private checkClientServerDrain(channel: ClientServerDrainChannelState): void {
    if (channel.waiters.size === 0 || channel.observation === undefined) return;
    if (channel.checking) {
      channel.revision += 1;
      return;
    }
    channel.checking = true;
    try {
      for (;;) {
        const seen = channel.revision;
        const targets = this.sockets.clientServerActiveTargets(channel.channelName);
        if (channel.waiters.size === 0) return;
        if (channel.revision !== seen) continue;
        const hasServingServer = targets.some(
          (target) => target.state === 'serving' && target.weight > 0
        );
        if (!hasServingServer) {
          const waiters = [...channel.waiters];
          for (const waiter of waiters) {
            if (!channel.waiters.delete(waiter)) continue;
            if (channel.waiters.size === 0) this.disposeClientServerDrainChannel(channel);
            waiter.onNoServingServer();
          }
          if (channel.revision !== seen) continue;
          if (channel.waiters.size === 0) this.disposeClientServerDrainChannel(channel);
          return;
        }
        return;
      }
    } finally {
      channel.checking = false;
    }
  }

  private disposeClientServerDrainObservation(channel: ClientServerDrainChannelState): void {
    const observation = channel.observation;
    if (observation === undefined) return;
    channel.observation = undefined;
    void observation.dispose();
  }

  private disposeClientServerDrainChannel(channel: ClientServerDrainChannelState): void {
    this.disposeClientServerDrainObservation(channel);
    channel.signalState.channels.delete(channel.channelName);
    if (channel.signalState.channels.size > 0 || !channel.signalState.signal.aborted) return;
    channel.signalState.signal.removeEventListener('abort', channel.signalState.onAbort);
    this.clientServerDrainStates.delete(channel.signalState.signal);
  }

  private drainingShutdownError(): ZLinkFrameworkException {
    return new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ShuttingDown,
      'Host is draining outbound calls.'
    );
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
    let encoding = false;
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
      const deadlineMs =
        existing !== undefined
          ? existing.deadlineMs
          : timeoutMs === undefined
            ? undefined
            : performance.now() + timeoutMs;
      const deadlineUnixMs = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
      correlationId = newChannelCorrelationId();
      encoding = true;
      const payload = this.encodeClientServerRecord(
        ZLinkDispatchMessageKind.Request,
        channelName,
        packetName,
        request,
        metadata ?? EMPTY_OUTBOUND_METADATA,
        deadlineUnixMs,
        correlationId
      );
      encoding = false;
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
      // The user codec can cancel the request while it encodes.
      if (isSignalAborted(signal)) throw signal!.reason ?? createAbortError();
      let submission: import('../backend/contracts').ZLinkBackendRequestSubmission;
      try {
        submission = dealer.submitRequest(payload, submitTimeoutMs, deadlineMs);
      } catch (error) {
        throw mapClientServerRequestError(channelName, error, signal);
      }
      if (submission.result !== SubmitResult.Backpressured && existing === undefined) {
        // Immediate Ok: zero OperationRegistry registration, zero timer, zero AbortController.
        try {
          onAdmitted?.();
        } catch (error) {
          consumeAbandonedSubmission(submission);
          throw error;
        }
        if (isSignalAborted(signal)) {
          consumeAbandonedSubmission(submission);
          throw signal!.reason ?? createAbortError();
        }
        const counter = this.pendingCounter(channelName);
        counter.count += 1;
        const { sentRequests } = this.requests.registry;
        sentRequests.begin();
        let callerSettled = false;
        const finishPending = (): boolean => {
          if (callerSettled) return false;
          callerSettled = true;
          counter.count -= 1;
          sentRequests.end();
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
      // Backpressured slow path (or caller-supplied existing operation in tests):
      // register one logical entry bounded by the original deadline.
      const operation = this.requests.begin<TReply>(
        timeoutMs,
        signal,
        existing,
        deadlineMs,
        replyType
      );
      if (operation.isPending()) {
        const counter = this.pendingCounter(channelName);
        counter.count += 1;
        let pendingDecremented = false;
        let drainWaiter: ClientServerDrainWaiter | undefined;
        operation.mapCaller(
          (value) => {
            if (!pendingDecremented) {
              pendingDecremented = true;
              counter.count -= 1;
            }
            traceTerminal('succeeded');
            return value;
          },
          (error) => {
            if (!pendingDecremented) {
              pendingDecremented = true;
              counter.count -= 1;
            }
            this.disposeClientServerDrainWaiter(drainWaiter);
            if (!isRemoteChannelErrorReply(error))
              traceTerminal(requestTerminalResult(error, signal));
            throw error;
          }
        );
        const nativeSubmission =
          submission as unknown as import('@zlink-systems/zlink').RequestSubmission;
        void nativeSubmission.reply.then(
          (replyParts) => {
            let decoded: TReply;
            try {
              decoded = decodeChannelReply<TReply>(
                replyParts as unknown as readonly Message[],
                this.codecs,
                operation.replyType,
                undefined,
                true
              );
            } catch (error) {
              operation.fail(error);
              return;
            } finally {
              closeMessages(replyParts as unknown as readonly Message[]);
            }
            operation.complete(decoded);
          },
          (error) => {
            operation.fail(
              mapClientServerRequestError(channelName, translateBindingResultError(error), signal)
            );
          }
        );
        if (submission.result === SubmitResult.Backpressured) {
          withdrawWithOperation(nativeSubmission, operation);
          drainWaiter = this.registerClientServerDrainWaiter(
            channelName,
            this.outboundDrainingSignal?.(),
            () => {
              const failure = this.drainingShutdownError();
              if (operation.withdraw?.() === true) {
                operation.fail(failure);
                return;
              }
              void submission.admitted.then(
                () => operation.fail(failure),
                () => {}
              );
            }
          );
          if (!operation.isPending()) this.disposeClientServerDrainWaiter(drainWaiter);
          void nativeSubmission.admitted.then(
            () => {
              this.disposeClientServerDrainWaiter(drainWaiter);
              try {
                onAdmitted?.();
              } catch (error) {
                operation.fail(mapClientServerRequestError(channelName, error, signal));
              }
            },
            (error) => {
              this.disposeClientServerDrainWaiter(drainWaiter);
              operation.fail(
                mapClientServerRequestError(
                  channelName,
                  translateBindingResultError(error, 'completion'),
                  signal
                )
              );
            }
          );
        } else {
          try {
            onAdmitted?.();
          } catch (error) {
            operation.fail(mapClientServerRequestError(channelName, error, signal));
          }
        }
      }
      return {
        pending: operation.promise,
        decode: identityRequestReply<TReply>,
        mapFailure: identityRequestReply,
        operation
      };
    } catch (error) {
      // A payload that could not be encoded has its `encode_error` record only.
      if (!(encoding && isEncoderPayloadFailure(error)) && !isRemoteChannelErrorReply(error))
        traceTerminal(requestTerminalResult(error, signal));
      if (existing !== undefined && existing.isPending()) {
        const pending = this.requests.run<TReply>(
          existing,
          () => {
            throw error;
          },
          (raw) => raw as TReply,
          identityRequestReply
        );
        return {
          pending,
          decode: identityRequestReply<TReply>,
          mapFailure: identityRequestReply,
          operation: existing as PendingOperation<TReply>
        };
      }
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
    return this.requestResult<TReply>(
      channelName,
      packetName,
      request,
      timeoutMs,
      signal,
      metadata,
      onAdmitted,
      requestOperation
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Publish,
      channelName,
      packetName,
      event,
      metadata,
      topic
    );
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Publish,
      channelName,
      packetName,
      event,
      metadata,
      topic
    );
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
    const parts = this.encodeEnvelope(
      ZLinkDispatchMessageKind.Send,
      routerChannelId,
      packetName,
      message,
      metadata,
      undefined,
      targetNodeRid
    );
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
              if (operation.payloadEncodeFailed !== true && !isRemoteChannelErrorReply(error))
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
          const parts = this.encodeEnvelope(
            ZLinkDispatchMessageKind.Request,
            routerChannelId,
            packetName,
            request,
            metadata,
            undefined,
            targetNodeRid,
            timeoutMs,
            correlationId,
            operation
          );
          this.dispatchServices.beginOutbound(ZLinkMessageFlowOutcome.Sent)?.trace({
            surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            messageKind: ZLinkDispatchMessageKind.Request,
            channelName: routerChannelId,
            channelRouteKind: 'route_mesh',
            packetName,
            correlationId,
            targetRid: targetNodeRid
          });
          // The user codec can cancel the request while it encodes.
          if (!requestOperation.isPending()) return;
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

  private encodeClientServerRecord(
    messageKind: ZLinkDispatchMessageKind.Request | ZLinkDispatchMessageKind.Send,
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    deadlineUnixMs?: number,
    correlationId?: string
  ): Buffer {
    try {
      return encodeChannelRecordBufferAtDeadline(
        messageKind === ZLinkDispatchMessageKind.Request
          ? ZLinkChannelMessageKind.Request
          : ZLinkChannelMessageKind.Command,
        channelName,
        packetName,
        message,
        deadlineUnixMs,
        undefined,
        this.codecs,
        correlationId,
        this.dispatchServices.flowCreationEnabled(),
        metadata
      );
    } catch (error) {
      this.dispatchServices
        .outboundDispatchErrors()
        .reportEncodeFailure(error, message, packetName, {
          surface: ZLinkDispatchErrorSurface.Channel,
          messageKind,
          channelName,
          correlationId
        });
      throw error;
    }
  }

  /** Encodes a Classic fanout publish (`topic`) or a message to one route member. */
  private encodeEnvelope(
    messageKind:
      | ZLinkDispatchMessageKind.Request
      | ZLinkDispatchMessageKind.Send
      | ZLinkDispatchMessageKind.Publish,
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string> | undefined,
    topic?: string,
    targetRid?: string,
    timeoutMs?: number,
    correlationId?: string,
    call?: ZLinkOutboundCall
  ): readonly Message[] {
    try {
      return encodeChannelEnvelopeParts(
        OUTBOUND_ENVELOPE_KINDS[messageKind],
        channelName,
        packetName,
        message,
        timeoutMs,
        topic,
        this.codecs,
        correlationId,
        // Spec 27 §5: every Classic-fanout branch carries the origin flow pair
        // while tracing is enabled; Off suppresses envelope flow fields (§4).
        this.dispatchServices.flowCreationEnabled(),
        metadata
      ) as readonly Message[];
    } catch (error) {
      // The reporter gives a publish the Classic fanout surface.
      this.dispatchServices.outboundDispatchErrors().reportEncodeFailure(
        error,
        message,
        packetName,
        {
          surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
          messageKind,
          channelName,
          topic,
          targetRid,
          correlationId
        },
        call
      );
      throw error;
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

function isSignalAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true;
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
