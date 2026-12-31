import {
  encodeStreamWireFrame,
  encodeStreamWireHeader,
  ZLINK_STREAM_FRAME_PREFIX_BYTES
} from '@zlink-systems/stream-wire';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { isRelocationDebugEnabled, relocationDebug, relocationDebugTerminal } from '../diagnostics';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  wireReplyFailureException
} from '../framework-errors-internal';
import type {
  ActorRef,
  RoutingId,
  ZLinkMessage,
  ZLinkMessageSerializer,
  ZLinkStream
} from '../../contracts';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  submittedResult,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBoundSessionSubmissionTurn } from './bound-session-response-target';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { awaitAcceptedOrReply, throwIfAborted } from '../abort';
import { encodeFrameworkPayloadMessage } from '../messaging/payload-codec';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import type {
  ZLinkBackendActorRef,
  ZLinkBackendSendFlags,
  ZLinkBackendStreamSocket
} from '../backend/contracts';
import {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError,
  isBackendNotConnectedError,
  isZLinkBackendResultError
} from '../backend/runtime-values';
import { ZLinkBufferMessage as NativeMessage } from '../backend/runtime-message';
import type {
  StreamSessionActorAuthorityFence,
  StreamSessionService
} from '../foundation/service-runtime-contracts';
import type { ServiceRetiredBoundSessionRouteFence } from '../foundation/service-stateful-wire-codec';
import type { ServiceActorRef } from '../foundation/service-stateful-registry';
import type { ServiceStreamSessionBinding } from '../foundation/service-runtime-contracts';
import {
  closeMeshCompletion,
  type ZLinkMeshCompletion,
  type ZLinkMeshCompletionTable
} from '../backend/mesh-completion-table';
import {
  encodeActorBoundFrame,
  encodeActorGenerationFrame,
  encodeActorUnboundFrame,
  encodeSessionClosingFrame,
  type ZLinkUnencodedStreamFrame,
  streamControlFrame,
  ZLinkStreamCloseReasonCode,
  ZLinkStreamMessageKind
} from './protocol';
import type { ZLinkActorSessionAuthorityFence } from './actor-session-binding-registry';

const ZLINK_SEND_DONT_WAIT = 1;
const NO_ACCEPTED_TERMINAL_RESULTS: ReadonlySet<number> = new Set();
const IDEMPOTENT_UNBIND_TERMINAL_RESULTS: ReadonlySet<number> = new Set([
  RequestResult.NotConnected,
  RequestResult.NotFound
]);

export class ZLinkActorGenerationCleanupError extends AggregateError {
  constructor(announcementError: unknown, cleanupError: unknown) {
    super([announcementError, cleanupError], 'STREAM Actor generation announcement failed.');
  }
}

export interface ZLinkNativeSessionRoute {
  readonly service: StreamSessionService;
  readonly completions: ZLinkMeshCompletionTable;
}

interface ZLinkManagedActorBinding {
  readonly actor: ZLinkBackendActorRef;
  /** The Session owner's registry snapshot of this binding (Session–Actor binding §5-2). */
  readonly binding?: ServiceStreamSessionBinding;
  readonly route?: ZLinkNativeSessionRoute;
}

/** How a STREAM connection carries unreliable sends (stream-connector spec §5.1). */
export enum ZLinkStreamRoute {
  /** UDP or QUIC: a `Send` header and the Core unreliable prefix. */
  Datagram = 1,
  /**
   * TCP, TLS, WS, WSS, IPC or INPROC: an `Unreliable` (kind 6) header in Core's queue.
   */
  ByteStream = 2
}

/**
 * The route of a connection from the local endpoint Core reports in ConnectionReady. Core names
 * every STREAM transport by that scheme; any other value is an error, not a default.
 */
export function streamRouteFromLocalEndpoint(localEndpoint: string | undefined): ZLinkStreamRoute {
  const separator = localEndpoint?.indexOf('://') ?? -1;
  switch (separator > 0 ? localEndpoint!.slice(0, separator) : undefined) {
    case 'udp':
    case 'quic':
      return ZLinkStreamRoute.Datagram;
    case 'tcp':
    case 'tls':
    case 'ws':
    case 'wss':
    case 'ipc':
    case 'inproc':
      return ZLinkStreamRoute.ByteStream;
    default:
      throw new Error(
        `STREAM connection local endpoint '${localEndpoint}' names no known transport.`
      );
  }
}

export interface ZLinkBoundSessionSlot {
  readonly actorSlot?: number;
  readonly context: {
    udpBindingGenerationForSlot(slot: number | undefined): number | undefined;
  };
}

export class ZLinkManagedStream implements ZLinkStream {
  shutdownSignal?: AbortSignal;
  private currentLocalAddr: string | undefined;
  private currentRemoteAddr: string | undefined;
  private transportEnd?: ZLinkSubmitStatus.Shutdown | ZLinkSubmitStatus.RouteNotConnected;
  private currentRoute: ZLinkStreamRoute | undefined;
  private readonly transportClosed = new AbortController();
  private readonly nativeActorBindings = new Map<string, ZLinkManagedActorBinding>();

  constructor(
    private readonly socket: ZLinkBackendStreamSocket,
    private readonly backendSessionRoutingId: unknown,
    private readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>,
    private readonly nativeSessionService?: StreamSessionService,
    private readonly meshCompletions?: ZLinkMeshCompletionTable,
    private readonly publicSessionId = streamSessionIdFromRoutingId(backendSessionRoutingId),
    private readonly nativeSessionRouteForMesh?: (
      meshName: string
    ) => ZLinkNativeSessionRoute | undefined,
    private readonly onTransportClosed?: () => void,
    readonly diagnosticLease?: ZLinkTelemetryLease,
    private readonly dispatchErrors?: ZLinkDispatchErrorReporter
  ) {}

  get sessionId(): string {
    return this.publicSessionId;
  }

  get routingId(): RoutingId {
    return this.publicSessionId;
  }

  get actorBindingRoutingId(): RoutingId {
    return this.backendSessionRoutingId as RoutingId;
  }

  actorBindingGeneration(actorId: string): bigint | undefined {
    return this.nativeActorBindings.get(actorId)?.binding?.bindingGeneration;
  }

  /** The Session owner's registry snapshot of the Actor's current native binding. */
  actorBinding(actorId: string): ServiceStreamSessionBinding | undefined {
    return this.nativeActorBindings.get(actorId)?.binding;
  }

  isActorBindingCurrent(actorId: string, generation: bigint | undefined): boolean {
    const current = this.nativeActorBindings.get(actorId);
    if (current === undefined) return false;
    if (current.route === undefined) return true;
    return (
      current.binding !== undefined &&
      current.binding.bindingGeneration === generation &&
      (typeof current.route.service.captureSubmission !== 'function' ||
        this.boundActorEgress(actorId) !== null)
    );
  }

  get shutdownTransportClosed(): boolean {
    return this.isTransportClosed();
  }

  isShutdownForced(): boolean {
    return this.shutdownSignal?.aborted === true;
  }

  private isTransportClosed(): boolean {
    return this.transportEnd !== undefined;
  }

  private sendTerminal():
    ZLinkSubmitStatus.Shutdown | ZLinkSubmitStatus.RouteNotConnected | undefined {
    return this.isShutdownForced() ? ZLinkSubmitStatus.Shutdown : this.transportEnd;
  }

  get localAddr(): string | undefined {
    return this.currentLocalAddr;
  }

  get remoteAddr(): string | undefined {
    return this.currentRemoteAddr;
  }

  /** The route published by Core's ConnectionReady event. */
  get route(): ZLinkStreamRoute | undefined {
    return this.currentRoute;
  }

  write(payload: ZLinkMessage, flags?: ZLinkBackendSendFlags): boolean {
    if (this.isShutdownForced()) return false;
    const message = this.encodePayload(payload);
    try {
      return this.socket.send(this.backendRoutingId(), message, flags ?? 0);
    } finally {
      message.close();
    }
  }

  private encodePayload(payload: ZLinkMessage): Message {
    try {
      return encodeFrameworkPayloadMessage(payload, this.messageSerializers);
    } catch (error) {
      this.dispatchErrors?.reportEncodeFailure(
        error,
        payload.isEncoded() ? undefined : payload.decode(),
        undefined,
        {
          surface: ZLinkDispatchErrorSurface.StreamSession,
          messageKind: ZLinkDispatchMessageKind.Send,
          streamSessionId: this.sessionId
        }
      );
      throw error;
    }
  }

  writeRaw(payload: Message, flags?: ZLinkBackendSendFlags): boolean {
    if (this.isShutdownForced()) return false;
    return this.socket.send(this.backendRoutingId(), payload, flags ?? 0);
  }

  captureBoundSessionSubmission(
    actorId: string
  ): (payload: Message, turn?: ZLinkBoundSessionSubmissionTurn) => Promise<ZLinkSubmitResult> {
    if (this.sendTerminal() !== undefined) return (payload) => this.submitRaw(payload);
    const enqueue = this.boundActorEgress(actorId);
    if (enqueue === undefined) return (payload) => this.submitRaw(payload);
    if (enqueue === null)
      return () => Promise.resolve({ status: ZLinkSubmitStatus.RouteNotConnected });
    return (payload, turn) =>
      enqueue(() => this.submitRaw(payload), turn).catch(classifyStreamSubmitError);
  }

  captureBoundActorSubmission<T>(
    actorId: string,
    submit: (payload: T) => Promise<ZLinkSubmitResult>
  ): (payload: T) => Promise<ZLinkSubmitResult> {
    if (this.sendTerminal() !== undefined) return submit;
    const enqueue = this.boundActorEgress(actorId);
    if (enqueue === undefined) return submit;
    return enqueue === null
      ? () => Promise.resolve({ status: ZLinkSubmitStatus.RouteNotConnected })
      : (payload) => enqueue(() => submit(payload)).catch(classifyStreamSubmitError);
  }

  /** Submits from the caller's Session egress turn without entering the FIFO again. */
  private submitBoundSessionInTurn(
    frame: ZLinkUnencodedStreamFrame,
    channel: number,
    slot: ZLinkBoundSessionSlot
  ): false | undefined {
    const generation = slot.context.udpBindingGenerationForSlot(slot.actorSlot);
    if (generation === undefined) return false;
    this.submitUnreliable(frame, channel, generation, slot.actorSlot);
    return undefined;
  }

  private boundActorEgress(actorId: string) {
    const native = this.nativeActorBindings.get(actorId);
    if (native?.route === undefined || native.binding === undefined) return undefined;
    return native.route.service.captureSubmission(native.binding) ?? null;
  }

  submitRaw(payload: Message): Promise<ZLinkSubmitResult> {
    const status = this.sendTerminal();
    if (status !== undefined) return Promise.resolve({ status });
    return submitStreamRaw(this.socket, this.backendSessionRoutingId, payload);
  }

  async submitUnreliableFrame(
    frame: ZLinkUnencodedStreamFrame,
    channel: number,
    slot?: ZLinkBoundSessionSlot
  ): Promise<ZLinkSubmitResult> {
    const status = this.sendTerminal();
    if (status !== undefined) return { status };
    try {
      if (slot === undefined) {
        this.submitUnreliable(frame, channel, 0, undefined);
      } else if (this.submitBoundSessionInTurn(frame, channel, slot) === false) {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      }
      return submittedResult;
    } catch (error) {
      return classifyStreamSubmitError(error);
    }
  }

  /**
   * The single place an unreliable send picks its path from the connection's route: a datagram
   * route keeps the `Send` header and the Core prefix carries channel and generation, a
   * byte-stream route sends the `Unreliable` (kind 6) form in Core's per-connection queue.
   * Core's NotSupported is a failure, not a reliable send.
   */
  private submitUnreliable(
    source: ZLinkUnencodedStreamFrame,
    channel: number,
    generation: number,
    actorSlot: number | undefined
  ): void {
    const route = this.route;
    if (route === undefined) throw new ZLinkBackendResultError('submit', SubmitResult.NotConnected);
    const byteStream = route === ZLinkStreamRoute.ByteStream;
    const { header, payload } = source;
    let encodedHeader: Uint8Array;
    try {
      if (header.kind !== ZLinkStreamMessageKind.Send || header.requestSeq !== undefined) {
        throw new Error('An unreliable STREAM packet must be a Send.');
      }
      encodedHeader = encodeStreamWireHeader({
        kind: byteStream ? ZLinkStreamMessageKind.Unreliable : ZLinkStreamMessageKind.Send,
        codec: header.codec,
        flags: header.flags,
        name: header.name,
        metadata: header.metadata,
        correlationId: header.correlationId,
        flowId: header.flowId,
        flowOrigin: header.flowOrigin,
        actorSlot,
        channel: byteStream ? channel : undefined,
        bindingGeneration: byteStream ? generation : undefined
      });
    } catch (error) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        error instanceof Error ? error.message : String(error),
        error
      );
    }
    const frame = encodeStreamWireFrame(encodedHeader, payload);
    if (
      !this.socket.sendUnreliable(
        this.backendRoutingId(),
        channel,
        generation,
        encodedHeader.length,
        frame.subarray(ZLINK_STREAM_FRAME_PREFIX_BYTES)
      )
    )
      throw new ZLinkBackendResultError('submit', SubmitResult.NotSupported);
  }

  async submitBoundActor(actorId: string, parts: readonly Message[]): Promise<ZLinkSubmitResult> {
    return (await this.sendBoundActor(actorId, parts, ZLINK_SEND_DONT_WAIT))
      ? { status: ZLinkSubmitStatus.Submitted }
      : { status: ZLinkSubmitStatus.Backpressured };
  }

  async close(signal?: AbortSignal): Promise<void> {
    throwIfAborted(signal);
    if (this.isShutdownForced()) return;
    this.markTransportClosed(ZLinkSubmitStatus.Shutdown);

    relocationDebug(
      'closeForDrain.disconnectPeer.start',
      { sessionId: this.sessionId },
      this.diagnosticLease
    );
    let failure: { error: unknown } | undefined;
    try {
      this.socket.disconnectPeer(this.backendRoutingId());
    } catch (error) {
      failure = { error };
      throw error;
    } finally {
      if (isRelocationDebugEnabled())
        relocationDebugTerminal(
          'closeForDrain.disconnectPeer.terminal',
          { sessionId: this.sessionId },
          failure,
          this.diagnosticLease
        );
    }
  }

  async closeForDrain(signal?: AbortSignal): Promise<void> {
    await this.closeForReason(ZLinkStreamCloseReasonCode.ServerDrain, 'server drain', signal);
  }

  async writeControl(name: string): Promise<void> {
    if (this.isShutdownForced()) return;
    const control = streamControlFrame(name);
    try {
      await this.socket.submit(this.backendRoutingId(), control);
    } finally {
      control.close();
    }
  }

  async closeForReason(
    reason: ZLinkStreamCloseReasonCode,
    diagnostic: string,
    signal?: AbortSignal
  ): Promise<void> {
    relocationDebug(
      'closeForDrain.enter',
      { sessionId: this.sessionId, reason, diagnostic },
      this.diagnosticLease
    );
    let failure: { error: unknown } | undefined;
    try {
      throwIfAborted(signal);
      if (this.isShutdownForced()) return;
      this.markTransportClosed(
        reason === ZLinkStreamCloseReasonCode.ServerDrain
          ? ZLinkSubmitStatus.Shutdown
          : ZLinkSubmitStatus.RouteNotConnected
      );
      const closing = NativeMessage.from(encodeSessionClosingFrame(diagnostic, reason));
      try {
        relocationDebug(
          'closeForDrain.submit.start',
          { sessionId: this.sessionId },
          this.diagnosticLease
        );
        let failure: { error: unknown } | undefined;
        try {
          await this.socket.submit(this.backendRoutingId(), closing);
        } catch (error) {
          failure = { error };
          throw error;
        } finally {
          if (isRelocationDebugEnabled())
            relocationDebugTerminal(
              'closeForDrain.submit.terminal',
              { sessionId: this.sessionId },
              failure,
              this.diagnosticLease
            );
        }
      } finally {
        closing.close();
        await this.close();
      }
    } catch (error) {
      failure = { error };
      throw error;
    } finally {
      if (isRelocationDebugEnabled())
        relocationDebugTerminal(
          'closeForDrain.exit',
          { sessionId: this.sessionId, reason, diagnostic },
          failure,
          this.diagnosticLease
        );
    }
  }

  async bindActor(
    actor: ActorRef,
    timeoutMs: number,
    signal?: AbortSignal,
    onBindingReplaced?: (
      actor: ServiceActorRef,
      retiredSession: ServiceRetiredBoundSessionRouteFence
    ) => void,
    authorityFence?: ZLinkActorSessionAuthorityFence,
    ready: Promise<boolean> = Promise.resolve(true),
    onBindingUnbound?: () => Promise<void>
  ): Promise<void> {
    const operationName = `Actor '${actor.actorId}' native session bind`;
    // A positive timeout covers the bind, including logical request admission.
    const deadlineMs = timeoutMs > 0 ? performance.now() + timeoutMs : undefined;
    const bindTimeoutMs = () => remainingRequestTimeout(operationName, deadlineMs) ?? timeoutMs;
    throwIfAborted(signal);
    if (this.shutdownTransportClosed) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Stream session '${this.sessionId}' is disconnected.`
      );
    }
    const nativeActor = toNativeActorRef(actor);
    const route = this.nativeRoute(actor.meshName);
    if (route !== undefined) {
      if (route.service.status().state === 1) {
        route.service.start();
      }
      await this.requireSuccessfulCompletion(
        route.completions.submit(
          () =>
            route.service.bindActor(
              this.backendRoutingId(),
              nativeActor,
              bindTimeoutMs(),
              onBindingReplaced === undefined
                ? undefined
                : (_actorId, retiredSession, replacedActor) => {
                    onBindingReplaced(replacedActor, retiredSession);
                  },
              toStreamSessionActorAuthorityFence(authorityFence),
              () => this.close(),
              {
                ready,
                signal: AbortSignal.any([
                  this.transportClosed.signal,
                  ...(signal === undefined ? [] : [signal]),
                  ...(this.shutdownSignal === undefined ? [] : [this.shutdownSignal])
                ]),
                ...(onBindingUnbound === undefined
                  ? {}
                  : {
                      onUnbound: async () => {
                        const current = this.nativeActorBindings.get(actor.actorId);
                        if (
                          current !== undefined &&
                          current.actor.generation === nativeActor.generation
                        ) {
                          this.nativeActorBindings.delete(actor.actorId);
                        }
                        await onBindingUnbound();
                      }
                    })
              }
            ),
          signal
        ),
        operationName
      );
      const binding = route.service
        .bindings(this.backendRoutingId())
        .find(
          (candidate) =>
            candidate.actor.actorId === nativeActor.actorId &&
            candidate.actor.generation === nativeActor.generation
        );
      if (binding === undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          `Actor '${actor.actorId}' native session bind completed without a binding snapshot.`
        );
      }
      if (this.isTransportClosed()) {
        try {
          await this.requireSuccessfulCompletion(
            route.completions.submit(
              () =>
                route.service.unbindActor(
                  this.backendRoutingId(),
                  nativeActor as never,
                  binding.bindingGeneration,
                  timeoutMs
                ),
              signal
            ),
            `Actor '${actor.actorId}' native session unbind`,
            IDEMPOTENT_UNBIND_TERMINAL_RESULTS
          );
        } catch (error) {
          if (this.hasNativeBinding(route, actor.actorId, binding.bindingGeneration)) {
            throw error;
          }
        }
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RouteNotConnected,
          `Stream session '${this.sessionId}' is disconnected.`
        );
      }
      this.nativeActorBindings.set(actor.actorId, {
        actor: nativeActor,
        binding,
        route
      });
      return;
    }
    await this.socket.bindActor(
      this.backendRoutingId(),
      toBackendActorRef(actor),
      bindTimeoutMs(),
      signal
    );
    this.nativeActorBindings.set(actor.actorId, { actor: nativeActor });
  }

  releaseDisconnectedActor(actorId: string, binding: ServiceStreamSessionBinding): void {
    const current = this.nativeActorBindings.get(actorId);
    if (current?.binding !== binding) return;
    current.route?.service.releaseSessionDelivery(binding);
    this.nativeActorBindings.delete(actorId);
  }

  async unbindActor(
    actorId: string,
    timeoutMs: number,
    signal?: AbortSignal,
    shutdownSignal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    if (this.shutdownTransportClosed) {
      // The native stream session is released by transport teardown. Do not
      // submit a second unbind for a stale binding during reconnect cleanup.
      this.nativeActorBindings.delete(actorId);
      return;
    }
    const binding = this.nativeActorBindings.get(actorId);
    if (binding?.route !== undefined) {
      const route = binding.route;
      const bindingGeneration = binding.binding!.bindingGeneration;
      if (!this.hasNativeBinding(route, actorId, bindingGeneration)) {
        this.nativeActorBindings.delete(actorId);
        return;
      }
      let onAdmitted!: () => void;
      const admitted = new Promise<void>((resolve) => {
        onAdmitted = resolve;
      });
      try {
        const verified = this.requireSuccessfulCompletion(
          route.completions.submit(
            () =>
              route.service.unbindActor(
                this.backendRoutingId(),
                binding.actor as never,
                bindingGeneration,
                timeoutMs,
                onAdmitted,
                shutdownSignal
              ),
            signal
          ),
          `Actor '${actorId}' native session unbind`,
          // Destroy can remove the actor registry entry before the old
          // session owner processes its cleanup. Both a disconnected route and
          // that stale actor route are idempotent unbind outcomes.
          IDEMPOTENT_UNBIND_TERMINAL_RESULTS
        );
        await awaitAcceptedOrReply(admitted, verified, shutdownSignal);
      } catch (error) {
        // The service removes its local delivery before sending a remote
        // tombstone. A transport teardown can therefore report an internal
        // completion after the exact binding is already gone. Treat only that
        // exact missing binding as stale cleanup; preserve other failures.
        if (this.hasNativeBinding(route, actorId, bindingGeneration)) {
          throw error;
        }
      }
      if (this.nativeActorBindings.get(actorId) === binding) {
        this.nativeActorBindings.delete(actorId);
      }
      return;
    }
    await this.socket.unbindActor(this.backendRoutingId(), actorId, timeoutMs, signal);
    if (binding !== undefined && this.nativeActorBindings.get(actorId) === binding) {
      this.nativeActorBindings.delete(actorId);
    }
  }

  async enqueueActorBound(actorSlot: number, actorId: string, generation: number): Promise<void> {
    const bound = encodeActorBoundFrame(actorSlot, actorId);
    const enqueue = this.boundActorEgress(actorId);
    if (enqueue === null) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
        'Actor session is not bound.'
      );
    }
    const generationFrame = encodeActorGenerationFrame(actorSlot, generation);
    const submit = async () => {
      const [boundResult, generationResult] = await Promise.allSettled([
        this.submitActorBindingControl(bound),
        this.submitActorBindingControl(generationFrame)
      ]);
      if (boundResult.status === 'rejected') throw boundResult.reason;
      if (generationResult.status === 'rejected') {
        try {
          await this.enqueueActorUnbound(actorSlot);
        } catch (cleanupError) {
          throw new ZLinkActorGenerationCleanupError(generationResult.reason, cleanupError);
        }
        throw generationResult.reason;
      }
    };
    // The existing delivery lane keeps slotted pushes behind both controls.
    await (enqueue === undefined ? submit() : enqueue(submit));
  }

  async enqueueActorUnbound(actorSlot: number): Promise<void> {
    if (this.shutdownTransportClosed) return;
    try {
      await this.submitActorBindingControl(encodeActorUnboundFrame(actorSlot));
    } catch (error) {
      if (!isBackendNotConnectedError(error)) throw error;
    }
  }

  private async submitActorBindingControl(frame: Uint8Array): Promise<void> {
    if (this.isShutdownForced()) return;
    const message = NativeMessage.from(frame);
    try {
      await this.socket.submit(this.backendRoutingId(), message);
    } finally {
      message.close();
    }
  }

  async sendBoundActor(
    actorId: string,
    parts: readonly Message[],
    flags?: ZLinkBackendSendFlags
  ): Promise<boolean> {
    if (this.shutdownTransportClosed) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Stream session '${this.sessionId}' is disconnected.`
      );
    }
    const binding = this.nativeActorBindings.get(actorId);
    if (binding?.route !== undefined) {
      const nativeParts = parts.map((part) => NativeMessage.from(part.data()));
      try {
        return (
          (await binding.route.service.sendToActor(
            this.backendRoutingId(),
            binding.actor as never,
            nativeParts,
            { flags: flags ?? 0 }
          )) === 0
        );
      } finally {
        for (const part of nativeParts) {
          part.close();
        }
      }
    }
    return this.socket.sendBoundActor(this.backendRoutingId(), actorId, parts, flags ?? 0);
  }

  /**
   * Records the addresses Core reports when the connection is ready and sets `route` from the
   * local endpoint's transport, once. An endpoint without a known transport, or a later report
   * with another transport, throws here.
   */
  updateAddresses(localAddr: string | undefined, remoteAddr: string | undefined): void {
    const route = streamRouteFromLocalEndpoint(localAddr);
    if (this.currentRoute !== undefined && this.currentRoute !== route) {
      throw new Error(
        `STREAM connection ${this.sessionId} reported a different transport in '${localAddr}'.`
      );
    }
    this.currentLocalAddr = localAddr;
    this.currentRemoteAddr = remoteAddr;
    this.currentRoute = route;
  }

  /** @internal Marks transport teardown before asynchronous lifecycle cleanup begins. */
  markTransportClosed(
    status:
      | ZLinkSubmitStatus.Shutdown
      | ZLinkSubmitStatus.RouteNotConnected = ZLinkSubmitStatus.RouteNotConnected
  ): void {
    if (this.shutdownTransportClosed) return;
    this.transportEnd = status;
    this.transportClosed.abort();
    this.onTransportClosed?.();
  }

  private hasNativeBinding(
    route: ZLinkNativeSessionRoute,
    actorId: string,
    bindingGeneration: bigint
  ): boolean {
    try {
      return route.service
        .bindings(this.backendRoutingId())
        .some(
          (candidate) =>
            candidate.actor.actorId === actorId && candidate.bindingGeneration === bindingGeneration
        );
    } catch {
      // A closed native service owns the teardown state. Keep the original
      // error when its binding snapshot is unavailable.
      return true;
    }
  }

  private backendRoutingId(): never {
    return this.backendSessionRoutingId as never;
  }

  private async requireSuccessfulCompletion(
    completionPromise: Promise<ZLinkMeshCompletion>,
    operationName: string,
    acceptedTerminalResults: ReadonlySet<number> = NO_ACCEPTED_TERMINAL_RESULTS
  ): Promise<void> {
    const completion = await completionPromise;
    try {
      if (
        completion.terminalResult !== 0 &&
        !acceptedTerminalResults.has(completion.terminalResult)
      ) {
        throw wireReplyFailureException(
          completion.terminalResult,
          completion.failureCode,
          completion.failureMessage ??
            `${operationName} failed with result ${completion.terminalResult} (failure code ${completion.failureCode}).`
        );
      }
    } finally {
      closeMeshCompletion(completion);
    }
  }

  private nativeRoute(meshName: string): ZLinkNativeSessionRoute | undefined {
    return (
      this.nativeSessionRouteForMesh?.(meshName) ??
      (this.nativeSessionService !== undefined && this.meshCompletions !== undefined
        ? {
            service: this.nativeSessionService,
            completions: this.meshCompletions
          }
        : undefined)
    );
  }
}

export async function submitStreamRaw(
  socket: ZLinkBackendStreamSocket,
  routingId: unknown,
  payload: Message
): Promise<ZLinkSubmitResult> {
  try {
    await socket.submit(routingId as never, payload);
    return { status: ZLinkSubmitStatus.Submitted };
  } catch (error) {
    return classifyStreamSubmitError(error);
  }
}

function classifyStreamSubmitError(error: unknown): ZLinkSubmitResult {
  if (isZLinkBackendResultError(error) && error.operation === 'submit') {
    return classifySubmitResult(error.result, 'STREAM submit', error.phase, error);
  }
  throw error;
}

export function streamSessionIdFromRoutingId(routingId: unknown): string {
  if (typeof routingId === 'string') {
    return routingId;
  }
  if (
    typeof routingId === 'object' &&
    routingId !== null &&
    'toHex' in routingId &&
    typeof (routingId as { toHex?: unknown }).toHex === 'function'
  ) {
    return (routingId as { toHex(): string }).toHex();
  }
  if (
    typeof routingId === 'object' &&
    routingId !== null &&
    'toString' in routingId &&
    typeof (routingId as { toString?: unknown }).toString === 'function'
  ) {
    return (routingId as { toString(): string }).toString();
  }
  throw createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    'Stream session routing id is invalid.'
  );
}

function toBackendActorRef(actor: ActorRef): ZLinkBackendActorRef {
  return {
    nodeRid: actor.nodeRid,
    actorId: actor.actorId,
    generation: actor.objectGeneration
  };
}

function toNativeActorRef(actor: ActorRef): ZLinkBackendActorRef {
  return {
    nodeRid: actor.nodeRid,
    actorId: actor.actorId,
    generation: actor.objectGeneration
  };
}

function toStreamSessionActorAuthorityFence(
  fence: ZLinkActorSessionAuthorityFence | undefined
): StreamSessionActorAuthorityFence | undefined {
  if (fence?.ownerNodeGeneration === undefined) return undefined;
  return {
    targetNodeGeneration: fence.ownerNodeGeneration,
    authorityOwnerGeneration: fence.authorityOwnerGeneration,
    ownerLeaseGeneration: fence.ownerLeaseGeneration
  };
}
