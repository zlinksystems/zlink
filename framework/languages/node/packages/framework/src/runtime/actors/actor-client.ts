import { resolveRequestCallArguments } from '../messaging/request-call-arguments';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation, OperationObserver } from '../foundation/operation-registry';
import { isUtf8 } from 'node:buffer';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels/dispatch-error-reporter';
import { channelErrorKindFromCode } from '../channels/channel-envelope';
import {
  createZLinkRequest,
  mapZLinkRequestReply,
  type ZLinkRequestResult,
  identityRequestReply
} from '../messaging/request-result';
import type { ZLinkRequest } from '../../contracts/Handlers/Attributes';
import {
  type ActorRef,
  type Type,
  type ZLinkActorClient,
  type ZLinkActorRequestCall,
  type ZLinkActorSendCall,
  type ZLinkMessageSerializer,
  ZLinkFrameworkException
} from '../../contracts';

import { ZLINK_MAX_ACTOR_ID_BYTES } from '../../contracts/Common/CoreTypes';
import type { Message } from '../../contracts/Common/Message';
import { throwIfAborted } from '../abort';
import {
  type ZLinkBackendActorRef,
  type ZLinkBackendMeshNode,
  type ZLinkMeshCompletionTable,
  closeMeshCompletion
} from '../backend';

import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import {
  isZLinkBackendResultError,
  RequestResult,
  ZLINK_BACKEND_SEND_NONE
} from '../backend/runtime-values';
import { ZLinkConfigurationException } from '../configuration';
import {
  captureZLinkSpotSerialTurn,
  currentZLinkSpotSerialSourceId,
  requireZLinkYieldTurn,
  type ZLinkSpotSerialTurn
} from '../execution';
import { holdsDeferredJoinBarrier } from './actor-join-deferred-scope';
import { remainingActorRequestTimeout, waitActorReply } from './actor-request-deadline';
import type { ZLinkInternalActorTransportDeliveryGate } from './actor-transport-delivery-gate';
import {
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkErrorKindFromWireFailureCode,
  isCanonicalWireReplyTerminal,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type {
  ZLinkActorRouteInvalidationFence,
  ZLinkResolvedActorRoute,
  ZLinkStoreLocationResolvers
} from '../locations';
import { resolveFrameworkPacketName } from '../messaging/packet-name';
import { ZLinkEncodedActorReply } from '../messaging/encoded-actor-reply';
import { decodeFrameworkPayloadMessage, encodeFrameworkPayload } from '../messaging/payload-codec';
import {
  classifySubmitResult,
  requireOneWayCompletion,
  throwAlreadySubmitted,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import {
  actorRequestDeadlineMetadata,
  decodeStreamHeader,
  encodeStreamHeader,
  streamCodecContentType,
  streamCodecForContentType,
  tryDecodeStreamFrame,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} from '../streams/protocol';
import { currentZLinkActorExecution } from './actor-execution-context';
import {
  attachActorMessageFollowContext,
  createInitialActorMessageFollowContext,
  createMessageFollowId,
  type ZLinkActorMessageFollowContext
} from './actor-message-follow-context';

export interface ZLinkActorClientOptions {
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly requests?: RequestRuntime;
  readonly nodeProvider: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly completionTableProvider: (meshName: string) => ZLinkMeshCompletionTable | undefined;
  readonly locationResolver: () => ZLinkStoreLocationResolvers | undefined;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly defaultRequestTimeoutMs: number;
  readonly staleActorRefReporter?: (meshName: string, actorId: string) => void;
  readonly staleActorRefPredicate?: (meshName: string, actor: ActorRef) => boolean;
  readonly handoffCapture?: (
    meshName: string,
    actorId: string,
    parts: readonly Message[],
    returnResponse: boolean,
    actor: ActorRef,
    deadlineUnixMs?: number,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ) => Promise<unknown> | undefined;
  readonly dispatchErrors?: () => ZLinkDispatchErrorReporter;
  readonly sendErrorReporter?: (error: unknown) => void;
  readonly transportDeliveryGate?: () => ZLinkInternalActorTransportDeliveryGate | undefined;
}

export class DefaultZLinkActorClient implements ZLinkActorClient {
  private readonly requests: RequestRuntime;
  constructor(private readonly options: ZLinkActorClientOptions) {
    this.requests = options.requests ?? new RequestRuntime();
  }

  sendToActor(actorId: string, message: unknown): ZLinkActorSendCall {
    requireActorId(actorId);
    return new DefaultZLinkActorSendCall(
      (packetName, metadata) => this.send(actorId, packetName, message, metadata),
      message
    );
  }

  requestToActor(actorId: string, request: unknown): ZLinkActorRequestCall {
    requireActorId(actorId);
    return new DefaultZLinkActorRequestCall(
      (replyType, packetName, timeoutMs, metadata, signal, onAdmitted) =>
        this.request(
          actorId,
          packetName,
          request,
          replyType,
          timeoutMs,
          metadata,
          signal,
          'async',
          onAdmitted
        ),
      (replyType, packetName, timeoutMs, metadata, signal) =>
        this.request(actorId, packetName, request, replyType, timeoutMs, metadata, signal, 'yield'),
      actorId,
      request,
      this.options.defaultRequestTimeoutMs
    );
  }

  private async send(
    actorId: string,
    explicitPacketName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string>
  ): Promise<void> {
    this.options.admission?.requireCall();
    const route = await this.resolveActorRoute(actorId);
    const { meshName, actorRef: actor } = route;
    this.throwIfKnownStale(route);
    const parts = this.createPacketParts(
      route,
      ZLinkStreamMessageKind.Send,
      undefined,
      explicitPacketName,
      message,
      metadata
    );
    let routeFence: ZLinkActorRouteInvalidationFence | undefined;
    try {
      const messageFollow = createActorMessageFollowContext(route, parts, false);
      routeFence = actorRouteInvalidationFence(route);
      const routedActor = attachActorMessageFollowContext(actor, messageFollow);
      const delivery = this.options.transportDeliveryGate?.();
      if (delivery !== undefined) await delivery.waitBeforeSubmit(actorId, 'oneWay');
      const handoff = this.options.handoffCapture?.(
        meshName,
        actor.actorId,
        parts,
        false,
        routedActor
      );
      if (handoff !== undefined) {
        await handoff;
        return;
      }
      requireOneWayCompletion(
        await this.submitActorSend(meshName, toBackendActorRef(actor), parts, route),
        'Actor send',
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound
      );
    } catch (error) {
      throw this.mapActorFailure(actorId, error, routeFence, meshName);
    } finally {
      closeMessages(parts);
    }
  }

  private request<TReply>(
    actorId: string,
    explicitPacketName: string | undefined,
    request: unknown,
    replyType: Type<TReply> | undefined,
    timeoutMs: number | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    waitPolicy: 'async' | 'yield' = 'async',
    onAdmitted?: () => void
  ): ZLinkRequestResult<TReply> {
    this.options.admission?.requireCall();
    throwIfAborted(signal);
    const sourceSpotId = currentZLinkActorExecution()?.spotId ?? currentZLinkSpotSerialSourceId();
    const effectiveTimeoutMs = timeoutMs ?? this.options.defaultRequestTimeoutMs;
    let meshName: string | undefined;
    let routeFence: ZLinkActorRouteInvalidationFence | undefined;
    return this.requests.prepare<TReply>(
      effectiveTimeoutMs,
      signal,
      (requestOperation, receiver) => {
        void (async () => {
          const deadlineMs = requestOperation.deadlineMs;
          const deadlineUnixMs = Date.now() + effectiveTimeoutMs;
          const route = await this.resolveActorRoute(actorId, signal, deadlineMs, requestOperation);
          if (!requestOperation.isPending()) return;
          if (
            waitPolicy === 'async' &&
            sourceSpotId !== undefined &&
            sameSpotRoute(sourceSpotId, route)
          ) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.InvalidOperation,
              `An Actor request cannot await Actor '${actorId}' on the current Spot while holding its execution claim.`
            );
          }
          const { actorRef: actor } = route;
          meshName = route.meshName;
          if (this.options.staleActorRefPredicate?.(meshName, actor) === true) {
            routeFence = actorRouteInvalidationFence(route);
            throw actorLocationStale(actor.actorId, undefined);
          }
          const operationId = createMessageFollowId();
          const correlationId = createMessageFollowId();
          const requestSequence = BigInt(`0x${operationId.slice(16)}`);
          const parts = this.createPacketParts(
            route,
            ZLinkStreamMessageKind.Request,
            requestSequence === 0n ? 1n : requestSequence,
            explicitPacketName,
            request,
            mergeActorRequestMetadata(metadata, deadlineUnixMs),
            correlationId
          );
          try {
            const messageFollow = createActorMessageFollowContext(
              route,
              parts,
              true,
              deadlineUnixMs,
              correlationId,
              operationId
            );
            routeFence = actorRouteInvalidationFence(route);
            const routedActor = attachActorMessageFollowContext(actor, messageFollow);
            const delivery = this.options
              .transportDeliveryGate?.()
              ?.waitBeforeSubmit(actorId, 'request', signal);
            if (delivery !== undefined) await waitActorReply(delivery, actorId, requestOperation);
            const handoff = this.options.handoffCapture?.(
              meshName,
              actor.actorId,
              parts,
              true,
              routedActor,
              deadlineUnixMs,
              onAdmitted,
              requestOperation
            );
            if (handoff !== undefined) {
              const reply = await handoff;
              receiver.operationCompleted(
                requestOperation.id,
                reply instanceof ZLinkEncodedActorReply
                  ? decodeActorReply(
                      reply,
                      this.options.messageSerializers,
                      decodeStreamHeader(parts[0].data()).name,
                      replyType
                    )
                  : reply,
                undefined
              );
              return;
            }
            this.submitActorRequest<TReply>(
              meshName,
              toBackendActorRef(actor),
              parts,
              replyType,
              remainingActorRequestTimeout(actorId, deadlineMs),
              signal,
              route,
              onAdmitted,
              requestOperation,
              receiver
            );
          } finally {
            closeMessages(parts);
          }
        })().catch((error) => receiver.operationFailed(requestOperation.id, error, undefined));
      },
      (value) => value as TReply,
      (error) => this.mapActorFailure(actorId, error, routeFence, meshName)
    );
  }

  private async resolveActorRoute(
    actorId: string,
    signal?: AbortSignal,
    deadlineMs?: number,
    requestOperation?: PendingOperation<unknown>
  ): Promise<ZLinkResolvedActorRoute> {
    const resolver = this.options.locationResolver();
    if (resolver === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidConfiguration,
        'Actor direct messaging requires a Location Store.'
      );
    }
    const resolution = await resolver.resolveDirectActorRoute(
      actorId,
      signal,
      deadlineMs,
      requestOperation
    );
    if (resolution.kind === 'missing') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor route '${actorId}' was not found.`
      );
    }
    if (resolution.kind === 'owner_unavailable') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable,
        `Actor route '${actorId}' owner lease is unavailable.`
      );
    }
    return resolution.route;
  }

  private mapActorFailure(
    actorId: string,
    error: unknown,
    routeFence: ZLinkActorRouteInvalidationFence | undefined,
    meshName: string | undefined
  ): unknown {
    if (!isStaleActorError(error)) return error;
    const resolver = this.options.locationResolver();
    if (routeFence !== undefined && resolver !== undefined)
      resolver.invalidateActorRouteIfMatches(routeFence);
    if (meshName !== undefined) this.options.staleActorRefReporter?.(meshName, actorId);
    return error;
  }

  private throwIfKnownStale(route: ZLinkResolvedActorRoute): void {
    const { meshName, actorRef: actor } = route;
    if (this.options.staleActorRefPredicate?.(meshName, actor) !== true) return;
    throw this.mapActorFailure(
      actor.actorId,
      actorLocationStale(actor.actorId, undefined),
      actorRouteInvalidationFence(route),
      meshName
    );
  }

  private createPacketParts(
    route: ZLinkResolvedActorRoute,
    kind: ZLinkStreamMessageKind.Send | ZLinkStreamMessageKind.Request,
    requestSeq: bigint | undefined,
    explicitPacketName: string | undefined,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    correlationId?: string
  ): readonly Message[] {
    const packetName = resolveFrameworkPacketName(message, explicitPacketName, 'Actor');
    const flags =
      (requestSeq === undefined
        ? ZLinkStreamHeaderFlags.None
        : ZLinkStreamHeaderFlags.HasRequestSeq) |
      (metadata.size === 0 ? ZLinkStreamHeaderFlags.None : ZLinkStreamHeaderFlags.HasMetadata) |
      (correlationId === undefined
        ? ZLinkStreamHeaderFlags.None
        : ZLinkStreamHeaderFlags.HasCorrelationId);
    let encoded: ReturnType<typeof encodeFrameworkPayload>;
    try {
      encoded = encodeFrameworkPayload(message, this.options.messageSerializers, packetName);
    } catch (error) {
      this.options.dispatchErrors?.().reportEncodeFailure(error, message, packetName, {
        surface: ZLinkDispatchErrorSurface.SpotActor,
        messageKind:
          kind === ZLinkStreamMessageKind.Request
            ? ZLinkDispatchMessageKind.ActorRequest
            : ZLinkDispatchMessageKind.ActorSend,
        actorId: route.actorRef.actorId,
        meshName: route.meshName,
        targetRid: String(route.actorRef.nodeRid),
        correlationId
      });
      throw error;
    }
    try {
      const header = encodeStreamHeader({
        kind,
        codec: streamCodecForContentType(encoded.contentType),
        flags,
        requestSeq,
        name: packetName,
        metadata,
        correlationId
      });
      return [
        //  encodeStreamHeader returns a fresh, unaliased array; wrap it
        //  without re-copying.
        RuntimeMessage.fromOwned(toOwnedBuffer(header)) as Message,
        encoded.message
      ];
    } catch (error) {
      encoded.message.close();
      throw error;
    }
  }

  private async submitActorSend(
    meshName: string,
    actor: ZLinkBackendActorRef,
    parts: readonly Message[],
    route: ZLinkResolvedActorRoute
  ): Promise<ZLinkSubmitResult> {
    const node = this.requireNode(meshName);
    try {
      return classifySubmitResult(
        await node.sendToActor(actor, toMessageLikeParts(parts), {
          flags: ZLINK_BACKEND_SEND_NONE,
          routeFence: nativeActorRouteFence(route, actor)
        }),
        'Actor send'
      );
    } catch (error) {
      if (isZLinkBackendResultError(error)) {
        return classifySubmitResult(error.result, 'Actor send', error.phase);
      }
      throw mapSubmitError(error, 'Actor send');
    }
  }

  private submitActorRequest<TReply>(
    meshName: string,
    actor: ZLinkBackendActorRef,
    parts: readonly Message[],
    replyType: Type<TReply> | undefined,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    route: ZLinkResolvedActorRoute,
    onAdmitted: (() => void) | undefined,
    requestOperation: PendingOperation<unknown>,
    destination: OperationObserver<unknown, unknown>
  ): void {
    const node = this.requireNode(meshName);
    const completions = this.options.completionTableProvider(meshName);
    if (completions === undefined) {
      throw routeNotConnected('Actor request requires a running MeshNode completion table.');
    }
    const packetName = decodeStreamHeader(parts[0].data()).name;
    this.requests.run(
      requestOperation,
      (receiver) =>
        completions.submit(
          (completion) =>
            node.requestToActor(
              actor,
              toMessageLikeParts(parts),
              {
                flags: ZLINK_BACKEND_SEND_NONE,
                routeFence: nativeActorRouteFence(route, actor),
                timeoutMs,
                onAdmitted,
                requestOperation
              },
              completion
            ),
          signal,
          requestOperation,
          receiver
        ),
      (raw) =>
        decodeActorCompletion<TReply>(
          raw as import('../backend').ZLinkMeshCompletion,
          this.options.messageSerializers,
          packetName,
          replyType
        ),
      identityRequestReply,
      destination
    );
  }

  private requireNode(meshName: string): ZLinkBackendMeshNode {
    const node = this.options.nodeProvider(meshName);
    if (node === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor client requires a running MeshNode for RouteMesh '${meshName}'.`,
        true
      );
    }
    return node;
  }
}

function nativeActorRouteFence(route: ZLinkResolvedActorRoute, actor: ZLinkBackendActorRef) {
  return {
    actor,
    targetNodeGeneration: route.ownerNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  };
}

function actorRouteInvalidationFence(
  route: ZLinkResolvedActorRoute
): ZLinkActorRouteInvalidationFence {
  return {
    actorId: route.actorRef.actorId,
    objectGeneration: route.actorRef.objectGeneration,
    targetNodeRid: route.actorRef.nodeRid,
    targetNodeGeneration: route.ownerNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  };
}

function createActorMessageFollowContext(
  route: ZLinkResolvedActorRoute,
  parts: readonly Message[],
  request: boolean,
  deadlineUnixMs?: number,
  correlationId?: string,
  operationId?: string
): ZLinkActorMessageFollowContext {
  if (
    typeof route.ownerId !== 'string' ||
    route.ownerId.length === 0 ||
    typeof route.ownerLeaseGeneration !== 'bigint' ||
    route.ownerLeaseGeneration <= 0n ||
    typeof route.ownerNodeGeneration !== 'bigint' ||
    route.ownerNodeGeneration <= 0n ||
    typeof route.authorityOwnerGeneration !== 'bigint' ||
    route.authorityOwnerGeneration <= 0n ||
    typeof route.actorRef.objectGeneration !== 'bigint' ||
    route.actorRef.objectGeneration <= 0n
  ) {
    throw actorLocationStale(
      route.actorRef.actorId,
      new Error('Resolved Actor route does not contain an exact authority owner fence.')
    );
  }
  return createInitialActorMessageFollowContext(
    route,
    parts,
    request,
    deadlineUnixMs,
    correlationId,
    operationId
  );
}

function requireActorId(actorId: string): void {
  const byteLength = Buffer.byteLength(actorId, 'utf8');
  if (byteLength < 1 || byteLength > ZLINK_MAX_ACTOR_ID_BYTES) {
    throw new ZLinkConfigurationException(
      `Actor ID must contain 1..${ZLINK_MAX_ACTOR_ID_BYTES} UTF-8 bytes.`
    );
  }
}

function toBackendActorRef(actor: ActorRef): ZLinkBackendActorRef {
  return {
    nodeRid: actor.nodeRid,
    actorId: actor.actorId,
    generation: actor.objectGeneration
  };
}

function toMessageLikeParts(parts: readonly Message[]): readonly Buffer[] {
  //  The caller keeps every part open until the awaited backend submit
  //  completes and the backend consumes the parts synchronously during
  //  multipart encoding, so borrowing the buffers avoids a payload copy.
  return parts.map((part) => part.data());
}

/** Zero-copy Buffer view over a freshly allocated, unaliased byte array. */
function toOwnedBuffer(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function mergeActorRequestMetadata(
  metadata: ReadonlyMap<string, string>,
  deadlineUnixMs: number | undefined
): ReadonlyMap<string, string> {
  if (deadlineUnixMs === undefined) return metadata;
  const merged = new Map(metadata);
  for (const [key, value] of actorRequestDeadlineMetadata(deadlineUnixMs)) {
    merged.set(key, value);
  }
  return merged;
}

class DefaultZLinkActorSendCall implements ZLinkActorSendCall {
  private packet?: string;
  private readonly selectedMetadata = new Map<string, string>();
  private executed = false;

  constructor(
    private readonly submitter: (
      packetName: string | undefined,
      metadata: ReadonlyMap<string, string>
    ) => Promise<void>,
    private readonly message: unknown
  ) {}

  packetName(packetName: string): this {
    this.packet = packetName;
    return this;
  }

  metadata(key: string, value: string): this {
    this.selectedMetadata.set(key, value);
    return this;
  }

  async submit(): Promise<void> {
    ensureSingleSubmit(this.executed);
    this.executed = true;
    await this.submitter(
      this.packet ?? resolveFrameworkPacketName(this.message, undefined, 'Actor'),
      this.selectedMetadata
    );
  }
}

class DefaultZLinkActorRequestCall implements ZLinkActorRequestCall {
  private packet?: string;
  private timeoutMs?: number;
  private executed = false;
  private readonly selectedMetadata = new Map<string, string>();
  private readonly turn: ZLinkSpotSerialTurn | undefined = captureZLinkSpotSerialTurn();

  constructor(
    private readonly asyncSubmitter: <TReply>(
      replyType: Type<TReply> | undefined,
      packetName: string | undefined,
      timeoutMs: number | undefined,
      metadata: ReadonlyMap<string, string>,
      signal?: AbortSignal,
      onAdmitted?: () => void
    ) => ZLinkRequestResult<TReply>,
    private readonly yieldSubmitter: <TReply>(
      replyType: Type<TReply> | undefined,
      packetName: string | undefined,
      timeoutMs: number | undefined,
      metadata: ReadonlyMap<string, string>,
      signal?: AbortSignal
    ) => ZLinkRequestResult<TReply>,
    private readonly targetActorId: string,
    private readonly request: unknown,
    private readonly defaultRequestTimeoutMs: number
  ) {}

  packetName(packetName: string): this {
    this.packet = packetName;
    return this;
  }

  metadata(key: string, value: string): this {
    this.selectedMetadata.set(key, value);
    return this;
  }

  timeout(timeoutMs: number): this {
    this.timeoutMs = timeoutMs;
    return this;
  }

  submit<TReply>(signal?: AbortSignal): ZLinkRequest<TReply>;
  submit<TReply>(replyType: Type<TReply>, signal?: AbortSignal): ZLinkRequest<TReply>;
  submit<TReply>(
    replyTypeOrSignal?: Type<TReply> | AbortSignal,
    abortSignal?: AbortSignal
  ): ZLinkRequest<TReply> {
    const { replyType, signal } = resolveRequestCallArguments(replyTypeOrSignal, abortSignal);
    this.rejectSelfActorRequest();
    return createZLinkRequest((onAdmitted) => this.execute('async', replyType, signal, onAdmitted));
  }

  yield<TReply>(signal?: AbortSignal): Promise<TReply>;
  yield<TReply>(replyType: Type<TReply>, signal?: AbortSignal): Promise<TReply>;
  yield<TReply>(
    replyTypeOrSignal?: Type<TReply> | AbortSignal,
    abortSignal?: AbortSignal
  ): Promise<TReply> {
    const { replyType, signal } = resolveRequestCallArguments(replyTypeOrSignal, abortSignal);
    this.rejectSelfActorRequest();
    const turn = requireZLinkYieldTurn(this.turn);
    const pending = mapZLinkRequestReply(this.execute('yield', replyType, signal));
    return turn.yieldFrameworkPromise(pending);
  }

  private execute<TReply>(
    waitPolicy: 'async' | 'yield',
    replyType: Type<TReply> | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void
  ): ZLinkRequestResult<TReply> {
    ensureSingleSubmit(this.executed);
    this.executed = true;
    throwIfAborted(signal);
    const submitter = waitPolicy === 'async' ? this.asyncSubmitter : this.yieldSubmitter;
    return submitter<TReply>(
      replyType,
      this.packet ?? resolveFrameworkPacketName(this.request, undefined, 'Actor'),
      this.timeoutMs ?? this.defaultRequestTimeoutMs,
      this.selectedMetadata,
      signal,
      onAdmitted
    );
  }

  private rejectSelfActorRequest(): void {
    const current = currentZLinkActorExecution();
    if (current?.actorId !== this.targetActorId && !holdsDeferredJoinBarrier(this.targetActorId)) {
      return;
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.InvalidOperation,
      `The handler holds the Actor FIFO claim or Join barrier for '${this.targetActorId}'.`
    );
  }
}

function sameSpotRoute(sourceSpotId: unknown, route: ZLinkResolvedActorRoute): boolean {
  const targetSpotId = route.spotId;
  return targetSpotId !== undefined && String(sourceSpotId) === String(targetSpotId);
}

/** Checks a remote Actor's terminal and returns its reply without decoding the payload. */
export function readActorCompletion(
  completion: import('../backend').ZLinkMeshCompletion,
  relay = false
): ZLinkEncodedActorReply {
  if (completion.terminalResult !== RequestResult.Ok) {
    closeMeshCompletion(completion);
    const { terminalResult, failureCode } = completion;
    const error = mapRequestResult(terminalResult, failureCode, 'Actor request');
    if (relay && isCanonicalWireReplyTerminal(terminalResult, failureCode)) {
      relayFailures.set(error, { terminalResult, failureCode });
    }
    throw error;
  }
  return readActorReply(completion.parts);
}

/** Returns an Actor's reply frame without decoding the payload; an Error frame is thrown. */
export function readActorReply(parts: readonly Message[]): ZLinkEncodedActorReply {
  try {
    const frame = parts.length === 1 ? tryDecodeStreamFrame(parts[0].data()) : undefined;
    if (frame === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestProtocolError,
        'Actor request reply must contain one valid STREAM frame.'
      );
    }
    const { kind, codec } = decodeStreamHeader(frame.header);
    if (kind === ZLinkStreamMessageKind.Error) throw actorErrorReply(codec, frame.payload);
    return new ZLinkEncodedActorReply(codec, frame.payload);
  } finally {
    closeMessages(parts);
  }
}

export function decodeActorCompletion<TReply>(
  completion: import('../backend').ZLinkMeshCompletion,
  serializers?: ReadonlyMap<string, ZLinkMessageSerializer>,
  packetName?: string,
  replyType?: Type<TReply>
): TReply {
  return decodeActorReply(readActorCompletion(completion), serializers, packetName, replyType);
}

function decodeActorReply<TReply>(
  { codec, payload }: ZLinkEncodedActorReply,
  serializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  packetName: string | undefined,
  replyType: Type<TReply> | undefined
): TReply {
  return decodeFrameworkPayloadMessage(
    Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength),
    serializers,
    replyType,
    streamCodecContentType(codec),
    packetName,
    'reply',
    'actor'
  );
}

function closeMessages(parts: readonly Message[]): void {
  for (const part of parts) part.close();
}

function actorErrorReply(codec: ZLinkStreamCodec, payload: Uint8Array): Error {
  if (codec !== ZLinkStreamCodec.Json || !isUtf8(payload)) {
    return createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestProtocolError,
      'Actor Error reply requires UTF-8 JSON.'
    );
  }
  const error = decodeFrameworkPayloadMessage<unknown>(
    Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength)
  );
  if (
    typeof error !== 'object' ||
    error === null ||
    typeof (error as { code?: unknown }).code !== 'string' ||
    typeof (error as { message?: unknown }).message !== 'string'
  ) {
    return createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestProtocolError,
      'Actor Error reply requires code and message strings.'
    );
  }
  const wire = error as { code: string; message: string };
  const kind = channelErrorKindFromCode(wire.code);
  if (kind === undefined) {
    return createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestProtocolError,
      `Actor Error reply uses an unknown error code '${wire.code}'.`
    );
  }
  return new ZLinkFrameworkException(kind, wire.message);
}

function mapSubmitError(error: unknown, operationName: string): Error {
  if (error instanceof ZLinkFrameworkException) {
    return error;
  }
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    `${operationName} failed before a reply was received.`,
    true,
    error
  );
}

function actorTerminalKind(result: number): ZLinkFrameworkInternalErrorKind {
  switch (result) {
    case RequestResult.TimedOut:
      return ZLinkFrameworkInternalErrorKind.DeadlineExceeded;
    case RequestResult.NotFound:
      return ZLinkFrameworkInternalErrorKind.ActorRouteNotFound;
    case RequestResult.Terminated:
      return ZLinkFrameworkInternalErrorKind.RuntimeShutdown;
    case RequestResult.ProtocolError:
      return ZLinkFrameworkInternalErrorKind.RequestProtocolError;
    case RequestResult.Rejected:
      return ZLinkFrameworkInternalErrorKind.RequestRejected;
    case RequestResult.InvalidState:
      return ZLinkFrameworkInternalErrorKind.InvalidOperation;
    case RequestResult.NotConnected:
      return ZLinkFrameworkInternalErrorKind.RouteNotConnected;
    //  A terminal-only conflict/busy on a remote actor reply is the target's
    //  stale/owner state: ActorLocationStale (Unavailable).
    case RequestResult.Conflict:
    case RequestResult.Busy:
      return ZLinkFrameworkInternalErrorKind.ActorLocationStale;
    default:
      return ZLinkFrameworkInternalErrorKind.RequestFailed;
  }
}

// Several wire terminals share one public kind. A relay must keep the target's pair.
type ActorRelayFailure = { readonly terminalResult: number; readonly failureCode: number };
const relayFailures = new WeakMap<Error, ActorRelayFailure>();

export function actorRelayFailure(error: unknown): ActorRelayFailure | undefined {
  return error instanceof Error ? relayFailures.get(error) : undefined;
}

// The shared table preserves Actor fine kinds; without a recognized fine code,
// the remote owner/queue terminal supplies the classification.
function mapRequestResult(result: number, failureCode: number, operationName: string): Error {
  const kind =
    internalFrameworkErrorKindFromWireFailureCode(failureCode) ?? actorTerminalKind(result);
  return createInternalFrameworkException(
    kind,
    `${operationName} failed with request result ${result}` +
      (failureCode !== 0 ? ` (failure code ${failureCode}).` : '.')
  );
}

function routeNotConnected(message: string, cause?: unknown): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    message,
    true,
    cause
  );
}

function isStaleActorError(error: unknown): boolean {
  if (!(error instanceof ZLinkFrameworkException)) return false;
  const kind = internalFrameworkErrorKind(error);
  return (
    kind === ZLinkFrameworkInternalErrorKind.ActorLocationStale ||
    kind === ZLinkFrameworkInternalErrorKind.ActorRouteNotFound ||
    kind === ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
  );
}

function actorLocationStale(actorId: string, cause: unknown): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorLocationStale,
    `Actor route '${actorId}' is stale after re-resolve.`,
    true,
    cause
  );
}

function ensureSingleSubmit(executed: boolean): void {
  if (executed) {
    throwAlreadySubmitted('Actor client call');
  }
}
