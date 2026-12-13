import type { ServiceSessionPushSource } from '../foundation/service-session-binding-ingress-port';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { ZLinkBufferMessage as ZLinkBindingMessage } from '../backend/runtime-message';
import type { ActorRef } from '../../contracts';
import type { ZLinkBoundSessionActorOwner } from '../actors/actor-runtime-contracts';
import type { ZLinkActorRuntimeState } from '../actors/actor-runtime-state';
import { ZLinkSubmitStatus, type ZLinkSubmitResult } from '../messaging/submission-result';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { flowIfEnabled } from '../diagnostics';
import { throwIfAborted } from '../abort';
import type { ZLinkBackendActorRef, ZLinkBackendActorSessionNode } from '../backend/contracts';
import {
  encodeStreamHeader,
  decodeStreamFrame,
  decodeStreamHeader,
  resolvePacketName,
  streamFrameWithActorSlot,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind,
  type ZLinkStreamFrameHeader
} from './protocol';
import {
  ZLinkActorSessionBindingRegistry,
  type ZLinkActorSessionRoute
} from './actor-session-binding-registry';
import type { DefaultZLinkSessionActor, DefaultZLinkSessionContext } from './session-context';
import {
  boundSessionErrorPayload,
  captureBoundSessionSubmission
} from './bound-session-response-target';
import { ZLinkStreamFrameMessageFactory } from './stream-frame-factory';
import { ZLinkManagedStream } from './managed-stream';
import type { ZLinkSessionBindingIdentity } from './stream-binding-runtime-ports';
import { REMOTE_BOUND_SESSION_BIND_PACKET } from '../spots/spot-remote-codec';

const ZLINK_SEND_DONT_WAIT = 1;

type ZLinkStreamActorSessionRoute = ZLinkActorSessionRoute<
  DefaultZLinkSessionContext,
  DefaultZLinkSessionActor
>;

export interface ZLinkBoundSessionTransport {
  send(
    actorId: string,
    message: unknown,
    options: ZLinkBoundSessionSendOptions
  ): Promise<ZLinkSubmitResult>;
  disconnect(actorId: string, options: ZLinkBoundSessionDisconnectOptions): Promise<void>;
}

export interface ZLinkBoundSessionSendOptions {
  readonly bindingToken: string;
  readonly packetName?: string;
  readonly metadata: ReadonlyMap<string, string>;
  readonly signal?: AbortSignal;
}

export interface ZLinkBoundSessionDisconnectOptions {
  readonly bindingToken: string;
  readonly signal?: AbortSignal;
}

export interface ZLinkBoundSessionServiceOptions {
  readonly transport?: ZLinkBoundSessionTransport;
  readonly actorBindTimeoutMs?: number;
  readonly nativeActorMeshNameProvider?: () => string | undefined;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
}

/**
 * A bound push must name the Actor owner that acquired it. Relocation
 * detaches that owner from the live Actor registry while Message Follow
 * retains the inbound relay. The retained relay cannot admit outbound push.
 */
export function requireBoundSessionPushOwner(
  actorId: string,
  current: ZLinkActorRuntimeState | undefined,
  expected: ZLinkBoundSessionActorOwner | undefined,
  rememberedDestroy: boolean
): void {
  const reason = expected?.state.cleanupReason;
  if (reason === 'unpublished' || reason === 'destroyed' || rememberedDestroy) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
      `Actor '${actorId}' has no authority.`
    );
  }
  if (
    reason === 'ownership-lost' ||
    (expected !== undefined &&
      (current !== expected.state || !current.ownsContext(expected.context)))
  ) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorLocationStale,
      `Actor '${actorId}' no longer owns this bound Session push.`,
      true
    );
  }
}

export class ZLinkBoundSessionService {
  constructor(
    private readonly routes: ZLinkActorSessionBindingRegistry<
      DefaultZLinkSessionContext,
      DefaultZLinkSessionActor
    >,
    private readonly frameMessages: ZLinkStreamFrameMessageFactory,
    private readonly options: ZLinkBoundSessionServiceOptions
  ) {}

  async sendBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    if (unreliableChannel !== undefined) {
      const result = await this.submitLocalBoundSession(
        actorId,
        message,
        packetName,
        metadata,
        signal,
        unreliableChannel
      );
      if (result.status !== ZLinkSubmitStatus.TargetNotFound) return result;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        `Unreliable bound session send for actor '${actorId}' has no local session route.`,
        true
      );
    }
    const route = await this.routes.requireRoute(actorId);
    const frame = this.frameMessages.createJsonFrameMessage(
      ZLinkStreamMessageKind.Send,
      resolvePacketName(message, packetName),
      metadata,
      false,
      undefined,
      message,
      undefined,
      this.actorSlot(route)
    );
    try {
      const result = await this.routes.submitCurrent(actorId, route.bindingToken, (current) =>
        this.requireTransport().send(actorId, frame, {
          bindingToken: current.bindingToken,
          packetName,
          metadata,
          signal
        })
      );
      return result ?? { status: ZLinkSubmitStatus.RouteNotConnected };
    } finally {
      frame.close();
    }
  }

  async submitLocalBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
      return { status: ZLinkSubmitStatus.TargetNotFound };
    }
    if (unreliableChannel !== undefined) {
      const frame = this.frameMessages.createJsonSendFrame(
        resolvePacketName(message, packetName),
        metadata,
        message
      );
      const result = await this.routes.submitCurrent(actorId, route.bindingToken, (current) => {
        throwIfAborted(signal);
        const { stream } = current.context;
        const submit = (payload: typeof frame) =>
          stream.submitUnreliableFrame(payload, unreliableChannel, current);
        return (stream.captureBoundActorSubmission?.(actorId, submit) ?? submit)(frame);
      });
      return result ?? { status: ZLinkSubmitStatus.RouteNotConnected };
    }
    const frame = this.frameMessages.createJsonFrameMessage(
      ZLinkStreamMessageKind.Send,
      resolvePacketName(message, packetName),
      metadata,
      false,
      undefined,
      message,
      undefined,
      this.actorSlot(route)
    );
    try {
      return (
        (await this.routes.submitCurrent(actorId, route.bindingToken, (current) => {
          throwIfAborted(signal);
          return captureBoundSessionSubmission(current.context, actorId)(frame);
        })) ?? { status: ZLinkSubmitStatus.RouteNotConnected }
      );
    } finally {
      frame.close();
    }
  }

  async sendLocalBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>
  ): Promise<boolean> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
      return false;
    }
    return await this.writeLocalBoundSessionFrame(
      actorId,
      route,
      ZLinkStreamMessageKind.Send,
      resolvePacketName(message, packetName),
      metadata,
      false,
      undefined,
      message,
      'send'
    );
  }

  async sendLocalBoundSessionResponse(
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean
  ): Promise<boolean> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
      return false;
    }
    return await this.writeLocalBoundSessionFrame(
      actorId,
      route,
      ZLinkStreamMessageKind.Response,
      packetName,
      metadata,
      compressPayload,
      requestSeq,
      message,
      'response'
    );
  }

  async sendLocalBoundSessionFrame(
    actorId: string,
    bytes: Buffer,
    source?: ServiceSessionPushSource
  ): Promise<boolean> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
      this.traceUnboundFrameDrop(decodeStreamHeader(decodeStreamFrame(bytes).header));
      return false;
    }
    const frame = ZLinkBindingMessage.fromOwned(
      route.actorSlot === undefined ? bytes : streamFrameWithActorSlot(bytes, route.actorSlot)
    );
    return await this.submitLocalBoundSessionFrame(actorId, route, frame, 'relay frame', source);
  }

  async sendLocalBoundSessionError(
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>
  ): Promise<boolean> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
      this.traceUnboundFrameDrop({ name: packetName });
      return false;
    }
    return await this.writeLocalBoundSessionFrame(
      actorId,
      route,
      ZLinkStreamMessageKind.Error,
      packetName,
      metadata,
      false,
      requestSeq,
      boundSessionErrorPayload(error),
      'error response'
    );
  }

  private traceUnboundFrameDrop(
    header: Pick<ZLinkStreamFrameHeader, 'name' | 'flowId' | 'flowOrigin' | 'correlationId'>
  ): void {
    flowIfEnabled(
      this.options.dispatchErrors?.flow,
      ZLinkRuntimeMessageFlowOutcome.Dropped,
      undefined,
      header.flowId
    )?.trace({
      outcome: ZLinkRuntimeMessageFlowOutcome.Dropped,
      surface: ZLinkDispatchErrorSurface.StreamSession,
      messageKind: ZLinkDispatchMessageKind.Send,
      packetName: header.name,
      flowId: header.flowId,
      flowOrigin: header.flowOrigin,
      correlationId: header.correlationId,
      errorReason: 'stale_target'
    });
  }

  async sendNativeBoundSession(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    return await this.submitNativeBoundSessionPayload(
      node,
      actorRef,
      ZLinkStreamMessageKind.Send,
      resolvePacketName(message, packetName),
      metadata,
      false,
      undefined,
      message,
      signal
    );
  }

  async sendNativeBoundSessionResponse(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    packetName: string,
    requestSeq: bigint,
    message: unknown,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    signal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    await this.sendNativeBoundSessionPayload(
      node,
      actorRef,
      ZLinkStreamMessageKind.Response,
      packetName,
      metadata,
      compressPayload,
      requestSeq,
      message,
      signal
    );
  }

  async sendNativeBoundSessionError(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    await this.sendNativeBoundSessionPayload(
      node,
      actorRef,
      ZLinkStreamMessageKind.Error,
      packetName,
      metadata,
      false,
      requestSeq,
      boundSessionErrorPayload(error),
      signal
    );
  }

  async disconnectNativeBoundSession(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    await node.closeActorBoundSession(
      toBoundSessionSendActorRef(actorRef),
      requireBoundSessionGeneration(actorRef),
      timeoutMs,
      signal
    );
  }

  async disconnectBoundSession(actorId: string, signal?: AbortSignal): Promise<void> {
    throwIfAborted(signal);
    const route = await this.routes.requireRoute(actorId);
    await this.requireTransport().disconnect(actorId, {
      bindingToken: route.bindingToken,
      signal
    });
  }

  /**
   * Closes the physical Session of one exact binding after its relocation
   * failed (Session–Actor binding §8.1). A newer binding of the same Actor is
   * not selected.
   */
  async closeSessionBinding(
    actorId: string,
    expected: ZLinkSessionBindingIdentity,
    signal?: AbortSignal
  ): Promise<void> {
    const route = await this.routes.routeForSessionBinding(
      actorId,
      expected.sessionRid,
      expected.bindingGeneration
    );
    await route?.context.close(signal);
  }

  async relayRemoteBoundSessionBind(stream: ZLinkManagedStream, actorRef: ActorRef): Promise<void> {
    const encodedBindHeader = encodeStreamHeader({
      kind: ZLinkStreamMessageKind.Send,
      codec: ZLinkStreamCodec.Raw,
      flags: ZLinkStreamHeaderFlags.None,
      name: REMOTE_BOUND_SESSION_BIND_PACKET,
      metadata: new Map()
    });
    //  encodeStreamHeader returns a fresh, unaliased array; view it without re-copying.
    const header = ZLinkBindingMessage.fromOwned(
      Buffer.from(
        encodedBindHeader.buffer,
        encodedBindHeader.byteOffset,
        encodedBindHeader.byteLength
      )
    );
    const body = ZLinkBindingMessage.fromOwned(Buffer.alloc(0));
    try {
      if (!(await stream.sendBoundActor(actorRef.actorId, [header, body], 0))) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
          `Actor '${actorRef.actorId}' remote bound session bind relay failed.`
        );
      }
    } finally {
      header.close();
      body.close();
    }
  }

  private async writeLocalBoundSessionFrame(
    actorId: string,
    route: ZLinkStreamActorSessionRoute,
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    operationName: string
  ): Promise<boolean> {
    const frame = this.frameMessages.createJsonFrameMessage(
      kind,
      packetName,
      metadata,
      compressPayload,
      requestSeq,
      payload,
      undefined,
      this.actorSlot(route)
    );
    return await this.submitLocalBoundSessionFrame(actorId, route, frame, operationName);
  }

  private async submitLocalBoundSessionFrame(
    actorId: string,
    route: ZLinkStreamActorSessionRoute,
    frame: Message,
    operationName: string,
    source?: ServiceSessionPushSource
  ): Promise<boolean> {
    try {
      const result = await this.routes.submitCurrent(
        actorId,
        route.bindingToken,
        (current) => captureBoundSessionSubmission(current.context, actorId)(frame),
        source
      );
      if (result === undefined) {
        return false;
      }
      if (result.status !== ZLinkSubmitStatus.Submitted) {
        throw new Error(`Actor '${actorId}' local bound session ${operationName} failed.`);
      }
      return true;
    } finally {
      frame.close();
    }
  }

  private async sendNativeBoundSessionPayload(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    signal?: AbortSignal
  ): Promise<void> {
    const result = await this.submitNativeBoundSessionPayload(
      node,
      actorRef,
      kind,
      packetName,
      metadata,
      compressPayload,
      requestSeq,
      payload,
      signal
    );
    if (result.status !== ZLinkSubmitStatus.Submitted) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor '${actorRef.actorId}' bound session route rejected '${result.status}'.`,
        result.status === ZLinkSubmitStatus.RouteNotConnected
      );
    }
  }

  private async submitNativeBoundSessionPayload(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> {
    const frame = this.frameMessages.createJsonFrameMessage(
      kind,
      packetName,
      metadata,
      compressPayload,
      requestSeq,
      payload
    );
    try {
      return await this.submitNativeBoundSessionFrame(node, actorRef, frame, signal);
    } finally {
      frame.close();
    }
  }

  private async submitNativeBoundSessionFrame(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    frame: Message,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> {
    const backendActorRef = toBoundSessionSendActorRef(actorRef);
    throwIfAborted(signal);
    return await node.sendActorBoundSession(
      backendActorRef,
      requireBoundSessionGeneration(actorRef),
      [frame],
      ZLINK_SEND_DONT_WAIT
    );
  }

  private requireTransport(): ZLinkBoundSessionTransport {
    if (this.options.transport === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
        'Bound session transport is not started.',
        true
      );
    }
    return this.options.transport;
  }

  private actorSlot(route: ZLinkStreamActorSessionRoute): number | undefined {
    return route.actorSlot;
  }
}

function requireBoundSessionGeneration(actorRef: ActorRef): bigint {
  const generation = (actorRef as ActorRef & { bindingGeneration?: bigint }).bindingGeneration;
  if (generation === undefined || generation <= 0n) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
      `Actor '${actorRef.actorId}' has no current bound-session generation.`,
      true
    );
  }
  return generation;
}

function toBoundSessionSendActorRef(actor: ActorRef): ZLinkBackendActorRef {
  return {
    nodeRid: actor.nodeRid,
    actorId: actor.actorId,
    generation: actor.objectGeneration
  };
}
