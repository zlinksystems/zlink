import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  noUnreliableBoundSessionRoute
} from '../framework-errors-internal';
import { ZLinkBufferMessage as ZLinkBindingMessage } from '../backend/runtime-message';
import type { ActorRef, RoutingId } from '../../contracts';
import {
  decodeBoundSessionFrame,
  type ZLinkStreamEgressStatus
} from '../foundation/service-session-binding-ingress-port';
import { ZLinkSubmitStatus, type ZLinkSubmitResult } from '../messaging/submission-result';
import type { Message } from '../../contracts/Common/Message';
import { throwIfAborted } from '../abort';
import type { ZLinkBackendActorRef, ZLinkBackendActorSessionNode } from '../backend/contracts';
import {
  encodeStreamHeader,
  resolvePacketName,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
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

  sendBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    if (unreliableChannel !== undefined) {
      const submission = this.submitLocalUnreliableBoundSession(
        actorId,
        message,
        packetName,
        metadata,
        unreliableChannel,
        signal
      );
      if (submission === undefined) throw noUnreliableBoundSessionRoute(actorId);
      return submission;
    }
    return this.sendRelayedBoundSession(actorId, message, packetName, metadata, signal);
  }

  private async sendRelayedBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> {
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
      const result = await this.requireTransport().send(actorId, frame, {
        bindingToken: route.bindingToken,
        packetName,
        metadata,
        signal
      });
      await this.routes.requireCurrentToken(actorId, route.bindingToken);
      return result;
    } finally {
      frame.close();
    }
  }

  /** An absent return value means no local route was acquired and no submit was attempted. */
  submitLocalBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult | undefined> {
    return unreliableChannel === undefined
      ? this.submitLocalReliableBoundSession(actorId, message, packetName, metadata, signal)
      : this.submitLocalUnreliableBoundSession(
          actorId,
          message,
          packetName,
          metadata,
          unreliableChannel,
          signal
        ) ?? Promise.resolve(undefined);
  }

  private submitLocalUnreliableBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    channel: number,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult> | undefined {
    const route = this.routes.currentRoute(actorId);
    if (route === undefined) return undefined;
    const frame = this.frameMessages.createJsonSendFrame(
      resolvePacketName(message, packetName),
      metadata,
      message
    );
    return this.submitCurrentBoundSession(actorId, route, signal, (current) => {
      const { stream } = current.context;
      const submit = (payload: typeof frame) => stream.submitUnreliableFrame(payload, channel, current);
      return (stream.captureBoundActorSubmission?.(actorId, submit) ?? submit)(frame);
    });
  }

  private async submitLocalReliableBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal
  ): Promise<ZLinkSubmitResult | undefined> {
    const route = await this.routes.route(actorId);
    if (route === undefined) return undefined;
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
      return await this.submitCurrentBoundSession(actorId, route, signal, (current) =>
        captureBoundSessionSubmission(current.context, actorId)(frame)
      );
    } finally {
      frame.close();
    }
  }

  private async submitCurrentBoundSession(
    actorId: string,
    route: ZLinkStreamActorSessionRoute,
    signal: AbortSignal | undefined,
    submit: (route: ZLinkStreamActorSessionRoute) => Promise<ZLinkSubmitResult>
  ): Promise<ZLinkSubmitResult> {
    const result = await this.routes.submitCurrent(actorId, route.bindingToken, (current) => {
      throwIfAborted(signal);
      return submit(current);
    });
    return result ?? { status: ZLinkSubmitStatus.RouteNotConnected };
  }

  async submitRemoteUnreliableInTurn(
    actorId: string,
    sessionRid: RoutingId,
    payload: Uint8Array,
    channel: number
  ): Promise<ZLinkStreamEgressStatus> {
    const route = await this.routes.routeForSessionBinding(actorId, sessionRid);
    if (route?.actorSlot === undefined) return ZLinkSubmitStatus.RouteNotConnected;
    const { stream } = route.context;
    const frame = decodeBoundSessionFrame(payload);
    return stream.submitBoundSessionInTurn(frame, channel, route);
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

  async sendLocalBoundSessionError(
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>
  ): Promise<boolean> {
    const route = await this.routes.route(actorId);
    if (route === undefined) {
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

  sendNativeBoundSession(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    throwIfAborted(signal);
    return this.submitNativeBoundSessionPayload(
      node,
      actorRef,
      ZLinkStreamMessageKind.Send,
      resolvePacketName(message, packetName),
      metadata,
      false,
      undefined,
      message,
      signal,
      unreliableChannel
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
    try {
      const result = await this.routes.submitCurrent(actorId, route.bindingToken, (current) =>
        captureBoundSessionSubmission(current.context, actorId)(frame)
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

  private submitNativeBoundSessionPayload(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressPayload: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    signal?: AbortSignal,
    unreliableChannel?: number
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
      return this.submitNativeBoundSessionFrame(
        node,
        actorRef,
        frame,
        signal,
        unreliableChannel
      ).finally(() => frame.close());
    } catch (error) {
      frame.close();
      throw error;
    }
  }

  private submitNativeBoundSessionFrame(
    node: ZLinkBackendActorSessionNode,
    actorRef: ActorRef,
    frame: Message,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult> {
    const backendActorRef = toBoundSessionSendActorRef(actorRef);
    throwIfAborted(signal);
    return node.sendActorBoundSession(
      backendActorRef,
      requireBoundSessionGeneration(actorRef),
      [frame],
      ZLINK_SEND_DONT_WAIT,
      unreliableChannel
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
