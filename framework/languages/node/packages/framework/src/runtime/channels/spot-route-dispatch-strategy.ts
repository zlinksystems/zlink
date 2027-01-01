import type { RequestRuntime } from '../foundation/request-runtime';
import type { OperationObserver, PendingOperation } from '../foundation/operation-registry';
import { identityRequestReply } from '../messaging/request-result';
import type { Message } from '../../contracts/Common/Message';
import type { RoutingId } from '../../contracts';
import type { ZLinkFrameworkRegistration } from '../configuration';
import type {
  ZLinkBackendSpot,
  ZLinkBackendSpotNode,
  ZLinkBackendSpotRouteBridge
} from '../backend/contracts';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import {
  encodeChannelEnvelopeParts,
  type ZLinkChannelEnvelopeCodecRegistry,
  ZLinkChannelMessageKind
} from './channel-envelope';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import { throwIfAborted } from '../abort';
import type { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import type { ZLinkOutboundCall } from '../diagnostics/encode-failure';
import type { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';
import { ZLinkSourceSpotRouter } from './source-spot-router';
import { reportSpotEncodeFailure } from './spot-encode-failure';
import { ZLinkSpotRouteTargetResolver } from './spot-route-target-resolver';
import { ZLinkSpotNodeRouteTransport } from './spot-node-route-transport';
import { ZLinkRouterSocketSpotRouteTransport } from './router-socket-spot-route-transport';
import { ZLinkLocalSpotRouteTransport } from './local-spot-route-transport';
import { ZLinkSpotRouteBridgeTransport } from './spot-route-bridge-transport';
import { runWithOutboundFlow } from '../diagnostics/flow-context';

const ZLINK_SEND_DONT_WAIT = 1;

export interface ZLinkLocalSpotRouteDispatcher {
  send(
    spotId: RoutingId,
    packetName: string | undefined,
    message: unknown,
    context: {
      readonly channelName: string;
      readonly metadata?: ReadonlyMap<string, string>;
    }
  ): Promise<void>;
  request<TReply>(
    spotId: RoutingId,
    packetName: string | undefined,
    request: unknown,
    context: {
      readonly channelName: string;
      readonly signal?: AbortSignal;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
      readonly metadata?: ReadonlyMap<string, string>;
    }
  ): Promise<TReply>;
}

export interface ZLinkSpotRouteDispatchStrategyOptions {
  readonly requests: RequestRuntime;
  readonly registration: ZLinkFrameworkRegistration;
  readonly sockets: ZLinkChannelSocketRegistry;
  readonly codecs: ZLinkChannelEnvelopeCodecRegistry;
  readonly spotRouteBridges: ReadonlyMap<string, ZLinkBackendSpotRouteBridge>;
  readonly localSpotRouteDispatcher?: ZLinkLocalSpotRouteDispatcher;
  readonly flowCreationEnabled?: () => boolean;
  readonly dispatchErrors?: () => ZLinkDispatchErrorReporter;
}

export class ZLinkSpotRouteDispatchStrategy {
  private readonly sourceSpotRouter: ZLinkSourceSpotRouter;
  private readonly targets: ZLinkSpotRouteTargetResolver;
  private readonly spotNodeTransport: ZLinkSpotNodeRouteTransport;
  private readonly routerSocketTransport: ZLinkRouterSocketSpotRouteTransport;
  private readonly localTransport: ZLinkLocalSpotRouteTransport;
  private readonly bridgeTransport: ZLinkSpotRouteBridgeTransport;

  constructor(private readonly options: ZLinkSpotRouteDispatchStrategyOptions) {
    this.sourceSpotRouter = new ZLinkSourceSpotRouter(
      options.registration.requestTimeoutMs,
      options.requests,
      options.dispatchErrors
    );
    this.targets = new ZLinkSpotRouteTargetResolver(options.registration);
    this.spotNodeTransport = new ZLinkSpotNodeRouteTransport(
      options.registration,
      this.targets,
      options.requests
    );
    this.routerSocketTransport = new ZLinkRouterSocketSpotRouteTransport(
      options.sockets,
      options.requests
    );
    this.localTransport = new ZLinkLocalSpotRouteTransport(
      options.localSpotRouteDispatcher,
      options.registration.requestTimeoutMs,
      options.requests
    );
    this.bridgeTransport = new ZLinkSpotRouteBridgeTransport(
      options.spotRouteBridges,
      options.registration.requestTimeoutMs,
      options.requests
    );
  }

  setSpotNodes(spotNodes: ReadonlyMap<string, ZLinkBackendSpotNode>): void {
    this.targets.setSpotNodes(spotNodes);
  }

  spotRouteNode(routerChannelId: string): ZLinkBackendSpotNode | undefined {
    return this.targets.routeNode(routerChannelId);
  }

  canRouteChannel(routerChannelId: string): boolean {
    return this.targets.canRouteChannel(routerChannelId);
  }

  canRoutePacketChannel(routerChannelId: string): boolean {
    return this.targets.canRoutePacketChannel(routerChannelId);
  }

  routeSendToSpot(
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>,
    call?: ZLinkOutboundCall
  ): Promise<void> {
    // Call-scoped flow (spec 27 §4): the envelope flow pair lives only for
    // the duration of this outbound call, never in the caller's context.
    return runWithOutboundFlow(this.options.flowCreationEnabled?.() ?? true, () =>
      this.routeSendToSpotScoped(spotRouteTarget, packetName, message, metadata, call)
    );
  }

  private async routeSendToSpotScoped(
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>,
    call?: ZLinkOutboundCall
  ): Promise<void> {
    const localSpotRouteNode = this.targets.localRouteNode(spotRouteTarget);
    if (localSpotRouteNode !== undefined) {
      await this.localTransport.send(
        spotRouteTarget.routerChannelId,
        spotRouteTarget.spotId,
        packetName,
        message,
        metadata
      );
      return;
    }
    const parts = this.encodeEnvelope(
      ZLinkChannelMessageKind.Command,
      spotRouteTarget,
      packetName,
      message,
      undefined,
      metadata,
      call
    );
    if (
      this.targets.hasNamedSpotNode(spotRouteTarget.routerChannelId) &&
      (await this.spotNodeTransport.send(spotRouteTarget, parts))
    ) {
      return;
    }
    if (this.bridgeTransport.has(spotRouteTarget.routerChannelId)) {
      await this.bridgeTransport.send(spotRouteTarget, parts);
      return;
    }
    if (this.targets.hasBoundRouteRouter(spotRouteTarget.routerChannelId)) {
      await this.routerSocketTransport.send(spotRouteTarget, parts, ZLINK_SEND_DONT_WAIT);
      return;
    }
    if (await this.spotNodeTransport.send(spotRouteTarget, parts)) {
      return;
    }
    await this.routerSocketTransport.send(spotRouteTarget, parts, ZLINK_SEND_DONT_WAIT);
  }

  routeRequestToSpot<TReply>(
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    destination?: OperationObserver<unknown, unknown>
  ): Promise<TReply> {
    return runWithOutboundFlow(this.options.flowCreationEnabled?.() ?? true, () => {
      if (requestOperation !== undefined) {
        return this.options.requests.run<TReply>(
          requestOperation,
          (receiver) => {
            this.routeRequestToSpotScoped<TReply>(
              spotRouteTarget,
              packetName,
              request,
              timeoutMs,
              signal,
              metadata,
              onAdmitted,
              requestOperation,
              receiver
            );
          },
          (value) => value as TReply,
          identityRequestReply,
          destination
        );
      }
      try {
        return this.routeRequestToSpotScoped<TReply>(
          spotRouteTarget,
          packetName,
          request,
          timeoutMs,
          signal,
          metadata,
          onAdmitted,
          requestOperation,
          destination
        );
      } catch (error) {
        return Promise.reject(error);
      }
    });
  }

  private routeRequestToSpotScoped<TReply>(
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    receiver?: OperationObserver<unknown, unknown>
  ): Promise<TReply> {
    throwIfAborted(signal);
    const localSpotRouteNode = this.targets.localRouteNode(spotRouteTarget);
    if (localSpotRouteNode !== undefined) {
      return this.localTransport.request<TReply>(
        spotRouteTarget.routerChannelId,
        spotRouteTarget.spotId,
        packetName,
        request,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation,
        receiver
      );
    }
    const codecs = codecsForFrameworkPacket(packetName, this.options.codecs);
    const parts = this.encodeEnvelope(
      ZLinkChannelMessageKind.Request,
      spotRouteTarget,
      packetName,
      request,
      requestOperation?.deadlineMs === undefined
        ? (timeoutMs ?? this.options.registration.requestTimeoutMs)
        : Math.max(0, Math.ceil(requestOperation.deadlineMs - performance.now())),
      metadata,
      requestOperation
    );
    if (this.targets.hasNamedSpotNode(spotRouteTarget.routerChannelId)) {
      const namedSpotNodeRequest = this.spotNodeTransport.request<TReply>(
        spotRouteTarget,
        parts,
        codecs,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation,
        receiver
      );
      if (namedSpotNodeRequest !== undefined) return namedSpotNodeRequest;
    }
    if (this.bridgeTransport.has(spotRouteTarget.routerChannelId)) {
      return this.bridgeTransport.request<TReply>(
        spotRouteTarget,
        parts,
        codecs,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation,
        receiver
      );
    }
    if (this.targets.hasBoundRouteRouter(spotRouteTarget.routerChannelId)) {
      return this.routerSocketTransport.request<TReply>(
        spotRouteTarget,
        parts,
        codecs,
        ZLINK_SEND_DONT_WAIT,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation,
        receiver
      );
    }
    const spotNodeRequest = this.spotNodeTransport.request<TReply>(
      spotRouteTarget,
      parts,
      codecs,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation,
      receiver
    );
    if (spotNodeRequest !== undefined) {
      return spotNodeRequest;
    }
    return this.routerSocketTransport.request<TReply>(
      spotRouteTarget,
      parts,
      codecs,
      0,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation,
      receiver
    );
  }

  private encodeEnvelope(
    kind: ZLinkChannelMessageKind,
    target: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    timeoutMs: number | undefined,
    metadata: ReadonlyMap<string, string> | undefined,
    call: ZLinkOutboundCall | undefined
  ): readonly Message[] {
    try {
      return encodeChannelEnvelopeParts(
        kind,
        target.routerChannelId,
        packetName,
        message,
        timeoutMs,
        undefined,
        this.options.codecs,
        undefined,
        this.options.flowCreationEnabled?.() ?? true,
        metadata
      ) as readonly Message[];
    } catch (error) {
      reportSpotEncodeFailure(
        this.options.dispatchErrors?.(),
        error,
        kind,
        target,
        packetName,
        message,
        call
      );
      throw error;
    }
  }

  routeRequestFromSpotToSpot<TReply>(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    destination?: OperationObserver<unknown, unknown>
  ): Promise<TReply> {
    return this.sourceSpotRouter.request<TReply>(
      sourceSpot,
      spotRouteTarget,
      packetName,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation,
      destination,
      this.options.codecs
    );
  }

  async routeSendFromSpotToSpot(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>
  ): Promise<void> {
    await this.sourceSpotRouter.send(
      sourceSpot,
      spotRouteTarget,
      packetName,
      message,
      metadata,
      this.options.codecs
    );
  }

  routeRequestRawFromSpotToSpot(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: Message,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<readonly Message[]> {
    return this.sourceSpotRouter.requestRaw(
      sourceSpot,
      spotRouteTarget,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation
    );
  }

  async routeRequestRawToSpot(
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: Message,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<readonly Message[]> {
    throwIfAborted(signal);
    if (this.targets.hasNamedSpotNode(spotRouteTarget.routerChannelId)) {
      const namedSpotNodeRequest = this.spotNodeTransport.requestRaw(
        spotRouteTarget,
        request,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation
      );
      if (namedSpotNodeRequest !== undefined) return namedSpotNodeRequest;
    }
    if (this.bridgeTransport.has(spotRouteTarget.routerChannelId)) {
      return this.bridgeTransport.requestRaw(
        spotRouteTarget,
        request,
        timeoutMs,
        signal,
        onAdmitted,
        requestOperation
      );
    }
    const spotNodeRequest = this.spotNodeTransport.requestRaw(
      spotRouteTarget,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation
    );
    if (spotNodeRequest !== undefined) {
      return spotNodeRequest;
    }

    return this.routerSocketTransport.requestRaw(
      spotRouteTarget,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation
    );
  }
}
