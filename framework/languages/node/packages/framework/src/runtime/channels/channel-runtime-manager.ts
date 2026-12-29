import type { RunningApplication } from '../host/shutdown-observation';
import type { Type } from '../../contracts/Common/CoreTypes';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation, OperationObserver } from '../foundation/operation-registry';
import type { ZLinkMeshDispatchAdmission } from '../admission';
import type { ZLinkRequestResult } from '../messaging/request-result';
import type { ZLinkListenerRecords } from '../foundation/listener-records';
import type { ZLinkLocationOptionOverrides } from '../../contracts/Locations/Options';
import type { RoutingId } from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type { ZLinkSubmitResult } from '../messaging/submission-result';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import type { ZLinkMessageFlowModeCell } from '../diagnostics';
import type { ZLinkOutboundCall } from '../diagnostics/encode-failure';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import type { Message } from '../../contracts/Common/Message';
import type { ReceiveRecord } from '../foundation/service-runtime-contracts';
import { ZLinkConfigurationException, type ZLinkFrameworkRegistration } from '../configuration';
import type {
  ZLinkBackendContext,
  ZLinkBackendRouterSocket,
  ZLinkBackendSpot,
  ZLinkBackendSpotNode,
  ZLinkBackendSpotRouteBridge,
  ZLinkBackendSocketMonitor,
  ZLinkChannelBackendAdapter,
  ZLinkMonitoringBackendAdapter
} from '../backend/contracts';
import type { ZLinkRuntimeTaskRunner } from '../execution';
import {
  ZLinkLocationRuntime,
  type ZLinkLocationEventSink,
  type ZLinkLocationRuntimeStores
} from '../locations';
import type { ZLinkChannelEnvelopeCodecRegistry } from './channel-envelope';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import {
  type ZLinkRouteRuntimeRequestHandler,
  type ZLinkRouteRuntimeSendHandler
} from './channel-dispatchers';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import { ZLinkChannelOutboundOperations } from './channel-outbound-operations';
import { ZLinkChannelRuntimeLifecycle } from './channel-runtime-lifecycle';
import { ZLinkSpotRouteDispatchStrategy } from './spot-route-dispatch-strategy';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../host/application-job-queue';

export class ZLinkChannelRuntimeManager {
  private readonly requests: RequestRuntime;
  private readonly registration: ZLinkFrameworkRegistration;
  private readonly sockets: ZLinkChannelSocketRegistry;
  private readonly spotRoutes: ZLinkSpotRouteDispatchStrategy;
  private readonly outbound: ZLinkChannelOutboundOperations;
  private readonly lifecycle: ZLinkChannelRuntimeLifecycle;

  waitForHandlers(): Promise<void> {
    return this.lifecycle.waitForHandlers();
  }

  expireApplication(): void {
    this.lifecycle.expireApplication();
  }

  collectRunning(items: RunningApplication[]): void {
    this.lifecycle.collectRunning(items);
  }

  closeClientServerReplies(): void {
    this.lifecycle.closeClientServerReplies();
  }

  constructor(
    registration: ZLinkFrameworkRegistration,
    adapter: ZLinkChannelBackendAdapter,
    context: ZLinkBackendContext,
    providerResolver?: ZLinkProviderResolver,
    options: ZLinkChannelRuntimeManagerOptions = {}
  ) {
    this.registration = registration;
    this.requests = options.requests ?? new RequestRuntime();
    const applicationJobQueue =
      options.applicationJobQueue ??
      new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
    this.sockets = new ZLinkChannelSocketRegistry(
      registration,
      adapter,
      context,
      options.monitoringAdapter,
      options.oneWayFailureSink,
      applicationJobQueue,
      options.listenerRecords
    );
    const codecs: ZLinkChannelEnvelopeCodecRegistry = {
      serializers: registration.messageSerializers
    };
    const dispatchServices = new ZLinkChannelDispatchServices(
      registration,
      providerResolver,
      options.messageFlowModeCell,
      options.telemetryLease
    );
    const spotRouteBridges = new Map<string, ZLinkBackendSpotRouteBridge>();
    this.spotRoutes = new ZLinkSpotRouteDispatchStrategy({
      requests: this.requests,
      registration,
      sockets: this.sockets,
      codecs,
      spotRouteBridges,
      localSpotRouteDispatcher: options.localSpotRouteDispatcher,
      flowCreationEnabled: () => dispatchServices.flowCreationEnabled(),
      dispatchErrors: () => dispatchServices.outboundDispatchErrors()
    });
    this.outbound = new ZLinkChannelOutboundOperations(
      this.sockets,
      codecs,
      dispatchServices,
      this.requests,
      options.outboundDrainingSignal
    );
    this.lifecycle = new ZLinkChannelRuntimeLifecycle({
      registration,
      adapter,
      sockets: this.sockets,
      codecs,
      dispatchServices,
      applicationJobQueue,
      spotRoutes: this.spotRoutes,
      spotRouteBridges,
      internalRouteSendHandlers: options.internalRouteSendHandlers,
      internalRouteRequestHandlers: options.internalRouteRequestHandlers
    });
  }

  static clientServerRole(registration: ZLinkFrameworkRegistration, channelName: string) {
    const channel = registration.channels.get(channelName);
    const client = channel?.client !== undefined;
    const server = channel?.server !== undefined;
    return client && server
      ? ('clientAndServer' as const)
      : client
        ? ('client' as const)
        : server
          ? ('server' as const)
          : undefined;
  }

  clientServerTopology(channelName: string) {
    return {
      localRole: ZLinkChannelRuntimeManager.clientServerRole(this.registration, channelName),
      descriptors: this.sockets.clientServerActiveTargets(channelName),
      pendingRequestCount: this.outbound.pendingRequestCount(channelName)
    };
  }

  fanoutTopology(channelName: string) {
    return {
      descriptors:
        this.lifecycle.fanoutTopologyTargets(channelName) ??
        this.sockets.fanoutActiveTargets(channelName)
    };
  }

  observeClientServerTopology(channelName: string, changed: () => void): () => void {
    const monitor = this.sockets.clientServerMonitoringSource(channelName);
    monitor.onChange(changed);
    return () => {
      void monitor.dispose();
    };
  }

  observeFanoutTopology(channelName: string, changed: () => void): () => void {
    const source = this.sockets.fanoutTopologyMonitoringSource(channelName);
    source.onChange(changed);
    return () => {
      void source.dispose();
    };
  }

  configureLocationAutoConnect(
    runtime: ZLinkLocationRuntime,
    stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides,
    events?: ZLinkLocationEventSink
  ): void {
    this.lifecycle.configureLocationAutoConnect(runtime, stores, options, events);
  }

  async startLocationAutoConnect(signal?: AbortSignal): Promise<void> {
    await this.lifecycle.startLocationAutoConnect(signal);
  }

  async reclaimLocationOwnerRows(signal?: AbortSignal): Promise<void> {
    await this.lifecycle.reclaimLocationOwnerRows(signal);
  }

  setSpotNodes(spotNodes: ReadonlyMap<string, ZLinkBackendSpotNode>): void {
    this.spotRoutes.setSpotNodes(spotNodes);
  }

  clientServerServerSocket(channelName: string): ZLinkBackendRouterSocket {
    return this.sockets.channelRouter(channelName);
  }

  clientServerServerWeight(channelName: string): number {
    return this.sockets.clientServerServerWeight(channelName);
  }

  setClientServerServerWeight(channelName: string, weight: number): void {
    this.sockets.setClientServerServerWeight(channelName, weight);
  }

  routeMeshSocket(routerChannelId: string): ZLinkBackendRouterSocket {
    return this.sockets.routeRouter(routerChannelId);
  }

  bindRouteMeshRouters(): void {
    this.lifecycle.bindRouteMeshRouters();
  }

  openMonitoringSource(
    sourceName: string,
    adapter: ZLinkMonitoringBackendAdapter
  ): ZLinkBackendSocketMonitor {
    const [channelName, role] = splitMonitoringSocketSourceName(sourceName);
    switch (role) {
      case 'server':
        return adapter.openSocketMonitor(this.sockets.channelRouter(channelName));
      case 'client':
        return this.sockets.clientServerMonitoringSource(channelName);
      case 'publisher':
        return adapter.openSocketMonitor(this.sockets['publisher'](channelName));
      case 'subscriber':
        return this.sockets.fanoutMonitoringSource(channelName);
      case 'router':
        return adapter.openSocketMonitor(this.sockets.routeRouter(channelName));
      default:
        throw new ZLinkConfigurationException(
          `Monitoring socket source '${sourceName}' is not registered.`
        );
    }
  }

  start(taskRunner?: ZLinkRuntimeTaskRunner): Promise<void>[] {
    return this.lifecycle.start(taskRunner);
  }

  prepareMeshDispatch(taskRunner?: ZLinkRuntimeTaskRunner): void {
    this.lifecycle.prepareMeshDispatch(taskRunner);
  }

  dispatchMeshChannel(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    return this.lifecycle.dispatchMeshChannel(meshName, record, signal, admit);
  }

  dispatchMeshRoute(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    return this.lifecycle.dispatchMeshRoute(meshName, record, signal, admit);
  }

  dispatchLocalMeshRoute(
    meshName: string,
    sourceNodeRid: RoutingId,
    parts: readonly Message[],
    signal?: AbortSignal
  ): Promise<void> {
    return this.lifecycle.dispatchLocalMeshRoute(meshName, sourceNodeRid, parts, signal);
  }

  canDispatchLocalMeshRoute(meshName: string): boolean {
    return this.lifecycle.canDispatchLocalMeshRoute(meshName);
  }

  send(
    channelName: string,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult> {
    return this.outbound.send(channelName, packetName, message, metadata);
  }

  request<TReply>(
    channelName: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    replyType?: Type<TReply>
  ): ZLinkRequestResult<TReply> {
    return this.outbound.requestResult<TReply>(
      channelName,
      packetName,
      request,
      timeoutMs,
      signal,
      metadata,
      onAdmitted,
      requestOperation,
      replyType
    );
  }

  tryPublish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    metadata?: ReadonlyMap<string, string>
  ) {
    return this.outbound.tryPublish(channelName, topic, packetName, event, metadata);
  }

  publish(
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown,
    signal?: AbortSignal,
    metadata?: ReadonlyMap<string, string>
  ) {
    return this.outbound.publish(channelName, topic, packetName, event, signal, metadata);
  }

  routeSubmit(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>
  ): Promise<ZLinkSubmitResult> {
    return this.outbound.routeSubmit(routerChannelId, targetNodeRid, packetName, message, metadata);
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
    return this.outbound.routeRequest<TReply>(
      routerChannelId,
      targetNodeRid,
      packetName,
      request,
      timeoutMs,
      signal,
      metadata,
      onAdmitted,
      requestOperation
    );
  }

  async routeSendToSpot(
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>,
    call?: ZLinkOutboundCall
  ): Promise<void> {
    return this.spotRoutes.routeSendToSpot(spotRouteTarget, packetName, message, metadata, call);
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
    return this.spotRoutes.routeRequestToSpot<TReply>(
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
    return this.spotRoutes.routeRequestFromSpotToSpot<TReply>(
      sourceSpot,
      spotRouteTarget,
      packetName,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation,
      destination
    );
  }

  async routeSendFromSpotToSpot(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    packetName: string | undefined,
    message: unknown,
    metadata?: ReadonlyMap<string, string>
  ): Promise<void> {
    return this.spotRoutes.routeSendFromSpotToSpot(
      sourceSpot,
      spotRouteTarget,
      packetName,
      message,
      metadata
    );
  }

  async routeRequestRawFromSpotToSpot(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: Message,
    timeoutMs: number | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): Promise<readonly Message[]> {
    return this.spotRoutes.routeRequestRawFromSpotToSpot(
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
    return this.spotRoutes.routeRequestRawToSpot(
      spotRouteTarget,
      request,
      timeoutMs,
      signal,
      onAdmitted,
      requestOperation
    );
  }

  canRouteChannel(routerChannelId: string): boolean {
    return this.spotRoutes.canRouteChannel(routerChannelId);
  }

  canRoutePacketChannel(routerChannelId: string): boolean {
    return this.spotRoutes.canRoutePacketChannel(routerChannelId);
  }

  beginClientServerDrain(signal?: AbortSignal): Promise<void> {
    return this.lifecycle.beginClientServerDrain(signal);
  }

  waitForClientServerDrain(signal?: AbortSignal): Promise<void> {
    return this.lifecycle.waitForClientServerDrain(signal);
  }

  removeClientServerDescriptors(signal?: AbortSignal): Promise<void> {
    return this.lifecycle.removeClientServerDescriptors(signal);
  }

  markClientServerStopped(): void {
    this.lifecycle.markClientServerStopped();
  }

  async dispose(
    signal?: AbortSignal,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    this.requests.close();
    await this.lifecycle.dispose(signal, listenerLingerDeadline);
  }
}

function splitMonitoringSocketSourceName(sourceName: string): readonly [string, string] {
  const separator = sourceName.lastIndexOf('.');
  if (separator <= 0 || separator === sourceName.length - 1) {
    throw new ZLinkConfigurationException(
      `Monitoring socket source '${sourceName}' is not registered.`
    );
  }
  return [sourceName.slice(0, separator), sourceName.slice(separator + 1)];
}

export interface ZLinkChannelRuntimeManagerOptions {
  readonly requests?: RequestRuntime;
  readonly outboundDrainingSignal?: () => AbortSignal;
  readonly listenerRecords?: ZLinkListenerRecords;
  readonly internalRouteSendHandlers?: ReadonlyMap<string, ZLinkRouteRuntimeSendHandler>;
  readonly internalRouteRequestHandlers?: ReadonlyMap<string, ZLinkRouteRuntimeRequestHandler>;
  readonly monitoringAdapter?: ZLinkMonitoringBackendAdapter;
  readonly localSpotRouteDispatcher?: {
    send(
      spotId: RoutingId,
      packetName: string | undefined,
      message: unknown,
      context: { readonly channelName: string; readonly signal?: AbortSignal }
    ): Promise<void>;
    request<TReply>(
      spotId: RoutingId,
      packetName: string | undefined,
      request: unknown,
      context: { readonly channelName: string; readonly signal?: AbortSignal }
    ): Promise<TReply>;
  };
  readonly messageFlowModeCell?: ZLinkMessageFlowModeCell;
  readonly telemetryLease?: ZLinkTelemetryLease;
  readonly oneWayFailureSink?: (error: unknown) => void;
  readonly applicationJobQueue?: ApplicationJobQueue;
}
