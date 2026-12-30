import type { RunningApplication } from '../host/shutdown-observation';
import { awaitWithAbort } from '../abort';
import type { ZLinkMeshDispatchAdmission } from '../admission';
import { RuntimeDisposal } from '../disposal';
import type { ZLinkLocationOptionOverrides } from '../../contracts/Locations/Options';
import type { ZLinkRequestHandler, ZLinkSendHandler } from '../../contracts/Handlers';
import { ZLinkConfigurationException } from '../configuration';
import type { ZLinkFrameworkRegistration } from '../configuration';
import type {
  ZLinkBackendRouterSocket,
  ZLinkBackendSpotRouteBridge,
  ZLinkChannelBackendAdapter
} from '../backend/contracts';
import { ZLINK_BACKEND_SPOT_ROUTE_BRIDGE_ROUTE_WITH_CHANNEL_INBOUND } from '../backend/contracts';
import type { ZLinkRuntimeTaskRunner } from '../execution';
import {
  ZLinkLocationRuntime,
  type ZLinkLocationEventSink,
  type ZLinkLocationRuntimeStores
} from '../locations';
import type { Message } from '../../contracts/Common/Message';
import type { ReceiveRecord } from '../foundation/service-runtime-contracts';
import type { RoutingId } from '../../contracts';
import {
  createChannelLocationAutoConnectContext,
  type ZLinkChannelLocationAutoConnectContext
} from './channel-autoconnect';
import {
  collectRouteChannelHandlers,
  ZLinkChannelPublishDispatcher,
  ZLinkChannelRequestDispatcher,
  ZLinkRoutePacketDispatcher,
  type ZLinkRouteHandlerRegistration,
  type ZLinkRouteRuntimeRequestHandler,
  type ZLinkRouteRuntimeSendHandler
} from './channel-dispatchers';
import {
  ZLinkChannelReceiveLoop,
  ZLinkReceiveRoundRobinCoordinator,
  ZLinkRouteReceiveLoop,
  ZLinkSubscriberReceiveLoop
} from './channel-receive-loops';
import type { ClientServerReplyQueue } from './client-server-reply-queue';
import { ZLinkChannelDispatchServices } from './channel-dispatch-services';
import type { ZLinkChannelEnvelopeCodecRegistry } from './channel-envelope';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';
import { ZLinkSpotRouteDispatchStrategy } from './spot-route-dispatch-strategy';
import { ZLinkClientServerLocationRuntime } from './client-server-location-runtime';
import { ZLinkFanoutLocationRuntime } from './fanout-location-runtime';
import {
  attachEndpointConnections,
  detachEndpointConnections,
  endpointConnections
} from '../../contracts/Configuration/RuntimeEndpointConnections';
import type { ApplicationJobQueue } from '../host/application-job-queue';
import { startOutsideStateLane, ZLinkStateLane } from '../execution/state-lane';

interface ManualFanoutSubscriberState {
  readonly channelName: string;
  readonly endpoint: string;
  readonly index: number;
  readonly connectionId: string;
  readonly taskRunner: ZLinkRuntimeTaskRunner;
  readonly dispatcher: ZLinkChannelPublishDispatcher;
  desired: boolean;
  transition: Promise<void>;
  openingToken?: symbol;
  active?: ManualFanoutSubscriberActive;
  stopping?: ManualFanoutSubscriberActive;
}

interface ManualFanoutSubscriberActive {
  readonly token: symbol;
  readonly loop: ZLinkSubscriberReceiveLoop;
}

interface LocationAutoConnectStart {
  readonly location: ZLinkChannelLocationAutoConnectContext;
  readonly clientServerLocation?: ZLinkClientServerLocationRuntime;
}

interface ChannelRuntimeDisposeWork {
  readonly channelLoops: readonly ZLinkChannelReceiveLoop[];
  readonly subscriberLoops: readonly ZLinkSubscriberReceiveLoop[];
  readonly manualTransitions: readonly Promise<void>[];
  readonly routeLoops: readonly { stop(signal?: AbortSignal): Promise<void> }[];
  readonly clientServerLocation?: ZLinkClientServerLocationRuntime;
  readonly fanoutLocation?: ZLinkFanoutLocationRuntime;
  readonly spotRouteBridges: readonly ZLinkBackendSpotRouteBridge[];
}

export interface ZLinkChannelRuntimeLifecycleOptions {
  readonly registration: ZLinkFrameworkRegistration;
  readonly adapter: ZLinkChannelBackendAdapter;
  readonly sockets: ZLinkChannelSocketRegistry;
  readonly codecs: ZLinkChannelEnvelopeCodecRegistry;
  readonly dispatchServices: ZLinkChannelDispatchServices;
  readonly applicationJobQueue: ApplicationJobQueue;
  readonly spotRoutes: ZLinkSpotRouteDispatchStrategy;
  readonly spotRouteBridges: Map<string, ZLinkBackendSpotRouteBridge>;
  readonly internalRouteSendHandlers?: ReadonlyMap<string, ZLinkRouteRuntimeSendHandler>;
  readonly internalRouteRequestHandlers?: ReadonlyMap<string, ZLinkRouteRuntimeRequestHandler>;
}

export class ZLinkChannelRuntimeLifecycle {
  private readonly lane = new ZLinkStateLane();
  private readonly receiveRoundRobin = new ZLinkReceiveRoundRobinCoordinator();
  private readonly channelReceiveLoops: ZLinkChannelReceiveLoop[] = [];
  private readonly clientServerReplies: ClientServerReplyQueue[] = [];
  private readonly subscriberReceiveLoops: ZLinkSubscriberReceiveLoop[] = [];
  readonly manualFanoutSubscribers = new Map<string, ManualFanoutSubscriberState>();
  private readonly manualFanoutSubscriberOwners = new Set<object>();
  private readonly routeReceiveLoops: ZLinkRouteReceiveLoop[] = [];
  private readonly meshChannelDispatchers = new Map<string, ZLinkChannelRequestDispatcher>();
  private readonly meshRouteDispatchers = new Map<string, ZLinkRoutePacketDispatcher>();
  private nextManualFanoutIndex = 0;
  private readonly disposal = new RuntimeDisposal();
  private locationAutoConnect?: ZLinkChannelLocationAutoConnectContext;
  private clientServerLocation?: ZLinkClientServerLocationRuntime;
  private fanoutLocation?: ZLinkFanoutLocationRuntime;
  private taskRunner?: ZLinkRuntimeTaskRunner;

  constructor(private readonly options: ZLinkChannelRuntimeLifecycleOptions) {}

  fanoutTopologyTargets(channelName: string) {
    return this.fanoutLocation?.topologyTargets(channelName);
  }

  configureLocationAutoConnect(
    runtime: ZLinkLocationRuntime,
    stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides,
    events?: ZLinkLocationEventSink
  ): void {
    this.locationAutoConnect = createChannelLocationAutoConnectContext(
      runtime,
      stores,
      options,
      events
    );
  }

  private beginLocationAutoConnectCore(): LocationAutoConnectStart | undefined {
    const location = this.locationAutoConnect;
    if (
      location === undefined ||
      this.clientServerLocation !== undefined ||
      this.fanoutLocation !== undefined
    ) {
      return undefined;
    }

    const clientServerLocation = hasClientServerLocationTopology(this.options.registration)
      ? new ZLinkClientServerLocationRuntime(
          this.options.registration,
          this.options.sockets,
          location.runtime,
          location.stores,
          location.options
        )
      : undefined;
    this.clientServerLocation = clientServerLocation;
    return { location, clientServerLocation };
  }

  private beginFanoutLocationAutoConnectCore(
    start: LocationAutoConnectStart
  ): ZLinkFanoutLocationRuntime | undefined {
    if (!hasFanoutLocationTopology(this.options.registration)) return undefined;
    const fanoutLocation = new ZLinkFanoutLocationRuntime(
      this.options.registration,
      this.options.sockets,
      start.location.runtime,
      start.location.stores,
      start.location.options,
      (channelName, connectionId, subscriber) =>
        this.startFanoutSubscriberLoop(channelName, connectionId, subscriber)
    );
    this.fanoutLocation = fanoutLocation;
    return fanoutLocation;
  }

  private resetLocationAutoConnectCore(
    start: LocationAutoConnectStart,
    fanoutLocation: ZLinkFanoutLocationRuntime | undefined
  ): void {
    if (this.clientServerLocation === start.clientServerLocation) {
      this.clientServerLocation = undefined;
    }
    if (this.fanoutLocation === fanoutLocation) {
      this.fanoutLocation = undefined;
    }
  }

  async startLocationAutoConnect(signal?: AbortSignal): Promise<void> {
    const start = await this.lane.run(() => this.beginLocationAutoConnectCore());
    if (start === undefined) return;

    let fanoutLocation: ZLinkFanoutLocationRuntime | undefined;
    try {
      await startOutsideStateLane(
        () => start.clientServerLocation?.start(signal) ?? Promise.resolve()
      );
      fanoutLocation = await this.lane.run(() => this.beginFanoutLocationAutoConnectCore(start));
      await startOutsideStateLane(() => fanoutLocation?.start(signal) ?? Promise.resolve());
    } catch (error) {
      await startOutsideStateLane(() =>
        Promise.all([
          start.clientServerLocation?.stop(signal).catch(() => undefined),
          fanoutLocation?.stop(signal).catch(() => undefined)
        ])
      );
      await this.lane.run(() => this.resetLocationAutoConnectCore(start, fanoutLocation));
      throw error;
    }
  }

  async reclaimLocationOwnerRows(signal?: AbortSignal): Promise<void> {
    const clientServerLocation = await this.lane.run(() => this.clientServerLocation);
    await startOutsideStateLane(
      () => clientServerLocation?.reclaimOwnerRows(signal) ?? Promise.resolve()
    );
    const fanoutLocation = await this.lane.run(() => this.fanoutLocation);
    await startOutsideStateLane(
      () => fanoutLocation?.reclaimOwnerRows(signal) ?? Promise.resolve()
    );
  }

  bindRouteMeshRouters(): void {
    for (const routeChannel of this.options.registration.routeChannelOptions.values()) {
      if (routeChannel.bind !== undefined && routeChannel.bind.trim().length > 0) {
        this.options.sockets.routeRouter(routeChannel.routerChannelId);
      }
    }
  }

  start(taskRunner?: ZLinkRuntimeTaskRunner): Promise<void>[] {
    this.taskRunner = taskRunner;
    this.prepareMeshDispatch(taskRunner);
    this.openOutboundSockets();
    const channelReceivers = this.startChannelReceivers(taskRunner);
    const subscriberReceivers = this.startSubscriberReceivers(taskRunner);
    const routeReceivers = this.startRouteReceivers(taskRunner);
    const tasks = [...channelReceivers, ...subscriberReceivers, ...routeReceivers];
    return tasks;
  }

  prepareMeshDispatch(taskRunner?: ZLinkRuntimeTaskRunner): void {
    if (this.meshChannelDispatchers.size > 0) {
      return;
    }
    if (taskRunner === undefined) {
      throw new ZLinkConfigurationException(
        'MeshNode channel dispatch requires a runtime task runner.'
      );
    }
    for (const [meshName, mesh] of this.options.registration.spotNodes) {
      const routeHandlers: ZLinkRouteHandlerRegistration[] = [
        ...(mesh.routeSendHandlers ?? []).map((registration) => ({
          kind: 'send' as const,
          packetName: registration.packetName,
          messageType: registration.messageType,
          handler: this.options.dispatchServices.routeSendHandler(registration.handlerType)
        })),
        ...(mesh.routeRequestHandlers ?? []).map((registration) => ({
          kind: 'request' as const,
          packetName: registration.packetName,
          messageType: registration.messageType,
          handler: this.options.dispatchServices.routeRequestHandler(registration.handlerType)
        })),
        ...[...(this.options.internalRouteSendHandlers?.entries() ?? [])].map(
          ([packetName, handler]): ZLinkRouteHandlerRegistration => ({
            kind: 'send',
            packetName,
            handler
          })
        ),
        ...[...(this.options.internalRouteRequestHandlers?.entries() ?? [])].map(
          ([packetName, handler]): ZLinkRouteHandlerRegistration => ({
            kind: 'request',
            packetName,
            handler
          })
        )
      ];
      if (routeHandlers.length > 0) {
        this.meshRouteDispatchers.set(
          meshName,
          new ZLinkRoutePacketDispatcher({
            routerChannelId: meshName,
            codecs: this.options.codecs,
            dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(
              taskRunner.errorSink
            ),
            handlers: routeHandlers,
            filters: this.options.dispatchServices.handlerFilters(),
            unhandled: this.options.registration.dispatch?.unhandled
          })
        );
      }
      for (const [channelName, channel] of Object.entries(mesh.meshChannels ?? {})) {
        if (
          (channel.requestHandlers ?? []).length === 0 &&
          (channel.sendHandlers ?? []).length === 0
        ) {
          continue;
        }
        this.meshChannelDispatchers.set(
          meshChannelKey(meshName, channelName),
          new ZLinkChannelRequestDispatcher({
            meshName,
            channelName,
            routeMesh: true,
            codecs: this.options.codecs,
            dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(
              taskRunner.errorSink
            ),
            handlers: new Map(
              channel.requestHandlers?.map((handler) => {
                const configuredHandler = (
                  handler as typeof handler & {
                    readonly handler?: ZLinkRequestHandler<unknown, unknown>;
                  }
                ).handler;
                return [
                  handler.packetName,
                  {
                    messageType: handler.messageType,
                    handler:
                      configuredHandler ??
                      adaptRouteRequestHandler(
                        this.options.dispatchServices.routeRequestHandler(handler.handlerType)
                      )
                  }
                ];
              })
            ),
            sendHandlers: new Map(
              channel.sendHandlers?.map((handler) => {
                const configuredHandler = (
                  handler as typeof handler & { readonly handler?: ZLinkSendHandler<unknown> }
                ).handler;
                return [
                  handler.packetName,
                  {
                    messageType: handler.messageType,
                    handler:
                      configuredHandler ??
                      adaptRouteSendHandler(
                        this.options.dispatchServices.routeSendHandler(handler.handlerType)
                      )
                  }
                ];
              })
            ),
            filters: this.options.dispatchServices.handlerFilters(),
            unhandled: this.options.registration.dispatch?.unhandled
          })
        );
      }
    }
  }

  dispatchMeshChannel(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    const channelName = record.channelName;
    if (channelName === null) {
      throw new ZLinkConfigurationException('MeshNode channel record is missing channelName.');
    }
    const dispatcher = this.meshChannelDispatchers.get(meshChannelKey(meshName, channelName));
    if (dispatcher === undefined) {
      throw new ZLinkConfigurationException(
        `RouteMesh '${meshName}' channel '${channelName}' has no registered handlers.`
      );
    }
    return dispatcher.dispatchMesh(record, signal, admit);
  }

  dispatchMeshRoute(
    meshName: string,
    record: ReceiveRecord,
    signal?: AbortSignal,
    admit?: ZLinkMeshDispatchAdmission
  ): void | Promise<void> {
    const dispatcher = this.meshRouteDispatchers.get(meshName);
    if (dispatcher === undefined) {
      throw new ZLinkConfigurationException(
        `RouteMesh '${meshName}' has no registered node-direct handlers.`
      );
    }
    return dispatcher.dispatchMesh(record, signal, admit);
  }

  dispatchLocalMeshRoute(
    meshName: string,
    sourceNodeRid: RoutingId,
    parts: readonly Message[],
    signal?: AbortSignal
  ): Promise<void> {
    const dispatcher = this.meshRouteDispatchers.get(meshName);
    if (dispatcher === undefined) {
      throw new ZLinkConfigurationException(
        `RouteMesh '${meshName}' has no registered node-direct handlers.`
      );
    }
    return dispatcher.dispatchLocalCommand(parts, sourceNodeRid, signal);
  }

  canDispatchLocalMeshRoute(meshName: string): boolean {
    return this.meshRouteDispatchers.has(meshName);
  }

  async beginClientServerDrain(signal?: AbortSignal): Promise<void> {
    this.options.sockets.beginClientServerServersDrain();
    const clientServerLocation = await this.lane.run(() => this.clientServerLocation);
    if (clientServerLocation !== undefined) {
      await startOutsideStateLane(() => clientServerLocation.publishDrainingServers(signal));
    }
  }

  async waitForClientServerDrain(signal?: AbortSignal): Promise<void> {
    const loops = await this.lane.run(() => [...this.channelReceiveLoops]);
    if (loops.length === 0) return;
    await startOutsideStateLane(() =>
      Promise.all(loops.map((loop) => loop.waitForAcceptedWork(signal)))
    );
  }

  async removeClientServerDescriptors(signal?: AbortSignal): Promise<void> {
    const clientServerLocation = await this.lane.run(() => this.clientServerLocation);
    if (clientServerLocation !== undefined) {
      await startOutsideStateLane(() => clientServerLocation.removeDrainedServers(signal));
    }
  }

  async waitForHandlers(): Promise<void> {
    const loops = await this.lane.run(() => [
      ...this.channelReceiveLoops,
      ...this.subscriberReceiveLoops,
      ...this.routeReceiveLoops
    ]);
    await Promise.all(loops.map((loop) => loop.waitForHandlers()));
  }

  expireApplication(): void {
    for (const loop of this.channelReceiveLoops) loop.expireApplication();
    for (const loop of this.routeReceiveLoops) loop.expireApplication();
    for (const loop of this.subscriberReceiveLoops) loop.expireApplication();
    this.options.dispatchServices.cancelHandlers();
  }

  collectRunning(items: RunningApplication[]): void {
    for (const dispatcher of this.meshChannelDispatchers.values()) dispatcher.collectRunning(items);
    for (const dispatcher of this.meshRouteDispatchers.values()) dispatcher.collectRunning(items);
    for (const loop of this.channelReceiveLoops) loop.collectRunning(items);
    for (const loop of this.routeReceiveLoops) loop.collectRunning(items);
    for (const loop of this.subscriberReceiveLoops) loop.collectRunning(items);
  }

  closeClientServerReplies(): void {
    for (const replies of this.clientServerReplies) replies.close();
  }

  markClientServerStopped(): void {
    this.options.sockets.markClientServerServersStopped();
  }

  dispose(
    signal?: AbortSignal,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    return this.disposal.run(() => this.disposeCore(signal, listenerLingerDeadline));
  }

  private async disposeCore(
    signal?: AbortSignal,
    listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    // Without a deadline nothing would end the wait for a Client that does not read.
    if (signal === undefined) this.closeClientServerReplies();
    const work = await this.lane.run(() => this.beginDisposeCore(signal));
    const transportStopped = await startOutsideStateLane(() =>
      Promise.allSettled([
        ...work.channelLoops.map((loop) => loop.stop(signal)),
        ...work.subscriberLoops.map((loop) => loop.stop(signal)),
        ...work.routeLoops.map((loop) => loop.stop(signal)),
        ...work.manualTransitions
      ])
    );
    this.closeClientServerReplies();
    const descriptorStopped =
      work.clientServerLocation === undefined
        ? []
        : await startOutsideStateLane(() =>
            Promise.allSettled([work.clientServerLocation?.stop(signal)])
          );
    const fanoutDescriptorStopped =
      work.fanoutLocation === undefined
        ? []
        : await startOutsideStateLane(() =>
            Promise.allSettled([work.fanoutLocation?.stop(signal)])
          );
    const cleanup = await startOutsideStateLane(() =>
      Promise.allSettled([
        ...work.spotRouteBridges.map((bridge) => bridge.dispose()),
        this.options.sockets.dispose(listenerLingerDeadline)
      ])
    );
    const errors = [
      ...transportStopped,
      ...descriptorStopped,
      ...fanoutDescriptorStopped,
      ...cleanup
    ]
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map((result) => result.reason);
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Channel runtime cleanup failed.');
    await this.lane.run(() => {
      this.manualFanoutSubscriberOwners.clear();
      this.manualFanoutSubscribers.clear();
      this.channelReceiveLoops.length = 0;
      this.subscriberReceiveLoops.length = 0;
      this.routeReceiveLoops.length = 0;
      this.clientServerLocation = undefined;
      this.fanoutLocation = undefined;
      this.taskRunner = undefined;
      this.meshChannelDispatchers.clear();
      this.meshRouteDispatchers.clear();
      this.options.spotRouteBridges.clear();
    });
  }

  private beginDisposeCore(signal?: AbortSignal): ChannelRuntimeDisposeWork {
    const channelLoops = [...this.channelReceiveLoops];
    const manualStates = [...this.manualFanoutSubscribers.values()];
    for (const state of manualStates) state.desired = false;
    for (const owner of this.manualFanoutSubscriberOwners) {
      detachEndpointConnections(owner);
    }
    const manualLoops = new Set(
      manualStates
        .map((state) => state.active?.loop ?? state.stopping?.loop)
        .filter((loop): loop is ZLinkSubscriberReceiveLoop => loop !== undefined)
    );
    const subscriberLoops = [...this.subscriberReceiveLoops].filter(
      (loop) => !manualLoops.has(loop)
    );
    const manualTransitions = manualStates.map((state) =>
      this.drainManualFanoutSubscriberCore(state, signal)
    );
    const routeLoops = [...this.routeReceiveLoops];
    const clientServerLocation = this.clientServerLocation;
    const fanoutLocation = this.fanoutLocation;
    const spotRouteBridges = [...this.options.spotRouteBridges.values()];
    return {
      channelLoops,
      subscriberLoops,
      manualTransitions,
      routeLoops,
      clientServerLocation,
      fanoutLocation,
      spotRouteBridges
    };
  }

  private openOutboundSockets(): void {
    // The process-local Server is an independent peer source. Location Store
    // discovery may later alias the same admitted identity, but startup and
    // fail-static selection must not depend on descriptor publication.
    this.options.sockets.startLocalClientServerConnections();
    this.options.sockets.startManualClientServerConnections();
    for (const channelName of this.options.registration.fanoutPublishers) {
      this.options.sockets.publisher(channelName);
    }
  }

  private startChannelReceivers(taskRunner: ZLinkRuntimeTaskRunner | undefined): Promise<void>[] {
    const tasks: Promise<void>[] = [];
    for (const [channelName, channel] of this.options.registration.channels) {
      if (
        channel.server?.bind === undefined ||
        ((channel.requestHandlers ?? []).length === 0 && (channel.sendHandlers ?? []).length === 0)
      ) {
        continue;
      }
      if (taskRunner === undefined) {
        throw new ZLinkConfigurationException(
          `Channel '${channelName}' handler dispatch requires a runtime task runner.`
        );
      }
      const router = this.options.sockets.channelRouter(channelName);
      const dispatcher = new ZLinkChannelRequestDispatcher({
        channelName,
        codecs: this.options.codecs,
        dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(taskRunner.errorSink),
        handlers: new Map(
          channel.requestHandlers?.map((handler) => [
            handler.packetName,
            {
              messageType: handler.messageType,
              handler:
                handler.handler ??
                this.options.dispatchServices.channelRequestHandler(
                  requireChannelHandlerType(handler.handlerType, channelName, handler.packetName)
                )
            }
          ])
        ),
        sendHandlers: new Map(
          channel.sendHandlers?.map((handler) => [
            handler.packetName,
            {
              messageType: handler.messageType,
              handler:
                handler.handler ??
                this.options.dispatchServices.channelSendHandler(
                  requireChannelHandlerType(handler.handlerType, channelName, handler.packetName)
                )
            }
          ])
        ),
        filters: this.options.dispatchServices.handlerFilters(),
        unhandled: this.options.registration.dispatch?.unhandled,
        isAcceptingWork: () => this.options.sockets.isClientServerServerAcceptingWork(channelName),
        rejectionErrorKind: () => this.options.sockets.clientServerServerRejectionKind(),
        peerAddress: (routingId) =>
          this.options.sockets.clientServerPeerAddress(channelName, routingId),
        replyMemory: this.options.applicationJobQueue
      });
      this.clientServerReplies.push(dispatcher.replies);
      const spotRouteBridge = this.createSpotRouteBridgeForRouter(channelName, router);
      const loop = new ZLinkChannelReceiveLoop(
        channelName,
        router,
        dispatcher,
        spotRouteBridge,
        undefined,
        this.options.adapter.createReadablePoller(router),
        this.options.applicationJobQueue,
        (error) =>
          taskRunner.errorSink.reportRuntimeTaskException(`channel:${channelName}:dispatch`, error),
        this.receiveRoundRobin,
        undefined,
        undefined,
        () => this.options.sockets.drainClientServerRouterMonitor(channelName),
        () =>
          this.options.sockets.isClientServerServerAcceptingWork(channelName)
            ? undefined
            : this.options.sockets.clientServerServerRejectionKind()
      );
      this.channelReceiveLoops.push(loop);
      tasks.push(taskRunner.run(`channel:${channelName}`, (signal) => loop.run(signal)));
    }
    return tasks;
  }

  private startSubscriberReceivers(
    taskRunner: ZLinkRuntimeTaskRunner | undefined
  ): Promise<void>[] {
    const tasks: Promise<void>[] = [];
    for (const [channelName, channel] of this.options.registration.channels) {
      if (channel.subscriber === undefined || (channel.publishHandlers ?? []).length === 0) {
        continue;
      }
      if (taskRunner === undefined) {
        throw new ZLinkConfigurationException(
          `Fanout channel '${channelName}' publish handler dispatch requires a runtime task runner.`
        );
      }
      const dispatcher = new ZLinkChannelPublishDispatcher({
        channelName,
        codecs: this.options.codecs,
        dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(taskRunner.errorSink),
        handlers: new Map(
          channel.publishHandlers?.map((handler) => [
            handler.packetName,
            { handler: handler.handler, messageType: handler.messageType }
          ])
        ),
        filters: this.options.dispatchServices.handlerFilters(),
        unhandled: this.options.registration.dispatch?.unhandled,
        metrics: this.options.dispatchServices.metrics()
      });
      const endpointHandle = endpointConnections(
        channel.subscriber,
        channel.subscriber.manualConnections ?? []
      );
      const endpoints = endpointHandle.listConnections();
      this.manualFanoutSubscriberOwners.add(channel.subscriber);
      attachEndpointConnections(channel.subscriber, {
        connect: (endpoint) =>
          this.requestManualFanoutConnect(channelName, endpoint, taskRunner, dispatcher),
        disconnect: (endpoint) => this.requestManualFanoutDisconnect(channelName, endpoint)
      });
      for (const endpoint of endpoints) {
        const state = this.getOrCreateManualFanoutSubscriber(
          channelName,
          endpoint,
          this.nextManualFanoutIndex++,
          taskRunner,
          dispatcher
        );
        tasks.push(this.openManualFanoutSubscriber(state));
      }
    }
    return tasks;
  }

  private getOrCreateManualFanoutSubscriber(
    channelName: string,
    endpoint: string,
    index: number,
    taskRunner: ZLinkRuntimeTaskRunner,
    dispatcher: ZLinkChannelPublishDispatcher
  ): ManualFanoutSubscriberState {
    const key = manualFanoutSubscriberKey(channelName, endpoint);
    const existing = this.manualFanoutSubscribers.get(key);
    if (existing !== undefined) {
      existing.desired = true;
      return existing;
    }
    const state: ManualFanoutSubscriberState = {
      channelName,
      endpoint,
      index,
      connectionId: key,
      taskRunner,
      dispatcher,
      desired: true,
      transition: Promise.resolve()
    };
    this.manualFanoutSubscribers.set(key, state);
    return state;
  }

  requestManualFanoutConnect(
    channelName: string,
    endpoint: string,
    taskRunner: ZLinkRuntimeTaskRunner,
    dispatcher: ZLinkChannelPublishDispatcher
  ): void {
    if (this.disposal.started) return;
    const state = this.getOrCreateManualFanoutSubscriber(
      channelName,
      endpoint,
      this.nextManualFanoutIndex++,
      taskRunner,
      dispatcher
    );
    state.desired = true;
    this.enqueueManualFanoutTransition(state, async () => {
      if (!state.desired || state.active !== undefined || this.taskRunner !== taskRunner) return;
      void this.openManualFanoutSubscriber(state).catch((error) =>
        taskRunner.errorSink.reportRuntimeTaskException(
          `subscriber:${state.channelName}:manual:${state.index}:open`,
          error
        )
      );
    });
  }

  private requestManualFanoutDisconnect(channelName: string, endpoint: string): void {
    const state = this.manualFanoutSubscribers.get(
      manualFanoutSubscriberKey(channelName, endpoint)
    );
    if (state === undefined) return;
    state.desired = false;
    this.enqueueManualFanoutTransition(state, async () => {
      try {
        await this.closeManualFanoutSubscriber(state);
      } finally {
        await this.lane.run(() => {
          if (!state.desired) this.manualFanoutSubscribers.delete(state.connectionId);
        });
      }
    });
  }

  private enqueueManualFanoutTransition(
    state: ManualFanoutSubscriberState,
    transition: () => Promise<void> | void
  ): void {
    state.transition = state.transition
      .then(
        () => startOutsideStateLane(transition),
        () => startOutsideStateLane(transition)
      )
      .catch((error) =>
        state.taskRunner.errorSink.reportRuntimeTaskException(
          `subscriber:${state.channelName}:manual:${state.index}:lifecycle`,
          error
        )
      );
  }

  private openManualFanoutSubscriber(state: ManualFanoutSubscriberState): Promise<void> {
    const { channelName, endpoint, connectionId, taskRunner, dispatcher } = state;
    if (this.disposal.started || !state.desired || this.taskRunner !== taskRunner) {
      return Promise.resolve();
    }
    const token = Symbol(`manual-fanout:${channelName}:${endpoint}`);
    state.openingToken = token;
    let loop: ZLinkSubscriberReceiveLoop;
    let reconnecting = false;
    try {
      const subscriber = this.options.sockets.openFanoutSubscriberConnection(
        channelName,
        connectionId,
        endpoint,
        {
          onReady() {},
          onTerminated: () => {
            if (
              this.disposal.started ||
              (state.active?.token !== token && state.openingToken !== token) ||
              reconnecting
            )
              return;
            reconnecting = true;
            setImmediate(() => {
              if (
                this.disposal.started ||
                (state.active?.token !== token && state.openingToken !== token)
              ) {
                reconnecting = false;
                return;
              }
              this.enqueueManualFanoutTransition(state, async () => {
                reconnecting = false;
                if (this.disposal.started || state.active?.token !== token) return;
                try {
                  await this.closeManualFanoutSubscriber(state, token);
                } catch (error) {
                  taskRunner.errorSink.reportRuntimeTaskException(
                    `subscriber:${state.channelName}:manual:${state.index}:cleanup`,
                    error
                  );
                }
                if (this.shouldReconnectManualFanoutSubscriber(state)) {
                  void this.openManualFanoutSubscriber(state).catch((error) =>
                    taskRunner.errorSink.reportRuntimeTaskException(
                      `subscriber:${state.channelName}:manual:${state.index}:reconnect`,
                      error
                    )
                  );
                }
              });
            });
          }
        }
      );
      loop = new ZLinkSubscriberReceiveLoop(
        this.options.adapter,
        subscriber,
        dispatcher,
        this.options.applicationJobQueue,
        (message) =>
          this.options.sockets.handleFanoutInboundResult(connectionId, message, subscriber),
        this.receiveRoundRobin,
        (error) =>
          taskRunner.errorSink.reportRuntimeTaskException(
            `subscriber:${state.channelName}:manual:${state.index}:dispatch`,
            error
          ),
        undefined,
        undefined,
        this.options.sockets.fanoutReadClock(connectionId)
      );
      state.openingToken = undefined;
      state.active = { token, loop };
      this.subscriberReceiveLoops.push(loop);
      return taskRunner.run(`subscriber:${channelName}:manual:${state.index}`, (signal) =>
        loop.run(signal)
      );
    } catch (error) {
      state.openingToken = undefined;
      return Promise.allSettled([
        this.options.sockets.closeFanoutSubscriberConnection(connectionId)
      ]).then((results) => {
        const closeError = results[0].status === 'rejected' ? results[0].reason : undefined;
        if (closeError === undefined) throw error;
        throw new AggregateError(
          [error, closeError],
          `Fanout subscriber '${connectionId}' failed to open and close.`
        );
      });
    }
  }

  private async closeManualFanoutSubscriber(
    state: ManualFanoutSubscriberState,
    expectedToken?: symbol,
    signal?: AbortSignal
  ): Promise<void> {
    const active = await this.lane.run(() =>
      this.beginCloseManualFanoutSubscriberCore(state, expectedToken)
    );
    if (active === undefined) return;
    const errors: unknown[] = [];
    try {
      await startOutsideStateLane(() => active.loop.stop(signal));
    } catch (error) {
      errors.push(error);
    }
    try {
      await startOutsideStateLane(() =>
        this.options.sockets.closeFanoutSubscriberConnection(state.connectionId)
      );
    } catch (error) {
      errors.push(error);
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) {
      throw new AggregateError(errors, `Fanout subscriber '${state.connectionId}' cleanup failed.`);
    }
    await this.lane.run(() => this.finishCloseManualFanoutSubscriberCore(state, active));
  }

  private shouldReconnectManualFanoutSubscriber(state: ManualFanoutSubscriberState): boolean {
    return !this.disposal.started && state.desired;
  }

  private beginCloseManualFanoutSubscriberCore(
    state: ManualFanoutSubscriberState,
    expectedToken?: symbol
  ): ManualFanoutSubscriberActive | undefined {
    const active = state.active ?? state.stopping;
    if (active === undefined || (expectedToken !== undefined && active.token !== expectedToken)) {
      return undefined;
    }
    state.active = undefined;
    state.stopping = active;
    return active;
  }

  private finishCloseManualFanoutSubscriberCore(
    state: ManualFanoutSubscriberState,
    active: ManualFanoutSubscriberActive
  ): void {
    this.removeSubscriberReceiveLoopCore(active.loop);
    state.stopping = undefined;
  }

  private drainManualFanoutSubscriberCore(
    state: ManualFanoutSubscriberState,
    signal?: AbortSignal
  ): Promise<void> {
    const close = () =>
      startOutsideStateLane(() => this.closeManualFanoutSubscriber(state, undefined, signal));
    // A transition that already closes this subscriber can wait for the same handler.
    state.transition = awaitWithAbort(state.transition, signal).then(close, close);
    return state.transition;
  }

  private startFanoutSubscriberLoop(
    channelName: string,
    connectionId: string,
    subscriber: import('../backend/contracts').ZLinkBackendSubscriberSocket
  ): (signal?: AbortSignal) => Promise<void> {
    const taskRunner = this.taskRunner;
    const channel = this.options.registration.channels.get(channelName);
    if (taskRunner === undefined || channel === undefined) {
      throw new ZLinkConfigurationException(
        `Fanout subscriber '${channelName}' requires a running task runner.`
      );
    }
    const dispatcher = new ZLinkChannelPublishDispatcher({
      channelName,
      codecs: this.options.codecs,
      dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(taskRunner.errorSink),
      handlers: new Map(
        channel.publishHandlers?.map((handler) => [
          handler.packetName,
          { handler: handler.handler, messageType: handler.messageType }
        ])
      ),
      filters: this.options.dispatchServices.handlerFilters(),
      unhandled: this.options.registration.dispatch?.unhandled,
      metrics: this.options.dispatchServices.metrics()
    });
    const loop = new ZLinkSubscriberReceiveLoop(
      this.options.adapter,
      subscriber,
      dispatcher,
      this.options.applicationJobQueue,
      (message) =>
        this.options.sockets.handleFanoutInboundResult(connectionId, message, subscriber),
      undefined,
      (error) =>
        taskRunner.errorSink.reportRuntimeTaskException(
          `subscriber:${channelName}:automatic:${connectionId}:dispatch`,
          error
        ),
      undefined,
      undefined,
      this.options.sockets.fanoutReadClock(connectionId)
    );
    this.subscriberReceiveLoops.push(loop);
    void taskRunner.run(`subscriber:${channelName}:automatic:${connectionId}`, (signal) =>
      loop.run(signal)
    );
    return async (signal) => {
      await startOutsideStateLane(() => loop.stop(signal));
      await this.lane.run(() => this.removeSubscriberReceiveLoopCore(loop));
    };
  }

  private removeSubscriberReceiveLoopCore(loop: ZLinkSubscriberReceiveLoop): void {
    const index = this.subscriberReceiveLoops.indexOf(loop);
    if (index >= 0) this.subscriberReceiveLoops.splice(index, 1);
  }

  private startRouteReceivers(taskRunner: ZLinkRuntimeTaskRunner | undefined): Promise<void>[] {
    const tasks: Promise<void>[] = [];
    for (const routeChannel of this.options.registration.routeChannelOptions.values()) {
      const spotRouteNode = this.options.spotRoutes.spotRouteNode(routeChannel.routerChannelId);
      if (routeChannel.bind === undefined && spotRouteNode === undefined) {
        continue;
      }
      const router = this.options.sockets.routeRouter(routeChannel.routerChannelId);
      const spotRouteBridge = this.createSpotRouteBridgeForRouter(
        routeChannel.routerChannelId,
        router
      );
      const handlers = [
        ...collectRouteChannelHandlers(routeChannel),
        ...[...(this.options.internalRouteSendHandlers?.entries() ?? [])].map(
          ([packetName, handler]): ZLinkRouteHandlerRegistration => ({
            kind: 'send',
            packetName,
            handler
          })
        ),
        ...[...(this.options.internalRouteRequestHandlers?.entries() ?? [])].map(
          ([packetName, handler]): ZLinkRouteHandlerRegistration => ({
            kind: 'request',
            packetName,
            handler
          })
        )
      ];
      if (taskRunner === undefined) {
        throw new ZLinkConfigurationException(
          `Route channel '${routeChannel.routerChannelId}' dispatch requires a runtime task runner.`
        );
      }
      const dispatcher = new ZLinkRoutePacketDispatcher({
        routerChannelId: routeChannel.routerChannelId,
        codecs: this.options.codecs,
        dispatchErrors: this.options.dispatchServices.dispatchErrorReporter(taskRunner.errorSink),
        handlers,
        unhandled: this.options.registration.dispatch?.unhandled,
        spotRouteBridge
      });
      const loop = new ZLinkRouteReceiveLoop(
        router,
        dispatcher,
        this.options.adapter.createReadablePoller(router),
        this.options.applicationJobQueue,
        this.receiveRoundRobin,
        (error) =>
          taskRunner.errorSink.reportRuntimeTaskException(
            `route:${routeChannel.routerChannelId}:dispatch`,
            error
          )
      );
      this.routeReceiveLoops.push(loop);
      tasks.push(
        taskRunner.run(`route:${routeChannel.routerChannelId}`, (signal) => loop.run(signal))
      );
    }
    return tasks;
  }

  private createSpotRouteBridgeForRouter(
    channelName: string,
    router: ZLinkBackendRouterSocket
  ): ZLinkBackendSpotRouteBridge | undefined {
    const spotRouteNode = this.options.spotRoutes.spotRouteNode(channelName);
    if (spotRouteNode === undefined) {
      return undefined;
    }
    const bridge = spotRouteNode.createRouteBridge();
    bridge.attachRouterChannel(channelName, router, {
      capabilities: ZLINK_BACKEND_SPOT_ROUTE_BRIDGE_ROUTE_WITH_CHANNEL_INBOUND
    });
    this.options.spotRouteBridges.set(channelName, bridge);
    return bridge;
  }
}

function adaptRouteRequestHandler(
  handler: ZLinkRouteRuntimeRequestHandler
): ZLinkRequestHandler<unknown, unknown> {
  return { handle: async (payload, context) => handler.handle(payload, context as never) };
}

function adaptRouteSendHandler(handler: ZLinkRouteRuntimeSendHandler): ZLinkSendHandler<unknown> {
  return {
    handle: async (payload, context) => {
      await handler.handle(payload, context as never);
    }
  };
}

function requireChannelHandlerType(
  handlerType: import('../../contracts').Type | undefined,
  channelName: string,
  packetName: string
): import('../../contracts').Type {
  if (handlerType === undefined) {
    throw new ZLinkConfigurationException(
      `Channel '${channelName}' handler '${packetName}' has neither an instance nor a handler type.`
    );
  }
  return handlerType;
}

function meshChannelKey(meshName: string, channelName: string): string {
  return `${meshName}\u0000${channelName}`;
}

function manualFanoutSubscriberKey(channelName: string, endpoint: string): string {
  return `manual\0${channelName}\0${endpoint}`;
}

function hasClientServerLocationTopology(registration: ZLinkFrameworkRegistration): boolean {
  for (const channel of registration.channels.values()) {
    if (
      channel.server !== undefined ||
      (channel.client !== undefined && (channel.client.manualConnections?.length ?? 0) === 0)
    ) {
      return true;
    }
  }
  return false;
}

function hasFanoutLocationTopology(registration: ZLinkFrameworkRegistration): boolean {
  for (const channel of registration.channels.values()) {
    if (
      channel.publisher !== undefined ||
      (channel.subscriber !== undefined &&
        (channel.subscriber.manualConnections?.length ?? 0) === 0)
    ) {
      return true;
    }
  }
  return false;
}
