import { inspectRuntime } from '../internal-observation';
import { RuntimeDisposal } from '../disposal';
import { randomBytes, randomUUID } from 'node:crypto';
import { ReceiveFlowState } from '@zlink-systems/zlink';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  type ZLinkClientServerServerDescriptor,
  type ZLinkFanoutPublisherDescriptor
} from '../../contracts';
import { ZLINK_MAX_ROUTING_ID_BYTES } from '../../contracts/Common/CoreTypes';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import {
  isValidPublicWeight,
  ZLINK_DEFAULT_PUBLIC_WEIGHT,
  ZLINK_MAX_PUBLIC_WEIGHT
} from '../../contracts/Configuration/RegistrationBuilderPolicy';
import type { ZLinkChannelOptions } from '../../contracts/Configuration/RegistrationTypes';
import {
  attachEndpointConnections,
  detachEndpointConnections,
  endpointConnections
} from '../../contracts/Configuration/RuntimeEndpointConnections';
import type {
  ZLinkBackendContext,
  ZLinkBackendConnectionAttempt,
  ZLinkBackendDealerSocket,
  ZLinkBackendPublisherSocket,
  ZLinkBackendReadablePoller,
  ZLinkBackendRouterSocket,
  ZLinkBackendSocketMonitor,
  ZLinkBackendSocketMonitorEvent,
  ZLinkBackendSubscriberSocket,
  ZLinkChannelBackendAdapter,
  ZLinkMonitoringBackendAdapter
} from '../backend/contracts';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import {
  buildAdvertisedEndpoint,
  ZLinkConfigurationException,
  type ZLinkFrameworkRegistration
} from '../configuration';
import { ZLinkSocketNativeEventType } from '../diagnostics/internal-event-contracts';
import type { ClientServerTargetProjection } from '../diagnostics/topology-runtime-projections';
import { ZLinkListenerRecords } from '../foundation/listener-records';
import { discoveryAvailabilityForRuntimeState } from '../foundation/runtime-state-projections';
import { ServiceDiscoveryRegistry } from '../foundation/service-discovery-registry';
import {
  DEFAULT_SERVICE_PEER_TIMEOUT_MS,
  DEFAULT_SERVICE_PROBE_INTERVAL_MS,
  ServiceReadClock
} from '../foundation/service-liveness-registry';
import { decodeRoutingId, routingIdWireHex } from '../routing-id';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type { ApplicationJobQueue } from '../host/application-job-queue';
import type { ZLinkChannelEnvelopeHeader } from './channel-envelope';
import {
  FANOUT_LIVENESS_PAYLOAD,
  FANOUT_LIVENESS_TOPIC,
  inspectFanoutInbound
} from './fanout-service-wire';
import { ZLinkRouteMemberSnapshot } from './route-member-snapshot';

const MAX_LIFECYCLE_GENERATION = 0x7fff_ffff_ffff_ffffn;
const FANOUT_BEACON_INTERVAL_MS = DEFAULT_SERVICE_PROBE_INTERVAL_MS;
const FANOUT_PEER_DEADLINE_MS = DEFAULT_SERVICE_PEER_TIMEOUT_MS;
const MONITOR_DRAIN_TICK_MS = 50;
const DEFAULT_SEND_TIMEOUT_MS = 1_000;
const CLIENT_DEALER_UNEXPECTED_RECV_BATCH_LIMIT = 64;

const CONNECTION_ATTEMPT_STATE_CONNECTING = 0;
const CONNECTION_ATTEMPT_STATE_CONNECTED = 1;

export interface ZLinkClientServerServerSocketIdentity {
  readonly serverRid: string;
  readonly lifecycleGeneration: bigint;
  readonly endpoint: string;
}

export interface ZLinkFanoutConnectionCallbacks {
  readonly onReady: () => void;
  readonly onTerminated: (reason: 'disconnect' | 'deadline' | 'protocol') => void;
}

interface ClientServerEndpointPeerState {
  routingId?: string;
  weight: number;
  /** Connection that `routingId` was observed on, or a newer one that has closed. */
  connectionId?: bigint;
  closedConnectionId?: bigint;
  hasObservedWeight: boolean;
}

interface ClientServerLocalServerInfo {
  readonly endpoint: string;
  readonly bindEndpoint: string;
  readonly boundPort: number;
  readonly family: 'ipv4' | 'ipv6' | 'other';
  readonly bindIsLoopbackOrWildcard: boolean;
}

export interface ClientServerClientChannel {
  readonly channelName: string;
  readonly dealer: ZLinkBackendDealerSocket;
  monitor?: ZLinkBackendSocketMonitor;
  closing: boolean;
  unexpectedDrainScheduled: boolean;
  readonly manualEndpoints: Set<string>;
  readonly automaticDescriptors: Map<string, ZLinkClientServerServerDescriptor>;
  readonly automaticEndpointsAwaitingDisconnect: Map<string, bigint>;
  localServer?: ClientServerLocalServerInfo;
  readonly connectedEndpoints: Set<string>;
  readonly peersByEndpoint: Map<string, ClientServerEndpointPeerState>;
  readonly peersByRid: Map<string, { endpoint: string; state: ClientServerEndpointPeerState }>;
}

interface FanoutPublisherConnection {
  readonly channelName: string;
  readonly endpoint: string;
  readonly subscriber: ZLinkBackendSubscriberSocket;
  monitor?: ZLinkBackendSocketMonitor;
  readonly callbacks: ZLinkFanoutConnectionCallbacks;
  readonly physicalConnectionId: symbol;
  transportReady: boolean;
  ready: boolean;
  /** On the read clock, which stands still while the receiver waits for a permit. */
  deadlineAt?: number;
  readonly readClock: ServiceReadClock;
}

export class ZLinkChannelSocketRegistry {
  [inspectRuntime]() {
    return Object.freeze({
      clientServerClients: this.clientServerClients.size,
      fanoutConnections: this.fanoutConnections.size
    });
  }

  private readonly clientServerClients = new Map<string, ClientServerClientChannel>();
  private readonly manualClientServerOwners = new Set<object>();
  private readonly channelRouters = new Map<string, ZLinkBackendRouterSocket>();
  private readonly publishers = new Map<string, ZLinkBackendPublisherSocket>();
  private readonly routeRouters = new Map<string, ZLinkBackendRouterSocket>();
  private readonly routeMembers = new ZLinkRouteMemberSnapshot();
  private readonly clientServerIdentities = new Map<
    string,
    {
      readonly serverRid: string;
      readonly lifecycleGeneration: bigint;
    }
  >();
  private readonly fanoutDiscovery = new ServiceDiscoveryRegistry();
  private readonly clientServerServerDescriptors = new Map<
    string,
    ZLinkClientServerServerDescriptor
  >();
  private readonly clientServerPublicWeights = new Map<string, number>();
  private clientServerServersFenced = false;
  private clientServerServersDraining = false;
  private clientServerServersStopped = false;
  private readonly routeMeshPublicWeights = new Map<string, number>();
  private readonly channelRouterMonitors = new Map<string, ZLinkBackendSocketMonitor>();
  private readonly clientServerPeerAddresses = new Map<
    string,
    Map<string, { remoteAddr: string; connectionId?: bigint }>
  >();
  private readonly disposal = new RuntimeDisposal();
  private readonly ownedResources = new Set<
    | ZLinkBackendSocketMonitor
    | ZLinkBackendReadablePoller
    | ZLinkBackendDealerSocket
    | ZLinkBackendSubscriberSocket
  >();
  private readonly fanoutConnections = new Map<string, FanoutPublisherConnection>();
  private readonly fanoutPublisherNextBeacon = new Map<string, number>();
  private maintenanceTimer?: NodeJS.Timeout;
  private readonly clientServerMonitorHandlers = new Map<
    string,
    Set<(event?: ZLinkBackendSocketMonitorEvent) => void>
  >();
  private readonly fanoutMonitorHandlers = new Map<
    string,
    Set<(event: ZLinkBackendSocketMonitorEvent) => void>
  >();
  private readonly fanoutTopologyHandlers = new Map<string, Set<() => void>>();

  private readonly listenerRecords: ZLinkListenerRecords;

  constructor(
    private readonly registration: ZLinkFrameworkRegistration,
    private readonly adapter: ZLinkChannelBackendAdapter,
    private readonly context: ZLinkBackendContext,
    private readonly monitoringAdapter?: ZLinkMonitoringBackendAdapter,
    private readonly oneWayFailureSink?: (error: unknown) => void,
    private readonly applicationJobQueue?: ApplicationJobQueue,
    listenerRecords?: ZLinkListenerRecords
  ) {
    this.listenerRecords = listenerRecords ?? new ZLinkListenerRecords();
  }

  dispose(listenerLingerDeadline?: {
    readonly wallTime: Date;
    readonly signal: AbortSignal;
  }): Promise<void> {
    return this.disposal.run(() => this.disposeCore(listenerLingerDeadline));
  }

  private async disposeCore(listenerLingerDeadline?: {
    readonly wallTime: Date;
    readonly signal: AbortSignal;
  }): Promise<void> {
    for (const owner of this.manualClientServerOwners) {
      detachEndpointConnections(owner);
    }
    this.manualClientServerOwners.clear();
    for (const client of this.clientServerClients.values()) {
      client.closing = true;
    }
    const listenerLingerMs = computeRemainingLingerMs(listenerLingerDeadline);
    for (const router of this.channelRouters.values()) {
      try {
        router.lingerMs = listenerLingerMs;
      } catch {
        // Ignore sockets that do not expose lingerMs or are already closed.
      }
    }
    const sockets = [
      ...[...this.clientServerClients.values()].map((value) => value.dealer),
      ...[...this.fanoutConnections.values()].map((value) => value.subscriber),
      ...this.channelRouters.values(),
      ...this.publishers.values(),
      ...this.routeRouters.values()
    ];
    for (const socket of new Set<ZLinkBackendRouterSocket>([
      ...this.channelRouters.values(),
      ...this.routeRouters.values()
    ]))
      this.unregisterReceiveFlowSocket(socket);
    this.clientServerServerDescriptors.clear();
    this.clientServerPublicWeights.clear();
    this.clientServerServersDraining = true;
    this.clientServerServersStopped = true;
    this.routeMeshPublicWeights.clear();
    this.channelRouterMonitors.clear();
    for (const addresses of this.clientServerPeerAddresses.values()) addresses.clear();
    this.clientServerPeerAddresses.clear();
    this.clientServerMonitorHandlers.clear();
    this.fanoutMonitorHandlers.clear();
    this.fanoutTopologyHandlers.clear();
    this.fanoutPublisherNextBeacon.clear();
    if (this.maintenanceTimer !== undefined) {
      clearInterval(this.maintenanceTimer);
      this.maintenanceTimer = undefined;
    }
    this.routeMembers.clear();
    const cleanup = await Promise.allSettled(
      [...new Set([...this.ownedResources, ...sockets])].map(async (resource) => {
        await resource.dispose();
        this.ownedResources.delete(resource as ZLinkBackendSocketMonitor);
        for (const [name, client] of this.clientServerClients) {
          if (client.dealer === resource) this.clientServerClients.delete(name);
          if (client.monitor === resource) client.monitor = undefined;
        }
        for (const owners of [this.channelRouters, this.publishers, this.routeRouters]) {
          for (const [name, owned] of owners) if (owned === resource) owners.delete(name);
        }
        for (const [name, owned] of this.fanoutConnections) {
          if (owned.subscriber === resource) this.fanoutConnections.delete(name);
          if (owned.monitor === resource) owned.monitor = undefined;
        }
      })
    );
    const errors = cleanup
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map((result) => result.reason);
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Channel socket cleanup failed.');
  }

  /**
   * Returns (creating lazily if needed) the single DEALER socket channel for
   * a ClientServer client role.
   */
  clientServerClientChannel(channelName: string): ClientServerClientChannel {
    if (this.disposal.started) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        `Channel '${channelName}' client is shutting down.`
      );
    }
    const existing = this.clientServerClients.get(channelName);
    if (existing !== undefined) {
      return existing;
    }

    const channel = this.registration.channels.get(channelName);
    const clientConfig = channel?.client;
    if (clientConfig === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidConfiguration,
        `Channel client role '${channelName}' is not configured.`
      );
    }

    const dealer = this.adapter.createDealerSocket(this.context);
    const clientChannel: ClientServerClientChannel = {
      channelName,
      dealer,
      closing: false,
      unexpectedDrainScheduled: false,
      manualEndpoints: new Set(),
      automaticDescriptors: new Map(),
      automaticEndpointsAwaitingDisconnect: new Map(),
      connectedEndpoints: new Set(),
      peersByEndpoint: new Map(),
      peersByRid: new Map()
    };
    this.ownedResources.add(dealer);
    const created: (ZLinkBackendDealerSocket | ZLinkBackendSocketMonitor)[] = [dealer];
    try {
      dealer.setChannelName(channelName);
      dealer.setRoutingId(
        channel?.routingId !== undefined && channel.routingId.length > 0
          ? deriveRoutingId(channel.routingId, 'dealer')
          : `cs-client-${randomUUID()}`
      );
      dealer.immediate = true;
      dealer.lingerMs = 0;
      applyClientServerTcpLiveness(dealer);
      applySocketConfig(dealer, clientConfig);

      if (this.monitoringAdapter !== undefined) {
        const monitor = this.monitoringAdapter.openSocketMonitor(dealer);
        clientChannel.monitor = monitor;
        created.push(monitor);
        this.ownedResources.add(monitor);
        monitor.onEvent((event) => this.handleClientDealerMonitorEvent(clientChannel, event));
        this.ensureMaintenanceTimer();
      }

      dealer.setEventLoopHandler?.((receiveReady, connectReady) => {
        if (connectReady) {
          try {
            this.readClientConnectionAttempts(clientChannel);
          } catch (error) {
            this.oneWayFailureSink?.(error);
          }
          this.notifyClientServerTopology(channelName);
        }
        if (receiveReady) {
          this.drainUnexpectedClientDealerReceives(clientChannel);
        }
      });

      this.clientServerClients.set(channelName, clientChannel);
      return clientChannel;
    } catch (error) {
      this.clientServerClients.delete(channelName);
      void Promise.allSettled(
        created.map(async (resource) => {
          await resource.dispose();
          this.ownedResources.delete(resource);
        })
      ).then((results) => {
        for (const result of results)
          if (result.status === 'rejected') this.oneWayFailureSink?.(result.reason);
      });
      throw error;
    }
  }

  clientDealer(channelName: string): ZLinkBackendDealerSocket {
    return this.clientServerClientChannel(channelName).dealer;
  }

  clientDealerForOutbound(channelName: string): ZLinkBackendDealerSocket {
    if (this.disposal.started) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        `Channel '${channelName}' client is shutting down.`
      );
    }
    const channel = this.clientServerClientChannel(channelName);
    if (channel.closing) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        `Channel '${channelName}' client is shutting down.`
      );
    }
    return channel.dealer;
  }

  channelRouter(channelName: string): ZLinkBackendRouterSocket {
    if (this.disposal.started) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        `Channel '${channelName}' server is shutting down.`
      );
    }
    const existing = this.channelRouters.get(channelName);
    if (existing !== undefined) {
      return existing;
    }

    const channel = this.registration.channels.get(channelName);
    if (channel?.server === undefined) {
      throw new ZLinkConfigurationException(`Channel server '${channelName}' is not registered.`);
    }
    if (channel.server.bind === undefined) {
      throw new ZLinkConfigurationException(
        `Channel server '${channelName}' does not define a bind endpoint.`
      );
    }

    const router = this.adapter.createRouterSocket(this.context);
    this.channelRouters.set(channelName, router);
    this.registerReceiveFlowSocket(router);
    router.setChannelName(channelName);
    const identity = this.clientServerIdentities.get(channelName) ?? {
      serverRid: channel.server.routingId ?? `${channel.routingIdPrefix ?? 'cs'}-${randomUUID()}`,
      lifecycleGeneration: newLifecycleGeneration()
    };
    this.clientServerIdentities.set(channelName, identity);
    router.setRoutingId(identity.serverRid);
    // A Client that switches endpoints reconnects with the same RID before this ROUTER has
    // closed the old connection. Without handover the ROUTER closes the new connection and
    // the requests the Client already sent on it fail.
    router.handover = true;
    // Replies are the only sends here that would wait for room, and they must not stop the event loop.
    router.sendTimeout = 0;
    const publicWeight = channel.server.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
    this.clientServerPublicWeights.set(channelName, publicWeight);
    router.peerWeight = this.isClientServerServerAcceptingWork(channelName) ? publicWeight : 0;
    applyClientServerTcpLiveness(router);
    applySocketConfig(router, channel.server);
    router.bind(channel.server.bind);
    if (this.monitoringAdapter !== undefined) {
      const monitor = this.monitoringAdapter.openSocketMonitor(router);
      this.channelRouterMonitors.set(channelName, monitor);
      this.ownedResources.add(monitor);
      this.ensureMaintenanceTimer();
      monitor.onEvent((event) => {
        if (event.routingId === undefined) return;
        const routingId = String(event.routingId);
        if (event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady) {
          // Without the edge this is only a ready count, sent again when any connection ends.
          if (!event.readyEdge) return;
          let addresses = this.clientServerPeerAddresses.get(channelName);
          if (addresses === undefined) {
            addresses = new Map();
            this.clientServerPeerAddresses.set(channelName, addresses);
          }
          const previous = addresses.get(routingId);
          const remoteAddr =
            event.remoteAddr.length > 0 ? event.remoteAddr : (previous?.remoteAddr ?? '');
          addresses.set(routingId, {
            remoteAddr,
            connectionId: event.connectionId ?? previous?.connectionId
          });
          return;
        }
        if (
          event.nativeEvent !== ZLinkSocketNativeEventType.Disconnected &&
          event.nativeEvent !== ZLinkSocketNativeEventType.Closed &&
          event.nativeEvent !== ZLinkSocketNativeEventType.HandshakeFailedNoDetail &&
          event.nativeEvent !== ZLinkSocketNativeEventType.HandshakeFailedProtocol &&
          event.nativeEvent !== ZLinkSocketNativeEventType.HandshakeFailedAuth
        )
          return;
        const addresses = this.clientServerPeerAddresses.get(channelName);
        const current = addresses?.get(routingId);
        if (
          current !== undefined &&
          (event.connectionId === undefined ||
            current.connectionId === undefined ||
            current.connectionId === event.connectionId)
        ) {
          addresses!.delete(routingId);
        }
      });
    }
    const endpoint = advertisedEndpoint(
      router.lastEndpoint ?? channel.server.bind,
      channel.server.advertiseHost
    );
    this.recordListener('clientServer', channelName, endpoint);
    if (!this.clientServerServerDescriptors.has(channelName)) {
      this.clientServerServerDescriptors.set(channelName, {
        channelName,
        serverRid: identity.serverRid,
        lifecycleGeneration: identity.lifecycleGeneration,
        descriptorRevision: 1n,
        endpoint,
        weight: publicWeight,
        state: ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'default',
        ownerId: 'manual',
        leaseGeneration: 1n,
        updatedAt: new Date()
      });
    }
    return router;
  }

  clientServerServerIdentity(channelName: string): ZLinkClientServerServerSocketIdentity {
    this.channelRouter(channelName);
    const identity = this.clientServerIdentities.get(channelName);
    const endpoint = this.listenerRecords.endpoint('clientServer', channelName);
    if (identity === undefined || endpoint === undefined) {
      throw new ZLinkConfigurationException(`Channel server '${channelName}' is not registered.`);
    }
    return { ...identity, endpoint };
  }

  fanoutPublisherEndpoint(channelName: string): string | undefined {
    return this.listenerRecords.endpoint('fanout', channelName);
  }

  private recordListener(kind: 'clientServer' | 'fanout', name: string, endpoint: string): void {
    this.listenerRecords.record(kind, name, endpoint);
  }

  clientServerServerSocket(channelName: string): ZLinkBackendRouterSocket {
    return this.channelRouter(channelName);
  }

  clientServerServerWeight(channelName: string): number {
    this.channelRouter(channelName);
    return this.clientServerPublicWeights.get(channelName) ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
  }

  setClientServerServerWeight(channelName: string, weight: number): void {
    requirePublicWeight(weight);
    const router = this.channelRouter(channelName);
    this.clientServerPublicWeights.set(channelName, weight);
    router.peerWeight = this.isClientServerServerAcceptingWork(channelName) ? weight : 0;
    const descriptor = this.clientServerServerDescriptors.get(channelName);
    if (descriptor !== undefined) {
      this.clientServerServerDescriptors.set(channelName, { ...descriptor, weight });
    }
    this.notifyClientServerTopology(channelName);
  }

  setClientServerServersFenced(fenced: boolean): void {
    if (this.clientServerServersFenced === fenced) return;
    this.clientServerServersFenced = fenced;
    for (const [channelName, router] of this.channelRouters) {
      const publicWeight =
        this.clientServerPublicWeights.get(channelName) ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
      try {
        router.peerWeight = this.isClientServerServerAcceptingWork(channelName) ? publicWeight : 0;
      } catch {
        // Ignore already-closed router sockets during concurrent teardown.
      }
      this.notifyClientServerTopology(channelName);
    }
  }

  beginClientServerServersDrain(): void {
    if (this.clientServerServersDraining) return;
    this.clientServerServersDraining = true;
    for (const [channelName, router] of this.channelRouters) {
      try {
        router.peerWeight = 0;
      } catch {
        // Ignore already-closed router sockets during concurrent teardown.
      }
      this.notifyClientServerTopology(channelName);
    }
  }

  markClientServerServersStopped(): void {
    this.clientServerServersDraining = true;
    this.clientServerServersStopped = true;
    for (const [channelName, router] of this.channelRouters) {
      try {
        router.peerWeight = 0;
      } catch {
        // Ignore already-closed router sockets during concurrent teardown.
      }
      this.notifyClientServerTopology(channelName);
    }
  }

  isClientServerServerAcceptingWork(_channelName: string): boolean {
    return (
      !this.clientServerServersFenced &&
      !this.clientServerServersDraining &&
      !this.clientServerServersStopped
    );
  }

  clientServerServerRejectionKind(): ZLinkFrameworkErrorKind {
    return this.clientServerServersStopped
      ? ZLinkFrameworkErrorKind.ShuttingDown
      : ZLinkFrameworkErrorKind.Rejected;
  }

  startManualClientServerConnections(): void {
    for (const [channelName, channel] of this.registration.channels) {
      const clientConfig = channel.client;
      if (clientConfig === undefined) continue;
      const clientChannel = this.clientServerClientChannel(channelName);
      const endpoints = clientConfig.manualConnections ?? [];
      this.manualClientServerOwners.add(clientConfig);
      attachEndpointConnections(clientConfig, {
        connect: (endpoint) => {
          if (clientChannel.closing) return;
          const normalized = normalizeEndpoint(endpoint);
          const hadEndpoint = clientChannel.manualEndpoints.has(normalized);
          clientChannel.manualEndpoints.add(normalized);
          try {
            this.reconcileClientServerEndpoints(clientChannel, { throwOnConnectError: true });
          } catch (error) {
            if (!hadEndpoint) {
              clientChannel.manualEndpoints.delete(normalized);
              this.reconcileClientServerEndpoints(clientChannel, { throwOnConnectError: false });
            }
            throw error;
          }
        },
        disconnect: (endpoint) => {
          if (clientChannel.closing) return;
          const removedEndpoint = normalizeEndpoint(endpoint);
          clientChannel.manualEndpoints.delete(removedEndpoint);
          this.reconcileClientServerEndpoints(clientChannel, {
            throwOnConnectError: false,
            removedManualEndpoint: removedEndpoint
          });
        }
      });
      if (endpoints.length > 0) {
        const added: string[] = [];
        for (const endpoint of endpoints) {
          const normalized = normalizeEndpoint(endpoint);
          if (!clientChannel.manualEndpoints.has(normalized)) {
            clientChannel.manualEndpoints.add(normalized);
            added.push(normalized);
          }
        }
        try {
          this.reconcileClientServerEndpoints(clientChannel, { throwOnConnectError: true });
        } catch (error) {
          for (const normalized of added) {
            if (!clientChannel.connectedEndpoints.has(normalized)) {
              clientChannel.manualEndpoints.delete(normalized);
            }
          }
          throw error;
        }
      }
    }
  }

  startLocalClientServerConnections(): void {
    for (const [channelName, channel] of this.registration.channels) {
      if (channel.client === undefined || channel.server === undefined) continue;
      const router = this.channelRouter(channelName);
      const identity = this.clientServerServerIdentity(channelName);
      const clientChannel = this.clientServerClientChannel(channelName);
      const bindEndpoint = normalizeEndpoint(
        router.lastEndpoint ?? channel.server.bind ?? identity.endpoint
      );
      const parsedBind = parseTcpEndpoint(bindEndpoint);
      clientChannel.localServer = {
        endpoint: normalizeEndpoint(identity.endpoint),
        bindEndpoint,
        boundPort: parsedBind?.port ?? 0,
        family: parsedBind?.family ?? 'other',
        bindIsLoopbackOrWildcard: parsedBind?.isLoopbackOrWildcard ?? false
      };
      // If manual endpoints are also configured, defer until manual endpoints are registered
      // or reconcile immediately (reconcileClientServerEndpoints handles dedup on both calls).
      if ((channel.client.manualConnections?.length ?? 0) === 0) {
        this.reconcileClientServerEndpoints(clientChannel, { throwOnConnectError: true });
      }
    }
  }

  replaceAutomaticClientServerDescriptors(
    channelName: string,
    descriptors: readonly ZLinkClientServerServerDescriptor[],
    onError?: (error: unknown) => void
  ): void {
    if (this.disposal.started) return;
    const channel = this.registration.channels.get(channelName);
    if (channel?.client === undefined) return;
    const clientChannel = this.clientServerClientChannel(channelName);
    if (clientChannel.closing) return;
    const nextEndpoints = new Set(
      descriptors.map((descriptor) => normalizeEndpoint(descriptor.endpoint))
    );
    for (const endpoint of clientChannel.automaticDescriptors.keys()) {
      if (!nextEndpoints.has(endpoint) && clientChannel.connectedEndpoints.has(endpoint)) {
        const peer = clientChannel.peersByEndpoint.get(endpoint);
        if (peer?.connectionId !== undefined) {
          clientChannel.automaticEndpointsAwaitingDisconnect.set(endpoint, peer.connectionId);
        }
      }
    }
    for (const endpoint of nextEndpoints) {
      clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
    }
    clientChannel.automaticDescriptors.clear();
    for (const descriptor of descriptors) {
      const normalized = normalizeEndpoint(descriptor.endpoint);
      clientChannel.automaticDescriptors.set(normalized, descriptor);
    }
    this.reconcileClientServerEndpoints(clientChannel, {
      throwOnConnectError: false,
      onError
    });
  }

  clearAutomaticClientServerDescriptors(channelName: string): void {
    const clientChannel = this.clientServerClients.get(channelName);
    if (clientChannel === undefined) return;
    clientChannel.automaticDescriptors.clear();
    if (!clientChannel.closing) {
      this.reconcileClientServerEndpoints(clientChannel, {
        throwOnConnectError: false,
        disconnectRemovedEndpoints: true
      });
    } else {
      clientChannel.automaticEndpointsAwaitingDisconnect.clear();
    }
  }

  clientServerAutomaticDescriptors(
    channelName: string
  ): readonly ZLinkClientServerServerDescriptor[] {
    const clientChannel = this.clientServerClients.get(channelName);
    if (clientChannel === undefined) return [];
    return [...clientChannel.automaticDescriptors.values()];
  }

  private reconcileClientServerEndpoints(
    clientChannel: ClientServerClientChannel,
    options: {
      readonly throwOnConnectError: boolean;
      readonly onError?: (error: unknown) => void;
      readonly removedManualEndpoint?: string;
      readonly disconnectRemovedEndpoints?: boolean;
    }
  ): void {
    const desired = new Set<string>();
    const localServer = clientChannel.localServer;
    let localServerCanonicalManual: string | undefined;
    for (const endpoint of clientChannel.manualEndpoints) {
      if (localServer !== undefined && matchesLocalServerLoopback(localServer, endpoint)) {
        // Spec 03-client-server-channel.ko.md §3.1: multiple manual loopback aliases
        // pointing to the same-process Server collapse to one connection using the
        // first-registered manual address.
        if (localServerCanonicalManual !== undefined) continue;
        localServerCanonicalManual = endpoint;
      }
      desired.add(endpoint);
    }
    for (const endpoint of clientChannel.automaticDescriptors.keys()) {
      if (
        localServer !== undefined &&
        localServerCanonicalManual !== undefined &&
        (endpoint === localServer.endpoint || matchesLocalServerLoopback(localServer, endpoint))
      ) {
        continue;
      }
      desired.add(endpoint);
    }
    if (localServer !== undefined && localServerCanonicalManual === undefined) {
      desired.add(localServer.endpoint);
    }

    let changed = false;
    // Disconnect removed endpoints before connecting replacements so a dynamic
    // manual alias for a same-process Server never creates two concurrent links.
    for (const endpoint of [...clientChannel.connectedEndpoints]) {
      if (desired.has(endpoint)) {
        clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
        continue;
      }
      const peer = clientChannel.peersByEndpoint.get(endpoint);
      const retiringConnectionId = clientChannel.automaticEndpointsAwaitingDisconnect.get(endpoint);
      if (
        options.disconnectRemovedEndpoints !== true &&
        endpoint !== options.removedManualEndpoint &&
        retiringConnectionId !== undefined &&
        peer?.connectionId === retiringConnectionId &&
        !(localServer !== undefined && matchesLocalServerLoopback(localServer, endpoint)) &&
        peer.hasObservedWeight === true &&
        peer.weight === 0
      ) {
        continue;
      }
      clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
      try {
        clientChannel.dealer.disconnect(endpoint);
      } catch {
        // Ignore already-disconnected endpoints during reconciliation.
      }
      clientChannel.connectedEndpoints.delete(endpoint);
      const removedPeer = clientChannel.peersByEndpoint.get(endpoint);
      if (removedPeer?.routingId !== undefined) {
        const byRid = clientChannel.peersByRid.get(removedPeer.routingId);
        if (byRid?.endpoint === endpoint) {
          clientChannel.peersByRid.delete(removedPeer.routingId);
        }
      }
      clientChannel.peersByEndpoint.delete(endpoint);
      changed = true;
    }
    for (const endpoint of desired) {
      if (clientChannel.connectedEndpoints.has(endpoint)) continue;
      try {
        clientChannel.dealer.connect(endpoint);
        clientChannel.connectedEndpoints.add(endpoint);
        changed = true;
      } catch (error) {
        if (options.throwOnConnectError) throw error;
        (options.onError ?? this.oneWayFailureSink)?.(error);
      }
    }
    if (options.disconnectRemovedEndpoints === true) {
      clientChannel.automaticEndpointsAwaitingDisconnect.clear();
    }
    if (changed) {
      this.notifyClientServerTopology(clientChannel.channelName);
    }
  }

  private handleClientDealerMonitorEvent(
    clientChannel: ClientServerClientChannel,
    event: ZLinkBackendSocketMonitorEvent
  ): void {
    if (clientChannel.closing) return;
    for (const handler of this.clientServerMonitorHandlers.get(clientChannel.channelName) ?? []) {
      try {
        handler(event);
      } catch (error) {
        this.oneWayFailureSink?.(error);
      }
    }
    const rawEndpoint = event.remoteAddr;
    const normalizedEndpoint = rawEndpoint.length > 0 ? normalizeEndpoint(rawEndpoint) : '';
    const endpoint =
      normalizedEndpoint.length > 0
        ? (resolveConnectedMonitorEndpoint(clientChannel.connectedEndpoints, normalizedEndpoint) ??
          '')
        : '';
    const routingId = formatMonitorRoutingId(event.routingId);

    // Ignore late monitor events for endpoints already removed from the connected set.
    if (normalizedEndpoint.length > 0) {
      if (endpoint.length === 0) return;
    } else if (routingId !== undefined) {
      const byRid = clientChannel.peersByRid.get(routingId);
      if (byRid === undefined || !clientChannel.connectedEndpoints.has(byRid.endpoint)) return;
    }

    if (event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady) {
      if (!event.readyEdge && event.value === 0n) return;
      if (endpoint.length === 0) return;
      let peer = clientChannel.peersByEndpoint.get(endpoint);
      if (peer === undefined) {
        peer = {
          weight: ZLINK_DEFAULT_PUBLIC_WEIGHT,
          hasObservedWeight: false
        };
        clientChannel.peersByEndpoint.set(endpoint, peer);
      } else {
        if (isStalePeerConnectionId(peer, event.connectionId)) {
          return;
        }
        const retiringConnectionId =
          clientChannel.automaticEndpointsAwaitingDisconnect.get(endpoint);
        if (retiringConnectionId !== undefined && event.connectionId !== retiringConnectionId) {
          clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
        }
        if (
          peer.connectionId !== undefined &&
          event.connectionId !== undefined &&
          event.connectionId > peer.connectionId
        ) {
          peer.hasObservedWeight = false;
          peer.weight = ZLINK_DEFAULT_PUBLIC_WEIGHT;
        }
      }
      recordPeerIdentity(clientChannel, endpoint, peer, routingId, event.connectionId);
      if (!peer.hasObservedWeight) {
        peer.weight = ZLINK_DEFAULT_PUBLIC_WEIGHT;
      }
      this.notifyClientServerTopology(clientChannel.channelName);
      return;
    }

    if (event.nativeEvent === ZLinkSocketNativeEventType.PeerAdmissionChanged) {
      const weight = Number(event.value);
      let peer = findEventPeer(clientChannel, endpoint, routingId);
      if (peer === undefined && endpoint.length > 0) {
        peer = { weight, hasObservedWeight: true };
        clientChannel.peersByEndpoint.set(endpoint, peer);
      }
      if (peer !== undefined) {
        // Core DEALER xattach_pipe replays peer weight before ConnectionReady, so a
        // reconnected server emits PeerAdmissionChanged with a newer connectionId > old.
        // Fence strictly older or already-closed connectionIds, and accept newer ones.
        if (isStalePeerConnectionId(peer, event.connectionId)) {
          return;
        }
        const retiringConnectionId =
          clientChannel.automaticEndpointsAwaitingDisconnect.get(endpoint);
        if (retiringConnectionId !== undefined && event.connectionId !== retiringConnectionId) {
          clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
        }
        // The replayed weight carries the RID of the new connection, so both move together.
        recordPeerIdentity(clientChannel, endpoint, peer, routingId, event.connectionId);
        peer.weight = weight;
        peer.hasObservedWeight = true;
      }
      this.notifyClientServerTopology(clientChannel.channelName);
      return;
    }

    if (
      event.nativeEvent === ZLinkSocketNativeEventType.Disconnected ||
      event.nativeEvent === ZLinkSocketNativeEventType.Closed ||
      event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedNoDetail ||
      event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedProtocol ||
      event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedAuth
    ) {
      const retiringConnectionId = clientChannel.automaticEndpointsAwaitingDisconnect.get(endpoint);
      if (
        retiringConnectionId !== undefined &&
        (event.connectionId === undefined || event.connectionId >= retiringConnectionId)
      ) {
        clientChannel.automaticEndpointsAwaitingDisconnect.delete(endpoint);
      }
      const peer = findEventPeer(clientChannel, endpoint, routingId);
      if (peer !== undefined) {
        if (
          event.connectionId !== undefined &&
          (peer.closedConnectionId === undefined || event.connectionId > peer.closedConnectionId)
        ) {
          peer.closedConnectionId = event.connectionId;
        }
        if (
          event.connectionId === undefined ||
          peer.connectionId === undefined ||
          event.connectionId >= peer.connectionId
        ) {
          if (event.connectionId !== undefined) {
            peer.connectionId = event.connectionId;
          }
          peer.hasObservedWeight = false;
          peer.weight = ZLINK_DEFAULT_PUBLIC_WEIGHT;
          this.notifyClientServerTopology(clientChannel.channelName);
        }
      }
    }
  }

  private drainUnexpectedClientDealerReceives(clientChannel: ClientServerClientChannel): void {
    if (isClientChannelClosing(clientChannel)) return;
    let drained = 0;
    while (drained < CLIENT_DEALER_UNEXPECTED_RECV_BATCH_LIMIT) {
      if (isClientChannelClosing(clientChannel)) return;
      let received: { close(): void } | undefined;
      try {
        received = clientChannel.dealer.recv(1);
      } catch {
        return;
      }
      if (received === undefined) return;
      drained += 1;
      try {
        received.close();
      } finally {
        this.oneWayFailureSink?.(
          new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ProtocolError,
            `ClientServer client '${clientChannel.channelName}' received an unexpected non-reply message.`
          )
        );
      }
    }
    // Cap each drain turn so continuous unsolicited messages from one Server
    // never starve PollCompletion / request replies on the event loop.
    if (!isClientChannelClosing(clientChannel) && !clientChannel.unexpectedDrainScheduled) {
      clientChannel.unexpectedDrainScheduled = true;
      setImmediate(() => {
        clientChannel.unexpectedDrainScheduled = false;
        this.drainUnexpectedClientDealerReceives(clientChannel);
      });
    }
  }

  clientServerMonitoringSource(channelName: string): ZLinkBackendSocketMonitor & {
    onChange(handler: () => void): void;
  } {
    const channel = this.registration.channels.get(channelName);
    if (channel?.client === undefined && channel?.server === undefined) {
      throw new ZLinkConfigurationException(
        `ClientServer channel '${channelName}' is not registered.`
      );
    }
    let disposed = false;
    let handler: ((event?: ZLinkBackendSocketMonitorEvent) => void) | undefined;
    const register = (next: (event?: ZLinkBackendSocketMonitorEvent) => void): void => {
      if (disposed) return;
      if (handler !== undefined) {
        this.clientServerMonitorHandlers.get(channelName)?.delete(handler);
      }
      handler = next;
      let handlers = this.clientServerMonitorHandlers.get(channelName);
      if (handlers === undefined) {
        handlers = new Set();
        this.clientServerMonitorHandlers.set(channelName, handlers);
      }
      handlers.add(next);
      this.ensureMaintenanceTimer();
    };
    return {
      nativeInstance: {},
      onEvent: (next) => {
        register((event) => {
          if (event !== undefined) next(event);
        });
      },
      onChange: (next) => {
        register((event) => {
          if (event === undefined) next();
        });
      },
      drain: () => {
        drainMonitor(this.clientServerClients.get(channelName)?.monitor);
        return 0;
      },
      dispose: async () => {
        disposed = true;
        if (handler !== undefined) {
          const handlers = this.clientServerMonitorHandlers.get(channelName);
          handlers?.delete(handler);
          if (handlers?.size === 0) this.clientServerMonitorHandlers.delete(channelName);
        }
      }
    };
  }

  clientServerActiveTargets(channelName: string): readonly ClientServerTargetProjection[] {
    const channel = this.registration.channels.get(channelName);
    const clientChannel = this.clientServerClients.get(channelName);
    if (channel?.client !== undefined) {
      if (clientChannel === undefined) return [];
      const attempts = this.readClientConnectionAttempts(clientChannel);
      const attemptStates = new Map<string, number>();
      for (const attempt of attempts) {
        attemptStates.set(normalizeEndpoint(attempt.endpoint), attempt.state);
      }
      const byRid = new Map<string, ClientServerTargetProjection>();
      const endpoints = new Set<string>([
        ...clientChannel.connectedEndpoints,
        ...clientChannel.automaticDescriptors.keys()
      ]);
      for (const endpoint of endpoints) {
        const peer = clientChannel.peersByEndpoint.get(endpoint);
        const autoDesc = clientChannel.automaticDescriptors.get(endpoint);
        const rid =
          peer?.routingId ??
          (autoDesc !== undefined ? formatMonitorRoutingId(autoDesc.serverRid) : undefined);
        // Spec 01-runtime-monitoring.ko.md:277-278: never include a manual target
        // whose RID has never been observed; never place an endpoint in nodeRid.
        if (rid === undefined || rid.length === 0) continue;

        // Spec 05-transport-liveness.ko.md §5: ready means Core finished connecting this
        // endpoint. Core keeps that answer per connect registration, so a late event of a
        // removed endpoint cannot change it. The row has no RID: until an event of the
        // current connection names the Server, the RID may be that of a stopped Server.
        const attemptState = attemptStates.get(endpoint);
        const ready =
          attemptState === CONNECTION_ATTEMPT_STATE_CONNECTED &&
          peer !== undefined &&
          describesOpenConnection(peer);
        let state: ClientServerTargetProjection['state'];
        if (
          autoDesc !== undefined &&
          (autoDesc.state === ZLinkFrameworkRuntimeState.Draining ||
            autoDesc.state === ZLinkFrameworkRuntimeState.Relocating ||
            autoDesc.state === ZLinkFrameworkRuntimeState.Relocated)
        ) {
          state = 'retiring';
        } else if (ready) {
          state = 'serving';
        } else {
          state =
            attemptState === CONNECTION_ATTEMPT_STATE_CONNECTING ||
            attemptState === CONNECTION_ATTEMPT_STATE_CONNECTED
              ? 'preparing'
              : 'disconnected';
        }

        const weight =
          peer?.hasObservedWeight === true
            ? peer.weight
            : ready
              ? ZLINK_DEFAULT_PUBLIC_WEIGHT
              : (autoDesc?.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT);

        const candidate: ClientServerTargetProjection = {
          serverRoutingId: rid,
          weight,
          state
        };
        const existing = byRid.get(rid);
        if (
          existing === undefined ||
          (existing.state !== 'serving' && candidate.state === 'serving')
        ) {
          byRid.set(rid, candidate);
        }
      }
      return [...byRid.values()].sort((left, right) =>
        left.serverRoutingId < right.serverRoutingId
          ? -1
          : left.serverRoutingId > right.serverRoutingId
            ? 1
            : 0
      );
    }

    // Server-only role: its own Server is the single target (spec 01-runtime-monitoring.ko.md:276).
    const local = this.clientServerServerDescriptors.get(channelName);
    if (local === undefined) return [];
    const effectiveWeight = this.isClientServerServerAcceptingWork(channelName)
      ? (this.clientServerPublicWeights.get(channelName) ?? local.weight)
      : 0;
    const state = this.clientServerServersStopped
      ? 'stopped'
      : this.clientServerServersDraining
        ? 'retiring'
        : discoveryAvailabilityForRuntimeState(local.state);
    return [
      {
        serverRoutingId: formatMonitorRoutingId(local.serverRid) ?? String(local.serverRid),
        weight: effectiveWeight,
        state
      }
    ];
  }

  fanoutActiveTargets(channelName: string) {
    return this.fanoutDiscovery.fanoutEndpoints(channelName);
  }

  admitFanoutPublisher(descriptor: ZLinkFanoutPublisherDescriptor, connectionId: string): boolean {
    const connection = this.fanoutConnections.get(connectionId);
    if (connection === undefined || !connection.ready) return false;
    const admitted = this.fanoutDiscovery.admitFanoutPublisher(
      {
        channelName: descriptor.channelName,
        publisherRoutingId: String(descriptor.publisherRid),
        lifecycleGeneration: descriptor.lifecycleGeneration,
        descriptorRevision: descriptor.descriptorRevision,
        advertisedEndpoint: descriptor.endpoint,
        state: discoveryAvailabilityForRuntimeState(descriptor.state)
      },
      fanoutDiscoveryConnectionId(connectionId)
    );
    this.notifyFanoutTopology(descriptor.channelName);
    return admitted;
  }

  removeFanoutPublisher(descriptor: ZLinkFanoutPublisherDescriptor, connectionId: string): boolean {
    const removed = this.fanoutDiscovery.removeFanoutPublisher(
      descriptor.channelName,
      String(descriptor.publisherRid),
      fanoutDiscoveryConnectionId(connectionId)
    );
    this.notifyFanoutTopology(descriptor.channelName);
    return removed;
  }

  setClientServerServerDescriptor(
    descriptor: ZLinkClientServerServerDescriptor | undefined,
    channelName: string
  ): void {
    if (descriptor === undefined) {
      this.clientServerServerDescriptors.delete(channelName);
    } else {
      this.clientServerServerDescriptors.set(channelName, descriptor);
    }
    this.notifyClientServerTopology(channelName);
  }

  private readClientConnectionAttempts(
    clientChannel: ClientServerClientChannel
  ): readonly ZLinkBackendConnectionAttempt[] {
    // The rows are read first: an event that Core queued before it connected again is then
    // applied before its row is judged, and cannot leave the old RID on the new connection.
    // An applied event notifies observers, who read newer rows here and clear Core's change
    // signal. The rows are therefore read again, so an older result never follows theirs.
    let attempts: readonly ZLinkBackendConnectionAttempt[];
    do {
      attempts = clientChannel.dealer.connectionAttemptsSnapshot();
    } while (drainMonitor(clientChannel.monitor) > 0);
    return attempts;
  }

  private notifyClientServerTopology(channelName: string): void {
    for (const handler of this.clientServerMonitorHandlers.get(channelName) ?? []) {
      try {
        handler();
      } catch (error) {
        this.oneWayFailureSink?.(error);
      }
    }
  }

  tickClientServerLiveness(nowMs = performance.now()): void {
    this.drainSocketMonitors();
    this.tickFanoutLiveness(nowMs);
  }

  openFanoutSubscriberConnection(
    channelName: string,
    connectionId: string,
    endpoint: string,
    callbacks: ZLinkFanoutConnectionCallbacks
  ): ZLinkBackendSubscriberSocket {
    if (this.fanoutConnections.has(connectionId)) {
      throw new ZLinkConfigurationException(`Fanout connection '${connectionId}' is already open.`);
    }
    if (this.monitoringAdapter === undefined) {
      throw new ZLinkConfigurationException(
        'Fanout subscriber connections require socket monitoring.'
      );
    }
    const channel = this.registration.channels.get(channelName);
    if (channel?.subscriber === undefined) {
      throw new ZLinkConfigurationException(
        `Fanout subscriber '${channelName}' is not registered.`
      );
    }
    const subscriber = this.adapter.createSubscriberSocket(this.context);
    const connection: FanoutPublisherConnection = {
      channelName,
      endpoint,
      subscriber,
      callbacks,
      physicalConnectionId: Symbol(connectionId),
      transportReady: false,
      ready: false,
      readClock: new ServiceReadClock()
    };
    this.ownedResources.add(subscriber);
    const created: (
      | ZLinkBackendSocketMonitor
      | ZLinkBackendReadablePoller
      | ZLinkBackendDealerSocket
      | ZLinkBackendSubscriberSocket
    )[] = [subscriber];
    try {
      this.fanoutConnections.set(connectionId, connection);
      subscriber.setChannelName(channelName);
      setFanoutSubscriptions(subscriber, channel.subscriptions);
      const monitor = this.monitoringAdapter.openSocketMonitor(subscriber);
      connection.monitor = monitor;
      created.push(monitor);
      this.ownedResources.add(monitor);
      this.ensureMaintenanceTimer();
      monitor.onEvent((event) => {
        if (this.fanoutConnections.get(connectionId) !== connection) return;
        for (const handler of this.fanoutMonitorHandlers.get(channelName) ?? []) {
          handler(event);
        }
        if (event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady) {
          connection.transportReady = true;
          return;
        }
        if (
          event.nativeEvent === ZLinkSocketNativeEventType.Disconnected ||
          event.nativeEvent === ZLinkSocketNativeEventType.Closed ||
          event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedNoDetail ||
          event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedProtocol ||
          event.nativeEvent === ZLinkSocketNativeEventType.HandshakeFailedAuth
        ) {
          connection.transportReady = false;
          connection.ready = false;
          connection.deadlineAt = undefined;
          callbacks.onTerminated('disconnect');
        }
      });
      subscriber.connect(endpoint);
      return subscriber;
    } catch (error) {
      this.fanoutConnections.delete(connectionId);
      void Promise.allSettled(
        created.map(async (resource) => {
          await resource.dispose();
          this.ownedResources.delete(resource);
        })
      ).then((results) => {
        for (const result of results)
          if (result.status === 'rejected') this.oneWayFailureSink?.(result.reason);
      });
      throw error;
    }
  }

  async closeFanoutSubscriberConnection(connectionId: string): Promise<void> {
    const connection = this.fanoutConnections.get(connectionId);
    if (connection === undefined) return;
    try {
      connection.subscriber.disconnect(connection.endpoint);
    } catch {
      // The socket close below releases an endpoint that is already disconnected.
    }
    const results = await Promise.allSettled([
      connection.monitor?.dispose(),
      (async () => {
        await connection.subscriber.dispose();
        this.ownedResources.delete(connection.subscriber);
      })()
    ]);
    const errors = results
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map((result) => result.reason);
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) {
      throw new AggregateError(errors, `Fanout connection '${connectionId}' cleanup failed.`);
    }
    this.fanoutConnections.delete(connectionId);
    if (connection.monitor !== undefined) this.ownedResources.delete(connection.monitor);
  }

  handleFanoutInbound(
    connectionId: string,
    topicMessage: {
      readonly topic: string;
      readonly parts: readonly { data(): Uint8Array }[];
    },
    source: ZLinkBackendSubscriberSocket,
    nowMs = performance.now()
  ): boolean {
    return this.handleFanoutInboundResult(connectionId, topicMessage, source, nowMs).consumed;
  }

  handleFanoutInboundResult(
    connectionId: string,
    topicMessage: {
      readonly topic: string;
      readonly parts: readonly { data(): Uint8Array }[];
    },
    source: ZLinkBackendSubscriberSocket,
    nowMs = performance.now()
  ): {
    readonly consumed: boolean;
    readonly decodedHeader?: ZLinkChannelEnvelopeHeader;
  } {
    const connection = this.fanoutConnections.get(connectionId);
    if (connection === undefined || connection.subscriber !== source) {
      return { consumed: true };
    }
    const classification = inspectFanoutInbound(topicMessage.topic, topicMessage.parts);
    if (classification.kind === 'protocolError') {
      connection.ready = false;
      connection.deadlineAt = undefined;
      connection.callbacks.onTerminated('protocol');
      return { consumed: true };
    }
    connection.deadlineAt = connection.readClock.readTimeMs(nowMs) + FANOUT_PEER_DEADLINE_MS;
    if (!connection.ready) {
      connection.ready = true;
      connection.callbacks.onReady();
    }
    return classification.kind === 'beacon'
      ? { consumed: true }
      : { consumed: false, decodedHeader: classification.header };
  }

  fanoutReadClock(connectionId: string): ServiceReadClock | undefined {
    return this.fanoutConnections.get(connectionId)?.readClock;
  }

  isFanoutConnectionReady(connectionId: string): boolean {
    return this.fanoutConnections.get(connectionId)?.ready === true;
  }

  fanoutMonitoringSource(channelName: string): ZLinkBackendSocketMonitor {
    if (this.registration.channels.get(channelName)?.subscriber === undefined) {
      throw new ZLinkConfigurationException(
        `Fanout subscriber '${channelName}' is not registered.`
      );
    }
    let handler: ((event: ZLinkBackendSocketMonitorEvent) => void) | undefined;
    let disposed = false;
    return {
      nativeInstance: {},
      onEvent: (next) => {
        if (disposed) return;
        if (handler !== undefined) {
          this.fanoutMonitorHandlers.get(channelName)?.delete(handler);
        }
        handler = next;
        let handlers = this.fanoutMonitorHandlers.get(channelName);
        if (handlers === undefined) {
          handlers = new Set();
          this.fanoutMonitorHandlers.set(channelName, handlers);
        }
        handlers.add(next);
      },
      drain: () => 0,
      dispose: async () => {
        disposed = true;
        if (handler !== undefined) {
          this.fanoutMonitorHandlers.get(channelName)?.delete(handler);
        }
      }
    };
  }

  fanoutTopologyMonitoringSource(channelName: string): {
    onChange(handler: () => void): void;
    dispose(): Promise<void>;
  } {
    if (this.registration.channels.get(channelName)?.subscriber === undefined) {
      throw new ZLinkConfigurationException(
        `Fanout subscriber '${channelName}' is not registered.`
      );
    }
    let handler: (() => void) | undefined;
    let disposed = false;
    return {
      onChange: (next) => {
        if (disposed) return;
        if (handler !== undefined) {
          this.fanoutTopologyHandlers.get(channelName)?.delete(handler);
        }
        handler = next;
        let handlers = this.fanoutTopologyHandlers.get(channelName);
        if (handlers === undefined) {
          handlers = new Set();
          this.fanoutTopologyHandlers.set(channelName, handlers);
        }
        handlers.add(next);
      },
      dispose: async () => {
        disposed = true;
        if (handler !== undefined) {
          const handlers = this.fanoutTopologyHandlers.get(channelName);
          handlers?.delete(handler);
          if (handlers?.size === 0) this.fanoutTopologyHandlers.delete(channelName);
        }
      }
    };
  }

  notifyFanoutTopology(channelName: string): void {
    for (const handler of this.fanoutTopologyHandlers.get(channelName) ?? []) {
      try {
        handler();
      } catch {
        // Monitoring observers cannot change transport lifecycle results.
      }
    }
  }

  private tickFanoutLiveness(nowMs: number): void {
    for (const [channelName, publisher] of this.publishers) {
      const next = this.fanoutPublisherNextBeacon.get(channelName) ?? nowMs;
      if (nowMs < next) continue;
      this.fanoutPublisherNextBeacon.set(channelName, nowMs + FANOUT_BEACON_INTERVAL_MS);
      const payload = RuntimeMessage.from(FANOUT_LIVENESS_PAYLOAD);
      try {
        publisher.publish(FANOUT_LIVENESS_TOPIC, payload);
      } catch (error) {
        this.oneWayFailureSink?.(error);
      } finally {
        payload.close();
      }
    }
    for (const [connectionId, connection] of [...this.fanoutConnections]) {
      if (
        connection.deadlineAt === undefined ||
        nowMs < connection.readClock.monotonicMs(connection.deadlineAt)
      )
        continue;
      connection.ready = false;
      connection.deadlineAt = undefined;
      connection.callbacks.onTerminated('deadline');
      if (this.fanoutConnections.get(connectionId) === connection) {
        void this.closeFanoutSubscriberConnection(connectionId).catch((error) =>
          this.oneWayFailureSink?.(error)
        );
      }
    }
  }

  private ensureMaintenanceTimer(): void {
    if (this.maintenanceTimer !== undefined) return;
    this.maintenanceTimer = setInterval(
      () => this.tickClientServerLiveness(),
      MONITOR_DRAIN_TICK_MS
    );
    this.maintenanceTimer.unref();
  }

  drainClientServerRouterMonitor(channelName: string): void {
    drainMonitor(this.channelRouterMonitors.get(channelName));
  }

  clientServerPeerAddress(channelName: string, routingId: unknown): string | undefined {
    if (routingId === undefined || routingId === null) return undefined;
    const address = this.clientServerPeerAddresses
      .get(channelName)
      ?.get(String(routingId))?.remoteAddr;
    return address !== undefined && address.length > 0 ? address : undefined;
  }

  drainSocketMonitors(): void {
    for (const monitor of this.ownedResources) {
      if ('drain' in monitor) {
        try {
          monitor.drain();
        } catch (error) {
          this.oneWayFailureSink?.(error);
        }
      }
    }
  }

  publisher(channelName: string): ZLinkBackendPublisherSocket {
    const existing = this.publishers.get(channelName);
    if (existing !== undefined) {
      return existing;
    }

    const channel = this.registration.channels.get(channelName);
    if (channel?.publisher === undefined) {
      throw new ZLinkConfigurationException(
        `Channel publisher '${channelName}' is not registered.`
      );
    }
    if (channel.publisher.bind === undefined) {
      throw new ZLinkConfigurationException(
        `Channel publisher '${channelName}' does not define a bind endpoint.`
      );
    }

    const publisher = this.adapter.createPublisherSocket(this.context);
    this.publishers.set(channelName, publisher);
    publisher.setChannelName(channelName);
    applyFanoutPublisherSocketOptions(publisher, channel);
    publisher.bind(channel.publisher.bind);
    const endpoint = buildAdvertisedEndpoint(
      publisher.lastEndpoint ?? channel.publisher.bind,
      channel.publisher.advertiseHost
    );
    if (endpoint !== undefined && endpoint.length > 0) {
      this.recordListener('fanout', channelName, endpoint);
    }
    this.fanoutPublisherNextBeacon.set(channelName, performance.now() + FANOUT_BEACON_INTERVAL_MS);
    this.ensureMaintenanceTimer();
    return publisher;
  }

  routeRouter(routerChannelId: string): ZLinkBackendRouterSocket {
    const existing = this.routeRouters.get(routerChannelId);
    if (existing !== undefined) {
      return existing;
    }

    const routeChannel = this.registration.routeChannelOptions.get(routerChannelId);
    if (routeChannel === undefined) {
      throw new ZLinkConfigurationException(
        `Route channel '${routerChannelId}' is not registered.`
      );
    }
    const router = this.adapter.createRouterSocket(this.context);
    this.routeRouters.set(routerChannelId, router);
    this.registerReceiveFlowSocket(router);
    router.setChannelName(routerChannelId);
    if (
      (routeChannel.manualConnections?.length ?? 0) > 0 &&
      typeof router.setProbe === 'function'
    ) {
      router.setProbe(true);
    }
    router.setRoutingId(
      routeChannel.routingId ?? `${routeChannel.routingIdPrefix ?? routerChannelId}-${randomUUID()}`
    );
    const publicWeight = routeChannel.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
    this.routeMeshPublicWeights.set(routerChannelId, publicWeight);
    router.peerWeight = publicWeight;
    applySocketConfig(router, routeChannel);
    this.trackRouteMonitor(routerChannelId, router);
    if ((routeChannel.manualConnections ?? []).length > 0) {
      for (const endpoint of endpointConnections(
        routeChannel,
        routeChannel.manualConnections ?? []
      ).listConnections()) {
        router.connect(endpoint);
      }
    }
    attachEndpointConnections(routeChannel, router);
    if (routeChannel.bind !== undefined && routeChannel.bind.trim().length > 0) {
      router.bind(routeChannel.bind);
    }
    return router;
  }

  routeMeshSocket(routerChannelId: string): ZLinkBackendRouterSocket {
    return this.routeRouter(routerChannelId);
  }

  routeMeshWeight(routerChannelId: string): number {
    this.routeRouter(routerChannelId);
    return this.routeMeshPublicWeights.get(routerChannelId) ?? ZLINK_DEFAULT_PUBLIC_WEIGHT;
  }

  setRouteMeshWeight(routerChannelId: string, weight: number): void {
    requirePublicWeight(weight);
    const router = this.routeRouter(routerChannelId);
    this.routeMeshPublicWeights.set(routerChannelId, weight);
    router.peerWeight = weight;
  }

  private registerReceiveFlowSocket(socket: ZLinkBackendRouterSocket): void {
    this.applicationJobQueue?.registerReceiveFlowTarget(
      socket,
      (state) =>
        socket.setReceiveFlowState(
          state === 'paused' ? ReceiveFlowState.PAUSED : ReceiveFlowState.RUNNING
        ),
      this.oneWayFailureSink
    );
  }

  private unregisterReceiveFlowSocket(socket: ZLinkBackendRouterSocket): void {
    this.applicationJobQueue?.unregisterReceiveFlowTarget(socket);
  }

  routeMemberStatus(
    routerChannelId: string,
    targetNodeRid: string
  ): 'unknown' | 'missing' | 'connected' | 'disconnected' {
    return this.routeMembers.status(routerChannelId, targetNodeRid);
  }

  monitorDisconnects(
    socket: ZLinkBackendDealerSocket | ZLinkBackendSubscriberSocket,
    handler: (endpoint: string) => void
  ): void {
    if (this.monitoringAdapter === undefined) {
      return;
    }
    const monitor = this.monitoringAdapter.openSocketMonitor(socket);
    this.ownedResources.add(monitor);
    monitor.onEvent((event) => {
      if (
        event.nativeEvent === ZLinkSocketNativeEventType.Disconnected &&
        event.remoteAddr.length > 0
      ) {
        handler(event.remoteAddr);
      }
    });
  }

  private trackRouteMonitor(routerChannelId: string, router: ZLinkBackendRouterSocket): void {
    if (this.monitoringAdapter === undefined) {
      return;
    }
    const monitor = this.monitoringAdapter.openSocketMonitor(router);
    this.ownedResources.add(monitor);
    monitor.onEvent((event) => {
      const routingId = event.routingId === undefined ? undefined : String(event.routingId);
      if (
        event.nativeEvent === ZLinkSocketNativeEventType.ConnectionReady &&
        routingId !== undefined
      ) {
        this.routeMembers.observeReady(routerChannelId, routingId, event.remoteAddr);
        return;
      }
      if (
        event.nativeEvent !== ZLinkSocketNativeEventType.Disconnected &&
        event.nativeEvent !== ZLinkSocketNativeEventType.Closed
      )
        return;
      this.routeMembers.observeTermination(routerChannelId, routingId, event.remoteAddr);
    });
  }
}

function formatMonitorRoutingId(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  const hex = routingIdWireHex(value as never);
  if (hex !== undefined) {
    const decoded = decodeRoutingId(String(value), hex);
    return typeof decoded === 'string' ? decoded : hex;
  }
  const text = String(value);
  return text.length > 0 ? text : undefined;
}

interface ParsedTcpEndpoint {
  readonly host: string;
  readonly port: number;
  readonly family: 'ipv4' | 'ipv6' | 'other';
  readonly isLoopback: boolean;
  readonly isLoopbackOrWildcard: boolean;
}

function parseTcpEndpoint(normalizedEndpoint: string): ParsedTcpEndpoint | undefined {
  if (!normalizedEndpoint.startsWith('tcp://')) return undefined;
  const rest = normalizedEndpoint.slice('tcp://'.length);
  const slashIndex = rest.search(/[/?#]/);
  const authority = slashIndex >= 0 ? rest.slice(0, slashIndex) : rest;
  const atIndex = authority.lastIndexOf('@');
  const hostPort = atIndex >= 0 ? authority.slice(atIndex + 1) : authority;
  let host: string;
  let portText: string;
  if (hostPort.startsWith('[')) {
    const closeBracket = hostPort.indexOf(']');
    if (closeBracket < 0) return undefined;
    host = hostPort.slice(0, closeBracket + 1);
    const tail = hostPort.slice(closeBracket + 1);
    if (!tail.startsWith(':')) return undefined;
    portText = tail.slice(1);
  } else {
    const colon = hostPort.indexOf(':');
    if (colon < 0) return undefined;
    host = hostPort.slice(0, colon);
    portText = hostPort.slice(colon + 1);
  }
  if (!/^\d+$/.test(portText)) return undefined;
  const port = Number(portText);
  const isIpv4Loopback = /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(host);
  const isIpv4Wildcard = host === '0.0.0.0';
  const isIpv6Loopback = host === '[::1]';
  const isIpv6Wildcard = host === '[::]';
  const isLocalhostName = host === 'localhost';
  const family: 'ipv4' | 'ipv6' | 'other' =
    isIpv4Loopback || isIpv4Wildcard || /^\d{1,3}(\.\d{1,3}){3}$/.test(host)
      ? 'ipv4'
      : host.startsWith('[')
        ? 'ipv6'
        : 'other';
  const isLoopback = isIpv4Loopback || isIpv6Loopback || isLocalhostName;
  const isLoopbackOrWildcard = isLoopback || isIpv4Wildcard || isIpv6Wildcard;
  return { host, port, family, isLoopback, isLoopbackOrWildcard };
}

/**
 * Spec 03-client-server-channel.ko.md:172-175:
 * When the local Server binds to wildcard or loopback, a manual TCP endpoint
 * on the same port using a loopback address deduplicates the local Server
 * (keeping the manual address). Numeric loopback addresses must match the
 * listener's IP family; non-numeric `localhost` matches without DNS lookup.
 */
function matchesLocalServerLoopback(
  localServer: ClientServerLocalServerInfo,
  endpoint: string
): boolean {
  if (!localServer.bindIsLoopbackOrWildcard || localServer.boundPort <= 0) return false;
  const parsed = parseTcpEndpoint(endpoint);
  if (parsed === undefined || parsed.port !== localServer.boundPort || !parsed.isLoopback) {
    return false;
  }
  if (parsed.host === 'localhost') return true;
  return localServer.family === 'other' || parsed.family === localServer.family;
}

function setFanoutSubscriptions(
  subscriber: ZLinkBackendSubscriberSocket,
  applicationTopics: readonly string[] | undefined
): void {
  const topics = new Set(applicationTopics);
  if (topics.size === 0) topics.add('');
  topics.add(FANOUT_LIVENESS_TOPIC);
  for (const topic of topics) subscriber.setSubscription(topic);
}

function deriveRoutingId(baseRoutingId: string, suffix: string): string {
  const derived = `${baseRoutingId}\0${suffix}`;
  if (Buffer.byteLength(derived, 'utf8') > ZLINK_MAX_ROUTING_ID_BYTES) {
    throw new ZLinkConfigurationException(
      `Derived routing id with suffix '${suffix}' exceeds the ${ZLINK_MAX_ROUTING_ID_BYTES} byte limit.`
    );
  }
  return derived;
}

function applyFanoutPublisherSocketOptions(
  publisher: ZLinkBackendPublisherSocket,
  channel: ZLinkChannelOptions
): void {
  publisher.noDrop = channel.noDrop ?? false;
  publisher.sendTimeoutMs = channel.sendTimeoutMs ?? DEFAULT_SEND_TIMEOUT_MS;
}

function fanoutDiscoveryConnectionId(connectionId: string): string {
  return `fanout:${connectionId.replaceAll('\0', '/')}`;
}

function newLifecycleGeneration(): bigint {
  for (;;) {
    const value = randomBytes(8).readBigUInt64BE() & MAX_LIFECYCLE_GENERATION;
    if (value !== 0n) return value;
  }
}

function advertisedEndpoint(boundEndpoint: string, advertiseHost: string | undefined): string {
  const result = buildAdvertisedEndpoint(boundEndpoint, advertiseHost, 'tcp');
  if (result === undefined) {
    throw new ZLinkConfigurationException(
      `ClientServer advertised host requires a TCP endpoint, received '${boundEndpoint}'.`
    );
  }
  return result;
}

function requirePublicWeight(weight: number): void {
  if (!isValidPublicWeight(weight)) {
    throw new ZLinkConfigurationException(
      `Weight must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`
    );
  }
}

function computeRemainingLingerMs(deadline?: {
  readonly wallTime: Date;
  readonly signal: AbortSignal;
}): number {
  if (deadline === undefined || deadline.signal.aborted) return 0;
  const remaining = Math.ceil(deadline.wallTime.getTime() - Date.now());
  return remaining > 0 ? Math.min(remaining, 2_147_483_647) : 0;
}

function resolveConnectedMonitorEndpoint(
  connectedEndpoints: ReadonlySet<string>,
  normalizedEventEndpoint: string
): string | undefined {
  if (connectedEndpoints.has(normalizedEventEndpoint)) {
    return normalizedEventEndpoint;
  }
  // Core v1.32.0 (before 31723f7418) reports the resolved numeric loopback IP
  // (tcp://127.0.0.1:<port> or tcp://[::1]:<port>) in reconnect monitor events
  // for a connect intent registered as tcp://localhost:<port>. Map that numeric
  // loopback event back to the active localhost:<port> intent without letting
  // removed endpoints through.
  const parsed = parseTcpEndpoint(normalizedEventEndpoint);
  if (parsed === undefined || !parsed.isLoopback || parsed.host === 'localhost') {
    return undefined;
  }
  const localhostAlias = `tcp://localhost:${parsed.port}`;
  return connectedEndpoints.has(localhostAlias) ? localhostAlias : undefined;
}

/** Finds the state an event belongs to; the RID identifies it only when Core gave no address. */
function findEventPeer(
  clientChannel: ClientServerClientChannel,
  endpoint: string,
  routingId: string | undefined
): ClientServerEndpointPeerState | undefined {
  if (endpoint.length > 0) return clientChannel.peersByEndpoint.get(endpoint);
  return routingId === undefined ? undefined : clientChannel.peersByRid.get(routingId)?.state;
}

/** Records the RID together with the connection it was observed on. */
function recordPeerIdentity(
  clientChannel: ClientServerClientChannel,
  endpoint: string,
  peer: ClientServerEndpointPeerState,
  routingId: string | undefined,
  connectionId: bigint | undefined
): void {
  if (routingId === undefined) return;
  if (connectionId !== undefined) peer.connectionId = connectionId;
  if (
    peer.routingId !== undefined &&
    peer.routingId !== routingId &&
    clientChannel.peersByRid.get(peer.routingId)?.endpoint === endpoint
  ) {
    clientChannel.peersByRid.delete(peer.routingId);
  }
  peer.routingId = routingId;
  if (endpoint.length > 0) clientChannel.peersByRid.set(routingId, { endpoint, state: peer });
}

function describesOpenConnection(peer: ClientServerEndpointPeerState): boolean {
  return peer.connectionId !== undefined && peer.connectionId !== peer.closedConnectionId;
}

function isStalePeerConnectionId(
  peer: ClientServerEndpointPeerState,
  connectionId: bigint | undefined
): boolean {
  if (connectionId === undefined) return false;
  if (peer.connectionId !== undefined && connectionId < peer.connectionId) return true;
  if (peer.closedConnectionId !== undefined && connectionId <= peer.closedConnectionId) return true;
  return false;
}

function isClientChannelClosing(clientChannel: ClientServerClientChannel): boolean {
  return clientChannel.closing;
}

function drainMonitor(monitor: ZLinkBackendSocketMonitor | undefined): number {
  return (monitor as { readonly drain?: () => number } | undefined)?.drain?.() ?? 0;
}

const CLIENT_SERVER_TCP_KEEPALIVE = 1;
const CLIENT_SERVER_TCP_KEEPALIVE_IDLE_SECONDS = 5;
const CLIENT_SERVER_TCP_KEEPALIVE_INTERVAL_SECONDS = 5;
const CLIENT_SERVER_TCP_KEEPALIVE_COUNT = 2;
const CLIENT_SERVER_TCP_MAXRT_MS = 15_000;

function applyClientServerTcpLiveness(
  socket: ZLinkBackendDealerSocket | ZLinkBackendRouterSocket
): void {
  socket.tcpKeepalive = CLIENT_SERVER_TCP_KEEPALIVE;
  socket.tcpKeepaliveIdle = CLIENT_SERVER_TCP_KEEPALIVE_IDLE_SECONDS;
  socket.tcpKeepaliveInterval = CLIENT_SERVER_TCP_KEEPALIVE_INTERVAL_SECONDS;
  socket.tcpKeepaliveCount = CLIENT_SERVER_TCP_KEEPALIVE_COUNT;
  socket.tcpMaxrt = CLIENT_SERVER_TCP_MAXRT_MS;
}

function applySocketConfig(
  socket: ZLinkBackendDealerSocket | ZLinkBackendRouterSocket,
  config: {
    readonly sendHighWaterMark?: number;
    readonly receiveHighWaterMark?: number;
    readonly receiveTimeoutMs?: number;
    readonly maxMessageSize?: number;
  }
): void {
  if (config.sendHighWaterMark !== undefined) {
    socket.sendHighWaterMark = config.sendHighWaterMark;
  }
  if (config.receiveHighWaterMark !== undefined) {
    socket.receiveHighWaterMark = config.receiveHighWaterMark;
  }
  if (config.receiveTimeoutMs !== undefined) {
    socket.receiveTimeoutMs = config.receiveTimeoutMs;
  }
  if (config.maxMessageSize !== undefined) {
    socket.maxMessageSize = config.maxMessageSize;
  }
}
