import { scheduleDeadline } from '../execution/deadline-timer';
import { routingIdsEqual } from '../routing-id';
import { ZLINK_DEFAULT_PUBLIC_WEIGHT } from '../../contracts/Configuration/RegistrationBuilderPolicy';
import {
  ZLinkFrameworkRuntimeState,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  type ZLinkClientServerServerDescriptor,
  type ZLinkLocationOwnerToken
} from '../../contracts/Locations';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides
} from '../../contracts/Locations/Options';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import type { ZLinkBackendDealerSocket } from '../backend/contracts';
import { isBackendRequestTimeoutError } from '../backend/runtime-values';
import { type ZLinkFrameworkRegistration, ZLinkConfigurationException } from '../configuration';

import { ZLinkStateLane } from '../execution/state-lane';
import type { ZLinkLocationRuntime, ZLinkLocationRuntimeStores } from '../locations';
import type { ZLinkClientServerLocationStore } from '../locations/internal-store-contracts';
import {
  toClientServerDiscoveryDescriptor,
  ZLinkChannelSocketRegistry
} from './channel-socket-registry';
import {
  DEFAULT_CLIENT_SERVER_MESSAGE_LIMIT,
  requestClientServerAdmission,
  type ZLinkClientServerAdmission
} from './client-server-service-wire';

interface ActiveClientServerTarget {
  descriptor: ZLinkClientServerServerDescriptor;
  readonly connectionId: string;
  dealer?: ZLinkBackendDealerSocket;
  state: 'pending' | 'ready';
  handshakeInFlight: boolean;
}

/**
 * Owns the dedicated ClientServer discovery domain. It never converts these
 * descriptors into RouteMesh peer rows.
 */
export class ZLinkClientServerLocationRuntime {
  private readonly lane = new ZLinkStateLane();
  private readonly options: Required<ZLinkLocationOptionOverrides>;
  private readonly store: ZLinkClientServerLocationStore;
  private readonly localDescriptors = new Map<string, ZLinkClientServerServerDescriptor>();
  private readonly connections = new Map<string, ActiveClientServerTarget>();
  private controller?: AbortController;
  private timer?: ReturnType<typeof scheduleDeadline>;
  private unsubscribeOwnerAdmission?: () => void;
  private draining = false;

  constructor(
    private readonly registration: ZLinkFrameworkRegistration,
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly locationRuntime: ZLinkLocationRuntime,
    private readonly stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides
  ) {
    if (stores.clientServerStore === undefined) {
      throw new ZLinkConfigurationException(
        'ClientServer automatic discovery requires a location store with dedicated ClientServer descriptor operations.'
      );
    }
    this.store = stores.clientServerStore;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...options };
  }

  async start(signal?: AbortSignal): Promise<void> {
    if (await this.lane.run(() => this.controller !== undefined)) return;
    await this.publishServers(signal);
    await this.reconcileClients(signal);
    const started = await this.lane.run(() => {
      if (this.controller !== undefined) return false;
      this.controller = new AbortController();
      return true;
    });
    if (!started) return;
    this.unsubscribeOwnerAdmission?.();
    this.unsubscribeOwnerAdmission = this.locationRuntime.onOwnerAdmissionChanged((open) => {
      this.sockets.setClientServerServersFenced?.(!open);
    });
    this.sockets.setClientServerServersFenced?.(!this.locationRuntime.ownerAdmissionOpen);
    this.schedule();
  }

  async tick(signal?: AbortSignal): Promise<void> {
    await this.tickCore(signal);
  }

  private async tickCore(signal?: AbortSignal): Promise<void> {
    await this.publishServers(signal);
    await this.reconcileClients(signal);
  }

  async publishDrainingServers(signal?: AbortSignal): Promise<void> {
    const timer = await this.lane.run(() => {
      this.draining = true;
      const current = this.timer;
      this.timer = undefined;
      return current;
    });
    if (timer !== undefined) timer.cancel();
    const owner = this.locationRuntime.currentOwnerToken;
    if (owner === undefined) return;
    const descriptors = await this.lane.run(() => [...this.localDescriptors]);
    for (const [channelName, descriptor] of descriptors) {
      if (descriptor.state === ZLinkFrameworkRuntimeState.Draining) continue;
      const draining: ZLinkClientServerServerDescriptor = {
        ...descriptor,
        descriptorRevision: descriptor.descriptorRevision + 1n,
        weight: 0,
        state: ZLinkFrameworkRuntimeState.Draining
      };
      const result = await this.store.updateClientServer(
        draining,
        ZLinkLocationWriteIntent.Renew,
        signal
      );
      if (result.status === ZLinkLocationWriteStatus.Stored) {
        const published = { ...draining, updatedAt: result.updatedAt };
        await this.lane.run(() => this.localDescriptors.set(channelName, published));
        this.sockets.setClientServerServerDescriptor(published, channelName);
      }
    }
  }

  async removeDrainedServers(signal?: AbortSignal): Promise<void> {
    await this.drainAndRemoveServers(signal);
  }

  async stop(signal?: AbortSignal): Promise<void> {
    const timer = await this.lane.run(() => {
      this.controller?.abort();
      this.controller = undefined;
      const current = this.timer;
      this.timer = undefined;
      return current;
    });
    this.unsubscribeOwnerAdmission?.();
    this.unsubscribeOwnerAdmission = undefined;
    if (timer !== undefined) timer.cancel();
    await this.disconnectClients();
    await this.drainAndRemoveServers(signal);
  }

  activeTargets(channelName: string): readonly ZLinkClientServerServerDescriptor[] {
    return [...this.connections.values()]
      .filter((target) => target.state === 'ready')
      .map((target) => target.descriptor)
      .filter((descriptor) => descriptor.channelName === channelName);
  }

  async reclaimOwnerRows(signal?: AbortSignal): Promise<void> {
    const owner = this.requireOwnerToken();
    const descriptors = await this.lane.run(() => [...this.localDescriptors]);
    for (const [channelName, current] of descriptors) {
      if (current.ownerId === owner.ownerId && current.leaseGeneration === owner.leaseGeneration) {
        continue;
      }
      const candidate = {
        ...current,
        ownerId: owner.ownerId,
        leaseGeneration: owner.leaseGeneration
      };
      const result = await this.locationRuntime.writeDescriptor(
        (writeSignal) =>
          this.store.updateClientServer(candidate, ZLinkLocationWriteIntent.Takeover, writeSignal),
        signal
      );
      if (result.status !== ZLinkLocationWriteStatus.Stored) {
        throw new ZLinkConfigurationException(
          `ClientServer server '${channelName}' descriptor recovery was fenced.`
        );
      }
      const published = { ...candidate, updatedAt: result.updatedAt };
      await this.lane.run(() => this.localDescriptors.set(channelName, published));
      this.sockets.setClientServerServerDescriptor(published, channelName);
    }
  }

  private async publishServers(signal?: AbortSignal): Promise<void> {
    if (await this.lane.run(() => this.draining)) return;
    const owner = this.requireOwnerToken();
    for (const [channelName, channel] of this.registration.channels) {
      if (channel.server === undefined) continue;
      const current = await this.lane.run(() => this.localDescriptors.get(channelName));
      if (current !== undefined) {
        const runtimeWeight = this.sockets.clientServerServerWeight(channelName);
        const candidate =
          runtimeWeight === current.weight
            ? current
            : {
                ...current,
                descriptorRevision: current.descriptorRevision + 1n,
                weight: runtimeWeight
              };
        const result = await this.locationRuntime.writeDescriptor(
          (writeSignal) =>
            this.store.updateClientServer(candidate, ZLinkLocationWriteIntent.Renew, writeSignal),
          signal
        );
        if (result.status !== ZLinkLocationWriteStatus.Stored) {
          throw new ZLinkConfigurationException(
            `ClientServer server '${channelName}' descriptor renewal was fenced.`
          );
        }
        const published = { ...candidate, updatedAt: result.updatedAt };
        await this.lane.run(() => this.localDescriptors.set(channelName, published));
        this.sockets.setClientServerServerDescriptor(published, channelName);
        continue;
      }
      const identity = this.sockets.clientServerServerIdentity(channelName);
      const descriptor: ZLinkClientServerServerDescriptor = {
        channelName,
        serverRid: identity.serverRid,
        lifecycleGeneration: identity.lifecycleGeneration,
        descriptorRevision: 1n,
        endpoint: identity.endpoint,
        weight: channel.server.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT,
        state: ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'default',
        ownerId: owner.ownerId,
        leaseGeneration: owner.leaseGeneration,
        updatedAt: new Date(0)
      };
      const result = await this.locationRuntime.writeDescriptor(
        (writeSignal) =>
          this.store.updateClientServer(descriptor, ZLinkLocationWriteIntent.NewClaim, writeSignal),
        signal
      );
      if (result.status !== ZLinkLocationWriteStatus.Stored) {
        throw new ZLinkConfigurationException(
          `ClientServer server '${channelName}' descriptor claim failed with '${result.status}'.`
        );
      }
      const published = { ...descriptor, updatedAt: result.updatedAt };
      await this.lane.run(() => this.localDescriptors.set(channelName, published));
      this.sockets.setClientServerServerDescriptor(published, channelName);
    }
  }

  private async reconcileClients(signal?: AbortSignal): Promise<void> {
    for (const [channelName, channel] of this.registration.channels) {
      if (channel.client === undefined || (channel.client.manualConnections?.length ?? 0) > 0) {
        continue;
      }
      const rows = await this.listLiveServers(channelName, signal);
      const desired = new Map(
        rows.map((descriptor) => [clientServerConnectionId(descriptor), descriptor])
      );
      const desiredStableKeys = new Set(rows.map(clientServerStableKey));
      for (const [connectionId, descriptor] of desired) {
        const current = await this.lane.run(() => this.connections.get(connectionId));
        if (current === undefined) {
          await this.openConnection(descriptor, connectionId);
          continue;
        }
        if (!sameDescriptor(current.descriptor, descriptor)) {
          if (current.state === 'ready') {
            const updated = this.sockets.admitClientServerConnection(
              toClientServerDiscoveryDescriptor(descriptor, DEFAULT_CLIENT_SERVER_MESSAGE_LIMIT),
              connectionId
            );
            if (updated) {
              await this.lane.run(() => {
                if (this.connections.get(connectionId) === current) current.descriptor = descriptor;
              });
            }
          } else {
            await this.lane.run(() => {
              if (this.connections.get(connectionId) === current) current.descriptor = descriptor;
            });
          }
        }
      }
      const connections = await this.lane.run(() => [...this.connections]);
      for (const [connectionId, current] of connections) {
        if (current.descriptor.channelName !== channelName || desired.has(connectionId)) continue;
        if (
          desiredStableKeys.has(clientServerStableKey(current.descriptor)) &&
          current.state === 'ready'
        ) {
          continue;
        }
        await this.closeConnection(connectionId);
      }
    }
  }

  private async listLiveServers(
    channelName: string,
    signal?: AbortSignal
  ): Promise<ZLinkClientServerServerDescriptor[]> {
    const rows: ZLinkClientServerServerDescriptor[] = [];
    let continuationToken: string | undefined;
    do {
      const page = await this.store.listClientServers(
        channelName,
        { pageSize: ZLINK_PROVIDER_MAX_PAGE_SIZE, continuationToken },
        signal
      );
      rows.push(...page.items);
      continuationToken = page.continuationToken;
    } while (continuationToken !== undefined);

    const live: ZLinkClientServerServerDescriptor[] = [];
    for (const descriptor of rows) {
      if (
        descriptor.state === ZLinkFrameworkRuntimeState.Stopped ||
        descriptor.state === ZLinkFrameworkRuntimeState.Error
      ) {
        continue;
      }
      const lease = await this.stores.ownerLeaseStore.readOwnerLease(descriptor.ownerId, signal);
      if (
        lease.kind === 'found' &&
        lease.token.leaseGeneration === descriptor.leaseGeneration &&
        lease.leaseExpiresAt.getTime() > lease.storeNow.getTime()
      ) {
        live.push(descriptor);
      }
    }
    return live;
  }

  private async disconnectClients(): Promise<void> {
    const connectionIds = await this.lane.run(() => [...this.connections.keys()]);
    await Promise.allSettled(
      connectionIds.map((connectionId) => this.closeConnection(connectionId))
    );
  }

  private async openConnection(
    descriptor: ZLinkClientServerServerDescriptor,
    connectionId: string
  ): Promise<void> {
    const target: ActiveClientServerTarget = {
      descriptor,
      connectionId,
      state: 'pending',
      handshakeInFlight: false
    };
    await this.lane.run(() => this.connections.set(connectionId, target));
    try {
      target.dealer = this.sockets.openClientServerConnection(
        descriptor.channelName,
        connectionId,
        descriptor.endpoint,
        {
          onTransportReady: (routingId, endpoint) => {
            void this.handleTransportReady(connectionId, routingId, endpoint).catch((error) =>
              this.locationRuntime.reportDiscoveryFailure(error)
            );
          },
          onTerminated: () => {
            void this.handleConnectionTerminated(connectionId);
          }
        }
      );
    } catch (error) {
      await this.lane.run(() => {
        if (this.connections.get(connectionId) === target) this.connections.delete(connectionId);
      });
      throw error;
    }
  }

  private async handleTransportReady(
    connectionId: string,
    _routingId: string,
    _endpoint: string
  ): Promise<void> {
    const current = await this.lane.run(() => {
      const target = this.connections.get(connectionId);
      if (target === undefined || target.state === 'ready' || target.handshakeInFlight)
        return undefined;
      const dealer = target.dealer;
      if (dealer === undefined) return undefined;
      target.handshakeInFlight = true;
      return { target, dealer };
    });
    if (current === undefined) {
      return;
    }
    let retryAdmission = false;
    try {
      const admission = await requestClientServerAdmission(
        current.dealer,
        current.target.descriptor.channelName,
        current.target.descriptor.securityIdentity,
        this.options.ownerLeaseRenewTimeoutMs
      );
      const admittedDescriptor = await this.lane.run(() => {
        if (this.connections.get(connectionId) !== current.target) return undefined;
        requireMatchingAdmission(current.target.descriptor, admission);
        const descriptor = {
          ...current.target.descriptor,
          descriptorRevision: admission.descriptorRevision,
          weight: admission.weight,
          state: admission.state
        };
        current.target.descriptor = descriptor;
        return descriptor;
      });
      if (admittedDescriptor === undefined) return;
      if (
        !this.sockets.admitClientServerConnection(
          toClientServerDiscoveryDescriptor(
            admittedDescriptor,
            admission.normalizedEffectiveMaxMessageBytes
          ),
          connectionId
        )
      ) {
        throw new ZLinkConfigurationException(
          `ClientServer '${current.target.descriptor.channelName}' admission was stale.`
        );
      }
      await this.lane.run(() => {
        if (this.connections.get(connectionId) === current.target) current.target.state = 'ready';
      });
      await this.removeSupersededConnections(current.target);
    } catch (error) {
      const isCurrent = await this.lane.run(
        () => this.connections.get(connectionId) === current.target
      );
      if (!isCurrent) return;
      if (error instanceof ZLinkConfigurationException) {
        current.target.dealer = undefined;
        await this.sockets.closeClientServerConnection(connectionId);
      }
      if (isBackendRequestTimeoutError(error)) {
        retryAdmission = true;
        return;
      }
      throw error;
    } finally {
      const shouldRetry = await this.lane.run(() => {
        if (this.connections.get(connectionId) !== current.target) return false;
        current.target.handshakeInFlight = false;
        return retryAdmission;
      });
      if (shouldRetry) {
        void this.handleTransportReady(connectionId, _routingId, _endpoint).catch((error) =>
          this.locationRuntime.reportDiscoveryFailure(error)
        );
      }
    }
  }

  private async removeSupersededConnections(admitted: ActiveClientServerTarget): Promise<void> {
    const stableKey = clientServerStableKey(admitted.descriptor);
    const connections = await this.lane.run(() => [...this.connections.values()]);
    const superseded = connections
      .filter(
        (current) =>
          current.connectionId !== admitted.connectionId &&
          clientServerStableKey(current.descriptor) === stableKey
      )
      .map((current) => current.connectionId);
    for (const connectionId of superseded) {
      await this.closeConnection(connectionId);
    }
  }

  private async handleConnectionTerminated(connectionId: string): Promise<void> {
    await this.lane.run(() => {
      const current = this.connections.get(connectionId);
      if (current === undefined) return;
      // Replacing the logical attempt fences its late reply while Core retains the socket intent.
      this.connections.set(connectionId, {
        ...current,
        state: 'pending',
        handshakeInFlight: false
      });
    });
  }

  private async closeConnection(connectionId: string): Promise<void> {
    const current = await this.lane.run(() => {
      const target = this.connections.get(connectionId);
      if (target !== undefined) this.connections.delete(connectionId);
      return target;
    });
    if (current === undefined) return;
    await this.sockets.closeClientServerConnection(connectionId);
  }

  private async drainAndRemoveServers(signal?: AbortSignal): Promise<void> {
    const owner = this.locationRuntime.currentOwnerToken;
    if (owner === undefined) return;
    const descriptors = await this.lane.run(() => [...this.localDescriptors]);
    for (const [channelName, descriptor] of descriptors) {
      let removeAllowed = descriptor.state === ZLinkFrameworkRuntimeState.Draining;
      if (!removeAllowed) {
        const draining: ZLinkClientServerServerDescriptor = {
          ...descriptor,
          descriptorRevision: descriptor.descriptorRevision + 1n,
          weight: 0,
          state: ZLinkFrameworkRuntimeState.Draining
        };
        const result = await this.store.updateClientServer(
          draining,
          ZLinkLocationWriteIntent.Renew,
          signal
        );
        if (result.status === ZLinkLocationWriteStatus.Stored) {
          this.sockets.setClientServerServerDescriptor(draining, channelName);
          removeAllowed = true;
        }
      }
      if (removeAllowed) {
        await this.store.removeClientServer(
          {
            channelName,
            serverRid: descriptor.serverRid
          },
          owner,
          signal
        );
      }
      this.sockets.setClientServerServerDescriptor(undefined, channelName);
    }
    await this.lane.run(() => this.localDescriptors.clear());
  }

  private requireOwnerToken(): ZLinkLocationOwnerToken {
    const owner = this.locationRuntime.currentOwnerToken;
    if (owner === undefined) {
      throw new ZLinkConfigurationException(
        'ClientServer discovery requires the location owner lease to be started.'
      );
    }
    return owner;
  }

  private schedule(): void {
    const controller = this.controller;
    if (controller === undefined || controller.signal.aborted) return;
    this.timer = scheduleDeadline(() => {
      this.timer = undefined;
      void this.tickCore(controller.signal)
        .catch((error) => this.locationRuntime.reportDiscoveryFailure(error))
        .finally(() => this.schedule());
    }, this.options.pollingIntervalMs);
    this.timer.unref();
  }
}

function clientServerStableKey(descriptor: ZLinkClientServerServerDescriptor): string {
  return `${descriptor.channelName}\0${String(descriptor.serverRid)}`;
}

function clientServerConnectionId(descriptor: ZLinkClientServerServerDescriptor): string {
  const channelName = descriptor.channelName;
  const serverRid = String(descriptor.serverRid);
  return `${channelName.length}:${channelName}:${serverRid.length}:${serverRid}:${descriptor.lifecycleGeneration}`;
}

function sameDescriptor(
  left: ZLinkClientServerServerDescriptor,
  right: ZLinkClientServerServerDescriptor
): boolean {
  return (
    left.lifecycleGeneration === right.lifecycleGeneration &&
    left.descriptorRevision === right.descriptorRevision &&
    left.endpoint === right.endpoint &&
    left.weight === right.weight &&
    left.state === right.state &&
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration
  );
}

function requireMatchingAdmission(
  expected: ZLinkClientServerServerDescriptor,
  actual: ZLinkClientServerAdmission
): void {
  if (
    actual.channelName !== expected.channelName ||
    !routingIdsEqual(actual.serverRid, expected.serverRid) ||
    actual.lifecycleGeneration !== expected.lifecycleGeneration ||
    actual.descriptorRevision !== expected.descriptorRevision ||
    actual.weight !== expected.weight ||
    actual.state !== expected.state ||
    actual.securityIdentity !== expected.securityIdentity ||
    actual.advertisedEndpoint !== expected.endpoint
  ) {
    throw new ZLinkConfigurationException(
      `ClientServer '${expected.channelName}' admission does not match its descriptor.`
    );
  }
}
