import { routingIdKey } from '../routing-id';
import { routingIdsEqual } from '../routing-id';
import { awaitWithAbort, throwIfAborted } from '../abort';
import { scheduleDeadline } from '../execution/deadline-timer';
import { randomUUID } from 'node:crypto';
import {
  ZLinkFrameworkRuntimeState,
  ZLinkLocationWriteIntent,
  ZLinkLocationWriteStatus,
  type ZLinkFanoutPublisherDescriptor,
  type ZLinkLocationOwnerToken
} from '../../contracts/Locations';
import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
} from '../../contracts/Locations/Options';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import type { ZLinkBackendSubscriberSocket } from '../backend/contracts';
import { type ZLinkFrameworkRegistration, ZLinkConfigurationException } from '../configuration';

import { ZLinkStateLane } from '../execution/state-lane';
import { discoveryAvailabilityForRuntimeState } from '../foundation/runtime-state-projections';
import { closeResources, finishResourceCleanup } from '../foundation/event-loop-resources';
import type { ZLinkLocationRuntime, ZLinkLocationRuntimeStores } from '../locations';
import type { ZLinkFanoutLocationStore } from '../locations/internal-store-contracts';
import { ZLinkChannelSocketRegistry } from './channel-socket-registry';

interface FanoutTarget {
  descriptor: ZLinkFanoutPublisherDescriptor;
  connection?: ActiveFanoutConnection;
}

interface ActiveFanoutConnection {
  readonly connectionId: string;
  stopReceiver: (signal?: AbortSignal) => Promise<void>;
  state: 'connecting' | 'ready';
}

export class ZLinkFanoutLocationRuntime {
  private readonly lane = new ZLinkStateLane();
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly store: ZLinkFanoutLocationStore;
  private readonly localDescriptors = new Map<string, ZLinkFanoutPublisherDescriptor>();
  private readonly publisherIdentities = new Map<
    string,
    {
      readonly publisherRid: string;
      readonly lifecycleGeneration: bigint;
    }
  >();
  private readonly targets = new Map<string, FanoutTarget>();
  private generation = 0;
  private publisherStop = new AbortController();
  private publisherWrite?: Promise<void>;
  private pendingRemoval?: {
    descriptor: ZLinkFanoutPublisherDescriptor;
    owner: ZLinkLocationOwnerToken;
  };
  private controller?: AbortController;
  private timer?: ReturnType<typeof scheduleDeadline>;

  constructor(
    private readonly registration: ZLinkFrameworkRegistration,
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly locationRuntime: ZLinkLocationRuntime,
    private readonly stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides,
    private readonly onSubscriberOpened: (
      channelName: string,
      connectionId: string,
      subscriber: ZLinkBackendSubscriberSocket
    ) => (signal?: AbortSignal) => Promise<void>
  ) {
    if (stores.fanoutStore === undefined) {
      throw new ZLinkConfigurationException(
        'Automatic fanout requires a location store with dedicated fanout publisher operations.'
      );
    }
    this.store = stores.fanoutStore;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...options };
  }

  async start(signal?: AbortSignal): Promise<void> {
    const generation = this.generation;
    if (this.controller !== undefined) return;
    await this.publishLocalPublishers(generation, signal);
    if (generation !== this.generation) return;
    await this.reconcileSubscribers(generation, signal);
    const started = await this.lane.run(() => {
      if (generation !== this.generation || this.controller !== undefined) return false;
      this.controller = new AbortController();
      return true;
    });
    if (!started || generation !== this.generation) return;
    this.schedule();
  }

  async tick(signal?: AbortSignal): Promise<void> {
    await this.tickCore(signal);
  }

  private async tickCore(signal?: AbortSignal, generation = this.generation): Promise<void> {
    await this.publishLocalPublishers(generation, signal);
    if (generation !== this.generation) return;
    await this.reconcileSubscribers(generation, signal);
  }

  async stop(signal?: AbortSignal): Promise<void> {
    this.generation++;
    this.publisherStop.abort();
    this.publisherStop = new AbortController();
    const timer = await this.lane.run(() => {
      this.controller?.abort();
      this.controller = undefined;
      const current = this.timer;
      this.timer = undefined;
      return current;
    });
    if (timer !== undefined) timer.cancel();
    const targets = await this.lane.run(() => [...this.targets]);
    const targetResults = await Promise.allSettled(
      targets.map(([id, target]) => this.removeTarget(id, target, signal))
    );
    const publisherResults = await Promise.allSettled([this.removeLocalPublishers(signal)]);
    finishResourceCleanup(
      [...targetResults, ...publisherResults].flatMap((result) =>
        result.status === 'rejected' ? [result.reason] : []
      )
    );
  }

  activeTargets(channelName: string): readonly ZLinkFanoutPublisherDescriptor[] {
    return [...this.targets.values()]
      .filter((target) => target.connection?.state === 'ready')
      .map((target) => target.descriptor)
      .filter((descriptor) => descriptor.channelName === channelName);
  }

  topologyTargets(channelName: string) {
    if (!this.isAutomaticSubscriber(channelName)) return undefined;
    return [...this.targets.values()]
      .filter((target) => target.descriptor.channelName === channelName)
      .map((target) => ({
        channelName,
        publisherRoutingId: target.descriptor.publisherRid,
        lifecycleGeneration: target.descriptor.lifecycleGeneration,
        descriptorRevision: target.descriptor.descriptorRevision,
        advertisedEndpoint: target.descriptor.endpoint,
        state:
          target.descriptor.state === ZLinkFrameworkRuntimeState.Serving
            ? target.connection?.state === 'ready'
              ? ('serving' as const)
              : ('preparing' as const)
            : discoveryAvailabilityForRuntimeState(target.descriptor.state)
      }));
  }

  private isAutomaticSubscriber(channelName: string): boolean {
    const subscriber = this.registration.channels.get(channelName)?.subscriber;
    return subscriber !== undefined && (subscriber.manualConnections?.length ?? 0) === 0;
  }

  // Removal is fenced by owner lease, not by runtime generation. A later claim
  // must not overtake cleanup of a previous claim under the same lease.
  private async serializePublisherWrite(
    generation: number,
    signal: AbortSignal | undefined,
    work: () => Promise<void>
  ): Promise<void> {
    const stopped = this.publisherStop.signal;
    while (this.publisherWrite !== undefined) {
      try {
        await awaitWithAbort(
          this.publisherWrite,
          signal === undefined ? stopped : AbortSignal.any([signal, stopped])
        );
      } catch (error) {
        if (stopped.aborted) return;
        throw error;
      }
    }
    if (generation !== this.generation) return;
    throwIfAborted(signal);
    const next = this.runPublisherWrite(generation, signal, work);
    this.publisherWrite = next.then(
      () => undefined,
      () => undefined
    );
    try {
      await next;
    } finally {
      this.publisherWrite = undefined;
    }
  }

  private async runPublisherWrite(
    generation: number,
    signal: AbortSignal | undefined,
    work: () => Promise<void>
  ): Promise<void> {
    const pending = this.pendingRemoval;
    if (pending !== undefined) {
      const owner = this.requireOwnerToken();
      // An earlier lease cannot delete this lease's row. Its cleanup must
      // not gate a claim or takeover by the current owner.
      if (
        owner.ownerId === pending.owner.ownerId &&
        owner.leaseGeneration === pending.owner.leaseGeneration
      ) {
        await this.removeLatePublisher(pending.descriptor, pending.owner, signal);
      }
      this.pendingRemoval = undefined;
    }
    if (generation === this.generation) await work();
  }

  private async recordPublication(
    generation: number,
    descriptor: ZLinkFanoutPublisherDescriptor,
    owner: ZLinkLocationOwnerToken
  ): Promise<void> {
    const recorded = await this.lane.run(() => {
      if (generation !== this.generation) return false;
      this.localDescriptors.set(descriptor.channelName, descriptor);
      return true;
    });
    if (recorded) return;
    this.pendingRemoval = { descriptor, owner };
    await this.removeLatePublisher(descriptor, owner);
    this.pendingRemoval = undefined;
  }

  async reclaimOwnerRows(signal?: AbortSignal): Promise<void> {
    const generation = this.generation;
    await this.serializePublisherWrite(generation, signal, () =>
      this.reclaimPublishers(generation, signal)
    );
  }

  private async reclaimPublishers(generation: number, signal?: AbortSignal): Promise<void> {
    const owner = this.requireOwnerToken();
    const descriptors = await this.lane.run(() => [...this.localDescriptors]);
    for (const [channelName, current] of descriptors) {
      if (generation !== this.generation) return;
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
          this.store.updateFanoutPublisher(
            candidate,
            ZLinkLocationWriteIntent.Takeover,
            writeSignal
          ),
        signal
      );
      if (result.status !== ZLinkLocationWriteStatus.Stored) {
        throw new ZLinkConfigurationException(
          `Fanout publisher '${channelName}' descriptor recovery was fenced.`
        );
      }
      await this.recordPublication(
        generation,
        { ...candidate, updatedAt: result.updatedAt },
        owner
      );
    }
  }

  private async publishLocalPublishers(generation: number, signal?: AbortSignal): Promise<void> {
    await this.serializePublisherWrite(generation, signal, () =>
      this.publishDescriptors(generation, signal)
    );
  }

  private async publishDescriptors(generation: number, signal?: AbortSignal): Promise<void> {
    const owner = this.requireOwnerToken();
    for (const [channelName, channel] of this.registration.channels) {
      if (generation !== this.generation) return;
      if (channel.publisher === undefined) continue;
      // Opening the publisher binds it and fixes its advertised endpoint.
      this.sockets.publisher(channelName);
      const endpoint = this.sockets.fanoutPublisherEndpoint(channelName) ?? '';
      if (endpoint.length === 0) {
        throw new ZLinkConfigurationException(
          `Fanout publisher '${channelName}' did not report a bound endpoint.`
        );
      }
      const current = this.localDescriptors.get(channelName);
      if (current !== undefined) {
        const result = await this.locationRuntime.writeDescriptor(
          (writeSignal) =>
            this.store.updateFanoutPublisher(current, ZLinkLocationWriteIntent.Renew, writeSignal),
          signal
        );
        // Renew cannot recreate a removed row. Stop owns the registered descriptor.
        if (generation !== this.generation) return;
        if (result.status !== ZLinkLocationWriteStatus.Stored) {
          throw new ZLinkConfigurationException(
            `Fanout publisher '${channelName}' descriptor renewal was fenced.`
          );
        }
        await this.lane.run(
          () =>
            generation === this.generation &&
            this.localDescriptors.set(channelName, {
              ...current,
              updatedAt: result.updatedAt
            })
        );
        continue;
      }
      const generatedLifecycle =
        BigInt(`0x${randomUUID().replaceAll('-', '').slice(0, 16)}`) & 0x7fff_ffff_ffff_ffffn;
      const identity = await this.lane.run(() => {
        if (generation !== this.generation) return undefined;
        const currentIdentity = this.publisherIdentities.get(channelName);
        if (currentIdentity !== undefined) return currentIdentity;
        const created = {
          publisherRid:
            channel.routingId ?? `${channel.routingIdPrefix ?? 'fanout'}-${randomUUID()}`,
          lifecycleGeneration: generatedLifecycle === 0n ? 1n : generatedLifecycle
        };
        this.publisherIdentities.set(channelName, created);
        return created;
      });
      if (identity === undefined || generation !== this.generation) return;
      const descriptor: ZLinkFanoutPublisherDescriptor = {
        channelName,
        publisherRid: identity.publisherRid,
        lifecycleGeneration: identity.lifecycleGeneration,
        descriptorRevision: 1n,
        endpoint,
        state: ZLinkFrameworkRuntimeState.Serving,
        securityIdentity: 'default',
        ownerId: owner.ownerId,
        leaseGeneration: owner.leaseGeneration,
        updatedAt: new Date(0)
      };
      const result = await this.locationRuntime.writeDescriptor(
        (writeSignal) =>
          this.store.updateFanoutPublisher(
            descriptor,
            ZLinkLocationWriteIntent.NewClaim,
            writeSignal
          ),
        signal
      );
      if (result.status !== ZLinkLocationWriteStatus.Stored) {
        throw new ZLinkConfigurationException(
          `Fanout publisher '${channelName}' descriptor claim failed with '${result.status}'.`
        );
      }
      await this.recordPublication(
        generation,
        { ...descriptor, updatedAt: result.updatedAt },
        owner
      );
    }
  }

  private async reconcileSubscribers(generation: number, signal?: AbortSignal): Promise<void> {
    for (const channelName of this.registration.channels.keys()) {
      if (generation !== this.generation) return;
      if (!this.isAutomaticSubscriber(channelName)) continue;
      const previous = this.topologyTargets(channelName)!;
      const rows = await this.listLivePublishers(channelName, signal);
      if (generation !== this.generation) return;
      const desired = new Map(rows.map((row) => [fanoutConnectionId(row), row]));
      for (const [connectionId, descriptor] of desired) {
        if (generation !== this.generation) return;
        const current = await this.lane.run(() => {
          if (generation !== this.generation) return undefined;
          const existing = this.targets.get(connectionId);
          if (existing !== undefined) return existing;
          const created: FanoutTarget = { descriptor };
          this.targets.set(connectionId, created);
          return created;
        });
        if (generation !== this.generation || current === undefined) return;
        if (this.targets.get(connectionId) !== current) continue;
        if (descriptor.descriptorRevision < current.descriptor.descriptorRevision) {
          continue;
        } else if (descriptor.descriptorRevision === current.descriptor.descriptorRevision) {
          if (!sameFanoutDescriptor(descriptor, current.descriptor)) {
            await this.removeTarget(connectionId, current);
            continue;
          }
        } else if (!sameFanoutImmutableIdentity(descriptor, current.descriptor)) {
          await this.removeTarget(connectionId, current);
          continue;
        } else {
          await this.lane.run(() => {
            if (generation === this.generation && this.targets.get(connectionId) === current) {
              current.descriptor = descriptor;
            }
          });
          if (generation !== this.generation) return;
          if (this.targets.get(connectionId) !== current) continue;
          if (current.connection?.state === 'ready') {
            this.sockets.admitFanoutPublisher(current.descriptor, connectionId);
          }
        }
        await this.reconcileConnection(connectionId, current);
      }
      if (generation !== this.generation) return;
      const targets = await this.lane.run(() => [...this.targets]);
      for (const [connectionId, current] of targets) {
        if (generation !== this.generation) return;
        if (current.descriptor.channelName === channelName && !desired.has(connectionId)) {
          await this.removeTarget(connectionId, current);
        }
      }
      if (generation !== this.generation) return;
      const next = this.topologyTargets(channelName)!;
      if (
        previous.length !== next.length ||
        previous.some(
          (publisher, index) =>
            !routingIdsEqual(publisher.publisherRoutingId, next[index]!.publisherRoutingId) ||
            publisher.state !== next[index]!.state
        )
      ) {
        this.sockets.notifyFanoutTopology(channelName);
      }
    }
  }

  private async reconcileConnection(connectionId: string, target: FanoutTarget): Promise<void> {
    if (target.descriptor.state !== ZLinkFrameworkRuntimeState.Serving) {
      await this.closeConnection(target);
    } else if (target.connection === undefined) {
      await this.openConnection(connectionId, target);
    }
  }

  private async openConnection(connectionId: string, target: FanoutTarget): Promise<void> {
    if (this.targets.get(connectionId) !== target) return;
    const generation = this.generation;
    const descriptor = target.descriptor;
    let connection: ActiveFanoutConnection | undefined;
    const subscriber = this.sockets.openFanoutSubscriberConnection(
      descriptor.channelName,
      connectionId,
      descriptor.endpoint,
      {
        onReady: () => {
          if (
            generation === this.generation &&
            connection !== undefined &&
            target.connection === connection
          ) {
            connection.state = 'ready';
            this.sockets.admitFanoutPublisher(target.descriptor, connectionId);
          }
        },
        onTerminated: () => {
          if (
            generation === this.generation &&
            connection !== undefined &&
            target.connection === connection
          ) {
            this.sockets.removeFanoutPublisher(target.descriptor, connectionId);
            connection.state = 'connecting';
            const terminated = connection;
            setImmediate(() => {
              void this.replaceConnection(target, terminated).catch((error) =>
                this.locationRuntime.reportDiscoveryFailure(error)
              );
            });
          }
        }
      }
    );
    connection = {
      connectionId,
      stopReceiver: async () => {},
      state: 'connecting'
    };
    const opened = connection;
    const installed = await this.lane.run(() => {
      if (generation !== this.generation || this.targets.get(connectionId) !== target) return false;
      target.connection = opened;
      return true;
    });
    if (!installed) {
      await this.sockets.closeFanoutSubscriberConnection(connectionId);
      return;
    }
    if (generation !== this.generation || target.connection !== opened) return;
    connection.stopReceiver = this.onSubscriberOpened(
      descriptor.channelName,
      connectionId,
      subscriber
    );
  }

  private async removeTarget(
    connectionId: string,
    target: FanoutTarget,
    signal?: AbortSignal
  ): Promise<void> {
    const detached = await this.lane.run(() => {
      if (this.targets.get(connectionId) !== target) return undefined;
      this.targets.delete(connectionId);
      return this.detachConnection(target);
    });
    await this.closeDetachedConnection(target.descriptor, detached, signal);
  }

  private async closeConnection(target: FanoutTarget): Promise<void> {
    const detached = await this.lane.run(() => this.detachConnection(target));
    await this.closeDetachedConnection(target.descriptor, detached);
  }

  private detachConnection(target: FanoutTarget): ActiveFanoutConnection | undefined {
    const connection = target.connection;
    target.connection = undefined;
    return connection;
  }

  private async closeDetachedConnection(
    descriptor: ZLinkFanoutPublisherDescriptor,
    current: ActiveFanoutConnection | undefined,
    signal?: AbortSignal
  ): Promise<void> {
    if (current === undefined) return;
    this.sockets.removeFanoutPublisher(descriptor, current.connectionId);
    await closeResources([
      { close: () => current.stopReceiver(signal) },
      { close: () => this.sockets.closeFanoutSubscriberConnection(current.connectionId) }
    ]);
  }

  private async replaceConnection(
    target: FanoutTarget,
    expected: ActiveFanoutConnection
  ): Promise<void> {
    const prepared = await this.lane.run(() => {
      const controller = this.controller;
      if (
        this.targets.get(expected.connectionId) !== target ||
        target.connection !== expected ||
        controller === undefined
      )
        return undefined;
      return controller;
    });
    if (prepared === undefined || prepared !== this.controller) {
      return;
    }
    await this.closeConnection(target);
    if (
      await this.lane.run(
        () => this.controller === prepared && this.targets.get(expected.connectionId) === target
      )
    ) {
      if (this.controller !== prepared) return;
      await this.reconcileConnection(expected.connectionId, target);
    }
  }

  private async listLivePublishers(
    channelName: string,
    signal?: AbortSignal
  ): Promise<ZLinkFanoutPublisherDescriptor[]> {
    const rows: ZLinkFanoutPublisherDescriptor[] = [];
    let continuationToken: string | undefined;
    do {
      const page = await this.store.listFanoutPublishers(
        channelName,
        { pageSize: ZLINK_PROVIDER_MAX_PAGE_SIZE, continuationToken },
        signal
      );
      rows.push(...page.items);
      continuationToken = page.continuationToken;
    } while (continuationToken !== undefined);
    const live: ZLinkFanoutPublisherDescriptor[] = [];
    for (const descriptor of rows) {
      const lease = await this.storeOwnerLease(descriptor.ownerId, signal);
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

  private storeOwnerLease(ownerId: string, signal?: AbortSignal) {
    return this.stores.ownerLeaseStore.readOwnerLease(ownerId, signal);
  }

  private async removeLatePublisher(
    descriptor: ZLinkFanoutPublisherDescriptor,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<void> {
    await this.locationRuntime.writeDescriptor(
      (writeSignal) => this.removePublisher(descriptor, owner, writeSignal),
      signal
    );
  }

  private async removePublisher(
    descriptor: ZLinkFanoutPublisherDescriptor,
    owner: ZLinkLocationOwnerToken,
    signal?: AbortSignal
  ): Promise<void> {
    const { channelName, publisherRid } = descriptor;
    await this.store.removeFanoutPublisher({ channelName, publisherRid }, owner, signal);
  }

  private async removeLocalPublishers(signal?: AbortSignal): Promise<void> {
    const owner = this.locationRuntime.currentOwnerToken;
    if (owner === undefined) return;
    const descriptors = await this.lane.run(() => [...this.localDescriptors.values()]);
    try {
      await closeResources(
        descriptors.map((descriptor) => ({
          close: () => this.removePublisher(descriptor, owner, signal)
        }))
      );
    } finally {
      await this.lane.run(() => this.localDescriptors.clear());
    }
  }

  private requireOwnerToken(): ZLinkLocationOwnerToken {
    const token = this.locationRuntime.currentOwnerToken;
    if (token === undefined) {
      throw new ZLinkConfigurationException(
        'Fanout descriptor publication requires an active owner lease.'
      );
    }
    return token;
  }

  private schedule(): void {
    const controller = this.controller;
    const generation = this.generation;
    if (controller === undefined || controller.signal.aborted) return;
    this.timer = scheduleDeadline(() => {
      if (generation !== this.generation || controller.signal.aborted) return;
      this.timer = undefined;
      void this.tickCore(controller.signal, generation)
        .catch((error) => {
          if (generation === this.generation) this.locationRuntime.reportDiscoveryFailure(error);
        })
        .finally(() => {
          if (generation === this.generation) this.schedule();
        });
    }, this.options.pollingIntervalMs);
    this.timer.unref();
  }
}

function fanoutConnectionId(descriptor: ZLinkFanoutPublisherDescriptor): string {
  return (
    `${descriptor.channelName}\0${routingIdKey(descriptor.publisherRid)}\0` +
    descriptor.lifecycleGeneration.toString()
  );
}

function sameFanoutImmutableIdentity(
  left: ZLinkFanoutPublisherDescriptor,
  right: ZLinkFanoutPublisherDescriptor
): boolean {
  return (
    left.channelName === right.channelName &&
    routingIdsEqual(left.publisherRid, right.publisherRid) &&
    left.lifecycleGeneration === right.lifecycleGeneration &&
    left.endpoint === right.endpoint &&
    left.securityIdentity === right.securityIdentity &&
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration
  );
}

function sameFanoutDescriptor(
  left: ZLinkFanoutPublisherDescriptor,
  right: ZLinkFanoutPublisherDescriptor
): boolean {
  return (
    sameFanoutImmutableIdentity(left, right) &&
    left.descriptorRevision === right.descriptorRevision &&
    left.state === right.state
  );
}
