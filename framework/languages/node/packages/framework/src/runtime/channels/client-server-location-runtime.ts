import { scheduleDeadline } from '../execution/deadline-timer';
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
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
} from '../../contracts/Locations/Options';
import { ZLINK_PROVIDER_MAX_PAGE_SIZE } from '../../contracts/Locations/Stores';
import { type ZLinkFrameworkRegistration, ZLinkConfigurationException } from '../configuration';
import { ZLinkStateLane } from '../execution/state-lane';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import type { ZLinkLocationRuntime, ZLinkLocationRuntimeStores } from '../locations';
import type { ZLinkClientServerLocationStore } from '../locations/internal-store-contracts';
import type { ZLinkChannelSocketRegistry } from './channel-socket-registry';

/**
 * Owns the dedicated ClientServer discovery domain. It never converts these
 * descriptors into RouteMesh peer rows. Server endpoints are published to
 * Location Store; client channels reconcile their single DEALER socket's
 * automatic endpoint set from live descriptors (even when manual endpoints
 * are also configured).
 */
export class ZLinkClientServerLocationRuntime {
  private readonly lane = new ZLinkStateLane();
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly store: ZLinkClientServerLocationStore;
  private readonly localDescriptors = new Map<string, ZLinkClientServerServerDescriptor>();
  private generation = 0;
  private controller?: AbortController;
  private timer?: ReturnType<typeof scheduleDeadline>;
  private readonly storeUnavailable = new Map<string, true>();
  private readonly recoveryDeferUntilMs = new Map<string, number>();
  private unsubscribeOwnerAdmission?: () => void;
  private draining = false;
  private serverWriteChain: Promise<void> = Promise.resolve();

  constructor(
    private readonly registration: ZLinkFrameworkRegistration,
    private readonly sockets: ZLinkChannelSocketRegistry,
    private readonly locationRuntime: ZLinkLocationRuntime,
    private readonly stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides,
    private readonly monotonicNowMs: () => number = () => performance.now()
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
    const generation = this.generation;
    if (this.controller !== undefined) return;
    await this.publishServers(generation, signal);
    if (generation !== this.generation) return;
    await this.reconcileClients(generation, signal);
    const started = await this.lane.run(() => {
      if (generation !== this.generation || this.controller !== undefined) return false;
      this.controller = new AbortController();
      return true;
    });
    if (!started || generation !== this.generation) return;
    this.unsubscribeOwnerAdmission?.();
    this.unsubscribeOwnerAdmission = this.locationRuntime.onOwnerAdmissionChanged((open) => {
      this.sockets.setClientServerServersFenced(!open);
    });
    // Read the state onOwnerAdmissionChanged reports, not a fresh clock check:
    // fencing on a deadline that was never announced leaves no later report to undo it.
    this.sockets.setClientServerServersFenced(!this.locationRuntime.announcedOwnerAdmissionOpen);
    this.schedule();
  }

  async tick(signal?: AbortSignal): Promise<void> {
    await this.tickCore(signal);
  }

  private async tickCore(signal?: AbortSignal, generation = this.generation): Promise<void> {
    await this.publishServers(generation, signal);
    if (generation !== this.generation) return;
    await this.reconcileClients(generation, signal);
  }

  async publishDrainingServers(signal?: AbortSignal): Promise<void> {
    const timer = await this.lane.run(() => {
      this.draining = true;
      const current = this.timer;
      this.timer = undefined;
      return current;
    });
    if (timer !== undefined) timer.cancel();
    await this.serializeServerWrite(async () => {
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
    });
  }

  async removeDrainedServers(signal?: AbortSignal): Promise<void> {
    await this.drainAndRemoveServers(signal);
  }

  async stop(signal?: AbortSignal): Promise<void> {
    this.generation++;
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
    for (const [channelName, channel] of this.registration.channels) {
      if (channel.client !== undefined) {
        this.sockets.clearAutomaticClientServerDescriptors(channelName);
      }
    }
    await this.drainAndRemoveServers(signal);
  }

  activeTargets(channelName: string): readonly ZLinkClientServerServerDescriptor[] {
    return this.sockets.clientServerAutomaticDescriptors(channelName);
  }

  async reclaimOwnerRows(signal?: AbortSignal): Promise<void> {
    await this.serializeServerWrite(async () => {
      const owner = this.requireOwnerToken();
      const descriptors = await this.lane.run(() => [...this.localDescriptors]);
      for (const [channelName, current] of descriptors) {
        if (
          current.ownerId === owner.ownerId &&
          current.leaseGeneration === owner.leaseGeneration
        ) {
          continue;
        }
        const candidate = {
          ...current,
          ownerId: owner.ownerId,
          leaseGeneration: owner.leaseGeneration
        };
        const result = await this.locationRuntime.writeDescriptor(
          (writeSignal) =>
            this.store.updateClientServer(
              candidate,
              ZLinkLocationWriteIntent.Takeover,
              writeSignal
            ),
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
    });
  }

  private async publishServers(generation: number, signal?: AbortSignal): Promise<void> {
    // A stop can begin during any await below, so each check reads the fields again.
    const stopped = () => generation !== this.generation || this.draining;
    await this.serializeServerWrite(async () => {
      if (stopped()) return;
      const owner = this.requireOwnerToken();
      for (const [channelName, channel] of this.registration.channels) {
        if (channel.server === undefined) continue;
        if (stopped()) return;
        const current = this.localDescriptors.get(channelName);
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
          if (generation !== this.generation) return;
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
            this.store.updateClientServer(
              descriptor,
              ZLinkLocationWriteIntent.NewClaim,
              writeSignal
            ),
          signal
        );
        if (result.status !== ZLinkLocationWriteStatus.Stored) {
          throw new ZLinkConfigurationException(
            `ClientServer server '${channelName}' descriptor claim failed with '${result.status}'.`
          );
        }
        const published = { ...descriptor, updatedAt: result.updatedAt };
        await this.lane.run(() => this.localDescriptors.set(channelName, published));
        if (generation !== this.generation) return;
        this.sockets.setClientServerServerDescriptor(published, channelName);
      }
    });
  }

  private serializeServerWrite<T>(work: () => Promise<T>): Promise<T> {
    const next = this.serverWriteChain.then(work, work);
    this.serverWriteChain = next.then(
      () => undefined,
      () => undefined
    );
    return next;
  }

  private async reconcileClients(generation: number, signal?: AbortSignal): Promise<void> {
    let firstFailure: unknown;
    let hasFailure = false;
    for (const [channelName, channel] of this.registration.channels) {
      if (generation !== this.generation) return;
      if (channel.client === undefined) {
        continue;
      }
      // Spec 03-client-server-channel.ko.md §3.1: Manual connections never skip
      // automatic Location Store discovery; both feed the same single DEALER.
      const scanStartedAt = this.monotonicNowMs();
      let rows: ZLinkClientServerServerDescriptor[];
      try {
        rows = await this.listLiveServers(channelName, signal);
      } catch (error) {
        if (generation !== this.generation) throw error;
        this.storeUnavailable.set(channelName, true);
        this.recoveryDeferUntilMs.delete(channelName);
        if (!hasFailure) {
          firstFailure = error;
          hasFailure = true;
        }
        continue;
      }
      if (generation !== this.generation) return;
      const previous = this.sockets.clientServerAutomaticDescriptors(channelName);
      if (this.storeUnavailable.has(channelName)) {
        this.storeUnavailable.delete(channelName);
        this.recoveryDeferUntilMs.set(
          channelName,
          this.monotonicNowMs() + this.options.ownerLeaseTtlMs
        );
      }
      const recoveryDeferUntilMs = this.recoveryDeferUntilMs.get(channelName);
      const reconciledRows =
        recoveryDeferUntilMs !== undefined && scanStartedAt < recoveryDeferUntilMs
          ? [
              ...rows,
              ...previous.filter(
                (previousDescriptor) =>
                  !rows.some(
                    (descriptor) =>
                      normalizeEndpoint(descriptor.endpoint) ===
                      normalizeEndpoint(previousDescriptor.endpoint)
                  )
              )
            ]
          : rows;
      this.sockets.replaceAutomaticClientServerDescriptors(channelName, reconciledRows, (error) => {
        if (generation === this.generation) this.locationRuntime.reportDiscoveryFailure(error);
      });
      if (generation !== this.generation) return;
      if (recoveryDeferUntilMs !== undefined && scanStartedAt >= recoveryDeferUntilMs) {
        this.recoveryDeferUntilMs.delete(channelName);
      }
    }
    if (hasFailure) throw firstFailure;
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

  private async drainAndRemoveServers(signal?: AbortSignal): Promise<void> {
    await this.serializeServerWrite(async () => {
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
    });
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
