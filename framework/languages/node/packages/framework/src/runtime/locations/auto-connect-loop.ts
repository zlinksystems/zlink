import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides,
  type ZLinkResolvedLocationOptions
} from '../../contracts/Locations/Options';
import type { ZLinkDomainLocationStore as ZLinkLocationStore } from './domain-store-contract';
import type { ZLinkOwnerLeaseTracker } from './lease-tracker';
import type { ZLinkAutoConnectLocal } from './auto-connect-types';
import type { ZLinkAutoConnectReconciler } from './auto-connect-reconciler';
import { scheduleDeadline } from '../execution/deadline-timer';

export interface ZLinkAutoConnectLoopOptions {
  readonly reconciler: ZLinkAutoConnectReconciler;
  readonly local: ZLinkAutoConnectLocal;
  readonly options?: ZLinkLocationOptionOverrides;
  readonly changeStampStore?: Pick<ZLinkLocationStore, 'getMeshNodeChangeStamp'>;
  readonly leaseTracker?: ZLinkOwnerLeaseTracker;
  readonly onReconciled?: () => void;
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly setTimer?: (callback: () => void, delayMs: number) => unknown;
  readonly clearTimer?: (handle: unknown) => void;
}

export class ZLinkAutoConnectLoop {
  private readonly reconciler: ZLinkAutoConnectReconciler;
  private readonly options: ZLinkResolvedLocationOptions;
  private readonly meshName: string;
  private readonly changeStampStore?: Pick<ZLinkLocationStore, 'getMeshNodeChangeStamp'>;
  private readonly leaseTracker?: ZLinkOwnerLeaseTracker;
  private readonly onReconciled?: () => void;
  private readonly shutdownSignal?: () => AbortSignal | undefined;
  private readonly setTimer: (callback: () => void, delayMs: number) => unknown;
  private readonly clearTimer: (handle: unknown) => void;
  private controller?: AbortController;
  private timer?: unknown;
  private lastStamp?: bigint;
  private lastLiveOwnerSetVersion?: number;
  private lastTickFailed = false;
  // This settled tail orders whole operations. The tick fields below are touched only inside it.
  private inFlightTick: Promise<void> = Promise.resolve();

  constructor(options: ZLinkAutoConnectLoopOptions) {
    this.reconciler = options.reconciler;
    this.options = { ...zlinkRuntimeDefaultLocationOptions, ...options.options };
    this.meshName = options.local.meshName;
    this.changeStampStore = options.changeStampStore;
    this.leaseTracker = options.leaseTracker;
    this.onReconciled = options.onReconciled;
    this.shutdownSignal = options.shutdownSignal;
    if (options.setTimer === undefined && options.clearTimer === undefined) {
      this.setTimer = scheduleDeadline;
      this.clearTimer = (handle) => (handle as ReturnType<typeof scheduleDeadline>).cancel();
    } else {
      this.setTimer = options.setTimer ?? ((callback, delayMs) => setTimeout(callback, delayMs));
      this.clearTimer = options.clearTimer ?? ((handle) => clearTimeout(handle as NodeJS.Timeout));
    }
  }

  async start(signal?: AbortSignal): Promise<void> {
    if (this.controller !== undefined) return;
    // Reserve the lifecycle before yielding so stop also owns the first publication.
    const controller = new AbortController();
    this.controller = controller;
    try {
      await this.tick(signal);
    } catch (error) {
      if (this.controller === controller) {
        await this.prepareTransportShutdown();
        this.disconnectPeers();
      }
      throw error;
    }
    this.scheduleNext(controller);
  }

  async requestPeerReconcile(meshName: string, _peerRid: string): Promise<void> {
    const controller = this.controller;
    if (meshName !== this.meshName || controller === undefined) return;
    // A fresh descriptor scan uses the same RID ordering and connection owner as a periodic tick.
    await this.enqueueTick(async () => {
      const signal = this.withShutdownSignal(controller.signal);
      const canStartDiscovery = () => this.controller === controller && signal?.aborted !== true;
      if (canStartDiscovery()) await this.runReconcile(canStartDiscovery, signal);
    });
  }

  async stop(signal?: AbortSignal): Promise<void> {
    await this.prepareTransportShutdown();
    this.disconnectPeers();
    await this.finishTransportShutdown(signal);
  }

  async prepareTransportShutdown(shutdownSignal?: AbortSignal): Promise<void> {
    const controller = this.controller;
    this.controller = undefined;
    if (this.timer !== undefined) {
      this.clearTimer(this.timer);
      this.timer = undefined;
    }
    if (controller === undefined) return await this.inFlightTick;
    if (shutdownSignal === undefined) {
      controller.abort();
      return await this.inFlightTick;
    }
    // A tick admitted before seal could not capture the Shutdown signal.
    const abort = () => controller.abort(shutdownSignal.reason);
    if (shutdownSignal.aborted) abort();
    else shutdownSignal.addEventListener('abort', abort, { once: true });
    try {
      await this.inFlightTick;
    } finally {
      shutdownSignal.removeEventListener('abort', abort);
    }
  }

  clearPeers(): void {
    this.reconciler.clearPeers();
  }

  disconnectPeers(): void {
    this.reconciler.disconnectPeers();
  }

  async finishTransportShutdown(signal?: AbortSignal): Promise<void> {
    await this.reconciler.unpublishLocal(signal);
  }

  async tick(signal?: AbortSignal): Promise<void> {
    const controller = this.controller;
    const tickSignal = this.withShutdownSignal(
      controller === undefined
        ? signal
        : signal === undefined
          ? controller.signal
          : AbortSignal.any([signal, controller.signal])
    );
    await this.enqueueTick(async () => {
      const canStartDiscovery = () =>
        this.controller === controller && tickSignal?.aborted !== true;
      if (canStartDiscovery()) await this.tickCore(canStartDiscovery, tickSignal);
    });
  }

  private withShutdownSignal(signal?: AbortSignal): AbortSignal | undefined {
    const shutdown = this.shutdownSignal?.();
    if (shutdown === undefined) return signal;
    return signal === undefined ? shutdown : AbortSignal.any([signal, shutdown]);
  }

  private enqueueTick(operation: () => Promise<void>): Promise<void> {
    const completion = this.inFlightTick.then(operation);
    // The caller receives the failure; the successor still owns its place in the order.
    this.inFlightTick = completion.then(
      () => undefined,
      () => undefined
    );
    return completion;
  }

  private async tickCore(canStartDiscovery: () => boolean, signal?: AbortSignal): Promise<void> {
    const lastTickFailed = this.lastTickFailed;
    if (this.changeStampStore?.getMeshNodeChangeStamp !== undefined && !lastTickFailed) {
      try {
        const stamp = await this.changeStampStore.getMeshNodeChangeStamp(this.meshName, signal);
        if (!canStartDiscovery()) return;
        const liveOwners =
          this.leaseTracker === undefined
            ? 0
            : await this.leaseTracker.getLiveOwnerSetVersion(signal);
        if (
          this.lastStamp === stamp &&
          this.lastLiveOwnerSetVersion === liveOwners &&
          this.reconciler.localPublicationReady
        ) {
          return;
        }
        const tickFailed = await this.runReconcile(canStartDiscovery, signal);
        if (!tickFailed) {
          this.lastStamp = stamp;
          this.lastLiveOwnerSetVersion = liveOwners;
        }
        return;
      } catch {
        // A failed stamp read degrades to a full reconcile tick.
      }
    }

    if (!canStartDiscovery()) return;
    await this.runReconcile(canStartDiscovery, signal);
    this.lastStamp = undefined;
    this.lastLiveOwnerSetVersion = undefined;
  }

  private async runReconcile(
    canStartDiscovery: () => boolean,
    signal?: AbortSignal
  ): Promise<boolean> {
    try {
      await this.reconciler.tick(signal, canStartDiscovery);
      this.lastTickFailed = this.reconciler.storeFailed;
      return this.lastTickFailed;
    } finally {
      this.onReconciled?.();
    }
  }

  private scheduleNext(controller: AbortController): void {
    if (this.controller !== controller || controller.signal.aborted) {
      return;
    }
    this.timer = this.setTimer(() => {
      this.timer = undefined;
      void this.tick()
        .catch(() => undefined)
        .finally(() => this.scheduleNext(controller));
    }, this.options.pollingIntervalMs);
  }
}
