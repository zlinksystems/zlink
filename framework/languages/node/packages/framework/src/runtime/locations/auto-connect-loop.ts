import {
  zlinkRuntimeDefaultLocationOptions,
  type ZLinkLocationOptionOverrides
} from '../../contracts/Locations/Options';
import type { ZLinkDomainLocationStore as ZLinkLocationStore } from './domain-store-contract';
import type { ZLinkOwnerLeaseTracker } from './lease-tracker';
import type { ZLinkAutoConnectLocal } from './auto-connect-types';
import {
  isIndeterminateLocationStoreFailure,
  isLocationStoreCancellation
} from './location-store-failure';
import type { ZLinkAutoConnectReconciler } from './auto-connect-reconciler';
import { scheduleDeadline } from '../execution/deadline-timer';

export interface ZLinkAutoConnectLoopOptions {
  readonly reconciler: ZLinkAutoConnectReconciler;
  readonly local: ZLinkAutoConnectLocal;
  readonly options?: ZLinkLocationOptionOverrides;
  readonly changeStampStore?: Pick<ZLinkLocationStore, 'getMeshNodeChangeStamp'>;
  readonly leaseTracker?: ZLinkOwnerLeaseTracker;
  readonly setTimer?: (callback: () => void, delayMs: number) => unknown;
  readonly clearTimer?: (handle: unknown) => void;
}

export class ZLinkAutoConnectLoop {
  private readonly reconciler: ZLinkAutoConnectReconciler;
  private readonly options: Required<ZLinkLocationOptionOverrides>;
  private readonly meshName: string;
  private readonly changeStampStore?: Pick<ZLinkLocationStore, 'getMeshNodeChangeStamp'>;
  private readonly leaseTracker?: ZLinkOwnerLeaseTracker;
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
      if (!controller.signal.aborted) await this.runReconcile(controller.signal);
    });
  }

  async stop(signal?: AbortSignal): Promise<void> {
    await this.prepareTransportShutdown();
    await this.finishTransportShutdown(signal);
  }

  async prepareTransportShutdown(): Promise<void> {
    const controller = this.controller;
    this.controller = undefined;
    if (controller !== undefined) {
      controller.abort();
    }
    if (this.timer !== undefined) {
      this.clearTimer(this.timer);
      this.timer = undefined;
    }
    await this.inFlightTick;
    this.reconciler.disconnectPeers();
  }

  async finishTransportShutdown(signal?: AbortSignal): Promise<void> {
    await this.reconciler.unpublishLocal(signal);
  }

  async tick(signal?: AbortSignal): Promise<void> {
    const controller = this.controller;
    const tickSignal =
      controller === undefined
        ? signal
        : signal === undefined
          ? controller.signal
          : AbortSignal.any([signal, controller.signal]);
    await this.enqueueTick(async () => {
      if (tickSignal?.aborted !== true) await this.tickCore(tickSignal);
    });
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

  private async tickCore(signal?: AbortSignal): Promise<void> {
    if (this.changeStampStore?.getMeshNodeChangeStamp !== undefined && !this.lastTickFailed) {
      let observation: { stamp: bigint | undefined; liveOwners: number } | undefined;
      try {
        const stamp = await this.changeStampStore.getMeshNodeChangeStamp(this.meshName, signal);
        const liveOwners =
          this.leaseTracker === undefined
            ? 0
            : await this.leaseTracker.getLiveOwnerSetVersion(signal);
        observation = { stamp, liveOwners };
      } catch (error) {
        if (!isIndeterminateLocationStoreFailure(error, signal)) {
          if (isLocationStoreCancellation(error, signal)) return;
          throw error;
        }
        // A failed stamp or lease lookup degrades to a full reconcile tick.
      }
      if (signal?.aborted === true) return;
      if (observation !== undefined) {
        const { stamp, liveOwners } = observation;
        if (
          this.lastStamp === stamp &&
          this.lastLiveOwnerSetVersion === liveOwners &&
          this.reconciler.localPublicationReady
        ) {
          return;
        }
        const tickFailed = await this.runReconcile(signal);
        if (!tickFailed) {
          this.lastStamp = stamp;
          this.lastLiveOwnerSetVersion = liveOwners;
        }
        return;
      }
    }

    await this.runReconcile(signal);
    this.lastStamp = undefined;
    this.lastLiveOwnerSetVersion = undefined;
  }

  private async runReconcile(signal?: AbortSignal): Promise<boolean> {
    await this.reconciler.tick(signal);
    this.lastTickFailed = this.reconciler.storeFailed;
    return this.lastTickFailed;
  }

  private scheduleNext(controller: AbortController): void {
    if (this.controller !== controller || controller.signal.aborted) {
      return;
    }
    this.timer = this.setTimer(() => {
      this.timer = undefined;
      void this.tick(controller.signal)
        .catch(() => undefined)
        .finally(() => this.scheduleNext(controller));
    }, this.options.pollingIntervalMs);
  }
}
