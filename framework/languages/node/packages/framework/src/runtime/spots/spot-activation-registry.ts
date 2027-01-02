import {
  type RoutingId,
  type Type,
  type ZLinkSpot,
  type ZLinkSpotInfo,
  ZLinkSpotCloseReason,
  ZLinkSpotCreateState
} from '../../contracts';

import { createAbortError } from '../abort';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { ZLinkSpotActivation } from './spot-activation-state';
import type { ZLinkLocalSpotCreateResult } from './spot-manager-internal-contracts';
const DEFAULT_ACTIVE_ACTIVATION_BATCH_SIZE = 64;

export { ZLinkSpotActivation } from './spot-activation-state';

export interface ZLinkSpotCreationAttempt {
  readonly isDiscarded: boolean;
  attachActivation(activation: ZLinkSpotActivation): boolean;
  publish(): ZLinkSpotActivation | undefined;
  discard(): ZLinkSpotActivation | undefined;
}

interface PendingSpotActivation {
  readonly spotType: Type<ZLinkSpot>;
  state: 'active' | 'published' | 'discarded';
  activation: ZLinkSpotActivation | undefined;
  ready: Promise<ZLinkLocalSpotCreateResult>;
  tracked?: Promise<ZLinkLocalSpotCreateResult>;
  readonly attempt: ZLinkSpotCreationAttempt;
}

export interface ZLinkSpotActivationOperation {
  readonly owner: boolean;
  readonly ready: Promise<ZLinkLocalSpotCreateResult>;
  readonly attempt?: ZLinkSpotCreationAttempt;
}

export interface ZLinkSpotCloseOperation {
  readonly activation: ZLinkSpotActivation;
  /** Resolves to `false` when a post-quiescence occupancy recheck aborted the close. */
  readonly ready: Promise<boolean>;
  readonly started: boolean;
}

export class ZLinkSpotActivationRegistry {
  private nextId = 1;
  private readonly activations = new Map<string, ZLinkSpotActivation>();
  private readonly staged = new Set<string>();
  // The Store reservation owns a staged Spot until publication, even after detach.
  private readonly unpublished = new WeakSet<ZLinkSpotActivation>();
  private readonly stagedAttempts = new Map<string, PendingSpotActivation>();
  private readonly pending = new Map<string, PendingSpotActivation>();
  private readonly closing = new Map<string, ZLinkSpotCloseOperation>();
  private readonly failedClose = new Set<string>();
  private readonly emptyWaiters = new Set<() => void>();
  private activeScan: Iterator<ZLinkSpotActivation> | undefined;

  constructor(private readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics) {}

  private recordPopulation(activation: ZLinkSpotActivation, delta: number): void {
    this.metrics?.recordSpotCount(activation.meshName, activation.domain.kind, delta);
  }

  allocateSpotId(meshName: string): RoutingId {
    let spotId: RoutingId;
    do {
      spotId = `spot-${this.nextId}`;
      this.nextId += 1;
    } while (this.activations.has(spotActivationKey(meshName, spotId)));
    return spotId;
  }

  resolve(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(meshName, spotId);
    return this.staged.has(key) || this.stagedAttempts.has(key) || this.pending.has(key)
      ? undefined
      : this.activations.get(key);
  }

  /** Includes a Spot whose move is committed and that is not published here yet. */
  resolveRelocated(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(meshName, spotId);
    return this.pending.has(key) ? undefined : this.activations.get(key);
  }

  resolveUnique(spotId: RoutingId): ZLinkSpotActivation | undefined {
    const matches = [...this.activations.values()].filter(
      (activation) =>
        String(activation.spotId) === String(spotId) &&
        this.has(activation.meshName, activation.spotId)
    );
    return matches.length === 1 ? matches[0] : undefined;
  }

  has(meshName: string, spotId: RoutingId): boolean {
    return this.resolve(meshName, spotId) !== undefined;
  }

  list(meshName: string): readonly ZLinkSpotInfo[] {
    return [...this.activations.values()]
      .filter((activation) => {
        if (activation.meshName !== meshName) return false;
        return this.has(activation.meshName, activation.spotId);
      })
      .map((activation) => String(activation.spotId))
      .sort((left, right) => left.localeCompare(right))
      .map((spotId) => ({ spotId }));
  }

  activeCount(meshName: string): number {
    let count = 0;
    for (const activation of this.activations.values()) {
      if (
        activation.meshName === meshName &&
        !activation.isRelocated &&
        this.has(activation.meshName, activation.spotId)
      ) {
        count += 1;
      }
    }
    return count;
  }

  activeActivations(): readonly ZLinkSpotActivation[] {
    return [...this.activations.values()];
  }

  canReleaseLocation(activation: ZLinkSpotActivation): boolean {
    const current = this.activationForClose(activation.meshName, activation.spotId);
    return !this.unpublished.has(activation) && (current === undefined || current === activation);
  }

  activationForClose(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    return this.activations.get(spotActivationKey(meshName, spotId));
  }

  finishClose(meshName: string, spotId: RoutingId, expected?: ZLinkSpotActivation): void {
    const key = spotActivationKey(meshName, spotId);
    const activation = this.activations.get(key);
    if (expected !== undefined && activation !== expected) return;
    if (activation !== undefined) {
      this.activations.delete(key);
      this.recordPopulation(activation, -1);
      if (this.stagedAttempts.get(key)?.activation === activation) {
        this.stagedAttempts.delete(key);
      }
    }
    this.staged.delete(key);
    this.failedClose.delete(key);
    this.resolveEmptyWaiters();
  }

  hasActiveActivations(): boolean {
    return this.activations.size > 0;
  }

  nextActiveActivationBatch(
    limit: number = DEFAULT_ACTIVE_ACTIVATION_BATCH_SIZE
  ): readonly ZLinkSpotActivation[] {
    if (!Number.isInteger(limit) || limit <= 0)
      throw new RangeError('Activation scan limit must be positive.');
    if (this.activations.size === 0) {
      this.activeScan = undefined;
      return [];
    }
    this.activeScan ??= this.activations.values();
    const batch: ZLinkSpotActivation[] = [];
    while (batch.length < limit) {
      const next = this.activeScan.next();
      if (next.done !== true) {
        batch.push(next.value);
        continue;
      }
      this.activeScan = this.activations.values();
      break;
    }
    return batch;
  }

  closingOperation(meshName: string, spotId: RoutingId): ZLinkSpotCloseOperation | undefined {
    return this.closing.get(spotActivationKey(meshName, spotId));
  }

  whenEmpty(signal?: AbortSignal): Promise<void> {
    if (this.isEmpty()) return Promise.resolve();
    if (signal?.aborted === true) return Promise.reject(createAbortError());
    return new Promise<void>((resolve, reject) => {
      const complete = () => {
        signal?.removeEventListener('abort', abort);
        resolve();
      };
      const abort = () => {
        this.emptyWaiters.delete(complete);
        reject(createAbortError());
      };
      this.emptyWaiters.add(complete);
      signal?.addEventListener('abort', abort, { once: true });
    });
  }

  registerPreparing(activation: ZLinkSpotActivation): void {
    this.registerIncarnation(activation);
  }

  register(activation: ZLinkSpotActivation): ZLinkSpotActivation | undefined {
    return this.registerIncarnation(activation);
  }

  private registerIncarnation(activation: ZLinkSpotActivation): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(activation.meshName, activation.spotId);
    const existing = this.activations.get(key);
    if (existing !== undefined && existing !== activation) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
        `Spot '${activation.spotId}' was activated more than once.`
      );
    }
    if (existing === undefined) {
      this.activations.set(key, activation);
      this.recordPopulation(activation, 1);
    }
    return this.staged.has(key) || this.stagedAttempts.has(key) ? undefined : activation;
  }

  stage(meshName: string, spotId: RoutingId): void {
    this.staged.add(spotActivationKey(meshName, spotId));
  }

  publish(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(meshName, spotId);
    this.staged.delete(key);
    return this.activations.get(key);
  }

  detachRelocated(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(meshName, spotId);
    if (this.pending.has(key) || this.closing.has(key)) {
      throw new Error(`Spot '${String(spotId)}' cannot detach while lifecycle work is pending.`);
    }
    const activation = this.activations.get(key);
    if (activation === undefined) return undefined;
    this.activations.delete(key);
    this.staged.delete(key);
    this.failedClose.delete(key);
    this.recordPopulation(activation, -1);
    this.resolveEmptyWaiters();
    return activation;
  }

  abandonStage(meshName: string, spotId: RoutingId): void {
    const key = spotActivationKey(meshName, spotId);
    // A materialized Spot must remain hidden until close cleanup removes it.
    // If materialization failed before registration there is nothing to hide.
    if (!this.activations.has(key)) {
      this.staged.delete(key);
    }
  }

  startClose(
    meshName: string,
    spotId: RoutingId,
    close: (activation: ZLinkSpotActivation) => Promise<void>,
    resourcesReleased: (activation: ZLinkSpotActivation) => boolean,
    reason = ZLinkSpotCloseReason.ExplicitClose
  ): ZLinkSpotCloseOperation | undefined {
    const key = spotActivationKey(meshName, spotId);
    const closing = this.closing.get(key);
    if (closing !== undefined) {
      return { ...closing, started: false };
    }
    const activation = this.activations.get(key);
    if (activation === undefined || !activation.canClose(reason)) {
      return undefined;
    }
    const operation = {} as ZLinkSpotCloseOperation;
    let completed = false;
    const ready = Promise.resolve()
      .then(() => close(activation))
      .then(() => {
        completed = true;
      })
      .finally(() => {
        if (this.closing.get(key) === operation) {
          this.closing.delete(key);
          if (completed || resourcesReleased(activation)) {
            this.activations.delete(key);
            this.staged.delete(key);
            this.recordPopulation(activation, -1);
            this.failedClose.delete(key);
          } else {
            this.failedClose.add(key);
          }
          this.resolveEmptyWaiters();
        }
      })
      .then(() => true);
    Object.assign(operation, { activation, ready, started: true });
    this.closing.set(key, operation);
    return operation;
  }

  getOrBegin(
    meshName: string,
    spotType: Type<ZLinkSpot>,
    spotId: RoutingId,
    create: (attempt: ZLinkSpotCreationAttempt) => Promise<ZLinkLocalSpotCreateResult>,
    options?: { readonly staged?: boolean }
  ): ZLinkSpotActivationOperation {
    const key = spotActivationKey(meshName, spotId);
    const existing = this.activations.get(key);
    if (
      existing !== undefined &&
      !this.pending.has(key) &&
      !this.staged.has(key) &&
      !this.stagedAttempts.has(key)
    ) {
      return {
        owner: false,
        ready: existing.serial.execute(() => {
          if (existing.spotType !== spotType) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
              `Spot '${spotId}' already exists with a different spot type.`
            );
          }
          return { spotId, state: ZLinkSpotCreateState.Existing };
        })
      };
    }

    const pending = this.pending.get(key);
    if (pending === undefined) {
      const staged = options?.staged === true;
      const attempt: ZLinkSpotCreationAttempt = {
        get isDiscarded() {
          return entry.state === 'discarded';
        },
        attachActivation: (activation) => {
          if (entry.state !== 'active' || this.pending.get(key) !== entry) {
            return false;
          }
          this.registerIncarnation(activation);
          entry.activation = activation;
          if (staged) this.unpublished.add(activation);
          return true;
        },
        publish: () => {
          if (entry.state !== 'active' || this.stagedAttempts.get(key) !== entry) return undefined;
          entry.state = 'published';
          this.stagedAttempts.delete(key);
          if (entry.activation === undefined || this.activations.get(key) !== entry.activation) {
            return undefined;
          }
          this.unpublished.delete(entry.activation);
          return this.publish(meshName, spotId);
        },
        discard: () => {
          if (entry.state === 'discarded') return entry.activation;
          const wasPublished = entry.state === 'published';
          entry.state = 'discarded';
          if (this.pending.get(key) === entry) {
            this.pending.delete(key);
          }
          if (this.stagedAttempts.get(key) === entry) {
            this.stagedAttempts.delete(key);
          }
          if (
            !wasPublished &&
            entry.activation !== undefined &&
            this.activations.get(key) === entry.activation
          ) {
            this.activations.delete(key);
            this.failedClose.delete(key);
            this.recordPopulation(entry.activation, -1);
          }
          this.resolveEmptyWaiters();
          return entry.activation;
        }
      };
      // Install ownership before the factory can suspend or observe cancellation.
      const ready = Promise.resolve().then(() => create(attempt));
      const entry: PendingSpotActivation = {
        spotType,
        state: 'active',
        activation: undefined,
        attempt,
        ready
      };
      this.pending.set(key, entry);
      if (staged) this.stagedAttempts.set(key, entry);
      const tracked = ready.finally(() => {
        if (this.pending.get(key) === entry) {
          this.pending.delete(key);
          this.resolveEmptyWaiters();
        }
      });
      entry.tracked = tracked;
      return { owner: true, ready: tracked, attempt };
    }
    if (pending.spotType !== spotType) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
        `Spot '${spotId}' is being created with a different spot type.`
      );
    }
    return {
      owner: false,
      ready: pending.ready.then((result) =>
        result.state === ZLinkSpotCreateState.Created
          ? { spotId, state: ZLinkSpotCreateState.Existing }
          : { spotId, state: result.state, reply: result.reply }
      )
    };
  }

  discardPending(meshName: string, spotId: RoutingId): ZLinkSpotActivation | undefined {
    const key = spotActivationKey(meshName, spotId);
    const pending = this.pending.get(key);
    const staged = this.stagedAttempts.get(key);
    const detachedPending = pending?.attempt.discard();
    const detachedStaged =
      staged !== undefined && staged !== pending ? staged.attempt.discard() : undefined;
    return detachedPending ?? detachedStaged;
  }

  detachDiscardedPending(
    meshName: string,
    spotId: RoutingId,
    ready: Promise<ZLinkLocalSpotCreateResult>
  ): boolean {
    const key = spotActivationKey(meshName, spotId);
    const pending = this.pending.get(key);
    if (pending === undefined || (pending.ready !== ready && pending.tracked !== ready)) {
      return false;
    }
    pending.attempt.discard();
    return true;
  }

  private isEmpty(): boolean {
    return (
      this.activations.size === 0 &&
      this.pending.size === 0 &&
      this.stagedAttempts.size === 0 &&
      this.closing.size === 0
    );
  }

  private resolveEmptyWaiters(): void {
    if (!this.isEmpty()) return;
    for (const resolve of this.emptyWaiters) resolve();
    this.emptyWaiters.clear();
  }
}

function spotActivationKey(meshName: string, spotId: RoutingId): string {
  return `${meshName}\0${String(spotId)}`;
}
