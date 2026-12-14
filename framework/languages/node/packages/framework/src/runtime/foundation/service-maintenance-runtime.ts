import { scheduleDeadline } from '../execution/deadline-timer';
import { startOutsideStateLane, ZLinkStateLane } from '../execution/state-lane';

export type ServiceMaintenanceKind = 'retire' | 'shutdown';
export type ServiceMaintenanceState =
  'serving' | 'preparing' | 'retiring' | 'draining' | 'completed' | 'blocked' | 'forceStopped';

export interface ServiceRelocationUnit {
  readonly id: string;
  readonly ready: () => boolean;
  readonly relocate: (signal: AbortSignal) => Promise<void>;
}

export interface ServiceMaintenanceSnapshot {
  readonly kind?: ServiceMaintenanceKind;
  readonly state: ServiceMaintenanceState;
  readonly queued: number;
  readonly activeOutbound: number;
  readonly terminalError?: unknown;
}

export interface ServiceMaintenanceOptions {
  readonly preflight: (kind: ServiceMaintenanceKind, signal: AbortSignal) => Promise<boolean>;
  readonly publishState: (state: 'retiring' | 'draining') => void;
  readonly forceStop: () => Promise<void> | void;
}

/** Owns first-intent-wins maintenance admission and terminal observation. */
export class ServiceMaintenanceRuntime {
  private readonly lane = new ZLinkStateLane();
  private readonly batches: ServiceRelocationUnit[][] = [[]];
  private readonly observers = new Set<(snapshot: ServiceMaintenanceSnapshot) => void>();
  private activeOutbound = 0;
  private state: ServiceMaintenanceState = 'serving';
  private kind?: ServiceMaintenanceKind;
  private terminalError?: unknown;
  private operation?: Promise<ServiceMaintenanceSnapshot>;

  constructor(private readonly options: ServiceMaintenanceOptions) {}

  enqueue(unit: ServiceRelocationUnit): void {
    this.validateEnqueue([unit]);
    this.batches.at(-1)!.push(unit);
    this.publish();
  }

  enqueueBatch(units: readonly ServiceRelocationUnit[]): void {
    this.validateEnqueue(units);
    if (units.length === 0) return;
    this.batches.push([...units]);
    this.publish();
  }

  private validateEnqueue(units: readonly ServiceRelocationUnit[]): void {
    if (this.state !== 'serving' && this.state !== 'preparing' && this.state !== 'retiring') {
      throw new Error('Maintenance admission is sealed.');
    }
    if (units.some((unit) => unit.id.length === 0)) {
      throw new TypeError('Relocation unit identity must be valid.');
    }
  }

  observe(observer: (snapshot: ServiceMaintenanceSnapshot) => void): () => void {
    this.observers.add(observer);
    observer(this.snapshot());
    return () => this.observers.delete(observer);
  }

  start(
    kind: ServiceMaintenanceKind,
    deadlineMs: number,
    stopStartingSignal?: AbortSignal,
    abortSignal?: AbortSignal
  ): Promise<ServiceMaintenanceSnapshot> {
    if (this.operation !== undefined) return this.operation;
    if (!Number.isFinite(deadlineMs) || deadlineMs < 0) {
      throw new RangeError('Maintenance deadline must be non-negative and finite.');
    }
    this.kind = kind;
    let resolve!: (snapshot: ServiceMaintenanceSnapshot) => void;
    let reject!: (error: unknown) => void;
    const operation = new Promise<ServiceMaintenanceSnapshot>((complete, fail) => {
      resolve = complete;
      reject = fail;
    });
    // Install first: publishing the synchronous preparing transition can
    // re-enter start(), which must observe this first intent rather than
    // create a second maintenance operation.
    this.operation = operation;
    void this.run(kind, deadlineMs, stopStartingSignal, abortSignal).then(resolve, reject);
    return operation;
  }

  snapshot(): ServiceMaintenanceSnapshot {
    return this.snapshotCore();
  }

  private snapshotCore(): ServiceMaintenanceSnapshot {
    return {
      ...(this.kind === undefined ? {} : { kind: this.kind }),
      state: this.state,
      queued: this.batches.reduce((total, batch) => total + batch.length, 0),
      activeOutbound: this.activeOutbound,
      ...(this.terminalError === undefined ? {} : { terminalError: this.terminalError })
    };
  }

  private async run(
    kind: ServiceMaintenanceKind,
    deadlineMs: number,
    stopStartingSignal?: AbortSignal,
    abortSignal?: AbortSignal
  ): Promise<ServiceMaintenanceSnapshot> {
    const controller = new AbortController();
    const timer = scheduleDeadline(
      () => controller.abort(new Error('Maintenance deadline exceeded.')),
      deadlineMs
    );
    const abort = () => controller.abort(abortSignal?.reason);
    if (abortSignal?.aborted === true) {
      abort();
    } else {
      abortSignal?.addEventListener('abort', abort, { once: true });
    }
    try {
      this.transition('preparing');
      if (!(await this.options.preflight(kind, controller.signal))) {
        return await this.transitionAsync('blocked');
      }
      if (kind === 'retire') {
        this.options.publishState('retiring');
        await this.transitionAsync('retiring');
        await this.runUnits(controller.signal, stopStartingSignal);
      }
      this.options.publishState('draining');
      await this.transitionAsync('draining');
      return await this.transitionAsync('completed');
    } catch (error) {
      const blocked = await this.lane.run(() => {
        this.terminalError = error;
        return this.state === 'preparing';
      });
      if (blocked) {
        return await this.transitionAsync('blocked');
      } else {
        await this.options.forceStop();
        return await this.transitionAsync('forceStopped');
      }
    } finally {
      timer.cancel();
      abortSignal?.removeEventListener('abort', abort);
    }
  }

  private async runUnits(signal: AbortSignal, stopStartingSignal?: AbortSignal): Promise<void> {
    // Host relocation flow §7: a later batch starts only after this batch settles successfully.
    for (const batch of this.batches) {
      await this.runBatch(batch, signal, stopStartingSignal);
    }
  }

  private async runBatch(
    batch: ServiceRelocationUnit[],
    signal: AbortSignal,
    stopStartingSignal?: AbortSignal
  ): Promise<void> {
    const pending = new Set<Promise<void>>();
    // A unit failure is recorded before its promise leaves `pending`, so no
    // failure is lost. Every started unit runs to its own terminal before the
    // first failure is reported: the host result follows the settled
    // authority of each unit (spec 30 §13).
    const failures: unknown[] = [];
    const reportFailure = async (): Promise<void> => {
      if (failures.length === 0) return;
      await Promise.allSettled(pending);
      throw failures[0];
    };
    for (;;) {
      await reportFailure();
      const queued = await this.lane.run(() => batch.length > 0);
      if (!queued && pending.size === 0) {
        await reportFailure();
        return;
      }
      signal.throwIfAborted();
      if (stopStartingSignal?.aborted === true) {
        await Promise.allSettled(pending);
        await reportFailure();
        stopStartingSignal.throwIfAborted();
      }
      let admitted = false;
      for (let index = 0; ;) {
        if (stopStartingSignal?.aborted === true) break;
        const unit = await this.lane.run(() => batch.at(index));
        if (unit === undefined) break;
        if (!unit.ready()) {
          index++;
          continue;
        }
        const claim = await this.lane.run(() => {
          const current = batch.indexOf(unit);
          if (current < 0) return { claimed: false };
          batch.splice(current, 1);
          this.activeOutbound++;
          return { claimed: true, publication: this.publishCore() };
        });
        if (!claim.claimed || claim.publication === undefined) continue;
        admitted = true;
        let running!: Promise<void>;
        running = startOutsideStateLane(() =>
          unit
            .relocate(signal)
            .catch((error: unknown) => {
              failures.push(error);
            })
            .finally(async () => {
              const publication = await this.lane.run(() => {
                this.activeOutbound--;
                pending.delete(running);
                return this.publishCore();
              });
              this.notify(publication);
            })
        );
        pending.add(running);
        this.notify(claim.publication);
      }
      if (pending.size === 0) {
        await reportFailure();
        if (!admitted && (await this.lane.run(() => batch.length > 0))) {
          throw new Error('No relocation unit is ready to start.');
        }
      } else {
        await Promise.race(pending);
      }
    }
  }

  private transition(state: ServiceMaintenanceState): void {
    this.state = state;
    this.publish();
  }

  private async transitionAsync(
    state: ServiceMaintenanceState
  ): Promise<ServiceMaintenanceSnapshot> {
    const publication = await this.lane.run(() => {
      this.state = state;
      return this.publishCore();
    });
    this.notify(publication);
    return publication.snapshot;
  }

  private publish(): void {
    this.notify(this.publishCore());
  }

  private publishCore(): {
    readonly snapshot: ServiceMaintenanceSnapshot;
    readonly observers: readonly ((snapshot: ServiceMaintenanceSnapshot) => void)[];
  } {
    return { snapshot: this.snapshotCore(), observers: [...this.observers] };
  }

  private notify(publication: {
    readonly snapshot: ServiceMaintenanceSnapshot;
    readonly observers: readonly ((snapshot: ServiceMaintenanceSnapshot) => void)[];
  }): void {
    for (const observer of publication.observers) observer(publication.snapshot);
  }
}
