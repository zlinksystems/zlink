import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import { TELEMETRY_INSTRUMENTATION_NAME } from '../diagnostics/message-flow-record';
import { MILLISECONDS_PER_SECOND } from '../diagnostics/runtime-metrics';
import { ZLinkApplicationJobQueueProfile } from '../../contracts/Dispatch';
import {
  DEFAULT_PAUSE_THRESHOLD_PERCENT,
  DEFAULT_RESUME_THRESHOLD_PERCENT,
  APPLICATION_JOB_QUEUE_PERCENT_SCALE,
  isKnownApplicationJobQueueProfile,
  validateApplicationJobQueueMaximum,
  validateApplicationJobQueuePressureThresholds
} from '../../contracts/Configuration/Registration';
import { nodeEffectiveProcessorCount } from '../../contracts/Configuration/InternalDefaults';
import type {
  ApplicationJobOrigin,
  ApplicationJobPermitPort,
  ApplicationJobReceiveRotationPort,
  ApplicationJobQueuePort
} from '../application-jobs/contracts';
import {
  ApplicationJobReceiveFlowController,
  type ApplicationJobReceiveFlowTarget
} from '../application-jobs/receive-flow-controller';

export { nodeEffectiveProcessorCount };

const telemetryLogger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);

export type ApplicationJobQueueProfileValue = 'compact' | 'low_latency' | 'balanced' | 'throughput';

export interface ApplicationJobQueueOptions {
  readonly profile?: ApplicationJobQueueProfileValue;
  readonly maxQueuedApplicationJobs?: bigint;
  readonly pauseThresholdPercent?: number;
  readonly resumeThresholdPercent?: number;
}

export interface ApplicationJobQueueConfiguration {
  readonly configuredProfile: ApplicationJobQueueProfileValue;
  readonly configuredManualMax?: bigint;
  readonly configuredPauseThresholdPercent: number;
  readonly configuredResumeThresholdPercent: number;
  readonly effectiveProcessorCount: bigint;
  readonly effectiveMaxQueuedApplicationJobs: bigint;
  readonly pausePermitCount: bigint;
  readonly resumePermitCount: bigint;
}

export type ApplicationJobQueuePressureState = 'running' | 'paused';

export interface ApplicationJobQueuePressureTransition {
  readonly state: ApplicationJobQueuePressureState;
  readonly sequence: bigint;
}

export interface ApplicationJobQueueSnapshot extends ApplicationJobQueueConfiguration {
  readonly reservedSupplyPermits: bigint;
  readonly queuedApplicationJobs: bigint;
  readonly permitsInUse: bigint;
  readonly peakPermitsInUse: bigint;
  readonly capacityWaiters: bigint;
  readonly capacityWaitCount: bigint;
  readonly capacityWaitDurationSeconds: number;
  readonly pressureState: ApplicationJobQueuePressureState;
  readonly currentPauseDurationSeconds: number;
  readonly runningTransitionCount: bigint;
  readonly pausedTransitionCount: bigint;
  readonly cumulativePauseDurationSeconds: number;
  readonly flowStateConfigFailureCount: bigint;
}

const JOBS_PER_PROCESSOR: Readonly<Record<ApplicationJobQueueProfileValue, bigint>> = {
  compact: 32n,
  low_latency: 64n,
  balanced: 128n,
  throughput: 256n
};

export function resolveApplicationJobQueueConfiguration(
  options: ApplicationJobQueueOptions = {},
  effectiveProcessorCount: () => bigint = () => nodeEffectiveProcessorCount()
): ApplicationJobQueueConfiguration {
  const configuredProfile = options.profile ?? ZLinkApplicationJobQueueProfile.Balanced;
  if (!isKnownApplicationJobQueueProfile(configuredProfile)) {
    throw new TypeError('applicationJobQueueProfile must be a supported profile.');
  }

  const configuredManualMax = options.maxQueuedApplicationJobs;
  validateApplicationJobQueueMaximum(configuredManualMax, (message) => new RangeError(message));

  const processors = effectiveProcessorCount();
  if (typeof processors !== 'bigint' || processors < 1n) {
    throw new RangeError('effectiveProcessorCount must be a positive bigint.');
  }
  const effectiveMax = configuredManualMax ?? JOBS_PER_PROCESSOR[configuredProfile] * processors;
  validateApplicationJobQueueMaximum(
    effectiveMax,
    () => new RangeError('Application job queue profile calculation exceeds the supported range.')
  );

  const configuredPauseThresholdPercent =
    options.pauseThresholdPercent ?? DEFAULT_PAUSE_THRESHOLD_PERCENT;
  const configuredResumeThresholdPercent =
    options.resumeThresholdPercent ?? DEFAULT_RESUME_THRESHOLD_PERCENT;
  validateApplicationJobQueuePressureThresholds(
    configuredPauseThresholdPercent,
    configuredResumeThresholdPercent,
    (message) => new RangeError(message)
  );
  const percentScale = BigInt(APPLICATION_JOB_QUEUE_PERCENT_SCALE);
  const pauseNumerator = effectiveMax * BigInt(configuredPauseThresholdPercent);
  const resumeNumerator = effectiveMax * BigInt(configuredResumeThresholdPercent);

  return Object.freeze({
    configuredProfile,
    configuredManualMax,
    configuredPauseThresholdPercent,
    configuredResumeThresholdPercent,
    effectiveProcessorCount: processors,
    effectiveMaxQueuedApplicationJobs: effectiveMax,
    pausePermitCount: (pauseNumerator + percentScale - 1n) / percentScale,
    resumePermitCount: resumeNumerator / percentScale
  });
}

/** Job memory of one waiting job: 4 KiB plus twice the payload bytes it retains. */
const JOB_MEMORY_BASE_BYTES = 4 * 1024;
const JOB_MEMORY_PAYLOAD_FACTOR = 2;
const JOB_MEMORY_LIMIT_CEILING_BYTES = 512 * 1024 * 1024;
const JOB_MEMORY_LIMIT_DIVISOR = 20n;

const enum QueueCount {
  /** Permits an unpausable source holds before it receives a record. */
  Reserved,
  /** Every job that waits for its handler. */
  Queued,
  /** The part of `Queued` that came from an unpausable source. */
  QueuedUnpausable,
  Peak,
  JobMemoryBytes,
  Size
}

export class ApplicationJobQueuePermit implements ApplicationJobPermitPort {
  detachedForHandlerTurn = false;
  private state: 'idle' | 'reserved' | 'queued' | 'released';
  private payloadBytes = 0;

  constructor(
    private readonly owner: ApplicationJobQueue,
    readonly origin: ApplicationJobOrigin,
    private readonly storage?: ApplicationJobReceiveRotation
  ) {
    this.state = storage === undefined ? 'reserved' : 'idle';
  }

  reserveStorage(): boolean {
    if (this.state !== 'idle') return false;
    this.state = 'reserved';
    this.detachedForHandlerTurn = false;
    return true;
  }

  reacquire(): ApplicationJobPermitPort {
    const permit = this.owner.takeResident(this.origin);
    permit.markApplicationQueued(this.payloadBytes);
    return permit;
  }

  get isReleased(): boolean {
    return this.state === 'released' || this.state === 'idle';
  }

  releaseStorage(): void {
    if (this.storage === undefined || this.state === 'idle') return;
    if (this.state !== 'released')
      throw new Error('Reservation storage still owns queue capacity.');
    this.state = 'idle';
    this.storage.returnIdle(this);
  }

  detachForHandlerTurn(): void {
    this.detachedForHandlerTurn = true;
  }

  markApplicationQueued(payloadBytes: number): void {
    if (this.state !== 'reserved') {
      throw new Error('Application job queue permit is not reserved.');
    }
    this.payloadBytes = payloadBytes;
    this.state = 'queued';
    this.owner.markQueued(this.origin, payloadBytes);
  }

  releaseBeforeHandler(): void {
    if (this.owner.shouldHoldPermitBeforeHandler()) return;
    this.releaseAfterInternalProcessing();
  }

  releaseAfterInternalProcessing(): void {
    const state = this.state;
    if (state === 'released' || state === 'idle') return;
    this.state = 'released';
    if (state === 'queued') this.owner.releaseQueued(this.origin, this.payloadBytes);
    else this.owner.releaseReserved(this.origin, 1);
  }

  releaseUnqueued(): void {
    if (this.state === 'reserved') this.releaseAfterInternalProcessing();
  }
}

/**
 * Connection-owned storage; queue accounting remains with the host queue.
 * The rotation budget is a count reserved from the queue. Only a record that
 * is actually received takes a permit, from the idle storage stack, so a
 * rotation that receives one record touches one permit.
 */
class ApplicationJobReceiveRotation implements ApplicationJobReceiveRotationPort {
  private readonly idle: ApplicationJobQueuePermit[] = [];
  private granted = 0;
  private consumed = 0;

  constructor(
    private readonly owner: ApplicationJobQueue,
    private readonly capacity: number,
    private readonly origin: ApplicationJobOrigin
  ) {}

  tryReserve(): boolean {
    this.releaseUnused();
    this.granted = this.owner.tryReserveCount(this.capacity, this.origin) ?? 0;
    return this.granted > 0;
  }

  reserve(): void {
    this.tryReserve();
  }

  async acquire(signal: AbortSignal): Promise<void> {
    this.releaseUnused();
    this.granted = await new Promise<number>((resolve, reject) => {
      const count = this.owner.acquireCountOrResume(
        resolve,
        reject,
        signal,
        this.origin,
        this.capacity
      );
      if (count !== undefined) resolve(count);
    });
  }

  take(): ApplicationJobQueuePermit | undefined {
    if (this.consumed === this.granted) return undefined;
    this.consumed++;
    const permit = this.idle.pop() ?? new ApplicationJobQueuePermit(this.owner, this.origin, this);
    permit.reserveStorage();
    return permit;
  }

  releaseUnused(): void {
    // Unconsumed budget never became a permit; it returns as a count.
    const unused = this.granted - this.consumed;
    this.granted = 0;
    this.consumed = 0;
    this.owner.releaseReserved(this.origin, unused);
  }

  returnIdle(permit: ApplicationJobQueuePermit): void {
    this.idle.push(permit);
  }
}

interface CapacityWaiter {
  readonly origin: ApplicationJobOrigin;
  readonly requested: number;
  readonly resolve: (count: number) => void;
  readonly reject: (reason: unknown) => void;
  readonly signal?: AbortSignal;
  readonly abort: () => void;
  readonly startedAtMs: number;
  readonly metricsEpoch: bigint;
  active: boolean;
}

/** Five percent of the memory Core uses, at most 512 MiB. Zero or absent means unknown. */
export function jobMemoryLimitBytes(coreMemoryLimitBytes?: bigint): number {
  if (coreMemoryLimitBytes === undefined || coreMemoryLimitBytes <= 0n)
    return JOB_MEMORY_LIMIT_CEILING_BYTES;
  const share = Number(coreMemoryLimitBytes / JOB_MEMORY_LIMIT_DIVISOR);
  return Math.max(1, Math.min(JOB_MEMORY_LIMIT_CEILING_BYTES, share));
}

/**
 * Host-instance owner of the ordinary-ingress queue permit lifecycle.
 * It grants a permit before receive/claim and hands capacity that opens again
 * to the oldest waiter whose source may take it.
 */
export class ApplicationJobQueue implements ApplicationJobQueuePort {
  private localWaiters = 0;
  private localBacklogLogged = false;
  // Doubles hold job memory exactly; public snapshots remain bigint.
  private readonly counts = new Float64Array(QueueCount.Size);
  private readonly limitCount: number;
  private readonly pauseCount: number;
  private readonly resumeCount: number;
  private capacityWaitCount = 0n;
  private capacityWaitDurationSeconds = 0;
  private metricsEpoch = 0n;
  private pressureStateValue: ApplicationJobQueuePressureState = 'running';
  private pressureTransitionSequence = 0n;
  private pauseStartedAtMs?: number;
  private cumulativePauseStartedAtMs?: number;
  private runningTransitionCount = 0n;
  private pausedTransitionCount = 0n;
  private cumulativePauseDurationSeconds = 0;
  private flowStateConfigFailureCount = 0n;
  private readonly pressureListeners = new Set<
    (state: ApplicationJobQueuePressureState, sequence: bigint) => void
  >();
  private readonly waiters: CapacityWaiter[] = [];
  private readonly receiveFlowTargets = new Map<
    object,
    ApplicationJobReceiveFlowTarget<ApplicationJobQueuePressureState>
  >();
  private readonly receiveFlowController: ApplicationJobReceiveFlowController<ApplicationJobQueuePressureState>;

  constructor(
    private readonly configuration: ApplicationJobQueueConfiguration,
    private readonly nowMs: () => number = () => performance.now(),
    private readonly handlerStartGate?: () => boolean,
    private readonly loggerFailureReporter?: (error: unknown) => void,
    private memoryLimitBytes = jobMemoryLimitBytes()
  ) {
    this.limitCount = Number(configuration.effectiveMaxQueuedApplicationJobs);
    this.pauseCount = Number(configuration.pausePermitCount);
    this.resumeCount = Number(configuration.resumePermitCount);
    this.receiveFlowController = new ApplicationJobReceiveFlowController(this, (state) => state);
  }

  /** Startup reads the memory Core uses once, before any source asks for a permit. */
  configureJobMemoryLimit(coreMemoryLimitBytes: bigint | undefined): void {
    this.memoryLimitBytes = jobMemoryLimitBytes(coreMemoryLimitBytes);
  }

  /** Memory of the jobs that wait for their handler. */
  get jobMemoryBytes(): number {
    return this.counts[QueueCount.JobMemoryBytes]!;
  }

  /** Waiting jobs and reserved permits of the sources that cannot be told to pause. */
  get unpausableCount(): number {
    return this.counts[QueueCount.Reserved]! + this.counts[QueueCount.QueuedUnpausable]!;
  }

  shouldHoldPermitBeforeHandler(): boolean {
    return this.handlerStartGate?.() === true;
  }

  createReceiveRotation(
    capacity: number,
    origin: ApplicationJobOrigin
  ): ApplicationJobReceiveRotation {
    if (!Number.isSafeInteger(capacity) || capacity < 1)
      throw new RangeError('Receive capacity must be positive.');
    return new ApplicationJobReceiveRotation(this, capacity, origin);
  }

  tryReserveCount(requested: number, origin: ApplicationJobOrigin): number | undefined {
    if (!this.canGrant(origin) || this.waiters.some(this.canGrantWaiter)) return undefined;
    return this.reserveCount(requested, origin);
  }

  /**
   * Counts a job whose payload is already in memory. Waiting would not free
   * that memory, so neither limit applies.
   */
  takeResident(origin: ApplicationJobOrigin): ApplicationJobQueuePermit {
    this.reserve(1, origin);
    return new ApplicationJobQueuePermit(this, origin);
  }

  registerReceiveFlowTarget(
    identity: object,
    applyState: (state: ApplicationJobQueuePressureState) => void,
    failureSink?: (error: unknown) => void
  ): boolean {
    this.unregisterReceiveFlowTarget(identity);
    const target: ApplicationJobReceiveFlowTarget<ApplicationJobQueuePressureState> = {
      setReceiveFlowState(state) {
        try {
          applyState(state);
        } catch (error) {
          try {
            failureSink?.(error);
          } catch {
            // Diagnostics cannot alter the absolute queue pressure state.
          }
          throw error;
        }
      }
    };
    this.receiveFlowTargets.set(identity, target);
    try {
      const registered = this.receiveFlowController.register(target);
      if (!registered && this.receiveFlowTargets.get(identity) === target) {
        this.receiveFlowTargets.delete(identity);
      }
      return registered;
    } catch (error) {
      if (this.receiveFlowTargets.get(identity) === target) {
        this.receiveFlowTargets.delete(identity);
      }
      throw error;
    }
  }

  unregisterReceiveFlowTarget(identity: object): void {
    const target = this.receiveFlowTargets.get(identity);
    if (target === undefined) return;
    this.receiveFlowTargets.delete(identity);
    this.receiveFlowController.unregister(target);
  }

  acquire(
    signal: AbortSignal | undefined,
    origin: ApplicationJobOrigin
  ): Promise<ApplicationJobQueuePermit> {
    return new Promise((resolve, reject) => {
      const permit = this.acquireOrResume(resolve, reject, signal, origin);
      if (permit !== undefined) resolve(permit);
    });
  }

  acquireOrResume(
    resume: (permit: ApplicationJobQueuePermit) => void,
    reject: (reason: unknown) => void,
    signal: AbortSignal | undefined,
    origin: ApplicationJobOrigin
  ): ApplicationJobQueuePermit | undefined {
    const count = this.acquireCountOrResume(
      () => resume(new ApplicationJobQueuePermit(this, origin)),
      reject,
      signal,
      origin,
      1
    );
    return count === undefined ? undefined : new ApplicationJobQueuePermit(this, origin);
  }

  acquireCountOrResume(
    resume: (count: number) => void,
    reject: (reason: unknown) => void,
    signal: AbortSignal | undefined,
    origin: ApplicationJobOrigin,
    requested: number
  ): number | undefined {
    if (signal?.aborted === true) {
      reject(abortReason(signal));
      return undefined;
    }
    const count = this.tryReserveCount(requested, origin);
    if (count !== undefined) return count;

    const waiter: CapacityWaiter = {
      origin,
      requested,
      resolve: (count) => {
        try {
          resume(count);
        } catch (error) {
          reject(error);
        }
      },
      reject,
      signal,
      abort: () => this.cancel(waiter),
      startedAtMs: this.nowMs(),
      metricsEpoch: this.metricsEpoch,
      active: true
    };
    this.waiters.push(waiter);
    this.capacityWaitCount += 1n;
    const warningCount = this.updateLocalWaiters(origin, 1);
    signal?.addEventListener('abort', waiter.abort, { once: true });
    if (warningCount !== undefined) this.logLocalBacklog(warningCount);
    return undefined;
  }

  snapshot(): ApplicationJobQueueSnapshot {
    const now = this.nowMs();
    return Object.freeze({
      ...this.configuration,
      reservedSupplyPermits: BigInt(this.counts[QueueCount.Reserved]!),
      queuedApplicationJobs: BigInt(this.counts[QueueCount.Queued]!),
      permitsInUse: BigInt(this.permitsInUse()),
      peakPermitsInUse: BigInt(this.counts[QueueCount.Peak]!),
      capacityWaiters: BigInt(this.waiters.length),
      capacityWaitCount: this.capacityWaitCount,
      capacityWaitDurationSeconds: this.capacityWaitDurationSeconds,
      pressureState: this.pressureStateValue,
      currentPauseDurationSeconds: this.pauseDurationAt(now),
      runningTransitionCount: this.runningTransitionCount,
      pausedTransitionCount: this.pausedTransitionCount,
      cumulativePauseDurationSeconds:
        this.cumulativePauseDurationSeconds + this.cumulativePauseDurationAt(now),
      flowStateConfigFailureCount: this.flowStateConfigFailureCount
    });
  }

  resetMetrics(): void {
    this.metricsEpoch += 1n;
    this.counts[QueueCount.Peak] = this.permitsInUse();
    this.capacityWaitCount = 0n;
    this.capacityWaitDurationSeconds = 0;
    this.runningTransitionCount = 0n;
    this.pausedTransitionCount = 0n;
    this.cumulativePauseDurationSeconds = 0;
    this.cumulativePauseStartedAtMs =
      this.pressureStateValue === 'paused' ? this.nowMs() : undefined;
    this.flowStateConfigFailureCount = 0n;
  }

  pressureState(): ApplicationJobQueuePressureState {
    return this.pressureStateValue;
  }

  pressureTransition(): ApplicationJobQueuePressureTransition {
    return {
      state: this.pressureStateValue,
      sequence: this.pressureTransitionSequence
    };
  }

  onPressureStateChange(
    listener: (state: ApplicationJobQueuePressureState, sequence: bigint) => void
  ): () => void {
    this.pressureListeners.add(listener);
    return () => this.pressureListeners.delete(listener);
  }

  recordFlowStateConfigFailure(): void {
    this.flowStateConfigFailureCount += 1n;
  }

  markQueued(origin: ApplicationJobOrigin, payloadBytes: number): void {
    if (origin === 'unpausable') {
      this.subtract(QueueCount.Reserved, 1);
      this.counts[QueueCount.QueuedUnpausable] = this.counts[QueueCount.QueuedUnpausable]! + 1;
    }
    this.counts[QueueCount.Queued] = this.counts[QueueCount.Queued]! + 1;
    this.counts[QueueCount.JobMemoryBytes] =
      this.counts[QueueCount.JobMemoryBytes]! + jobMemoryBytes(payloadBytes);
    this.recordPeak();
    this.evaluatePressure();
  }

  releaseQueued(origin: ApplicationJobOrigin, payloadBytes: number): void {
    this.subtract(QueueCount.Queued, 1);
    if (origin === 'unpausable') this.subtract(QueueCount.QueuedUnpausable, 1);
    this.subtract(QueueCount.JobMemoryBytes, jobMemoryBytes(payloadBytes));
    this.evaluatePressure();
    this.drainWaiters();
  }

  /** A ClientServer reply that waits for room counts as job memory but not as a job. */
  addReplyMemory(payloadBytes: number): void {
    this.counts[QueueCount.JobMemoryBytes] =
      this.counts[QueueCount.JobMemoryBytes]! + jobMemoryBytes(payloadBytes);
  }

  releaseReplyMemory(payloadBytes: number): void {
    this.subtract(QueueCount.JobMemoryBytes, jobMemoryBytes(payloadBytes));
    this.drainWaiters();
  }

  releaseReserved(origin: ApplicationJobOrigin, count: number): void {
    if (origin !== 'unpausable' || count === 0) return;
    this.subtract(QueueCount.Reserved, count);
    this.drainWaiters();
  }

  private subtract(index: QueueCount, amount: number): void {
    const available = this.counts[index]!;
    if (available < amount) throw new Error('Application job queue accounting underflow.');
    this.counts[index] = available - amount;
  }

  private permitsInUse(): number {
    return this.counts[QueueCount.Reserved]! + this.counts[QueueCount.Queued]!;
  }

  private recordPeak(): void {
    const inUse = this.permitsInUse();
    if (inUse > this.counts[QueueCount.Peak]!) this.counts[QueueCount.Peak] = inUse;
  }

  /**
   * The one rule for a new permit. Senders behind `remote` sources can be told
   * to pause, so only job memory stops them; an unpausable source also stops at
   * the effective maximum.
   */
  private canGrant(origin: ApplicationJobOrigin): boolean {
    return (
      this.counts[QueueCount.JobMemoryBytes]! < this.memoryLimitBytes &&
      (origin !== 'unpausable' || this.unpausableCount < this.limitCount)
    );
  }

  private readonly canGrantWaiter = (waiter: CapacityWaiter): boolean =>
    this.canGrant(waiter.origin);

  private reserveCount(requested: number, origin: ApplicationJobOrigin): number {
    const count =
      origin === 'unpausable'
        ? Math.min(requested, this.limitCount - this.unpausableCount)
        : requested;
    this.reserve(count, origin);
    return count;
  }

  /** Only an unpausable source's permits are counted before a record arrives. */
  private reserve(count: number, origin: ApplicationJobOrigin): void {
    if (origin !== 'unpausable') return;
    this.counts[QueueCount.Reserved] = this.counts[QueueCount.Reserved]! + count;
    this.recordPeak();
  }

  private drainWaiters(): void {
    // Job memory alone holds a local job back, so a closed local source closes every source.
    while (this.waiters.length > 0 && this.canGrant('local')) {
      const index = this.waiters.findIndex(this.canGrantWaiter);
      if (index < 0) return;
      const waiter = this.waiters[index]!;
      this.waiters.splice(index, 1);
      waiter.active = false;
      waiter.signal?.removeEventListener('abort', waiter.abort);
      this.recordCompletedWait(waiter);
      waiter.resolve(this.reserveCount(waiter.requested, waiter.origin));
    }
  }

  private cancel(waiter: CapacityWaiter): void {
    if (!waiter.active) return;
    waiter.active = false;
    this.waiters.splice(this.waiters.indexOf(waiter), 1);
    waiter.signal?.removeEventListener('abort', waiter.abort);
    this.recordCompletedWait(waiter);
    waiter.reject(waiter.signal === undefined ? abortError() : abortReason(waiter.signal));
  }

  private recordCompletedWait(waiter: CapacityWaiter): void {
    this.updateLocalWaiters(waiter.origin, -1);
    if (waiter.metricsEpoch !== this.metricsEpoch) return;
    const durationMs = Math.max(0, this.nowMs() - waiter.startedAtMs);
    this.capacityWaitDurationSeconds += durationMs / MILLISECONDS_PER_SECOND;
  }

  private updateLocalWaiters(origin: ApplicationJobOrigin, delta: number): number | undefined {
    if (origin !== 'local') return undefined;
    this.localWaiters += delta;
    if (this.localWaiters === 0) this.localBacklogLogged = false;
    if (!this.localBacklogLogged && this.localWaiters > this.limitCount) {
      this.localBacklogLogged = true;
      return this.localWaiters;
    }
    return undefined;
  }

  private logLocalBacklog(localWaiters: number): void {
    try {
      telemetryLogger.emit({
        eventName: 'zlink.runtime.host.local_job_backlog_exceeded',
        timestamp: new Date(),
        severityNumber: SeverityNumber.WARN,
        severityText: 'WARN',
        body: 'Same-host jobs waiting for a host permit exceeded the application job queue maximum.',
        attributes: {
          source_kind: 'host',
          source_name: 'zlink.runtime.host',
          local_waiters: localWaiters,
          effective_maximum: this.limitCount
        }
      });
    } catch (error) {
      this.loggerFailureReporter?.(error);
    }
  }

  evaluatePressure(): void {
    const queued = this.counts[QueueCount.Queued]!;
    const next =
      this.pressureStateValue === 'running'
        ? queued >= this.pauseCount
          ? 'paused'
          : 'running'
        : queued <= this.resumeCount
          ? 'running'
          : 'paused';
    if (next === this.pressureStateValue) return;

    const now = this.nowMs();
    if (next === 'paused') {
      this.pausedTransitionCount += 1n;
      this.pauseStartedAtMs = now;
      this.cumulativePauseStartedAtMs = now;
    } else {
      this.runningTransitionCount += 1n;
      this.cumulativePauseDurationSeconds += this.cumulativePauseDurationAt(now);
      this.pauseStartedAtMs = undefined;
      this.cumulativePauseStartedAtMs = undefined;
    }
    this.pressureStateValue = next;
    this.pressureTransitionSequence += 1n;
    const sequence = this.pressureTransitionSequence;
    for (const listener of this.pressureListeners) listener(next, sequence);
  }

  private pauseDurationAt(nowMs: number): number {
    if (this.pauseStartedAtMs === undefined) return 0;
    return Math.max(0, nowMs - this.pauseStartedAtMs) / MILLISECONDS_PER_SECOND;
  }

  private cumulativePauseDurationAt(nowMs: number): number {
    if (this.cumulativePauseStartedAtMs === undefined) return 0;
    return Math.max(0, nowMs - this.cumulativePauseStartedAtMs) / MILLISECONDS_PER_SECOND;
  }
}

function jobMemoryBytes(payloadBytes: number): number {
  return JOB_MEMORY_BASE_BYTES + JOB_MEMORY_PAYLOAD_FACTOR * payloadBytes;
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? abortError();
}

function abortError(): Error {
  const error = new Error('Application job queue capacity wait was aborted.');
  error.name = 'AbortError';
  return error;
}
