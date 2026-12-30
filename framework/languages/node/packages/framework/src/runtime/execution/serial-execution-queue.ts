import { FrameworkContextField, runOutsideFrameworkContext } from '../framework-context';
import { bindFlowContext } from '../diagnostics/flow-context';
import type { ZLinkExecutionPolicy } from '../admission';
import type { ApplicationJobPermitPort } from '../application-jobs/contracts';
import {
  currentApplicationJobPermit,
  bindApplicationJobPermit
} from '../application-jobs/application-job-queue-scope';
import { macrotaskBoundary } from '../abort';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import {
  diagnosticWorkName,
  guardStateLaneCompletion,
  isStructuralGuardEnabled,
  trackDiagnosticCompletion
} from './state-lane';

export type ZLinkSerialWorkLane = 'application' | 'lifecycle';

export interface ZLinkSerialWorkOptions {
  readonly onAdmitted?: () => void;
  /** Transfers an unstarted durable record out of this FIFO in the owner turn. */
  readonly onWithdrawable?: (withdraw: () => boolean) => void;
  readonly lane?: ZLinkSerialWorkLane;
  readonly lifecycleOwner?: ZLinkSerialWorkRecord<unknown>;
  /** The place in the lane of restored work, which runs before the work that waits there. */
  readonly restoredIndex?: number;
}

/** Internal per-owner fairness settings; ingress capacity belongs to the host queue. */
export interface ZLinkSerialSchedulerOptions {
  readonly ownerTimeBudget?: number;
  readonly lifecycleBurstLimit?: number;
}

export const ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS: Required<ZLinkSerialSchedulerOptions> =
  Object.freeze({
    ownerTimeBudget: 10,
    lifecycleBurstLimit: 8
  });

export interface ZLinkSerialWorkRecord<T> {
  readonly acceptedSequence: bigint;
  readonly lane: ZLinkSerialWorkLane;
  readonly lifecycleOwner?: ZLinkSerialWorkRecord<unknown>;
  operation: () => Promise<T> | T;
  readonly context?: unknown;
  readonly packetAdmission?: () => Promise<T> | T;
  resolve(value: T): void;
  reject(reason: unknown): void;
  /** Releases this owner's reservation exactly once after the real terminal. */
  release(): void;
  fail(reason: unknown): void;
}

/** The active lifecycle owner decides which existing application records can run. */
export interface ZLinkSerialLifecycleContext {
  canExecuteApplication(record: ZLinkSerialWorkRecord<unknown>): boolean;
}

/** Readiness work that must complete without claiming the serial owner. */
export interface ZLinkSerialWorkPreparation {
  prepare(signal: AbortSignal): Promise<void>;
  cancel(): void;
}

type SerialWorkRecord<T> = Omit<ZLinkSerialWorkRecord<T>, 'acceptedSequence'> & {
  acceptedSequence: bigint;
  readonly executionOwner?: object;
  readonly operationEnvelope: boolean;
  readonly mailbox?: ZLinkSerialExecutionQueue;
  preparation?: ZLinkSerialWorkPreparation;
  applicationAdmission?: ApplicationJobPermitPort;
  preparationState: 'idle' | 'pending' | 'canceling' | 'ready' | 'failed';
  preparationController?: AbortController;
  preparationError?: unknown;
  readonly restoredIndex: number | undefined;
};

interface ZLinkSerialAdmissionLane {
  readonly records: Array<SerialWorkRecord<unknown>>;
}

const currentLifecycleOperation = new FrameworkContextField<ZLinkSerialWorkRecord<unknown>>();

/**
 * One event-loop serial execution queue per Spot, Actor mailbox, or Stream session.
 * Application work carries the host permit through the queue until the handler starts.
 */
export class ZLinkSerialExecutionQueue {
  readonly application: ZLinkSerialAdmissionLane;
  readonly lifecycle: ZLinkSerialAdmissionLane;
  activeLifecycle?: ZLinkSerialWorkRecord<unknown>;
  private activeRecord?: ZLinkSerialWorkRecord<unknown>;
  private mailboxStarted = 0;

  get runningMailboxStart(): number | undefined {
    return this.activeRecord === undefined ? undefined : this.mailboxStarted;
  }
  /** The admitted node itself owns ready membership; no second readiness flag. */
  private ownerMembership?: SerialWorkRecord<unknown>;
  private readonly ownerTimeBudget: number;
  private readonly lifecycleBurstLimit: number;
  private nextAcceptedSequence = 1n;
  private readonly consumer?: { running: boolean; scheduled: boolean };
  private lifecycleStreak = 0;
  private lifecycleDebt = false;
  private claimStartedAt?: number;
  private closed: boolean | 'pending' | 'destroyed' = false;
  private pendingClose?: Promise<boolean>;
  private executionPolicy?: ZLinkExecutionPolicy;
  private captureExecutionOwner?: () => object | undefined;

  setExecutionPolicy(
    capture: () => ZLinkExecutionPolicy | undefined,
    captureOwner?: () => object | undefined
  ): void {
    this.executionPolicy = capture();
    this.captureExecutionOwner = captureOwner;
  }

  readonly idleWaiters: Array<() => void> = [];

  constructor(
    readonly executeRecord: (record: ZLinkSerialWorkRecord<unknown>) => Promise<void>,
    options: ZLinkSerialSchedulerOptions = {},
    private readonly sharedOwner?: ZLinkSerialExecutionQueue,
    private readonly bindApplicationOperation?: <T>(operation: () => T) => () => T
  ) {
    const configured = { ...ZLINK_DEFAULT_SERIAL_SCHEDULER_OPTIONS, ...options };
    validateNonNegative(configured.ownerTimeBudget, 'ownerTimeBudget');
    validatePositive(configured.lifecycleBurstLimit, 'lifecycleBurstLimit');
    this.application = createLane();
    this.lifecycle = createLane();
    this.ownerTimeBudget = configured.ownerTimeBudget;
    this.lifecycleBurstLimit = configured.lifecycleBurstLimit;
    if (sharedOwner === undefined) this.consumer = { running: false, scheduled: false };
  }

  submit<T>(
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    packetAdmission?: () => Promise<T> | T,
    preparation?: ZLinkSerialWorkPreparation
  ): Promise<T> {
    try {
      return this.admit(operation, options, context, preparation, false, packetAdmission);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  submitDetached<T>(
    operation: () => Promise<T> | T,
    onError: (error: unknown) => void,
    options?: ZLinkSerialWorkOptions,
    context?: unknown
  ): void {
    void this.submit(operation, options, context).catch(onError);
  }

  /**
   * Enqueues a continuation for an already-admitted owner turn.
   */
  submitContinuation<T>(operation: () => Promise<T> | T, context?: unknown): Promise<T> {
    try {
      return this.admit(operation, undefined, context);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  /**
   * Atomically transfers an already-accepted durable FIFO prefix into this
   * owner queue.
   *
   * @internal
   */
  admitDurablePrefix<T>(
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    preparation?: ZLinkSerialWorkPreparation,
    packetAdmission?: () => Promise<T> | T
  ): Promise<T> {
    return this.admit(
      operation,
      { ...options, lane: 'application' },
      context,
      preparation,
      false,
      packetAdmission
    );
  }

  /**
   * Enqueues work that already owns the host-wide application job permit.
   * It remains held through handler terminal completion.
   */
  submitPreAdmitted<T>(
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    packetAdmission?: () => Promise<T> | T,
    preparation?: ZLinkSerialWorkPreparation
  ): Promise<T> {
    const permit = currentApplicationJobPermit();
    // A started handler has returned its permit. A turn it queues is not a durable
    // record, so it must not make the records behind it give up their own permits.
    if (permit?.isReleased === true)
      return this.admit(
        bindApplicationJobPermit(operation),
        options,
        context,
        preparation,
        false,
        packetAdmission
      );
    return this.admit(operation, options, context, preparation, false, packetAdmission, permit);
  }

  /** Holds lifecycle FIFO through an operation result while its application turns can run. */
  submitLifecycleOperation<T>(
    operation: () => Promise<T> | T,
    context?: ZLinkSerialLifecycleContext
  ): Promise<T> {
    return this.admit(operation, { lane: 'lifecycle' }, context, undefined, true);
  }

  /** Admits the owner's terminal turn even after ordinary admission has closed. */
  submitFinal<T>(operation: () => Promise<T> | T): Promise<T> {
    const permit = currentApplicationJobPermit();
    return this.admit(
      permit === undefined ? bindApplicationJobPermit(operation) : operation,
      undefined,
      undefined,
      undefined,
      false,
      undefined,
      permit,
      true
    );
  }

  get diagnosticActive(): boolean {
    return this.activeRecord !== undefined;
  }

  get retainsApplicationForLifecycle(): boolean {
    return this.activeLifecycle?.context !== undefined;
  }

  visitPendingApplication(visitor: (record: ZLinkSerialWorkRecord<unknown>) => void): void {
    for (let index = 0; index < this.application.records.length; index++) {
      const record = this.application.records[index]!;
      if (record.mailbox === undefined) visitor(record);
    }
  }

  discardPendingApplication(error: unknown): void {
    this.discardPendingLane(this.application, error);
  }

  /** Seals the gate and rejects both lanes' unstarted work. */
  discardPending(error: unknown): void {
    this.closeAdmission();
    this.discardPendingLane(this.application, error);
    this.discardPendingLane(this.lifecycle, error);
  }

  private discardPendingLane(lane: ZLinkSerialAdmissionLane, error: unknown): void {
    for (const record of lane.records.splice(0)) {
      if (record.mailbox !== undefined) {
        record.mailbox.ownerMembership = undefined;
        record.mailbox.discardPendingApplication(error);
        continue;
      }
      record.preparationController?.abort(error);
      record.preparation?.cancel();
      (record.context as { release?: () => void } | undefined)?.release?.();
      record.operation = () => undefined;
      record.fail(error);
    }
    if (!this.hasPendingWork) this.resolveIdleWaiters();
  }

  get hasPendingWork(): boolean {
    return (
      this.consumer?.running === true ||
      this.activeRecord !== undefined ||
      this.activeLifecycle !== undefined ||
      this.application.records.length > 0 ||
      this.lifecycle.records.length > 0
    );
  }

  get hasPendingApplicationWork(): boolean {
    return this.activeRecord !== undefined || this.application.records.length > 0;
  }

  whenIdle(): Promise<void> {
    if (!this.hasPendingWork) return Promise.resolve();
    return new Promise((resolve) => this.idleWaiters.push(resolve));
  }

  /** Stops new submissions while allowing the accepted FIFO to finish. */
  close(): Promise<void> {
    this.closeAdmission();
    return this.whenIdle();
  }

  /** Stops admission within the lifecycle operation that owns this queue's close. */
  closeAdmission(): void {
    this.closed = true;
  }

  /**
   * Blocks admission while a lifecycle close is accepted. A permanent close takes precedence.
   * @internal
   */
  async closeAdmissionOnSuccess(accept: () => Promise<void>): Promise<void> {
    if (this.admissionClosed) return await accept();
    let settle!: (accepted: boolean) => void;
    this.pendingClose = new Promise((resolve) => (settle = resolve));
    try {
      this.closed = 'pending';
      await accept().then(() => {
        if (this.closed === 'pending') this.closed = 'destroyed';
      });
      settle(true);
    } catch (error) {
      if (this.closed === 'pending') this.closed = false;
      settle(false);
      throw error;
    } finally {
      this.pendingClose = undefined;
    }
  }

  /** While a lifecycle close waits to be accepted: settles with whether it was. */
  get closeAcceptance(): Promise<boolean> | undefined {
    return this.pendingClose;
  }

  get admissionClosed(): boolean {
    return this.closed !== false;
  }

  admit<T>(
    operation: () => Promise<T> | T,
    options: ZLinkSerialWorkOptions | undefined,
    context?: unknown,
    preparation?: ZLinkSerialWorkPreparation,
    operationEnvelope = false,
    packetAdmission?: () => Promise<T> | T,
    applicationAdmission?: ApplicationJobPermitPort,
    terminal = false
  ): Promise<T> {
    if (this.closed === 'pending') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable,
        'Actor admission is closed while destroy is being accepted.'
      );
    }
    if (this.closed !== false && !(terminal && this.closed === true)) {
      throw createInternalFrameworkException(
        this.closed === 'destroyed'
          ? ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
          : ZLinkFrameworkInternalErrorKind.RequestRejected,
        'The serial execution queue is closed.'
      );
    }
    const lane = options?.lane ?? 'application';
    const target = lane === 'application' ? this.application : this.lifecycle;
    let released = false;
    let resolveResult!: (value: T | PromiseLike<T>) => void;
    let rejectResult!: (reason?: unknown) => void;
    const result = new Promise<T>((resolve, reject) => {
      resolveResult = resolve;
      rejectResult = reject;
    });
    const release = (): void => {
      if (released) return;
      released = true;
      if (this.activeLifecycle === record) {
        this.activeLifecycle = undefined;
        if (this.application.records.length > 0 || this.lifecycle.records.length > 0) {
          this.scheduleDrain();
        } else if (this.consumer?.running !== true) {
          this.resolveIdleWaiters();
        }
      }
    };
    const executionOwner = lane === 'application' ? this.captureExecutionOwner?.() : undefined;
    const boundOperation = bindFlowContext(
      lane === 'application' ? (this.bindApplicationOperation?.(operation) ?? operation) : operation
    );
    const record: SerialWorkRecord<T> = {
      acceptedSequence: 0n,
      lane,
      lifecycleOwner:
        options?.lifecycleOwner ??
        (this.activeLifecycle !== undefined &&
        currentLifecycleOperation.getStore() === this.activeLifecycle
          ? this.activeLifecycle
          : undefined),
      operation: boundOperation,
      executionOwner,
      operationEnvelope,
      context,
      packetAdmission,
      preparation,
      applicationAdmission,
      preparationState: preparation === undefined ? 'ready' : 'idle',
      restoredIndex: options?.restoredIndex,
      resolve: resolveResult,
      reject: rejectResult,
      release,
      fail: (reason) => {
        rejectResult(reason);
        release();
      }
    };
    const previousLength = target.records.length;
    const restoredIndex = options?.restoredIndex;
    let insertAt = previousLength;
    let preceding = target.records.at(-1);
    if (restoredIndex !== undefined) {
      for (let index = 0; index < previousLength; index += 1) {
        const current = target.records[index]!.restoredIndex;
        if (current === undefined || current > restoredIndex) {
          insertAt = index;
          break;
        }
      }
      // Permit release follows execution order, which is the record right before insertAt.
      preceding = insertAt === 0 ? undefined : target.records[insertAt - 1];
    }
    if (applicationAdmission !== undefined)
      record.operation = bindApplicationJobPermit(
        boundOperation,
        () => record.applicationAdmission
      );
    try {
      record.acceptedSequence = this.nextAcceptedSequence;
      if (restoredIndex === undefined) target.records.push(record as SerialWorkRecord<unknown>);
      else target.records.splice(insertAt, 0, record as SerialWorkRecord<unknown>);
      this.nextAcceptedSequence += 1n;
    } catch (error) {
      target.records.length = previousLength;
      record.acceptedSequence = 0n;
      release();
      throw error;
    }
    if (
      applicationAdmission !== undefined &&
      lane === 'application' &&
      (preceding?.preparation !== undefined || preceding?.applicationAdmission?.isReleased === true)
    )
      applicationAdmission.releaseAfterInternalProcessing();
    options?.onAdmitted?.();
    options?.onWithdrawable?.(() => {
      const index = target.records.indexOf(record as SerialWorkRecord<unknown>);
      if (index < 0) return false;
      target.records.copyWithin(index, index + 1);
      target.records.length -= 1;
      record.preparationController?.abort(
        new Error('Durable record transferred to another handoff.')
      );
      record.preparation?.cancel();
      resolveResult(undefined as T);
      release();
      return true;
    });
    this.scheduleDrain();
    return result;
  }

  scheduleDrain(): void {
    if (this.sharedOwner !== undefined) {
      if (this.activeRecord !== undefined) return;
      // Ready membership in the existing owner queue is the only notification state.
      if (this.ownerMembership !== undefined) return;
      {
        // Block-scoped captures keep early returns free of a V8 function context.
        const mailbox = this;
        mailbox.enqueueMailboxTurn(() => mailbox.consumeMailbox());
      }
      return;
    }
    const consumer = this.consumer!;
    if (consumer.scheduled || consumer.running) return;
    {
      // Same block-scoped capture as the mailbox branch above.
      const queue = this;
      const scheduledConsumer = consumer;
      scheduledConsumer.scheduled = true;
      runOutsideFrameworkContext(queueMicrotask, () => {
        scheduledConsumer.scheduled = false;
        void queue.drain();
      });
    }
  }

  /** Notifications carry no payload, admission sequence, result Promise, or host permit. */
  enqueueMailboxTurn(operation: () => void): void {
    const entry: SerialWorkRecord<unknown> = {
      acceptedSequence: 0n,
      lane: 'application',
      mailbox: this,
      operation,
      operationEnvelope: false,
      preparationState: 'ready',
      restoredIndex: undefined,
      resolve: unexpectedMailboxSettlement,
      reject: unexpectedMailboxSettlement,
      release: unexpectedMailboxSettlement,
      fail: unexpectedMailboxSettlement
    };
    const owner = this.sharedOwner!;
    owner.application.records.push(entry);
    this.ownerMembership = entry;
    owner.scheduleDrain();
  }

  /** Called only by the shared scheduler's consumer, never by a producer. */
  private consumeMailbox(): void {
    const record = this.selectNext();
    if (record === undefined) {
      if (!this.hasPendingWork) this.resolveIdleWaiters();
      return;
    }
    if (!this.prepareSelected(record)) return;
    this.takeSelected(record);
    if (record.preparationState === 'failed') {
      record.preparation?.cancel();
      record.fail(record.preparationError);
      this.scheduleDrain();
      return;
    }
    this.mailboxStarted = performance.now();
    this.activeRecord = record;
    // The operation can submit Spot turns, including Yield continuations. Its
    // Actor claim remains held until terminal settlement returns to this gate.
    let terminal: Promise<unknown>;
    try {
      terminal = Promise.resolve(record.operation());
    } catch (error) {
      terminal = Promise.reject(error);
    }
    void terminal.then(
      (value) => this.finishMailbox(record, record.resolve, value),
      (error) => this.finishMailbox(record, record.reject, error)
    );
  }

  private finishMailbox(
    record: SerialWorkRecord<unknown>,
    settle: (value: unknown) => void,
    value: unknown
  ): void {
    this.enqueueMailboxTurn(() => {
      settle(value);
      record.release();
      record.preparation?.cancel();
      this.activeRecord = undefined;
      if (this.selectNext() !== undefined) this.scheduleDrain();
      else if (!this.hasPendingWork) this.resolveIdleWaiters();
    });
  }

  async drain(): Promise<void> {
    const consumer = this.consumer!;
    if (consumer.running) return;
    consumer.running = true;
    let waitingForPreparation = false;
    try {
      for (;;) {
        const record = this.selectNext();
        if (record === undefined) break;
        if (!this.prepareSelected(record)) {
          waitingForPreparation = true;
          break;
        }
        this.takeSelected(record);
        if (record.preparationState === 'failed') {
          record.preparation?.cancel();
          record.fail(record.preparationError);
          continue;
        }
        this.claimStartedAt ??= performance.now();
        try {
          if (record.mailbox !== undefined) {
            record.operation();
          } else if (record.operationEnvelope) {
            try {
              // Only lifecycle work and turns inherited from it carry the lifecycle owner.
              const owner = record.lane === 'lifecycle' ? record : record.lifecycleOwner;
              const outcome =
                owner === undefined
                  ? record.operation()
                  : currentLifecycleOperation.run(owner, record.operation);
              void Promise.resolve(outcome).then(
                (value) => {
                  record.resolve(value);
                  record.release();
                },
                (error) => {
                  record.reject(error);
                  record.release();
                }
              );
            } catch (error) {
              record.fail(error);
            }
          } else {
            await this.executeRecord(record);
          }
        } catch (error) {
          if (record.mailbox !== undefined) throw error;
          record.fail(error);
        } finally {
          record.preparation?.cancel();
        }
        if (this.shouldYield()) {
          this.claimStartedAt = undefined;
          await macrotaskBoundary();
        }
      }
    } finally {
      consumer.running = false;
      this.claimStartedAt = undefined;
      if (!waitingForPreparation && this.selectNext() !== undefined) {
        this.scheduleDrain();
      } else {
        if (!this.hasPendingWork) {
          this.resolveIdleWaiters();
        }
      }
    }
  }

  private prepareSelected(record: SerialWorkRecord<unknown>): boolean {
    const initial = record.applicationAdmission;
    if (initial?.isReleased === true && record.preparation === undefined) {
      let prepared: ApplicationJobPermitPort | undefined;
      record.preparation = {
        prepare: async (signal) => {
          if (initial.reacquire === undefined)
            throw new Error('Accepted ingress requires its host permit source.');
          signal.throwIfAborted();
          prepared = initial.reacquire();
          record.applicationAdmission = prepared;
        },
        cancel: () => prepared?.releaseAfterInternalProcessing()
      };
      record.preparationState = 'idle';
    }
    if (
      record.lane === 'lifecycle' &&
      this.application.records.length > 0 &&
      !this.cancelPreparationForRearbitration(this.application.records[0]!)
    )
      return false;
    if (record.preparationState === 'idle') this.startPreparation(record);
    return record.preparationState !== 'pending' && record.preparationState !== 'canceling';
  }

  private readonly wakeExecution = (): void => this.scheduleDrain();

  selectNext(): SerialWorkRecord<unknown> | undefined {
    const lifecycleOwner = this.activeLifecycle?.context as ZLinkSerialLifecycleContext | undefined;
    let applicationRecord: SerialWorkRecord<unknown> | undefined;
    if (lifecycleOwner === undefined) {
      applicationRecord = this.application.records[0];
    } else {
      // Capture only inside the lifecycle branch; the common path allocates no context.
      const owner = lifecycleOwner;
      applicationRecord = this.application.records.find((record) =>
        owner.canExecuteApplication(record)
      );
    }
    while (applicationRecord !== undefined && applicationRecord.mailbox === undefined) {
      const context = applicationRecord.context as
        | {
            executionPolicy?: ZLinkExecutionPolicy;
            executionOwner?: object;
            release?(): void;
          }
        | undefined;
      const policy = this.executionPolicy ?? context?.executionPolicy;
      const decision = policy?.executionDecision(
        applicationRecord.executionOwner ?? context?.executionOwner,
        this.wakeExecution
      );
      if (decision === 'paused') {
        applicationRecord = undefined;
        break;
      }
      if (decision !== 'lost') break;
      this.takeSelected(applicationRecord);
      applicationRecord.preparationController?.abort();
      applicationRecord.preparation?.cancel();
      context?.release?.();
      applicationRecord.fail(policy!.executionFailure());
      applicationRecord =
        lifecycleOwner === undefined
          ? this.application.records[0]
          : this.application.records.find((record) => lifecycleOwner.canExecuteApplication(record));
    }
    const applicationReady = applicationRecord !== undefined;
    const lifecycleReady = this.activeLifecycle === undefined && this.lifecycle.records.length > 0;
    if (!applicationReady && !lifecycleReady) return undefined;
    if (!applicationReady) {
      return this.lifecycle.records[0]!;
    }
    if (!lifecycleReady) {
      return applicationRecord!;
    }
    if (!this.lifecycleDebt && this.lifecycleStreak < this.lifecycleBurstLimit) {
      return this.lifecycle.records[0]!;
    }
    return applicationRecord!;
  }

  takeSelected(selected: SerialWorkRecord<unknown>): ZLinkSerialWorkRecord<unknown> {
    const record =
      selected.lane === 'lifecycle' ? this.takeLifecycle() : this.takeApplication(selected);
    if (record !== selected) {
      throw new Error('The selected serial work record changed before owner claim.');
    }
    if (selected.mailbox !== undefined) selected.mailbox.ownerMembership = undefined;
    return record;
  }

  private takeLifecycle(): ZLinkSerialWorkRecord<unknown> {
    this.lifecycleStreak += 1;
    if (this.application.records.length > 0 && this.lifecycleStreak >= this.lifecycleBurstLimit) {
      this.lifecycleDebt = true;
    }
    const record = this.lifecycle.records.shift()!;
    this.activeLifecycle = record;
    return record;
  }

  takeApplication(selected: SerialWorkRecord<unknown>): ZLinkSerialWorkRecord<unknown> {
    this.lifecycleStreak = 0;
    this.lifecycleDebt = false;
    if (this.application.records[0] === selected) return this.application.records.shift()!;
    const index = this.application.records.indexOf(selected);
    // A missing record (index -1) still reaches the owner-claim fence in takeSelected.
    const record = this.application.records.at(index)!;
    this.application.records.copyWithin(index, index + 1);
    this.application.records.length = Math.max(0, this.application.records.length - 1);
    return record;
  }

  private startPreparation(record: SerialWorkRecord<unknown>): void {
    const preparation = record.preparation;
    if (preparation === undefined || record.preparationState !== 'idle') return;
    const controller = new AbortController();
    record.preparationController = controller;
    record.preparationError = undefined;
    record.preparationState = 'pending';
    void Promise.resolve()
      .then(() => preparation.prepare(controller.signal))
      .then(
        () => {
          if (record.preparationState === 'canceling' || controller.signal.aborted) {
            preparation.cancel();
            record.preparationState = 'idle';
          } else {
            record.preparationState = 'ready';
          }
          record.preparationController = undefined;
          this.scheduleDrain();
        },
        (error) => {
          if (record.preparationState === 'canceling' || controller.signal.aborted) {
            preparation.cancel();
            record.preparationState = 'idle';
          } else {
            record.preparationError = error;
            record.preparationState = 'failed';
          }
          record.preparationController = undefined;
          this.scheduleDrain();
        }
      );
  }

  /** Returns false while an outstanding readiness attempt is being canceled. */
  private cancelPreparationForRearbitration(record: SerialWorkRecord<unknown>): boolean {
    if (record.preparation === undefined || record.preparationState === 'idle') return true;
    if (record.preparationState === 'ready') {
      record.preparation.cancel();
      record.preparationState = 'idle';
      return true;
    }
    if (record.preparationState === 'failed') return true;
    if (record.preparationState === 'pending') {
      record.preparationState = 'canceling';
      record.preparationController?.abort(
        new Error('Serial work readiness was re-arbitrated by the lifecycle lane.')
      );
    }
    return false;
  }

  private shouldYield(): boolean {
    if (this.ownerTimeBudget === 0 || !this.hasPendingWork) return false;
    return performance.now() - (this.claimStartedAt ?? performance.now()) >= this.ownerTimeBudget;
  }

  resolveIdleWaiters(): void {
    for (let index = 0; index < this.idleWaiters.length; index++) this.idleWaiters[index]!();
    this.idleWaiters.length = 0;
  }
}

if (isStructuralGuardEnabled()) {
  const submit = ZLinkSerialExecutionQueue.prototype.submit;
  ZLinkSerialExecutionQueue.prototype.submit = function <T>(
    this: ZLinkSerialExecutionQueue,
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    packetAdmission?: () => Promise<T> | T
  ): Promise<T> {
    return guardStateLaneCompletion(
      trackDiagnosticCompletion(
        submit.call(this, operation, options, context, packetAdmission) as Promise<T>,
        `serial ${options?.lane ?? 'application'} ${diagnosticWorkName(operation)}`
      ),
      'serial completion'
    );
  };

  const submitPreAdmitted = ZLinkSerialExecutionQueue.prototype.submitPreAdmitted;
  ZLinkSerialExecutionQueue.prototype.submitPreAdmitted = function <T>(
    this: ZLinkSerialExecutionQueue,
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    packetAdmission?: () => Promise<T> | T
  ): Promise<T> {
    return guardStateLaneCompletion(
      trackDiagnosticCompletion(
        submitPreAdmitted.call(this, operation, options, context, packetAdmission) as Promise<T>,
        `serial ${options?.lane ?? 'application'} ${diagnosticWorkName(operation)}`
      ),
      'serial completion'
    );
  };

  const submitContinuation = ZLinkSerialExecutionQueue.prototype.submitContinuation;
  ZLinkSerialExecutionQueue.prototype.submitContinuation = function <T>(
    this: ZLinkSerialExecutionQueue,
    operation: () => Promise<T> | T,
    context?: unknown
  ): Promise<T> {
    return guardStateLaneCompletion(
      trackDiagnosticCompletion(
        submitContinuation.call(this, operation, context) as Promise<T>,
        `serial continuation ${diagnosticWorkName(operation)}`
      ),
      'serial completion'
    );
  };

  const admitDurablePrefix = ZLinkSerialExecutionQueue.prototype.admitDurablePrefix;
  ZLinkSerialExecutionQueue.prototype.admitDurablePrefix = function <T>(
    this: ZLinkSerialExecutionQueue,
    operation: () => Promise<T> | T,
    options?: ZLinkSerialWorkOptions,
    context?: unknown,
    preparation?: ZLinkSerialWorkPreparation,
    packetAdmission?: () => Promise<T> | T
  ): Promise<T> {
    return guardStateLaneCompletion(
      trackDiagnosticCompletion(
        admitDurablePrefix.call(
          this,
          operation,
          options,
          context,
          preparation,
          packetAdmission
        ) as Promise<T>,
        `serial durable ${diagnosticWorkName(operation)}`
      ),
      'serial completion'
    );
  };

  const submitLifecycleOperation = ZLinkSerialExecutionQueue.prototype.submitLifecycleOperation;
  ZLinkSerialExecutionQueue.prototype.submitLifecycleOperation = function <T>(
    this: ZLinkSerialExecutionQueue,
    operation: () => Promise<T> | T
  ): Promise<T> {
    return guardStateLaneCompletion(
      trackDiagnosticCompletion(
        submitLifecycleOperation.call(this, operation) as Promise<T>,
        `serial lifecycle ${diagnosticWorkName(operation)}`
      ),
      'serial completion'
    );
  };

  const whenIdle = ZLinkSerialExecutionQueue.prototype.whenIdle;
  ZLinkSerialExecutionQueue.prototype.whenIdle = function (
    this: ZLinkSerialExecutionQueue
  ): Promise<void> {
    return guardStateLaneCompletion(whenIdle.call(this), 'serial completion');
  };
}

function createLane(): ZLinkSerialAdmissionLane {
  return {
    records: []
  };
}

function unexpectedMailboxSettlement(): never {
  throw new Error('A mailbox notification has no independent terminal result.');
}

function validatePositive(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`${field} must be a positive safe integer.`);
  }
}

function validateNonNegative(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${field} must be a non-negative safe integer.`);
  }
}
