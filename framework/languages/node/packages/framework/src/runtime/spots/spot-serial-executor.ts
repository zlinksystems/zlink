import type { RunningApplication } from '../host/shutdown-observation';
import { startActorTeardown } from '../actors/actor-runtime-state';
import type { ZLinkExecutionPolicy } from '../admission';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkUserSpotExecutionMode
} from '../../contracts';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { ZLinkActorSerialExecutor } from '../actors';
import { runOutsideZLinkSpotSerialTurn } from '../execution';
import type {
  ZLinkActorHandoffDispatch,
  ZLinkActorHandoffPrefixAdmission,
  ZLinkActorHandoffPrefixRecord
} from '../actors/actor-handoff';
import type {
  ZLinkExecutionBarrier,
  ZLinkExecutionBarrierSeal,
  ZLinkSpotSerialTurn
} from '../execution';
import type {
  ZLinkSerialSchedulerOptions,
  ZLinkSerialWorkOptions
} from '../execution/serial-execution-queue';
import { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';

export type ZLinkSpotPreparationCompletion = 'publication' | 'first-terminal';

export type ZLinkActorPacketTurnDispatch = (
  serial: ZLinkSpotSerialTurnExecutor,
  ...args: Parameters<ZLinkActorHandoffDispatch>
) => ReturnType<ZLinkActorHandoffDispatch>;

class ActorJoinCompletionSealedError extends ZLinkFrameworkException {
  constructor() {
    super(
      ZLinkFrameworkErrorKind.Unavailable,
      'Actor Join completion did not release application dispatch.'
    );
  }
}

/**
 * Owns every application serial unit that belongs to one Spot activation.
 *
 * Node owns these maps synchronously: no Promise boundary occurs while a
 * child is selected, created, or removed.
 */
export class ZLinkSpotSerialExecutor {
  private readonly actorSerials = new Map<string, ZLinkSpotSerialTurnExecutor>();
  private readonly timerSerials = new Map<string, ZLinkSpotSerialTurnExecutor>();
  readonly actorExecutors = new Map<string, ZLinkActorSerialExecutor>();
  private executionBarrier: ZLinkExecutionBarrier | undefined;
  private captureActorExecutionPolicy?: (actorId: string) => ZLinkExecutionPolicy | undefined;
  private captureActorExecutionOwner?: (actorId: string) => object | undefined;

  collectRunning(items: RunningApplication[], name: string): void {
    const owner = String(this.sourceSpotId);
    this.spotSerial.collectRunning(items, owner, 'handler', name);
    for (const [actor, serial] of this.actorSerials)
      serial.collectRunning(items, actor, 'handler', name);
    for (const [timer, serial] of this.timerSerials)
      serial.collectRunning(items, owner, 'timer', timer);
    for (const [actor, executor] of this.actorExecutors) {
      const started = executor.scheduler.runningMailboxStart;
      if (started !== undefined) items.push({ owner: actor, kind: 'handler', name, started });
    }
  }

  setActorExecutionPolicy(
    capture: (actorId: string) => ZLinkExecutionPolicy | undefined,
    captureOwner?: (actorId: string) => object | undefined
  ): void {
    this.captureActorExecutionPolicy = capture;
    this.captureActorExecutionOwner = captureOwner;
    for (const [actorId, executor] of this.actorExecutors)
      executor.scheduler.setExecutionPolicy(
        () => capture(actorId),
        () => captureOwner?.(actorId)
      );
  }

  private closing = false;
  private closePromise: Promise<void> | undefined;
  private preparation?: {
    readonly seal: ZLinkExecutionBarrierSeal;
    readonly complete: (terminal?: () => Promise<void>) => void;
    readonly execution: Promise<void>;
  };

  constructor(
    private readonly spotSerial: ZLinkSpotSerialTurnExecutor,
    private readonly executionMode: ZLinkUserSpotExecutionMode,
    private readonly sourceSpotId: unknown,
    private readonly actorOptions?: ZLinkSerialSchedulerOptions
  ) {}

  setExecutionBarrier(barrier: ZLinkExecutionBarrier): void {
    if (this.executionBarrier !== undefined && this.executionBarrier !== barrier) {
      throw new Error('ZLink Spot serial executor already belongs to another execution barrier.');
    }
    this.executionBarrier = barrier;
    this.spotSerial.setExecutionBarrier(barrier);
    for (const serial of this.actorSerials.values()) serial.setExecutionBarrier(barrier, true);
    for (const serial of this.timerSerials.values()) serial.setExecutionBarrier(barrier);
  }

  get isPreparing(): boolean {
    return this.preparation !== undefined;
  }

  beginPreparation(): void {
    if (this.preparation !== undefined || this.executionBarrier === undefined)
      throw new Error('Activation preparation requires one unowned execution barrier.');
    const barrier = this.executionBarrier;
    const seal = barrier.seal('activation');
    let complete!: (terminal?: () => Promise<void>) => void;
    const terminal = new Promise<(() => Promise<void>) | undefined>((resolve) => {
      complete = resolve;
    });
    // The staging seal itself owns target preparation. No normal preparation
    // item is admitted in addition to this lifecycle owner.
    const execution = this.spotSerial.executeControlLifecycleOperation(
      async () => {
        const finish = await terminal;
        await finish?.();
      },
      {
        canExecuteApplication: (record) =>
          record.context === undefined ||
          (record.context as import('../execution').ZLinkExecutionBarrierClaim).isSuspended ===
            true ||
          !barrier.isCurrent(seal)
      }
    );
    this.preparation = { seal, complete, execution };
  }

  openPreparationAdmission(): void {
    if (this.preparation !== undefined) this.executionBarrier!.abort(this.preparation.seal);
  }

  async finishPreparation(terminal?: () => Promise<void>): Promise<void> {
    const preparation = this.preparation;
    if (preparation === undefined) {
      await terminal?.();
      return;
    }
    preparation.complete(terminal);
    try {
      await preparation.execution;
    } finally {
      if (this.preparation === preparation) {
        this.executionBarrier!.abort(preparation.seal);
        this.preparation = undefined;
      }
    }
  }

  executeSpot<T>(
    operation: () => Promise<T> | T,
    workOptions?: ZLinkSerialWorkOptions
  ): Promise<T> {
    return this.spotSerial.execute(operation, workOptions);
  }

  /** The turn of the Spot's own queue that this call runs in, while that turn holds the gate. */
  get currentSpotTurn(): ZLinkSpotSerialTurn | undefined {
    return this.spotSerial.isCurrentTurn ? this.spotSerial.currentTurn : undefined;
  }

  executeActor<T>(
    actorId: string,
    operation: (serial: ZLinkSpotSerialTurnExecutor) => Promise<T> | T,
    workOptions?: ZLinkSerialWorkOptions,
    capture?: (serial: ZLinkSpotSerialTurnExecutor) => Promise<T> | T,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation
  ): Promise<T> {
    const serial = this.actorSerial(actorId);
    return this.actorExecutor(actorId).execute(
      () => operation(serial),
      workOptions,
      capture === undefined ? undefined : () => capture(serial),
      preparation
    );
  }

  reserveDeferredJoin(
    actorId: string,
    execute: () => Promise<void>,
    onFailure: (error: unknown) => void
  ): (active: boolean) => void {
    let release!: (active: boolean) => void;
    const activation = new Promise<boolean>((resolve) => {
      release = resolve;
    });
    // Each mailbox holds its own FIFO position through completion. A SpotWide
    // member yields its own turn during admission and resumes on the shared gate.
    const barrier = this.actorExecutor(actorId).execute(async () => {
      if (!(await activation)) return;
      await runOutsideZLinkSpotSerialTurn(() =>
        this.executionMode === ZLinkUserSpotExecutionMode.SpotWide
          ? this.spotSerial.executeForMember(execute)
          : execute()
      );
    });
    void barrier.catch(onFailure);
    return release;
  }

  executeTimer<T>(
    timerName: string,
    operation: () => Promise<T> | T,
    workOptions?: ZLinkSerialWorkOptions
  ): Promise<T> {
    return this.timerSerial(timerName).post(operation, workOptions);
  }

  executeActorLifecycle<T>(
    actorId: string,
    operation: () => Promise<T> | T,
    onFailure?: (error: unknown) => T
  ): Promise<T> {
    const executor = this.actorExecutor(actorId);
    const serial = this.actorSerial(actorId);
    if (onFailure === undefined) {
      return executor.execute(() => serial.execute(operation, { lane: 'lifecycle' }), {
        lane: 'lifecycle'
      });
    }
    return executor.execute(
      () =>
        serial.execute(
          async () => {
            try {
              return await operation();
            } catch (error) {
              this.sealActorAfterFailedJoinCompletion(actorId, executor);
              return onFailure(error);
            }
          },
          { lane: 'lifecycle' }
        ),
      { lane: 'lifecycle' }
    );
  }

  sealActorAfterFailedJoinCompletion(
    actorId: string,
    executor = this.actorExecutor(actorId)
  ): void {
    const sealed = new ActorJoinCompletionSealedError();
    executor.scheduler.setExecutionPolicy(() => ({
      executionDecision: () => 'lost',
      executionFailure: () => sealed
    }));
  }

  /** Admits held packets through the same Actor FIFO as ordinary ingress. */
  admitActorPacketPrefix(
    actorId: string,
    records: readonly ZLinkActorHandoffPrefixRecord[],
    dispatch: ZLinkActorPacketTurnDispatch
  ): ZLinkActorHandoffPrefixAdmission {
    const serial = this.actorSerial(actorId);
    const terminals = this.actorExecutor(actorId).admitDurablePrefix(
      records.map((record) => ({
        operation: (executeChild) =>
          record.drain((parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef) =>
            executeChild(() =>
              dispatch(serial, parts, returnResponse, remoteBoundSessionTarget, fallbackActorRef)
            )
          ),
        preparation: record.preparation,
        workOptions: { onWithdrawable: record.onWithdrawable }
      }))
    );
    const settled = terminals.map((terminal, index) =>
      terminal.catch((error) => {
        if (!(error instanceof ActorJoinCompletionSealedError)) throw error;
        // Settle accepted requests through the existing handoff reply path.
        records[index]!.reject(error);
      })
    );
    const terminal = Promise.allSettled(settled).then((outcomes) => {
      const errors = outcomes.flatMap((outcome) =>
        outcome.status === 'rejected' ? [outcome.reason] : []
      );
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1) {
        throw new AggregateError(errors, `Actor '${actorId}' durable prefix replay failed.`);
      }
    });
    return { terminal };
  }

  isTimerExecuting(timerName: string): boolean {
    if (this.executionMode === ZLinkUserSpotExecutionMode.SpotWide) {
      return this.spotSerial.isExecuting;
    }
    return this.timerSerials.get(timerName)?.isExecuting ?? false;
  }

  executeLifecycle<T>(
    operation: () => Promise<T> | T,
    workOptions?: ZLinkSerialWorkOptions
  ): Promise<T> {
    return this.spotSerial.execute(operation, { ...workOptions, lane: 'lifecycle' });
  }

  discardActor(actorId: string, error: unknown): void {
    this.actorExecutors.get(actorId)?.scheduler.discardPendingApplication(error);
    this.actorSerials.get(actorId)?.discardPendingApplication(error);
  }

  discardPendingApplication(error: unknown): void {
    this.spotSerial.discardPendingApplication(error);
    for (const serial of this.actorSerials.values()) serial.discardPendingApplication(error);
    for (const serial of this.timerSerials.values()) serial.discardPendingApplication(error);
    for (const executor of this.actorExecutors.values())
      executor.scheduler.discardPendingApplication(error);
  }

  /**
   * Closes the Actor's admission, then tears it down after its accepted work and after the
   * Spot turn that started the destroy have ended (Actor model §6.8).
   */
  terminateActor(
    actorId: string,
    publishClosing: () => Promise<void>,
    teardown: () => Promise<void>
  ) {
    const executor = this.actorExecutor(actorId);
    return startActorTeardown(
      () => executor.scheduler.closeAdmissionOnSuccess(publishClosing),
      async () => {
        await teardown();
        if (this.actorExecutors.get(actorId) === executor) this.actorExecutors.delete(actorId);
        this.actorSerials.delete(actorId);
      },
      Promise.all([executor.scheduler.whenIdle(), this.currentSpotTurn?.completion]).then(
        () => undefined
      )
    );
  }

  /** While a destroy of the Actor waits for its `Closing` write: whether that write succeeds. */
  actorCloseAcceptance(actorId: string): Promise<boolean> | undefined {
    return this.actorExecutors.get(actorId)?.scheduler.closeAcceptance;
  }

  /**
   * Makes all child queues unreachable and completes them in one synchronous
   * ownership turn. Already accepted work remains drainable.
   */
  async waitForApplication(): Promise<void> {
    await Promise.all([
      this.spotSerial.whenIdle(),
      ...[...this.actorSerials.values(), ...this.timerSerials.values()].map((serial) =>
        serial.whenIdle()
      ),
      ...[...this.actorExecutors.values()].map((executor) => executor.scheduler.whenIdle())
    ]);
  }

  close(): Promise<void> {
    const children = this.closeChildren();
    return Promise.all([children, this.spotSerial.whenIdle()]).then(() => undefined);
  }

  /**
   * Closes the Actor and timer queues. The Spot queue stays open for the Spot
   * Close lifecycle item that owns it; that Close closes it when it finishes.
   */
  closeChildren(): Promise<void> {
    if (this.closePromise !== undefined) return this.closePromise;
    this.closing = true;
    const childSerials = [...this.actorSerials.values(), ...this.timerSerials.values()];
    const actorExecutors = [...this.actorExecutors.values()];
    this.actorSerials.clear();
    this.timerSerials.clear();
    this.actorExecutors.clear();
    this.closePromise = Promise.all([
      ...childSerials.map((serial) => serial.whenIdle()),
      ...actorExecutors.map((executor) => executor.close())
    ]).then(() => undefined);
    return this.closePromise;
  }

  private actorExecutor(actorId: string): ZLinkActorSerialExecutor {
    this.throwIfClosing();
    let executor = this.actorExecutors.get(actorId);
    if (executor === undefined) {
      executor =
        this.executionMode === ZLinkUserSpotExecutionMode.SpotWide
          ? this.spotSerial.createActorExecutor(actorId, this.sourceSpotId, this.actorOptions)
          : new ZLinkActorSerialExecutor(actorId, this.sourceSpotId, this.actorOptions);
      if (this.captureActorExecutionPolicy !== undefined)
        executor.scheduler.setExecutionPolicy(
          () => this.captureActorExecutionPolicy!(actorId),
          () => this.captureActorExecutionOwner?.(actorId)
        );
      this.actorExecutors.set(actorId, executor);
    }
    return executor;
  }

  private actorSerial(actorId: string): ZLinkSpotSerialTurnExecutor {
    if (this.executionMode === ZLinkUserSpotExecutionMode.SpotWide) {
      return this.spotSerial;
    }
    this.throwIfClosing();
    let serial = this.actorSerials.get(actorId);
    if (serial === undefined) {
      serial = new ZLinkSpotSerialTurnExecutor(false);
      if (this.executionBarrier !== undefined)
        serial.setExecutionBarrier(this.executionBarrier, true);
      this.actorSerials.set(actorId, serial);
    }
    return serial;
  }

  private timerSerial(timerName: string): ZLinkSpotSerialTurnExecutor {
    if (this.executionMode === ZLinkUserSpotExecutionMode.SpotWide) {
      return this.spotSerial;
    }
    this.throwIfClosing();
    let serial = this.timerSerials.get(timerName);
    if (serial === undefined) {
      serial = new ZLinkSpotSerialTurnExecutor(false);
      if (this.executionBarrier !== undefined) serial.setExecutionBarrier(this.executionBarrier);
      this.timerSerials.set(timerName, serial);
    }
    return serial;
  }

  private throwIfClosing(): void {
    if (this.closing) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        'The Spot serial executor is closed.'
      );
    }
  }
}
