import {
  ZLinkSerialExecutionQueue,
  type ZLinkSerialWorkLane,
  type ZLinkSerialWorkOptions,
  type ZLinkSerialWorkPreparation,
  type ZLinkSerialWorkRecord
} from '../execution/serial-execution-queue';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import {
  bindApplicationJobPermit,
  hasApplicationJobPermit
} from '../application-jobs/application-job-queue-scope';
import { FrameworkContextField } from '../framework-context';

export const sessionSerialTurn = new FrameworkContextField<ZLinkSessionSerialExecutor>();

export class ZLinkSessionSerialExecutor {
  private readonly scheduler = new ZLinkSerialExecutionQueue(
    async (record) => this.execute(record),
    {}
  );

  shutdownSnapshot(): Record<string, unknown> {
    return {
      serialClosed: this.scheduler.admissionClosed,
      serialActive: this.scheduler.diagnosticActive,
      serialActiveLifecycle: this.scheduler.activeLifecycle !== undefined
    };
  }

  executeApplication(
    work: () => Promise<void>,
    options: Omit<ZLinkSerialWorkOptions, 'lane'> = {},
    onRejected?: (error?: unknown) => void,
    preparation?: ZLinkSerialWorkPreparation
  ): boolean {
    return this.submit(work, 'application', options, onRejected, preparation);
  }

  executeControl(
    work: () => Promise<void>,
    options: Omit<ZLinkSerialWorkOptions, 'lane'> = {},
    onRejected?: (error?: unknown) => void
  ): boolean {
    return this.submit(work, 'lifecycle', options, onRejected);
  }

  executeFinal(work: () => Promise<void>): Promise<void> {
    if (this.scheduler.admissionClosed) {
      return Promise.reject(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
          'Session execution queue is closed.'
        )
      );
    }
    const turnWork = () => sessionSerialTurn.run(this, work);
    return hasApplicationJobPermit()
      ? this.scheduler.submitPreAdmitted(turnWork, { lane: 'application' })
      : this.scheduler.submit(bindApplicationJobPermit(turnWork), { lane: 'application' });
  }

  private submit(
    work: () => Promise<void>,
    lane: ZLinkSerialWorkLane,
    options: Omit<ZLinkSerialWorkOptions, 'lane'> = {},
    onRejected?: (error?: unknown) => void,
    preparation?: ZLinkSerialWorkPreparation
  ): boolean {
    if (this.scheduler.admissionClosed) return false;
    const serialOptions = { ...options, lane };
    const turnWork = () => sessionSerialTurn.run(this, work);
    const submitted = hasApplicationJobPermit()
      ? this.scheduler.submitPreAdmitted(turnWork, serialOptions, undefined, undefined, preparation)
      : this.scheduler.submit(
          bindApplicationJobPermit(turnWork),
          serialOptions,
          undefined,
          undefined,
          preparation
        );
    void submitted.catch((error) => onRejected?.(error));
    return true;
  }

  dispose(): Promise<void> {
    return this.scheduler.close();
  }

  discardQueued(error: unknown): void {
    this.scheduler.discardQueued(error);
  }

  discardPending(error: unknown): void {
    this.scheduler.discardPending(error);
  }

  private async execute(record: ZLinkSerialWorkRecord<unknown>): Promise<void> {
    try {
      record.resolve(await record.operation());
    } catch (error) {
      record.reject(error);
    } finally {
      record.release();
    }
  }
}
