import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot
} from '../locations/internal-location-contracts';
import type {
  ServiceRelocationRestoreOwner,
  ServiceRelocationStaging
} from './service-relocation-coordinator';
import type {
  ServiceRelocationEnvelope,
  ServiceRelocationMembership,
  ServiceRelocationParticipant,
  ServiceRelocationQueuedMessage,
  ServiceRelocationTimer
} from './service-relocation-runtime';
const DEFAULT_RELOCATION_CALLBACK_CONCURRENCY = 8;

export interface ServiceRelocationSealedWork {
  readonly boundSessionState: Uint8Array;
  readonly sessionBinding?: ServiceRelocationParticipant['sessionBinding'];
  readonly queuedMessages: readonly ServiceRelocationQueuedMessage[];
  readonly timers: readonly ServiceRelocationTimer[];
}

export interface ServiceRelocationCaptureUnit {
  readonly authorityKey: string;
  readonly objectKind: 'actor' | 'user_spot' | 'instance_spot';
  readonly stableType: string;
  readonly objectGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  seal(signal?: AbortSignal): Promise<ServiceRelocationSealedWork>;
  captureApplicationState(signal?: AbortSignal): Promise<Uint8Array>;
  commitSeal(followAuthorities: ReadonlyMap<string, ZLinkAuthoritySnapshot>): Promise<void> | void;
  abortSeal(onCleanupError?: (error: unknown) => void): Promise<void> | void;
  /** Expired-owner terminal: pending requests fail once and dispatch stays closed. */
  discardSeal?(reason: unknown): Promise<void> | void;
}

export class ServiceCapturedObjectRelocation {
  private terminal: 'open' | 'committed' | 'aborted' | 'discarded' = 'open';

  constructor(
    readonly envelope: ServiceRelocationEnvelope,
    private readonly units: readonly ServiceRelocationCaptureUnit[]
  ) {}

  async commitSource(
    followAuthorities: ReadonlyMap<string, ZLinkAuthoritySnapshot>
  ): Promise<void> {
    if (this.terminal === 'committed') return;
    if (this.terminal !== 'open') {
      throw new Error(`Relocation source capture was already ${this.terminal}.`);
    }
    for (const unit of this.units) await unit.commitSeal(followAuthorities);
    this.terminal = 'committed';
  }

  async abortSource(onCleanupError?: (error: unknown) => void): Promise<void> {
    if (this.terminal === 'aborted') return;
    if (this.terminal !== 'open') {
      throw new Error(`A ${this.terminal} relocation source capture cannot be aborted.`);
    }
    try {
      await abortSourceSeals(this.units, onCleanupError);
    } finally {
      this.terminal = 'aborted';
    }
  }

  /**
   * The source owner lease ended before the authority settled (spec 28 §4.4):
   * the source neither resumes nor commits. Retained work is dropped and
   * every pending request without a terminal fails once with `reason`.
   */
  async discardSource(reason: unknown): Promise<void> {
    if (this.terminal !== 'open') return;
    this.terminal = 'discarded';
    for (const unit of this.units) await unit.discardSeal?.(reason);
  }
}

/** Captures User Spot aggregates, standalone Actors and Instance Spots. */
export class ServiceRelocationObjectCaptureOwner {
  constructor(
    private readonly maxConcurrentCallbacks: number = DEFAULT_RELOCATION_CALLBACK_CONCURRENCY,
    // Aborted progress can return the Store cleanup to run after the source seals reopen.
    private readonly progress?: (
      phase: 'preparing' | 'captured' | 'aborted',
      units: readonly ServiceRelocationCaptureUnit[],
      memberships: readonly ServiceRelocationMembership[],
      aggregateGeneration: bigint,
      signal?: AbortSignal
    ) => Promise<void | (() => Promise<void>)>
  ) {
    requireCallbackConcurrency(maxConcurrentCallbacks);
  }

  async captureUserSpotAggregate(
    aggregateId: string,
    aggregateGeneration: bigint,
    spot: ServiceRelocationCaptureUnit,
    actors: readonly ServiceRelocationCaptureUnit[],
    memberships: readonly ServiceRelocationMembership[],
    signal?: AbortSignal
  ): Promise<ServiceCapturedObjectRelocation> {
    if (spot.objectKind !== 'user_spot' || actors.some((actor) => actor.objectKind !== 'actor')) {
      throw new TypeError('User Spot relocation requires one Spot and only Actor participants.');
    }
    if (actors.length !== memberships.length) {
      throw new TypeError('User Spot relocation membership must cover every Actor exactly once.');
    }
    return await this.capture(
      aggregateId,
      aggregateGeneration,
      [spot, ...actors],
      memberships,
      signal
    );
  }

  async captureStandaloneActor(
    aggregateId: string,
    aggregateGeneration: bigint,
    actor: ServiceRelocationCaptureUnit,
    membership: ServiceRelocationMembership,
    signal?: AbortSignal
  ): Promise<ServiceCapturedObjectRelocation> {
    if (actor.objectKind !== 'actor' || membership.actorKey !== actor.authorityKey) {
      throw new TypeError('Standalone Actor relocation has an invalid membership identity.');
    }
    return await this.capture(aggregateId, aggregateGeneration, [actor], [membership], signal);
  }

  async captureInstanceSpotAggregate(
    aggregateId: string,
    aggregateGeneration: bigint,
    spot: ServiceRelocationCaptureUnit,
    signal?: AbortSignal
  ): Promise<ServiceCapturedObjectRelocation> {
    if (spot.objectKind !== 'instance_spot') {
      throw new TypeError('Instance Spot relocation requires one Instance Spot.');
    }
    return await this.capture(aggregateId, aggregateGeneration, [spot], [], signal);
  }

  private async capture(
    aggregateId: string,
    aggregateGeneration: bigint,
    units: readonly ServiceRelocationCaptureUnit[],
    memberships: readonly ServiceRelocationMembership[],
    signal?: AbortSignal
  ): Promise<ServiceCapturedObjectRelocation> {
    const captured: Array<{
      readonly unit: ServiceRelocationCaptureUnit;
      work?: ServiceRelocationSealedWork;
    }> = [];
    try {
      for (const unit of units) {
        signal?.throwIfAborted();
        const capture: (typeof captured)[number] = { unit };
        captured.push(capture);
        capture.work = await unit.seal(signal);
      }
      await this.progress?.('preparing', units, memberships, aggregateGeneration, signal);
      const participants = await mapConcurrentOrdered(
        captured,
        this.maxConcurrentCallbacks,
        async ({ unit, work: sealedWork }) => {
          // Application capture starts only after every seal completed.
          const work = sealedWork!;
          return {
            key: unit.authorityKey,
            objectKind: unit.objectKind,
            stableType: unit.stableType,
            objectGeneration: unit.objectGeneration,
            authorityOwnerGeneration: unit.authorityOwnerGeneration,
            applicationState: Buffer.from(await unit.captureApplicationState(signal)),
            boundSessionState: Buffer.from(work.boundSessionState),
            ...(work.sessionBinding === undefined ? {} : { sessionBinding: work.sessionBinding }),
            queuedMessages: work.queuedMessages.map((message) => ({
              sequence: message.sequence,
              payload:
                message.payload instanceof Uint8Array
                  ? Buffer.from(message.payload)
                  : message.payload
            })),
            timers: work.timers.map((timer) => ({ ...timer }))
          };
        },
        signal
      );
      await this.progress?.('captured', units, memberships, aggregateGeneration, signal);
      return new ServiceCapturedObjectRelocation(
        {
          aggregateId,
          aggregateGeneration,
          participants,
          memberships
        },
        units
      );
    } catch (error) {
      let clearAbortedProgress: void | (() => Promise<void>);
      try {
        try {
          clearAbortedProgress = await this.progress?.(
            'aborted',
            units,
            memberships,
            aggregateGeneration
          );
        } finally {
          await abortSourceSeals(captured.map(({ unit }) => unit));
        }
      } catch (rollbackError) {
        throw new AggregateError(
          [error, rollbackError],
          'Relocation capture failed and source rollback was incomplete.'
        );
      }
      try {
        await clearAbortedProgress?.();
      } catch (clearError) {
        throw new AggregateError(
          [error, clearError],
          'Relocation capture failed and source progress could not be cleared.'
        );
      }
      throw error;
    }
  }
}

async function abortSourceSeals(
  units: readonly ServiceRelocationCaptureUnit[],
  onCleanupError?: (error: unknown) => void
): Promise<void> {
  const failures: unknown[] = [];
  const cleanupFailures: unknown[] = [];
  for (const unit of [...units].reverse()) {
    try {
      await unit.abortSeal((error) => cleanupFailures.push(error));
    } catch (error) {
      failures.push(error);
    }
  }
  if (failures.length !== 0) {
    throw new AggregateError(
      [...failures, ...cleanupFailures],
      'Relocation source rollback was incomplete.'
    );
  }
  if (cleanupFailures.length !== 0) {
    const cleanup = new AggregateError(
      cleanupFailures,
      'Relocation source rollback was incomplete.'
    );
    if (onCleanupError === undefined) throw cleanup;
    onCleanupError(cleanup);
  }
}

export interface ServiceRelocationHiddenObject {
  readonly authorityKey: string;
}

export interface ServiceRelocationTargetObjectPort<THidden extends ServiceRelocationHiddenObject> {
  createHidden(participant: ServiceRelocationParticipant, signal?: AbortSignal): Promise<THidden>;
  restoreApplicationState(
    hidden: THidden,
    payload: Uint8Array,
    signal?: AbortSignal
  ): Promise<void>;
  restoreMemberships(
    hidden: ReadonlyMap<string, THidden>,
    memberships: readonly ServiceRelocationMembership[],
    signal?: AbortSignal
  ): Promise<void>;
  publish(hidden: THidden, authority: ZLinkAuthoritySnapshot, signal?: AbortSignal): Promise<void>;
  restoreBoundSession(hidden: THidden, payload: Uint8Array, signal?: AbortSignal): Promise<void>;
  replayQueuedMessage(
    hidden: THidden,
    message: ServiceRelocationQueuedMessage,
    signal?: AbortSignal
  ): Promise<void>;
  normalize(
    hidden: THidden,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void>;
  openAdmission(hidden: THidden, signal?: AbortSignal): Promise<void>;
  abort(hidden: THidden): Promise<void> | void;
}

export interface ServiceObjectRelocationStaging<
  THidden extends ServiceRelocationHiddenObject
> extends ServiceRelocationStaging {
  readonly primaryAuthorityKey: ZLinkAuthorityKey;
  readonly envelope: ServiceRelocationEnvelope;
  readonly hidden: ReadonlyMap<string, THidden>;
}

/** Restores an exact User Spot aggregate or standalone Actor into hidden objects. */
export class ServiceRelocationObjectRestoreOwner<
  THidden extends ServiceRelocationHiddenObject
> implements ServiceRelocationRestoreOwner<ServiceObjectRelocationStaging<THidden>> {
  constructor(
    private readonly target: ServiceRelocationTargetObjectPort<THidden>,
    private readonly authorityKey: (value: string) => ZLinkAuthorityKey,
    private readonly maxConcurrentCallbacks: number = DEFAULT_RELOCATION_CALLBACK_CONCURRENCY
  ) {
    requireCallbackConcurrency(maxConcurrentCallbacks);
  }

  async prepare(
    envelope: ServiceRelocationEnvelope,
    signal?: AbortSignal
  ): Promise<ServiceObjectRelocationStaging<THidden>> {
    validateRelocationShape(envelope);
    const hidden = new Map<string, THidden>();
    try {
      const participants = [...envelope.participants].sort((left, right) => {
        const leftActor = left.objectKind === 'actor' ? 1 : 0;
        const rightActor = right.objectKind === 'actor' ? 1 : 0;
        if (leftActor !== rightActor) return leftActor - rightActor;
        return left.key.localeCompare(right.key);
      });
      for (const participant of participants) {
        signal?.throwIfAborted();
        const created = await this.target.createHidden(participant, signal);
        if (created.authorityKey !== participant.key || hidden.has(created.authorityKey)) {
          throw new Error('Target factory returned a different relocation authority identity.');
        }
        hidden.set(created.authorityKey, created);
      }
      await mapConcurrentOrdered(
        participants,
        this.maxConcurrentCallbacks,
        (participant) =>
          this.target.restoreApplicationState(
            hidden.get(participant.key)!,
            participant.applicationState,
            signal
          ),
        signal
      );
      await this.target.restoreMemberships(hidden, envelope.memberships, signal);
      const spot = envelope.participants.find(
        ({ objectKind }) => objectKind === 'user_spot' || objectKind === 'instance_spot'
      );
      const primary = spot ?? envelope.participants[0]!;
      return {
        id: `${envelope.aggregateId}:${envelope.aggregateGeneration}`,
        primaryAuthorityKey: this.authorityKey(primary.key),
        envelope,
        hidden
      };
    } catch (error) {
      for (const value of [...hidden.values()].reverse()) await this.target.abort(value);
      throw error;
    }
  }

  async publish(
    staging: ServiceObjectRelocationStaging<THidden>,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void> {
    for (const hidden of staging.hidden.values()) {
      await this.target.publish(hidden, authority, signal);
    }
  }

  async restoreSavedWork(
    staging: ServiceObjectRelocationStaging<THidden>,
    signal?: AbortSignal
  ): Promise<void> {
    for (const participant of staging.envelope.participants) {
      const hidden = staging.hidden.get(participant.key)!;
      await this.target.restoreBoundSession(hidden, participant.boundSessionState, signal);
      for (const message of participant.queuedMessages) {
        await this.target.replayQueuedMessage(hidden, message, signal);
      }
    }
  }

  /** Appends one post-capture relay to the already restored temporary queue. */
  async replayRelayedMessage(
    staging: ServiceObjectRelocationStaging<THidden>,
    authorityKey: string,
    message: ServiceRelocationQueuedMessage,
    signal?: AbortSignal
  ): Promise<void> {
    const hidden = staging.hidden.get(authorityKey);
    if (hidden === undefined) {
      throw new Error(`Relocation relay target '${authorityKey}' is not staged.`);
    }
    await this.target.replayQueuedMessage(hidden, message, signal);
  }

  normalize(
    staging: ServiceObjectRelocationStaging<THidden>,
    authority: ZLinkAuthoritySnapshot,
    signal?: AbortSignal
  ): Promise<void> {
    const terminals: Promise<void>[] = [];
    try {
      for (const hidden of staging.hidden.values()) {
        terminals.push(this.target.normalize(hidden, authority, signal));
      }
    } catch (error) {
      // Admission can throw after earlier participants have installed their prefixes.
      void Promise.allSettled(terminals);
      throw error;
    }
    return Promise.all(terminals).then(() => undefined);
  }

  async openAdmission(
    staging: ServiceObjectRelocationStaging<THidden>,
    signal?: AbortSignal
  ): Promise<void> {
    for (const hidden of staging.hidden.values()) {
      await this.target.openAdmission(hidden, signal);
    }
  }

  async abort(staging: ServiceObjectRelocationStaging<THidden>): Promise<void> {
    for (const hidden of [...staging.hidden.values()].reverse()) {
      await this.target.abort(hidden);
    }
  }
}

function validateRelocationShape(envelope: ServiceRelocationEnvelope): void {
  const spots = envelope.participants.filter(
    ({ objectKind }) => objectKind === 'user_spot' || objectKind === 'instance_spot'
  );
  const actors = envelope.participants.filter(({ objectKind }) => objectKind === 'actor');
  if (spots.length === 0 && (actors.length !== 1 || envelope.participants.length !== 1)) {
    throw new TypeError('Standalone relocation must contain exactly one Actor.');
  }
  if (spots.length === 1 && actors.length + 1 !== envelope.participants.length) {
    throw new TypeError('User Spot aggregate contains an unsupported participant kind.');
  }
  if (spots.length > 1 || envelope.memberships.length !== actors.length) {
    throw new TypeError('Relocation membership inventory does not cover its Actor participants.');
  }
}

function requireCallbackConcurrency(value: number): void {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError('Relocation callback concurrency must be a positive safe integer.');
  }
}

async function mapConcurrentOrdered<TInput, TResult>(
  values: readonly TInput[],
  concurrency: number,
  callback: (value: TInput, index: number) => Promise<TResult>,
  signal?: AbortSignal
): Promise<TResult[]> {
  const results = new Array<TResult>(values.length);
  let next = 0;
  let failure: unknown;
  const worker = async (): Promise<void> => {
    while (failure === undefined) {
      signal?.throwIfAborted();
      const index = next++;
      if (index >= values.length) return;
      try {
        results[index] = await callback(values[index]!, index);
      } catch (error) {
        failure = error;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, values.length) }, () => worker()));
  if (failure !== undefined) throw failure;
  return results;
}
