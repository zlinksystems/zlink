import { randomUUID } from 'node:crypto';
import { ZLinkFrameworkErrorKind, ZLinkFrameworkException, type RoutingId } from '../../contracts';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';
import { awaitWithAbort } from '../abort';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { scheduleDeadline } from '../execution/deadline-timer';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind
} from '../framework-errors-internal';
import { encodeAuthorityKey } from './authority-key-codec';
import { StoreHandoffError } from './store-provider-lifetime';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthorityReadResult,
  ZLinkAuthoritySnapshot,
  ZLinkCreationOperationIdentity,
  ZLinkCreationTerminalReadResult,
  ZLinkLocationOwnerToken,
  ZLinkObjectCreationKey,
  ZLinkObjectCreationTarget,
  ZLinkObjectReserveRequest,
  ZLinkObjectReserveResult
} from './internal-location-contracts';
import type { ZLinkAuthorityStore, ZLinkObjectCreationStore } from './internal-store-contracts';

const RETRY_DELAY_MS = 10;
const MAX_RETRY_DELAY_MS = 1_000;

export function nextCreationRetryDelayMs(currentDelayMs: number): number {
  const clamped = Math.max(RETRY_DELAY_MS, currentDelayMs);
  return Math.min(MAX_RETRY_DELAY_MS, clamped * 2);
}

/**
 * Checks and enters membership admission before target creation reserves authority.
 * When relocation has already closed admission, translates the pre-entry rejection
 * into RouteNotConnected so callers know no reservation was created on this target.
 */
export async function runTargetCreationAdmission<T>(
  admission: ZLinkRuntimeAdmissionGate | undefined,
  operation: string,
  work: () => Promise<T>
): Promise<T> {
  if (admission === undefined) {
    return await work();
  }
  const phase = { entered: false };
  try {
    return await admission.runMembershipOperation(
      operation,
      () => {
        phase.entered = true;
        return work();
      },
      'independent'
    );
  } catch (error) {
    if (
      !phase.entered &&
      error instanceof ZLinkFrameworkException &&
      internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotMoving
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `${operation} was rejected because target admission is closed.`,
        true,
        error
      );
    }
    throw error;
  }
}

/**
 * Signals transport dispatch to suppress the wire reply because the target owner lease or
 * lifecycle ended before a submitted creation settlement write was confirmed (§7).
 */
export class TargetOutcomeUnconfirmedError extends ZLinkFrameworkException {
  constructor(
    message = 'Target owner lease or lifecycle ended before creation outcome was confirmed.'
  ) {
    super(ZLinkFrameworkErrorKind.Unavailable, message);
    this.name = 'TargetOutcomeUnconfirmedError';
  }
}

export function isTargetOutcomeUnconfirmedError(
  error: unknown
): error is TargetOutcomeUnconfirmedError {
  return error instanceof TargetOutcomeUnconfirmedError;
}

export type ZLinkCreationSettlementResult<R = unknown> =
  | { readonly kind: 'applied'; readonly value: R }
  | {
      readonly kind: 'terminalFound';
      readonly terminalEnvelope: Uint8Array;
      readonly authority: ZLinkAuthorityReadResult;
    }
  | { readonly kind: 'reservationEnded'; readonly authority?: ZLinkAuthorityReadResult }
  | { readonly kind: 'leaseEnded' };

export interface ZLinkTrackedReservationHandle {
  /** Records one Reserve write submitted to the Store; returns undefined once cleanup began. */
  writeSubmitted(): { answered(): void; unanswered(): void } | undefined;
  /** Claims the reservation for creation continuation; returns false once cleanup began. */
  tryContinue(): boolean;
  /** Marks that creation confirmed completion or deletion; removes from renewal cleanup. */
  markCreationFinished(): void;
  /** Marks that creation processing ended without confirming completion. */
  finishProcessing(): void;
  /** Marks that cleanup did not confirm deletion, keeping the reservation for renewal cleanup. */
  finishUnconfirmedCleanup(): void;
}

type TrackedState = 'processing' | 'continued' | 'awaitingCleanup' | 'cleaning' | 'resolved';

interface TrackedReservationEntry {
  readonly key: ZLinkObjectCreationKey;
  readonly authorityKey: ZLinkAuthorityKey;
  readonly reservationId: string;
  readonly target: ZLinkObjectCreationTarget;
  state: TrackedState;
  inFlightWrites: number;
  unansweredWrites: number;
  processingEnded: boolean;
  continued: boolean;
}

interface PendingReady {
  readonly owner: ZLinkLocationOwnerToken;
  readonly cleanup: () => Promise<boolean>;
  discardLocal: (() => Promise<void>) | undefined;
  running: boolean;
}

/**
 * Tracks target-owned reservations whose submitted writes are not yet confirmed so owner lease
 * renewals clean up late writes left behind by ended creations (§7, §7.1).
 */
export class ZLinkUnconfirmedReservationTracker {
  private readonly entries = new Map<string, TrackedReservationEntry>();
  private readonly pendingReady = new Set<PendingReady>();
  private settling = false;

  releaseReady(
    owner: ZLinkLocationOwnerToken,
    cleanup: () => Promise<boolean>,
    discardLocal?: () => Promise<void>
  ): Promise<void> {
    const entry = { owner, cleanup, discardLocal, running: false };
    this.pendingReady.add(entry);
    return this.tryReleaseReady(entry).catch(() => undefined);
  }

  private async tryReleaseReady(entry: PendingReady): Promise<void> {
    if (entry.running) return;
    entry.running = true;
    try {
      if (entry.discardLocal !== undefined) {
        await entry.discardLocal();
        entry.discardLocal = undefined;
      }
      if (this.pendingReady.has(entry) && (await entry.cleanup())) this.pendingReady.delete(entry);
    } catch (error) {
      if (isDataLost(error)) throw error;
    } finally {
      entry.running = false;
    }
  }

  get size(): number {
    return this.entries.size + this.pendingReady.size;
  }

  track(
    key: ZLinkObjectCreationKey,
    reservationId: string,
    target: ZLinkObjectCreationTarget
  ): ZLinkTrackedReservationHandle {
    const entry: TrackedReservationEntry = {
      key,
      authorityKey: encodeAuthorityKey(key.kind, key.globalId),
      reservationId,
      target,
      state: 'processing',
      inFlightWrites: 0,
      unansweredWrites: 0,
      continued: false,
      processingEnded: false
    };
    const entries = this.entries;
    const resolveOrAwaitCleanup = () => {
      if (entry.state === 'cleaning' || entry.state === 'resolved') return;
      if (entry.unansweredWrites > 0) {
        entry.state = 'awaitingCleanup';
      } else {
        entry.state = 'resolved';
        entries.delete(reservationId);
      }
    };
    return {
      writeSubmitted: () => {
        if (entry.state !== 'processing') return undefined;
        entry.inFlightWrites++;
        entries.set(reservationId, entry);
        let settled = false;
        const end = (unanswered: boolean) => {
          if (settled) return;
          settled = true;
          entry.inFlightWrites--;
          if (unanswered) entry.unansweredWrites++;
          if (entry.processingEnded && entry.inFlightWrites === 0) {
            resolveOrAwaitCleanup();
          }
        };
        return {
          answered: () => end(false),
          unanswered: () => end(true)
        };
      },
      tryContinue: () => {
        if (entry.state !== 'processing') return false;
        if (entry.inFlightWrites === 0 && entry.unansweredWrites === 0) {
          entry.state = 'resolved';
          entries.delete(reservationId);
        } else {
          entry.continued = true;
          entry.state = 'continued';
        }
        return true;
      },
      markCreationFinished: () => {
        entry.state = 'resolved';
        entries.delete(reservationId);
      },
      finishProcessing: () => {
        entry.processingEnded = true;
        if (entry.inFlightWrites === 0) {
          resolveOrAwaitCleanup();
        }
      },
      finishUnconfirmedCleanup: () => {
        entry.processingEnded = true;
        entry.unansweredWrites++;
        entries.set(reservationId, entry);
        if (entry.inFlightWrites === 0) {
          resolveOrAwaitCleanup();
        }
      }
    };
  }

  finishReservation(reservationId: string): void {
    const entry = this.entries.get(reservationId);
    if (entry === undefined) return;
    entry.state = 'resolved';
    this.entries.delete(reservationId);
  }

  releaseUnconfirmedReservation(reservationId: string): boolean {
    const entry = this.entries.get(reservationId);
    if (entry?.state !== 'continued') return false;
    entry.state = 'awaitingCleanup';
    return true;
  }

  settleOnRenewal(
    store: Pick<ZLinkAuthorityStore & ZLinkObjectCreationStore, 'readAuthority' | 'abort'>,
    currentOwner: () => ZLinkLocationOwnerToken | undefined
  ): Promise<void> | undefined {
    if (this.size === 0 || this.settling) return undefined;
    this.settling = true;
    return this.cleanupEndedReservations(store, currentOwner).finally(() => {
      this.settling = false;
    });
  }

  private async cleanupEndedReservations(
    store: Pick<ZLinkAuthorityStore & ZLinkObjectCreationStore, 'readAuthority' | 'abort'>,
    currentOwner: () => ZLinkLocationOwnerToken | undefined
  ): Promise<void> {
    let firstDataLost: unknown;
    for (const entry of [...this.entries.values()]) {
      const owner = currentOwner();
      if (!this.tryBeginCleanup(entry, owner)) continue;
      let resolved = false;
      try {
        if (!sameOwner(owner, entry.target.owner)) {
          resolved = true;
        } else {
          resolved = await this.cleanupOne(store, entry);
        }
      } catch (error) {
        if (!isDataLost(error)) throw error;
        firstDataLost ??= error;
      } finally {
        this.endCleanup(entry, resolved);
      }
    }
    for (const entry of [...this.pendingReady]) {
      if (!sameOwner(currentOwner(), entry.owner)) {
        this.pendingReady.delete(entry);
        continue;
      }
      if (entry.running) continue;
      if (entry.discardLocal !== undefined) {
        // A local lifecycle callback can remain pending beyond any renewal.
        void this.tryReleaseReady(entry).catch(() => undefined);
        continue;
      }
      try {
        await this.tryReleaseReady(entry);
      } catch (error) {
        firstDataLost ??= error;
      }
    }
    if (firstDataLost !== undefined) throw firstDataLost;
  }

  private tryBeginCleanup(
    entry: TrackedReservationEntry,
    currentOwner: ZLinkLocationOwnerToken | undefined
  ): boolean {
    if (entry.inFlightWrites > 0) return false;
    if (entry.state === 'awaitingCleanup') {
      entry.state = 'cleaning';
      return true;
    }
    if (entry.state === 'continued' && !sameOwner(entry.target.owner, currentOwner)) {
      entry.state = 'cleaning';
      return true;
    }
    return false;
  }

  private endCleanup(entry: TrackedReservationEntry, resolved: boolean): void {
    if (entry.state !== 'cleaning') return;
    if (resolved) {
      entry.state = 'resolved';
      this.entries.delete(entry.reservationId);
    } else {
      entry.state = 'awaitingCleanup';
    }
  }

  private async cleanupOne(
    store: Pick<ZLinkAuthorityStore & ZLinkObjectCreationStore, 'readAuthority' | 'abort'>,
    entry: TrackedReservationEntry
  ): Promise<boolean> {
    const current = await store.readAuthority(entry.authorityKey);
    if (
      current.kind !== 'snapshot' ||
      current.pendingCreation?.reservationId !== entry.reservationId
    ) {
      // A competing reservation can disappear before our unanswered Reserve arrives (§7.1).
      // Only a continued creation has already confirmed that its Reserve applied.
      return entry.continued || entry.unansweredWrites === 0;
    }
    const result = await store.abort({
      key: entry.key,
      reservationId: entry.reservationId,
      expectedStoreVersion: current.storeVersion.value,
      target: entry.target
    });
    return result.kind !== 'stale';
  }
}

export interface TargetReservationContext {
  readonly store: ZLinkAuthorityStore & ZLinkObjectCreationStore;
  readonly tracker?: ZLinkUnconfirmedReservationTracker;
  readonly request: ZLinkObjectReserveRequest;
  readonly deadlineUnixMs: bigint;
  readonly expired: () => boolean;
  readonly ownsLive: () => boolean;
  readonly signal?: AbortSignal;
}

export async function reserveTargetCreation(
  ctx: TargetReservationContext
): Promise<ZLinkObjectReserveResult> {
  const reservationId = ctx.request.reservationId ?? randomUUID();
  const tracker = ctx.tracker ?? new ZLinkUnconfirmedReservationTracker();
  const tracked = tracker.track(ctx.request.key, reservationId, ctx.request.target);
  const authorityKey = encodeAuthorityKey(ctx.request.key.kind, ctx.request.key.globalId);
  const reserveRequest: ZLinkObjectReserveRequest = {
    ...ctx.request,
    reservationId
  };
  let unansweredReserve = false;
  let retryDelayMs = RETRY_DELAY_MS;

  for (;;) {
    if (ctx.expired()) {
      tracked.finishProcessing();
      throw creationDeadlineExceeded();
    }
    if (!ctx.ownsLive()) {
      tracked.finishProcessing();
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'Target owner lease or lifecycle ended before reservation.'
      );
    }
    const attemptState: {
      write?: ReturnType<typeof tracked.writeSubmitted>;
      cleanupBegan: boolean;
    } = { cleanupBegan: false };
    const attemptRequest: ZLinkObjectReserveRequest = {
      ...reserveRequest,
      onReserving: () => {
        const previousWrite = attemptState.write;
        attemptState.write = undefined;
        previousWrite?.answered();
        ctx.request.onReserving?.();
        attemptState.write = tracked.writeSubmitted();
        if (attemptState.write === undefined) {
          attemptState.cleanupBegan = true;
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            'Reservation cleanup has already started.'
          );
        }
      }
    };
    let result: ZLinkObjectReserveResult | undefined;
    let failure: unknown;
    try {
      // Do not pass the caller cancellation signal into store.reserve: if the
      // caller cancels after the Store already committed the reservation, the
      // reserve call must still return 'reserved' so abortAndFail releases it.
      result = await ctx.store.reserve(
        attemptRequest,
        new AbortController().signal,
        ctx.deadlineUnixMs
      );
      attemptState.write?.answered();
    } catch (error) {
      if (attemptState.cleanupBegan) {
        throw error;
      }
      if (attemptState.write === undefined) {
        tracked.finishProcessing();
        throw error;
      }
      if (!isIndeterminateCreationError(error)) {
        attemptState.write.answered();
        tracked.finishProcessing();
        throw error;
      }
      attemptState.write.unanswered();
      unansweredReserve = true;
      failure = error;
    }

    if (result !== undefined) {
      if (result.kind === 'reserved') {
        if (ctx.expired()) {
          await abortAndFail(
            ctx.store,
            tracked,
            ctx.request.key,
            ctx.request.target,
            result.creating,
            reservationId,
            creationDeadlineExceeded(),
            ctx.ownsLive
          );
        }
        if (!ctx.ownsLive()) {
          await abortAndFail(
            ctx.store,
            tracked,
            ctx.request.key,
            ctx.request.target,
            result.creating,
            reservationId,
            new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              'Target owner lease or lifecycle ended after reservation.'
            ),
            ctx.ownsLive
          );
        }
        if (!tracked.tryContinue()) {
          await abortAndFail(
            ctx.store,
            tracked,
            ctx.request.key,
            ctx.request.target,
            result.creating,
            reservationId,
            new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              'Reservation cleanup began before creation continued.'
            ),
            ctx.ownsLive
          );
        }
        return result;
      }
      if (unansweredReserve && result.kind === 'placementCapacityExhausted') {
        tracked.finishProcessing();
        throw new TargetOutcomeUnconfirmedError('An earlier reservation may still land.');
      }
      if (result.kind !== 'conflict') {
        tracked.finishProcessing();
        return result;
      }
    } else if (ctx.expired()) {
      tracked.finishProcessing();
      throw creationDeadlineExceeded(failure);
    }

    // §7: On Conflict or indeterminate Reserve failure, read authority FIRST, THEN terminal.
    let observed: {
      readonly authority: ZLinkAuthorityReadResult;
      readonly terminal: ZLinkCreationTerminalReadResult;
    };
    try {
      observed = await readAuthorityThenTerminal(
        ctx.store,
        authorityKey,
        ctx.request.operation,
        ctx.signal
      );
    } catch (readError) {
      tracked.finishProcessing();
      if (ctx.expired()) throw creationDeadlineExceeded(readError);
      throw readError;
    }

    if (observed.terminal.kind === 'found') {
      tracked.finishProcessing();
      return { kind: 'alreadyCompleted', terminalEnvelope: observed.terminal.terminalEnvelope };
    }

    if (observed.authority.kind === 'missing') {
      if (result !== undefined) {
        // Confirmed Conflict with Missing authority (e.g. target descriptor not Serving or lease
        // ended): return the original conflict immediately (aligned with Java ZLinkTargetReservation).
        tracked.finishProcessing();
        return result;
      }
      if (ctx.expired()) {
        tracked.finishProcessing();
        throw creationDeadlineExceeded(failure);
      }
      await delayReserveRetry(retryDelayMs, ctx.deadlineUnixMs, ctx.signal);
      retryDelayMs = nextCreationRetryDelayMs(retryDelayMs);
      if (ctx.expired()) {
        tracked.finishProcessing();
        throw creationDeadlineExceeded(failure);
      }
      continue;
    }

    const snapshot = observed.authority;
    if (snapshot.pendingCreation?.reservationId === reservationId) {
      const ownerMatches =
        snapshot.ownerId === ctx.request.target.owner.ownerId &&
        snapshot.ownerLeaseGeneration === ctx.request.target.owner.leaseGeneration &&
        ctx.ownsLive();
      if (!ctx.expired() && ownerMatches && tracked.tryContinue()) {
        return { kind: 'reserved', reservationId, creating: snapshot };
      }
      await abortAndFail(
        ctx.store,
        tracked,
        ctx.request.key,
        ctx.request.target,
        snapshot,
        reservationId,
        ctx.expired()
          ? creationDeadlineExceeded(failure)
          : new ZLinkFrameworkException(
              ZLinkFrameworkErrorKind.Unavailable,
              'Target owner lease or lifecycle changed after reservation.'
            ),
        ctx.ownsLive
      );
    }

    tracked.finishProcessing();
    if (
      snapshot.allocation.objectKind !== ctx.request.key.kind ||
      snapshot.allocation.stableType !== ctx.request.intent.stableType
    ) {
      return { kind: 'typeMismatch', current: snapshot };
    }
    if (snapshot.allocation.state === 'active') {
      return { kind: 'alreadyExists', current: snapshot };
    }
    return { kind: 'conflict', current: snapshot };
  }
}

export interface TargetSettlementContext<R> {
  readonly store: Pick<
    ZLinkAuthorityStore & ZLinkObjectCreationStore,
    'readAuthority' | 'readCreationTerminal'
  >;
  readonly authorityKey: ZLinkAuthorityKey;
  readonly initialAuthority: ZLinkAuthoritySnapshot;
  readonly reservationId: string;
  readonly operation: ZLinkCreationOperationIdentity | undefined;
  readonly ownsLive: () => boolean;
  readonly leaseLost?: AbortSignal;
  readonly submit: (authority: ZLinkAuthoritySnapshot) => Promise<R>;
  readonly isApplied: (result: R) => boolean;
}

/**
 * Settles a target-owned creation result or cancellation without an operation deadline (§7).
 * Races every write, recovery read, and retry delay against `leaseLost` so ending the owner
 * lease or target lifecycle terminates settlement immediately even when the Store does not reply.
 */
export async function settleTargetCreationWithKey<R>(
  ctx: TargetSettlementContext<R>
): Promise<ZLinkCreationSettlementResult<R>> {
  if (!ctx.ownsLive() || ctx.leaseLost?.aborted === true) {
    return { kind: 'reservationEnded' };
  }
  const settled = settleAttempt(ctx, ctx.authorityKey, ctx.initialAuthority, RETRY_DELAY_MS);
  if (ctx.leaseLost === undefined) {
    return settled;
  }
  return raceWithLeaseLost(settled, ctx.leaseLost);
}

async function settleAttempt<R>(
  ctx: TargetSettlementContext<R>,
  authorityKey: ZLinkAuthorityKey,
  currentAuthority: ZLinkAuthoritySnapshot,
  delayMs: number
): Promise<ZLinkCreationSettlementResult<R>> {
  let result: R | undefined;
  let failure: unknown;
  try {
    result = await ctx.submit(currentAuthority);
  } catch (error) {
    failure = error;
  }
  if (failure === undefined && ctx.isApplied(result!)) {
    if (!ctx.ownsLive() || ctx.leaseLost?.aborted === true) {
      return { kind: 'leaseEnded' };
    }
    return { kind: 'applied', value: result! };
  }
  if (failure !== undefined && !isIndeterminateCreationError(failure)) {
    if (ctx.leaseLost?.aborted === true) {
      return { kind: 'leaseEnded' };
    }
    throw failure;
  }
  return recoverSettlement(ctx, authorityKey, currentAuthority, delayMs);
}

async function recoverSettlement<R>(
  ctx: TargetSettlementContext<R>,
  authorityKey: ZLinkAuthorityKey,
  reservation: ZLinkAuthoritySnapshot,
  delayMs: number
): Promise<ZLinkCreationSettlementResult<R>> {
  if (!ctx.ownsLive() || ctx.leaseLost?.aborted === true) {
    return { kind: 'leaseEnded' };
  }
  let observed:
    | {
        readonly authority: ZLinkAuthorityReadResult;
        readonly terminal: ZLinkCreationTerminalReadResult;
      }
    | undefined;
  let readFailure: unknown;
  try {
    // §7: Read authority FIRST, THEN creation-terminal.
    observed = await readAuthorityThenTerminal(ctx.store, authorityKey, ctx.operation);
  } catch (error) {
    readFailure = error;
  }
  // §7: A readback that finishes after owner lease or lifecycle ended sends NO reply.
  if (!ctx.ownsLive() || isAborted(ctx.leaseLost)) {
    return { kind: 'leaseEnded' };
  }
  if (readFailure !== undefined) {
    if (!isIndeterminateCreationError(readFailure)) {
      throw readFailure;
    }
    const stillLive = await delayWhileLive(ctx.ownsLive, delayMs, ctx.leaseLost);
    if (!stillLive) return { kind: 'leaseEnded' };
    return recoverSettlement(ctx, authorityKey, reservation, nextCreationRetryDelayMs(delayMs));
  }
  if (observed!.terminal.kind === 'found') {
    return {
      kind: 'terminalFound',
      terminalEnvelope: observed!.terminal.terminalEnvelope,
      authority: observed!.authority
    };
  }
  if (
    observed!.authority.kind !== 'snapshot' ||
    !matchesOwnCreating(observed!.authority, reservation, ctx.reservationId)
  ) {
    return { kind: 'reservationEnded', authority: observed!.authority };
  }
  const refreshed = observed!.authority;
  const stillLive = await delayWhileLive(ctx.ownsLive, delayMs, ctx.leaseLost);
  if (!stillLive) return { kind: 'leaseEnded' };
  return settleAttempt(ctx, authorityKey, refreshed, nextCreationRetryDelayMs(delayMs));
}

function matchesOwnCreating(
  candidate: ZLinkAuthoritySnapshot,
  reservation: ZLinkAuthoritySnapshot,
  reservationId: string
): boolean {
  return (
    candidate.allocation.state === 'reserved' &&
    candidate.objectGeneration === reservation.objectGeneration &&
    candidate.authorityOwnerGeneration === reservation.authorityOwnerGeneration &&
    candidate.ownerId === reservation.ownerId &&
    candidate.ownerLeaseGeneration === reservation.ownerLeaseGeneration &&
    candidate.pendingCreation?.reservationId === reservationId
  );
}

async function readAuthorityThenTerminal(
  store: Pick<
    ZLinkAuthorityStore & ZLinkObjectCreationStore,
    'readAuthority' | 'readCreationTerminal'
  >,
  authorityKey: ZLinkAuthorityKey,
  operation: ZLinkCreationOperationIdentity | undefined,
  signal?: AbortSignal
): Promise<{
  readonly authority: ZLinkAuthorityReadResult;
  readonly terminal: ZLinkCreationTerminalReadResult;
}> {
  const authority = await store.readAuthority(authorityKey, signal);
  const terminal: ZLinkCreationTerminalReadResult =
    operation === undefined
      ? { kind: 'missing', storeNow: authority.storeNow }
      : await store.readCreationTerminal(operation, signal);
  return { authority, terminal };
}

async function abortAndFail(
  store: Pick<ZLinkObjectCreationStore, 'abort'>,
  tracked: ZLinkTrackedReservationHandle,
  key: ZLinkObjectCreationKey,
  target: ZLinkObjectCreationTarget,
  authority: ZLinkAuthoritySnapshot,
  reservationId: string,
  failure: unknown,
  ownsLive: () => boolean
): Promise<never> {
  let confirmed = false;
  try {
    const aborted = await store.abort({
      key,
      reservationId,
      expectedStoreVersion: authority.storeVersion.value,
      target
    });
    if (aborted.kind !== 'stale') {
      tracked.markCreationFinished();
      confirmed = true;
    } else {
      tracked.finishUnconfirmedCleanup();
    }
  } catch {
    tracked.finishUnconfirmedCleanup();
  }
  if (!confirmed && !ownsLive()) {
    throw new TargetOutcomeUnconfirmedError();
  }
  throw failure;
}

function isAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true;
}

function delayReserveRetry(
  delayMs: number,
  deadlineUnixMs: bigint,
  signal?: AbortSignal
): Promise<void> {
  if (isAborted(signal)) return Promise.resolve();
  const remainingMs = Number(deadlineUnixMs - BigInt(Date.now()));
  if (remainingMs <= 0) return Promise.resolve();
  const waitMs = Math.min(delayMs, remainingMs);
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      timer.cancel();
      resolve();
    };
    const timer = scheduleDeadline(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, waitMs);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function delayWhileLive(
  ownsLive: () => boolean,
  delayMs: number,
  leaseLost?: AbortSignal
): Promise<boolean> {
  if (!ownsLive() || isAborted(leaseLost)) return Promise.resolve(false);
  return new Promise<boolean>((resolve) => {
    const onLost = () => {
      timer.cancel();
      resolve(false);
    };
    const timer = scheduleDeadline(() => {
      leaseLost?.removeEventListener('abort', onLost);
      resolve(ownsLive());
    }, delayMs);
    leaseLost?.addEventListener('abort', onLost, { once: true });
  });
}

function raceWithLeaseLost<T>(
  promise: Promise<ZLinkCreationSettlementResult<T>>,
  leaseLost: AbortSignal
): Promise<ZLinkCreationSettlementResult<T>> {
  if (leaseLost.aborted) {
    promise.catch(() => undefined);
    return Promise.resolve({ kind: 'leaseEnded' });
  }
  return new Promise<ZLinkCreationSettlementResult<T>>((resolve, reject) => {
    let done = false;
    const onLost = () => {
      if (done) return;
      done = true;
      resolve({ kind: 'leaseEnded' });
    };
    leaseLost.addEventListener('abort', onLost, { once: true });
    promise.then(
      (value) => {
        leaseLost.removeEventListener('abort', onLost);
        if (!done) {
          done = true;
          resolve(value);
        }
      },
      (error) => {
        leaseLost.removeEventListener('abort', onLost);
        if (!done) {
          done = true;
          reject(error);
        }
      }
    );
  });
}

function sameOwner(
  left: ZLinkLocationOwnerToken | undefined,
  right: ZLinkLocationOwnerToken | undefined
): boolean {
  return (
    left !== undefined &&
    right !== undefined &&
    left.ownerId === right.ownerId &&
    left.leaseGeneration === right.leaseGeneration
  );
}

function isDataLost(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.DataLost
  );
}

export function isIndeterminateCreationError(error: unknown): boolean {
  if (
    error instanceof TypeError ||
    error instanceof RangeError ||
    error instanceof StoreHandoffError
  ) {
    return false;
  }
  if (error instanceof ZLinkFrameworkException) {
    return (
      error.kind !== ZLinkFrameworkErrorKind.DataLost &&
      error.kind !== ZLinkFrameworkErrorKind.TypeMismatch &&
      error.kind !== ZLinkFrameworkErrorKind.InvalidOperation &&
      error.kind !== ZLinkFrameworkErrorKind.ProtocolError
    );
  }
  return true;
}

function creationDeadlineExceeded(cause?: unknown): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
    'Creation exceeded its end-to-end deadline.',
    true,
    cause
  );
}

export function createTargetLeaseLostSignal(
  ownsLive: () => boolean,
  subscribe?: (onLost: () => void) => () => void
): { readonly signal: AbortSignal; dispose(): void } {
  const controller = new AbortController();
  const check = () => {
    if (!ownsLive() && !controller.signal.aborted) {
      controller.abort();
    }
  };
  const unsubscribe = subscribe?.(check);
  check();
  return {
    signal: controller.signal,
    dispose: () => unsubscribe?.()
  };
}

/** Accepted writes outlive their caller. Lease loss or the host stop deadline ends settlement. */
export function createTargetSettlementStopSignal(
  ownsLive: () => boolean,
  subscribe?: (onLost: () => void) => () => void,
  stopSignal?: AbortSignal
): { readonly signal: AbortSignal; dispose(): void } {
  const controller = new AbortController();
  const check = () => {
    if (!ownsLive() || stopSignal?.aborted === true) controller.abort();
  };
  const unsubscribe = subscribe?.(check);
  stopSignal?.addEventListener('abort', check, { once: true });
  check();
  return {
    signal: controller.signal,
    dispose: () => {
      unsubscribe?.();
      stopSignal?.removeEventListener('abort', check);
    }
  };
}

export function createOperationNodeRid(value: string): RoutingId {
  return value as RoutingId;
}

/**
 * Location runtime §7 (PR #1229): reads a stored creation terminal once after a lost reply.
 * Bounds the Store lookup timer by ownerLeaseRenewTimeoutMs only so the caller's deadlineSignal
 * directly produces DeadlineExceeded without racing a duplicate remainingMs timer.
 */
export async function readStoredCreationTerminalOnce(
  store: Pick<ZLinkObjectCreationStore, 'readCreationTerminal'>,
  operation: ZLinkCreationOperationIdentity,
  deadlineSignal: AbortSignal,
  remainingMs: number,
  ownerLeaseRenewTimeoutMs: number = zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
  callerSignal?: AbortSignal
): Promise<ZLinkCreationTerminalReadResult | undefined> {
  if (isAborted(callerSignal)) return undefined;
  if (isAborted(deadlineSignal) || remainingMs <= 0) return undefined;
  if (ownerLeaseRenewTimeoutMs <= 0) return undefined;
  const lookupDeadline = new AbortController();
  const timer = scheduleDeadline(() => lookupDeadline.abort(), ownerLeaseRenewTimeoutMs);
  const readSignal =
    callerSignal === undefined
      ? AbortSignal.any([deadlineSignal, lookupDeadline.signal])
      : AbortSignal.any([deadlineSignal, lookupDeadline.signal, callerSignal]);
  try {
    return await awaitWithAbort(store.readCreationTerminal(operation, readSignal), readSignal);
  } catch (error) {
    if (isDataLost(error)) throw error;
    if (isAborted(callerSignal)) throw callerSignal!.reason ?? error;
    if (isAborted(deadlineSignal)) throw deadlineSignal.reason ?? error;
    return undefined;
  } finally {
    timer.cancel();
  }
}

export function decodeTerminalOrDataLost<T>(decode: () => T): T {
  try {
    return decode();
  } catch (error) {
    if (isDataLost(error)) throw error;
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Stored creation terminal record is unreadable.',
      error
    );
  }
}
