import { ConnectionAttemptState, type ConnectionAttempt } from '@zlink-systems/zlink';
import type { OperationHandle, PendingOperation } from './operation-registry';
import { isAbortError } from '../abort';
import { remainingRequestTimeout } from '../messaging/request-deadline';
import { RequestResult, SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import { ZLinkFrameworkException } from '../../contracts';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind
} from '../framework-errors-internal';

export interface PeerRouteObservation {
  readonly generation?: bigint;
  readonly ready: boolean;
  readonly selected?: boolean;
  readonly lifecycleGeneration?: bigint;
  readonly endpoint?: string;
  readonly expectation?: {
    readonly lifecycleGeneration?: bigint;
    readonly endpoint?: string;
    readonly securityIdentity?: string;
  };
  /** Immutable socket snapshot; admission selects this target endpoint only while waiting. */
  readonly connectionAttempts?: readonly ConnectionAttempt[];
}

export interface DurableServiceRequestPort {
  readonly requestStopSignal?: AbortSignal;
  readonly preSubmitAbortSignal?: AbortSignal;
  readonly applicationPreSubmitSignal?: AbortSignal;
  observePeerRoute(target: string, lifecycleGeneration?: bigint): PeerRouteObservation;
  observePeerRouteChanged(listener: (target: string) => void): () => void;
  observePeerConnectionIntentRemoved(listener: (target: string) => void): () => void;
  requestService(
    target: string,
    parts: readonly Uint8Array[],
    timeoutMs: number,
    onAdmitted?: () => void,
    existing?: Pick<PendingOperation<unknown>, 'id' | 'deadlineMs'>,
    receiver?: undefined,
    onSubmitted?: () => void
  ): Promise<readonly Buffer[]>;
}

const notSubmittedErrors = new WeakSet<object>();

export function markRequestNotSubmitted(error: unknown): unknown {
  if (typeof error === 'object' && error !== null) notSubmittedErrors.add(error);
  return error;
}

export function wasRequestNotSubmitted(error: unknown): boolean {
  return typeof error === 'object' && error !== null && notSubmittedErrors.has(error);
}

/** Submit §5: one admission decision for application and lifecycle requests. */
export function admitServiceRequest(
  port: Pick<
    DurableServiceRequestPort,
    | 'requestStopSignal'
    | 'preSubmitAbortSignal'
    | 'applicationPreSubmitSignal'
    | 'observePeerRoute'
    | 'observePeerRouteChanged'
    | 'observePeerConnectionIntentRemoved'
  >,
  target: string,
  pending: OperationHandle<unknown>,
  start: (remainingMs: number, finished: () => void) => void,
  failed: (error: unknown) => void,
  operationKind: string | number = 'Request',
  targetNodeGeneration?: bigint | (() => bigint | undefined),
  preSubmitAbortSignal?: AbortSignal
): void {
  const portPreSubmitAbortSignal =
    isApplicationRequest(operationKind) && port.applicationPreSubmitSignal !== undefined
      ? port.applicationPreSubmitSignal
      : port.preSubmitAbortSignal;
  const callerPreSubmitAbortSignal =
    preSubmitAbortSignal === portPreSubmitAbortSignal ? undefined : preSubmitAbortSignal;
  const isPreSubmitAborted = () =>
    portPreSubmitAbortSignal?.aborted === true || callerPreSubmitAbortSignal?.aborted === true;
  const addPreSubmitAbort = () => {
    portPreSubmitAbortSignal?.addEventListener('abort', preSubmitAborted, { once: true });
    callerPreSubmitAbortSignal?.addEventListener('abort', preSubmitAborted, { once: true });
  };
  const removePreSubmitAbort = () => {
    portPreSubmitAbortSignal?.removeEventListener('abort', preSubmitAborted);
    callerPreSubmitAbortSignal?.removeEventListener('abort', preSubmitAborted);
  };
  let baseline: PeerRouteObservation | undefined;
  let submitted = false;
  let disposed = false;
  let unobserveRoute = () => {};
  let unobserveIntent = () => {};
  const cleanup = () => {
    if (disposed) return;
    disposed = true;
    unobserveRoute();
    unobserveIntent();
    port.requestStopSignal?.removeEventListener('abort', stopped);
    removePreSubmitAbort();
    if (pending.promise === undefined) pending.clearFailureDispatcher(cleanup);
  };
  const fail = (error: unknown) => {
    if (disposed) return;
    cleanup();
    failed(error);
  };
  const lifecycleFailure = (error: unknown) => {
    if (!submitted) {
      markRequestNotSubmitted(error);
      fail(error);
    } else {
      cleanup();
      pending.fail(error);
    }
  };
  const unavailable = (message: string) =>
    lifecycleFailure(
      createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        message,
        true
      )
    );
  const stopped = () => {
    const error = port.requestStopSignal?.reason;
    lifecycleFailure(error);
    pending.fail(error);
  };
  // An explicit caller preSubmitAbortSignal (distinct from the port signal)
  // owns the pre-submit abort error kind regardless of which signal fires
  // first or listener registration order. Otherwise, a framework error carried
  // by the port signal governs so host shutdown and draining publication
  // produce the same result.
  const preSubmitAborted = () => {
    if (submitted) return;
    if (callerPreSubmitAbortSignal !== undefined) {
      unavailable('Request peer route is not ready during host shutdown.');
      return;
    }
    const reason = portPreSubmitAbortSignal?.reason;
    if (
      reason instanceof ZLinkFrameworkException &&
      internalFrameworkErrorKind(reason) !== undefined
    ) {
      lifecycleFailure(reason);
      pending.fail(reason);
      return;
    }
    unavailable('Request peer route is not ready during host shutdown.');
  };
  const check = (): boolean => {
    if (disposed || submitted) return true;
    if (port.requestStopSignal?.aborted === true) {
      stopped();
      return true;
    }
    if (!pending.isPending()) {
      cleanup();
      return true;
    }
    try {
      const remaining = remainingRequestTimeout(
        typeof operationKind === 'number' ? 'Request' : operationKind,
        pending.deadlineMs
      )!;
      const generation =
        typeof targetNodeGeneration === 'function' ? targetNodeGeneration() : targetNodeGeneration;
      if (typeof targetNodeGeneration === 'function' && generation === undefined) {
        if (isPreSubmitAborted()) {
          preSubmitAborted();
          return true;
        }
        return false;
      }
      const observation = port.observePeerRoute(target, generation);
      if (pending.nodeRequestStartedMs !== undefined && observation.selected === true) {
        pending.routeSelectedMs ??= performance.now();
        pending.routeGeneration = observation.generation;
      }
      const attempts =
        baseline !== undefined || !observation.ready
          ? observation.connectionAttempts?.filter(
              (attempt) => attempt.endpoint === observation.endpoint
            )
          : undefined;
      if (
        baseline !== undefined &&
        baseline.expectation !== undefined &&
        (baseline.expectation.lifecycleGeneration !==
          observation.expectation?.lifecycleGeneration ||
          baseline.expectation.endpoint !== observation.expectation?.endpoint ||
          baseline.expectation.securityIdentity !== observation.expectation?.securityIdentity)
      ) {
        unavailable('Request target descriptor changed.');
        return true;
      }
      // Compare the waiting request's tokens before accepting a recovered route.
      if (
        baseline !== undefined &&
        (baseline.connectionAttempts ?? []).some(
          (previous) =>
            attempts?.some(
              (current) =>
                current.intentId === previous.intentId &&
                current.lastFailureId === previous.lastFailureId
            ) !== true
        )
      ) {
        unavailable('Request connection intent ended, changed, or failed.');
        return true;
      }
      if (
        baseline !== undefined &&
        (baseline.connectionAttempts ?? []).length === 0 &&
        attempts?.some((attempt) => attempt.lastFailureId !== 0n) === true
      ) {
        unavailable('Request first connection observation contains a failure.');
        return true;
      }
      if (observation.ready) {
        submitted = true;
        unobserveRoute();
        removePreSubmitAbort();
        start(remaining, cleanup);
        return true;
      }
      if (isPreSubmitAborted()) {
        preSubmitAborted();
        return true;
      }
      if (
        observation.selected !== true &&
        attempts?.some((attempt) => attempt.state === ConnectionAttemptState.AttemptFailed) === true
      ) {
        unavailable('Request connection attempt failed.');
        return true;
      }
      if (baseline === undefined || (baseline.connectionAttempts ?? []).length === 0)
        baseline = { ...observation, connectionAttempts: attempts };
    } catch (error) {
      fail(error);
      return true;
    }
    return false;
  };
  if (check()) return;

  unobserveRoute = port.observePeerRouteChanged((rid) => {
    if (rid === target) check();
  });
  unobserveIntent = port.observePeerConnectionIntentRemoved((rid) => {
    if (rid === target) unavailable('Request target node lifecycle ended.');
  });
  if (pending.promise === undefined) pending.setFailureDispatcher(cleanup);
  else
    void pending.promise.then(cleanup, (error) => {
      if (!submitted) fail(error);
      else cleanup();
    });
  port.requestStopSignal?.addEventListener('abort', stopped, { once: true });
  addPreSubmitAbort();
  if (port.requestStopSignal?.aborted === true) stopped();
  else check();
}

function isApplicationRequest(operationKind: string | number): boolean {
  return (
    typeof operationKind === 'number' ||
    operationKind === 'spotRequest' ||
    operationKind === 'actorRequest' ||
    operationKind === 'instanceSpotRequest'
  );
}

/** The lifecycle adapter preserves its physical reply decoder and sender operation. */
export function requestDurableService(
  port: DurableServiceRequestPort,
  target: string,
  parts: readonly Uint8Array[] | (() => readonly Uint8Array[]),
  pending: PendingOperation<unknown>,
  operationKind: string,
  signal?: AbortSignal,
  onSubmitted?: (signal: AbortSignal) => Promise<void>,
  onAdmitted?: () => void,
  targetNodeGeneration?: bigint | (() => bigint | undefined),
  preSubmitAbortSignal?: AbortSignal
): Promise<readonly Buffer[]> {
  const stop = new AbortController();
  const cancellation = AbortSignal.any([
    stop.signal,
    ...(signal === undefined ? [] : [signal]),
    ...(port.requestStopSignal === undefined ? [] : [port.requestStopSignal])
  ]);
  const cancelled = () => pending.fail(cancellation.reason);
  cancellation.addEventListener('abort', cancelled, { once: true });
  const complete = () => {
    cancellation.removeEventListener('abort', cancelled);
    stop.abort();
  };
  void pending.promise.then(complete, complete);
  return new Promise((resolve, reject) => {
    if (cancellation.aborted) {
      cancelled();
      reject(cancellation.reason);
      return;
    }
    admitServiceRequest(
      port,
      target,
      pending,
      (remaining, finished) => {
        const reply = port.requestService(
          target,
          typeof parts === 'function' ? parts() : parts,
          remaining,
          onAdmitted,
          pending,
          undefined,
          onSubmitted === undefined
            ? undefined
            : () => {
                try {
                  void onSubmitted(cancellation).catch((error) => pending.fail(error));
                } catch (error) {
                  pending.fail(error);
                }
              }
        );
        void reply.then(
          (value) => {
            finished();
            resolve(value);
          },
          (error) => {
            finished();
            // A withdrawn request ends with the result its operation already has.
            if (isAbortError(error) && !pending.isPending())
              resolve(pending.promise as Promise<readonly Buffer[]>);
            else reject(error);
          }
        );
      },
      (error) => {
        pending.fail(error);
        reject(error);
      },
      operationKind,
      targetNodeGeneration,
      preSubmitAbortSignal
    );
  });
}

export function durableRequestCanReplay(error: unknown): boolean {
  if (!isZLinkBackendResultError(error)) return false;
  return error.operation === 'request'
    ? error.result === RequestResult.NotConnected || error.result === RequestResult.TimedOut
    : error.result === SubmitResult.NotConnected ||
        error.result === SubmitResult.NotFound ||
        error.result === SubmitResult.NotAdmitted ||
        error.result === SubmitResult.Backpressured;
}
