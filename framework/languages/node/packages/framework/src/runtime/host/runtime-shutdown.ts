import { traceShutdownStep } from '../diagnostics';
import type { SpotClosingDeadline } from '../spots/spot-closing';
import type { ZLinkBackendContext } from '../backend';
import type { ZLinkChannelRuntimeManager } from '../channels';
import type { ZLinkFrameworkExecutionState } from '../execution';
import type { ZLinkLocationRuntime } from '../locations';
import type { ZLinkSpotNodeRuntimeManager } from '../spots';
import type { ZLinkStreamRuntimeManager } from '../streams';
import type { ZLinkLocationRuntimeStopSnapshot } from './location-runtime-owner';
import { awaitWithAbort, isAbortError } from '../abort';
import type { StoreProviderLifetime } from '../locations/store-provider-lifetime';

interface ZLinkRuntimeOwnedStore {
  dispose?(): void | Promise<void>;
}

export interface ZLinkRuntimeStartRollbackParts {
  readonly context: Pick<ZLinkBackendContext, 'dispose'>;
  readonly startedLocationRuntime?: ZLinkLocationRuntime;
  readonly streamRuntime?: ZLinkStreamRuntimeManager;
  readonly spotNodeRuntime?: ZLinkSpotNodeRuntimeManager;
  readonly channelRuntime?: ZLinkChannelRuntimeManager;
  readonly ownedStores?: ReadonlyMap<ZLinkRuntimeOwnedStore, StoreProviderLifetime>;
  readonly shutdownSignal?: AbortSignal;
}

export interface ZLinkRuntimeStopParts {
  readonly state: ZLinkFrameworkExecutionState;
  readonly cleanupDeadline?: SpotClosingDeadline;
  readonly listenerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal };
  readonly routerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal };
  readonly shutdownSignal?: AbortSignal;
  readonly locationSnapshot: ZLinkLocationRuntimeStopSnapshot;
  readonly streamRuntime?: ZLinkStreamRuntimeManager;
  readonly spotNodeRuntime?: ZLinkSpotNodeRuntimeManager;
  readonly channelRuntime?: ZLinkChannelRuntimeManager;
  readonly serviceRelocation?: {
    drainActorJoinSources?(): Promise<void>;
    dispose(): Promise<void>;
  };
  readonly ownedStores?: ReadonlyMap<ZLinkRuntimeOwnedStore, StoreProviderLifetime>;
}

export async function rollbackRuntimeStart(parts: ZLinkRuntimeStartRollbackParts): Promise<void> {
  const errors: unknown[] = [];
  await runShutdownStep(errors, () => parts.streamRuntime?.dispose());
  await runShutdownStep(errors, () => parts.spotNodeRuntime?.dispose());
  await runShutdownStep(errors, () => parts.channelRuntime?.dispose());
  await runShutdownStep(errors, () => parts.startedLocationRuntime?.stop(parts.shutdownSignal));
  if (errors.length === 0) await runShutdownStep(errors, () => parts.context.dispose());
  await disposeOwnedStores(parts.ownedStores, errors);
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, 'Framework start rollback failed.');
}

export async function stopRuntimeParts(parts: ZLinkRuntimeStopParts): Promise<void> {
  const state = parts.state;
  const errors: unknown[] = [];
  await runShutdownStep(
    errors,
    // After the deadline the Store call submitted by the source settlement is cancelled;
    // shutdown observes its end before it returns (host relocation section 14).
    async () => await parts.serviceRelocation?.drainActorJoinSources?.(),
    'accepted_work.actor_join_sources'
  );
  await runShutdownStep(
    errors,
    () => parts.streamRuntime?.dispose(parts.shutdownSignal, parts.listenerLingerDeadline),
    'transport_cleanup.streams'
  );
  await runShutdownStep(
    errors,
    () =>
      parts.spotNodeRuntime?.dispose(
        parts.shutdownSignal,
        parts.cleanupDeadline,
        parts.routerLingerDeadline
      ),
    'transport_cleanup.spot_nodes'
  );
  await runShutdownStep(
    errors,
    () => parts.channelRuntime?.dispose(parts.shutdownSignal, parts.listenerLingerDeadline),
    'transport_cleanup.channels'
  );
  await runShutdownStep(
    errors,
    () => awaitWithAbort(Promise.resolve(parts.serviceRelocation?.dispose()), parts.shutdownSignal),
    'owner_cleanup.service_relocation'
  );
  await runShutdownStep(
    errors,
    () => parts.locationSnapshot.lifecycle?.dispose(),
    'owner_cleanup.location_lifecycle'
  );
  await runShutdownStep(
    errors,
    () => parts.locationSnapshot.runtime?.stop(parts.shutdownSignal),
    'owner_cleanup.location_runtime'
  );
  await traceShutdownStep('transport_cleanup.listener_tasks', () =>
    Promise.allSettled(
      state.listenerTasks.map((task) =>
        traceShutdownStep('transport_cleanup.listener_task', () => task)
      )
    )
  );
  if (errors.every(isShutdownAbort))
    await runShutdownStep(errors, () => state.dispose(), 'transport_cleanup.execution_state');
  await disposeOwnedStores(parts.ownedStores, errors, 'owner_cleanup.store');
  const failures = errors.filter((error) => !isShutdownAbort(error));
  for (const failure of failures) {
    state.errorSink.reportRuntimeTaskException('framework shutdown', failure);
  }
  if (failures.length === 1) throw failures[0];
  if (failures.length > 1) {
    throw new AggregateError(failures, 'Framework runtime shutdown failed.');
  }
}

async function disposeOwnedStores(
  stores: ReadonlyMap<ZLinkRuntimeOwnedStore, StoreProviderLifetime> | undefined,
  errors: unknown[],
  stage?: string
): Promise<void> {
  for (const lifetime of stores?.values() ?? []) {
    await runShutdownStep(errors, () => lifetime.dispose(), stage);
  }
}

async function runShutdownStep(
  errors: unknown[],
  step: () => Promise<unknown> | unknown,
  stage?: string
): Promise<void> {
  try {
    if (stage === undefined) await step();
    else await traceShutdownStep(stage, step);
  } catch (error) {
    errors.push(error);
  }
}

function isShutdownAbort(error: unknown): boolean {
  if (isAbortError(error)) return true;
  return error instanceof AggregateError && error.errors.every((nested) => isShutdownAbort(nested));
}
