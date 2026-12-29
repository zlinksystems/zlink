import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { awaitWithAbort } from '../abort';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import { scheduleDeadline } from '../execution/deadline-timer';
import {
  DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
  createObjectOperationDeadline,
  readCreationAuthority
} from './object-operation-deadline';
import { routingIdsEqual } from '../routing-id';
import { readCreationRequest } from '../locations/creation-request-record';
import { randomOperationId } from '../locations/creation-operation-id';
import {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} from '../foundation/creation-operation-terminal-codec';
import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';
import { RequestResult } from '../backend/runtime-values';
import { isZLinkBackendResultError } from '../backend/runtime-values';
import {
  type RoutingId,
  type SpotRef,
  type ZLinkSpotCreateResult,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind,
  ZLinkSpotCreateState
} from '../../contracts';

import {
  decodeServiceClosingSpotAuthority,
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload
} from '../foundation/service-authority-payload-codec';
import type { ServiceUserSpotOperationResult } from '../foundation/service-stateful-runtime';
import type {
  ServiceDirectSpotRouteFence,
  ServiceUserSpotCloseRecord,
  ServiceUserSpotCreateRecord
} from '../foundation/service-stateful-wire-codec';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKindFromWireReply,
  wireReplyFailureException
} from '../framework-errors-internal';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { settleCreationCommit } from '../locations/creation-commit-settlement';
import { sameAuthorityIncarnation } from '../locations/lifecycle-runtime';
import { ZLinkPlacementExclusions } from '../locations/placement-exclusions';
import type { ZLinkUserSpotClosingAuthority } from '../locations/spot-location-claims';
import type { ZLinkOwnerLeaseTracker } from '../locations/lease-tracker';
import type { ZLinkLocationLifecycle } from '../locations/lifecycle';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkCreationOperationIdentity,
  ZLinkLocationOwnerToken,
  ZLinkObjectReserveResult
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import { isCreationPreparationError } from '../creation-preparation-error';
import type { ZLinkLocalSpotCreateResult } from '../spots/spot-manager-internal-contracts';
const DEFAULT_USER_SPOT_POLL_INTERVAL_MS = 10;
// The one typed Failed terminal every User Spot creation failure records
// (spec 01-location-runtime §7 Exception row; error model SpotCreateFailed).
const SPOT_CREATE_FAILED_TERMINAL = encodeCreationOperationTerminal({
  terminalResult: RequestResult.InternalError,
  failureCode: ServiceWireFrameworkErrorCode.spotCreateFailed
});

export interface ZLinkUserSpotCreationCoordinatorOptions {
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly store: ZLinkObjectCreationStore & ZLinkAuthorityStore;
  readonly leaseTracker: Pick<ZLinkOwnerLeaseTracker, 'isOwnerTokenLive'>;
  readonly target: (
    request: Pick<ZLinkUserSpotCreationRequest, 'meshName' | 'stableType'>,
    signal?: AbortSignal,
    excluded?: ZLinkPlacementExclusions
  ) => Promise<
    | {
        readonly meshName: string;
        readonly nodeRid: RoutingId;
        readonly nodeGeneration: bigint;
        readonly descriptorRevision: bigint;
        readonly owner: ZLinkLocationOwnerToken;
        readonly isLocal: boolean;
      }
    | undefined
  >;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly pollIntervalMs?: number;
  readonly cleanupTimeoutMs?: number;
  readonly remoteCreate?: (
    meshName: string,
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ) => Promise<ServiceUserSpotOperationResult>;
  readonly encodeRemoteReply?: (reply: unknown) => Uint8Array;
  readonly decodeRemoteReply?: (payload: Uint8Array) => unknown;
  /** Records the committed Ready fence on the owning MeshNode before publication. */
  readonly publishReadyRoute?: (
    meshName: string,
    route: ServiceDirectSpotRouteFence,
    authority: ZLinkAuthoritySnapshot
  ) => void;
  /** Removes the committed Ready fence after the authority is deleted. */
  readonly forgetReadyRoute?: (meshName: string, route: ServiceDirectSpotRouteFence) => void;
  readonly writeAuthority?: ZLinkLocationLifecycle['writeAuthority'];
  readonly joinPendingClose?: (
    record: ServiceUserSpotCloseRecord,
    signal?: AbortSignal
  ) => Promise<boolean> | undefined;
}

export interface ZLinkUserSpotCreationRequest {
  readonly meshName?: string;
  readonly spotId: RoutingId;
  readonly stableType: string;
  readonly requestPayload: Uint8Array;
  readonly timeoutMs: number;
  readonly signal?: AbortSignal;
  readonly generatedIdentity?: boolean;
}

export interface ZLinkUserSpotCreationResult {
  readonly result: ZLinkSpotCreateResult;
  readonly spot: SpotRef;
  readonly encodedReply?: Uint8Array;
}

export interface ZLinkUserSpotCloseTarget {
  readonly spot: SpotRef;
  readonly snapshot: ZLinkAuthoritySnapshot;
}

/**
 * Makes generic Location Store reservation the only visibility barrier for a
 * User Spot. Only the reservation winner invokes application lifecycle code.
 */
export class ZLinkUserSpotCreationCoordinator {
  private readonly localCreations = new Map<string, Promise<ZLinkUserSpotCreationResult>>();
  private readonly remoteCreations = new Map<
    string,
    {
      readonly fingerprint: string;
      readonly result: Promise<ZLinkUserSpotCreationResult>;
    }
  >();

  constructor(private readonly options: ZLinkUserSpotCreationCoordinatorOptions) {}

  async getOrCreate(
    request: ZLinkUserSpotCreationRequest,
    materialize: (
      target: {
        readonly meshName: string;
        readonly nodeRid: RoutingId;
        readonly isLocal: boolean;
      },
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>
  ): Promise<ZLinkUserSpotCreationResult> {
    const deadlineUnixMs = Date.now() + request.timeoutMs;
    const remainingMs = Math.max(0, request.timeoutMs);
    request.signal?.throwIfAborted();
    if (this.options.admission !== undefined) {
      this.options.admission.requireSpotCreate('User Spot create', request.meshName);
      return await this.options.admission.runMembershipOperation('User Spot create', () =>
        this.getOrCreateAdmitted(request, materialize, discard, deadlineUnixMs, remainingMs)
      );
    }
    return await this.getOrCreateAdmitted(
      request,
      materialize,
      discard,
      deadlineUnixMs,
      remainingMs
    );
  }

  private async getOrCreateAdmitted(
    request: ZLinkUserSpotCreationRequest,
    materialize: (
      target: {
        readonly meshName: string;
        readonly nodeRid: RoutingId;
        readonly isLocal: boolean;
      },
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard: ((signal?: AbortSignal) => Promise<void>) | undefined,
    deadlineUnixMs: number,
    remainingMs: number
  ): Promise<ZLinkUserSpotCreationResult> {
    const deadline = createObjectOperationDeadline(
      remainingMs,
      'User Spot creation',
      request.signal
    );
    const deadlineMs = performance.now() + remainingMs;
    const signal = deadline.signal;
    const excluded = new ZLinkPlacementExclusions();
    const creationTerm = this.options.admission?.captureExecutionTerm();
    let reselect = false;
    try {
      placement: for (;;) {
        if (reselect) {
          const decision = this.options.admission?.checkExecutionTerm(creationTerm);
          if (decision === 'paused' || decision === 'lost')
            await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
          signal.throwIfAborted();
          reselect = false;
        }
        let target: Awaited<ReturnType<ZLinkUserSpotCreationCoordinatorOptions['target']>>;
        let reserved: ZLinkObjectReserveResult;
        for (;;) {
          try {
            const spot = await this.awaitReady(request, signal, excluded);
            if (spot !== undefined) {
              deadline.close();
              return { result: { spot, state: ZLinkSpotCreateState.Existing }, spot };
            }
            target = await this.options.target(request, signal, excluded).catch((error) => {
              if (error instanceof ZLinkFrameworkException) throw error;
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.RequestFailed,
                'User Spot placement provider failed.',
                false,
                error
              );
            });
          } catch (error) {
            deadline.close();
            throw error;
          }
          if (target === undefined) {
            try {
              const current = await this.options.store.readAuthority(
                encodeAuthorityKey('user_spot', String(request.spotId)),
                signal
              );
              if (current.kind !== 'missing') {
                reselect = true;
                continue placement;
              }
            } catch (error) {
              deadline.close();
              throw error;
            }
            deadline.close();
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
              'No eligible User Spot placement target is ready.',
              true
            );
          }
          const owner = target.owner;
          const authorityTarget = {
            meshName: target.meshName,
            nodeRid: target.nodeRid,
            nodeLifecycleGeneration: target.nodeGeneration,
            owner
          };
          const executionDecision = this.options.admission?.checkExecutionTerm(creationTerm);
          if (executionDecision === 'paused' || executionDecision === 'lost')
            await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
          signal.throwIfAborted();
          const reservationDeadline = createObjectOperationDeadline(
            Math.max(0, deadlineMs - performance.now()),
            'User Spot creation'
          );
          const reservation = this.options.store.reserve(
            {
              key: { kind: 'user_spot', globalId: String(request.spotId) },
              intent: { stableType: request.stableType, requestBytes: request.requestPayload },
              target: authorityTarget,
              creatingPayload: encodeServiceUserSpotAuthorityPayload({
                state: 'creating',
                stableType: request.stableType,
                spotId: String(request.spotId),
                ownerId: owner.ownerId,
                ownerLeaseGeneration: owner.leaseGeneration,
                ownerMeshName: target.meshName,
                ownerNodeRid: String(target.nodeRid),
                ownerNodeGeneration: target.nodeGeneration
              }),
              capacity: {
                actors: 0,
                spots: 1,
                spotType: {
                  objectKind: 'user_spot',
                  stableType: request.stableType,
                  count: 1
                }
              }
            },
            reservationDeadline.signal,
            BigInt(deadlineUnixMs)
          );
          try {
            reserved = await awaitWithAbort(reservation, signal);
          } catch (error) {
            deadline.close();
            if (signal.aborted) {
              void reservation
                .then(async (late) => {
                  if (late.kind !== 'reserved') return;
                  const cleanup = createObjectOperationDeadline(
                    this.options.cleanupTimeoutMs ?? DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
                    'User Spot creation'
                  );
                  try {
                    await this.options.store.abort(
                      {
                        key: { kind: 'user_spot', globalId: String(request.spotId) },
                        reservationId: late.creating.pendingCreation!.reservationId,
                        expectedStoreVersion: late.creating.storeVersion.value,
                        target: authorityTarget
                      },
                      cleanup.signal
                    );
                  } finally {
                    cleanup.close();
                  }
                })
                .catch(() => undefined);
              signal.throwIfAborted();
            }
            if (error instanceof ZLinkFrameworkException) throw error;
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestFailed,
              'User Spot reservation Store operation failed.',
              false,
              error
            );
          } finally {
            reservationDeadline.close();
          }
          if (
            reserved.kind === 'alreadyExists' ||
            (reserved.kind === 'conflict' && reserved.current.kind === 'snapshot')
          ) {
            reselect = true;
            continue placement;
          }
          if (reserved.kind === 'placementCapacityExhausted') {
            excluded.excludeNode(target);
            reselect = true;
            continue placement;
          }
          if (reserved.kind === 'conflict') {
            excluded.excludeRecord(target);
            reselect = true;
            continue placement;
          }
          break;
        }

        if (reserved.kind === 'typeMismatch') {
          deadline.close();
          if (request.generatedIdentity === true) {
            throw spotIdConflict(request.spotId);
          }
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
            `User Spot '${String(request.spotId)}' has another stable type.`
          );
        }
        if (reserved.kind !== 'reserved') {
          deadline.close();
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestFailed,
            `User Spot reservation failed: ${reserved.kind}.`
          );
        }

        let targetDispatched = false;
        try {
          signal.throwIfAborted();
          if (target.isLocal) {
            targetDispatched = true;
            return await this.handleLocalCreate(
              localCreationRecord(
                request,
                reserved.creating,
                target.nodeRid,
                target.nodeGeneration,
                deadlineUnixMs
              ),
              (_payload, authority, localSignal) => materialize(target, authority, localSignal),
              discard,
              signal
            );
          }
          targetDispatched = true;
          const remoteResult = await awaitWithAbort(
            this.remoteCreate(
              request,
              reserved.creating,
              target.nodeRid,
              target.nodeGeneration,
              deadlineUnixMs,
              deadlineMs
            ),
            signal
          );
          if (remoteResult === undefined) {
            excluded.excludeNode(target);
            reselect = true;
            continue placement;
          }
          return remoteResult;
        } catch (error) {
          if (!targetDispatched || (isZLinkBackendResultError(error) && error.phase === 'submit')) {
            const cleanup = createObjectOperationDeadline(
              this.options.cleanupTimeoutMs ?? DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
              'User Spot creation'
            );
            try {
              await this.options.store.abort(
                {
                  key: { kind: 'user_spot', globalId: String(request.spotId) },
                  reservationId: reserved.creating.pendingCreation!.reservationId,
                  expectedStoreVersion: reserved.creating.storeVersion.value,
                  target: {
                    meshName: target.meshName,
                    nodeRid: target.nodeRid,
                    nodeLifecycleGeneration: target.nodeGeneration,
                    owner: target.owner
                  }
                },
                cleanup.signal
              );
            } finally {
              cleanup.close();
            }
          }
          throw error;
        }
      }
    } finally {
      deadline.close();
    }
  }

  async close(
    spot: SpotRef,
    closeOwner: (
      current: SpotRef,
      beginAuthority: (onCommitted: () => void) => Promise<ZLinkUserSpotClosingAuthority>
    ) => Promise<boolean>,
    signal?: AbortSignal
  ): Promise<boolean> {
    const resolved = await this.resolveCloseTarget(spot, signal);
    if (resolved === undefined) return false;
    const { spot: currentRef, snapshot: current } = resolved;
    const key = encodeAuthorityKey('user_spot', String(spot.spotId));
    return await closeOwner(currentRef, async (onCommitted) =>
      this.commitCloseAuthority(key, current, String(spot.spotId), onCommitted)
    );
  }

  /** Commits Closing for the owner's own incarnation when its context requests Close. */
  async beginOwnerClose(
    spot: SpotRef,
    onCommitted: () => void
  ): Promise<ZLinkUserSpotClosingAuthority | undefined> {
    const resolved = await this.resolveCloseTarget(spot);
    if (resolved === undefined) return undefined;
    const spotId = String(spot.spotId);
    return await this.commitCloseAuthority(
      encodeAuthorityKey('user_spot', spotId),
      resolved.snapshot,
      spotId,
      onCommitted
    );
  }

  async resolveCloseTarget(
    spot: SpotRef,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCloseTarget | undefined> {
    const key = encodeAuthorityKey('user_spot', String(spot.spotId));
    const current = await this.options.store.readAuthority(key, signal);
    if (current.kind === 'missing') return undefined;
    return {
      spot: requireCloseTarget(current, String(spot.spotId), {
        objectGeneration: spot.objectGeneration,
        nodeRid: String(spot.nodeRid),
        meshName: spot.meshName
      }),
      snapshot: current
    };
  }

  async handleNonServingRemoteCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    signal?: AbortSignal,
    refusalKind: ZLinkFrameworkInternalErrorKind = ZLinkFrameworkInternalErrorKind.RouteNotConnected
  ): Promise<ZLinkUserSpotCreationResult> {
    const operation = {
      sourceNodeRid: record.sourceNodeRid as RoutingId,
      sourceNodeGeneration: record.sourceNodeGeneration,
      operationId: record.operation
    };
    const key = encodeAuthorityKey('user_spot', record.spotId);
    const current = await readCreationAuthority(
      this.options.store,
      key,
      'User Spot creation',
      signal
    );
    const retained = await this.options.store.readCreationTerminal(operation, signal);
    if (retained.kind === 'found') {
      return this.replayCreation(record, retained.terminalEnvelope);
    }
    if (current.kind === 'snapshot' && matchesUserSpotReservation(current, record)) {
      const cleanupDeadline = createObjectOperationDeadline(
        this.options.cleanupTimeoutMs ?? DEFAULT_CREATION_CLEANUP_TIMEOUT_MS,
        'User Spot creation'
      );
      try {
        await this.options.store.abort(
          {
            key: { kind: 'user_spot' as const, globalId: record.spotId },
            reservationId: record.reservation.reservationId,
            expectedStoreVersion: current.storeVersion.value,
            target: {
              meshName: current.allocation.descriptor.meshName,
              nodeRid: current.allocation.descriptor.rid,
              nodeLifecycleGeneration: current.allocation.descriptorLifecycleGeneration,
              owner: {
                ownerId: current.ownerId,
                leaseGeneration: current.ownerLeaseGeneration
              }
            }
          },
          cleanupDeadline.signal
        );
      } finally {
        cleanupDeadline.close();
      }
    }
    const isShutdown = refusalKind === ZLinkFrameworkInternalErrorKind.RuntimeShutdown;
    throw createInternalFrameworkException(
      isShutdown
        ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
        : ZLinkFrameworkInternalErrorKind.RouteNotConnected,
      `User Spot '${record.spotId}' creation target is not accepting new assignments.`,
      !isShutdown
    );
  }

  async handleRemoteCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCreationResult> {
    const key = `${record.spotId}\0${record.reservation.reservationId}`;
    const fingerprint = remoteCreationFingerprint(record);
    let admitted = this.remoteCreations.get(key);
    if (admitted !== undefined && admitted.fingerprint !== fingerprint) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'Remote User Spot reservation was reused with different immutable content.'
      );
    }
    if (admitted === undefined) {
      const result = this.materializeRemoteCreate(record, materialize, discard, signal);
      admitted = { fingerprint, result };
      this.remoteCreations.set(key, admitted);
      void result
        .finally(() => {
          if (this.remoteCreations.get(key)?.result === result) {
            this.remoteCreations.delete(key);
          }
        })
        .catch(() => undefined);
    }
    return await admitted.result;
  }

  private async handleLocalCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCreationResult> {
    const key = record.reservation.reservationId;
    let admitted = this.localCreations.get(key);
    if (admitted === undefined) {
      admitted =
        this.options.admission !== undefined
          ? this.options.admission.runMembershipOperation('User Spot create', () =>
              this.materializeRemoteCreate(record, materialize, discard, signal)
            )
          : this.materializeRemoteCreate(record, materialize, discard, signal);
      this.localCreations.set(key, admitted);
      void admitted
        .finally(() => {
          if (this.localCreations.get(key) === admitted) {
            this.localCreations.delete(key);
          }
        })
        .catch(() => undefined);
    }
    return await admitted;
  }

  private async materializeRemoteCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCreationResult> {
    const operation = {
      sourceNodeRid: record.sourceNodeRid as RoutingId,
      sourceNodeGeneration: record.sourceNodeGeneration,
      operationId: record.operation
    };
    const key = encodeAuthorityKey('user_spot', record.spotId);
    const current = await readCreationAuthority(
      this.options.store,
      key,
      'User Spot creation',
      signal
    );
    const exactIdentity =
      current.kind === 'snapshot' && matchesUserSpotReservation(current, record);
    if (!exactIdentity) {
      const retained = await this.options.store.readCreationTerminal(operation, signal);
      if (retained.kind === 'found') {
        return this.replayCreation(record, retained.terminalEnvelope);
      }
      // Ready is the durable success record, including after a target restart.
      if (
        current.kind === 'snapshot' &&
        current.allocation.state === 'active' &&
        current.objectGeneration === record.reservation.objectGeneration
      ) {
        const spot: SpotRef = {
          spotId: record.spotId as RoutingId,
          objectGeneration: record.reservation.objectGeneration,
          meshName: record.meshName,
          nodeRid: record.reservation.targetNodeRid as RoutingId
        };
        return { result: { spot, state: ZLinkSpotCreateState.Created }, spot };
      }
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        'Remote User Spot reservation fence is stale.'
      );
    }
    const spot: SpotRef = {
      spotId: record.spotId as RoutingId,
      objectGeneration: current.objectGeneration,
      meshName: current.allocation.descriptor.meshName,
      nodeRid: current.allocation.descriptor.rid
    };
    const pending = current.pendingCreation!;
    const reservation = {
      key: { kind: 'user_spot' as const, globalId: record.spotId },
      reservationId: pending.reservationId,
      expectedStoreVersion: current.storeVersion.value,
      target: {
        meshName: current.allocation.descriptor.meshName,
        nodeRid: current.allocation.descriptor.rid,
        nodeLifecycleGeneration: current.allocation.descriptorLifecycleGeneration,
        owner: {
          ownerId: current.ownerId,
          leaseGeneration: current.ownerLeaseGeneration
        }
      }
    };
    let local: ZLinkLocalSpotCreateResult | undefined;
    let invokingApplication = false;
    let recordedIntegrityFailure = false;
    let readyCommitSubmitted = false;
    try {
      signal?.throwIfAborted();
      const requestPayload = await readCreationRequest(this.options.store, pending, signal);
      if (requestPayload === undefined) {
        await this.recordFailedCreation(reservation, operation, record.deadlineUnixMs, signal);
        recordedIntegrityFailure = true;
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotCreateFailed,
          'User Spot creation request failed integrity validation.'
        );
      }
      invokingApplication = true;
      local = await materialize(requestPayload, current, signal ?? new AbortController().signal);
      invokingApplication = false;
      signal?.throwIfAborted();
      if (local.state === ZLinkSpotCreateState.Rejected) {
        const encodeReply = this.options.encodeRemoteReply;
        if (local.reply !== undefined && encodeReply === undefined) {
          throw new ZLinkConfigurationException('User Spot creation reply encoder is missing.');
        }
        const encodedReply =
          local.reply === undefined ? undefined : Buffer.from(encodeReply!(local.reply));
        const completion = await this.options.store.completeCreation(
          {
            ...reservation,
            completion: {
              kind: 'rejected',
              terminal: {
                operation,
                terminalEnvelope: encodeCreationOperationTerminal({
                  terminalResult: RequestResult.Ok,
                  failureCode: ServiceWireFrameworkErrorCode.none,
                  creation: { createResult: 'rejected' },
                  ...(encodedReply === undefined
                    ? {}
                    : {
                        applicationPayload: {
                          packetName: 'ZLinkFrameworkUserSpotReply',
                          contentType: 'application/octet-stream',
                          payload: Buffer.from(encodedReply)
                        }
                      })
                }),
                operationDeadline: new Date(Number(record.deadlineUnixMs))
              }
            }
          },
          signal
        );
        if (completion.kind !== 'rejected' && completion.kind !== 'alreadyCompleted') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotMoving,
            'User Spot rejection lost its reservation.'
          );
        }
        await local.publication?.abort();
        await discard?.(signal);
        return completion.kind === 'alreadyCompleted'
          ? this.replayCreation(record, completion.terminal.terminalEnvelope)
          : { result: { spot, state: local.state, reply: local.reply }, spot, encodedReply };
      }
      const shutdownSignal = this.options.shutdownSignal?.();
      let committed;
      try {
        signal?.throwIfAborted();
        if (Date.now() >= Number(record.deadlineUnixMs)) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            'User Spot creation deadline elapsed before Ready commit.',
            true
          );
        }
        readyCommitSubmitted = true;
        committed = await this.options.store.commit(
          {
            ...reservation,
            readyPayload: encodeServiceUserSpotAuthorityPayload({
              state: 'ready',
              stableType: record.stableType,
              spotId: record.spotId,
              ownerId: current.ownerId,
              ownerLeaseGeneration: current.ownerLeaseGeneration,
              ownerMeshName: current.allocation.descriptor.meshName,
              ownerNodeRid: String(current.allocation.descriptor.rid),
              ownerNodeGeneration: current.allocation.descriptorLifecycleGeneration
            })
          },
          undefined
        );
        if (committed.kind !== 'committed' && committed.kind !== 'alreadyCommitted') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestFailed,
            `Remote User Spot Ready commit failed: ${committed.kind}.`
          );
        }
      } catch (error) {
        if (readyCommitSubmitted) {
          const settled = await settleCreationCommit<
            | { readonly kind: 'terminal'; readonly terminal: Uint8Array }
            | { readonly kind: 'committed'; readonly authority: ZLinkAuthoritySnapshot }
          >(
            async () => {
              const retained = await this.options.store.readCreationTerminal(
                operation,
                shutdownSignal
              );
              const authority = await this.options.store.readAuthority(
                encodeAuthorityKey('user_spot', record.spotId),
                shutdownSignal
              );
              if (retained.kind === 'found')
                return {
                  kind: 'settled' as const,
                  value: { kind: 'terminal' as const, terminal: retained.terminalEnvelope }
                };
              if (
                authority.kind === 'snapshot' &&
                authority.allocation.state === 'active' &&
                sameAuthorityIncarnation(authority, current) &&
                authority.ownerLeaseGeneration === current.ownerLeaseGeneration
              )
                return {
                  kind: 'settled' as const,
                  value: { kind: 'committed' as const, authority }
                };
              if (
                authority.kind === 'snapshot' &&
                authority.allocation.state === 'reserved' &&
                authority.pendingCreation?.reservationId === reservation.reservationId
              )
                return { kind: 'reservation' as const };
              const confirmed = await this.options.store.readCreationTerminal(
                operation,
                shutdownSignal
              );
              return confirmed.kind === 'found'
                ? {
                    kind: 'settled' as const,
                    value: { kind: 'terminal' as const, terminal: confirmed.terminalEnvelope }
                  }
                : { kind: 'lost' as const };
            },
            async () => {
              const aborted = await this.options.store.abort(reservation, shutdownSignal);
              return aborted.kind === 'aborted' || aborted.kind === 'alreadyAborted';
            },
            shutdownSignal
          );
          if (settled.kind === 'settled' && settled.value.kind === 'terminal') {
            await local.publication?.abort();
            await discard?.(undefined);
            return this.replayCreation(record, settled.value.terminal);
          }
          if (settled.kind === 'settled' && settled.value.kind === 'committed') {
            const readySpot: SpotRef = {
              ...spot,
              objectGeneration: settled.value.authority.objectGeneration
            };
            this.options.publishReadyRoute?.(
              settled.value.authority.allocation.descriptor.meshName,
              readySpotRoute(record.spotId, settled.value.authority),
              settled.value.authority
            );
            await local.publication?.publish();
            return {
              result: { spot: readySpot, state: local.state, reply: local.reply },
              spot: readySpot
            };
          }
          if (settled.kind === 'settled') throw error;
          readyCommitSubmitted = false;
        }
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RequestFailed,
          'User Spot Ready commit Store operation failed.',
          false,
          error
        );
      }
      const readySpot: SpotRef = {
        ...spot,
        objectGeneration: committed.ready.objectGeneration
      };
      this.options.publishReadyRoute?.(
        committed.ready.allocation.descriptor.meshName,
        readySpotRoute(record.spotId, committed.ready),
        committed.ready
      );
      await local.publication?.publish();
      return {
        result: { spot: readySpot, state: local.state, reply: local.reply },
        spot: readySpot
      };
    } catch (error) {
      if (recordedIntegrityFailure) throw error;
      if (readyCommitSubmitted) throw error;
      const recordFailure =
        invokingApplication && signal?.aborted !== true && !isCreationPreparationError(error);
      const publicationCleanup = await Promise.allSettled([
        Promise.resolve().then(() => local?.publication?.abort())
      ]);
      const cleanupTimeout = this.options.cleanupTimeoutMs ?? DEFAULT_CREATION_CLEANUP_TIMEOUT_MS;
      const discardDeadline = createObjectOperationDeadline(cleanupTimeout, 'User Spot creation');
      try {
        await waitForAbort(
          discard?.(discardDeadline.signal) ?? Promise.resolve(),
          discardDeadline.signal
        );
      } catch {
        // Keep the creation error and release the reservation even if local discard failed.
      } finally {
        discardDeadline.close();
      }
      const cleanupDeadline = createObjectOperationDeadline(cleanupTimeout, 'User Spot creation');
      const cleanupSignal = cleanupDeadline.signal;
      const cleanup = await Promise.allSettled([
        waitForAbort(
          recordFailure
            ? this.recordFailedCreation(
                reservation,
                operation,
                record.deadlineUnixMs,
                cleanupSignal
              )
            : this.options.store.abort(reservation, cleanupSignal).then(() => undefined),
          cleanupSignal
        )
      ]);
      cleanupDeadline.close();
      const cleanupErrors = [...publicationCleanup, ...cleanup]
        .filter((item): item is PromiseRejectedResult => item.status === 'rejected')
        .map((item) => item.reason);
      if (cleanupErrors.length > 0) {
        throw new AggregateError(
          [error, ...cleanupErrors],
          'Remote User Spot creation rollback failed.'
        );
      }
      if (signal?.aborted === true) throw signal.reason;
      if (recordFailure) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotCreateFailed,
          `User Spot creation failed: ${error instanceof Error ? error.message : String(error)}`,
          false,
          error
        );
      }
      throw error;
    }
  }

  private replayCreation(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    bytes: Uint8Array
  ): ZLinkUserSpotCreationResult {
    const terminal = decodeCreationOperationTerminal(bytes);
    if (terminal.creation?.createResult !== 'rejected') {
      throw failedCreationException(terminal);
    }
    const spot: SpotRef = {
      spotId: record.spotId as RoutingId,
      objectGeneration: record.reservation.objectGeneration,
      meshName: record.meshName,
      nodeRid: record.reservation.targetNodeRid as RoutingId
    };
    const encodedReply =
      terminal.applicationPayload === undefined
        ? undefined
        : Buffer.from(terminal.applicationPayload.payload);
    return {
      result: {
        spot,
        state: ZLinkSpotCreateState.Rejected,
        reply:
          encodedReply === undefined
            ? undefined
            : (this.options.decodeRemoteReply?.(encodedReply) ?? Buffer.from(encodedReply))
      },
      spot,
      encodedReply
    };
  }

  /**
   * Records the one typed Failed terminal and deletes `Creating` in the same
   * Store write (spec 01-location-runtime §7 Exception row). A reservation that
   * is already gone is not a second failure.
   */
  private async recordFailedCreation(
    reservation: Parameters<ZLinkObjectCreationStore['abort']>[0],
    operation: ZLinkCreationOperationIdentity,
    deadlineUnixMs: bigint,
    signal?: AbortSignal
  ): Promise<void> {
    const completion = await this.options.store.completeCreation(
      {
        ...reservation,
        completion: {
          kind: 'failed',
          terminal: {
            operation,
            terminalEnvelope: SPOT_CREATE_FAILED_TERMINAL,
            operationDeadline: new Date(Number(deadlineUnixMs))
          }
        }
      },
      signal
    );
    if (completion.kind !== 'failed' && completion.kind !== 'alreadyCompleted') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        'User Spot creation failure lost its reservation.'
      );
    }
  }

  async handleRemoteClose(
    record: ServiceUserSpotCloseRecord,
    closeOwner: (
      spot: SpotRef,
      beginAuthority: (onCommitted: () => void) => Promise<ZLinkUserSpotClosingAuthority>,
      signal?: AbortSignal
    ) => Promise<boolean>,
    signal?: AbortSignal,
    canResume?: (spot: SpotRef) => boolean
  ): Promise<boolean> {
    const joined = this.options.joinPendingClose?.(record, signal);
    if (joined !== undefined) return await joined;
    const key = encodeAuthorityKey('user_spot', record.target.spotId);
    const current = await this.options.store.readAuthority(key, signal);
    if (current.kind === 'missing') return false;
    const candidate: SpotRef = {
      spotId: record.target.spotId as RoutingId,
      objectGeneration: current.objectGeneration,
      meshName: current.allocation.descriptor.meshName,
      nodeRid: current.allocation.descriptor.rid
    };
    // A Closing committed by this owner is resumed, so its store version has
    // advanced past the one the source observed.
    const resuming =
      canResume?.(candidate) === true &&
      decodeServiceClosingSpotAuthority(current.payload)?.kind === 'user_spot';
    const spot = requireCloseTarget(current, record.target.spotId, {
      objectGeneration: record.target.objectGeneration,
      nodeRid: record.target.targetNodeRid,
      nodeGeneration: record.target.targetNodeGeneration,
      authorityOwnerGeneration: record.target.authorityOwnerGeneration,
      storeVersion: resuming ? undefined : record.target.expectedStoreVersion
    });
    return await closeOwner(
      spot,
      async (onCommitted) =>
        this.commitCloseAuthority(key, current, record.target.spotId, onCommitted),
      signal
    );
  }

  private async commitCloseAuthority(
    key: ReturnType<typeof encodeAuthorityKey>,
    current: ZLinkAuthoritySnapshot,
    spotId: string,
    onCommitted: () => void
  ): Promise<ZLinkUserSpotClosingAuthority> {
    const closing = await this.beginClosing(key, current, spotId);
    const authority = {
      authorityOwnerGeneration: current.authorityOwnerGeneration,
      readyStoreVersion: current.storeVersion.value,
      closingStoreVersion: closing.storeVersion.value,
      release: async () => {
        this.forgetReadyRoute(spotId as RoutingId, current);
        const deleted = await this.writeOwnedAuthority(key, closing.storeVersion, {
          kind: 'delete'
        });
        if (deleted.kind !== 'deleted') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotMoving,
            `User Spot '${spotId}' authority changed while closing.`,
            true
          );
        }
      }
    };
    onCommitted();
    return authority;
  }

  forgetReadyRoute(spotId: RoutingId, snapshot: ZLinkAuthoritySnapshot): void {
    this.options.forgetReadyRoute?.(
      snapshot.allocation.descriptor.meshName,
      readySpotRoute(spotId, snapshot)
    );
  }

  private writeOwnedAuthority(
    ...write: Parameters<ZLinkAuthorityStore['compareExchangeAuthority']>
  ): ReturnType<ZLinkAuthorityStore['compareExchangeAuthority']> {
    return (
      this.options.writeAuthority?.(...write) ??
      this.options.store.compareExchangeAuthority(...write)
    );
  }

  private async beginClosing(
    key: ReturnType<typeof encodeAuthorityKey>,
    current: ZLinkAuthoritySnapshot,
    spotId: string
  ): Promise<ZLinkAuthoritySnapshot> {
    const ready = decodeServiceReadySpotAuthority(current.payload);
    if (
      ready?.kind !== 'user_spot' ||
      ready.spotId !== spotId ||
      ready.stableType !== current.allocation.stableType
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `User Spot '${spotId}' is not in Framework-owned Ready state.`,
        true
      );
    }
    const closing = await this.writeOwnedAuthority(key, current.storeVersion, {
      kind: 'put',
      payload: userSpotAuthorityPayload(current, spotId, 'closing'),
      generationTransition: 'preserve'
    });
    if (closing.kind === 'stored') {
      return { ...closing, kind: 'snapshot' };
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.SpotMoving,
      `User Spot authority changed while entering Closing.`,
      true
    );
  }

  private async awaitReady(
    request: ZLinkUserSpotCreationRequest,
    signal: AbortSignal,
    excluded: ZLinkPlacementExclusions
  ): Promise<SpotRef | undefined> {
    const key = encodeAuthorityKey('user_spot', String(request.spotId));
    for (;;) {
      signal.throwIfAborted();
      const current = await this.options.store.readAuthority(key, signal);
      if (current.kind === 'missing') return undefined;
      // This authority may release its reservation before the next placement attempt.
      excluded.clear();
      if (request.generatedIdentity === true) throw spotIdConflict(request.spotId);
      if (
        current.allocation.objectKind !== 'user_spot' ||
        current.allocation.stableType !== request.stableType
      ) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
          `User Spot '${String(request.spotId)}' has another stable type.`
        );
      }
      const ownerLive = await this.options.leaseTracker.isOwnerTokenLive(
        {
          ownerId: current.ownerId,
          leaseGeneration: current.ownerLeaseGeneration
        },
        signal
      );
      if (!ownerLive || current.allocation.state !== 'active') {
        const release = this.options.store.releaseEndedReservation;
        if (release === undefined) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotConfigured,
            'User Spot creation requires repository ended-owner release support.'
          );
        }
        if (
          await release.call(this.options.store, key, current.storeVersion.value, signal, {
            key: { kind: 'user_spot', globalId: String(request.spotId) },
            intent: { stableType: request.stableType }
          })
        )
          continue;
        const confirmed = await this.options.store.readAuthority(key, signal);
        if (
          confirmed.kind === 'missing' ||
          confirmed.storeVersion.value !== current.storeVersion.value
        )
          continue;
        if (!ownerLive) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            'User Spot authority owner lease is unavailable.'
          );
        }
      }
      if (
        current.allocation.state === 'active' &&
        decodeServiceClosingSpotAuthority(current.payload) === undefined
      ) {
        return spotRef(current, request);
      }
      await wait(this.options.pollIntervalMs ?? DEFAULT_USER_SPOT_POLL_INTERVAL_MS, signal);
    }
  }

  private async remoteCreate(
    request: ZLinkUserSpotCreationRequest,
    snapshot: ZLinkAuthoritySnapshot,
    targetNodeRid: RoutingId,
    targetNodeGeneration: bigint,
    deadlineUnixMs: number,
    deadlineMs: number
  ): Promise<ZLinkUserSpotCreationResult | undefined> {
    const remote = this.options.remoteCreate;
    const pending = snapshot.pendingCreation;
    if (remote === undefined || pending === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'Remote User Spot creation transport is not configured.'
      );
    }
    const timeoutMs = Math.ceil(deadlineMs - performance.now());
    if (timeoutMs <= 0) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        'Remote User Spot creation exhausted its end-to-end deadline.',
        true
      );
    }
    const result = await remote(
      snapshot.allocation.descriptor.meshName,
      String(targetNodeRid),
      {
        sourceNodeRid: '',
        sourceNodeGeneration: 1n,
        spotId: String(request.spotId),
        stableType: request.stableType,
        reservation: {
          reservationId: pending.reservationId,
          expectedStoreVersion: snapshot.storeVersion.value,
          objectGeneration: snapshot.objectGeneration,
          authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
          targetNodeRid: String(targetNodeRid),
          targetNodeGeneration,
          targetOwnerId: snapshot.ownerId,
          targetOwnerLeaseGeneration: snapshot.ownerLeaseGeneration,
          pendingCapacityDelta: snapshot.allocation.capacity.spots
        },
        deadlineUnixMs: BigInt(deadlineUnixMs)
      },
      timeoutMs
    );
    if (result.terminalResult !== 0 || result.tail?.kind !== 'userSpotCreate') {
      if (
        internalFrameworkErrorKindFromWireReply(result.terminalResult, result.failureCode) ===
        ZLinkFrameworkInternalErrorKind.RouteNotConnected
      )
        return undefined;
      throw remoteUserSpotFailure(
        result.terminalResult,
        result.failureCode,
        'Remote User Spot creation failed.'
      );
    }
    const spot: SpotRef = {
      spotId: request.spotId,
      objectGeneration: result.tail.objectGeneration,
      meshName: snapshot.allocation.descriptor.meshName,
      nodeRid: targetNodeRid
    };
    const state =
      result.tail.createResult === 'existing'
        ? ZLinkSpotCreateState.Existing
        : result.tail.createResult === 'created'
          ? ZLinkSpotCreateState.Created
          : ZLinkSpotCreateState.Rejected;
    return {
      result: {
        spot,
        state,
        ...(result.payload === undefined
          ? {}
          : {
              reply:
                this.options.decodeRemoteReply?.(result.payload.payload) ??
                Buffer.from(result.payload.payload)
            })
      },
      spot
    };
  }
}

function failedCreationException(
  terminal: ReturnType<typeof decodeCreationOperationTerminal>
): ZLinkFrameworkException {
  return wireReplyFailureException(
    terminal.terminalResult,
    terminal.failureCode,
    'User Spot creation failed.'
  );
}

function spotIdConflict(spotId: RoutingId): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.SpotIdConflict,
    `Generated User Spot ID '${String(spotId)}' is already active.`
  );
}

function readySpotRoute(
  spotId: RoutingId,
  snapshot: ZLinkAuthoritySnapshot
): ServiceDirectSpotRouteFence {
  return {
    spot: {
      spotId: String(spotId),
      generation: snapshot.objectGeneration
    },
    targetNodeRid: String(snapshot.allocation.descriptor.rid),
    targetNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration,
    authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
    ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
    storeVersion: snapshot.storeVersion.value
  };
}

/** The Close fence a caller observed; omitted parts are not part of that caller's fence. */
interface ZLinkUserSpotCloseFence {
  readonly objectGeneration: bigint;
  readonly nodeRid: string;
  readonly meshName?: string;
  readonly nodeGeneration?: bigint;
  readonly authorityOwnerGeneration?: bigint;
  readonly storeVersion?: string;
}

/**
 * The single classifier of a Close target (§7, §9): another ObjectGeneration is
 * SpotGenerationStale; any owner fence difference or an authority that is not
 * in a Framework-owned Ready or Closing state is SpotMoving.
 */
function requireCloseTarget(
  current: ZLinkAuthoritySnapshot,
  spotId: string,
  fence: ZLinkUserSpotCloseFence
): SpotRef {
  if (current.objectGeneration !== fence.objectGeneration) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
      `User Spot '${spotId}' generation is stale.`
    );
  }
  // A committed Closing stays the close target: its owner resumes that Close.
  const decoded =
    decodeServiceReadySpotAuthority(current.payload) ??
    decodeServiceClosingSpotAuthority(current.payload);
  const allocation = current.allocation;
  if (
    decoded?.kind !== 'user_spot' ||
    decoded.spotId !== spotId ||
    decoded.ownerId !== current.ownerId ||
    decoded.ownerLeaseGeneration !== current.ownerLeaseGeneration ||
    allocation.objectKind !== 'user_spot' ||
    allocation.state !== 'active' ||
    !routingIdsEqual(allocation.descriptor.rid, fence.nodeRid) ||
    (fence.meshName !== undefined && allocation.descriptor.meshName !== fence.meshName) ||
    (fence.nodeGeneration !== undefined &&
      allocation.descriptorLifecycleGeneration !== fence.nodeGeneration) ||
    (fence.authorityOwnerGeneration !== undefined &&
      current.authorityOwnerGeneration !== fence.authorityOwnerGeneration) ||
    (fence.storeVersion !== undefined && current.storeVersion.value !== fence.storeVersion)
  ) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.SpotMoving,
      `User Spot '${spotId}' owner fence changed or the Spot is moving.`,
      true
    );
  }
  return {
    spotId: spotId as RoutingId,
    objectGeneration: current.objectGeneration,
    meshName: allocation.descriptor.meshName,
    nodeRid: allocation.descriptor.rid
  };
}

function spotRef(
  snapshot: ZLinkAuthoritySnapshot,
  request: ZLinkUserSpotCreationRequest,
  allowPending = false
): SpotRef {
  const decoded = decodeServiceReadySpotAuthority(snapshot.payload);
  if (
    allowPending
      ? snapshot.allocation.objectKind !== 'user_spot' ||
        snapshot.allocation.stableType !== request.stableType
      : decoded?.kind !== 'user_spot' ||
        decoded.stableType !== request.stableType ||
        decoded.spotId !== String(request.spotId)
  ) {
    throw new Error('User Spot Ready authority does not match the requested identity.');
  }
  return {
    spotId: request.spotId,
    objectGeneration: snapshot.objectGeneration,
    meshName: snapshot.allocation.descriptor.meshName,
    nodeRid: snapshot.allocation.descriptor.rid
  };
}

function localCreationRecord(
  request: ZLinkUserSpotCreationRequest,
  snapshot: ZLinkAuthoritySnapshot,
  targetNodeRid: RoutingId,
  targetNodeGeneration: bigint,
  deadlineUnixMs: number
): ServiceUserSpotCreateRecord & { readonly meshName: string } {
  const pending = snapshot.pendingCreation;
  if (pending === undefined) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestFailed,
      'Local User Spot Pending creation projection is missing.'
    );
  }
  return {
    kind: 'userSpotCreate',
    meshName: snapshot.allocation.descriptor.meshName,
    correlation: 1n,
    operation: randomOperationId(),
    sourceNodeRid: String(targetNodeRid),
    sourceNodeGeneration: targetNodeGeneration,
    spotId: String(request.spotId),
    stableType: request.stableType,
    reservation: {
      reservationId: pending.reservationId,
      expectedStoreVersion: snapshot.storeVersion.value,
      objectGeneration: snapshot.objectGeneration,
      authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
      targetNodeRid: String(targetNodeRid),
      targetNodeGeneration,
      targetOwnerId: snapshot.ownerId,
      targetOwnerLeaseGeneration: snapshot.ownerLeaseGeneration,
      pendingCapacityDelta: snapshot.allocation.capacity.spots
    },
    deadlineUnixMs: BigInt(deadlineUnixMs)
  };
}

function matchesUserSpotReservation(
  current: ZLinkAuthoritySnapshot,
  record: ServiceUserSpotCreateRecord
): boolean {
  return (
    current.allocation.state === 'reserved' &&
    current.pendingCreation?.reservationId === record.reservation.reservationId &&
    current.storeVersion.value === record.reservation.expectedStoreVersion &&
    current.allocation.objectKind === 'user_spot' &&
    current.allocation.stableType === record.stableType &&
    current.objectGeneration === record.reservation.objectGeneration &&
    current.authorityOwnerGeneration === record.reservation.authorityOwnerGeneration &&
    routingIdsEqual(current.allocation.descriptor.rid, record.reservation.targetNodeRid) &&
    current.allocation.descriptorLifecycleGeneration === record.reservation.targetNodeGeneration &&
    current.ownerId === record.reservation.targetOwnerId &&
    current.ownerLeaseGeneration === record.reservation.targetOwnerLeaseGeneration &&
    current.allocation.capacity.actors === 0 &&
    current.allocation.capacity.spots === record.reservation.pendingCapacityDelta &&
    current.allocation.capacity.spotType?.objectKind === 'user_spot' &&
    current.allocation.capacity.spotType.stableType === record.stableType &&
    current.allocation.capacity.spotType.count === record.reservation.pendingCapacityDelta
  );
}

function remoteCreationFingerprint(record: ServiceUserSpotCreateRecord): string {
  return JSON.stringify(
    {
      spotId: record.spotId,
      stableType: record.stableType,
      reservation: record.reservation
    },
    (_key, value: unknown) => (typeof value === 'bigint' ? `${value}n` : value)
  );
}

function userSpotAuthorityPayload(
  snapshot: ZLinkAuthoritySnapshot,
  spotId: string,
  state: 'ready' | 'closing'
): Buffer {
  return encodeServiceUserSpotAuthorityPayload({
    state,
    stableType: snapshot.allocation.stableType,
    spotId,
    ownerId: snapshot.ownerId,
    ownerLeaseGeneration: snapshot.ownerLeaseGeneration,
    ownerMeshName: snapshot.allocation.descriptor.meshName,
    ownerNodeRid: String(snapshot.allocation.descriptor.rid),
    ownerNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration
  });
}

function remoteUserSpotFailure(
  terminalResult: number,
  failureCode: number,
  message: string
): ZLinkFrameworkException {
  //  Route every User Spot create terminal through the shared ownership-aware
  //  translator (spec 32-framework-error-model:81-118, 99-108) rather than an
  //  ad-hoc switch that defaulted unrecognised terminals to InternalFailure.
  //  Remote operation-table saturation Busy(108)+None is Unavailable,
  //  InvalidState(111)+None is InvalidOperation, every fine code follows the
  //  shared table, and only placement admission Backpressured(113) stays
  //  Unavailable.
  return wireReplyFailureException(
    terminalResult,
    failureCode,
    `${message} terminalResult=${terminalResult}, failureCode=${failureCode}.`
  );
}

function wait(delayMs: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const done = () => {
      signal?.removeEventListener('abort', abort);
      resolve();
    };
    const timer = scheduleDeadline(done, delayMs);
    const abort = () => {
      timer.cancel();
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function waitForAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
    operation.then(
      (value) => {
        signal.removeEventListener('abort', abort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      }
    );
  });
}
