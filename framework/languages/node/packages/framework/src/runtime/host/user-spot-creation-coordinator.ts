import { awaitWithAbort } from '../abort';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import { scheduleDeadline } from '../execution/deadline-timer';
import { createObjectOperationDeadline } from './object-operation-deadline';
import { routingIdsEqual } from '../routing-id';
import { randomOperationId } from '../locations/creation-operation-id';
import {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} from '../foundation/creation-operation-terminal-codec';
import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';
import { RequestResult } from '../backend/runtime-values';
import { CREATION_TERMINAL_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import { ZLINK_PROVIDER_MAX_VALUE_BYTES } from '../../contracts/Locations/Stores';
import {
  type RoutingId,
  type SpotRef,
  type ZLinkSpotCreateResult,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkRuntimeState,
  ZLinkSpotCreateState
} from '../../contracts';
import {
  decodeServiceClosingSpotAuthority,
  decodeServiceReadySpotAuthority,
  encodeServiceUserSpotAuthorityPayload
} from '../foundation/service-authority-payload-codec';
import type { ServiceUserSpotOperationResult } from '../foundation/service-stateful-runtime';
import {
  CREATION_REQUEST_PACKET_NAME,
  type ServiceDirectSpotRouteFence,
  type ServiceUserSpotCloseRecord,
  type ServiceUserSpotCreateRecord
} from '../foundation/service-stateful-wire-codec';
import type { ServiceApplicationPayload } from '../foundation/service-wire-m6a-codec';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkErrorKindFromWireReply,
  wireReplyFailureException
} from '../framework-errors-internal';
import { encodeAuthorityKey } from '../locations/authority-key-codec';
import { placementRefusal, ZLinkPlacementExclusions } from '../locations/placement-exclusions';
import type { ZLinkUserSpotClosingAuthority } from '../locations/spot-location-claims';
import type { ZLinkOwnerLeaseTracker } from '../locations/lease-tracker';
import type { ZLinkLocationLifecycle } from '../locations/lifecycle';
import type {
  ZLinkAuthoritySnapshot,
  ZLinkCreationOperationIdentity,
  ZLinkLocationOwnerToken
} from '../locations/internal-location-contracts';
import type {
  ZLinkAuthorityStore,
  ZLinkObjectCreationStore
} from '../locations/internal-store-contracts';
import { wasRequestNotSubmitted } from '../foundation/durable-service-request';
import { isCreationPreparationError } from '../creation-preparation-error';
import type { ZLinkLocalSpotCreateResult } from '../spots/spot-manager-internal-contracts';
import {
  TargetOutcomeUnconfirmedError,
  ZLinkUnconfirmedReservationTracker,
  createTargetSettlementStopSignal,
  decodeTerminalOrDataLost,
  isTargetOutcomeUnconfirmedError,
  readStoredCreationTerminalOnce,
  reserveTargetCreation,
  runTargetCreationAdmission,
  settleTargetCreationWithKey
} from '../locations/target-creation-settlement';
import { zlinkRuntimeDefaultLocationOptions } from '../../contracts/Locations/Options';

const DEFAULT_USER_SPOT_POLL_INTERVAL_MS = 10;
const SPOT_CREATE_FAILED_TERMINAL = encodeCreationOperationTerminal({
  terminalResult: RequestResult.InternalError,
  failureCode: ServiceWireFrameworkErrorCode.spotCreateFailed
});

export interface ZLinkUserSpotTargetHost {
  readonly meshName: string;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
  readonly owner: () => ZLinkLocationOwnerToken | undefined;
  readonly state: () => ZLinkFrameworkRuntimeState | undefined;
  readonly canHostSpot: (stableType: string) => boolean;
  readonly subscribeLeaseEnded?: (onEnded: () => void) => () => void;
  readonly shutdownSignal?: AbortSignal;
}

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
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'> & {
      readonly operation?: { readonly high: bigint; readonly low: bigint };
    },
    payload: ServiceApplicationPayload,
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
  readonly targetHost?: (meshName: string) => ZLinkUserSpotTargetHost | undefined;
  readonly reservationTracker?: ZLinkUnconfirmedReservationTracker;
  readonly sourceNode?: (
    meshName: string
  ) => { readonly nodeRid: RoutingId; readonly nodeGeneration: bigint } | undefined;
  readonly ownerLeaseRenewTimeoutMs?: number;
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
 * Target-owned User Spot creation coordinator (§7): source never reserves authority or capacity;
 * only the target reserves, runs application callbacks, and settles the creation terminal.
 */
export class ZLinkUserSpotCreationCoordinator {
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
    if (request.requestPayload.byteLength > ZLINK_PROVIDER_MAX_VALUE_BYTES) {
      throw new RangeError('Creation request exceeds the Location Store value limit.');
    }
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
    const operationId = randomOperationId();
    const payloadDescriptor = {
      packetName: CREATION_REQUEST_PACKET_NAME,
      contentType: 'application/octet-stream'
    };
    const appPayload: ServiceApplicationPayload = {
      ...payloadDescriptor,
      payload: Buffer.from(request.requestPayload)
    };
    const creationTerm = this.options.admission?.captureExecutionTerm();
    let reselect = false;
    let lastUnavailable: unknown;
    try {
      for (;;) {
        if (reselect) {
          const decision = this.options.admission?.checkExecutionTerm(creationTerm);
          if (decision === 'paused' || decision === 'lost') {
            await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
          }
          signal.throwIfAborted();
          reselect = false;
        }
        const spot = await this.awaitReady(request, signal, excluded);
        if (spot !== undefined) {
          return { result: { spot, state: ZLinkSpotCreateState.Existing }, spot };
        }
        const target = await this.options.target(request, signal, excluded).catch((error) => {
          if (error instanceof ZLinkFrameworkException) throw error;
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestFailed,
            'User Spot placement provider failed.',
            false,
            error
          );
        });
        if (target === undefined) {
          const current = await this.options.store.readAuthority(
            encodeAuthorityKey('user_spot', String(request.spotId)),
            signal
          );
          if (current.kind !== 'missing') {
            reselect = true;
            continue;
          }
          if (lastUnavailable !== undefined) throw lastUnavailable;
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
            'No eligible User Spot placement target is ready.',
            true
          );
        }
        const executionDecision = this.options.admission?.checkExecutionTerm(creationTerm);
        if (executionDecision === 'paused' || executionDecision === 'lost') {
          await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
        }
        signal.throwIfAborted();
        if (target.isLocal) {
          const source = this.options.sourceNode?.(target.meshName) ?? {
            nodeRid: target.nodeRid,
            nodeGeneration: target.nodeGeneration
          };
          const localOperation: ZLinkCreationOperationIdentity = {
            sourceNodeRid: source.nodeRid,
            sourceNodeGeneration: source.nodeGeneration,
            operationId
          };
          const record: ServiceUserSpotCreateRecord & { readonly meshName: string } = {
            kind: 'userSpotCreate',
            meshName: target.meshName,
            correlation: 1n,
            operation: operationId,
            sourceNodeRid: String(source.nodeRid),
            sourceNodeGeneration: source.nodeGeneration,
            spotId: String(request.spotId),
            stableType: request.stableType,
            deadlineUnixMs: BigInt(deadlineUnixMs),
            targetNodeRid: String(target.nodeRid),
            targetNodeGeneration: target.nodeGeneration,
            payloadDescriptor
          };
          const localPending = this.handleRemoteCreate(
            record,
            request.requestPayload,
            (_payload, authority, localSignal) => materialize(target, authority, localSignal),
            discard,
            signal
          );
          localPending.catch(() => undefined);
          try {
            return await awaitWithAbort(localPending, signal);
          } catch (error) {
            if (isRouteNotConnected(error)) {
              lastUnavailable = error;
              excluded.excludeNode(target);
              reselect = true;
              continue;
            }
            if (isSpotMoving(error)) {
              await wait(this.options.pollIntervalMs ?? DEFAULT_USER_SPOT_POLL_INTERVAL_MS, signal);
              reselect = true;
              continue;
            }
            if (isSignalAborted(request.signal)) throw request.signal!.reason ?? error;
            if (isSignalAborted(signal)) throw signal.reason ?? error;
            if (isTargetOutcomeUnconfirmedError(error)) {
              const retained = await readStoredCreationTerminalOnce(
                this.options.store,
                localOperation,
                signal,
                deadlineMs - performance.now(),
                this.options.ownerLeaseRenewTimeoutMs ??
                  zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
                request.signal
              );
              if (retained?.kind === 'found') {
                return this.replayDecodedCreation(
                  record,
                  decodeTerminalOrDataLost(() =>
                    decodeCreationOperationTerminal(retained.terminalEnvelope)
                  )
                );
              }
              if (isSignalAborted(request.signal)) throw request.signal!.reason ?? error;
              if (isSignalAborted(signal)) throw signal.reason ?? error;
              throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, error.message);
            }
            throw error;
          }
        }
        const source = this.options.sourceNode?.(target.meshName);
        const operation: ZLinkCreationOperationIdentity | undefined =
          source === undefined
            ? undefined
            : {
                sourceNodeRid: source.nodeRid,
                sourceNodeGeneration: source.nodeGeneration,
                operationId
              };
        let remoteResult: ZLinkUserSpotCreationResult;
        try {
          remoteResult = await this.remoteCreate(
            request,
            target.meshName,
            target.nodeRid,
            target.nodeGeneration,
            payloadDescriptor,
            appPayload,
            deadlineUnixMs,
            deadlineMs,
            signal,
            request.signal,
            operation
          );
        } catch (error) {
          if (isRouteNotConnected(error) || wasRequestNotSubmitted(error)) {
            lastUnavailable = error;
            excluded.excludeNode(target);
            reselect = true;
            continue;
          }
          if (isSpotMoving(error)) {
            await wait(this.options.pollIntervalMs ?? DEFAULT_USER_SPOT_POLL_INTERVAL_MS, signal);
            reselect = true;
            continue;
          }
          throw error;
        }
        return remoteResult;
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

  async handleRemoteCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    requestPayload: Uint8Array,
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCreationResult> {
    const dedupKey = [
      record.sourceNodeRid,
      record.sourceNodeGeneration,
      record.operation.high,
      record.operation.low
    ].join('\0');
    const fingerprint = remoteCreationFingerprint(record);
    let admitted = this.remoteCreations.get(dedupKey);
    if (admitted !== undefined && admitted.fingerprint !== fingerprint) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'Remote User Spot operation was reused with different immutable content.'
      );
    }
    if (admitted === undefined) {
      const result = runTargetCreationAdmission(this.options.admission, 'User Spot create', () =>
        this.materializeRemoteCreate(record, requestPayload, materialize, discard, signal)
      );
      admitted = { fingerprint, result };
      this.remoteCreations.set(dedupKey, admitted);
      void result
        .finally(() => {
          if (this.remoteCreations.get(dedupKey)?.result === result) {
            this.remoteCreations.delete(dedupKey);
          }
        })
        .catch(() => undefined);
    }
    return await admitted.result;
  }

  private async materializeRemoteCreate(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    requestPayload: Uint8Array,
    materialize: (
      requestPayload: Uint8Array,
      authority: ZLinkAuthoritySnapshot,
      signal: AbortSignal
    ) => Promise<ZLinkLocalSpotCreateResult>,
    discard?: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal
  ): Promise<ZLinkUserSpotCreationResult> {
    const operation: ZLinkCreationOperationIdentity = {
      sourceNodeRid: record.sourceNodeRid as RoutingId,
      sourceNodeGeneration: record.sourceNodeGeneration,
      operationId: record.operation
    };
    const key = { kind: 'user_spot' as const, globalId: record.spotId };
    const authorityKey = encodeAuthorityKey('user_spot', record.spotId);
    const expired = () => signal?.aborted === true || BigInt(Date.now()) >= record.deadlineUnixMs;
    const host = this.options.targetHost?.(record.meshName);
    if (host === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `User Spot placement host '${record.meshName}' is not configured.`
      );
    }
    const owner = host.owner();
    if (
      owner === undefined ||
      host.state() !== ZLinkFrameworkRuntimeState.Serving ||
      !routingIdsEqual(host.nodeRid, record.targetNodeRid) ||
      host.nodeGeneration !== record.targetNodeGeneration ||
      !host.canHostSpot(record.stableType)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot host User Spot '${record.spotId}' of type '${record.stableType}'.`,
        true
      );
    }
    if (expired()) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        `User Spot '${record.spotId}' creation exceeded its deadline.`
      );
    }
    const creationTerm = this.options.admission?.captureExecutionTerm();
    const reserveDecision = this.options.admission?.checkExecutionTerm(creationTerm);
    if (reserveDecision === 'paused' || reserveDecision === 'lost') {
      // §5 / §7: a creation command arriving while target admission is closed is not held;
      // reply routeNotConnected immediately so the caller can pick another candidate.
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot host User Spot '${record.spotId}' because target admission is closed.`,
        true
      );
    }
    const ownsLive = () => {
      const currentOwner = host.owner();
      return (
        host.shutdownSignal?.aborted !== true &&
        currentOwner !== undefined &&
        currentOwner.ownerId === owner.ownerId &&
        currentOwner.leaseGeneration === owner.leaseGeneration &&
        routingIdsEqual(host.nodeRid, record.targetNodeRid) &&
        host.nodeGeneration === record.targetNodeGeneration &&
        host.state() !== undefined &&
        host.state() !== ZLinkFrameworkRuntimeState.Stopped &&
        host.state() !== ZLinkFrameworkRuntimeState.Error
      );
    };
    const target = {
      meshName: host.meshName,
      nodeRid: host.nodeRid,
      nodeLifecycleGeneration: host.nodeGeneration,
      owner
    };
    const tracker = this.options.reservationTracker;
    const reserved = await reserveTargetCreation({
      store: this.options.store,
      tracker,
      request: {
        key,
        intent: { stableType: record.stableType },
        target,
        creatingPayload: encodeServiceUserSpotAuthorityPayload({
          state: 'creating',
          stableType: record.stableType,
          spotId: record.spotId,
          ownerId: owner.ownerId,
          ownerLeaseGeneration: owner.leaseGeneration,
          ownerMeshName: host.meshName,
          ownerNodeRid: String(host.nodeRid),
          ownerNodeGeneration: host.nodeGeneration
        }),
        capacity: {
          actors: 0,
          spots: 1,
          spotType: {
            objectKind: 'user_spot',
            stableType: record.stableType,
            count: 1
          }
        },
        operation
      },
      deadlineUnixMs: record.deadlineUnixMs,
      expired,
      ownsLive,
      signal
    }).catch((error) => {
      if (error instanceof ZLinkFrameworkException) throw error;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'User Spot Store reservation failed.',
        false,
        error
      );
    });

    if (reserved.kind === 'alreadyCompleted') {
      return this.replayCreation(record, reserved.terminalEnvelope);
    }
    if (reserved.kind === 'placementCapacityExhausted') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node has no capacity for User Spot '${record.spotId}'.`,
        true
      );
    }
    if (reserved.kind === 'conflict' && reserved.current.kind === 'missing') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Target node cannot reserve User Spot '${record.spotId}'.`,
        true
      );
    }
    if (reserved.kind === 'typeMismatch') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
        `User Spot '${record.spotId}' has another stable type.`
      );
    }
    if (reserved.kind !== 'reserved') {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotMoving,
        `User Spot '${record.spotId}' authority cannot be reserved (${reserved.kind}).`,
        true
      );
    }

    const creating = reserved.creating;
    const reservationId = reserved.reservationId;
    try {
      const spot: SpotRef = {
        spotId: record.spotId as RoutingId,
        objectGeneration: creating.objectGeneration,
        meshName: creating.allocation.descriptor.meshName,
        nodeRid: creating.allocation.descriptor.rid
      };
      const leaseSignal = createTargetSettlementStopSignal(
        ownsLive,
        host.subscribeLeaseEnded,
        host.shutdownSignal
      );
      let local: ZLinkLocalSpotCreateResult | undefined;
      let invokingApplication = false;
      const encodeReply = this.options.encodeRemoteReply;
      let cleanupPromise: Promise<void> | undefined;
      const runDiscard = async (): Promise<void> => {
        if (discard === undefined) return;
        const timeoutMs = this.options.cleanupTimeoutMs;
        if (timeoutMs === undefined || timeoutMs <= 0) {
          await discard().catch(() => undefined);
          return;
        }
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(new Error('discard timed out')), timeoutMs);
        try {
          await awaitWithAbort(discard(controller.signal), controller.signal).catch(
            () => undefined
          );
        } finally {
          clearTimeout(timer);
        }
      };
      const cleanupOnce = (candidate?: ZLinkLocalSpotCreateResult): Promise<void> => {
        const targetLocal = candidate ?? local;
        if (targetLocal === undefined && discard === undefined) return Promise.resolve();
        cleanupPromise ??= (async () => {
          await abortPublicationSafely(targetLocal?.publication);
          await runDiscard();
        })();
        return cleanupPromise;
      };
      const abortReservation = (recordFailure: boolean) =>
        settleTargetCreationWithKey({
          store: this.options.store,
          authorityKey,
          initialAuthority: creating,
          reservationId,
          operation,
          ownsLive,
          leaseLost: leaseSignal.signal,
          submit: async (
            authority
          ): Promise<
            | Awaited<ReturnType<ZLinkObjectCreationStore['completeCreation']>>
            | Awaited<ReturnType<ZLinkObjectCreationStore['abort']>>
          > =>
            recordFailure
              ? this.options.store.completeCreation({
                  key,
                  reservationId,
                  expectedStoreVersion: authority.storeVersion.value,
                  target,
                  completion: {
                    kind: 'failed',
                    terminal: {
                      operation,
                      terminalEnvelope: SPOT_CREATE_FAILED_TERMINAL,
                      operationDeadline: new Date(Number(record.deadlineUnixMs))
                    }
                  }
                })
              : this.options.store.abort({
                  key,
                  reservationId,
                  expectedStoreVersion: authority.storeVersion.value,
                  target
                }),
          isApplied: (res) => (recordFailure ? res.kind === 'failed' : res.kind !== 'stale')
        }).finally(() => leaseSignal.dispose());
      try {
        signal?.throwIfAborted();
        const callbackDecision = this.options.admission?.checkExecutionTerm(creationTerm);
        if (callbackDecision === 'paused' || callbackDecision === 'lost') {
          await this.options.admission?.waitForExecutionTerm(creationTerm, signal);
        }
        signal?.throwIfAborted();
        invokingApplication = true;
        const materializing = materialize(
          requestPayload,
          creating,
          signal ?? new AbortController().signal
        );
        const observed = materializing.then(
          async (materialized) => {
            local = materialized;
            if (signal?.aborted === true) {
              await cleanupOnce(materialized);
            }
            return materialized;
          },
          async (err: unknown) => {
            if (signal?.aborted === true) {
              await cleanupOnce();
            }
            throw err;
          }
        );
        // Prevent unhandled rejection if materialize rejects after caller cancellation.
        observed.catch(() => undefined);
        local = signal === undefined ? await observed : await awaitWithAbort(observed, signal);
        invokingApplication = false;
        signal?.throwIfAborted();
        if (
          local.state !== ZLinkSpotCreateState.Rejected &&
          BigInt(Date.now()) >= record.deadlineUnixMs
        ) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            'User Spot creation deadline elapsed before Ready commit.',
            true
          );
        }
      } catch (error) {
        const recordFailure =
          invokingApplication && signal?.aborted !== true && !isCreationPreparationError(error);
        // If materialize already finished (including same-turn cancel), clean up local publication
        // before aborting the Store reservation. If materialize is still running, release the Store
        // reservation immediately and let observed clean up the late result once it finishes.
        if (local !== undefined) {
          await cleanupOnce(local);
        } else if (signal?.aborted !== true) {
          await discard?.().catch(() => undefined);
        }
        // Rule 3: failure before callback OR cancellation during callback ONLY aborts reservation;
        // NEVER write terminal Failed.
        const settled = await abortReservation(recordFailure);

        if (settled.kind === 'leaseEnded') {
          throw new TargetOutcomeUnconfirmedError();
        }
        if (settled.kind === 'terminalFound') {
          tracker?.finishReservation(reservationId);
          return this.replayCreation(record, settled.terminalEnvelope);
        }
        if (settled.kind === 'applied') {
          tracker?.finishReservation(reservationId);
        }
        if (signal?.aborted === true) throw signal.reason ?? error;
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

      const isRejected = local.state === ZLinkSpotCreateState.Rejected;
      if (local.reply !== undefined && encodeReply === undefined) {
        await abortPublicationSafely(local.publication);
        await discard?.().catch(() => undefined);
        const settled = await settleTargetCreationWithKey({
          store: this.options.store,
          authorityKey,
          initialAuthority: creating,
          reservationId,
          operation,
          ownsLive,
          leaseLost: leaseSignal.signal,
          submit: (authority) =>
            this.options.store.abort({
              key,
              reservationId,
              expectedStoreVersion: authority.storeVersion.value,
              target
            }),
          isApplied: (res) => res.kind !== 'stale'
        }).finally(() => leaseSignal.dispose());

        if (settled.kind === 'leaseEnded') {
          throw new TargetOutcomeUnconfirmedError();
        }
        if (settled.kind === 'terminalFound') {
          tracker?.finishReservation(reservationId);
          return this.replayCreation(record, settled.terminalEnvelope);
        }
        if (settled.kind === 'applied') {
          tracker?.finishReservation(reservationId);
        }
        throw new ZLinkConfigurationException('User Spot creation reply encoder is missing.');
      }
      let encodedReply: Buffer | undefined;
      let terminalEnvelope: Buffer;
      try {
        encodedReply =
          local.reply === undefined ? undefined : Buffer.from(encodeReply!(local.reply));
        terminalEnvelope = encodeCreationOperationTerminal({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none,
          creation: {
            createResult: isRejected ? 'rejected' : 'created',
            actor: { actorId: record.spotId, objectGeneration: creating.objectGeneration }
          },
          ...(encodedReply === undefined
            ? {}
            : {
                applicationPayload: {
                  packetName: 'ZLinkFrameworkUserSpotReply',
                  contentType: 'application/octet-stream',
                  payload: Buffer.from(encodedReply)
                }
              })
        });
        if (terminalEnvelope.byteLength > CREATION_TERMINAL_ENVELOPE_MAX_BYTES) {
          throw new RangeError(
            `Creation terminal envelope must not exceed ${CREATION_TERMINAL_ENVELOPE_MAX_BYTES} bytes.`
          );
        }
      } catch (error) {
        await abortPublicationSafely(local.publication);
        await discard?.().catch(() => undefined);
        const settled = await settleTargetCreationWithKey({
          store: this.options.store,
          authorityKey,
          initialAuthority: creating,
          reservationId,
          operation,
          ownsLive,
          leaseLost: leaseSignal.signal,
          submit: (authority) =>
            this.options.store.completeCreation({
              key,
              reservationId,
              expectedStoreVersion: authority.storeVersion.value,
              target,
              completion: {
                kind: 'failed',
                terminal: {
                  operation,
                  terminalEnvelope: SPOT_CREATE_FAILED_TERMINAL,
                  operationDeadline: new Date(Number(record.deadlineUnixMs))
                }
              }
            }),
          isApplied: (res) => res.kind === 'failed'
        }).finally(() => leaseSignal.dispose());

        if (settled.kind === 'leaseEnded') {
          throw new TargetOutcomeUnconfirmedError();
        }
        if (settled.kind === 'reservationEnded') {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotMoving,
            'User Spot creation reservation ended before settlement.'
          );
        }
        if (settled.kind === 'terminalFound') {
          tracker?.finishReservation(reservationId);
          return this.replayCreation(record, settled.terminalEnvelope);
        }
        tracker?.finishReservation(reservationId);
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotCreateFailed,
          `User Spot creation failed: ${error instanceof Error ? error.message : String(error)}`,
          false,
          error
        );
      }
      const completionPayload = isRejected
        ? {
            kind: 'rejected' as const,
            terminal: {
              operation,
              terminalEnvelope,
              operationDeadline: new Date(Number(record.deadlineUnixMs))
            }
          }
        : {
            kind: 'created' as const,
            readyPayload: encodeServiceUserSpotAuthorityPayload({
              state: 'ready',
              stableType: record.stableType,
              spotId: record.spotId,
              ownerId: creating.ownerId,
              ownerLeaseGeneration: creating.ownerLeaseGeneration,
              ownerMeshName: creating.allocation.descriptor.meshName,
              ownerNodeRid: String(creating.allocation.descriptor.rid),
              ownerNodeGeneration: creating.allocation.descriptorLifecycleGeneration
            }),
            terminal: {
              operation,
              terminalEnvelope,
              operationDeadline: new Date(Number(record.deadlineUnixMs))
            }
          };

      let settled;
      try {
        settled = await settleTargetCreationWithKey({
          store: this.options.store,
          authorityKey,
          initialAuthority: creating,
          reservationId,
          operation,
          ownsLive,
          leaseLost: leaseSignal.signal,
          submit: (authority) =>
            this.options.store.completeCreation({
              key,
              reservationId,
              expectedStoreVersion: authority.storeVersion.value,
              target,
              completion: completionPayload
            }),
          isApplied: (res) => res.kind === (isRejected ? 'rejected' : 'created')
        });
      } catch (error) {
        await local.publication?.abort();
        await discard?.().catch(() => undefined);
        throw error;
      } finally {
        leaseSignal.dispose();
      }

      if (settled.kind === 'leaseEnded') {
        await local.publication?.abort();
        await discard?.().catch(() => undefined);
        throw new TargetOutcomeUnconfirmedError();
      }
      if (settled.kind === 'reservationEnded') {
        await local.publication?.abort();
        await discard?.().catch(() => undefined);
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotMoving,
          'User Spot creation reservation ended before settlement.'
        );
      }
      tracker?.finishReservation(reservationId);
      const publication = local.publication;
      const confirmReady = async (ready: ZLinkAuthoritySnapshot) => {
        try {
          this.options.publishReadyRoute?.(
            ready.allocation.descriptor.meshName,
            readySpotRoute(record.spotId, ready),
            ready
          );
          await publication?.publish();
        } catch (error) {
          const discardLocal = async () => {
            await publication?.abort();
            await discard?.();
            this.forgetReadyRoute(spot.spotId, ready);
          };
          const cleanup = () => this.releaseReady(record.spotId, ready, ownsLive);
          const release =
            tracker !== undefined
              ? tracker.releaseReady(owner, cleanup, discardLocal)
              : discardLocal().then(cleanup);
          void release.catch(() => undefined);
          throw error;
        }
      };
      if (settled.kind === 'terminalFound') {
        const matchesOwnCreated =
          !isRejected && Buffer.compare(settled.terminalEnvelope, terminalEnvelope) === 0;
        if (matchesOwnCreated) {
          const ready = settled.authority;
          if (
            ready.kind === 'snapshot' &&
            ready.objectGeneration === creating.objectGeneration &&
            ready.ownerId === creating.ownerId &&
            ready.ownerLeaseGeneration === creating.ownerLeaseGeneration &&
            ready.authorityOwnerGeneration === creating.authorityOwnerGeneration
          ) {
            await confirmReady(ready);
            return { result: { spot, state: local.state, reply: local.reply }, spot, encodedReply };
          }
        }
        await local.publication?.abort();
        await discard?.().catch(() => undefined);
        return this.replayCreation(record, settled.terminalEnvelope);
      }

      // settled.kind === 'applied'
      if (isRejected) {
        await local.publication?.abort();
        await discard?.().catch(() => undefined);
        return { result: { spot, state: local.state, reply: local.reply }, spot, encodedReply };
      }
      const ready = settled.value.kind === 'created' ? settled.value.ready : creating;
      const readySpot: SpotRef = {
        ...spot,
        objectGeneration: ready.objectGeneration
      };
      await confirmReady(ready);
      return {
        result: { spot: readySpot, state: local.state, reply: local.reply },
        spot: readySpot,
        encodedReply
      };
    } finally {
      tracker?.releaseUnconfirmedReservation(reservationId);
    }
  }

  private replayCreation(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    bytes: Uint8Array
  ): ZLinkUserSpotCreationResult {
    return this.replayDecodedCreation(record, decodeCreationOperationTerminal(bytes));
  }

  private replayDecodedCreation(
    record: ServiceUserSpotCreateRecord & { readonly meshName: string },
    terminal: ReturnType<typeof decodeCreationOperationTerminal>
  ): ZLinkUserSpotCreationResult {
    if (terminal.creation === undefined) {
      throw failedCreationException(terminal);
    }
    const spot: SpotRef = {
      spotId: record.spotId as RoutingId,
      objectGeneration: terminal.creation.actor.objectGeneration,
      meshName: record.meshName,
      nodeRid: record.targetNodeRid as RoutingId
    };
    const encodedReply =
      terminal.applicationPayload === undefined
        ? undefined
        : Buffer.from(terminal.applicationPayload.payload);
    const state =
      terminal.creation.createResult === 'existing'
        ? ZLinkSpotCreateState.Existing
        : terminal.creation.createResult === 'created'
          ? ZLinkSpotCreateState.Created
          : ZLinkSpotCreateState.Rejected;
    return {
      result: {
        spot,
        state,
        reply:
          encodedReply === undefined
            ? undefined
            : (this.options.decodeRemoteReply?.(encodedReply) ?? Buffer.from(encodedReply))
      },
      spot,
      encodedReply
    };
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

  private async releaseReady(
    spotId: string,
    ready: ZLinkAuthoritySnapshot,
    ownsLive: () => boolean
  ): Promise<boolean> {
    const authorityKey = encodeAuthorityKey('user_spot', spotId);
    if (!ownsLive()) return true;
    const signal = AbortSignal.timeout(
      this.options.ownerLeaseRenewTimeoutMs ??
        zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs
    );
    const current = await awaitWithAbort(
      this.options.store.readAuthority(authorityKey, signal),
      signal
    );
    if (current.kind !== 'snapshot') return true;
    const decoded = decodeServiceReadySpotAuthority(current.payload);
    if (
      current.ownerId !== ready.ownerId ||
      current.ownerLeaseGeneration !== ready.ownerLeaseGeneration ||
      current.objectGeneration !== ready.objectGeneration ||
      current.authorityOwnerGeneration !== ready.authorityOwnerGeneration ||
      current.allocation.state !== 'active' ||
      decoded?.kind !== 'user_spot' ||
      decoded.spotId !== spotId ||
      !ownsLive()
    )
      return true;
    const result = await awaitWithAbort(
      this.writeOwnedAuthority(authorityKey, current.storeVersion, { kind: 'delete' }, signal),
      signal
    );
    return result.kind === 'deleted';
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
    meshName: string,
    targetNodeRid: RoutingId,
    targetNodeGeneration: bigint,
    payloadDescriptor: { readonly packetName: string; readonly contentType: string },
    appPayload: ServiceApplicationPayload,
    deadlineUnixMs: number,
    deadlineMs: number,
    deadlineSignal: AbortSignal,
    callerSignal?: AbortSignal,
    operation?: ZLinkCreationOperationIdentity
  ): Promise<ZLinkUserSpotCreationResult> {
    const remote = this.options.remoteCreate;
    if (remote === undefined) {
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
    const combinedSignal =
      callerSignal === undefined ? deadlineSignal : AbortSignal.any([deadlineSignal, callerSignal]);
    let result: ServiceUserSpotOperationResult;
    try {
      result = await awaitWithAbort(
        remote(
          meshName,
          String(targetNodeRid),
          {
            ...(operation === undefined ? {} : { operation: operation.operationId }),
            sourceNodeRid: operation === undefined ? '' : String(operation.sourceNodeRid),
            sourceNodeGeneration: operation === undefined ? 1n : operation.sourceNodeGeneration,
            spotId: String(request.spotId),
            stableType: request.stableType,
            deadlineUnixMs: BigInt(deadlineUnixMs),
            targetNodeRid: String(targetNodeRid),
            targetNodeGeneration,
            payloadDescriptor
          },
          appPayload,
          timeoutMs
        ),
        combinedSignal
      );
    } catch (error) {
      if (isRouteNotConnected(error) || wasRequestNotSubmitted(error)) throw error;
      if (isSignalAborted(callerSignal)) throw callerSignal!.reason ?? error;
      if (isSignalAborted(deadlineSignal)) throw deadlineSignal.reason ?? error;
      if (operation !== undefined) {
        const retained = await readStoredCreationTerminalOnce(
          this.options.store,
          operation,
          deadlineSignal,
          deadlineMs - performance.now(),
          this.options.ownerLeaseRenewTimeoutMs ??
            zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
          callerSignal
        );
        if (retained?.kind === 'found') {
          return this.replayDecodedCreation(
            {
              kind: 'userSpotCreate',
              meshName,
              correlation: 1n,
              operation: operation.operationId,
              sourceNodeRid: String(operation.sourceNodeRid),
              sourceNodeGeneration: operation.sourceNodeGeneration,
              spotId: String(request.spotId),
              stableType: request.stableType,
              deadlineUnixMs: BigInt(deadlineUnixMs),
              targetNodeRid: String(targetNodeRid),
              targetNodeGeneration,
              payloadDescriptor
            },
            decodeTerminalOrDataLost(() =>
              decodeCreationOperationTerminal(retained.terminalEnvelope)
            )
          );
        }
      }
      if (isSignalAborted(callerSignal)) throw callerSignal!.reason ?? error;
      if (isSignalAborted(deadlineSignal)) throw deadlineSignal.reason ?? error;
      throw error;
    }
    if (isUncertainRemoteTerminal(result) && operation !== undefined) {
      if (!isSignalAborted(callerSignal) && !isSignalAborted(deadlineSignal)) {
        const retained = await readStoredCreationTerminalOnce(
          this.options.store,
          operation,
          deadlineSignal,
          deadlineMs - performance.now(),
          this.options.ownerLeaseRenewTimeoutMs ??
            zlinkRuntimeDefaultLocationOptions.ownerLeaseRenewTimeoutMs,
          callerSignal
        );
        if (retained?.kind === 'found') {
          return this.replayDecodedCreation(
            {
              kind: 'userSpotCreate',
              meshName,
              correlation: 1n,
              operation: operation.operationId,
              sourceNodeRid: String(operation.sourceNodeRid),
              sourceNodeGeneration: operation.sourceNodeGeneration,
              spotId: String(request.spotId),
              stableType: request.stableType,
              deadlineUnixMs: BigInt(deadlineUnixMs),
              targetNodeRid: String(targetNodeRid),
              targetNodeGeneration,
              payloadDescriptor
            },
            decodeTerminalOrDataLost(() =>
              decodeCreationOperationTerminal(retained.terminalEnvelope)
            )
          );
        }
      }
    }
    const failureKind = internalFrameworkErrorKindFromWireReply(
      result.terminalResult,
      result.failureCode
    );
    if (placementRefusal(failureKind) === 'exclude') {
      throw remoteUserSpotFailure(
        result.terminalResult,
        result.failureCode,
        'Remote User Spot target cannot host this Spot.'
      );
    }
    if (placementRefusal(failureKind) === 'refresh') {
      throw remoteUserSpotFailure(
        result.terminalResult,
        result.failureCode,
        'Remote User Spot reservation changed.'
      );
    }
    if (result.terminalResult !== 0 || result.tail?.kind !== 'userSpotCreate') {
      throw remoteUserSpotFailure(
        result.terminalResult,
        result.failureCode,
        'Remote User Spot creation failed.'
      );
    }
    const spot: SpotRef = {
      spotId: request.spotId,
      objectGeneration: result.tail.objectGeneration,
      meshName,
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

function isUncertainRemoteTerminal(result: ServiceUserSpotOperationResult): boolean {
  return (
    result.terminalResult !== 0 &&
    result.failureCode === ServiceWireFrameworkErrorCode.none &&
    result.tail === undefined
  );
}

function isSignalAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true;
}

function isRouteNotConnected(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    placementRefusal(internalFrameworkErrorKind(error)) === 'exclude'
  );
}

function isSpotMoving(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    placementRefusal(internalFrameworkErrorKind(error)) === 'refresh'
  );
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

interface ZLinkUserSpotCloseFence {
  readonly objectGeneration: bigint;
  readonly nodeRid: string;
  readonly meshName?: string;
  readonly nodeGeneration?: bigint;
  readonly authorityOwnerGeneration?: bigint;
  readonly storeVersion?: string;
}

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

function remoteCreationFingerprint(record: ServiceUserSpotCreateRecord): string {
  const { correlation: _correlation, ...semantic } = record;
  return JSON.stringify(semantic, (_key, value: unknown) =>
    typeof value === 'bigint' ? `${value}n` : value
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
  return wireReplyFailureException(
    terminalResult,
    failureCode,
    `${message} terminalResult=${terminalResult}, failureCode=${failureCode}.`
  );
}

async function abortPublicationSafely(
  publication: ZLinkLocalSpotCreateResult['publication']
): Promise<void> {
  if (publication === undefined) return;
  try {
    await publication.abort();
  } catch {
    // Best-effort cleanup; keep settling the reservation terminal.
  }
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
