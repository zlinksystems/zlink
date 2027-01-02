import { ServiceWireFrameworkErrorCode } from '../foundation/service-wire-constants';
import { creationPreparationError } from '../creation-preparation-error';
import { randomUUID } from 'node:crypto';
import {
  type ZLinkMessageSerializer,
  ZLinkFrameworkException,
  ZLinkSpotKind,
  type RoutingId,
  type SpotId,
  type SpotRef,
  type Type,
  type ZLinkSpot,
  type ZLinkSpotCreateCall,
  type ZLinkSpotCreateResult,
  type ZLinkSpotGetOrCreateCall,
  type ZLinkSpotManager
} from '../../contracts';

import { ZLINK_MAX_SPOT_ID_BYTES } from '../../contracts/Common/CoreTypes';
import type { ZLinkObjectFactoryRegistration } from '../../contracts/Configuration/RegistrationTypes';
import { ZLinkDispatchErrorSurface } from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkDispatchErrorReporter } from '../channels/dispatch-error-reporter';
import { ZLinkConfigurationException } from '../configuration';
import { captureZLinkSpotSerialTurn, requireZLinkYieldTurn } from '../execution';
import type { ServiceUserSpotOperationResult } from '../foundation/service-stateful-runtime';
import type { ServiceUserSpotCloseRecord } from '../foundation/service-stateful-wire-codec';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  wireReplyFailureException
} from '../framework-errors-internal';
import type { ZLinkUserSpotCreationCoordinator } from '../host/user-spot-creation-coordinator';
import type { ZLinkAuthoritySnapshot } from '../locations/internal-location-contracts';
import { encodeOutboundCreationPayload } from '../messaging/creation-payload-codec';
import type { DefaultZLinkSpotManager } from './index';
import type { ZLinkSpotRouteResolver } from './spot-routing-internal';

export interface ZLinkPublicSpotManagerOptions {
  readonly local: DefaultZLinkSpotManager;
  readonly coordinator?: ZLinkUserSpotCreationCoordinator;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly selectObjectMesh?: (requestedMeshName: string | undefined) => string;
  readonly factories: ReadonlyMap<
    string,
    ReadonlyMap<string, ZLinkObjectFactoryRegistration<ZLinkSpot>>
  >;
  readonly resolver: () => ZLinkSpotRouteResolver | undefined;
  readonly isLocalNode: (meshName: string, nodeRid: RoutingId) => boolean;
  readonly defaultTimeoutMs: number;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly ridFactory?: () => SpotId;
  readonly forgetReadyRoute?: (spot: SpotRef, snapshot: ZLinkAuthoritySnapshot) => void;
  readonly remoteClose?: (
    meshName: string,
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCloseRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ) => Promise<ServiceUserSpotOperationResult>;
}

export class ZLinkPublicSpotManager implements ZLinkSpotManager {
  constructor(private readonly options: ZLinkPublicSpotManagerOptions) {}

  create(spotType: string): ZLinkSpotCreateCall {
    return this.call(this.newSpotId(), spotType, true);
  }

  getOrCreate(spotId: SpotId, spotType: string): ZLinkSpotGetOrCreateCall {
    return this.call(spotId, spotType, false);
  }

  async find(spotId: SpotId, signal?: AbortSignal): Promise<SpotRef | undefined> {
    const resolver = this.options.resolver();
    if (resolver === undefined) {
      throw new ZLinkConfigurationException('Spot lookup requires a Location Store.');
    }
    try {
      const route = await resolver.resolve(spotId, signal);
      if (route.spotKind !== ZLinkSpotKind.User) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
          `Spot '${String(spotId)}' is not a User Spot.`
        );
      }
      if (route.targetSpotGeneration === undefined) return undefined;
      return {
        spotId,
        objectGeneration: route.targetSpotGeneration,
        meshName: route.routerChannelId,
        nodeRid: route.targetNodeRid
      };
    } catch (error) {
      if (
        error instanceof ZLinkFrameworkException &&
        internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotRouteNotFound
      ) {
        return undefined;
      }
      throw error;
    }
  }

  async close(spot: SpotRef, signal?: AbortSignal): Promise<boolean> {
    if (this.options.coordinator === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
        'User Spot close requires a Location Store.'
      );
    }
    const deadline = new Date(Date.now() + this.options.defaultTimeoutMs);
    const resolved = await this.options.coordinator.resolveCloseTarget(spot, signal);
    if (resolved === undefined) return false;
    const current = resolved.spot;
    if (this.options.isLocalNode(current.meshName, current.nodeRid)) {
      const closed = await this.options.coordinator.close(
        spot,
        (local, beginAuthority) =>
          this.options.local.closeUserWithAuthority(
            local.meshName,
            local.spotId,
            beginAuthority,
            signal,
            deadline
          ),
        signal
      );
      if (closed) this.options.resolver()?.invalidate?.(spot.spotId);
      return closed;
    }
    if (this.options.remoteClose === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestFailed,
        'Remote User Spot close transport is not configured.'
      );
    }
    const timeoutMs = this.options.defaultTimeoutMs;
    const snapshot = resolved.snapshot;
    const result = await this.options.remoteClose(
      current.meshName,
      String(current.nodeRid),
      {
        sourceNodeRid: '',
        sourceNodeGeneration: 1n,
        target: {
          spotId: String(current.spotId),
          objectGeneration: current.objectGeneration,
          targetNodeRid: String(current.nodeRid),
          targetNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration,
          authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
          expectedStoreVersion: snapshot.storeVersion.value
        },
        deadlineUnixMs: BigInt(deadline.getTime())
      },
      timeoutMs
    );
    if (result.terminalResult !== 0 || result.tail?.kind !== 'userSpotClose') {
      const message = `Remote User Spot close failed. terminalResult=${result.terminalResult}, failureCode=${result.failureCode}.`;
      //  Route the close terminal through the shared ownership-aware translator
      //  (spec 32-framework-error-model:81-118, 99-108) instead of an ad-hoc
      //  switch that defaulted to InternalFailure: Busy(108)+None is Unavailable,
      //  InvalidState(111)+None is InvalidOperation, and fine codes follow the
      //  shared table. An OK terminal with the wrong tail kind is a protocol
      //  violation, not a generic request failure.
      throw result.terminalResult !== 0 || result.failureCode !== ServiceWireFrameworkErrorCode.none
        ? wireReplyFailureException(result.terminalResult, result.failureCode, message)
        : createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestProtocolError,
            message
          );
    }
    if (result.tail.closed) {
      this.options.forgetReadyRoute?.(current, snapshot);
      this.options.resolver()?.invalidate?.(spot.spotId);
    }
    return result.tail.closed;
  }

  private call(
    spotId: SpotId,
    stableType: string,
    generatedIdentity: boolean
  ): ZLinkSpotCreateCall {
    requireText(stableType, 'User Spot type');
    const state: MutableCreateCall = {
      submitted: false,
      selected: new Set()
    };
    const turn = captureZLinkSpotSerialTurn();
    const call: ZLinkSpotCreateCall = {
      inMesh: (meshName) => {
        selectOnce(state, 'inMesh');
        state.meshName = requireText(meshName, 'Mesh name');
        return call;
      },
      request: (request) => {
        selectOnce(state, 'request');
        state.request = request;
        return call;
      },
      timeout: (timeoutMs) => {
        selectOnce(state, 'timeout');
        if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
          throw invalidConfiguration('Spot creation timeout must be positive.');
        }
        state.timeoutMs = timeoutMs;
        return call;
      },
      submit: (signal) => this.submit(spotId, stableType, generatedIdentity, state, signal),
      yield: (signal) => {
        const yieldTurn = requireZLinkYieldTurn(turn);
        const pending = this.submit(spotId, stableType, generatedIdentity, state, signal);
        return yieldTurn.yieldFrameworkPromise(pending);
      }
    };
    return call;
  }

  private async submit(
    spotId: SpotId,
    stableType: string,
    generatedIdentity: boolean,
    state: MutableCreateCall,
    signal?: AbortSignal
  ): Promise<ZLinkSpotCreateResult> {
    if (state.submitted) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.AlreadySubmitted,
        'Spot creation call has already been submitted.'
      );
    }
    state.submitted = true;
    const timeoutMs = state.timeoutMs ?? this.options.defaultTimeoutMs;
    const deadline = performance.now() + timeoutMs;
    const remainingMs = deadline - performance.now();
    if (remainingMs <= 0) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
        'User Spot creation exhausted its end-to-end deadline.',
        true
      );
    }
    this.options.admission?.requireSpotCreate('User Spot create', state.meshName);
    if (this.options.coordinator === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
        'User Spot creation requires a Location Store.'
      );
    }
    const selectedMesh = this.options.selectObjectMesh?.(state.meshName) ?? state.meshName;
    const requestBytes = encodeOutboundCreationPayload(
      state.request,
      this.options.messageSerializers,
      this.options.dispatchErrors,
      ZLinkDispatchErrorSurface.SpotRoute,
      String(spotId),
      selectedMesh
    );
    let activeCreation:
      | ReturnType<DefaultZLinkSpotManager['beginUserSpotCreation']>
      | undefined;
    const coordinated = await this.options.coordinator.getOrCreate(
      {
        meshName: selectedMesh,
        spotId,
        stableType,
        requestPayload: requestBytes,
        timeoutMs: Math.ceil(remainingMs),
        signal,
        generatedIdentity
      },
      async (target, authority, deadlineSignal) => {
        const selected = selectFactory(this.options.factories, stableType, target.meshName);
        if (typeof this.options.local.beginUserSpotCreation === 'function') {
          const creation = this.options.local.beginUserSpotCreation(target.meshName, spotId);
          activeCreation = creation;
          try {
            const result = await creation.materialize(
              selected.registration.implementation as Type<ZLinkSpot>,
              state.request,
              {
                stableType,
                objectGeneration: authority.objectGeneration,
                authorityOwnerGeneration: authority.authorityOwnerGeneration
              },
              deadlineSignal
            );
            return {
              ...result,
              publication: {
                publish: () => creation.publish(),
                abort: () => creation.discard()
              }
            };
          } catch (error) {
            await creation.discard(deadlineSignal);
            throw error;
          }
        }
        this.options.local.beginUserSpotPublication(target.meshName, spotId);
        try {
          const result = await this.options.local.getOrCreateWithAuthority(
            target.meshName,
            selected.registration.implementation as Type<ZLinkSpot>,
            spotId,
            state.request,
            {
              stableType,
              objectGeneration: authority.objectGeneration,
              authorityOwnerGeneration: authority.authorityOwnerGeneration
            },
            deadlineSignal
          );
          return {
            ...result,
            publication: {
              publish: () => this.options.local.publishUserSpot(target.meshName, spotId),
              abort: () => this.options.local.abortUserSpotPublication(target.meshName, spotId)
            }
          };
        } catch (error) {
          await this.options.local.abortUserSpotPublication(
            target.meshName,
            spotId,
            deadlineSignal
          );
          throw error;
        }
      },
      async (cleanupSignal) => {
        if (activeCreation !== undefined) {
          await activeCreation.discard(cleanupSignal);
          return;
        }
        const meshName =
          selectedMesh ??
          [...this.options.factories].find(([, byType]) => byType.has(stableType))?.[0];
        if (meshName !== undefined) {
          await this.options.local.abortUserSpotPublication(meshName, spotId, cleanupSignal);
        }
      }
    );
    this.options.resolver()?.invalidate?.(spotId);
    return coordinated.result;
  }

  private newSpotId(): SpotId {
    return this.options.ridFactory?.() ?? randomUUID();
  }
}

interface MutableCreateCall {
  submitted: boolean;
  readonly selected: Set<string>;
  meshName?: string;
  request?: unknown;
  timeoutMs?: number;
}

function selectOnce(state: MutableCreateCall, option: string): void {
  if (state.submitted) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.AlreadySubmitted,
      'Spot creation call has already been submitted.'
    );
  }
  if (state.selected.has(option)) {
    throw invalidConfiguration(`Spot creation option '${option}' was already selected.`);
  }
  state.selected.add(option);
}

function selectFactory(
  factories: ZLinkPublicSpotManagerOptions['factories'],
  stableType: string,
  selectedMesh?: string
): {
  readonly meshName: string;
  readonly registration: ZLinkObjectFactoryRegistration<ZLinkSpot>;
} {
  const matches = [...factories]
    .filter(([meshName]) => selectedMesh === undefined || meshName === selectedMesh)
    .flatMap(([meshName, byType]) => {
      const registration = byType.get(stableType);
      return registration === undefined ? [] : [{ meshName, registration }];
    });
  if (matches.length !== 1) {
    throw creationPreparationError(
      invalidConfiguration(
        matches.length === 0
          ? `User Spot type '${stableType}' is not registered in the selected mesh.`
          : `User Spot type '${stableType}' is registered in multiple meshes; call inMesh(...).`
      )
    );
  }
  return matches[0]!;
}

function requireText(value: string, label: string): string {
  const bytes = Buffer.byteLength(value);
  if (bytes < 1 || bytes > ZLINK_MAX_SPOT_ID_BYTES || value.includes('\0')) {
    throw invalidConfiguration(
      `${label} must contain 1..${ZLINK_MAX_SPOT_ID_BYTES} UTF-8 bytes and no NUL.`
    );
  }
  return value;
}

function invalidConfiguration(message: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.InvalidConfiguration,
    message
  );
}
