import {
  encodeRecord,
  materializeRecordPayload,
  RecordKind,
  type RecordPayloadWriter
} from './record-envelope';
import {
  decodeAckStoreTime,
  encodeAckStoreTime,
  formatMeshStoreConnection,
  parseMeshStoreConnection,
  type ZLinkMeshStoreContacts
} from '../locations/mesh-store-contacts';
import { COMMANDS } from '../protocol/generated/service_wire_validator.generated';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { logDiagnostic } from '../diagnostics/diagnostic-log';
import { ZLinkFrameworkException } from '../../contracts';
import {
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type { ConnectionAttempt } from '@zlink-systems/zlink';
import { admitServiceRequest } from './durable-service-request';
import { remainingRequestTimeout, requestTerminalError } from '../messaging/request-deadline';
import type { OperationHandle } from './operation-registry';
import type { RequestRuntime } from './request-runtime';
import { inspectRuntime } from '../internal-observation';
import { constants as osConstants } from 'node:os';
import {
  ApplicationIngressRecordOwner,
  type IngressRecordPort
} from '../application-jobs/application-ingress-record-owner';
import type {
  ApplicationJobPermitPort,
  ApplicationJobReceiveRotationPort,
  ApplicationJobQueuePort
} from '../application-jobs/contracts';
import type {
  ZLinkRawBindingPort,
  ZLinkRawHostPort,
  ZLinkRawReceivedRecord,
  ZLinkRawRouterPort
} from '../backend/raw-binding-port';
import { submitToRequestResult } from '../messaging/submission-result';
import { copyPayloadBytes } from '../../contracts/Common/payload-slab';
import { RequestResult, SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import { disconnectSocketPeer } from '../backend/socket-peer-disconnect';
import {
  OperationRegistry,
  OperationTimeoutError,
  type OperationObserver,
  type PendingOperation
} from './operation-registry';
import { ServiceLivenessRegistry, type ServiceLivenessTick } from './service-liveness-registry';
import { partsByteLength, ServiceMailbox, type ServiceMailboxRecord } from './service-mailbox';
import {
  ServiceTopologyRegistry,
  validateDescriptor,
  type AdmittedServicePeer,
  type PeerAdmissionResult,
  type ServiceNodeDescriptor,
  type ServicePeerAdmissionExpectation
} from './service-topology-registry';
import {
  ServiceWireCommand,
  ServiceWireFrameworkErrorCode,
  serviceWireCase
} from './service-wire-constants';
import { ServiceWireProtocolError, type ServiceApplicationPayload } from './service-wire-m6a-codec';
import { decodeStatefulReply, encodeStatefulReply } from './service-stateful-wire-codec';
import {
  encodeServiceRecord,
  encodeServiceWireFields,
  decodeServiceWireEnvelope,
  ServiceWireParseError,
  ServiceWireValidationError,
  type ServiceWireValue
} from './service-wire-protobuf';
import {
  decodeRouteMeshIngress,
  decodeRouteMeshRecord,
  encodeRouteMeshAdmission,
  routeMeshDescriptor,
  RouteMeshCategoryError,
  serviceRecordCommand,
  serviceRecordCorrelation,
  type RouteMeshIngressRecord
} from './route-mesh-service-wire';
import { zlink } from '../protocol/generated/service-wire-v1';

const nodeSendCommand = serviceWireCase(COMMANDS.node_send);
const nodeRequestCommand = serviceWireCase(COMMANDS.node_request);
const channelSendCommand = serviceWireCase(COMMANDS.channel_send);
const channelRequestCommand = serviceWireCase(COMMANDS.channel_request);
const rejectCommand = serviceWireCase(COMMANDS.reject);
const livenessAckCommand = serviceWireCase(COMMANDS.liveness_ack);
const livenessProbeCommand = serviceWireCase(COMMANDS.liveness_probe);

const { RejectReason } = zlink.framework.service.v1;

type RawServiceMeshRouterPort = ZLinkRawRouterPort & {
  disconnectRid(routingId: string): void;
};

function isRawServiceMeshRouterPort(
  router: ZLinkRawRouterPort
): router is RawServiceMeshRouterPort {
  return typeof router.disconnectRid === 'function';
}

const nativeErrnoValues = osConstants.errno;

export type RawServicePumpResult =
  'noData' | 'infrastructure' | 'application' | 'dropped' | 'protocolError';

export type RawServicePumpObserver = (sourceRoutingId: string, byteCount: number) => void;

export interface RawServiceRequestResult {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly cause?: unknown;
  readonly payload?: ServiceApplicationPayload;
}

/** Receives observed request terminals; the context is the caller's operation kind. */
export type RawServiceRequestObserver = OperationObserver<RawServiceRequestResult, number>;

/**
 * A registered request. An observed remote request has no Promise; its
 * terminal reaches the observer. Local and Promise-contract requests carry
 * the Promise.
 */
export interface RawServiceObservedRequest extends OperationHandle<RawServiceRequestResult> {}

type RawServiceChannelTargetSelection =
  | { readonly kind: 'selected'; readonly peer: AdmittedServicePeer }
  | {
      readonly kind: 'noMember';
      readonly submitResult: typeof SubmitResult.NotFound;
      readonly requestResult: RawServiceRequestResult;
    }
  | {
      readonly kind: 'knownButNotReady';
      readonly submitResult: typeof SubmitResult.NotConnected;
      readonly requestResult: RawServiceRequestResult;
    };

export interface ServiceApplicationPayloadInput extends Omit<ServiceApplicationPayload, 'payload'> {
  readonly payload: Uint8Array | RecordPayloadWriter;
}

export interface RawServiceIngressRecord {
  /** Source identity recorded once by the first accepting owner (Location runtime §9.3). */
  requestSource?: import('../locations/request-source-resolver').ZLinkRequestSourceFence;
  /** Bound-session egress reservation owned by this ingress/mailbox record until taken or dropped. */
  boundSessionReservation?: import('./service-stateful-runtime').ServiceBoundSessionSubmissionReservation;
  readonly onAdmitted?: () => void;
  readonly command: number;
  readonly wire: ServiceWireValue;
  readonly sourceRoutingId: string;
  readonly sourceNodeGeneration?: bigint;
  readonly sourceRoute?: Uint8Array;
  readonly requestSequence?: bigint;
  readonly reply?: ServiceMailboxRecord['reply'];
  readonly parts: readonly Buffer[];
  readonly applicationJobOwner?: ApplicationIngressRecordOwner;
}

export type RawServiceIngressHandler = (
  record: RawServiceIngressRecord
) => RawServicePumpResult | undefined | Promise<RawServicePumpResult | undefined>;

export interface RawServiceMeshRuntimeOptions {
  readonly diagnosticLease?: ZLinkTelemetryLease;
  readonly requests?: RequestRuntime;
  readonly onReceiveReady?: () => void;
  readonly infrastructureTaskRunner?: import('../spots/spot-actor-join-dispatch').ZLinkDetachedTaskRunner;
  readonly onPendingOperationsChanged?: () => void;
  readonly descriptor: ServiceNodeDescriptor;
  readonly resolveAdvertisedEndpoint?: (boundEndpoint: string) => string;
  readonly probeIntervalMs?: number;
  readonly peerTimeoutMs?: number;
  readonly bindingPort: ZLinkRawBindingPort;
  readonly applicationJobQueue?: ApplicationJobQueuePort;
  readonly peerAdmissionSealed?: () => boolean;
  readonly preSubmitAbortSignal?: AbortSignal;
  readonly applicationPreSubmitAbortSignal?: AbortSignal;
  readonly onReceiveFlowConfigFailure?: (error: unknown) => void;
  readonly onMailboxReady?: (domain: 'application' | 'infrastructure') => void;
  readonly onPeerNotRequired?: (nodeRoutingId: string, endpoint: string) => void;
  readonly onPeerDisconnected?: (
    nodeRoutingId: string,
    endpoint: string,
    lifecycleGeneration: bigint
  ) => void;
  readonly onProtocolError?: (record: {
    readonly sourceRoutingId: string;
    readonly request: boolean;
    readonly replied: boolean;
    readonly command?: number;
  }) => void;
}

// Framework error code 13 (RequestTargetNotFound) is encoded as 14 on a
// RequestResult.NotFound reply. Boundary transport results keep failureCode 0.
const RAW_MESH_RECEIVE_RECORD_BUDGET = 64;
const RAW_MESH_RECEIVE_BYTE_BUDGET = 4 * 1024 * 1024;
export const RAW_MESH_RECEIVE_TIME_BUDGET_MS = 2;

const REQUEST_TARGET_NOT_FOUND_FAILURE_CODE = ServiceWireFrameworkErrorCode.requestTargetNotFound;

interface ControlSendState {
  task?: Promise<boolean>;
  next?: () => boolean | Promise<boolean>;
  // HELLO send eligibility; admission suspension does not end the exchange.
  current?: () => boolean;
  // Admission owns the first HELLO until ADMIT or route termination.
  hello?: ServiceNodeDescriptor;
  helloSubmitted?: boolean;
  admitIgnored?: boolean;
}

export interface PeerLocationState {
  readonly lifecycleGeneration: bigint;
  /** The host is relocating, relocated or draining. */
  readonly hostDraining: boolean;
}

/**
 * RouteMesh M6A runtime built only on the public raw binding package.
 * It owns protocol, admission, mailbox, request and liveness state.
 */
export class RawServiceMeshRuntime {
  [inspectRuntime](nodeRoutingId?: string) {
    return Object.freeze({
      pendingControlSends: this.controlSends.size,
      selectedRouteGeneration:
        nodeRoutingId === undefined ? undefined : this.selectedRoutes.get(nodeRoutingId),
      peerRouteObservers: this.peerRouteChanged.size,
      peerConnectionIntentObservers: this.peerConnectionIntentRemoved.size,
      expectedPeers: this.expectedPeers.size
    });
  }

  readonly topology: ServiceTopologyRegistry;
  readonly mailbox: ServiceMailbox;
  readonly liveness: ServiceLivenessRegistry;

  private readonly requestOwner: RequestRuntime | undefined;
  private readonly releaseOperations: () => void;

  private readonly operations: OperationRegistry<RawServiceRequestResult, number>;
  readonly expectedPeers = new Map<
    string,
    {
      readonly meshName: string;
      readonly nodeRoutingId: string;
      readonly endpoint?: string;
      readonly securityIdentity?: string;
      readonly lifecycleGeneration?: bigint;
      /** The peer's current Location descriptor; absent while Location does not list the peer. */
      location?: PeerLocationState;
    }
  >();
  private readonly endpointOnlyPeers = new Set<string>();
  private readonly peerConnectionIntentRemoved = new Set<(nodeRoutingId: string) => void>();
  private readonly peerRouteChanged = new Set<(nodeRoutingId: string) => void>();
  /**
   * The last observed Core selected route of each RID (Core ROUTER §10.1):
   * RID -> route generation. Only `observeSelectedRoutes` replaces it.
   */
  selectedRoutes = new Map<string, bigint>();
  /** Routes that ended since the socket was last empty; they can still hold records. */
  private endedRoutes = 0;
  private receiveStartSeq = 0;
  private connectionAttempts: readonly ConnectionAttempt[] = [];
  private readonly bindingPort: ZLinkRawBindingPort;
  private readonly applicationJobQueue: ApplicationJobQueuePort;
  private readonly nodeMailboxOwner: string;
  private readonly peerAdmissionSealed?: () => boolean;
  private readonly applicationJobStop = new AbortController();
  private readonly drainingStop = new AbortController();
  private readonly localApplicationDrain = new AbortController();
  private readonly hostPreSubmitAbortSignal?: AbortSignal;
  private readonly combinedApplicationPreSubmitSignal: AbortSignal;
  private readonly onHostPreSubmitAbort = () => {
    this.abortPreSubmitRequests(this.hostPreSubmitAbortSignal?.reason);
  };
  private receiveAcquisition?: Promise<ApplicationJobPermitPort>;
  private receivePermit?: ApplicationJobPermitPort;
  private receiveRotation?: ApplicationJobReceiveRotationPort;
  readonly controlSends = new Map<string, ControlSendState>();
  private infrastructureFailure?: { readonly error: unknown };
  private readonly onReceiveReady?: () => void;
  private readonly infrastructureTaskRunner?: RawServiceMeshRuntimeOptions['infrastructureTaskRunner'];
  private readonly onPeerNotRequired?: RawServiceMeshRuntimeOptions['onPeerNotRequired'];
  private readonly onPeerDisconnected?: RawServiceMeshRuntimeOptions['onPeerDisconnected'];
  private readonly onProtocolError?: RawServiceMeshRuntimeOptions['onProtocolError'];
  private readonly onReceiveFlowConfigFailure?: RawServiceMeshRuntimeOptions['onReceiveFlowConfigFailure'];
  private readonly resolveAdvertisedEndpoint?: RawServiceMeshRuntimeOptions['resolveAdvertisedEndpoint'];
  private descriptor: ServiceNodeDescriptor;
  private storeContacts?: ZLinkMeshStoreContacts;
  private host?: ZLinkRawHostPort;
  router?: ZLinkRawRouterPort;
  private nextCorrelation = 1n;
  private serviceIngress?: RawServiceIngressHandler;
  private serviceIngressAccepts?: (command: number) => boolean;
  private closed = false;

  private readonly diagnosticLease?: ZLinkTelemetryLease;

  constructor(options: RawServiceMeshRuntimeOptions) {
    this.diagnosticLease = options.diagnosticLease;
    this.requestOwner = options.requests;
    this.onReceiveReady = options.onReceiveReady;
    this.infrastructureTaskRunner = options.infrastructureTaskRunner;
    this.operations =
      options.requests?.operations<RawServiceRequestResult, number>() ??
      new OperationRegistry(undefined, options.onPendingOperationsChanged, (reason) =>
        requestTerminalError('Request', reason)
      );
    this.releaseOperations =
      options.requests === undefined
        ? () => this.operations.close('Raw service runtime closed.')
        : () => {};
    this.descriptor = options.descriptor;
    this.nodeMailboxOwner = `node:${options.descriptor.nodeRoutingId}`;
    this.topology = new ServiceTopologyRegistry(options.descriptor);
    this.mailbox = new ServiceMailbox(options.onMailboxReady);
    this.liveness = new ServiceLivenessRegistry(options.probeIntervalMs, options.peerTimeoutMs);
    this.bindingPort = options.bindingPort;
    if (options.applicationJobQueue === undefined) {
      throw new TypeError('Raw service runtime requires the host Application Job Queue.');
    }
    this.applicationJobQueue = options.applicationJobQueue;
    this.peerAdmissionSealed = options.peerAdmissionSealed;
    this.hostPreSubmitAbortSignal = options.preSubmitAbortSignal;
    // Application requests end on Draining and on every stop that also ends lifecycle requests.
    this.combinedApplicationPreSubmitSignal = AbortSignal.any([
      this.localApplicationDrain.signal,
      this.drainingStop.signal,
      ...(options.applicationPreSubmitAbortSignal === undefined
        ? []
        : [options.applicationPreSubmitAbortSignal])
    ]);
    if (this.hostPreSubmitAbortSignal !== undefined) {
      if (this.hostPreSubmitAbortSignal.aborted) {
        this.abortPreSubmitRequests(this.hostPreSubmitAbortSignal.reason);
      } else {
        this.hostPreSubmitAbortSignal.addEventListener('abort', this.onHostPreSubmitAbort, {
          once: true
        });
      }
    }
    this.onPeerNotRequired = options.onPeerNotRequired;
    this.onPeerDisconnected = options.onPeerDisconnected;
    this.onProtocolError = options.onProtocolError;
    this.onReceiveFlowConfigFailure = options.onReceiveFlowConfigFailure;
    this.resolveAdvertisedEndpoint = options.resolveAdvertisedEndpoint;
  }

  setTargetCandidateEligibility(
    eligible: (nodeRoutingId: string, generation: bigint) => boolean
  ): void {
    this.topology.setTargetCandidateEligibility(eligible);
  }

  refreshTargetCandidates(): void {
    this.topology.refreshTargetCandidates();
  }

  start(): void {
    if (this.router !== undefined) return;
    if (this.closed) throw new Error('Raw service runtime cannot restart after close.');
    const host = this.bindingPort.createHost();
    let router: ZLinkRawRouterPort | undefined;
    try {
      router = host.createRouter();
      const receiveFlowRouter = router;
      router.setRoutingId(this.descriptor.nodeRoutingId);
      this.applicationJobQueue.registerReceiveFlowTarget?.(
        router,
        (state) => receiveFlowRouter.setReceiveFlowState(state),
        this.onReceiveFlowConfigFailure
      );
      router.bind(this.descriptor.advertisedEndpoint);
      const boundEndpoint = router.localEndpoint();
      const next = {
        ...this.descriptor,
        advertisedEndpoint: this.resolveAdvertisedEndpoint?.(boundEndpoint) ?? boundEndpoint,
        descriptorRevision: this.descriptor.descriptorRevision + 1n
      };
      this.topology.publishLocal(next);
      this.descriptor = next;
      this.host = host;
      this.router = router;
    } catch (error) {
      if (router !== undefined) {
        this.applicationJobQueue.unregisterReceiveFlowTarget?.(router);
      }
      host.close();
      throw error;
    }
  }

  connectPeer(endpoint: string, expected: ServiceNodeDescriptor): void {
    this.requireStarted().connectToRoutingId(expected.nodeRoutingId, endpoint);
    this.expectedPeers.set(
      expected.nodeRoutingId,
      Object.assign(this.expectedPeers.get(expected.nodeRoutingId) ?? {}, {
        meshName: expected.meshName,
        nodeRoutingId: expected.nodeRoutingId,
        endpoint,
        securityIdentity: expected.securityIdentity,
        lifecycleGeneration: expected.lifecycleGeneration
      })
    );
    this.topology.discardEndedAdmissionFromPreviousLifecycle(
      expected.nodeRoutingId,
      expected.lifecycleGeneration
    );
    this.notifyPeerRouteChanged(expected.nodeRoutingId);
  }

  connectPeerByRoutingId(
    endpoint: string,
    nodeRoutingId: string,
    securityIdentity?: string,
    lifecycleGeneration?: bigint
  ): void {
    this.requireStarted().connectToRoutingId(nodeRoutingId, endpoint);
    this.expectPeerByRoutingId(endpoint, nodeRoutingId, securityIdentity, lifecycleGeneration);
  }

  expectPeerByRoutingId(
    endpoint: string,
    nodeRoutingId: string,
    securityIdentity?: string,
    lifecycleGeneration?: bigint
  ): void {
    this.expectedPeers.set(
      nodeRoutingId,
      Object.assign(this.expectedPeers.get(nodeRoutingId) ?? {}, {
        meshName: this.topology.localDescriptor().meshName,
        nodeRoutingId,
        endpoint,
        securityIdentity,
        lifecycleGeneration
      })
    );
    this.topology.discardEndedAdmissionFromPreviousLifecycle(nodeRoutingId, lifecycleGeneration);
    this.topology.clearAdmittedWithdrawal(nodeRoutingId, lifecycleGeneration);
    this.notifyPeerRouteChanged(nodeRoutingId);
  }

  setPeerLocation(nodeRoutingId: string, location: PeerLocationState | undefined): void {
    const expected = this.expectedPeers.get(nodeRoutingId);
    if (expected !== undefined) expected.location = location;
  }

  private retiredWakeScheduled = false;

  private wakeForRetiredEndedAdmissions(): void {
    if (
      this.closed ||
      this.retiredWakeScheduled ||
      this.receiveAcquisition !== undefined ||
      !this.topology.hasRetiredEndedAdmissions()
    ) {
      return;
    }
    this.retiredWakeScheduled = true;
    queueMicrotask(() => {
      this.retiredWakeScheduled = false;
      if (
        !this.closed &&
        this.receiveAcquisition === undefined &&
        this.topology.hasRetiredEndedAdmissions()
      ) {
        this.onReceiveReady?.();
      }
    });
  }

  retainsPeerAdmission(nodeRoutingId: string, lifecycleGeneration?: bigint): boolean {
    return this.topology.retainsAdmission(nodeRoutingId, lifecycleGeneration);
  }

  forgetPeerExpectation(nodeRoutingId: string, lifecycleGeneration: bigint): void {
    if (
      this.topology.retireEndedAdmission(
        nodeRoutingId,
        this.receiveStartSeq,
        undefined,
        lifecycleGeneration
      )
    ) {
      this.wakeForRetiredEndedAdmissions();
    }
    if (this.expectedPeers.get(nodeRoutingId)?.lifecycleGeneration !== lifecycleGeneration) return;
    this.expectedPeers.delete(nodeRoutingId);
    this.notifyPeerRouteChanged(nodeRoutingId);
    this.notifyPeerConnectionIntentRemoved(nodeRoutingId);
  }

  retireEndedAdmission(nodeRoutingId: string, lifecycleGeneration?: bigint): void {
    if (
      this.topology.retireEndedAdmission(
        nodeRoutingId,
        this.receiveStartSeq,
        undefined,
        lifecycleGeneration
      )
    ) {
      this.wakeForRetiredEndedAdmissions();
    }
  }

  observeEndedAdmissionRemoved(
    observer?: (nodeRoutingId: string, lifecycleGeneration: bigint) => void
  ): void {
    this.topology.observeEndedAdmissionRemoved(observer);
  }

  retireMissingManualPeerAdmissions(
    isDescriptorMissingFromScan: (nodeRoutingId: string, lifecycleGeneration: bigint) => boolean
  ): void {
    if (
      this.topology.retireMissingManualPeerAdmissions(
        this.receiveStartSeq,
        (rid) => this.expectedPeers.has(rid),
        isDescriptorMissingFromScan
      )
    ) {
      this.wakeForRetiredEndedAdmissions();
    }
  }

  connectPeerEndpoint(endpoint: string): void {
    this.requireStarted().connect(endpoint);
    this.endpointOnlyPeers.add(endpoint);
  }

  disconnectPeer(endpoint: string, nodeRoutingId: string, lifecycleGeneration?: bigint): void {
    if (
      this.topology.retireEndedAdmission(
        nodeRoutingId,
        this.receiveStartSeq,
        endpoint,
        lifecycleGeneration
      )
    ) {
      this.wakeForRetiredEndedAdmissions();
    }
    const current = this.topology.peer(nodeRoutingId);
    const expected = this.expectedPeers.get(nodeRoutingId);
    if (
      lifecycleGeneration !== undefined &&
      // RID-wide shutdown applies only to the requested lifecycle.
      ((expected?.lifecycleGeneration !== undefined &&
        expected.lifecycleGeneration !== lifecycleGeneration) ||
        (current !== undefined && current.descriptor.lifecycleGeneration !== lifecycleGeneration) ||
        (current === undefined && expected?.lifecycleGeneration !== lifecycleGeneration))
    ) {
      return;
    }
    try {
      const router = this.requireStarted();
      if (router.disconnectRid !== undefined) {
        router.disconnectRid(nodeRoutingId);
      } else {
        try {
          router.disconnect(endpoint);
        } catch (error) {
          if (!isAlreadyDisconnectedError(error)) throw error;
        }
      }
    } finally {
      if (current !== undefined) this.removePeer(current);
      this.topology.forgetNotRequired(nodeRoutingId);
      this.expectedPeers.delete(nodeRoutingId);
      this.notifyPeerConnectionIntentRemoved(nodeRoutingId);
    }
  }

  disconnectPeerEndpoint(endpoint: string, intentRid?: string, intentLifecycle?: bigint): void {
    // The intent owns the outbound registration. Discovery may already have
    // published a different lifecycle at this endpoint (MeshNode §7.1).
    const matchesIntent = (rid: string, lifecycle: bigint | undefined): boolean =>
      (intentRid === undefined || rid === intentRid) &&
      (intentLifecycle === undefined || lifecycle === intentLifecycle);
    try {
      this.requireStarted().disconnect(endpoint);
    } catch (error) {
      if (!isAlreadyDisconnectedError(error)) throw error;
    }
    this.endpointOnlyPeers.delete(endpoint);
    this.topology.retireEndedAdmissionsAtEndpoint(
      endpoint,
      this.receiveStartSeq,
      intentRid,
      intentLifecycle
    );
    const removed = new Set<string>();
    for (const [nodeRoutingId, expected] of this.expectedPeers) {
      if (
        expected.endpoint === endpoint &&
        matchesIntent(nodeRoutingId, expected.lifecycleGeneration)
      ) {
        this.expectedPeers.delete(nodeRoutingId);
        removed.add(nodeRoutingId);
      }
    }
    for (const peer of this.topology.peers()) {
      if (
        peer.descriptor.advertisedEndpoint === endpoint &&
        matchesIntent(peer.descriptor.nodeRoutingId, peer.descriptor.lifecycleGeneration)
      ) {
        // Only the selected-route observer can end this admission (MeshNode §7.1).
        removed.add(peer.descriptor.nodeRoutingId);
      }
    }
    if (intentRid !== undefined) {
      const admission = this.topology.routeAdmission(intentRid)?.descriptor;
      if (
        admission?.advertisedEndpoint === endpoint &&
        matchesIntent(intentRid, admission.lifecycleGeneration)
      ) {
        this.topology.forgetNotRequired(intentRid);
      }
      removed.add(intentRid);
    }
    for (const nodeRoutingId of removed) this.notifyPeerConnectionIntentRemoved(nodeRoutingId);
  }

  observePeerConnectionIntentRemoved(listener: (nodeRoutingId: string) => void): () => void {
    this.peerConnectionIntentRemoved.add(listener);
    return () => {
      this.peerConnectionIntentRemoved.delete(listener);
    };
  }

  observePeerRoute(
    nodeRoutingId: string,
    lifecycleGeneration?: bigint
  ): import('./durable-service-request').PeerRouteObservation {
    const selected = this.selectedRoutes.get(nodeRoutingId);
    const peer = this.topology.admittedPeer(nodeRoutingId);
    const candidate = this.expectedPeers.get(nodeRoutingId);
    const expected =
      lifecycleGeneration === undefined ||
      candidate?.lifecycleGeneration === undefined ||
      candidate.lifecycleGeneration === 0n ||
      candidate.lifecycleGeneration === lifecycleGeneration
        ? candidate
        : undefined;
    const admitted = peer?.liveness?.connectionId;
    return {
      generation: selected ?? (typeof admitted === 'bigint' ? admitted : undefined),
      ready:
        peer?.remoteAdmitReceived === true &&
        (lifecycleGeneration === undefined ||
          peer.descriptor.lifecycleGeneration === lifecycleGeneration),
      selected: selected !== undefined,
      lifecycleGeneration:
        expected?.lifecycleGeneration ??
        (lifecycleGeneration === undefined ? peer?.descriptor.lifecycleGeneration : undefined),
      endpoint:
        expected?.endpoint ??
        (lifecycleGeneration === undefined ? peer?.descriptor.advertisedEndpoint : undefined),
      ...(expected !== undefined ? { expectation: { ...expected } } : {}),
      // The immutable socket snapshot is borrowed; only waiting admission filters it.
      connectionAttempts: this.connectionAttempts
    };
  }

  peerLifecycleGeneration(nodeRoutingId: string): bigint | undefined {
    return this.expectedPeers.get(nodeRoutingId)?.lifecycleGeneration;
  }

  async waitForPeerRoute(
    nodeRoutingId: string,
    lifecycleGeneration: bigint,
    deadlineUnixMs: bigint,
    signal?: AbortSignal
  ): Promise<void> {
    const remaining = deadlineUnixMs - BigInt(Date.now());
    if (remaining <= 0n) throw new OperationTimeoutError(0n);
    const pending = this.operations.register(Number(remaining));
    const check = () => {
      if (this.isPeerRouteReady(nodeRoutingId, lifecycleGeneration)) {
        pending.reply({
          terminalResult: RequestResult.Ok,
          failureCode: ServiceWireFrameworkErrorCode.none
        });
      }
    };
    const unsubscribe = this.observePeerRouteChanged((rid) => {
      if (rid === nodeRoutingId) check();
    });
    const abort = () => pending.replyFailure(signal?.reason);
    signal?.addEventListener('abort', abort, { once: true });
    try {
      if (signal?.aborted === true) abort();
      else check();
      await pending.promise;
    } finally {
      unsubscribe();
      signal?.removeEventListener('abort', abort);
    }
  }

  get requestStopSignal(): AbortSignal {
    return this.applicationJobStop.signal;
  }

  get preSubmitAbortSignal(): AbortSignal {
    return this.drainingStop.signal;
  }

  get applicationPreSubmitSignal(): AbortSignal | undefined {
    return this.combinedApplicationPreSubmitSignal;
  }

  private abortPreSubmitRequests(reason?: unknown): void {
    if (this.drainingStop.signal.aborted) return;
    this.drainingStop.abort(
      reason instanceof ZLinkFrameworkException && internalFrameworkErrorKind(reason) !== undefined
        ? reason
        : createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Request peer route is not ready during host shutdown.'
          )
    );
  }

  private abortApplicationPreSubmitRequests(): void {
    if (this.localApplicationDrain.signal.aborted) return;
    this.localApplicationDrain.abort(
      createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
        'Application requests stop when the host is draining.'
      )
    );
  }

  observePeerRouteChanged(listener: (nodeRoutingId: string) => void): () => void {
    this.peerRouteChanged.add(listener);
    return () => {
      this.peerRouteChanged.delete(listener);
    };
  }

  hasSelectedPeerRoute(nodeRoutingId: string): boolean {
    return this.selectedRoutes.has(nodeRoutingId);
  }

  private notifyPeerRouteChanged(nodeRoutingId: string): void {
    for (const listener of this.peerRouteChanged) listener(nodeRoutingId);
  }

  private notifyPeerConnectionIntentRemoved(nodeRoutingId: string): void {
    // Only the logical owner's removal publishes lifecycle termination.
    // A physical disconnect alone retains the connection expectation.
    if (this.expectedPeers.has(nodeRoutingId) || this.topology.peer(nodeRoutingId) !== undefined)
      return;
    for (const listener of this.peerConnectionIntentRemoved) listener(nodeRoutingId);
  }

  announcePeer(nodeRoutingId: string): boolean {
    const exchange = this.preparePeerAnnouncement(nodeRoutingId);
    if (exchange?.current?.() !== true || exchange.hello === undefined) return false;
    const hello = exchange.hello;
    const parts = [encodeRouteMeshAdmission(ServiceWireCommand.hello, hello)];
    return this.startControlSend(
      nodeRoutingId,
      ServiceWireCommand.hello,
      () => this.submitControl(nodeRoutingId, parts),
      exchange.current,
      hello
    );
  }

  private preparePeerAnnouncement(nodeRoutingId: string): ControlSendState | undefined {
    if (this.closed) return undefined;
    const generation = this.selectedRoutes.get(nodeRoutingId);
    if (generation === undefined || !this.isPeerAnnouncementCurrent(nodeRoutingId, generation))
      return undefined;
    const key = controlSendKey(nodeRoutingId, ServiceWireCommand.hello);
    let exchange = this.controlSends.get(key);
    if (exchange === undefined) {
      exchange = {
        current: () =>
          this.isPeerAnnouncementCurrent(nodeRoutingId, generation) &&
          this.peerAdmissionSealed?.() !== true
      };
      this.controlSends.set(key, exchange);
    }
    if (exchange.current?.() === true) exchange.hello ??= this.topology.localDescriptor();
    return exchange;
  }

  private isPeerAnnouncementCurrent(nodeRoutingId: string, generation: bigint): boolean {
    return (
      this.selectedRoutes.get(nodeRoutingId) === generation &&
      !this.topology.hasRemoteAdmit(nodeRoutingId, routeConnectionId(generation))
    );
  }

  isPeerRouteReady(nodeRoutingId: string, lifecycleGeneration?: bigint): boolean {
    // Admission is bound to the observed selected route: the route observer
    // removes the peer when that route ends or is replaced.
    const peer = this.topology.readyPeer(nodeRoutingId);
    return (
      peer !== undefined &&
      (lifecycleGeneration === undefined ||
        peer.descriptor.lifecycleGeneration === lifecycleGeneration)
    );
  }

  async announceExpectedPeers(): Promise<number> {
    let accepted = 0;
    for (const nodeRoutingId of this.expectedPeers.keys()) {
      if (this.topology.peer(nodeRoutingId) !== undefined) continue;
      if (await this.announcePeer(nodeRoutingId)) accepted++;
    }
    return accepted;
  }

  async updateLocalDescriptor(options: {
    readonly placementWeight?: number;
    readonly channelName?: string;
    readonly channelWeight?: number;
    readonly state?: 'serving' | 'draining';
  }): Promise<void> {
    if (options.state === 'draining') {
      this.abortApplicationPreSubmitRequests();
    }
    const current = this.topology.localDescriptor();
    const channels =
      options.state === 'draining'
        ? current.channels.map((channel) => ({ ...channel, weight: 0 }))
        : options.channelName === undefined
          ? current.channels
          : current.channels.map((channel) =>
              channel.name === options.channelName
                ? { ...channel, weight: options.channelWeight! }
                : channel
            );
    const next = {
      ...current,
      descriptorRevision: current.descriptorRevision + 1n,
      state: options.state ?? current.state,
      placementWeight: options.placementWeight ?? current.placementWeight,
      channels
    };
    this.topology.publishLocal(next);
    this.descriptor = next;
    // An admitted peer keeps the descriptor it received at admission.  The
    // placement and channel selectors therefore need the new mutable fields
    // on that same connection before the next request is selected; waiting for
    // a reconnect would leave a race where a drained node is selected again.
    await this.publishLocalDescriptor(
      this.topology.peers().map((peer) => peer.descriptor.nodeRoutingId)
    );
  }

  private async publishLocalDescriptor(targets: readonly string[]): Promise<void> {
    const update = encodeRouteMeshAdmission(
      ServiceWireCommand.update,
      this.topology.localDescriptor()
    );
    for (const target of targets) {
      await this.sendService(target, [update]);
    }
  }

  replaceDiscoveredNotRequired(descriptors: readonly ServiceNodeDescriptor[]): void {
    this.topology.replaceDiscoveredNotRequired(descriptors);
  }

  isObjectClientNodeDirectTarget(nodeRoutingId: string): boolean {
    return this.topology.isObjectClientNodeDirectTarget(nodeRoutingId);
  }

  sendToNode(
    targetNodeRoutingId: string,
    payload: ServiceApplicationPayloadInput
  ): boolean | Promise<boolean> {
    return this.sendApplication(targetNodeRoutingId, [
      encodeServiceRecord(nodeSendCommand, { payloadDescriptor: payload }),
      payload.payload
    ]);
  }

  sendToChannel(
    channelName: string,
    payload: ServiceApplicationPayloadInput
  ): SubmitResult | Promise<SubmitResult> {
    const selection = this.selectChannelTarget(channelName);
    if (selection.kind !== 'selected') return selection.submitResult;
    const selected = selection.peer;
    const submitted = this.sendApplication(selected.descriptor.nodeRoutingId, [
      encodeServiceRecord(channelSendCommand, { channelName, payloadDescriptor: payload }),
      payload.payload
    ]);
    return typeof submitted === 'boolean'
      ? channelSendSubmitResult(submitted)
      : submitted.then(channelSendSubmitResult);
  }

  requestToNode(
    targetNodeRoutingId: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted?: () => void
  ): PendingOperation<RawServiceRequestResult>;
  requestToNode(
    targetNodeRoutingId: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted: (() => void) | undefined,
    observer: RawServiceRequestObserver,
    operationKind: number,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest;
  requestToNode(
    targetNodeRoutingId: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted?: () => void,
    observer?: RawServiceRequestObserver,
    operationKind?: number,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest {
    return this.requestToTarget(
      targetNodeRoutingId,
      payload,
      timeoutMs,
      undefined,
      onAdmitted,
      observer,
      operationKind,
      requestOperation
    );
  }

  requestToChannel(
    channelName: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted?: () => void
  ): PendingOperation<RawServiceRequestResult>;
  requestToChannel(
    channelName: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted: (() => void) | undefined,
    observer: RawServiceRequestObserver,
    operationKind: number,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest;
  requestToChannel(
    channelName: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    onAdmitted?: () => void,
    observer?: RawServiceRequestObserver,
    operationKind?: number,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest {
    const selection = this.selectChannelTarget(channelName);
    if (selection.kind !== 'selected') {
      const pending = this.registerRequest(timeoutMs, observer, operationKind, requestOperation);
      this.completeRequest(
        pending,
        selection.requestResult,
        requestOperation === undefined ? undefined : observer,
        operationKind
      );
      return pending;
    }
    return this.requestToTarget(
      selection.peer.descriptor.nodeRoutingId,
      payload,
      timeoutMs,
      channelName,
      onAdmitted,
      observer,
      operationKind,
      requestOperation
    );
  }

  beginInfrastructureRequest(
    timeoutMs: number,
    signal?: AbortSignal,
    absoluteDeadlineMs = performance.now() + timeoutMs
  ): PendingOperation<readonly Uint8Array[]> {
    const pending = this.operations.register(timeoutMs, 'registry', undefined, absoluteDeadlineMs);
    pending.setSignal(signal);
    return pending as unknown as PendingOperation<readonly Uint8Array[]>;
  }

  /**
   * One pending entry per request: an observed request reports its terminal
   * to the caller's observer; any other request keeps the Promise contract.
   */
  private registerRequest(
    timeoutMs: number,
    observer: RawServiceRequestObserver | undefined,
    operationKind: number | undefined,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest {
    if (requestOperation !== undefined) {
      return requestOperation as PendingOperation<RawServiceRequestResult>;
    }
    return observer === undefined
      ? this.operations.register(timeoutMs)
      : this.observedRequest(this.operations.registerObserved(timeoutMs, observer, operationKind));
  }

  private observedRequest(id: bigint): RawServiceObservedRequest {
    return this.operations.handle(id);
  }

  /**
   * An observed caller learns the operation id only when the request call
   * returns, so a terminal decided inside that call is delivered after it.
   */
  private completeRequest(
    pending: RawServiceObservedRequest,
    result: RawServiceRequestResult,
    observer?: RawServiceRequestObserver,
    operationKind?: number
  ): void {
    if (observer !== undefined) {
      queueMicrotask(() => observer.operationCompleted(pending.id, result, operationKind));
      return;
    }
    if (pending.promise === undefined || pending.hasObserver())
      queueMicrotask(() => pending.reply(result));
    else pending.reply(result);
  }

  private failRequest(
    pending: RawServiceObservedRequest,
    error: unknown,
    observer?: RawServiceRequestObserver,
    operationKind?: number
  ): void {
    if (observer !== undefined) {
      queueMicrotask(() => observer.operationFailed(pending.id, error, operationKind));
      return;
    }
    if (pending.promise === undefined) queueMicrotask(() => pending.replyFailure(error));
    else pending.replyFailure(error);
  }

  private selectChannelTarget(channelName: string): RawServiceChannelTargetSelection {
    const selected = this.topology.selectChannel(channelName);
    if (selected !== undefined) return { kind: 'selected', peer: selected };
    return this.topology.hasKnownChannelTarget(channelName)
      ? {
          kind: 'knownButNotReady',
          submitResult: SubmitResult.NotConnected,
          requestResult: {
            terminalResult: RequestResult.NotConnected,
            failureCode: ServiceWireFrameworkErrorCode.none
          }
        }
      : {
          kind: 'noMember',
          submitResult: SubmitResult.NotFound,
          requestResult: {
            terminalResult: RequestResult.NotFound,
            failureCode: REQUEST_TARGET_NOT_FOUND_FAILURE_CODE
          }
        };
  }

  setServiceIngress(
    handler: RawServiceIngressHandler,
    accepts?: (command: number) => boolean
  ): void {
    if (this.serviceIngress !== undefined && this.serviceIngress !== handler) {
      throw new Error('Raw service ingress is already registered.');
    }
    this.serviceIngress = handler;
    this.serviceIngressAccepts = accepts;
  }

  /** Admits one job made on this host; `payloadBytes` is what its queue entry retains. */
  reserveLocalIngress(
    payloadBytes: number,
    signal?: AbortSignal
  ): Promise<ApplicationIngressRecordOwner> {
    const waitSignal =
      signal === undefined
        ? this.applicationJobStop.signal
        : AbortSignal.any([this.applicationJobStop.signal, signal]);
    return new Promise((resolve, reject) => {
      const reserve = (
        permit: import('../application-jobs/contracts').ApplicationJobPermitPort
      ): void => {
        signal?.addEventListener('abort', () => permit.releaseAfterInternalProcessing(), {
          once: true
        });
        resolve(this.ownIngress(permit, { close() {} }, payloadBytes));
      };
      const permit = this.applicationJobQueue.acquireOrResume(reserve, reject, waitSignal, 'local');
      if (permit !== undefined) reserve(permit);
    });
  }

  /** Admits a durable record this host already retains, so it never waits. */
  takeResidentIngress(payloadBytes: number): ApplicationIngressRecordOwner {
    return this.ownIngress(
      this.applicationJobQueue.takeResident('remote'),
      { close() {} },
      payloadBytes
    );
  }

  private ownIngress(
    permit: ApplicationJobPermitPort,
    record: IngressRecordPort,
    payloadBytes: number
  ): ApplicationIngressRecordOwner {
    return ApplicationIngressRecordOwner.create(
      this.applicationJobQueue,
      permit,
      record,
      payloadBytes
    );
  }

  async sendService(targetNodeRoutingId: string, parts: readonly Uint8Array[]): Promise<boolean> {
    try {
      const router = this.requireStarted();
      const wire = encodeServiceWireFields(parts);
      await router.send(targetNodeRoutingId, wire);
      return true;
    } catch (error) {
      return this.sendFailure(error);
    }
  }

  requestService(
    targetNodeRoutingId: string,
    parts: readonly Uint8Array[],
    timeoutMs: number,
    onAdmitted?: () => void,
    existing?: Pick<PendingOperation<unknown>, 'id' | 'deadlineMs'>,
    receiver?: undefined,
    onSubmitted?: () => void
  ): Promise<readonly Buffer[]>;
  requestService(
    targetNodeRoutingId: string,
    parts: readonly Uint8Array[],
    timeoutMs: number,
    onAdmitted: (() => void) | undefined,
    existing: Pick<PendingOperation<unknown>, 'id' | 'deadlineMs'> | undefined,
    receiver: import('./operation-registry').OperationObserver<readonly Buffer[], unknown>
  ): void;
  requestService(
    targetNodeRoutingId: string,
    parts: readonly Uint8Array[],
    timeoutMs: number,
    onAdmitted?: () => void,
    existing?: Pick<PendingOperation<unknown>, 'id' | 'deadlineMs'>,
    receiver?: import('./operation-registry').OperationObserver<readonly Buffer[], unknown>,
    onSubmitted?: () => void
  ): Promise<readonly Buffer[]> | void {
    if (receiver !== undefined) {
      try {
        const router = this.requireStarted();
        const wire = encodeServiceWireFields(parts);
        router.request(
          targetNodeRoutingId,
          wire,
          timeoutMs,
          (reply) => {
            let fields: readonly Buffer[];
            try {
              fields = replyFields(reply);
            } catch (error) {
              receiver.operationFailed(existing?.id ?? 0n, error, undefined);
              return;
            }
            receiver.operationCompleted(existing?.id ?? 0n, fields, undefined);
          },
          (error) => {
            receiver.operationFailed(existing?.id ?? 0n, error, undefined);
          },
          this.topology.admittedPeer(targetNodeRoutingId)?.liveness?.recordReceived,
          onAdmitted,
          existing
        );
      } catch (error) {
        receiver.operationFailed(existing?.id ?? 0n, error, undefined);
      }
      return;
    }
    const admission = this.topology.admittedPeer(targetNodeRoutingId)?.liveness;
    let reply: Promise<readonly Buffer[]>;
    try {
      const router = this.requireStarted();
      const wire = encodeServiceWireFields(parts);
      reply = router.request(
        targetNodeRoutingId,
        wire,
        timeoutMs,
        replyFields,
        (error) => {
          throw error;
        },
        admission?.recordReceived,
        onAdmitted,
        existing
      );
    } catch (error) {
      return Promise.reject(error);
    }
    onSubmitted?.();
    return reply;
  }

  replyService(
    record: Pick<
      RawServiceIngressRecord,
      'sourceRoutingId' | 'sourceRoute' | 'requestSequence' | 'reply'
    >,
    parts: readonly (Uint8Array | string)[]
  ): void {
    if (record.requestSequence === undefined) {
      throw new TypeError('Service reply requires a request sequence.');
    }
    if (record.reply === undefined) {
      throw new TypeError('Service reply requires an opaque reply capability.');
    }
    record.reply(parts);
  }

  reply(
    request: ServiceMailboxRecord,
    payload: ServiceApplicationPayloadInput,
    terminalResult = 0,
    failureCode: number = ServiceWireFrameworkErrorCode.none
  ): void {
    if (request.localReply !== undefined) {
      request.localReply(
        terminalResult,
        failureCode,
        terminalResult === 0
          ? { ...payload, payload: materializeRecordPayload(payload.payload) }
          : undefined
      );
      return;
    }
    if (request.reply === undefined || request.correlation === undefined) {
      throw new TypeError('Reply requires a request mailbox record.');
    }
    const header = encodeStatefulReply(
      request.correlation,
      terminalResult,
      failureCode,
      undefined,
      terminalResult === 0 ? payload : undefined
    );
    const wire = [
      encodeRecord(RecordKind.Service, header, terminalResult === 0 ? payload.payload : undefined)
    ];
    request.reply(wire);
  }

  async pumpOne(
    nowMs = performance.now(),
    observe?: RawServicePumpObserver
  ): Promise<RawServicePumpResult> {
    const result = await this.receiveOne(nowMs, observe);
    const acquisition = this.receiveAcquisition;
    if (acquisition === undefined) return result;
    // A single receive operation may await its FIFO grant. Infrastructure
    // rounds use receiveOne directly and end while that grant is pending.
    try {
      await acquisition;
    } catch (error) {
      if (this.closed) return 'noData';
      throw error;
    }
    if (this.closed) return 'noData';
    return this.receiveOne(nowMs, observe);
  }

  setReadableHandler(
    handler: (receiveReady: boolean, routeReady: boolean, connectReady: boolean) => void
  ): void {
    this.requireStarted().setReadableHandler(handler);
  }

  /** Returns whether a receive budget ended before no-data; idle ticks only maintain peers. */
  pumpBatch(
    receiveReady = true,
    routeReady = false,
    connectReady = false
  ): boolean | Promise<boolean> {
    try {
      this.observeInfrastructureFailure();
      if (routeReady || connectReady) {
        return this.receiveBatchAfterObservations(receiveReady, routeReady, connectReady);
      }
      return this.receiveBatch(receiveReady);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private async receiveBatchAfterObservations(
    receiveReady: boolean,
    routeReady: boolean,
    connectReady: boolean
  ): Promise<boolean> {
    // Both facts are applied before admission observers run in this socket turn.
    if (connectReady) this.connectionAttempts = this.requireStarted().connectionAttemptsSnapshot();
    if (routeReady) await this.observeSelectedRoutes();
    if (connectReady) {
      for (const target of this.expectedPeers.keys()) this.notifyPeerRouteChanged(target);
      for (const peer of this.topology.peers()) {
        if (!this.expectedPeers.has(peer.descriptor.nodeRoutingId))
          this.notifyPeerRouteChanged(peer.descriptor.nodeRoutingId);
      }
    }
    return this.receiveBatch(receiveReady);
  }

  private receiveBatch(receiveReady: boolean): boolean | Promise<boolean> {
    const startedAtMs = performance.now();
    let messages = 0;
    let bytes = 0;
    const observe: RawServicePumpObserver = (_source, byteCount) => {
      bytes += byteCount;
    };
    const rotation = (this.receiveRotation ??= this.applicationJobQueue.createReceiveRotation(
      RAW_MESH_RECEIVE_RECORD_BUDGET,
      'remote'
    ));
    if (receiveReady) rotation.reserve();
    // The same loop owns both immediate receives and a suspended receive's
    // continuation; only the latter needs a Promise and retains this frame.
    const drain = (received?: RawServicePumpResult): boolean | Promise<boolean> => {
      try {
        while (
          received !== undefined ||
          (receiveReady && messages < RAW_MESH_RECEIVE_RECORD_BUDGET && !this.closed)
        ) {
          if (received === undefined) {
            const pending = this.receiveOne(performance.now(), observe, rotation);
            if (pending instanceof Promise) {
              return pending.then(drain, (error) => {
                rotation.releaseUnused();
                throw error;
              });
            }
            received = pending;
          }
          if (received === 'noData') {
            receiveReady = false;
            break;
          }
          messages += 1;
          received = undefined;
          // Core owns the per-peer fair-queue cursor. The Framework limit bounds
          // the entire round, so changing peers does not renew its byte/count budget.
          if (
            bytes >= RAW_MESH_RECEIVE_BYTE_BUDGET ||
            performance.now() - startedAtMs >= RAW_MESH_RECEIVE_TIME_BUDGET_MS
          )
            break;
        }
      } catch (error) {
        rotation.releaseUnused();
        throw error;
      }
      rotation.releaseUnused();
      if (!this.closed) {
        this.tickLiveness();
      }
      return receiveReady && messages > 0;
    };
    return drain();
  }

  private receiveOne(
    nowMs: number,
    observe?: RawServicePumpObserver,
    rotation?: ApplicationJobReceiveRotationPort
  ): RawServicePumpResult | Promise<RawServicePumpResult> {
    const router = this.requireStarted();
    this.observeInfrastructureFailure();
    let permit = this.receivePermit;
    this.receivePermit = undefined;
    permit ??= rotation?.take();
    if (permit === undefined && this.receiveAcquisition === undefined) {
      permit = this.acquireReceivePermit();
      if (permit === undefined) this.liveness.stopReading(nowMs);
    }
    if (permit === undefined) return 'noData';
    if (this.closed) {
      permit.releaseAfterInternalProcessing();
      permit.releaseStorage?.();
      return 'noData';
    }
    const receiveSeq = ++this.receiveStartSeq;
    let received: ZLinkRawReceivedRecord | undefined;
    try {
      received = router.receive(true);
    } catch (error) {
      permit.releaseAfterInternalProcessing();
      permit.releaseStorage?.();
      throw error;
    }
    if (received === undefined) {
      this.endedRoutes = 0;
      this.topology.clearRetiredEndedAdmissionsOnEmptyReceive(receiveSeq);
      this.liveness.recordRead(0, nowMs);
      permit.releaseAfterInternalProcessing();
      permit.releaseStorage?.();
      return 'noData';
    }
    this.liveness.recordRead(this.selectedRoutes.size + this.endedRoutes, nowMs);
    const applicationJobOwner = this.ownIngress(permit, received, partsByteLength(received.parts));
    let result: RawServicePumpResult | Promise<RawServicePumpResult>;
    try {
      result = this.processReceived(received, nowMs, applicationJobOwner);
    } catch (error) {
      applicationJobOwner.close();
      throw error;
    }
    return result instanceof Promise
      ? this.finishPendingReceive(result, received, applicationJobOwner, observe)
      : this.finishReceive(received, applicationJobOwner, observe, result);
  }

  private acquireReceivePermit(): ApplicationJobPermitPort | undefined {
    let resolveAcquisition: ((permit: ApplicationJobPermitPort) => void) | undefined;
    let rejectAcquisition: ((error: unknown) => void) | undefined;
    const permit = this.applicationJobQueue.acquireOrResume(
      (permit) => {
        this.receiveAcquisition = undefined;
        if (this.closed) {
          permit.releaseAfterInternalProcessing();
          permit.releaseStorage?.();
        } else {
          this.receivePermit = permit;
        }
        resolveAcquisition?.(permit);
      },
      (error) => rejectAcquisition?.(error),
      this.applicationJobStop.signal,
      'remote'
    );
    if (permit === undefined) {
      const acquisition = new Promise<ApplicationJobPermitPort>((resolve, reject) => {
        resolveAcquisition = resolve;
        rejectAcquisition = reject;
      });
      this.receiveAcquisition = acquisition;
      acquisition
        .then(() => {
          if (!this.closed) this.onReceiveReady?.();
        })
        .catch((error) => {
          this.receiveAcquisition = undefined;
          if (!this.applicationJobStop.signal.aborted) this.reportInfrastructureFailure(error);
        });
    }
    return permit;
  }

  private finishPendingReceive(
    result: Promise<RawServicePumpResult>,
    received: ZLinkRawReceivedRecord,
    owner: ApplicationIngressRecordOwner,
    observe: RawServicePumpObserver | undefined
  ): Promise<RawServicePumpResult> {
    return result.then(
      (value) => this.finishReceive(received, owner, observe, value),
      (error) => {
        owner.close();
        throw error;
      }
    );
  }

  private finishReceive(
    received: ZLinkRawReceivedRecord,
    owner: ApplicationIngressRecordOwner,
    observe: RawServicePumpObserver | undefined,
    result: RawServicePumpResult
  ): RawServicePumpResult {
    try {
      observe?.(received.sourceRid, owner.payloadBytes);
      return result;
    } finally {
      owner.close();
    }
  }

  private reportProtocolError(
    received: ZLinkRawReceivedRecord,
    wire: ServiceWireValue | undefined,
    peerAdmitted = true
  ): RawServicePumpResult {
    const request = received.requestSeq !== undefined;
    const correlation = wire === undefined ? undefined : serviceRecordCorrelation(wire);
    const command = wire === undefined ? undefined : serviceRecordCommand(wire);
    const replied =
      peerAdmitted && request && correlation !== undefined && received.reply !== undefined;
    if (replied) {
      const wire = encodeServiceWireFields([
        encodeStatefulReply(
          correlation,
          RequestResult.ProtocolError,
          ServiceWireFrameworkErrorCode.requestProtocolError
        )
      ]);
      received.reply!(wire);
    }
    this.onProtocolError?.({ sourceRoutingId: received.sourceRid, request, replied, command });
    return peerAdmitted ? 'protocolError' : 'dropped';
  }

  processReceived(
    received: ZLinkRawReceivedRecord,
    nowMs: number,
    applicationJobOwner: ApplicationIngressRecordOwner
  ): RawServicePumpResult | Promise<RawServicePumpResult> {
    let header: RouteMeshIngressRecord;
    let fields: readonly Buffer[];
    try {
      ({ record: header, fields } = decodeRouteMeshRecord(
        received.parts,
        received.requestSeq !== undefined
      ));
    } catch (error) {
      if (
        error instanceof ServiceWireParseError ||
        error instanceof ServiceWireValidationError ||
        error instanceof RouteMeshCategoryError
      ) {
        const peerAdmitted =
          this.topology.claimIngress(received.sourceRid, received.routeGeneration, false) !==
          undefined;
        if (!peerAdmitted && isConnectProbe(received)) return 'dropped';
        const wire = error instanceof ServiceWireParseError ? undefined : error.record;
        return this.reportProtocolError(received, wire, peerAdmitted);
      }
      throw error;
    }
    const result = this.dispatchReceived(received, fields, header, nowMs, applicationJobOwner);
    if (result instanceof Promise) return this.finishDispatch(result, received, header.wire);
    return result === 'protocolError' ? this.reportProtocolError(received, header.wire) : result;
  }

  private finishDispatch(
    result: Promise<RawServicePumpResult>,
    received: ZLinkRawReceivedRecord,
    wire: ServiceWireValue
  ): Promise<RawServicePumpResult> {
    return result.then((value) =>
      value === 'protocolError' ? this.reportProtocolError(received, wire) : value
    );
  }

  private dispatchReceived(
    received: ZLinkRawReceivedRecord,
    fields: readonly Buffer[],
    header: RouteMeshIngressRecord,
    nowMs: number,
    applicationJobOwner: ApplicationIngressRecordOwner
  ): RawServicePumpResult | Promise<RawServicePumpResult> {
    if (
      header.command === ServiceWireCommand.hello ||
      header.command === ServiceWireCommand.admit ||
      header.command === ServiceWireCommand.reject
    ) {
      return this.finishPendingProtocolReceive(this.processHandshake(received, header, nowMs));
    }
    const peer = this.topology.claimIngress(
      received.sourceRid,
      received.routeGeneration,
      header.application
    );
    if (peer === undefined) return 'dropped';
    try {
      if (peer.liveness !== undefined) this.liveness.recordReceived(peer.liveness, nowMs);
      if (header.command === ServiceWireCommand.update) {
        return this.finishPendingProtocolReceive(this.processAdmission(received, header, nowMs));
      }
      if (
        header.command === ServiceWireCommand.livenessProbe ||
        header.command === ServiceWireCommand.livenessAck
      ) {
        return this.finishPendingProtocolReceive(this.processLiveness(received, header, nowMs));
      }
      const sourceNodeGeneration = peer.descriptor.lifecycleGeneration;
      const serviceIngressRecord: RawServiceIngressRecord | undefined =
        this.serviceIngress !== undefined && this.serviceIngressAccepts?.(header.command) !== false
          ? {
              command: header.command,
              wire: header.wire,
              sourceRoutingId: received.sourceRid,
              sourceNodeGeneration,
              sourceRoute: received.sourceRoute,
              ...(received.reply === undefined ? {} : { reply: logicalReply(received.reply) }),
              ...(received.requestSeq === undefined
                ? {}
                : { requestSequence: received.requestSeq }),
              parts: fields,
              applicationJobOwner
            }
          : undefined;
      let stateful: RawServicePumpResult | undefined | Promise<RawServicePumpResult | undefined>;
      try {
        stateful =
          serviceIngressRecord === undefined
            ? undefined
            : this.serviceIngress!(serviceIngressRecord);
      } catch (error) {
        serviceIngressRecord?.boundSessionReservation?.release();
        throw error;
      }
      if (stateful instanceof Promise)
        return this.finishPendingStatefulReceive(
          stateful,
          received,
          fields,
          header,
          applicationJobOwner,
          sourceNodeGeneration,
          serviceIngressRecord
        );
      if (stateful !== undefined) {
        serviceIngressRecord?.boundSessionReservation?.release();
        return stateful;
      }
      return this.processApplicationReceived(
        received,
        fields,
        header,
        applicationJobOwner,
        sourceNodeGeneration,
        serviceIngressRecord?.boundSessionReservation
      );
    } catch (error) {
      return this.receiveProtocolFailure(error);
    }
  }

  private finishPendingProtocolReceive(
    pending: Promise<RawServicePumpResult>
  ): Promise<RawServicePumpResult> {
    return pending.catch((error) => this.receiveProtocolFailure(error));
  }

  private finishPendingStatefulReceive(
    pending: Promise<RawServicePumpResult | undefined>,
    received: ZLinkRawReceivedRecord,
    fields: readonly Buffer[],
    header: RouteMeshIngressRecord,
    owner: ApplicationIngressRecordOwner,
    sourceNodeGeneration: bigint,
    serviceIngressRecord?: RawServiceIngressRecord
  ): Promise<RawServicePumpResult> {
    return pending.then(
      (result) => {
        if (result !== undefined) {
          serviceIngressRecord?.boundSessionReservation?.release();
          return result;
        }
        return this.processApplicationReceived(
          received,
          fields,
          header,
          owner,
          sourceNodeGeneration,
          serviceIngressRecord?.boundSessionReservation
        );
      },
      (error) => {
        serviceIngressRecord?.boundSessionReservation?.release();
        return this.receiveProtocolFailure(error);
      }
    );
  }

  private receiveProtocolFailure(error: unknown): RawServicePumpResult {
    if (error instanceof ServiceWireProtocolError) return 'protocolError';
    throw error;
  }

  private async processHandshake(
    received: ZLinkRawReceivedRecord,
    header: RouteMeshIngressRecord,
    nowMs: number
  ): Promise<RawServicePumpResult> {
    // The receive turn may have observed Core just before this route was selected.
    const { changes, selected } = this.applySelectedRouteSnapshot();
    const { sourceRid, routeGeneration } = received;
    const hello = header.command === ServiceWireCommand.hello;
    // On a newly observed route our HELLO precedes the ADMIT that releases the
    // peer's application sends. The peer responds to our HELLO on the same route.
    if (changes !== 0 && hello) await this.announceSelectedRoutes(selected);
    try {
      if (this.closed || this.selectedRoutes.get(sourceRid) !== routeGeneration) return 'dropped';
      if (hello && this.peerAdmissionSealed?.() === true) return 'dropped';
      if (header.command !== ServiceWireCommand.reject)
        return await this.processAdmission(received, header, nowMs);
      const peer = this.topology.admittedPeer(sourceRid);
      if (peer !== undefined) this.removePeer(peer);
      this.preparePeerAnnouncement(sourceRid);
      this.progressPeerAdmission(nowMs);
      return 'infrastructure';
    } finally {
      // An early ADMIT still leaves the new route due for its first HELLO.
      if (changes !== 0 && !hello) await this.announceSelectedRoutes(selected);
    }
  }

  private async processAdmission(
    received: ZLinkRawReceivedRecord,
    header: RouteMeshIngressRecord,
    nowMs: number
  ): Promise<RawServicePumpResult> {
    const descriptor = routeMeshDescriptor(header.wire, received.sourceRid);
    const expected = this.expectedPeers.get(received.sourceRid);
    if (
      expected !== undefined &&
      (expected.meshName !== descriptor.meshName ||
        expected.nodeRoutingId !== descriptor.nodeRoutingId)
    ) {
      await this.sendControl(received.sourceRid, ServiceWireCommand.reject, [
        encodeServiceRecord(rejectCommand, { reason: RejectReason.REJECT_REASON_IDENTITY_MISMATCH })
      ]);
      return 'infrastructure';
    }
    const helloKey = controlSendKey(received.sourceRid, ServiceWireCommand.hello);
    const exchange = this.controlSends.get(helloKey);
    // Core may deliver an earlier route's ADMIT on its replacement (MeshNode §7.1).
    if (
      header.command === ServiceWireCommand.admit &&
      exchange?.helloSubmitted !== true &&
      this.isPeerAnnouncementCurrent(received.sourceRid, received.routeGeneration)
    ) {
      if (exchange !== undefined) exchange.admitIgnored = true;
      return 'dropped';
    }
    const result = this.admitPeer(
      descriptor,
      received.routeGeneration,
      nowMs,
      expected,
      header.command
    );
    if (result !== 'admitted' && result !== 'notRequired') {
      const detail =
        result === 'invalidDescriptor'
          ? describeInvalidAdmissionDescriptor(
              descriptor,
              expected,
              this.topology.peer(descriptor.nodeRoutingId)?.descriptor
            )
          : undefined;
      logDiagnostic(this.diagnosticLease, 'warn', 'mesh', 'route_mesh.admission_rejected', {
        message:
          `RouteMesh admission rejected peer '${received.sourceRid}' as ${result}` +
          (detail === undefined ? '.' : ` (${detail}).`)
      });
      await this.sendControl(received.sourceRid, ServiceWireCommand.reject, [
        encodeServiceRecord(rejectCommand, { reason: admissionReason(result) })
      ]);
      return 'infrastructure';
    }
    if (result === 'admitted') this.selectBilateralConnection(descriptor);
    if (header.command === ServiceWireCommand.hello) {
      // Hello supplies only the sender's descriptor. Even NotRequired
      // peers must receive ours before the intent owner closes transport;
      // submitting a response does not guarantee delivery before close.
      const local =
        exchange?.current?.() === true && exchange.hello !== undefined
          ? exchange.hello
          : this.topology.localDescriptor();
      await this.sendControl(received.sourceRid, ServiceWireCommand.admit, [
        encodeRouteMeshAdmission(ServiceWireCommand.admit, local)
      ]);
    } else if (header.command === ServiceWireCommand.admit) {
      this.controlSends.delete(helloKey);
      this.progressPeerAdmission(nowMs);
      if (result === 'notRequired') {
        this.retireNotRequiredExpectedPeer(received.sourceRid, descriptor.advertisedEndpoint);
      } else if (
        exchange?.hello !== undefined &&
        exchange.hello.descriptorRevision < this.descriptor.descriptorRevision
      ) {
        await this.publishLocalDescriptor([received.sourceRid]);
      }
    }
    return 'infrastructure';
  }

  attachStoreContacts(contacts?: ZLinkMeshStoreContacts): void {
    this.storeContacts = contacts;
    if (contacts === undefined) return;
    for (const peer of this.topology.peers()) {
      contacts.peerReady(
        formatMeshStoreConnection(
          this.descriptor.meshName,
          peer.descriptor.nodeRoutingId,
          peer.liveness?.connectionId ?? peer.connectionId
        )
      );
      contacts.peerAdmitted?.(peer.descriptor.nodeRoutingId, peer.descriptor.lifecycleGeneration);
    }
  }

  renewConfirmationProbes(nowMs = performance.now()): void {
    const confirmation = this.storeContacts?.confirmation();
    if (confirmation === undefined || this.router === undefined || this.closed) return;
    for (const connection of confirmation.unanswered) {
      const parsed = parseMeshStoreConnection(this.descriptor.meshName, connection);
      if (parsed === undefined) continue;
      const peer = this.topology.admittedPeer(parsed.nodeRoutingId);
      if (peer === undefined) continue;
      const probe = this.liveness.renewProbe(
        parsed.nodeRoutingId,
        peer.liveness?.connectionId ?? peer.connectionId,
        confirmation.number,
        nowMs
      );
      if (probe === undefined) continue;
      const parts = [encodeServiceRecord(livenessProbeCommand, { probeId: probe.probeId })];
      void this.startControlSend(probe.nodeRoutingId, ServiceWireCommand.livenessProbe, () =>
        this.submitControl(probe.nodeRoutingId, parts)
      );
    }
  }

  private async processLiveness(
    received: ZLinkRawReceivedRecord,
    record: RouteMeshIngressRecord,
    nowMs: number
  ): Promise<RawServicePumpResult> {
    if (record.command === ServiceWireCommand.livenessProbe) {
      const { probeId } = record.wire.livenessProbe as { probeId: bigint };
      const ack = this.liveness.acknowledgeProbe(
        received.sourceRid,
        received.routeGeneration,
        probeId
      );
      if (ack === undefined) return 'protocolError';
      const storeTime = encodeAckStoreTime(this.storeContacts?.directNews());
      const sent = await this.sendControl(received.sourceRid, ServiceWireCommand.livenessAck, [
        encodeServiceRecord(
          livenessAckCommand,
          storeTime === undefined ? { probeId: ack.probeId } : { probeId: ack.probeId, storeTime }
        )
      ]);
      if (!sent) return 'dropped';
    } else {
      const { probeId, storeTime } = record.wire.livenessAck as {
        probeId: bigint;
        storeTime?: { storeId?: Uint8Array | null; storeTimeMs?: bigint | number | null } | null;
      };
      const confirmation = this.liveness.confirmationOf(
        received.sourceRid,
        received.routeGeneration,
        probeId
      );
      this.liveness.acknowledge(received.sourceRid, received.routeGeneration, probeId, nowMs);
      this.storeContacts?.probeAcknowledged(
        formatMeshStoreConnection(
          this.descriptor.meshName,
          received.sourceRid,
          received.routeGeneration
        ),
        confirmation,
        decodeAckStoreTime(storeTime)
      );
    }
    return 'infrastructure';
  }

  private processApplicationReceived(
    received: ZLinkRawReceivedRecord,
    fields: readonly Buffer[],
    header: RouteMeshIngressRecord,
    applicationJobOwner: ApplicationIngressRecordOwner,
    sourceNodeGeneration: bigint,
    boundSessionReservation?: import('./service-stateful-runtime').ServiceBoundSessionSubmissionReservation
  ): RawServicePumpResult {
    const { command, wire } = header;
    if (isBareInfrastructureControl(command)) {
      const ingress: RawServiceIngressRecord = {
        command,
        wire,
        parts: fields,
        sourceRoutingId: received.sourceRid,
        sourceNodeGeneration,
        sourceRoute: received.sourceRoute,
        reply: received.reply === undefined ? undefined : logicalReply(received.reply),
        requestSequence: received.requestSeq,
        ...(boundSessionReservation === undefined ? {} : { boundSessionReservation })
      };
      const accepted = this.enqueueInfrastructureIngress(ingress);
      if (!accepted) {
        boundSessionReservation?.release();
      }
      return accepted ? 'infrastructure' : 'dropped';
    }
    boundSessionReservation?.release();
    if (!isApplicationEnvelopeCommand(command)) return 'protocolError';
    const name = wire.command as
      | typeof nodeSendCommand
      | typeof nodeRequestCommand
      | typeof channelSendCommand
      | typeof channelRequestCommand;
    const { channelName, correlation, payloadDescriptor } = wire[name] as {
      channelName?: string;
      correlation?: bigint;
      payloadDescriptor: Omit<ServiceApplicationPayload, 'payload'>;
    };
    const owner = channelName === undefined ? this.nodeMailboxOwner : `channel:${channelName}`;
    return this.enqueueOrdinaryRecord(
      received,
      fields,
      owner,
      correlation,
      command,
      payloadDescriptor,
      applicationJobOwner.acquire('application')
    );
  }

  receiveLocalInfrastructureControl(parts: readonly Buffer[]): boolean {
    const { command, wire } = decodeRouteMeshIngress(parts, false);
    if (!isBareInfrastructureControl(command)) return false;
    const { nodeRoutingId, lifecycleGeneration } = this.topology.localDescriptor();
    return this.enqueueInfrastructureIngress({
      command,
      wire,
      parts,
      sourceRoutingId: nodeRoutingId,
      sourceNodeGeneration: lifecycleGeneration
    });
  }

  private enqueueInfrastructureIngress(ingress: RawServiceIngressRecord): boolean {
    return this.mailbox.tryEnqueue({
      ...ingress,
      owner: this.nodeMailboxOwner,
      domain: 'infrastructure',
      ingress
    });
  }

  private enqueueOrdinaryRecord(
    received: ZLinkRawReceivedRecord,
    fields: readonly Buffer[],
    owner: string,
    correlation: bigint | undefined,
    command: number,
    payloadDescriptor: Omit<ServiceApplicationPayload, 'payload'>,
    applicationJob: import('../application-jobs/application-ingress-record-owner').ApplicationJobRecordLease
  ): RawServicePumpResult {
    const accepted = this.mailbox.tryEnqueue({
      owner,
      domain: 'application',
      command,
      payloadDescriptor,
      parts: fields,
      sourceRoutingId: received.sourceRid,
      sourceRoute: received.sourceRoute,
      reply: received.reply,
      requestSequence: received.requestSeq,
      correlation,
      applicationJob
    });
    if (accepted) return 'application';
    applicationJob.close();
    if (correlation !== undefined && received.requestSeq !== undefined) {
      this.replyService(
        {
          sourceRoutingId: received.sourceRid,
          sourceRoute: received.sourceRoute,
          requestSequence: received.requestSeq,
          ...(received.reply === undefined ? {} : { reply: logicalReply(received.reply) })
        },
        [encodeStatefulReply(correlation, RequestResult.NotConnected, 0)]
      );
      return 'infrastructure';
    }
    return 'dropped';
  }

  expireOperations(nowMs: number, turnDeadlineMs: number): number {
    return this.requestOwner === undefined && nowMs >= this.operations.nextDeadlineMs()
      ? this.operations.expire(nowMs, turnDeadlineMs)
      : 0;
  }

  get pendingOperationCount(): number {
    return this.operations.size;
  }

  cancelPendingOperations(reason: unknown): void {
    this.operations.failAll(reason);
  }

  /**
   * The next management deadline of this node (spec 08 §4.2): request expiry,
   * liveness probe or timeout, or an owned HELLO exchange still awaiting
   * ADMIT, which keeps the existing announce cadence.
   */
  nextMaintenanceDeadlineMs(nowMs: number): number {
    this.progressPeerAdmission(nowMs);
    return Math.min(
      this.requestOwner === undefined ? this.operations.nextDeadlineMs() : Infinity,
      this.liveness.nextDeadlineMs()
    );
  }

  private progressPeerAdmission(nowMs: number): void {
    let pending = false;
    if (!this.closed && this.controlSends.size !== 0) {
      for (const nodeRoutingId of this.selectedRoutes.keys()) {
        const key = controlSendKey(nodeRoutingId, ServiceWireCommand.hello);
        const exchange = this.controlSends.get(key);
        // An unsent HELLO intent may resume after the host admission seal opens.
        // Only retransmission of submitted bytes waits for the management cadence.
        if (exchange?.current?.() === true) {
          if (exchange.hello === undefined || exchange.admitIgnored === true)
            this.announcePeer(nodeRoutingId);
          pending = true;
        }
      }
    }
    this.liveness.setAdmissionPending(pending, nowMs);
  }

  tickLiveness(nowMs = performance.now()): ServiceLivenessTick {
    this.progressPeerAdmission(nowMs);
    const admissionDue = this.liveness.tickAdmission(nowMs);
    const result = this.liveness.tick(nowMs);
    this.requireStarted();
    if (!admissionDue && result.probes.length === 0 && result.timedOutNodes.length === 0)
      return result;
    if (admissionDue)
      for (const nodeRoutingId of this.selectedRoutes.keys()) void this.announcePeer(nodeRoutingId);
    for (const probe of result.probes) {
      const parts = [encodeServiceRecord(livenessProbeCommand, { probeId: probe.probeId })];
      this.startControlSend(probe.nodeRoutingId, ServiceWireCommand.livenessProbe, () =>
        this.submitControl(probe.nodeRoutingId, parts)
      );
    }
    const failures: unknown[] = [];
    for (const nodeRoutingId of result.timedOutNodes) {
      const peer = this.topology.peer(nodeRoutingId);
      if (peer === undefined) continue;
      try {
        this.removePeer(peer, () => {
          try {
            disconnectSocketPeer(this.requireLivenessStarted(), nodeRoutingId);
          } catch (error) {
            failures.push(error);
          }
        });
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) throw new AggregateError(failures, 'Liveness peer cleanup failed.');
    return result;
  }

  /**
   * The socket's one route observer (Core ROUTER §10.1). It replaces the
   * observation with Core's selected-route snapshot, ends the admission of
   * every RID whose observed route disappeared or was replaced, and starts the
   * handshake of every newly selected route. Returns the number of changes.
   */
  async observeSelectedRoutes(): Promise<number> {
    const { changes, selected } = this.applySelectedRouteSnapshot();
    await this.announceSelectedRoutes(selected);
    return changes;
  }

  private applySelectedRouteSnapshot(): { changes: number; selected: string[] } {
    const router = this.router;
    if (router === undefined || this.closed) return { changes: 0, selected: [] };
    const observed = new Map<string, bigint>();
    for (const route of router.routesSnapshot()) {
      observed.set(route.routingId, route.routeGeneration);
    }
    let changes = 0;
    for (const [nodeRoutingId, generation] of this.selectedRoutes) {
      if (observed.get(nodeRoutingId) === generation) continue;
      this.endedRoutes++;
      this.controlSends.delete(controlSendKey(nodeRoutingId, ServiceWireCommand.hello));
      changes++;
      const peer = this.topology.peer(nodeRoutingId);
      if (peer?.liveness?.connectionId === generation) {
        this.removePeer(peer, undefined, generation);
      }
    }
    const selected: string[] = [];
    for (const [nodeRoutingId, generation] of observed) {
      if (this.selectedRoutes.get(nodeRoutingId) === generation) continue;
      if (!this.selectedRoutes.has(nodeRoutingId)) changes++;
      selected.push(nodeRoutingId);
    }
    this.selectedRoutes = observed;
    return { changes, selected };
  }

  private async announceSelectedRoutes(selected: readonly string[]): Promise<void> {
    for (const nodeRoutingId of selected) this.notifyPeerRouteChanged(nodeRoutingId);
    // Selected routes begin admission before waiting for the management cadence.
    for (const nodeRoutingId of selected) await this.announcePeer(nodeRoutingId);
    this.progressPeerAdmission(performance.now());
  }

  setLingerMs(lingerMs: number): void {
    this.router?.setLingerMs?.(lingerMs);
  }

  close(): void {
    const host = this.host;
    if (this.closed && host === undefined) return;
    this.host = undefined;
    try {
      if (!this.closed) {
        this.closed = true;
        this.hostPreSubmitAbortSignal?.removeEventListener('abort', this.onHostPreSubmitAbort);
        this.applicationJobStop.abort(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
            'Raw service runtime application job admission stopped.'
          )
        );
        this.abortPreSubmitRequests();
        this.abortApplicationPreSubmitRequests();
        this.receivePermit?.releaseAfterInternalProcessing();
        this.receivePermit?.releaseStorage?.();
        this.receivePermit = undefined;
        for (const send of this.controlSends.values()) delete send.next;
        this.controlSends.clear();
        this.topology.clearEndedAdmissions();
        this.mailbox.close();
        this.releaseOperations();
        this.serviceIngress = undefined;
        const router = this.router;
        if (router !== undefined) {
          this.applicationJobQueue.unregisterReceiveFlowTarget?.(router);
        }
      }
      if (host !== undefined) host.close();
      this.router = undefined;
    } catch (error) {
      this.host = host;
      throw error;
    }
  }

  private requestToTarget(
    targetNodeRoutingId: string,
    payload: ServiceApplicationPayloadInput,
    timeoutMs: number,
    channelName?: string,
    onAdmitted?: () => void,
    observer?: RawServiceRequestObserver,
    operationKind?: number,
    requestOperation?: PendingOperation<unknown>
  ): RawServiceObservedRequest {
    const correlation = this.nextCorrelation++;
    const command = channelName === undefined ? nodeRequestCommand : channelRequestCommand;
    const header = encodeServiceRecord(command, {
      correlation,
      channelName,
      payloadDescriptor: payload
    });
    let selectedTargetNodeRoutingId = targetNodeRoutingId;
    if (
      selectedTargetNodeRoutingId !== this.descriptor.nodeRoutingId &&
      !this.isPeerRouteReady(selectedTargetNodeRoutingId)
    ) {
      // Channel selection happens before native admission. If that selection
      // becomes stale during a peer drain, choose another ready channel peer
      // while no request has been submitted yet. Reusing the same pending
      // operation and correlation keeps this recovery pre-admission and
      // cannot duplicate an application request.
      if (channelName !== undefined) {
        const excludedTargets = new Set([selectedTargetNodeRoutingId]);
        for (;;) {
          const alternate = this.topology.selectChannel(channelName, (peer) => {
            const candidate = peer.descriptor.nodeRoutingId;
            return !excludedTargets.has(candidate) && this.isPeerRouteReady(candidate);
          });
          if (alternate === undefined) break;
          selectedTargetNodeRoutingId = alternate.descriptor.nodeRoutingId;
          if (this.isPeerRouteReady(selectedTargetNodeRoutingId)) {
            break;
          }
          excludedTargets.add(selectedTargetNodeRoutingId);
        }
      }
    }
    if (selectedTargetNodeRoutingId === this.descriptor.nodeRoutingId) {
      if (requestOperation?.nodeRequestStartedMs !== undefined)
        requestOperation.localDispatchMs = performance.now();
      const encodedPayload =
        payload.payload instanceof Uint8Array
          ? copyPayloadBytes(payload.payload)
          : materializeRecordPayload(payload.payload);
      // The registry ends local admission before delivering the terminal.
      const pending =
        requestOperation === undefined
          ? this.operations.register(timeoutMs)
          : (this.registerRequest(
              timeoutMs,
              observer,
              operationKind,
              requestOperation
            ) as PendingOperation<RawServiceRequestResult>);
      const parts = [header, encodedPayload];
      void (async () => {
        const applicationJobOwner = await this.reserveLocalIngress(
          partsByteLength(parts),
          pending.signal
        );
        try {
          if (!pending.isPending()) return;
          const applicationJob = applicationJobOwner.acquire('application');
          const accepted = this.mailbox.tryEnqueue({
            owner: `node:${this.descriptor.nodeRoutingId}`,
            domain: 'application',
            command: ServiceWireCommand[command],
            payloadDescriptor: payload,
            parts,
            sourceRoutingId: this.descriptor.nodeRoutingId,
            correlation,
            localReply: (terminalResult, failureCode, reply) =>
              this.completeRequest(
                pending,
                {
                  terminalResult,
                  failureCode,
                  ...(reply === undefined ? {} : { payload: reply })
                },
                requestOperation === undefined ? undefined : observer,
                operationKind
              ),
            applicationJob
          });
          if (!accepted) {
            applicationJob.close();
            this.completeRequest(
              pending,
              {
                terminalResult: RequestResult.NotConnected,
                failureCode: ServiceWireFrameworkErrorCode.none
              },
              requestOperation === undefined ? undefined : observer,
              operationKind
            );
          } else {
            onAdmitted?.();
          }
        } finally {
          applicationJobOwner.close();
        }
      })().catch((error) =>
        this.failRequest(
          pending,
          error,
          requestOperation === undefined ? undefined : observer,
          operationKind
        )
      );
      return pending;
    }
    const pending = this.registerRequest(timeoutMs, observer, operationKind, requestOperation);
    const selectedPeer = this.topology.readyPeer(selectedTargetNodeRoutingId);
    if (
      selectedPeer === undefined &&
      !this.expectedPeers.has(selectedTargetNodeRoutingId) &&
      this.topology.peer(selectedTargetNodeRoutingId) === undefined
    ) {
      this.completeRequest(
        pending,
        {
          terminalResult: RequestResult.NotFound,
          failureCode: REQUEST_TARGET_NOT_FOUND_FAILURE_CODE
        },
        requestOperation === undefined ? undefined : observer,
        operationKind
      );
      return pending;
    }
    const completed = (replyParts: readonly Buffer[]) => {
      if (pending.nodeRequestStartedMs !== undefined) pending.replyReceivedMs = performance.now();
      try {
        const value = decodeStatefulReply(replyFields(replyParts), correlation, command);
        if (requestOperation !== undefined && observer !== undefined)
          observer.operationCompleted(pending.id, value, operationKind);
        else pending.reply(value);
      } catch (error) {
        this.failRequest(
          pending,
          error,
          requestOperation === undefined ? undefined : observer,
          operationKind
        );
      }
    };
    const failed = (error: unknown) =>
      this.failRequest(
        pending,
        error,
        requestOperation === undefined ? undefined : observer,
        operationKind
      );
    let parts: readonly [Buffer];
    try {
      parts = [encodeRecord(RecordKind.Service, header, payload.payload)];
    } catch (error) {
      failed(error);
      return pending;
    }
    if (selectedPeer !== undefined) {
      if (pending.nodeRequestStartedMs !== undefined) {
        const now = performance.now();
        pending.routeGeneration = this.selectedRoutes.get(selectedTargetNodeRoutingId);
        if (pending.routeGeneration !== undefined) pending.routeSelectedMs = now;
        pending.peerAdmittedMs = now;
      }
      try {
        this.requireStarted().request(
          selectedTargetNodeRoutingId,
          parts,
          remainingRequestTimeout('Request', pending.deadlineMs)!,
          completed,
          failed,
          selectedPeer.liveness?.recordReceived,
          onAdmitted,
          pending
        );
      } catch (error) {
        failed(error);
      }
      return pending;
    }
    admitServiceRequest(
      this,
      selectedTargetNodeRoutingId,
      pending,
      (remaining, finished) => {
        if (pending.nodeRequestStartedMs !== undefined) pending.peerAdmittedMs = performance.now();
        try {
          this.requireStarted().request(
            selectedTargetNodeRoutingId,
            parts,
            remaining,
            (reply) => {
              finished();
              completed(reply);
            },
            (error) => {
              finished();
              failed(error);
            },
            this.topology.admittedPeer(selectedTargetNodeRoutingId)?.liveness?.recordReceived,
            onAdmitted,
            pending
          );
        } catch (error) {
          finished();
          failed(error);
        }
      },
      failed,
      operationKind ?? 'Request'
    );
    return pending;
  }

  admitPeer(
    descriptor: ServiceNodeDescriptor,
    connectionId: string | bigint,
    nowMs: number,
    expected?: {
      readonly endpoint?: string;
      readonly securityIdentity?: string;
      readonly lifecycleGeneration?: bigint;
    },
    command: number = ServiceWireCommand.hello
  ): PeerAdmissionResult {
    const previous = this.topology.admittedPeer(descriptor.nodeRoutingId);
    const topologyConnectionId =
      typeof connectionId === 'bigint' ? routeConnectionId(connectionId) : connectionId;
    const result = this.topology.admit(
      descriptor,
      topologyConnectionId,
      expected,
      () => {
        const admission = this.liveness.admit(descriptor.nodeRoutingId, connectionId, nowMs);
        this.liveness.recordReceived(admission, nowMs);
        return admission;
      },
      command
    );
    if (result === 'staleDescriptor') {
      throw new ServiceWireProtocolError(
        `RouteMesh peer '${descriptor.nodeRoutingId}' descriptor revision is stale or conflicting.`
      );
    }
    if (result === 'notRequired' && previous !== undefined) {
      const previousConnectionId = previous.liveness?.connectionId ?? previous.connectionId;
      this.liveness.disconnect(descriptor.nodeRoutingId, previousConnectionId);
      this.storeContacts?.peerClosed(
        formatMeshStoreConnection(
          this.descriptor.meshName,
          descriptor.nodeRoutingId,
          previousConnectionId
        )
      );
    }
    if (result === 'admitted') {
      const admitted = this.topology.admittedPeer(descriptor.nodeRoutingId);
      const previousConnectionId = previous?.liveness?.connectionId ?? previous?.connectionId;
      const currentConnectionId = admitted?.liveness?.connectionId ?? connectionId;
      if (previous !== undefined && previousConnectionId !== currentConnectionId) {
        this.storeContacts?.peerClosed(
          formatMeshStoreConnection(
            this.descriptor.meshName,
            descriptor.nodeRoutingId,
            previousConnectionId!
          )
        );
      }
      this.storeContacts?.peerReady(
        formatMeshStoreConnection(
          this.descriptor.meshName,
          descriptor.nodeRoutingId,
          currentConnectionId
        )
      );
      this.storeContacts?.peerAdmitted?.(descriptor.nodeRoutingId, descriptor.lifecycleGeneration);
    }
    if (
      result === 'admitted' &&
      (previous?.connectionId !== topologyConnectionId ||
        previous.descriptor.lifecycleGeneration !== descriptor.lifecycleGeneration ||
        previous.remoteAdmitReceived !==
          this.topology.admittedPeer(descriptor.nodeRoutingId)?.remoteAdmitReceived)
    )
      this.notifyPeerRouteChanged(descriptor.nodeRoutingId);
    return result;
  }

  private retireNotRequiredExpectedPeer(nodeRoutingId: string, advertisedEndpoint?: string): void {
    const expected = this.expectedPeers.get(nodeRoutingId);
    const endpoint =
      expected?.endpoint ??
      (advertisedEndpoint !== undefined && this.endpointOnlyPeers.has(advertisedEndpoint)
        ? advertisedEndpoint
        : undefined);
    if (endpoint !== undefined) {
      this.requireStarted().disconnect(endpoint);
      this.endpointOnlyPeers.delete(endpoint);
      this.onPeerNotRequired?.(nodeRoutingId, endpoint);
    }
    this.expectedPeers.delete(nodeRoutingId);
    this.notifyPeerConnectionIntentRemoved(nodeRoutingId);
  }

  private selectBilateralConnection(descriptor: ServiceNodeDescriptor): void {
    const endpoint = descriptor.advertisedEndpoint;
    if (!this.endpointOnlyPeers.has(endpoint)) return;
    if (this.expectedPeers.has(descriptor.nodeRoutingId)) return;
    this.expectedPeers.set(descriptor.nodeRoutingId, {
      meshName: descriptor.meshName,
      nodeRoutingId: descriptor.nodeRoutingId,
      endpoint,
      securityIdentity: descriptor.securityIdentity,
      lifecycleGeneration: descriptor.lifecycleGeneration
    });
    this.endpointOnlyPeers.delete(endpoint);
  }

  private removePeer(
    peer: AdmittedServicePeer,
    disconnectPhysical?: () => void,
    endedGeneration?: bigint
  ): void {
    const { nodeRoutingId } = peer.descriptor;
    this.topology.disconnect(
      nodeRoutingId,
      peer.connectionId,
      endedGeneration === undefined
        ? undefined
        : {
            generation: endedGeneration,
            expectedLifecycle: this.expectedPeers.get(nodeRoutingId)?.lifecycleGeneration,
            receiveSeq: this.receiveStartSeq
          }
    );
    const endedConnectionId = peer.liveness?.connectionId ?? peer.connectionId;
    this.liveness.disconnect(peer.descriptor.nodeRoutingId, endedConnectionId);
    this.storeContacts?.peerClosed(
      formatMeshStoreConnection(
        this.descriptor.meshName,
        peer.descriptor.nodeRoutingId,
        endedConnectionId
      )
    );
    try {
      disconnectPhysical?.();
    } finally {
      // The logical admission has ended even when the physical disconnect reports a failure.
      this.onPeerDisconnected?.(
        peer.descriptor.nodeRoutingId,
        peer.descriptor.advertisedEndpoint,
        peer.descriptor.lifecycleGeneration
      );
    }
  }

  private requireStarted(): ZLinkRawRouterPort {
    if (this.router === undefined) throw new Error('Raw service runtime is not started.');
    return this.router;
  }

  private requireLivenessStarted(): RawServiceMeshRouterPort {
    const router = this.requireStarted();
    if (!isRawServiceMeshRouterPort(router)) {
      throw new TypeError('Raw service runtime requires router disconnectRid support.');
    }
    return router;
  }

  private async sendControl(
    targetNodeRoutingId: string,
    command: number,
    parts: readonly Uint8Array[]
  ): Promise<boolean> {
    return this.startControlSend(targetNodeRoutingId, command, () =>
      this.submitControl(targetNodeRoutingId, parts)
    );
  }

  private submitControl(target: string, parts: readonly Uint8Array[]): boolean | Promise<boolean> {
    let submission;
    try {
      const router = this.requireStarted();
      const wire = encodeServiceWireFields(parts);
      submission = router.submitSend(target, wire);
    } catch (error) {
      return this.sendFailure(error);
    }
    if (submission.result === SubmitResult.Ok) return true;
    return submission.admitted.then(
      () => true,
      (error) => this.sendFailure(error)
    );
  }

  startControlSend(
    target: string,
    command: number,
    attempt: () => boolean | Promise<boolean>,
    current?: () => boolean,
    hello?: ServiceNodeDescriptor
  ): boolean {
    const key = controlSendKey(target, command);
    if (command === ServiceWireCommand.hello)
      this.liveness.setAdmissionPending(true, performance.now());
    const existing = this.controlSends.get(key);
    if (existing?.task !== undefined) {
      if (command !== ServiceWireCommand.hello) {
        existing.next = attempt;
        existing.current = current;
      }
      return true;
    }
    const state: ControlSendState = existing ?? { current, hello };
    if (hello !== undefined) state.admitIgnored = false;
    const first = attempt();
    if (typeof first === 'boolean') {
      if (hello !== undefined && first) state.helloSubmitted = true;
      return first;
    }
    const owner = this;
    const completeSend = () => {
      if (owner.controlSends.get(key) !== state) return;
      if (hello !== undefined) delete state.task;
      else owner.controlSends.delete(key);
    };
    const task = first.then(function drain(accepted): boolean | Promise<boolean> {
      if (hello !== undefined && accepted) state.helloSubmitted = true;
      if (!owner.closed && state.next !== undefined) {
        const next = state.next;
        delete state.next;
        return Promise.resolve(next()).then(drain);
      }
      completeSend();
      return accepted;
    });
    state.task = task;
    this.controlSends.set(key, state);
    task.then(
      () => {},
      (error) => {
        completeSend();
        this.reportInfrastructureFailure(error);
      }
    );
    return true;
  }

  reportInfrastructureFailure(error: unknown): void {
    if (this.infrastructureTaskRunner !== undefined) {
      this.infrastructureTaskRunner.runDetached('RouteMesh infrastructure', async () => {
        throw error;
      });
      return;
    }
    this.infrastructureFailure = {
      error:
        this.infrastructureFailure === undefined
          ? error
          : new AggregateError(
              [this.infrastructureFailure.error, error],
              'RouteMesh infrastructure failed.'
            )
    };
    this.onReceiveReady?.();
  }

  private observeInfrastructureFailure(): void {
    const failure = this.infrastructureFailure;
    this.infrastructureFailure = undefined;
    if (failure !== undefined) throw failure.error;
  }

  sendApplication(
    targetNodeRoutingId: string,
    parts: readonly (Uint8Array | RecordPayloadWriter)[],
    lifecycleGeneration?: bigint
  ): boolean | Promise<boolean> {
    if (!this.isPeerRouteReady(targetNodeRoutingId, lifecycleGeneration)) return false;
    try {
      const router = this.requireStarted();
      const wire = encodeServiceWireFields(parts);
      const submission = router.submitSend(targetNodeRoutingId, wire);
      if (submission.result === SubmitResult.Ok) return true;
      return submission.admitted.then(
        () => true,
        (error) => this.sendFailure(error)
      );
    } catch (error) {
      return this.sendFailure(error);
    }
  }

  private sendFailure(error: unknown): false {
    if (isZLinkBackendResultError(error) && error.operation === 'submit') {
      const terminal = submitToRequestResult(error.result, error.phase);
      if (terminal === RequestResult.NotConnected || terminal === RequestResult.NotFound)
        return false;
    }
    throw error;
  }
}

function channelSendSubmitResult(accepted: boolean): SubmitResult {
  return accepted ? SubmitResult.Ok : SubmitResult.NotConnected;
}

function controlSendKey(target: string, command: number): string {
  return `${command}:${target}`;
}

function routeConnectionId(generation: bigint): string {
  return `route:${generation}`;
}

/**
 * Relocation and bound-Session controls are service-wire records themselves,
 * not application NodeSend(16) envelopes. Keep this list closed: a bare
 * record outside the frozen control vocabulary remains a protocol error.
 */
const BARE_INFRASTRUCTURE_CONTROLS: ReadonlySet<number> = new Set<number>([
  ServiceWireCommand.actorLeft,
  ServiceWireCommand.relocationReady,
  ServiceWireCommand.relocationData,
  ServiceWireCommand.replyRelay,
  ServiceWireCommand.relocationCutover,
  ServiceWireCommand.relocationPrepare,
  ServiceWireCommand.sessionRelocationSeal,
  ServiceWireCommand.sessionRelocationSealed,
  ServiceWireCommand.sessionRelocationRoute,
  ServiceWireCommand.replyRelayAck,
  ServiceWireCommand.relocationState,
  ServiceWireCommand.relocationFailed
]);

function isBareInfrastructureControl(command: number): boolean {
  return BARE_INFRASTRUCTURE_CONTROLS.has(command);
}

function isApplicationEnvelopeCommand(command: number): boolean {
  return (
    command === ServiceWireCommand.nodeSend ||
    command === ServiceWireCommand.nodeRequest ||
    command === ServiceWireCommand.channelSend ||
    command === ServiceWireCommand.channelRequest
  );
}

function isAlreadyDisconnectedError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null || !('nativeErrno' in error)) {
    return false;
  }
  return (error as { readonly nativeErrno?: unknown }).nativeErrno === nativeErrnoValues.ENOENT;
}

function describeInvalidAdmissionDescriptor(
  descriptor: ServiceNodeDescriptor,
  expected: ServicePeerAdmissionExpectation | undefined,
  current: ServiceNodeDescriptor | undefined
): string {
  try {
    validateDescriptor(descriptor);
  } catch (error) {
    return `descriptor validation: ${error instanceof Error ? error.message : String(error)}`;
  }
  if (expected?.endpoint !== undefined && descriptor.advertisedEndpoint !== expected.endpoint) {
    return `advertisedEndpoint expected='${expected.endpoint}' actual='${descriptor.advertisedEndpoint}'`;
  }
  if (
    expected?.securityIdentity !== undefined &&
    descriptor.securityIdentity !== expected.securityIdentity
  ) {
    return `securityIdentity expected='${expected.securityIdentity}' actual='${descriptor.securityIdentity}'`;
  }
  if (
    expected?.lifecycleGeneration !== undefined &&
    descriptor.lifecycleGeneration !== expected.lifecycleGeneration
  ) {
    return `lifecycleGeneration expected=${expected.lifecycleGeneration} actual=${descriptor.lifecycleGeneration}`;
  }
  if (
    current !== undefined &&
    current.lifecycleGeneration === descriptor.lifecycleGeneration &&
    descriptor.descriptorRevision > current.descriptorRevision
  ) {
    const immutableField = immutableDescriptorMismatch(current, descriptor);
    if (immutableField !== undefined) return immutableField;
  }
  return 'self routing id or immutable descriptor field';
}

function immutableDescriptorMismatch(
  current: ServiceNodeDescriptor,
  descriptor: ServiceNodeDescriptor
): string | undefined {
  const fields: ReadonlyArray<keyof ServiceNodeDescriptor> = [
    'advertisedEndpoint',
    'securityIdentity',
    'applicationVersion',
    'objectRole',
    'activeCapacityLimit',
    'pendingCapacityLimit'
  ];
  for (const field of fields) {
    if (current[field] !== descriptor[field]) {
      return `${field} changed within lifecycle expected=${String(current[field])} actual=${String(descriptor[field])}`;
    }
  }
  if (
    JSON.stringify(current.protocolCapabilities) !== JSON.stringify(descriptor.protocolCapabilities)
  ) {
    return `protocolCapabilities changed within lifecycle expected=${JSON.stringify(current.protocolCapabilities)} actual=${JSON.stringify(descriptor.protocolCapabilities)}`;
  }
  if (
    JSON.stringify(current.channels.map((channel) => channel.name)) !==
    JSON.stringify(descriptor.channels.map((channel) => channel.name))
  ) {
    return 'channels changed within lifecycle';
  }
  return undefined;
}

function admissionReason(result: Exclude<PeerAdmissionResult, 'admitted' | 'notRequired'>): number {
  switch (result) {
    case 'meshMismatch':
      return RejectReason.REJECT_REASON_TOPOLOGY_MISMATCH;
    case 'staleDescriptor':
      return RejectReason.REJECT_REASON_DESCRIPTOR_REVISION_STALE;
    case 'invalidDescriptor':
      return RejectReason.REJECT_REASON_INVALID_DESCRIPTOR;
  }
}

function logicalReply(reply: NonNullable<ZLinkRawReceivedRecord['reply']>): typeof reply {
  return (fields) => {
    reply(
      encodeServiceWireFields(fields as readonly (Uint8Array | string | RecordPayloadWriter)[])
    );
  };
}

function replyFields(parts: readonly Buffer[]): readonly Buffer[] {
  const { head, payload } = decodeServiceWireEnvelope(parts);
  return [head, payload];
}

/**
 * The empty raw message that a peer ROUTER with the probe option sends when it connects
 * (Core ROUTER, `ZLINK_ROUTER_OPT_PROBE`). It carries no service record.
 */
function isConnectProbe(received: ZLinkRawReceivedRecord): boolean {
  return (
    received.requestSeq === undefined &&
    received.parts.length === 1 &&
    received.parts[0]!.byteLength === 0
  );
}
