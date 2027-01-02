import { statefulKindToWire } from '../../foundation/route-mesh-service-wire';
import { NODE_MAX_TIMER_DELAY_MS } from '../../execution/deadline-timer';
import type {
  ServiceActorRouteFence,
  ServiceSessionRelocationSeal
} from '../../foundation/service-stateful-wire-codec';
import type { MeshOperationSubmission } from '../mesh-completion-table';
import type { RequestRuntime } from '../../foundation/request-runtime';
import type { PendingOperation } from '../../foundation/operation-registry';
import { requestDurableService } from '../../foundation/durable-service-request';
import {
  RoutingIdMap,
  routingIdsEqual,
  routingIdKey,
  encodeRoutingIdStorageHex,
  toBackendRoutingId
} from '../../routing-id';
import {
  decodeStreamWireFrame,
  decodeStreamWireHeader,
  ZlinkStreamHeaderFlags
} from '@zlink-systems/stream-wire';
import { streamFrameWithActorSlot } from '../../streams/protocol';
import {
  RoutingId as BindingRoutingId,
  ConfigError,
  ConfigResult,
  Message,
  RequestResult,
  SubmitError,
  SubmitResult,
  type RequestResult as RequestResultValue,
  type StreamSocket,
  type SubmitResult as SubmitResultValue
} from '@zlink-systems/zlink';
import { randomBytes } from 'node:crypto';
import type { ZLinkMeshCompletionHandler } from '../mesh-completion-table';
import { setImmediate as yieldToIO } from 'node:timers/promises';
import {
  type RoutingId,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind
} from '../../../contracts';

import type { Message as FrameworkMessage } from '../../../contracts/Common/Message';
import { ZLinkConfigurationException } from '../../../contracts/Configuration/ConfigurationException';
import { buildAdvertisedEndpoint } from '../../../contracts/Configuration/EndpointNotation';
import { DEFAULT_ACTIVATION_CONCURRENCY_LIMIT } from '../../../contracts/Configuration/InternalDefaults';
import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../../contracts/Configuration/Registration';
import {
  isValidPositiveCapacity,
  isValidPublicWeight,
  ZLINK_DEFAULT_PUBLIC_WEIGHT,
  ZLINK_MAX_CAPACITY,
  ZLINK_MAX_PUBLIC_WEIGHT
} from '../../../contracts/Configuration/RegistrationBuilderPolicy';
import type { ApplicationJobQueuePort } from '../../application-jobs/contracts';
import type { ZLinkDispatchErrorReporter } from '../../channels/dispatch-error-reporter';
import { ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE } from '../../foundation/operation-identity';
import {
  OperationCancelledError,
  OperationTimeoutError
} from '../../foundation/operation-registry';
import {
  RawServiceMeshRuntime,
  RAW_MESH_RECEIVE_TIME_BUDGET_MS,
  type RawServiceObservedRequest,
  type RawServiceRequestObserver,
  type RawServiceRequestResult
} from '../../foundation/raw-service-mesh-runtime';
import type {
  ServiceMailboxClaim,
  ServiceMailboxDomain,
  ServiceMailboxRecord
} from '../../foundation/service-mailbox';
import {
  createServiceMetadata,
  type ServiceMetadataWire
} from '../../foundation/service-metadata-codec';
import {
  type MeshOperationId,
  type MeshPeerEntry,
  type MeshPublisher,
  type ReadyBatch,
  type ReadyRecord,
  type ReceiveBatch,
  type ReceiveRecord,
  type ServiceSpot,
  type StreamSessionActorAuthorityFence,
  type ServiceStreamSessionBinding,
  type StreamSessionService,
  MeshNodeRuntimeState,
  MeshPeerRuntimeState,
  OperationKind,
  ReadyDomain,
  ReadyOwnerKind,
  ReceiveKind,
  StreamSessionRuntimeState
} from '../../foundation/service-runtime-contracts';

import { serviceSessionBindingIngressPortIfRegistered } from '../../foundation/service-session-binding-ingress-port';
import type {
  ServiceActorRef,
  ServiceSessionBinding,
  ServiceSpotState
} from '../../foundation/service-stateful-registry';
import {
  ServiceStatefulRuntime,
  statefulMailboxData,
  type ServiceAsyncInstanceActivationAuthority,
  type ServiceInstanceApplicationLifecycle,
  type ServiceSessionOwnerDescriptors,
  type ServiceSpotMessageFollowSeal,
  type ServiceStatefulMailboxData,
  type ServiceStatefulPendingOperation,
  type ServiceStatefulResult,
  type SessionBindingActivation,
  type ServiceUserSpotOperationHandler,
  type ServiceUserSpotOperationResult
} from '../../foundation/service-stateful-runtime';
import type {
  ServiceActorCreateRecord,
  ServiceDirectSpotRouteFence,
  ServiceInstanceColdActivationTarget,
  ServiceInstanceRouteFence,
  ServiceRetiredBoundSessionRouteFence,
  ServiceSpotRouteFence,
  ServiceUserSpotCloseRecord,
  ServiceUserSpotCreateRecord
} from '../../foundation/service-stateful-wire-codec';
import type {
  ServiceChannelDescriptor,
  ServiceNodeDescriptor,
  ServiceStatefulCapability
} from '../../foundation/service-topology-registry';
import { compareServiceWireText } from '../../foundation/service-wire-binary-primitives';
import {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand,
  ServiceWireFrameworkErrorCode
} from '../../foundation/service-wire-constants';
import {
  decodeMultipartParts,
  borrowPackedMultipartApplicationFrame,
  packedMultipartWriter,
  prepareMultipartPayload,
  encodeMultipartPayload,
  ServiceWireProtocolError,
  type ServiceApplicationPayload
} from '../../foundation/service-wire-m6a-codec';
import { submitToRequestResult } from '../../messaging/submission-result';
import { internalFrameworkWireReply } from '../../framework-errors-internal';
import type {
  ZLinkBackendActorRef,
  ZLinkBackendMeshNode,
  ZLinkBackendObjectPlacement,
  ZLinkBackendRouteMeshPeerVisitor
} from '../contracts';
import type { ZLinkRawBindingPort } from '../raw-binding-port';
import { ZLinkBufferMessage } from '../runtime-message';
import {
  isZLinkBackendResultError,
  ZLinkBackendResultError,
  type ZLinkBackendMessageLike as MessageLike
} from '../runtime-values';
import { translateBindingResultError, toNativeRoutingId } from './node-backend-adapter-support';
import { disconnectSocketPeer } from './node-socket-backend-adapter';
const DEFAULT_NATIVE_ACTIVE_CAPACITY = 10_000;
const UNSTARTED_DIAGNOSTIC_ENDPOINT = 'inproc://not-started';

const MULTIPART_PACKET_NAME = SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME;
const MULTIPART_CONTENT_TYPE = SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE;
const MAX_DRAIN_RECORDS = 64;
/** The longest single timer delay Node accepts. */
// Spec 08 §4.2 bounds the combined turn. Raw gets one equal share; stateful
// can use the remaining turn, including time the raw registry did not consume.
const MESH_BACKEND_RAW_MAINTENANCE_SHARE = 1 / 2;
/**
 * Conservative Actor Join admission cap for relocation state chunks (spec 15
 * §4.2): a stable lower bound safe on any deployment, never lowered on
 * recompute. Matches the source's own conservative chunk floor.
 */
const ACTOR_JOIN_ADVERTISED_RECEIVE_CHUNK_LIMIT_BYTES = 32 * 1024;

/**
 * M6A MeshNode backend. Stateful Spot/Actor entry points stay explicit until
 * their owning M6B runtime is connected; topology and node/channel dispatch do
 * not depend on those entry points.
 */
export class ZLinkNodeRawMeshBackend implements ZLinkBackendMeshNode {
  readonly nativeInstance = this;
  readonly acceptsPackedChannelFrames = true as const;

  private readonly channels = new Map<string, number>();
  private readonly peerIntents = new Map<
    bigint,
    {
      readonly endpoint: string;
      readonly nodeRoutingId?: string;
      readonly lifecycleGeneration?: bigint;
      readonly securityIdentity?: string;
    }
  >();
  private completionHandler?: ZLinkMeshCompletionHandler;
  readonly routingId: string;
  private readonly lifecycleGeneration: bigint;
  private bindEndpoint?: string;
  private advertiseHost?: string;
  runtime?: RawServiceMeshRuntime;
  private stateful?: ServiceStatefulRuntime;
  private readyHandler?: (domains: number) => number;
  private maintenanceTimer?: NodeJS.Timeout;
  private maintenanceDueMs = Number.POSITIVE_INFINITY;
  private pumpTask?: Promise<void>;
  private readable = 0;
  private readonly onReadable = (
    receiveReady: boolean,
    routeReady: boolean,
    connectReady: boolean
  ): void => {
    if (receiveReady) this.readable |= 1;
    if (routeReady) this.readable |= 2;
    if (connectReady) this.readable |= 4;
    this.pump();
  };
  private readonly onMaintenance = (): void => {
    this.maintenanceTimer = undefined;
    this.maintenanceDueMs = Number.POSITIVE_INFINITY;
    if (this.closed) return;
    const nowMs = performance.now();
    const turnDeadlineMs = nowMs + RAW_MESH_RECEIVE_TIME_BUDGET_MS;
    this.runtime?.expireOperations(
      nowMs,
      nowMs + RAW_MESH_RECEIVE_TIME_BUDGET_MS * MESH_BACKEND_RAW_MAINTENANCE_SHARE
    );
    this.stateful?.expireOperations(nowMs, turnDeadlineMs);
    this.scheduleMaintenance();
    this.pump();
  };
  private readonly onPendingOperationsChanged = (): void => this.scheduleMaintenance();
  private nextPeerIntent = 1n;
  private closed = false;
  private objectRole: ServiceNodeDescriptor['objectRole'] = 'none';
  private placementWeight = ZLINK_DEFAULT_PUBLIC_WEIGHT;
  private activeCapacityLimit: number = DEFAULT_NATIVE_ACTIVE_CAPACITY;
  private pendingCapacityLimit: number = DEFAULT_ACTIVATION_CONCURRENCY_LIMIT;
  private statefulCapabilities: readonly ServiceStatefulCapability[] = [];
  private spotTypes: readonly string[] = [];
  private maintenanceWave?: string;
  private mailboxRecordDropped?: (record: {
    readonly kind: 'spot_multicast' | 'actor_control' | 'actor_binding';
    readonly owner: string;
  }) => void;
  private protocolError?: (record: {
    readonly sourceNodeRid: string;
    readonly request: boolean;
    readonly replied: boolean;
    readonly command?: number;
  }) => void;
  private messageFollowHandler?: (
    record: import('../../foundation/service-stateful-wire-codec').ServiceMessageFollowRecord
  ) => void;
  private dispatchErrors?: ZLinkDispatchErrorReporter;
  private defaultRequestTimeoutMs?: number;
  private requestSourceAcceptance?: import('../contracts').ZLinkBackendRequestSourceAcceptance;
  private sessionOwnerDescriptors?: ServiceSessionOwnerDescriptors;
  private readonly peerDisconnectedHandlers = new Set<
    (nodeRoutingId: string, endpoint: string | undefined, lifecycleGeneration: bigint) => void
  >();
  private liveDiscoveryPeers?: ReadonlySet<string>;
  private readonly manualPeerRids = new Set<string>();
  private readonly monitoringStateChangedListeners = new Set<() => void>();
  constructor(
    private readonly meshName: string,
    routingId: string | undefined,
    private readonly bindingPort: ZLinkRawBindingPort,
    private readonly applicationJobQueue?: ApplicationJobQueuePort,
    private readonly applicationJobReceiveFlowFailureSink?: (error: unknown) => void,
    private readonly peerAdmissionSealed?: () => boolean,
    private readonly infrastructureTaskRunner?: import('../../spots/spot-actor-join-dispatch').ZLinkDetachedTaskRunner,
    runtimeDependencies?: {
      readonly raw?: RawServiceMeshRuntime;
      readonly stateful?: ServiceStatefulRuntime;
    },
    private readonly diagnosticLease?: import('../../diagnostics/message-flow-delivery').ZLinkTelemetryLease,
    private readonly entrySpotId?: string,
    private readonly preSubmitAbortSignal?: AbortSignal,
    private readonly applicationPreSubmitAbortSignal?: AbortSignal
  ) {
    if (meshName.length === 0) throw new TypeError('MeshName must be non-empty.');
    if (routingId === undefined) {
      throw new TypeError('M6A raw MeshNode requires a routing id.');
    }
    const normalizedRoutingId = toBackendRoutingId(routingId);
    if (typeof normalizedRoutingId === 'string' && normalizedRoutingId.length === 0) {
      throw new TypeError('M6A raw MeshNode requires a routing id.');
    }
    this.routingId = normalizedRoutingId;
    this.lifecycleGeneration = createLifecycleGeneration();
    this.runtime = runtimeDependencies?.raw;
    this.stateful = runtimeDependencies?.stateful;
  }

  configureObjectPlacement(options: {
    readonly role: ServiceNodeDescriptor['objectRole'];
    readonly placementWeight: number;
    readonly activeCapacityLimit: number;
    readonly pendingCapacityLimit: number;
    readonly statefulCapabilities: readonly ServiceStatefulCapability[];
    readonly spotTypes: readonly string[];
    readonly maintenanceWave?: string;
  }): void {
    this.requireNotStarted();
    this.objectRole = options.role;
    this.placementWeight = requirePublicWeight(options.placementWeight, 'placementWeight');
    this.activeCapacityLimit = requirePositivePlacementValue(
      options.activeCapacityLimit,
      'activeCapacityLimit'
    );
    this.pendingCapacityLimit = requirePositivePlacementValue(
      options.pendingCapacityLimit,
      'pendingCapacityLimit'
    );
    const capabilities = new Map<string, ServiceStatefulCapability>();
    for (const { objectKind, stableType, policy } of options.statefulCapabilities) {
      const key = `${objectKind}:${stableType}:${policy}`;
      capabilities.set(key, { objectKind, stableType, policy });
    }
    this.statefulCapabilities = [...capabilities.values()].sort((left, right) => {
      const kindOrder = statefulKindToWire[left.objectKind] - statefulKindToWire[right.objectKind];
      return kindOrder === 0
        ? compareServiceWireText(left.stableType, right.stableType)
        : kindOrder;
    });
    this.spotTypes = [...new Set(options.spotTypes)].sort(compareServiceWireText);
    this.maintenanceWave = options.maintenanceWave;
  }

  setMailboxRecordDroppedHandler(
    handler: (record: {
      readonly kind: 'spot_multicast' | 'actor_control' | 'actor_binding';
      readonly owner: string;
    }) => void
  ): void {
    this.mailboxRecordDropped = handler;
    this.stateful?.setMailboxDropHandler(handler);
  }

  setDispatchErrorReporter(reporter: ZLinkDispatchErrorReporter): void {
    this.dispatchErrors = reporter;
    this.stateful?.setDispatchErrorReporter(reporter, this.meshName);
  }

  setDefaultRequestTimeoutMs(timeoutMs: number): void {
    this.defaultRequestTimeoutMs = timeoutMs;
    this.stateful?.setDefaultRequestTimeoutMs(timeoutMs);
  }

  setSessionOwnerDescriptors(source: ServiceSessionOwnerDescriptors): void {
    this.sessionOwnerDescriptors = source;
    this.stateful?.setSessionOwnerDescriptors(source);
  }

  refreshSessionOwnerLeases(
    ...args: Parameters<ServiceStatefulRuntime['refreshSessionOwnerLeases']>
  ): void {
    this.stateful?.refreshSessionOwnerLeases(...args);
  }

  setProtocolErrorHandler(
    handler: (record: {
      readonly sourceNodeRid: string;
      readonly request: boolean;
      readonly replied: boolean;
      readonly command?: number;
    }) => void
  ): void {
    this.protocolError = handler;
  }

  onPeerDisconnected(
    handler: (
      nodeRoutingId: string,
      endpoint: string | undefined,
      lifecycleGeneration: bigint
    ) => void
  ): void {
    this.peerDisconnectedHandlers.add(handler);
  }

  selectObjectPlacement(
    stableType: string,
    excluded?: (rid: string, generation: bigint) => boolean
  ): ZLinkBackendObjectPlacement {
    const runtime = this.requireRuntime();
    const localNodeRid = runtime.topology.localDescriptor().nodeRoutingId;
    const { status, descriptor } = runtime.topology.selectObjectPlacementWithStatus(
      stableType,
      (candidate) =>
        excluded?.(candidate.nodeRoutingId, candidate.lifecycleGeneration) !== true &&
        (routingIdsEqual(candidate.nodeRoutingId, localNodeRid) ||
          runtime.isPeerRouteReady(candidate.nodeRoutingId))
    );
    if (status !== 'available') return { kind: status };
    return descriptor === undefined
      ? { kind: 'unavailable' }
      : {
          kind: 'selected',
          target: {
            targetNodeRid: descriptor.nodeRoutingId,
            targetNodeGeneration: descriptor.lifecycleGeneration,
            descriptorVersion: descriptor.descriptorRevision.toString()
          }
        };
  }

  instanceSpotPlacementTypes(): readonly string[] {
    return this.requireRuntime().topology.instanceSpotPlacementTypes();
  }

  async sendToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    parts: MessageLike | readonly MessageLike[],
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>
  ): Promise<SubmitResult> {
    const result = await this.requireStateful().sendToMissingInstanceSpot(
      target,
      prepareMultipartApplicationFrame(parts),
      deadlineUnixMs,
      sourceSpotId,
      metadata === undefined ? undefined : createServiceMetadata(metadata)
    );
    return result as SubmitResult;
  }

  requestToMissingInstanceSpot(
    target: ServiceInstanceColdActivationTarget,
    parts: MessageLike | readonly MessageLike[],
    deadlineUnixMs: bigint,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>
  ): MeshOperationId {
    return this.observeStatefulRequest(OperationKind.InstanceSpotRequest, requestOperation, () =>
      this.requireStateful().requestToMissingInstanceSpotFrame(
        target,
        encodeMultipartApplicationFrame(parts),
        deadlineUnixMs,
        sourceSpotId,
        metadata === undefined ? undefined : createServiceMetadata(metadata),
        onAdmitted,
        requestOperation
      )
    );
  }

  setRoutingId(routingId: unknown): void {
    if (!routingIdsEqual(toBackendRoutingId(routingId), this.routingId)) {
      throw new Error('MeshNode routing id is immutable after construction.');
    }
  }

  setBind(endpoint: string): void {
    this.requireNotStarted();
    if (endpoint.length === 0) throw new TypeError('MeshNode bind endpoint must be non-empty.');
    this.bindEndpoint = endpoint;
  }

  setAdvertiseHost(host: string): void {
    this.requireNotStarted();
    if (host.length === 0) throw new TypeError('MeshNode advertise host must be non-empty.');
    this.advertiseHost = host;
  }

  private requests?: RequestRuntime;
  private storeContacts?: import('../../locations/mesh-store-contacts').ZLinkMeshStoreContacts;

  attachStoreContacts(
    contacts?: import('../../locations/mesh-store-contacts').ZLinkMeshStoreContacts
  ): void {
    this.storeContacts = contacts;
    this.runtime?.attachStoreContacts(contacts);
  }

  renewConfirmationProbes(nowMs?: number): void {
    this.runtime?.renewConfirmationProbes(nowMs);
  }

  setRequestRuntime(requests: RequestRuntime): void {
    this.requireNotStarted();
    this.requests = requests;
  }

  setTargetCandidateEligibility(
    eligible: (nodeRoutingId: string, generation: bigint) => boolean
  ): void {
    this.runtime?.setTargetCandidateEligibility(eligible);
  }

  refreshTargetCandidates(): void {
    this.runtime?.refreshTargetCandidates();
  }

  start(serviceState: 'preparing' | 'serving' = 'serving'): void {
    if (this.runtime !== undefined) return;
    if (this.closed) throw new Error('MeshNode is closed.');
    if (this.bindEndpoint === undefined)
      throw new Error('MeshNode bind endpoint is not configured.');
    const descriptor = { ...this.createDescriptor(), state: serviceState };
    const runtime = new RawServiceMeshRuntime({
      diagnosticLease: this.diagnosticLease,
      requests: this.requests,
      onPendingOperationsChanged: this.onPendingOperationsChanged,
      descriptor,
      resolveAdvertisedEndpoint: (boundEndpoint) => this.resolveAdvertisedEndpoint(boundEndpoint),
      bindingPort: this.bindingPort,
      applicationJobQueue: this.requireApplicationJobQueue(),
      onReceiveReady: () => this.onReadable(true, false, false),
      infrastructureTaskRunner: this.infrastructureTaskRunner,
      peerAdmissionSealed: this.peerAdmissionSealed,
      preSubmitAbortSignal: this.preSubmitAbortSignal,
      applicationPreSubmitAbortSignal: this.applicationPreSubmitAbortSignal,
      onReceiveFlowConfigFailure: this.applicationJobReceiveFlowFailureSink,
      onMailboxReady: (domain) =>
        this.readyHandler?.(
          domain === 'application' ? ReadyDomain.Application : ReadyDomain.Infrastructure
        ),
      onProtocolError: (record) =>
        this.protocolError?.({
          sourceNodeRid: record.sourceRoutingId,
          request: record.request,
          replied: record.replied,
          ...(record.command === undefined ? {} : { command: record.command })
        }),
      onPeerNotRequired: (nodeRoutingId, endpoint) => {
        for (const [intent, peer] of this.peerIntents) {
          if (
            (peer.nodeRoutingId === undefined ||
              routingIdsEqual(peer.nodeRoutingId, nodeRoutingId)) &&
            peer.endpoint === endpoint
          ) {
            this.peerIntents.delete(intent);
          }
        }
      },
      onPeerDisconnected: (nodeRoutingId, endpoint, lifecycleGeneration) => {
        this.stateful?.sessionOrder.disconnected(nodeRoutingId);
        for (const handler of this.peerDisconnectedHandlers) {
          handler(nodeRoutingId, endpoint, lifecycleGeneration);
        }
      }
    });
    if (this.storeContacts !== undefined) {
      runtime.attachStoreContacts(this.storeContacts);
    }
    runtime.start();
    this.stateful = new ServiceStatefulRuntime(
      runtime,
      descriptor.nodeRoutingId,
      descriptor.lifecycleGeneration,
      this.onPendingOperationsChanged,
      this.requests,
      this.entrySpotId
    );
    if (this.dispatchErrors !== undefined) {
      this.stateful.setDispatchErrorReporter(this.dispatchErrors, this.meshName);
    }
    if (this.defaultRequestTimeoutMs !== undefined) {
      this.stateful.setDefaultRequestTimeoutMs(this.defaultRequestTimeoutMs);
    }
    if (this.sessionOwnerDescriptors !== undefined) {
      this.stateful.setSessionOwnerDescriptors(this.sessionOwnerDescriptors);
    }
    if (this.mailboxRecordDropped !== undefined) {
      this.stateful.setMailboxDropHandler(this.mailboxRecordDropped);
    }
    this.stateful.setMessageFollowHandler((record) => this.messageFollowHandler?.(record));
    if (this.requestSourceAcceptance !== undefined) {
      this.stateful.setRequestSourceAcceptance(this.requestSourceAcceptance);
    }
    this.runtime = runtime;
    try {
      runtime.setReadableHandler(this.onReadable);
    } catch (error) {
      void this.close().catch((failure) => runtime.reportInfrastructureFailure(failure));
      throw error;
    }
    this.scheduleMaintenance();
  }

  setMessageFollowHandler(
    handler: (
      record: import('../../foundation/service-stateful-wire-codec').ServiceMessageFollowRecord
    ) => void
  ): void {
    this.messageFollowHandler = handler;
  }

  async sendMessageFollowNotification(
    targetNodeRid: string,
    record: Omit<
      import('../../foundation/service-stateful-wire-codec').ServiceMessageFollowRecord,
      'kind'
    >
  ): Promise<boolean> {
    return await this.requireStateful().sendMessageFollowNotification(targetNodeRid, record);
  }

  async shutdown(_timeoutMs: number, computeLingerMs?: () => number): Promise<RequestResultValue> {
    await this.close(computeLingerMs);
    return RequestResult.Ok;
  }

  cancelPendingOperations(reason: unknown): void {
    this.stateful?.cancelPendingOperations(reason);
    this.runtime?.cancelPendingOperations(reason);
  }

  async publishDraining(): Promise<void> {
    for (const name of this.channels.keys()) this.channels.set(name, 0);
    await this.requireRuntime().updateLocalDescriptor({ state: 'draining' });
  }

  async markServiceReady(): Promise<void> {
    const runtime = this.requireRuntime();
    if (runtime.topology.localDescriptor().state === 'serving') return;
    await runtime.updateLocalDescriptor({ state: 'serving' });
  }

  setLingerMs(lingerMs: number): void {
    this.runtime?.setLingerMs(lingerMs);
  }

  async close(computeLingerMs?: () => number): Promise<void> {
    this.closed = true;
    if (this.maintenanceTimer !== undefined) clearTimeout(this.maintenanceTimer);
    this.maintenanceTimer = undefined;
    if (this.pumpTask !== undefined) await this.pumpTask;
    this.stateful?.close();
    this.stateful = undefined;
    const runtime = this.runtime;
    if (runtime !== undefined) {
      const rawLingerMs = computeLingerMs === undefined ? 0 : computeLingerMs();
      const lingerMs =
        !Number.isFinite(rawLingerMs) || rawLingerMs < 1 ? 0 : Math.floor(rawLingerMs);
      runtime.setLingerMs(lingerMs);
      runtime.close();
      this.runtime = undefined;
    }
  }

  addChannelName(name: string): void {
    this.requireNotStarted();
    if (name.length === 0) throw new TypeError('ChannelName must be non-empty.');
    this.channels.set(name, this.channels.get(name) ?? 100);
  }

  async setChannelWeight(name: string, weight: number): Promise<void> {
    if (!this.channels.has(name)) throw new Error(`Channel '${name}' is not registered.`);
    const validated = requirePublicWeight(weight, 'Channel weight');
    if (this.channels.get(name) === validated) return;
    this.channels.set(name, validated);
    if (this.runtime !== undefined) {
      await this.runtime.updateLocalDescriptor({
        channelName: name,
        channelWeight: validated
      });
    }
  }

  async setPlacementWeight(weight: number): Promise<void> {
    const validated = requirePublicWeight(weight, 'Placement weight');
    if (this.placementWeight === validated) return;
    this.placementWeight = validated;
    if (this.runtime !== undefined) {
      await this.runtime.updateLocalDescriptor({ placementWeight: validated });
    }
  }

  async connectPeer(options: {
    readonly endpoint: string;
    readonly expectedRid?: unknown;
    readonly expectedSecurityIdentity?: string;
    readonly expectedLifecycleGeneration?: bigint;
  }): Promise<bigint> {
    const runtime = this.requireRuntime();
    const nodeRoutingId =
      options.expectedRid === undefined ? undefined : toBackendRoutingId(options.expectedRid);
    const securityIdentity =
      options.expectedSecurityIdentity ?? runtime.topology.localDescriptor().securityIdentity;
    for (const [id, existing] of this.peerIntents) {
      if (existing.endpoint !== options.endpoint) continue;
      if (
        routingIdsEqual(existing.nodeRoutingId, nodeRoutingId) &&
        existing.securityIdentity === securityIdentity &&
        existing.lifecycleGeneration === options.expectedLifecycleGeneration
      ) {
        return id;
      }
      this.removePeerConnection(id);
    }
    if (nodeRoutingId === undefined) {
      runtime.connectPeerEndpoint(options.endpoint);
    } else {
      runtime.connectPeerByRoutingId(
        options.endpoint,
        nodeRoutingId,
        securityIdentity,
        options.expectedLifecycleGeneration
      );
    }
    const intent = this.nextPeerIntent++;
    this.peerIntents.set(intent, {
      endpoint: options.endpoint,
      securityIdentity,
      ...(nodeRoutingId === undefined
        ? {}
        : {
            nodeRoutingId,
            lifecycleGeneration: options.expectedLifecycleGeneration
          })
    });
    return intent;
  }

  setRequestSourceAcceptance(
    acceptance: import('../contracts').ZLinkBackendRequestSourceAcceptance
  ): void {
    this.requestSourceAcceptance = acceptance;
    this.stateful?.setRequestSourceAcceptance(acceptance);
  }

  forgetPeer(nodeRoutingId: string, lifecycleGeneration: bigint): void {
    const runtime = this.requireRuntime();
    const endpoint = runtime.observePeerRoute(nodeRoutingId, lifecycleGeneration).endpoint;
    if (this.hasPeerConnectionIntent(nodeRoutingId, endpoint)) {
      runtime.setPeerLocation(nodeRoutingId, undefined);
      return;
    }
    runtime.forgetPeerExpectation(nodeRoutingId, lifecycleGeneration);
  }

  expectPeer(peer: {
    readonly nodeRoutingId: string;
    readonly endpoint: string;
    readonly securityIdentity?: string;
    readonly lifecycleGeneration: bigint;
    readonly hostDraining?: boolean;
  }): void {
    const runtime = this.requireRuntime();
    runtime.expectPeerByRoutingId(
      peer.endpoint,
      peer.nodeRoutingId,
      peer.securityIdentity,
      peer.lifecycleGeneration
    );
    runtime.setPeerLocation(peer.nodeRoutingId, {
      lifecycleGeneration: peer.lifecycleGeneration,
      hostDraining: peer.hostDraining === true
    });
    this.scheduleMaintenance();
  }

  removePeerConnection(intentId: bigint): void {
    const intent = this.peerIntents.get(intentId);
    if (intent === undefined) return;
    this.runtime?.disconnectPeerEndpoint(
      intent.endpoint,
      intent.nodeRoutingId,
      intent.lifecycleGeneration
    );
    this.peerIntents.delete(intentId);
  }

  disconnectPeer(peerRid: unknown, lifecycleGeneration: bigint): void {
    const nodeRoutingId = toBackendRoutingId(peerRid);
    const runtime = this.runtime;
    const admitted = runtime?.topology.peer(nodeRoutingId);
    if (admitted !== undefined && admitted.descriptor.lifecycleGeneration !== lifecycleGeneration) {
      return;
    }
    const admittedEndpoint = admitted?.descriptor.advertisedEndpoint;
    const found = [...this.peerIntents.entries()].find(
      ([, intent]) =>
        (routingIdsEqual(intent.nodeRoutingId, nodeRoutingId) &&
          (intent.lifecycleGeneration === undefined ||
            intent.lifecycleGeneration === lifecycleGeneration)) ||
        (intent.nodeRoutingId === undefined &&
          admittedEndpoint !== undefined &&
          intent.endpoint === admittedEndpoint)
    );
    if (found === undefined) {
      if (admitted === undefined) {
        runtime?.retireEndedAdmission(nodeRoutingId, lifecycleGeneration);
      } else {
        runtime?.disconnectPeer(
          admitted.descriptor.advertisedEndpoint,
          nodeRoutingId,
          lifecycleGeneration
        );
      }
      return;
    }
    this.removePeerConnection(found[0]);
  }

  replaceDiscoveredNotRequiredPeers(
    peers: readonly {
      readonly nodeRoutingId: string;
      readonly lifecycleGeneration: bigint;
      readonly descriptorRevision: bigint;
      readonly endpoint: string;
    }[]
  ): void {
    const local = this.requireRuntime().topology.localDescriptor();
    this.requireRuntime().replaceDiscoveredNotRequired(
      peers.map((peer) => ({
        ...local,
        nodeRoutingId: peer.nodeRoutingId,
        lifecycleGeneration: peer.lifecycleGeneration,
        descriptorRevision: peer.descriptorRevision,
        advertisedEndpoint: peer.endpoint,
        channels: [],
        objectRole: 'client'
      }))
    );
  }

  isObjectClientNodeDirectTarget(targetRid: unknown): boolean {
    return this.requireRuntime().isObjectClientNodeDirectTarget(toBackendRoutingId(targetRid));
  }

  waitForPeerRoute(
    targetRid: unknown,
    lifecycleGeneration: bigint,
    deadlineUnixMs: bigint,
    signal?: AbortSignal
  ): Promise<void> {
    return this.requireRuntime().waitForPeerRoute(
      toBackendRoutingId(targetRid),
      lifecycleGeneration,
      deadlineUnixMs,
      signal
    );
  }

  observePeerRoute(targetRid: unknown) {
    return this.requireRuntime().observePeerRoute(toBackendRoutingId(targetRid));
  }

  hasPeerRouteOrConnectionIntent(targetRid: unknown, endpoint: string): boolean {
    const rid = toBackendRoutingId(targetRid);
    return (
      this.requireRuntime().hasSelectedPeerRoute(rid) || this.hasPeerConnectionIntent(rid, endpoint)
    );
  }

  private hasPeerConnectionIntent(rid: string, endpoint: string | undefined): boolean {
    for (const intent of this.peerIntents.values()) {
      if (
        routingIdsEqual(intent.nodeRoutingId, rid) ||
        (intent.nodeRoutingId === undefined && intent.endpoint === endpoint)
      )
        return true;
    }
    return false;
  }

  isPeerRouteReady(targetRid: unknown, lifecycleGeneration?: bigint): boolean {
    return this.requireRuntime().isPeerRouteReady(
      toBackendRoutingId(targetRid),
      lifecycleGeneration
    );
  }

  retainsPeerAdmission(targetRid: unknown, lifecycleGeneration?: bigint): boolean {
    return this.requireRuntime().retainsPeerAdmission(String(targetRid), lifecycleGeneration);
  }

  retireEndedAdmission(targetRid: unknown, lifecycleGeneration?: bigint): void {
    this.runtime?.retireEndedAdmission(String(targetRid), lifecycleGeneration);
  }

  sendToNode(
    targetRid: unknown,
    parts: MessageLike | readonly MessageLike[]
  ): SubmitResultValue | Promise<SubmitResultValue> {
    const submitted = this.requireRuntime().sendToNode(
      toBackendRoutingId(targetRid),
      prepareMultipartApplicationFrame(parts)
    );
    return submitted instanceof Promise
      ? submitted.then(nodeSendResult)
      : nodeSendResult(submitted);
  }

  sendInfrastructureControl(
    targetRid: unknown,
    record: Uint8Array | readonly Uint8Array[]
  ): Promise<SubmitResultValue> {
    return this.sendInfrastructureControlFrames(
      targetRid,
      Array.isArray(record) ? record : [record]
    );
  }

  async sendInfrastructureControlFrames(
    targetRid: unknown,
    frames: readonly Uint8Array[]
  ): Promise<SubmitResultValue> {
    const runtime = this.requireRuntime();
    const sourceRoutingId = runtime.topology.localDescriptor().nodeRoutingId;
    const parts = frames.map((frame) => Buffer.from(frame));
    const target = toBackendRoutingId(targetRid);
    const accepted = routingIdsEqual(target, sourceRoutingId)
      ? runtime.receiveLocalInfrastructureControl(parts)
      : await runtime.sendService(target, parts);
    return accepted ? SubmitResult.Ok : SubmitResult.NotConnected;
  }

  async requestInfrastructureControlFrames(
    targetRid: unknown,
    frames: readonly Uint8Array[],
    options?: {
      readonly timeoutMs?: number;
      readonly targetNodeGeneration?: bigint;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly signal?: AbortSignal;
      readonly onSubmitted?: (signal: AbortSignal) => Promise<void>;
    }
  ): Promise<readonly Uint8Array[]> {
    const runtime = this.requireRuntime();
    const timeoutMs = options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    const pending =
      options?.requestOperation ?? runtime.beginInfrastructureRequest(timeoutMs, options?.signal);
    if (options?.requestOperation !== undefined) {
      return requestDurableService(
        runtime,
        toBackendRoutingId(targetRid),
        frames,
        pending,
        'relocation control',
        options.signal,
        options.onSubmitted,
        undefined,
        options.targetNodeGeneration
      );
    }
    const completed = (reply: readonly Buffer[]) => {
      pending.complete(reply);
    };
    const failed = (error: unknown) => {
      pending.fail(error);
    };
    void requestDurableService(
      runtime,
      toBackendRoutingId(targetRid),
      frames,
      pending,
      'relocation control',
      options?.signal,
      options?.onSubmitted,
      undefined,
      options?.targetNodeGeneration
    ).then(completed, failed);
    return pending.promise as Promise<readonly Uint8Array[]>;
  }

  requestToNode(
    targetRid: unknown,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
    },
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    const pending = this.requireRuntime().requestToNode(
      toBackendRoutingId(targetRid),
      prepareMultipartApplicationFrame(parts),
      options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      options?.onAdmitted,
      this.requestObserverFor(completion),
      OperationKind.NodeRequest,
      options?.requestOperation
    );
    return this.observedOperation(pending, OperationKind.NodeRequest);
  }

  sendToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[]
  ): Promise<SubmitResultValue> {
    try {
      return Promise.resolve(
        this.requireRuntime().sendToChannel(channelName, prepareMultipartApplicationFrame(parts))
      );
    } catch (error) {
      return Promise.reject(error);
    }
  }

  requestToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
    },
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    const pending = this.requireRuntime().requestToChannel(
      channelName,
      prepareMultipartApplicationFrame(parts),
      options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      options?.onAdmitted,
      this.requestObserverFor(completion),
      OperationKind.ChannelRequest,
      options?.requestOperation
    );
    return this.observedOperation(pending, OperationKind.ChannelRequest);
  }

  status() {
    const descriptor = this.runtime?.topology.localDescriptor() ?? this.createDescriptor();
    const peers = (this.runtime?.topology.peers() ?? []).filter(
      (peer) => this.runtime?.isPeerRouteReady(peer.descriptor.nodeRoutingId) === true
    );
    return {
      state: stateCode(descriptor.state),
      routingId: descriptor.nodeRoutingId as RoutingId,
      meshName: descriptor.meshName,
      localEndpoint: descriptor.advertisedEndpoint,
      lifecycleGeneration: descriptor.lifecycleGeneration,
      descriptorRevision: descriptor.descriptorRevision,
      channelCount: descriptor.channels.length,
      configuredPeerCount: this.peerIntents.size,
      admittedPeerCount: peers.length,
      drainingPeerCount: peers.filter((peer) => peer.descriptor.state === 'draining').length,
      pendingApplicationMessages: BigInt(this.runtime?.mailbox.pendingMessages('application') ?? 0),
      pendingInfrastructureMessages: BigInt(
        this.runtime?.mailbox.pendingMessages('infrastructure') ?? 0
      ),
      pendingBytes: BigInt(
        (this.runtime?.mailbox.pendingBytes('application') ?? 0) +
          (this.runtime?.mailbox.pendingBytes('infrastructure') ?? 0)
      ),
      lastError: 0,
      lastChangedMs: BigInt(Math.trunc(performance.now()))
    };
  }

  routeMeshState(): MeshNodeRuntimeState {
    return stateCode(this.runtime?.topology.localState() ?? 'preparing');
  }

  markManualPeerRoutingId(nodeRoutingId: string): void {
    this.manualPeerRids.add(routingIdKey(nodeRoutingId));
  }

  onMonitoringStateChanged(listener: () => void): () => void {
    this.monitoringStateChangedListeners.add(listener);
    return () => {
      this.monitoringStateChangedListeners.delete(listener);
    };
  }

  updateLiveDiscoveryPeers(liveNodeRids: ReadonlySet<string>): void {
    if (
      this.liveDiscoveryPeers !== undefined &&
      this.liveDiscoveryPeers.size === liveNodeRids.size &&
      [...liveNodeRids].every((rid) => this.liveDiscoveryPeers!.has(routingIdKey(rid)))
    ) {
      return;
    }
    this.liveDiscoveryPeers = new Set([...liveNodeRids].map(routingIdKey));
    for (const listener of [...this.monitoringStateChangedListeners]) {
      listener();
    }
  }

  private shouldIncludeMonitoredPeer(rid: string, source: RouteMeshPeerSource): boolean {
    if (
      source === RouteMeshPeerSource.Admitted ||
      this.liveDiscoveryPeers === undefined ||
      this.manualPeerRids.has(routingIdKey(rid))
    ) {
      return true;
    }
    return this.liveDiscoveryPeers.has(routingIdKey(rid));
  }

  peers(): MeshPeerEntry[] {
    return this.sortedPeerEntries(false);
  }

  private sortedPeerEntries(monitored: boolean): MeshPeerEntry[] {
    const rows: { entry: MeshPeerEntry; source: RouteMeshPeerSource }[] = [];
    const firstIntent = this.peerIntentLookup();
    const add: RouteMeshPeerRowVisitor = (rid, source, descriptor, intentId, endpoint) => {
      const known = descriptor ?? this.runtime?.topology.knownDescriptor(rid);
      const entry: MeshPeerEntry = {
        connectionIntentId:
          source === RouteMeshPeerSource.Disconnected ? intentId : firstIntent(rid, endpoint),
        source: 1,
        state: this.routeMeshPeerState(rid, source, descriptor),
        routingId: rid as RoutingId,
        lifecycleGeneration: known?.lifecycleGeneration ?? 0n,
        descriptorRevision: known?.descriptorRevision ?? 0n,
        endpoint: known?.advertisedEndpoint ?? endpoint,
        channelCount: known?.channels.length ?? 0,
        lastError: 0,
        lastChangedMs: BigInt(Math.trunc(performance.now()))
      };
      rows.push({ entry, source });
      return true;
    };
    if (monitored) this.visitMonitoredRows(firstIntent, add);
    else this.visitConnectionRows(firstIntent, add);
    return rows
      .sort((left, right) => {
        const leftKey = routingIdKey(left.entry.routingId ?? '');
        const rightKey = routingIdKey(right.entry.routingId ?? '');
        const ridOrder = leftKey.localeCompare(rightKey);
        return ridOrder !== 0
          ? ridOrder
          : compareRouteMeshPeerOrder(
              leftKey,
              left.source,
              left.entry.connectionIntentId,
              rightKey,
              right.source,
              right.entry.connectionIntentId
            );
      })
      .map((row) => row.entry);
  }

  visitRouteMeshPeers(
    order: readonly { readonly nodeRid: string }[] | undefined,
    visit: ZLinkBackendRouteMeshPeerVisitor
  ): number {
    const topology = this.runtime?.topology;
    if (order === undefined) {
      const peers = this.sortedPeerEntries(true);
      for (let index = 0; index < peers.length; index++) {
        const peer = peers[index]!;
        const rid = peer.routingId ?? '';
        if (
          !visit(
            index,
            rid,
            this.monitoredPeerState(rid, peer.state),
            topology?.peerDescriptorChannels(rid, peer.lifecycleGeneration)
          )
        ) {
          return index;
        }
      }
      return peers.length;
    }

    // The previous public order gives the positions without sorting a copy.
    // Collation-equivalent RIDs are ordered by the same row order as peers().
    const firstIntent = this.peerIntentLookup();
    let count = 0;
    let currentRid = '';
    let currentSource = RouteMeshPeerSource.Admitted;
    let currentIntent = 0n;
    let rank = 0;
    const countEarlierDescriptor = (descriptor: ServiceNodeDescriptor, admitted: boolean) => {
      const source = admitted ? RouteMeshPeerSource.Admitted : RouteMeshPeerSource.NotRequired;
      if (!this.shouldIncludeMonitoredPeer(descriptor.nodeRoutingId, source)) return;
      if (
        compareRouteMeshPeerOrder(
          descriptor.nodeRoutingId,
          source,
          0n,
          currentRid,
          currentSource,
          currentIntent
        ) < 0
      )
        rank++;
    };
    const unconnected: { rid: string; source: RouteMeshPeerSource; id: bigint }[] = [];
    this.peerIntents.forEach((intent, id) => {
      const rid = intent.nodeRoutingId;
      if (
        rid !== undefined &&
        this.isDisconnectedIntent(rid, id, firstIntent) &&
        this.shouldIncludeMonitoredPeer(rid, RouteMeshPeerSource.Disconnected)
      ) {
        unconnected.push({ rid, source: RouteMeshPeerSource.Disconnected, id });
      }
    });
    this.runtime?.expectedPeers.forEach((_expected, rid) => {
      if (
        this.isLocationOnlyPeer(rid) &&
        this.shouldIncludeMonitoredPeer(rid, RouteMeshPeerSource.LocationOnly)
      ) {
        unconnected.push({ rid, source: RouteMeshPeerSource.LocationOnly, id: 0n });
      }
    });
    unconnected.sort((left, right) => {
      const ridOrder = routingIdKey(left.rid).localeCompare(routingIdKey(right.rid));
      return ridOrder !== 0
        ? ridOrder
        : compareRouteMeshPeerOrder(
            left.rid,
            left.source,
            left.id,
            right.rid,
            right.source,
            right.id
          );
    });
    // An intent row is named by its intent and a Location-only row by its RID.
    const unconnectedRanks = new Map<bigint | string, number>();
    let previousUnconnectedRid: string | undefined;
    let unconnectedRank = 0;
    for (const row of unconnected) {
      if (
        previousUnconnectedRid === undefined ||
        routingIdKey(row.rid).localeCompare(routingIdKey(previousUnconnectedRid)) !== 0
      )
        unconnectedRank = 0;
      unconnectedRanks.set(
        row.source === RouteMeshPeerSource.Disconnected ? row.id : routingIdKey(row.rid),
        unconnectedRank++
      );
      previousUnconnectedRid = row.rid;
    }
    const complete = this.visitMonitoredRows(firstIntent, (rid, source, descriptor, intentId) => {
      count++;
      const first = routeMeshPeerLowerBound(order, rid);
      currentRid = rid;
      currentSource = source;
      currentIntent = intentId;
      rank = 0;
      let end = first;
      for (
        ;
        end < order.length &&
        routingIdKey(order[end]!.nodeRid).localeCompare(routingIdKey(rid)) === 0;
        end++
      ) {
        const candidate = order[end]!.nodeRid;
        // Distinct public rows can have the same RID. Look up each RID once.
        let earlier = first;
        while (earlier < end && !routingIdsEqual(order[earlier]!.nodeRid, candidate)) earlier++;
        if (earlier === end) topology?.visitPeerDescriptorsByRid(candidate, countEarlierDescriptor);
      }
      if (source === RouteMeshPeerSource.Disconnected) {
        rank += unconnectedRanks.get(intentId) ?? 0;
      } else if (source === RouteMeshPeerSource.LocationOnly) {
        rank += unconnectedRanks.get(routingIdKey(rid)) ?? 0;
      }
      const position = first + rank < end ? first + rank : -1;
      const state = this.monitoredPeerState(rid, this.routeMeshPeerState(rid, source, descriptor));
      const channels =
        state === MeshPeerRuntimeState.Serving && descriptor !== undefined
          ? topology?.peerDescriptorChannels(rid, descriptor.lifecycleGeneration)
          : undefined;
      return visit(position, rid, state, channels);
    });
    return complete ? count : -1;
  }

  /**
   * The rows of RouteMesh monitoring: the connection rows and each peer that only Location lists,
   * so a required peer is present whichever side connects.
   */
  private visitMonitoredRows(
    firstIntent: (rid: string, endpoint: string) => bigint,
    visit: RouteMeshPeerRowVisitor
  ): boolean {
    const filtered: RouteMeshPeerRowVisitor = (rid, source, descriptor, intentId, endpoint) =>
      this.shouldIncludeMonitoredPeer(rid, source)
        ? visit(rid, source, descriptor, intentId, endpoint)
        : true;
    let complete = this.visitConnectionRows(firstIntent, filtered);
    this.runtime?.expectedPeers.forEach((expected, rid) => {
      if (complete && this.isLocationOnlyPeer(rid)) {
        const endpoint = expected.endpoint ?? '';
        complete = filtered(rid, RouteMeshPeerSource.LocationOnly, undefined, 0n, endpoint);
      }
    });
    return complete;
  }

  private visitConnectionRows(
    firstIntent: (rid: string, endpoint: string) => bigint,
    visit: RouteMeshPeerRowVisitor
  ): boolean {
    let complete = true;
    const topology = this.runtime?.topology;
    topology?.visitPeerDescriptors((descriptor, admitted) => {
      complete = visit(
        descriptor.nodeRoutingId,
        admitted ? RouteMeshPeerSource.Admitted : RouteMeshPeerSource.NotRequired,
        descriptor,
        0n,
        descriptor.advertisedEndpoint
      );
      return complete;
    });
    this.peerIntents.forEach((intent, id) => {
      const rid = intent.nodeRoutingId;
      if (complete && rid !== undefined && this.isDisconnectedIntent(rid, id, firstIntent)) {
        complete = visit(rid, RouteMeshPeerSource.Disconnected, undefined, id, intent.endpoint);
      }
    });
    return complete;
  }

  private peerIntentLookup(): (rid: string, endpoint: string) => bigint {
    let rid: string;
    let endpoint: string;
    let first: bigint;
    const select = (
      intent: { readonly nodeRoutingId?: string; readonly endpoint: string },
      id: bigint
    ) => {
      if (
        first === 0n &&
        (routingIdsEqual(intent.nodeRoutingId, rid) ||
          (intent.nodeRoutingId === undefined && intent.endpoint === endpoint))
      )
        first = id;
    };
    return (targetRid, targetEndpoint) => {
      rid = targetRid;
      endpoint = targetEndpoint;
      first = 0n;
      this.peerIntents.forEach(select);
      return first;
    };
  }

  private isDisconnectedIntent(
    rid: string,
    id: bigint,
    firstIntent: (rid: string, endpoint: string) => bigint
  ): boolean {
    const topology = this.runtime?.topology;
    const admitted = topology?.admittedPeer(rid)?.descriptor;
    const notRequired = topology?.notRequiredPeerDescriptor(rid);
    return (
      (admitted === undefined || firstIntent(rid, admitted.advertisedEndpoint) !== id) &&
      (notRequired === undefined || firstIntent(rid, notRequired.advertisedEndpoint) !== id)
    );
  }

  private isLocationOnlyPeer(rid: string): boolean {
    const runtime = this.runtime;
    if (
      runtime?.expectedPeers.get(rid)?.location === undefined ||
      runtime.topology.routeAdmission(rid) !== undefined
    )
      return false;
    for (const intent of this.peerIntents.values()) {
      if (routingIdsEqual(intent.nodeRoutingId, rid)) return false;
    }
    return true;
  }

  private routeMeshPeerState(
    rid: string,
    source: RouteMeshPeerSource,
    descriptor: ServiceNodeDescriptor | undefined
  ): MeshPeerEntry['state'] {
    switch (source) {
      case RouteMeshPeerSource.Admitted:
        return this.runtime!.isPeerRouteReady(rid)
          ? peerStateCode(descriptor!.state)
          : MeshPeerRuntimeState.Connecting;
      case RouteMeshPeerSource.NotRequired:
        return MeshPeerRuntimeState.NotRequired;
      case RouteMeshPeerSource.Disconnected:
        return this.runtime?.topology.hasKnownPeerDescriptor(rid) === true
          ? 0
          : MeshPeerRuntimeState.Connecting;
      case RouteMeshPeerSource.LocationOnly:
        return 0;
    }
  }

  /**
   * The peer state that RouteMesh monitoring shows (Runtime monitoring §5). A drain that the
   * current lifecycle announced, on the wire or in Location, takes precedence over the connection.
   * Target selection and peers() keep the connection state.
   */
  private monitoredPeerState(
    rid: string,
    connection: MeshPeerEntry['state']
  ): MeshPeerEntry['state'] {
    const runtime = this.runtime;
    if (runtime === undefined || connection === MeshPeerRuntimeState.NotRequired) return connection;
    const known = runtime.topology.knownPeerDescriptor(rid);
    const expected = runtime.expectedPeers.get(rid);
    // Discovery can name a newer lifecycle before that lifecycle is admitted.
    const current =
      runtime.topology.admittedPeer(rid)?.descriptor.lifecycleGeneration ??
      expected?.lifecycleGeneration ??
      expected?.location?.lifecycleGeneration ??
      known?.lifecycleGeneration;
    if (current === undefined) return connection;
    const announcedOnWire =
      known?.lifecycleGeneration === current &&
      (known.state === 'retiring' || known.state === 'draining');
    const announcedInLocation =
      expected?.location?.lifecycleGeneration === current && expected.location.hostDraining;
    return announcedOnWire || announcedInLocation ? MeshPeerRuntimeState.Draining : connection;
  }

  createPublisher(): MeshPublisher {
    let publisherClosed = false;
    const publish = async (
      channelName: string,
      topic: string,
      parts: MessageLike | readonly MessageLike[],
      options?: Parameters<MeshPublisher['publish']>[3]
    ): Promise<void> => {
      if (publisherClosed) throw new Error('Mesh publisher is closed.');
      await this.requireStateful().publishLogicalMulticast(
        channelName,
        topic,
        encodeMultipart(parts),
        undefined,
        options?.applicationMetadata
      );
    };
    return {
      publish,
      publishAsync: async (channelName, topic, parts, options, signal) => {
        signal?.throwIfAborted();
        await publish(channelName, topic, parts, options);
      },
      close: () => {
        publisherClosed = true;
      }
    };
  }

  setCompletionHandler(handler: ZLinkMeshCompletionHandler): void {
    this.completionHandler = handler;
  }

  setReadyHandler(handler: (readyDomains: number) => number): void {
    this.readyHandler = handler;
    this.notifyReady();
  }

  createReadyBatch(capacity: number): ReadyBatch {
    return new RawReadyBatch(capacity);
  }

  createReceiveBatch(messageCapacity: number, partCapacity: number): ReceiveBatch {
    return new RawReceiveBatch(messageCapacity, partCapacity);
  }

  drainReady(
    domains: number,
    batch: ReadyBatch
  ): {
    readonly ok: boolean;
    readonly hasResidue: boolean;
    readonly records: readonly ReadyRecord[];
  } {
    const target = requireRawReadyBatch(batch);
    if ((domains & ReadyDomain.Infrastructure) !== 0) {
      this.drainMailbox('infrastructure', target);
    }
    if ((domains & ReadyDomain.Application) !== 0) {
      this.drainMailbox('application', target);
    }
    const runtime = this.runtime;
    const infrastructureResidue =
      (domains & ReadyDomain.Infrastructure) !== 0 &&
      (runtime?.mailbox.pendingMessages('infrastructure') ?? 0) > 0;
    const applicationResidue =
      (domains & ReadyDomain.Application) !== 0 &&
      (runtime?.mailbox.pendingMessages('application') ?? 0) > 0;
    return {
      ok: true,
      // Residue is scoped to the requested lane. The pump drains lanes in
      // separate turns and must not wait on another lane before returning.
      hasResidue: infrastructureResidue || applicationResidue,
      records: target.records
    };
  }

  createSpot(): ServiceSpot {
    return new RawServiceSpot(this, this.requireStateful().createSpot());
  }

  entrySpot(): ServiceSpot {
    return new RawServiceSpot(this, this.requireStateful().entrySpot());
  }

  getOrCreateSpot(routingId: unknown): { readonly spot: ServiceSpot; readonly created: boolean } {
    const stateful = this.requireStateful();
    const rid = String(routingId);
    const existing = stateful.registry.spot(rid);
    const state = existing ?? stateful.createSpot(rid);
    return { spot: new RawServiceSpot(this, state), created: existing === undefined };
  }

  instanceSpotApplicationTarget(
    spotId: string
  ): { readonly stableType: string; readonly objectGeneration: bigint } | undefined {
    return this.requireStateful().instanceSpotApplicationTarget(spotId);
  }

  restoreUserSpotAuthority(
    spotId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpot {
    return new RawServiceSpot(
      this,
      this.requireStateful().restoreUserSpotAuthority(
        spotId,
        stableType,
        generation,
        authorityOwnerGeneration
      )
    );
  }

  restoreSpotAuthority(
    spotId: string,
    objectKind: 'user_spot' | 'instance_spot',
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint
  ): ServiceSpot {
    return new RawServiceSpot(
      this,
      this.requireStateful().restoreSpotAuthority(
        spotId,
        objectKind,
        stableType,
        generation,
        authorityOwnerGeneration
      )
    );
  }

  createActor(actorId: string): ZLinkBackendActorRef {
    return this.requireStateful().createActor(actorId).ref;
  }

  restoreActorAuthority(
    actorId: string,
    stableType: string,
    generation: bigint,
    authorityOwnerGeneration: bigint,
    spotId: string | undefined,
    spotGeneration: bigint,
    membershipEpoch: bigint
  ): ZLinkBackendActorRef {
    const stateful = this.requireStateful();
    const entry = spotId === undefined ? stateful.entrySpot().ref : undefined;
    return stateful.restoreActorAuthority(
      actorId,
      stableType,
      generation,
      authorityOwnerGeneration,
      entry?.spotId ?? spotId!,
      entry?.generation ?? spotGeneration,
      membershipEpoch
    ).ref;
  }

  discardRelocatedActor(actor: ZLinkBackendActorRef): void {
    this.requireStateful().discardRelocatedActor({
      nodeRid: toBackendRoutingId(actor.nodeRid),
      actorId: actor.actorId,
      generation: actor.generation
    });
  }

  rememberRelocatedOwner(
    owner: import('../../foundation/service-stateful-runtime').ServiceRelocatedOwner,
    durationMs: number
  ): void {
    this.requireStateful().rememberRelocatedOwner(owner, durationMs);
  }

  setActorJoinIngressRouter(
    route: import('../../foundation/service-stateful-runtime').ZLinkActorJoinIngressRouter
  ): void {
    this.requireStateful().setActorJoinIngressRouter(route);
  }

  setObjectIngressOpen(open: () => boolean): void {
    this.requireStateful().objectIngressOpen = open;
  }

  setRelocationRequestAdmission(
    resolve: import('../../foundation/service-stateful-runtime').ServiceRelocationRequestAdmissionResolver
  ): void {
    this.requireStateful().setRelocationRequestAdmission(resolve);
  }

  setActorMessageFollowResolver(
    resolver: (
      fence: import('../../foundation/service-stateful-wire-codec').ServiceActorRouteFence
    ) => boolean
  ): void {
    this.requireStateful().setActorMessageFollowResolver(resolver);
  }

  actorSessionBinding(actor: ZLinkBackendActorRef) {
    return this.requireStateful().actorSessionBinding(actor);
  }

  retireActorSessionBinding(binding: ServiceSessionBinding): void {
    this.requireStateful().retireActorSessionBinding(binding);
  }

  restoreActorSessionBinding(
    actor: ZLinkBackendActorRef,
    sessionNodeRid: unknown,
    sessionRid: unknown,
    bindingGeneration: bigint,
    sessionOwner?: Pick<
      ServiceSessionBinding,
      'sessionOwnerNodeGeneration' | 'sessionOwnerId' | 'sessionOwnerLeaseGeneration'
    >
  ): void {
    this.requireStateful().restoreActorSessionBinding(
      {
        nodeRid: toBackendRoutingId(actor.nodeRid),
        actorId: actor.actorId,
        generation: actor.generation
      },
      toBackendRoutingId(sessionNodeRid),
      toBackendRoutingId(sessionRid),
      bindingGeneration,
      sessionOwner
    );
  }

  registerInstanceIntent(instanceType: string, route: ServiceInstanceRouteFence): void {
    this.requireStateful().registerInstanceIntent(instanceType, route);
  }

  registerAsyncInstanceActivationAuthority(
    authority: ServiceAsyncInstanceActivationAuthority
  ): void {
    this.requireStateful().registerAsyncInstanceActivationAuthority(authority);
  }

  registerInstanceApplicationLifecycle(lifecycle: ServiceInstanceApplicationLifecycle): void {
    this.requireStateful().registerInstanceApplicationLifecycle(lifecycle);
  }

  registerUserSpotOperationHandler(handler: ServiceUserSpotOperationHandler): void {
    this.requireStateful().registerUserSpotOperationHandler(handler);
  }

  requestUserSpotCreate(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCreateRecord, 'kind' | 'correlation' | 'operation'> & {
      readonly operation?: { readonly high: bigint; readonly low: bigint };
    },
    payload: import('../../foundation/service-wire-m6a-codec').ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    return this.requireStateful().requestUserSpotCreate(targetNodeRid, request, payload, timeoutMs);
  }

  requestUserSpotClose(
    targetNodeRid: string,
    request: Omit<ServiceUserSpotCloseRecord, 'kind' | 'correlation' | 'operation'>,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    return this.requireStateful().requestUserSpotClose(targetNodeRid, request, timeoutMs);
  }

  requestActorCreate(
    targetNodeRid: string,
    request: Omit<ServiceActorCreateRecord, 'kind' | 'correlation'>,
    payload: import('../../foundation/service-wire-m6a-codec').ServiceApplicationPayload,
    timeoutMs: number
  ): Promise<ServiceUserSpotOperationResult> {
    return this.requireStateful().requestActorCreate(targetNodeRid, request, payload, timeoutMs);
  }

  forgetInstanceIntent(
    spotId: string,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    storeVersion?: string
  ): void {
    this.requireStateful().forgetInstanceIntent(
      spotId,
      objectGeneration,
      authorityOwnerGeneration,
      storeVersion
    );
  }

  completeClosedInstance(spotId: string, objectGeneration: bigint): void {
    this.stateful?.completeClosedInstance(spotId, objectGeneration);
  }

  rememberSpotRoute(route: ServiceDirectSpotRouteFence): void {
    this.requireStateful().rememberSpotRoute(route);
  }

  entrySpotRouteFence(
    targetNodeRid: string,
    targetSpotId: string
  ): ServiceDirectSpotRouteFence | undefined {
    return this.requireStateful().tryEntrySpotFence(targetNodeRid, targetSpotId);
  }

  sealSpotMessageFollowIngress(
    source: ServiceDirectSpotRouteFence
  ): ServiceSpotMessageFollowSeal | undefined {
    return this.requireStateful().sealSpotMessageFollowIngress(source);
  }

  freezeSpotRelocationIngress(seal: ServiceSpotMessageFollowSeal) {
    return this.requireStateful().freezeSpotRelocationIngress(seal);
  }

  abortSpotMessageFollowIngress(seal: ServiceSpotMessageFollowSeal): boolean {
    return this.requireStateful().abortSpotMessageFollowIngress(seal);
  }

  commitSpotMessageFollowIngress(
    seal: ServiceSpotMessageFollowSeal,
    target: (ServiceDirectSpotRouteFence & { readonly ownerId?: string }) | null,
    durationMs: number
  ): Promise<boolean> {
    return this.requireStateful().commitSpotMessageFollowIngress(seal, target, durationMs);
  }

  forgetSpotRoute(
    spot: ServiceSpotRouteFence['spot'],
    authorityOwnerGeneration: bigint,
    storeVersion?: string
  ): void {
    this.requireStateful().forgetSpotRoute(spot, authorityOwnerGeneration, storeVersion);
  }

  async sendToInstanceSpot(
    route: ServiceInstanceRouteFence,
    parts: MessageLike | readonly MessageLike[],
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    instanceIntent = false
  ): Promise<SubmitResult> {
    const result = await this.requireStateful().sendToInstanceSpot(
      route,
      prepareMultipartApplicationFrame(parts),
      sourceSpotId,
      metadata === undefined ? undefined : createServiceMetadata(metadata),
      instanceIntent
    );
    return result as SubmitResult;
  }

  requestInstanceSpot(
    route: ServiceInstanceRouteFence,
    parts: MessageLike | readonly MessageLike[],
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS,
    sourceSpotId?: string,
    metadata?: ReadonlyMap<string, string>,
    instanceIntent = false,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    return this.observeStatefulRequest(
      OperationKind.InstanceSpotRequest,
      requestOperation,
      (receiver) =>
        this.requireStateful().requestToInstanceSpot(
          route,
          encodeMultipart(parts),
          timeoutMs,
          sourceSpotId,
          metadata === undefined ? undefined : createServiceMetadata(metadata),
          instanceIntent,
          onAdmitted,
          requestOperation,
          receiver
        ),
      completion
    );
  }

  actorLookup(actorId: string) {
    const actor = this.requireStateful().actor(actorId);
    if (actor === undefined) {
      const error = new ConfigError(ConfigResult.NotFound);
      error.message = `Actor '${actorId}' was not found.`;
      throw error;
    }
    return {
      actor: actor.ref,
      spotId: actor.spot.spotId,
      spotGeneration: actor.spot.generation,
      membershipEpoch: actor.membershipEpoch
    };
  }

  sendActorDestroy(fence: ServiceActorRouteFence): Promise<void> {
    return this.requireStateful().sendActorDestroy(fence);
  }

  destroyActor(
    actor: ZLinkBackendActorRef,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS
  ): MeshOperationId {
    return this.observeStateful(
      OperationKind.ActorDestroy,
      this.requireStateful().destroyActor(actor, timeoutMs)
    );
  }

  joinActorSpot(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    request: ServiceApplicationPayload,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS
  ): MeshOperationId {
    return this.observeStateful(
      OperationKind.ActorJoin,
      this.requireStateful().joinActor(
        actor,
        toBackendRoutingId(targetNodeRid),
        { spotId: String(targetSpotId), generation: targetSpotGeneration },
        targetSpotGeneration,
        request,
        timeoutMs
      )
    );
  }

  joinActorSpotCanonical(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    request: ServiceApplicationPayload,
    actorFence: {
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    },
    local: { readonly phase: 'admission'; readonly transferId: string },
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS
  ): MeshOperationId {
    return this.observeStateful(
      OperationKind.ActorJoin,
      this.requireStateful().joinActorCanonical(
        actor,
        toBackendRoutingId(targetNodeRid),
        { spotId: String(targetSpotId), generation: targetSpotGeneration },
        targetSpotGeneration,
        request,
        actorFence,
        local,
        timeoutMs
      )
    );
  }

  joinActorEntrySpot(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    request: ServiceApplicationPayload,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS,
    targetFence?: ServiceSpotRouteFence
  ): MeshOperationId {
    const target = toBackendRoutingId(targetNodeRid);
    return this.observeStateful(
      OperationKind.ActorJoin,
      this.requireStateful().joinActorEntrySpot(actor, target, request, timeoutMs, targetFence)
    );
  }

  joinActorEntrySpotCanonical(
    actor: ZLinkBackendActorRef,
    targetNodeRid: unknown,
    request: ServiceApplicationPayload,
    actorFence: {
      readonly targetNodeGeneration: bigint;
      readonly authorityOwnerGeneration: bigint;
      readonly ownerLeaseGeneration: bigint;
    },
    local: { readonly phase: 'admission'; readonly transferId: string },
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS,
    targetFence?: ServiceSpotRouteFence
  ): MeshOperationId {
    const target = toBackendRoutingId(targetNodeRid);
    return this.observeStateful(
      OperationKind.ActorJoin,
      this.requireStateful().joinActorEntrySpotCanonical(
        actor,
        target,
        request,
        actorFence,
        local,
        timeoutMs,
        targetFence
      )
    );
  }

  async sendToActor(
    actor: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: Parameters<ZLinkBackendMeshNode['sendToActor']>[2]
  ): Promise<SubmitResultValue> {
    return this.requireStateful().sendToActor(
      actor,
      prepareMultipartApplicationFrame(parts),
      undefined,
      options?.boundSession,
      options?.routeFence,
      options?.relay
    ) as Promise<SubmitResultValue>;
  }

  requestToActor(
    actor: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: Parameters<ZLinkBackendMeshNode['requestToActor']>[2],
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    return this.observeStatefulRequest(
      OperationKind.ActorRequest,
      options?.requestOperation,
      (receiver) =>
        this.requireStateful().requestToActor(
          actor,
          encodeMultipart(parts),
          options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
          undefined,
          options?.boundSession,
          options?.submitted,
          options?.onAdmitted,
          options?.routeFence,
          options?.requestOperation,
          receiver,
          options?.relay,
          options?.preSubmitAbortSignal
        ),
      completion
    );
  }

  deferBindingSeal(
    request: import('../../foundation/service-stateful-wire-codec').ServiceSessionRelocationSeal,
    resume: () => void
  ): boolean {
    return this.requireStateful().deferBindingSeal(request, resume);
  }

  get sessionOrder() {
    return this.requireStateful().sessionOrder;
  }

  acceptRelocatedActorTerminal(
    operation: { readonly high: bigint; readonly low: bigint },
    replyRouteId: bigint,
    result: import('../../foundation/service-stateful-runtime').ServiceStatefulResult
  ) {
    return this.requireStateful().acceptRelocatedActorTerminal(operation, replyRouteId, result);
  }

  waitForSessionBindingEgress(request: ServiceSessionRelocationSeal) {
    return this.requireStateful().waitForSessionBindingEgress(request);
  }

  async actorSendToActor(
    source: ZLinkBackendActorRef,
    target: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[]
  ): Promise<SubmitResultValue> {
    return (await this.requireStateful().sendToActor(
      target,
      prepareMultipartApplicationFrame(parts),
      source
    )) as SubmitResultValue;
  }

  actorRequestToActor(
    source: ZLinkBackendActorRef,
    target: ZLinkBackendActorRef,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
    }
  ): MeshOperationId {
    return this.observeStatefulRequest(OperationKind.ActorRequest, options?.requestOperation, () =>
      this.requireStateful().requestToActor(
        target,
        encodeMultipart(parts),
        options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
        source,
        undefined,
        undefined,
        options?.onAdmitted,
        undefined,
        options?.requestOperation
      )
    );
  }

  async sendActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    _flags?: number
  ): Promise<SubmitResultValue> {
    return (await this.requireStateful().sendBoundSession(
      actor,
      expectedBindingGeneration,
      prepareMultipartApplicationFrame(parts)
    )) as SubmitResultValue;
  }

  closeActorBoundSession(
    actor: ZLinkBackendActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS
  ): MeshOperationId {
    return this.observeStateful(
      OperationKind.StreamUnbind,
      this.requireStateful().closeBoundSession(actor, expectedBindingGeneration, timeoutMs)
    );
  }

  leaveActor(
    actor: ZLinkBackendActorRef,
    expectedMembershipEpoch: bigint,
    expectedAuthorityOwnerGeneration: bigint,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS
  ): MeshOperationId {
    return this.observeStateful(
      OperationKind.ActorLeave,
      this.requireStateful().leaveActor(
        actor,
        expectedMembershipEpoch,
        expectedAuthorityOwnerGeneration,
        timeoutMs
      )
    );
  }

  createStreamSessionService(stream: unknown): StreamSessionService {
    return new RawStreamSessionService(
      this.requireStateful(),
      stream as StreamSocket,
      (kind, pending) => this.observeStateful(kind, pending)
    );
  }

  async sendFromSpot(
    source: ServiceSpotState,
    target: ServiceDirectSpotRouteFence | undefined,
    parts: MessageLike | readonly MessageLike[]
  ): Promise<SubmitResultValue> {
    return (await this.requireStateful().sendToSpot(
      source.ref.spotId,
      target,
      prepareMultipartApplicationFrame(parts)
    )) as SubmitResultValue;
  }

  requestFromSpot(
    source: ServiceSpotState,
    target: ServiceDirectSpotRouteFence | undefined,
    parts: MessageLike | readonly MessageLike[],
    timeoutMs: number,
    onAdmitted?: () => void,
    requestOperation?: PendingOperation<unknown>,
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    return this.observeStatefulRequest(
      OperationKind.SpotRequest,
      requestOperation,
      (receiver) =>
        this.requireStateful().requestToSpot(
          source.ref.spotId,
          target,
          encodeMultipart(parts),
          timeoutMs,
          onAdmitted,
          requestOperation,
          receiver
        ),
      completion
    );
  }

  closeSpot(state: ServiceSpotState): boolean {
    return this.requireStateful().registry.closeSpot(state.ref);
  }

  async publishFromSpot(
    state: ServiceSpotState,
    channelName: string,
    topic: string,
    parts: MessageLike | readonly MessageLike[],
    applicationMetadata?: ServiceMetadataWire
  ): Promise<void> {
    await this.requireStateful().publishLogicalMulticast(
      channelName,
      topic,
      encodeMultipart(parts),
      state.ref.spotId,
      applicationMetadata
    );
  }

  setSpotSubscription(state: ServiceSpotState, channelName: string, topicFilter: string): void {
    if (!this.channels.has(channelName))
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.InvalidOperation,
        `Spot does not participate in subscription channel '${channelName}'.`
      );
    this.requireStateful().setSubscription(state, channelName, topicFilter);
  }

  unsetSpotSubscription(state: ServiceSpotState, channelName: string, topicFilter: string): void {
    this.requireStateful().unsetSubscription(state, channelName, topicFilter);
  }

  clearSpotSubscriptions(state: ServiceSpotState): void {
    this.requireStateful().clearSubscriptions(state.ref.spotId);
  }

  createDescriptor(): ServiceNodeDescriptor {
    const channels: ServiceChannelDescriptor[] = [...this.channels]
      .map(([name, weight]) => ({ name, weight }))
      .sort((left, right) => compareServiceWireText(left.name, right.name));
    return {
      meshName: this.meshName,
      nodeRoutingId: this.routingId,
      lifecycleGeneration: this.lifecycleGeneration,
      descriptorRevision: 1n,
      advertisedEndpoint: this.bindEndpoint ?? UNSTARTED_DIAGNOSTIC_ENDPOINT,
      channels,
      state: 'preparing',
      // Plaintext RouteMesh peers use the shared default admission identity.
      securityIdentity: 'default',
      applicationVersion: 0n,
      ...(this.maintenanceWave === undefined ? {} : { maintenanceWave: this.maintenanceWave }),
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      statefulCapabilities: this.statefulCapabilities,
      spotTypes: this.spotTypes,
      objectRole: this.objectRole,
      placementWeight: this.placementWeight,
      activeCapacityLimit: this.activeCapacityLimit,
      pendingCapacityLimit: this.pendingCapacityLimit,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    };
  }

  private resolveAdvertisedEndpoint(boundEndpoint: string): string {
    const result = buildAdvertisedEndpoint(boundEndpoint, this.advertiseHost, 'tcp');
    if (result === undefined) {
      throw new ZLinkConfigurationException(
        `RouteMesh advertise host requires a TCP endpoint, received '${boundEndpoint}'.`
      );
    }
    return result;
  }

  /**
   * Arms the one maintenance timer for the nearest management deadline
   * (spec 08 §4.2): request expiry, liveness, or a pending peer handshake.
   * The timer follows changes to the index visit or the other management deadlines.
   */
  private scheduleMaintenance(): void {
    if (this.closed) return;
    const nowMs = performance.now();
    const dueMs = Math.min(
      this.runtime?.nextMaintenanceDeadlineMs(nowMs) ?? Number.POSITIVE_INFINITY,
      this.stateful?.nextMaintenanceDeadlineMs() ?? Number.POSITIVE_INFINITY
    );
    if (dueMs === Number.POSITIVE_INFINITY) {
      this.maintenanceTimer?.unref();
      return;
    }
    if (this.maintenanceTimer === undefined || dueMs < this.maintenanceDueMs) {
      if (this.maintenanceTimer !== undefined) clearTimeout(this.maintenanceTimer);
      // A deadline that has already passed runs on the next timer turn. onMaintenance expires
      // overdue work within a time budget, so the next deadline can already be past (#5357).
      this.maintenanceTimer = setTimeout(
        this.onMaintenance,
        Math.min(NODE_MAX_TIMER_DELAY_MS, Math.max(0, Math.ceil(dueMs - nowMs)))
      );
      this.maintenanceDueMs = dueMs;
    }
    const pending =
      (this.runtime?.pendingOperationCount ?? 0) + (this.stateful?.pendingOperationCount ?? 0) > 0;
    if (pending === this.maintenanceTimer.hasRef()) return;
    if (pending) {
      this.maintenanceTimer.ref();
    } else {
      this.maintenanceTimer.unref();
    }
  }

  private pump(): void {
    if (this.closed || this.pumpTask !== undefined) return;
    const runtime = this.requireRuntime();
    let complete!: () => void;
    let fail!: (error: unknown) => void;
    // Publish the join owner before receive can signal readiness or start close.
    // The receive turn itself needs no startup Promise continuation.
    this.pumpTask = new Promise<void>((resolve, reject) => {
      complete = resolve;
      fail = reject;
    });
    this.runPump(runtime, complete, fail);
  }

  private runPump(
    runtime: RawServiceMeshRuntime,
    complete: () => void,
    fail: (error: unknown) => void
  ): void {
    try {
      do {
        const batch = this.pumpReceiveBatch(runtime);
        if (batch !== false) {
          // Only suspended work needs an async continuation. A completed receive
          // rotation uses the published join without allocating another Promise.
          void this.resumePump(runtime, batch, complete, fail);
          return;
        }
      } while (this.hasPumpReadiness());
    } catch (error) {
      this.finishPump(complete, fail, runtime, error);
      return;
    }
    this.finishPump(complete, fail);
  }

  private async resumePump(
    runtime: RawServiceMeshRuntime,
    batch: boolean | Promise<boolean>,
    complete: () => void,
    fail: (error: unknown) => void
  ): Promise<void> {
    try {
      for (;;) {
        const more = batch instanceof Promise ? await batch : batch;
        if (more) {
          // Yield only after actual progress, retaining readiness across the
          // existing batch limits until receive reports no data.
          this.readable |= 1;
          await yieldToIO();
        }
        if (!this.hasPumpReadiness()) break;
        batch = this.pumpReceiveBatch(runtime);
      }
    } catch (error) {
      this.finishPump(complete, fail, runtime, error);
      return;
    }
    this.finishPump(complete, fail);
  }

  private pumpReceiveBatch(runtime: RawServiceMeshRuntime): boolean | Promise<boolean> {
    const ready = this.readable;
    this.readable = 0;
    return runtime.pumpBatch((ready & 1) !== 0, (ready & 2) !== 0, (ready & 4) !== 0);
  }

  private hasPumpReadiness(): boolean {
    return !this.closed && this.readable !== 0;
  }

  private finishPump(
    complete: () => void,
    fail: (error: unknown) => void,
    failedRuntime?: RawServiceMeshRuntime,
    error?: unknown
  ): void {
    try {
      try {
        if (failedRuntime !== undefined) failedRuntime.reportInfrastructureFailure(error);
      } finally {
        this.pumpTask = undefined;
        this.scheduleMaintenance();
      }
      complete();
    } catch (error) {
      // Forward reporting and maintenance failures to the published join owner.
      fail(error);
    }
  }

  private notifyReady(): void {
    const runtime = this.runtime;
    let domains = ReadyDomain.None;
    if ((runtime?.mailbox.pendingMessages('infrastructure') ?? 0) > 0) {
      domains |= ReadyDomain.Infrastructure;
    }
    if ((runtime?.mailbox.pendingMessages('application') ?? 0) > 0) {
      domains |= ReadyDomain.Application;
    }
    if (domains !== ReadyDomain.None) this.readyHandler?.(domains);
  }

  /**
   * Publishes native results after submission returns and the completion slot has its id.
   * A caller-owned entry is completed after the result is mapped.
   */
  private readonly requestObserver: RawServiceRequestObserver = {
    operationCompleted: (id, result, operationKind) =>
      queueMicrotask(() =>
        this.deliverCompletion({ high: 1n, low: id }, operationKind ?? 0, result)
      ),
    operationFailed: (id, error, operationKind) =>
      queueMicrotask(() =>
        this.deliverCompletion(
          { high: 1n, low: id },
          operationKind ?? 0,
          requestFailureResult(error)
        )
      )
  };

  private requestObserverFor(
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): RawServiceRequestObserver {
    if (completion === undefined) return this.requestObserver;
    return {
      operationCompleted: (id, result, operationKind) =>
        queueMicrotask(() =>
          this.deliverCompletion({ high: 1n, low: id }, operationKind ?? 0, result, completion)
        ),
      operationFailed: (id, error, operationKind) =>
        queueMicrotask(() =>
          this.deliverCompletion(
            { high: 1n, low: id },
            operationKind ?? 0,
            requestFailureResult(error),
            completion
          )
        )
    };
  }

  private observedOperation(
    pending: RawServiceObservedRequest,
    operationKind: number
  ): MeshOperationSubmission {
    const id = { high: 1n, low: pending.id };
    if (pending.promise !== undefined && !pending.hasObserver()) {
      void pending.promise.then(
        (result) => this.deliverCompletion(id, operationKind, result),
        (error) => this.deliverCompletion(id, operationKind, requestFailureResult(error))
      );
    }
    return this.requestSubmission(id, pending);
  }

  private observeStatefulRequest(
    kind: number,
    entry: PendingOperation<unknown> | undefined,
    submit: (
      receiver?: import('../../foundation/operation-registry').OperationObserver<unknown, unknown>
    ) => ServiceStatefulPendingOperation,
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationSubmission {
    if (entry === undefined) return this.observeStateful(kind, submit(), completion);
    const id = { high: ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE, low: entry.id };
    const receiver: import('../../foundation/operation-registry').OperationObserver<
      unknown,
      unknown
    > = {
      operationCompleted: (_operationId, value) => {
        entry.deferCompletion();
        queueMicrotask(() =>
          this.deliverCompletion(id, kind, value as ServiceStatefulResult, completion)
        );
      },
      operationFailed: (_operationId, error) => {
        entry.deferCompletion();
        queueMicrotask(() =>
          this.deliverCompletion(id, kind, requestFailureResult(error), completion)
        );
      }
    };
    entry.setObserver(receiver);
    submit(receiver);
    return this.requestSubmission(id, entry);
  }

  private observeStateful(
    operationKind: number,
    pending: ServiceStatefulPendingOperation,
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationSubmission {
    const id = { high: ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE, low: pending.id };
    void pending.promise.then(
      (result) => this.deliverCompletion(id, operationKind, result, completion),
      (error) => this.deliverCompletion(id, operationKind, requestFailureResult(error), completion)
    );
    return this.requestSubmission(id, pending);
  }

  private requestSubmission(
    id: MeshOperationId,
    requestOperation: RawServiceObservedRequest | PendingOperation<unknown>
  ): MeshOperationSubmission {
    return Object.defineProperty({ ...id }, 'requestOperation', {
      value: requestOperation,
      configurable: true
    });
  }

  private deliverCompletion(
    operationId: MeshOperationId,
    operationKind: number,
    result: RawServiceRequestResult | ServiceStatefulResult,
    completion: import('../mesh-completion-table').ZLinkMeshCompletionHandler | undefined = this
      .completionHandler
  ): void {
    if (completion !== undefined) {
      completion({ operationId, terminalResult: result.terminalResult }, () =>
        completionRecord(operationId, operationKind, result)
      );
      return;
    }
    // The raw pull contract uses the existing infrastructure mailbox. A
    // registered Framework owner receives the terminal directly above.
    this.runtime?.mailbox.tryEnqueue({
      owner: this.routingId,
      domain: 'infrastructure',
      parts: [],
      completion: completionRecord(operationId, operationKind, result)
    });
  }

  private drainMailbox(domain: ServiceMailboxDomain, batch: RawReadyBatch): void {
    const runtime = this.runtime;
    if (runtime === undefined) return;
    while (!batch.full) {
      const claim = runtime.mailbox.tryClaim(domain, MAX_DRAIN_RECORDS, Number.MAX_SAFE_INTEGER);
      if (claim === undefined) break;
      const owner =
        (claim.record ?? claim.records[0]!).completion === undefined
          ? readyOwner(claim.owner, this.routingId, this.stateful, domain)
          : {
              ownerKind: ReadyOwnerKind.Node,
              domain: ReadyDomain.Infrastructure,
              spotId: null,
              actor: null,
              terminalCompletion: true
            };
      batch.push(owner, new MailboxClaim(runtime, claim));
    }
  }

  private requireRuntime(): RawServiceMeshRuntime {
    if (this.runtime === undefined) throw new Error('MeshNode is not started.');
    return this.runtime;
  }

  private requireApplicationJobQueue(): ApplicationJobQueuePort {
    if (this.applicationJobQueue === undefined) {
      throw new Error('Raw MeshNode requires the host Application Job Queue.');
    }
    return this.applicationJobQueue;
  }

  private requireStateful(): ServiceStatefulRuntime {
    if (this.stateful === undefined) throw new Error('Stateful MeshNode is not started.');
    return this.stateful;
  }

  private requireNotStarted(): void {
    if (this.runtime !== undefined) throw new Error('MeshNode is already started.');
    if (this.closed) throw new Error('MeshNode is closed.');
  }
}

interface RawClaim {
  recvBatch(batch: ReceiveBatch): {
    readonly ok: boolean;
    readonly records: ReceiveRecord[];
  };
  release(): void;
}

class RawServiceSpot implements ServiceSpot {
  readonly routingId: RoutingId;
  readonly lifecycleGeneration: bigint;
  private readonly subscriptions = new Set<string>();
  private closed = false;

  constructor(
    private readonly backend: ZLinkNodeRawMeshBackend,
    private readonly state: ServiceSpotState
  ) {
    this.routingId = state.ref.spotId;
    this.lifecycleGeneration = state.ref.generation;
  }

  status() {
    return {
      routingId: this.routingId,
      lifecycleGeneration: this.lifecycleGeneration
    };
  }

  sendToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[],
    options?: { readonly flags?: number }
  ): Promise<SubmitResultValue> {
    try {
      this.requireOpen();
      void options;
      return this.backend.sendToChannel(channelName, parts);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  requestToChannel(
    channelName: string,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly flags?: number;
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
    }
  ): MeshOperationId {
    this.requireOpen();
    return this.backend.requestToChannel(channelName, parts, options);
  }

  async sendToSpot(
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly routeFence?: ServiceDirectSpotRouteFence;
      readonly entrySpot?: boolean;
    }
  ): Promise<SubmitResultValue> {
    this.requireOpen();
    const routeFence = this.directSpotRouteFence(
      targetNodeRid,
      targetSpotId,
      targetSpotGeneration,
      options?.routeFence,
      options?.entrySpot
    );
    return this.backend.sendFromSpot(this.state, routeFence, parts);
  }

  requestToSpot(
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    parts: MessageLike | readonly MessageLike[],
    options?: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly onAdmitted?: () => void;
      readonly routeFence?: ServiceDirectSpotRouteFence;
      readonly entrySpot?: boolean;
    },
    completion?: import('../mesh-completion-table').ZLinkMeshCompletionHandler
  ): MeshOperationId {
    this.requireOpen();
    const routeFence = this.directSpotRouteFence(
      targetNodeRid,
      targetSpotId,
      targetSpotGeneration,
      options?.routeFence,
      options?.entrySpot
    );
    return this.backend.requestFromSpot(
      this.state,
      routeFence,
      parts,
      options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      options?.onAdmitted,
      options?.requestOperation,
      completion
    );
  }

  async publish(
    channelName: string,
    topic: string,
    parts: MessageLike | readonly MessageLike[],
    options?: Parameters<MeshPublisher['publish']>[3]
  ): Promise<void> {
    this.requireOpen();
    await this.backend.publishFromSpot(
      this.state,
      channelName,
      topic,
      parts,
      options?.applicationMetadata
    );
  }

  setSubscription(channelName: string, topicFilter: string, kind = 0): void {
    this.requireOpen();
    if (kind !== 0)
      throw new RangeError('Only the default logical multicast subscription kind is supported.');
    this.backend.setSpotSubscription(this.state, channelName, topicFilter);
    this.subscriptions.add(`${channelName}\0${topicFilter}\0${kind}`);
  }

  unsetSubscription(channelName: string, topicFilter: string, kind = 0): void {
    this.requireOpen();
    if (kind !== 0)
      throw new RangeError('Only the default logical multicast subscription kind is supported.');
    this.backend.unsetSpotSubscription(this.state, channelName, topicFilter);
    this.subscriptions.delete(`${channelName}\0${topicFilter}\0${kind}`);
  }

  close(): void {
    if (this.closed) return;
    if (this.state.kind !== 'entry' && !this.backend.closeSpot(this.state)) {
      throw new Error(`Spot '${this.routingId}' still has Actor members.`);
    }
    this.backend.clearSpotSubscriptions(this.state);
    this.closed = true;
    this.subscriptions.clear();
  }

  async dispose(): Promise<void> {
    this.close();
  }

  /**
   * An Entry Spot target without a resolved fence uses the target descriptor
   * fence; undefined (no descriptor) reaches the stateful no-authority decision.
   */
  private directSpotRouteFence(
    targetNodeRid: unknown,
    targetSpotId: unknown,
    targetSpotGeneration: bigint,
    routeFence: ServiceDirectSpotRouteFence | undefined,
    entrySpot: boolean | undefined
  ): ServiceDirectSpotRouteFence | undefined {
    if (routeFence === undefined && entrySpot === true) {
      return this.backend.entrySpotRouteFence(
        toBackendRoutingId(targetNodeRid),
        String(targetSpotId)
      );
    }
    return requireDirectSpotRouteFence(
      routeFence,
      toBackendRoutingId(targetNodeRid),
      String(targetSpotId),
      targetSpotGeneration
    );
  }

  private requireOpen(): void {
    if (this.closed) throw new Error(`Spot '${this.routingId}' is closed.`);
  }
}

function nodeSendResult(submitted: boolean): SubmitResultValue {
  return submitted ? SubmitResult.Ok : SubmitResult.NotConnected;
}

function requireDirectSpotRouteFence(
  route: ServiceDirectSpotRouteFence | undefined,
  targetNodeRid: string,
  targetSpotId: string,
  targetSpotGeneration: bigint
): ServiceDirectSpotRouteFence {
  if (
    route === undefined ||
    !routingIdsEqual(route.targetNodeRid, targetNodeRid) ||
    route.spot.spotId !== targetSpotId ||
    route.spot.generation !== targetSpotGeneration
  ) {
    throw new TypeError('Direct Spot submission requires the exact resolved authority fence.');
  }
  return route;
}

class RawStreamSessionService implements StreamSessionService {
  private state: StreamSessionRuntimeState = StreamSessionRuntimeState.Created;
  private closed = false;
  private readonly sessionTargets = new RoutingIdMap<RoutingId>();

  constructor(
    private readonly stateful: ServiceStatefulRuntime,
    private readonly stream: StreamSocket,
    private readonly observe: (
      operationKind: number,
      pending: ServiceStatefulPendingOperation
    ) => MeshOperationId
  ) {}

  start(): void {
    if (this.closed) throw new Error('STREAM session service is closed.');
    this.state = StreamSessionRuntimeState.Started;
  }

  shutdown(_timeoutMs: number): RequestResultValue {
    this.close();
    return RequestResult.Ok;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.state = StreamSessionRuntimeState.Closed;
    this.sessionTargets.clear();
  }

  status() {
    const bindings = this.stateful.allSessionBindings();
    return {
      state: this.state,
      lifecycleGeneration: 1n,
      sessionCount: BigInt(
        new Set(bindings.map((value) => encodeRoutingIdStorageHex(value.sessionRid))).size
      ),
      bindingCount: BigInt(bindings.length),
      pendingMessageCount: 0n,
      pendingByteCount: 0n,
      lastError: 0
    };
  }

  bindActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS,
    onBindingReplaced?: (
      actorId: string,
      retiredSession: ServiceRetiredBoundSessionRouteFence,
      actor: ServiceActorRef
    ) => void,
    actorAuthority?: StreamSessionActorAuthorityFence,
    close?: () => Promise<void>,
    activation?: SessionBindingActivation
  ): MeshOperationId {
    this.requireStarted();
    const sessionKey = toBackendRoutingId(sessionRid);
    this.sessionTargets.set(sessionKey, sessionRid);
    return this.observe(
      OperationKind.StreamBind,
      this.stateful.bindSession(
        sessionRid,
        actor,
        timeoutMs,
        (_targetSessionRid, payload, channel) =>
          this.deliver(sessionKey, actor.actorId, payload, channel),
        onBindingReplaced,
        actorAuthority,
        close,
        activation
      )
    );
  }

  releaseSessionDelivery(binding: ServiceStreamSessionBinding): void {
    this.stateful.releaseSessionDelivery(binding);
  }

  unbindActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    expectedBindingGeneration: bigint,
    timeoutMs: number = DEFAULT_REQUEST_TIMEOUT_MS,
    onAdmitted?: () => void,
    preSubmitAbortSignal?: AbortSignal
  ): MeshOperationId {
    this.requireStarted();
    return this.observe(
      OperationKind.StreamUnbind,
      this.stateful.unbindSession(
        sessionRid,
        actor,
        expectedBindingGeneration,
        timeoutMs,
        onAdmitted,
        preSubmitAbortSignal
      )
    );
  }

  bindings(sessionRid: RoutingId) {
    return this.stateful.sessionBindings(sessionRid);
  }

  captureSubmission(binding: ServiceStreamSessionBinding) {
    return this.stateful.captureSessionSubmission(binding);
  }

  async sendToActor(
    sessionRid: RoutingId,
    actor: ServiceActorRef,
    parts: MessageLike | readonly MessageLike[]
  ): Promise<SubmitResultValue> {
    this.requireStarted();
    return (await this.stateful.sendSessionToActor(
      sessionRid,
      actor,
      encodeMultipart(parts)
    )) as SubmitResultValue;
  }

  private async deliver(
    sessionRid: string,
    actorId: string,
    payload: ServiceApplicationPayload,
    channel?: number
  ): Promise<boolean> {
    const target = this.sessionTargets.get(sessionRid);
    const ingress = serviceSessionBindingIngressPortIfRegistered(this);
    const actorSlot =
      target === undefined || channel !== undefined
        ? undefined
        : await ingress?.actorSlot(actorId, target);
    if (this.closed) throw new ZLinkBackendResultError('submit', SubmitResult.Terminated);
    if (target === undefined) return false;
    const parts = decodeMultipartParts(payload.payload, borrowMultipartPart);
    if (parts.length === 0) return false;
    if (channel !== undefined) {
      if (parts.length !== 1 || ingress?.submitUnreliable === undefined) return false;
      const frame = decodeStreamWireFrame(parts[0]!);
      const header = decodeStreamWireHeader(frame.header);
      if ((header.flags & ZlinkStreamHeaderFlags.PayloadCompressed) !== 0) return false;
      return await ingress.submitUnreliable(
        actorId,
        target,
        {
          header,
          payload: frame.payload
        },
        channel
      );
    }
    if (actorSlot === undefined) return false;
    parts[0] = streamFrameWithActorSlot(parts[0]!, actorSlot);
    try {
      let submit = this.stream
        .send(toNativeRoutingId(target) as BindingRoutingId)
        .message(parts[0]!);
      for (let index = 1; index < parts.length; index++) {
        submit = submit.message(parts[index]!);
      }
      await submit.submit().admitted;
      return true;
    } catch (error) {
      if (!(error instanceof SubmitError)) throw error;
      switch (error.result) {
        case SubmitResult.NotConnected:
        case SubmitResult.NotFound:
          // Let the socket monitor drive the existing STREAM close/unbind
          // lifecycle instead of maintaining a second session-close state.
          disconnectSocketPeer(this.stream, toNativeRoutingId(target));
          throw new ZLinkBackendResultError(
            'submit',
            SubmitResult.NotConnected,
            error.nativeErrno,
            {
              cause: error
            }
          );
        case SubmitResult.Terminated:
        case SubmitResult.Backpressured:
        case SubmitResult.NotAdmitted:
          throw new ZLinkBackendResultError('submit', error.result, error.nativeErrno, {
            cause: error
          });
        default:
          throw error;
      }
    }
  }

  private requireStarted(): void {
    if (this.state !== StreamSessionRuntimeState.Started || this.closed) {
      throw new Error('STREAM session service is not started.');
    }
  }
}

class RawReadyBatch implements ReadyBatch {
  readonly records: ReadyRecord[] = [];
  private readonly claims: RawClaim[] = [];

  constructor(private readonly capacity: number) {
    if (!Number.isInteger(capacity) || capacity < 1)
      throw new RangeError('Ready capacity must be positive.');
  }

  get full(): boolean {
    return this.records.length >= this.capacity;
  }

  push(record: ReadyRecord, claim: RawClaim): void {
    if (this.full) throw new Error('Ready batch is full.');
    this.records.push(record);
    this.claims.push(claim);
  }

  takeClaim(index: number) {
    if (index < 0 || index >= this.claims.length) {
      throw new RangeError('Ready claim index is invalid.');
    }
    return this.claims[index]!;
  }

  reset(): void {
    this.records.length = 0;
    this.claims.length = 0;
  }

  close(): void {
    this.reset();
  }
}

class RawReceiveBatch implements ReceiveBatch {
  private receiveCapacity: number;
  readonly records: ReceiveRecord[] = [];

  constructor(
    private readonly capacity: number,
    readonly partCapacity: number
  ) {
    if ([capacity, partCapacity].some((value) => !Number.isInteger(value) || value < 1)) {
      throw new RangeError('Receive batch capacities must be positive.');
    }
    this.receiveCapacity = capacity;
  }

  get messageCapacity(): number {
    return this.receiveCapacity;
  }

  reset(messageCapacity = this.capacity): void {
    if (
      !Number.isInteger(messageCapacity) ||
      messageCapacity < 1 ||
      messageCapacity > this.capacity
    ) {
      throw new RangeError('Receive limit must be within the batch capacity.');
    }
    this.receiveCapacity = messageCapacity;
    this.records.length = 0;
  }
  close(): void {
    this.records.length = 0;
  }
}

class MailboxClaim implements RawClaim {
  private consumed = false;
  private released = false;
  private remaining: readonly ServiceMailboxRecord[] | undefined;

  constructor(
    private readonly runtime: RawServiceMeshRuntime,
    private readonly claim: ServiceMailboxClaim
  ) {}

  recvBatch(batch: ReceiveBatch) {
    if (this.consumed || this.released) return { ok: false, records: [] };
    this.consumed = true;
    const capacity = batch as RawReceiveBatch;
    const records = capacity.records;
    records.length = 0;
    let parts = 0;
    const prefix = this.claim.records;
    const count = prefix?.length ?? 1;
    for (let index = 0; index < count; index += 1) {
      const record = this.claim.record ?? prefix![index]!;
      let decoded: ReceiveRecord;
      try {
        decoded = decodeMultipartRecord(this.runtime, record);
      } catch (error) {
        record.applicationJob?.close();
        record.ingress?.boundSessionReservation?.release();
        // A publish that ends here is no longer the Spot's work, so no relocation takes it over.
        (record.stateful as ServiceStatefulMailboxData | undefined)?.publishTurn?.take();
        if (error instanceof ServiceWireProtocolError) {
          this.runtime.mailbox.releaseClaimedPayload(record);
          continue;
        }
        this.runtime.mailbox.releaseClaimedPayload(record);
        this.remaining = prefix?.slice(index + 1);
        // Nothing was transferred to the receive caller when decoding throws.
        // Earlier records therefore still belong to this failed batch.
        for (const decoded of records) {
          for (const part of decoded.parts) part.close();
          decoded.publishTurn?.take();
          decoded.releaseRetainedIngress?.();
        }
        throw error;
      }
      const nextParts = decoded.parts.length;
      if (records.length >= capacity.messageCapacity || parts + nextParts > capacity.partCapacity) {
        for (const part of decoded.parts) part.close();
        this.remaining = prefix?.slice(index) ?? [record];
        break;
      }
      parts += nextParts;
      records.push(decoded);
      this.runtime.mailbox.releaseClaimedPayload(record);
    }
    return { ok: records.length > 0, records };
  }

  release(): void {
    if (this.released) return;
    this.released = true;
    if (!this.consumed) this.remaining = this.claim.records ?? [this.claim.record!];
    this.runtime.mailbox.release(this.claim, this.remaining);
  }
}

function completionRecord(
  operationId: MeshOperationId,
  operationKind: number,
  result: RawServiceRequestResult | ServiceStatefulResult
): ReceiveRecord {
  const payload = result.payload;
  return {
    kind: ReceiveKind.Completion,
    domain: ReadyDomain.Infrastructure,
    sourceNodeRid: null,
    sourceSpotId: null,
    sourceBindingGeneration: 0n,
    sourceActor: null,
    operationId,
    operationKind,
    channelName: null,
    topic: null,
    applicationMetadata: null,
    kindData: 'kindData' in result ? (result.kindData ?? null) : null,
    terminalResult: result.terminalResult,
    failureCode: result.failureCode,
    ...('cause' in result && result.cause !== undefined ? { cause: result.cause } : {}),
    ...('failureMessage' in result && result.failureMessage !== undefined
      ? { failureMessage: result.failureMessage }
      : {}),
    parts:
      payload === undefined
        ? []
        : payload.contentType === MULTIPART_CONTENT_TYPE
          ? decodeMultipart(payload.payload)
          : [ZLinkBufferMessage.from(payload.payload)],
    reply: replyInvalidState,
    replyActorJoin: replyActorJoinNotSupported
  };
}

function decodeMultipartRecord(
  runtime: RawServiceMeshRuntime,
  record: ServiceMailboxRecord
): ReceiveRecord {
  if (record.completion !== undefined) return record.completion;
  const stateful = statefulMailboxData(record);
  if (stateful !== undefined) {
    return decodeStatefulRecord(record, stateful);
  }
  if (record.domain === 'infrastructure') {
    const request = record.requestSequence !== undefined && record.sourceRoutingId !== undefined;
    return {
      kind: request ? ReceiveKind.NodeRequest : ReceiveKind.NodeSend,
      domain: readyDomain(record.domain),
      sourceNodeRid: (record.sourceRoutingId as RoutingId | undefined) ?? null,
      sourceNodeGeneration: record.sourceNodeGeneration,
      sourceSpotId: null,
      sourceBindingGeneration: 0n,
      sourceActor: null,
      operationId: { high: 0n, low: record.requestSequence ?? 0n },
      operationKind: request ? OperationKind.NodeRequest : 0,
      channelName: null,
      topic: null,
      applicationMetadata: null,
      packetName: undefined,
      contentType: undefined,
      kindData: null,
      terminalResult: 0,
      failureCode: ServiceWireFrameworkErrorCode.none,
      ...receiveIngressLifecycle(record),
      commandId: record.ingress?.command,
      serviceIngress: record.ingress,
      parts: record.parts.map((part) =>
        ZLinkBufferMessage.fromOwned(
          Buffer.isBuffer(part) ? part : Buffer.from(part.buffer, part.byteOffset, part.byteLength)
        )
      ),
      reply(parts) {
        if (!request) return SubmitResult.InvalidState;
        const values = Array.isArray(parts) ? parts : [parts];
        if (values.length === 0) return SubmitResult.InvalidState;
        runtime.replyService(
          record as Parameters<RawServiceMeshRuntime['replyService']>[0],
          values.map(messagePayloadView)
        );
        return SubmitResult.Ok;
      },
      replyActorJoin: replyActorJoinNotSupported
    };
  }
  const command = record.command;
  const descriptor = record.payloadDescriptor;
  const payload = record.parts.at(1);
  if (descriptor === undefined || payload === undefined) {
    throw new ServiceWireProtocolError('Application payload requires a descriptor and a frame.');
  }
  const parts = decodeApplicationParts(descriptor, payload);
  const channelName = record.owner.startsWith('channel:')
    ? record.owner.slice('channel:'.length)
    : null;
  const operationId =
    record.correlation === undefined
      ? { high: 0n, low: 0n }
      : { high: 1n, low: record.correlation };
  const kind =
    command === ServiceWireCommand.nodeSend
      ? ReceiveKind.NodeSend
      : command === ServiceWireCommand.nodeRequest
        ? ReceiveKind.NodeRequest
        : command === ServiceWireCommand.channelSend
          ? ReceiveKind.ChannelSend
          : ReceiveKind.ChannelRequest;
  const operationKind =
    kind === ReceiveKind.NodeRequest
      ? OperationKind.NodeRequest
      : kind === ReceiveKind.ChannelRequest
        ? OperationKind.ChannelRequest
        : 0;
  const applicationJob = record.applicationJob;
  return {
    kind,
    commandId: command,
    domain: readyDomain(record.domain),
    sourceNodeRid: (record.sourceRoutingId as RoutingId | undefined) ?? null,
    sourceSpotId: null,
    sourceBindingGeneration: 0n,
    sourceActor: null,
    operationId,
    operationKind,
    channelName,
    topic: null,
    applicationMetadata: null,
    receivedAt: record.receivedAt,
    packetName: descriptor.packetName,
    contentType: descriptor.contentType,
    kindData: null,
    terminalResult: 0,
    failureCode: ServiceWireFrameworkErrorCode.none,
    applicationJobPermit: applicationJob,
    releaseRetainedIngress: applicationJob === undefined ? undefined : releaseRecordApplicationJob,
    parts,
    reply(parts) {
      if (record.correlation === undefined) return SubmitResult.InvalidState;
      runtime.reply(record, prepareMultipartApplicationFrame(parts));
      return SubmitResult.Ok;
    },
    replyActorJoin: replyActorJoinNotSupported
  };
}

/** Shared by every ordinary record: the record's own permit lease is its retained ingress. */
function releaseRecordApplicationJob(this: {
  readonly applicationJobPermit?: import('../../application-jobs/contracts').ApplicationJobPermitPort;
}): void {
  (
    this.applicationJobPermit as
      | import('../../application-jobs/application-ingress-record-owner').ApplicationJobRecordLease
      | undefined
  )?.close();
}

function replyInvalidState(): SubmitResultValue {
  return SubmitResult.InvalidState;
}

function replyActorJoinNotSupported(): SubmitResultValue {
  return SubmitResult.NotSupported;
}

export function decodeRelocatedSpotRecord(
  frozen: import('../../foundation/service-stateful-wire-codec').ServiceWireFrozenRecord,
  spotId: string,
  reply: NonNullable<ServiceStatefulMailboxData['reply']>,
  spotTargetAdmission: NonNullable<ServiceStatefulMailboxData['spotTargetAdmission']>
): ReceiveRecord {
  const { instanceSpot, publish, replyRouteId } = frozen;
  const payload = frozen.applicationPayload!;
  const mailbox: ServiceMailboxRecord = {
    owner: `spot:${spotId}`,
    domain: 'application',
    parts: [],
    sourceRoutingId: frozen.source.nodeRid,
    correlation: replyRouteId
  };
  const request = replyRouteId !== undefined;
  return {
    ...decodeStatefulRecord(
      mailbox,
      {
        receiveKind:
          instanceSpot !== undefined
            ? ReceiveKind.InstanceSpotActivation
            : publish !== undefined
              ? ReceiveKind.SpotMulticast
              : request
                ? ReceiveKind.SpotRequest
                : ReceiveKind.SpotSend,
        operationKind: frozen.operationKind,
        sourceSpotId: frozen.sourceSpotId,
        ...publish,
        activationRecord: instanceSpot,
        spotTargetAdmission,
        applicationMetadata: frozen.metadataFrame,
        ...(request ? { reply } : {})
      },
      {
        packetName: payload.packetName,
        contentType: payload.contentType,
        payload: payload.bytes
      }
    ),
    operationId: frozen.operationId
  };
}

function decodeStatefulRecord(
  record: ServiceMailboxRecord,
  stateful: ServiceStatefulMailboxData,
  relocatedApplication?: ServiceApplicationPayload
): ReceiveRecord {
  const payloadFrame = record.parts.length < 2 ? undefined : record.parts[1];
  const canonicalActorJoin =
    stateful.kindData?.kind === 'actorControl' &&
    stateful.kindData.canonicalActorJoin !== undefined;
  const canonicalActorJoinPayload =
    stateful.operationKind === OperationKind.ActorJoin &&
    stateful.canonicalApplicationPayload !== undefined;
  const application =
    relocatedApplication ??
    (canonicalActorJoinPayload
      ? stateful.canonicalApplicationPayload
      : payloadFrame === undefined || stateful.payloadDescriptor === undefined
        ? undefined
        : { ...stateful.payloadDescriptor, payload: payloadFrame });
  const operationId =
    record.correlation === undefined
      ? { high: 0n, low: 0n }
      : { high: ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE, low: record.correlation };
  const ingressLifecycle = receiveIngressLifecycle(record);
  return {
    kind: stateful.receiveKind,
    get requestSource() {
      return record.requestSource;
    },
    prepareDispatch:
      record.sourcePreparationOwner === undefined ? undefined : prepareStatefulMailboxDispatch,
    ...(stateful.spotTargetAdmission === undefined
      ? {}
      : {
          spotTargetAdmission: stateful.spotTargetAdmission
        }),
    ...(stateful.publishTurn === undefined ? {} : { publishTurn: stateful.publishTurn }),
    statefulMailboxRecord: record,
    acceptedObjectWork:
      record.domain === 'application' &&
      (stateful.receiveKind === ReceiveKind.SpotSend ||
        stateful.receiveKind === ReceiveKind.SpotRequest ||
        stateful.receiveKind === ReceiveKind.SpotMulticast ||
        stateful.receiveKind === ReceiveKind.ActorSend ||
        stateful.receiveKind === ReceiveKind.ActorRequest),
    commandId: record.ingress?.command,
    domain: readyDomain(record.domain),
    sourceNodeRid: (record.sourceRoutingId as RoutingId | undefined) ?? null,
    sourceSpotId: (stateful.sourceSpotId as RoutingId | undefined) ?? null,
    sourceBindingGeneration: stateful.sourceBindingGeneration ?? 0n,
    sourceActor: stateful.sourceActor ?? null,
    operationId,
    operationKind: stateful.operationKind,
    channelName: stateful.channelName ?? null,
    topic: stateful.topic ?? null,
    applicationMetadata: stateful.applicationMetadata ?? null,
    ...(application === undefined
      ? {}
      : {
          packetName: application.packetName,
          contentType: application.contentType
        }),
    kindData: stateful.kindData ?? null,
    terminalResult: 0,
    failureCode: ServiceWireFrameworkErrorCode.none,
    ...ingressLifecycle,
    parts:
      application === undefined
        ? []
        : canonicalActorJoinPayload
          ? [Message.from(application.payload)]
          : decodeMultipart(application.payload),
    ...(stateful.isPending === undefined ? {} : { isPending: stateful.isPending }),
    ...(stateful.deadlineUnixMs === undefined ? {} : { deadlineUnixMs: stateful.deadlineUnixMs }),
    ...(stateful.activationRecord === undefined
      ? {}
      : { activationRecord: stateful.activationRecord }),
    ...(stateful.messageFollowOrigin === undefined
      ? {}
      : { messageFollowOrigin: stateful.messageFollowOrigin }),
    ...(stateful.onTerminalCompletion === undefined
      ? {}
      : { onTerminalCompletion: stateful.onTerminalCompletion }),
    reply(parts) {
      if (stateful.reply === undefined) return SubmitResult.InvalidState;
      return stateful.reply(RequestResult.Ok, 0, encodeMultipart(parts))
        ? SubmitResult.Ok
        : SubmitResult.InvalidState;
    },
    replyActorJoin(joinResult, parts, _flags, _replyContentType) {
      if (stateful.reply === undefined || stateful.targetSpot === undefined) {
        return SubmitResult.InvalidState;
      }
      const membershipEpoch =
        stateful.kindData?.kind === 'actorControl'
          ? stateful.kindData.currentMembershipEpoch
          : undefined;
      if (joinResult === 0 && membershipEpoch === undefined) {
        return SubmitResult.InvalidState;
      }
      const replyParts = Array.isArray(parts) ? parts : [parts];
      if (canonicalActorJoin && replyParts.length > 1) {
        return SubmitResult.InvalidState;
      }
      const replyPayload = replyParts.length === 0 ? undefined : encodeMultipart(replyParts);
      const accepted = stateful.reply(RequestResult.Ok, 0, replyPayload, {
        kind: 'actorJoin',
        joinResult: joinResult === 0 ? 0 : 1,
        spot: stateful.targetSpot,
        ...(membershipEpoch === undefined ? {} : { membershipEpoch }),
        // Spec 15 §4.2: the accepted admission reply carries the target's
        // valid receive chunk cap for this join's relocation state chunks —
        // a conservative, recompute-stable bound (never lowered).
        ...(joinResult === 0
          ? { receiveChunkLimitBytes: ACTOR_JOIN_ADVERTISED_RECEIVE_CHUNK_LIMIT_BYTES }
          : {})
      });
      return accepted ? SubmitResult.Ok : SubmitResult.InvalidState;
    },
    replyFailure(terminalResult, failureCode, tail) {
      if (stateful.reply === undefined) return SubmitResult.InvalidState;
      return stateful.reply(terminalResult, failureCode, undefined, tail)
        ? SubmitResult.Ok
        : SubmitResult.InvalidState;
    }
  };
}

function receiveIngressLifecycle(record: ServiceMailboxRecord): {
  readonly receivedAt?: Date;
  readonly applicationJobPermit?: import('../../application-jobs/contracts').ApplicationJobPermitPort;
  readonly takeBoundSessionReservation?: () =>
    | import('../../foundation/service-stateful-runtime').ServiceBoundSessionSubmissionReservation
    | undefined;
  readonly releaseRetainedIngress?: () => void;
} {
  const applicationJob = record.applicationJob;
  let boundSessionReservation = record.ingress?.boundSessionReservation;
  const takeBoundSessionReservation =
    boundSessionReservation === undefined
      ? undefined
      : () => {
          const current = boundSessionReservation;
          boundSessionReservation = undefined;
          if (record.ingress !== undefined && record.ingress.boundSessionReservation === current) {
            record.ingress.boundSessionReservation = undefined;
          }
          return current;
        };
  const releaseRetainedIngress =
    applicationJob === undefined && boundSessionReservation === undefined
      ? undefined
      : () => {
          applicationJob?.close();
          takeBoundSessionReservation?.()?.release();
        };
  return {
    ...(record.receivedAt === undefined ? {} : { receivedAt: record.receivedAt }),
    ...(applicationJob === undefined ? {} : { applicationJobPermit: applicationJob }),
    ...(takeBoundSessionReservation === undefined ? {} : { takeBoundSessionReservation }),
    ...(releaseRetainedIngress === undefined ? {} : { releaseRetainedIngress })
  };
}

function prepareStatefulMailboxDispatch(
  this: import('../../foundation/service-runtime-contracts').ReceiveRecord,
  signal: AbortSignal
): boolean | Promise<boolean> {
  const mailboxRecord = this.statefulMailboxRecord;
  const owner = mailboxRecord?.sourcePreparationOwner;
  return mailboxRecord === undefined || owner === undefined
    ? true
    : owner.prepareDispatch(mailboxRecord, signal);
}

function readyOwner(
  owner: string,
  nodeRid: string,
  stateful: ServiceStatefulRuntime | undefined,
  domain: ServiceMailboxDomain
): ReadyRecord {
  if (owner.startsWith('spot:')) {
    return {
      ownerKind: ReadyOwnerKind.Spot,
      domain: readyDomain(domain),
      ordinaryIngressPreAdmitted: domain === 'application',
      spotId: owner.slice('spot:'.length),
      actor: null
    };
  }
  if (owner.startsWith('actor:')) {
    const separator = owner.indexOf('\0', 'actor:'.length);
    const actorId =
      separator < 0 ? owner.slice('actor:'.length) : owner.slice('actor:'.length, separator);
    const generation = separator < 0 ? 0n : BigInt(owner.slice(separator + 1));
    const current = stateful?.actor(actorId);
    return {
      ownerKind: ReadyOwnerKind.Actor,
      domain: readyDomain(domain),
      ordinaryIngressPreAdmitted: domain === 'application',
      spotId: current?.spot.spotId ?? null,
      actor: current?.ref ?? {
        nodeRid,
        actorId,
        generation
      }
    };
  }
  return {
    ownerKind: ReadyOwnerKind.Node,
    domain: readyDomain(domain),
    ordinaryIngressPreAdmitted: domain === 'application',
    spotId: null,
    actor: null
  };
}

function readyDomain(domain: ServiceMailboxDomain): number {
  return domain === 'infrastructure' ? ReadyDomain.Infrastructure : ReadyDomain.Application;
}

/**
 * The one classification of a failed node/channel/stateful request into its
 * completion terminal. A binding REQUEST result is Core's decision and is kept
 * as is; a submit failure is classified from its submission or completion phase.
 * A reply that could not be decoded is a protocol
 * failure (spec 32-framework-error-model:91-92). The failure code is a wire
 * code, so a Core result carries no Framework failure code.
 */
export function requestFailureResult(error: unknown): RawServiceRequestResult {
  const failure = translateBindingResultError(error);
  if (isZLinkBackendResultError(failure)) {
    return {
      terminalResult:
        failure.operation === 'request'
          ? failure.result
          : submitToRequestResult(failure.result, failure.phase),
      failureCode: ServiceWireFrameworkErrorCode.none,
      cause: failure
    };
  }
  // The schema requires a Framework failure code for ProtocolError.
  if (failure instanceof ServiceWireProtocolError) {
    return {
      terminalResult: RequestResult.ProtocolError,
      failureCode: ServiceWireFrameworkErrorCode.requestProtocolError
    };
  }
  if (failure instanceof ZLinkFrameworkException) {
    return internalFrameworkWireReply(failure);
  }
  if (failure instanceof OperationTimeoutError) {
    return {
      terminalResult: RequestResult.TimedOut,
      failureCode: ServiceWireFrameworkErrorCode.none
    };
  }
  if (failure instanceof OperationCancelledError) {
    return {
      terminalResult: RequestResult.NotConnected,
      failureCode: ServiceWireFrameworkErrorCode.none
    };
  }
  return {
    terminalResult: RequestResult.InternalError,
    failureCode: ServiceWireFrameworkErrorCode.requestFailed,
    cause: failure
  };
}

function encodeMultipart(parts: MessageLike | readonly MessageLike[]) {
  const values = Array.isArray(parts) ? parts : [parts];
  if (values.length === 0) throw new TypeError('Multipart payload must contain at least one part.');
  return {
    packetName: MULTIPART_PACKET_NAME,
    contentType: MULTIPART_CONTENT_TYPE,
    payload: encodeMultipartPayload(values.map(messagePayloadView))
  };
}

function encodeMultipartApplicationFrame(
  parts: MessageLike | readonly MessageLike[]
): ServiceApplicationPayload {
  const values = Array.isArray(parts) ? parts : [parts];
  const packed = borrowPackedMultipartApplicationFrame(values);
  return packed === undefined
    ? encodeMultipart(parts)
    : { packetName: MULTIPART_PACKET_NAME, contentType: MULTIPART_CONTENT_TYPE, payload: packed };
}

function prepareMultipartApplicationFrame(parts: MessageLike | readonly MessageLike[]) {
  const values = Array.isArray(parts) ? parts : [parts];
  return {
    packetName: MULTIPART_PACKET_NAME,
    contentType: MULTIPART_CONTENT_TYPE,
    payload:
      packedMultipartWriter(values) ?? prepareMultipartPayload(values.map(messagePayloadView))
  };
}

function decodeApplicationParts(
  descriptor: Omit<ServiceApplicationPayload, 'payload'>,
  payload: Uint8Array
): FrameworkMessage[] {
  return descriptor.packetName === MULTIPART_PACKET_NAME &&
    descriptor.contentType === MULTIPART_CONTENT_TYPE
    ? decodeMultipart(payload)
    : [
        ZLinkBufferMessage.fromOwned(
          Buffer.isBuffer(payload)
            ? payload
            : Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength)
        )
      ];
}

function decodeMultipart(payload: Uint8Array): FrameworkMessage[] {
  return decodeMultipartParts(payload, ZLinkBufferMessage.fromOwned, closeMultipartMessage);
}

function closeMultipartMessage(part: FrameworkMessage): void {
  part.close();
}

function borrowMultipartPart(part: Buffer): Buffer {
  return part;
}

function messagePayloadView(value: MessageLike): Uint8Array | string {
  if (typeof value === 'object' && 'data' in value) {
    return value.data();
  }
  return value;
}

function requireRawReadyBatch(batch: ReadyBatch): RawReadyBatch {
  if (!(batch instanceof RawReadyBatch))
    throw new TypeError('Ready batch belongs to another backend.');
  return batch;
}

function stateCode(state: ServiceNodeDescriptor['state']): MeshNodeRuntimeState {
  switch (state) {
    case 'preparing':
      return MeshNodeRuntimeState.Preparing;
    case 'serving':
      return MeshNodeRuntimeState.Serving;
    case 'retiring':
      return MeshNodeRuntimeState.Retiring;
    case 'draining':
      return MeshNodeRuntimeState.Draining;
    case 'stopped':
      return MeshNodeRuntimeState.Stopped;
    case 'error':
      return MeshNodeRuntimeState.Error;
  }
}

function peerStateCode(state: ServiceNodeDescriptor['state']): number {
  switch (state) {
    case 'preparing':
      return MeshPeerRuntimeState.Preparing;
    case 'serving':
    case 'retiring':
      return MeshPeerRuntimeState.Serving;
    case 'draining':
      return MeshPeerRuntimeState.Draining;
    case 'stopped':
    case 'error':
      return MeshPeerRuntimeState.Closed;
  }
}

function createLifecycleGeneration(): bigint {
  // Node's public Spot context exposes this lifecycle token as a number. Keep
  // the opaque equality token within the exact range that surface can carry;
  // lifecycle ordering is never inferred from its numeric value.
  const generation = randomBytes(8).readBigUInt64BE() & BigInt(Number.MAX_SAFE_INTEGER);
  return generation === 0n ? 1n : generation;
}

function requirePositivePlacementValue(value: number, name: string): number {
  if (!isValidPositiveCapacity(value)) {
    throw new RangeError(`${name} must be an integer in 1..${ZLINK_MAX_CAPACITY}.`);
  }
  return value;
}

function requirePublicWeight(value: number, name: string): number {
  if (!isValidPublicWeight(value)) {
    throw new RangeError(`${name} must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`);
  }
  return value;
}

enum RouteMeshPeerSource {
  Admitted,
  NotRequired,
  Disconnected,
  LocationOnly
}

type RouteMeshPeerRowVisitor = (
  rid: string,
  source: RouteMeshPeerSource,
  descriptor: ServiceNodeDescriptor | undefined,
  intentId: bigint,
  endpoint: string
) => boolean;

function compareRouteMeshPeerOrder(
  leftRid: string,
  leftSource: RouteMeshPeerSource,
  leftIntent: bigint,
  rightRid: string,
  rightSource: RouteMeshPeerSource,
  rightIntent: bigint
): number {
  if (leftSource !== rightSource) return leftSource - rightSource;
  if (leftSource === RouteMeshPeerSource.Disconnected) {
    return leftIntent < rightIntent ? -1 : leftIntent > rightIntent ? 1 : 0;
  }
  return leftRid < rightRid ? -1 : leftRid > rightRid ? 1 : 0;
}

function routeMeshPeerLowerBound(
  peers: readonly { readonly nodeRid: string }[],
  rid: string
): number {
  let first = 0;
  let end = peers.length;
  while (first < end) {
    const middle = first + Math.floor((end - first) / 2);
    if (routingIdKey(peers[middle]!.nodeRid).localeCompare(routingIdKey(rid)) < 0)
      first = middle + 1;
    else end = middle;
  }
  return first;
}
