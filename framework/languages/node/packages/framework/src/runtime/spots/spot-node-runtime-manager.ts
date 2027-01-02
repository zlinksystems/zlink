import { createServiceMetadata } from '../foundation/service-metadata-codec';
import type { SpotClosingDeadline } from './spot-closing';
import { creationPreparationError } from '../creation-preparation-error';
import { resolveSpotNodeObjectRole } from '../../contracts/Configuration/RegistrationNormalizers';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { startActorTeardown } from '../actors/actor-runtime-state';
import type { RequestRuntime } from '../foundation/request-runtime';
import type { ZLinkMeshDispatchAdmission } from '../admission';
import type { ApplicationJobOrigin } from '../application-jobs/contracts';
import { RuntimeDisposal } from '../disposal';
import { randomUUID } from 'node:crypto';
import {
  type ActorRef,
  type RoutingId,
  type Type,
  type ZLinkActor,
  type ZLinkChannelClient,
  type ZLinkFanoutClient,
  type ZLinkMeshNodeDescriptor,
  type ZLinkMessage,
  type ZLinkMessageSerializer,
  type ZLinkSpotPublisherClient,
  ZLinkFrameworkException,
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { DEFAULT_ACTIVATION_CONCURRENCY_LIMIT } from '../../contracts/Configuration/InternalDefaults';
import {
  ZLINK_DEFAULT_PUBLIC_WEIGHT,
  ZLINK_MAX_CAPACITY,
  ZLINK_MAX_PUBLIC_WEIGHT,
  isValidPublicWeight
} from '../../contracts/Configuration/RegistrationBuilderPolicy';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { ZLinkLocationWriteIntent, ZLinkLocationWriteStatus } from '../../contracts/Locations';
import { ZLinkInternalMeshNodeWriteIntent } from '../locations/domain-store-contract';
import { ZLinkOwnerLeaseReleaseDelayPendingError } from '../locations/owner-lease-release-delay';
import type { ZLinkLocationOptionOverrides } from '../../contracts/Locations/Options';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations/Writes';
import { createAbortError } from '../abort';
import type { ZLinkActivationConcurrency } from '../activation-admission';
import type { ZLinkRemoteBoundSessionTarget } from '../actors';
import type { ZLinkActorHandoffPacket } from '../actors/actor-handoff';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import type {
  ZLinkBackendAdapterFactory,
  ZLinkBackendContext,
  ZLinkBackendMeshNode,
  ZLinkBackendSpotNode
} from '../backend/contracts';
import { ZLinkMeshCompletionTable } from '../backend/mesh-completion-table';
import { ZLinkMeshDispatchPump } from '../backend/mesh-dispatch-pump';
import { SubmitResult, isZLinkBackendResultError } from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { requireUniqueRouteMeshChannel, resolveChannelRoute } from '../channels/channel-clients';
import {
  decodeChannelEnvelope,
  decodeChannelPayload,
  encodeChannelErrorReplyParts,
  encodeChannelPublishEnvelopeParts,
  encodeChannelReplyParts
} from '../channels/channel-envelope';
import { type ZLinkFrameworkRegistration, type ZLinkSpotNodeOptions } from '../configuration';
import type { ZLinkRuntimeEventPublisher } from '../diagnostics';
import { runWithOutboundFlow } from '../diagnostics/flow-context';
import type { ZLinkListenerRecords } from '../foundation/listener-records';
import {
  type ZLinkMessageFollowOrigin,
  ReceiveKind,
  type ReadyRecord,
  type ReceiveRecord
} from '../foundation/service-runtime-contracts';

import type { ServiceMessageFollowRecord } from '../foundation/service-stateful-wire-codec';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../host/application-job-queue';
import {
  ZLinkAutoConnectLoop,
  ZLinkAutoConnectReconciler,
  ZLinkLocationRuntime,
  type ZLinkLocationEventSink,
  type ZLinkLocationRuntimeStores
} from '../locations';
import {
  classifySubmitResult,
  ZLinkSubmitStatus,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import {
  decodeRoutingId,
  encodeRoutingIdStorageHex,
  routingIdsEqual,
  toBackendRoutingId
} from '../routing-id';
import type { ZLinkDetachedTaskRunner } from './spot-actor-join-dispatch';
import { reportActorJoinCallbackFailure } from './spot-actor-membership';
import { ZLinkEntrySpotActivation } from './spot-entry-activation';
import type { ZLinkActorPacketDelivery } from './spot-actor-packet-dispatch';
import {
  createSpotNodeLocationAutoConnectContext,
  spotNodeAutoConnectCapability,
  type ZLinkSpotNodeLocationAutoConnectContext
} from './spot-node-autoconnect';
import type { ZLinkSpotAddressTransport, ZLinkSpotRoutedTransport } from './spot-outbound';
import type { ZLinkSpotRouteResolver } from './spot-routing-internal';
import type {
  ZLinkEntryActorRuntime,
  ZLinkSpotActorHandoffRuntime,
  ZLinkSpotBoundSessionRuntime
} from './spot-runtime-ports';

import { ZLinkMeshNodeDescriptorConflictException } from '../locations/descriptor-publication';
export { ZLinkMeshNodeDescriptorConflictException } from '../locations/descriptor-publication';

const MESH_ROUTER_SHUTDOWN_LINGER_MS = 1_000;

function computeGracefulRouterLingerMs(deadline?: {
  readonly wallTime: Date;
  readonly signal: AbortSignal;
}): number {
  if (deadline === undefined || deadline.signal.aborted) return 0;
  const remainingMs = deadline.wallTime.getTime() - Date.now();
  if (remainingMs < 1) return 0;
  return Math.min(MESH_ROUTER_SHUTDOWN_LINGER_MS, Math.floor(remainingMs));
}

const DEFAULT_SPOT_NODE_SHUTDOWN_TIMEOUT_MS = 1000;

const ZLINK_SEND_DONT_WAIT = 1;

//  Shared default for the dominant no-metadata call; avoids a Map allocation
//  per outbound operation.
const EMPTY_SPOT_METADATA: ReadonlyMap<string, string> = new Map();

export interface ZLinkSpotNodeRuntimeManagerOptions {
  readonly diagnosticLease?: ZLinkTelemetryLease;
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly requests?: RequestRuntime;
  readonly admission?: import('../admission').ZLinkRuntimeAdmissionGate;
  readonly errorSink: import('../diagnostics/dispatch-error-port').ZLinkDispatchErrorSink;
  readonly listenerRecords?: ZLinkListenerRecords;
  readonly registration: ZLinkFrameworkRegistration;
  readonly primaryMeshName?: string;
  readonly backendAdapterFactory: ZLinkBackendAdapterFactory;
  readonly context: ZLinkBackendContext;
  readonly channelClient?: ZLinkChannelClient;
  readonly fanoutClient?: ZLinkFanoutClient;
  readonly spotPublisherClient?: ZLinkSpotPublisherClient;
  readonly spotRouteResolver?: ZLinkSpotRouteResolver;
  readonly routedTransport?: ZLinkSpotRoutedTransport;
  readonly addressTransport?: ZLinkSpotAddressTransport;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly runtimeEventPublisher?: ZLinkRuntimeEventPublisher;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly entryActorRuntime?: ZLinkEntryActorRuntime;
  readonly boundSessionRuntime?: ZLinkSpotBoundSessionRuntime;
  readonly actorHandoffRuntime?: ZLinkSpotActorHandoffRuntime;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
  readonly applicationJobQueue?: ApplicationJobQueue;
  readonly applicationJobReceiveFlowFailureSink?: (error: unknown) => void;
  readonly peerAdmissionSealed?: (meshName: string) => boolean;
  readonly preSubmitAbortSignal?: () => AbortSignal | undefined;
  readonly applicationPreSubmitAbortSignal?: () => AbortSignal | undefined;
  readonly meshRecordDispatcher?: (
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ) => void | Promise<void>;
  readonly routeActorJoinIngress?: (
    meshName: string,
    ...args: Parameters<
      import('../foundation/service-stateful-runtime').ZLinkActorJoinIngressRouter
    >
  ) => boolean;
  readonly relocationRequestAdmission?: (
    meshName: string,
    request: import('../foundation/service-stateful-runtime').ServiceRelocationRequest
  ) =>
    import('../foundation/service-stateful-runtime').ServiceRelocationRequestAdmission | undefined;
  readonly messageFollowReceiver?: (record: ServiceMessageFollowRecord) => void;
  /** MeshNode §5.1 activation admission record; the descriptor projects it for placement. */
  readonly activationConcurrency?: (meshName: string) => ZLinkActivationConcurrency;
}

export class ZLinkSpotNodeRuntimeManager {
  readonly meshNodes = new Map<string, ZLinkBackendMeshNode>();
  private readonly meshNodeIdentities = new Map<
    string,
    { readonly routingId: RoutingId; readonly lifecycleGeneration: bigint }
  >();
  private readonly meshPumps = new Map<string, ZLinkMeshDispatchPump>();
  private readonly meshCompletions = new Map<string, ZLinkMeshCompletionTable>();
  readonly entryActivations = new Map<string, ZLinkEntrySpotActivation>();
  private readonly entryActivationStarts = new Map<string, Promise<void>>();
  private readonly publishers = new Map<
    string,
    ReturnType<ZLinkBackendMeshNode['createPublisher']>
  >();
  private readonly disposal = new RuntimeDisposal();
  private readonly autoConnectLoops: ZLinkAutoConnectLoop[] = [];
  private readonly unsubscribeTargetCandidateChanges: (() => void)[] = [];
  private readonly publishedMeshNodeDescriptors = new Map<string, ZLinkMeshNodeDescriptor>();
  private unsubscribeStallConfirmation?: () => void;
  private unsubscribeStoreReplaced?: () => void;
  private unsubscribePeerOwnerReadObserver?: () => void;
  // Keep the revision source separate from the cached Store row. A new owner
  // lease may require a NewClaim against an empty Store, while peers still
  // retain the monotonic revision from this MeshNode lifecycle.
  private readonly descriptorRevisionByMesh = new Map<string, bigint>();
  private readonly runtimePlacementWeights = new Map<string, number>();
  private readonly runtimeChannelWeights = new Map<string, Map<string, number>>();
  private readonly entrySpotIds = new Map<string, string>();
  private runtimeWeightPublication = Promise.resolve();
  statePublication = Promise.resolve();
  locationAutoConnect?: ZLinkSpotNodeLocationAutoConnectContext;
  private readonly applicationJobQueue: ApplicationJobQueue;

  constructor(readonly options: ZLinkSpotNodeRuntimeManagerOptions) {
    if ((options.detachedTaskRunner as unknown) === undefined) {
      throw new ZLinkConfigurationException('Spot node runtime requires a detached task runner.');
    }
    this.applicationJobQueue =
      options.applicationJobQueue ??
      new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  }

  createTopicMessage() {
    return this.options.backendAdapterFactory.createTopicMessage();
  }

  configureLocationAutoConnect(
    runtime: ZLinkLocationRuntime,
    stores: ZLinkLocationRuntimeStores,
    options: ZLinkLocationOptionOverrides,
    events?: ZLinkLocationEventSink
  ): void {
    this.releaseLocationAutoConnectBindings();
    const location = createSpotNodeLocationAutoConnectContext(
      runtime,
      stores,
      options,
      events,
      (meshName, descriptors) =>
        this.meshNodes.get(meshName)?.refreshSessionOwnerLeases?.(descriptors),
      (meshName) => {
        const token = runtime.currentOwnerToken;
        if (token === undefined) return undefined;
        let identity = this.meshNodeIdentities.get(meshName);
        if (identity === undefined) {
          const node = this.meshNodes.get(meshName);
          if (node === undefined) return undefined;
          const status = node.status();
          identity = {
            routingId: status.routingId,
            lifecycleGeneration: status.lifecycleGeneration
          };
          this.meshNodeIdentities.set(meshName, identity);
        }
        return {
          ownerId: token.ownerId,
          leaseGeneration: token.leaseGeneration,
          nodeRid: identity.routingId,
          nodeGeneration: identity.lifecycleGeneration
        };
      }
    );
    this.locationAutoConnect = location;
    this.unsubscribePeerOwnerReadObserver = location.detachPeerOwnerReadObserver;
    const replaceable = runtime as { onStoreReplaced?(handler: () => void): () => void };
    this.unsubscribeStoreReplaced = replaceable.onStoreReplaced?.(() => {
      location.requestSources.clear();
    });
    for (const [meshName, node] of this.meshNodes.entries()) {
      node.attachStoreContacts?.({
        directNews: () => runtime.directNews(),
        confirmation: () => runtime.confirmation(),
        peerReady: (connection: string) => runtime.peerReady(connection),
        peerClosed: (connection: string) => runtime.peerClosed(connection),
        probeAcknowledged: (
          connection: string,
          confirmation: number,
          news: ReturnType<ZLinkLocationRuntime['directNews']>
        ) => runtime.probeAcknowledged(connection, confirmation, news),
        peerAdmitted: (nodeRid, nodeGeneration) =>
          location.requestSources.prefetch(meshName, nodeRid, nodeGeneration)
      });
    }
    const stallAware = runtime as { onStallConfirmation?(handler: () => void): () => void };
    this.unsubscribeStallConfirmation = stallAware.onStallConfirmation?.(() => {
      for (const node of this.meshNodes.values()) {
        node.renewConfirmationProbes?.();
      }
    });
  }

  async requestPeerReconcile(meshName: string, peerRid: string): Promise<void> {
    await Promise.all(
      this.autoConnectLoops.map((loop) => loop.requestPeerReconcile(meshName, peerRid))
    );
  }

  async startLocationAutoConnect(signal?: AbortSignal): Promise<void> {
    const location = this.locationAutoConnect;
    if (location === undefined || this.autoConnectLoops.length > 0) {
      return;
    }
    try {
      for (const [spotNodeName, spotNode] of this.options.registration.spotNodes.entries()) {
        if (this.options.shutdownSignal?.() !== undefined) return;
        const node = this.meshNodes.get(spotNodeName);
        if (node === undefined) {
          continue;
        }
        const capability = spotNodeAutoConnectCapability(spotNodeName, spotNode, node, (target) =>
          location.requestSources.forgetTargetCandidate(
            spotNodeName,
            target.nodeRid,
            target.lifecycleGeneration,
            target.endpoint
          )
        );
        if (capability === undefined) continue;
        node.setRequestSourceAcceptance?.(
          (nodeRid, nodeGeneration, nodeRidStorageHex, sourceSignal) =>
            location.requestSources.accept(
              capability.local.meshName,
              nodeRid,
              nodeGeneration,
              nodeRidStorageHex,
              sourceSignal
            )
        );
        const reconciler = new ZLinkAutoConnectReconciler({
          local: capability.local,
          localRow: capability.localRow,
          runtime: location.runtime,
          peerResolver: location.resolver,
          executor: capability.executor,
          events: location.events,
          options: location.options,
          errorSink: this.options.errorSink
        });
        node.setTargetCandidateEligibility?.((nodeRoutingId, nodeGeneration) =>
          location.requestSources.isTargetCandidateEligible(
            capability.local.meshName,
            nodeRoutingId,
            nodeGeneration,
            reconciler.shouldDeferMissingTarget()
          )
        );
        node.onPeerDisconnected?.((nodeRoutingId, endpoint, nodeGeneration) => {
          location.requestSources.forgetTargetCandidate(
            capability.local.meshName,
            nodeRoutingId,
            nodeGeneration,
            endpoint
          );
        });
        this.unsubscribeTargetCandidateChanges.push(
          location.requestSources.onPlacementChanged(capability.local.meshName, () =>
            node.refreshTargetCandidates?.()
          )
        );
        this.unsubscribeTargetCandidateChanges.push(
          location.requestSources.bindRouteRetention(
            capability.local.meshName,
            (ridHex, nodeGeneration) => {
              const rid = decodeRoutingId('', ridHex);
              return (
                node.retainsPeerAdmission?.(rid, nodeGeneration) ??
                node.isPeerRouteReady?.(rid, nodeGeneration) === true
              );
            }
          )
        );
        node.setEndedAdmissionRemovedObserver?.((nodeRoutingId, lifecycleGeneration) => {
          location.requestSources.onEndedAdmissionRemoved(
            capability.local.meshName,
            encodeRoutingIdStorageHex(nodeRoutingId),
            lifecycleGeneration
          );
        });
        let deferred = reconciler.shouldDeferMissingTarget();
        const loop = new ZLinkAutoConnectLoop({
          reconciler,
          local: capability.local,
          options: location.options,
          changeStampStore: location.changeStampStore,
          leaseTracker: location.leaseTracker,
          onReconciled: () => {
            if (!reconciler.storeFailed && !reconciler.shouldDeferMissingTarget()) {
              node.retireMissingManualPeerAdmissions?.((nodeRoutingId, lifecycleGeneration) =>
                location.requestSources.isDescriptorMissingFromScan(
                  capability.local.meshName,
                  encodeRoutingIdStorageHex(nodeRoutingId),
                  lifecycleGeneration
                )
              );
            }
            location.requestSources.pruneDisconnectedTargetCandidates(
              capability.local.meshName,
              (nodeRoutingId, nodeGeneration) =>
                node.retainsPeerAdmission?.(nodeRoutingId, nodeGeneration) ??
                node.isPeerRouteReady?.(nodeRoutingId, nodeGeneration) === true
            );
            if (deferred !== reconciler.shouldDeferMissingTarget()) {
              deferred = reconciler.shouldDeferMissingTarget();
              node.refreshTargetCandidates?.();
            }
          },
          shutdownSignal: this.options.shutdownSignal
        });
        this.autoConnectLoops.push(loop);
        await loop.start(signal);
      }
    } catch (error) {
      await Promise.allSettled(this.autoConnectLoops.map((loop) => loop.stop(signal)));
      this.autoConnectLoops.length = 0;
      this.unsubscribeTargetCandidateChanges.splice(0).forEach((unsubscribe) => unsubscribe());
      throw error;
    }
  }

  async quiesceLocationAutoConnect(): Promise<void> {
    const shutdownSignal = this.options.shutdownSignal?.();
    await Promise.all(
      this.autoConnectLoops.map((loop) => loop.prepareTransportShutdown(shutdownSignal))
    );
  }

  async start(): Promise<void> {
    if (this.options.registration.spotNodes.size === 0) {
      return;
    }
    const meshAdapter = this.options.backendAdapterFactory.createMeshAdapter();
    for (const [spotNodeName, spotNode] of this.options.registration.spotNodes.entries()) {
      const configuredRoutingId = configuredRoutingIdFor(spotNode);
      const routingId =
        configuredRoutingId ?? `${spotNode.routingIdPrefix ?? spotNodeName}-${randomUUID()}`;
      const bind = spotNode.router?.bind;
      if (bind === undefined) {
        throw new ZLinkConfigurationException(
          `MeshNode '${spotNodeName}' requires a routing id and ROUTER bind endpoint.`
        );
      }
      const node = meshAdapter.createMeshNode(this.options.context, {
        diagnosticLease: this.options.diagnosticLease,
        meshName: spotNodeName,
        routingId,
        entrySpotId: this.entrySpotId(spotNodeName, spotNode),
        sendHighWaterMark: spotNode.router?.sendHighWaterMark,
        receiveHighWaterMark: spotNode.router?.receiveHighWaterMark,
        receiveTimeoutMs: spotNode.router?.receiveTimeoutMs,
        applicationJobQueue: this.applicationJobQueue,
        infrastructureTaskRunner: this.options.detachedTaskRunner,
        applicationJobReceiveFlowFailureSink: this.options.applicationJobReceiveFlowFailureSink,
        peerAdmissionSealed: () => this.options.peerAdmissionSealed?.(spotNodeName) ?? false,
        preSubmitAbortSignal: this.options.preSubmitAbortSignal?.(),
        applicationPreSubmitAbortSignal: this.options.applicationPreSubmitAbortSignal?.()
      });
      if (this.options.requests !== undefined) node.setRequestRuntime?.(this.options.requests);
      if (this.options.dispatchErrors !== undefined) {
        node.setDispatchErrorReporter?.(this.options.dispatchErrors, spotNodeName);
      }
      node.setDefaultRequestTimeoutMs?.(
        spotNode.requestTimeoutMs ?? this.options.registration.requestTimeoutMs
      );
      // Session-Actor binding §4: the Session owner identity comes from the
      // host's own descriptor or from a peer descriptor that passed the
      // Location runtime §4.1 owner lease check.
      node.setSessionOwnerDescriptors?.({
        local: () => {
          const runtime = this.locationAutoConnect?.runtime;
          const token = runtime?.currentOwnerToken;
          return token === undefined
            ? undefined
            : { ...token, previousLeaseGeneration: runtime?.previousOwnerLeaseGeneration };
        },
        peer: async (peerRid, peerGeneration) => {
          const location = this.locationAutoConnect;
          if (location === undefined) return undefined;
          const fence = await location.requestSources.accept(
            spotNodeName,
            peerRid,
            peerGeneration,
            encodeRoutingIdStorageHex(peerRid)
          );
          return fence === undefined
            ? undefined
            : { ownerId: fence.ownerId, leaseGeneration: fence.leaseGeneration };
        }
      });
      node.setMailboxRecordDroppedHandler?.((record) =>
        this.options.dispatchErrors?.report({
          surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
          messageKind: ZLinkDispatchMessageKind.Send,
          reason: ZLinkDispatchErrorReason.StaleTarget,
          action: ZLinkDispatchErrorAction.Drop,
          channelName: spotNodeName,
          error: new Error(
            `MeshNode '${spotNodeName}' no longer accepts ${record.kind} for '${record.owner}'.`
          )
        })
      );
      node.setProtocolErrorHandler?.((record) =>
        this.options.dispatchErrors?.report({
          surface: ZLinkDispatchErrorSurface.RouteMeshChannel,
          messageKind: record.request
            ? ZLinkDispatchMessageKind.Request
            : ZLinkDispatchMessageKind.Send,
          reason: ZLinkDispatchErrorReason.InvalidFrame,
          action: record.replied
            ? ZLinkDispatchErrorAction.ReplyError
            : ZLinkDispatchErrorAction.Drop,
          channelName: spotNodeName,
          sourceRid: record.sourceNodeRid,
          error: new Error(
            `MeshNode '${spotNodeName}' rejected an invalid service wire record from '${record.sourceNodeRid}'` +
              (record.command === undefined ? '.' : ` (command ${record.command}).`)
          )
        })
      );
      let pump: ZLinkMeshDispatchPump | undefined;
      const completions = new ZLinkMeshCompletionTable();
      try {
        node.setCompletionHandler((terminal, materialize) =>
          completions.complete(terminal, materialize)
        );
        node.setBind(bind);
        if (spotNode.router?.advertiseHost !== undefined) {
          node.setAdvertiseHost(spotNode.router.advertiseHost);
        }
        const actors = effectiveActorRegistrations(spotNode);
        const userSpots = effectiveUserSpotRegistrations(spotNode);
        const instanceSpots = effectiveInstanceSpotRegistrations(spotNode);
        node.configureObjectPlacement({
          role: resolveSpotNodeObjectRole(spotNode),
          placementWeight: spotNode.placementWeight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT,
          activeCapacityLimit: aggregatePlacementCapacity(
            spotNode.actorLimit ?? 0,
            spotNode.spotLimit ?? 0
          ),
          pendingCapacityLimit:
            spotNode.activationConcurrencyLimit ?? DEFAULT_ACTIVATION_CONCURRENCY_LIMIT,
          statefulCapabilities: [
            ...actors.map(([type, factory]) => objectCapability('actor', type, factory)),
            ...userSpots.map(([type, factory]) => objectCapability('user_spot', type, factory)),
            ...instanceSpots.map(([type, factory]) =>
              objectCapability('instance_spot', type, factory)
            )
          ],
          spotTypes: [
            ...userSpots.map(([type]) => type),
            ...instanceSpots.map(([type]) => type),
            ...(spotNode.entrySpotType === undefined ? [] : [spotNode.entrySpotType.name])
          ],
          ...(this.options.registration.maintenanceWave === undefined
            ? {}
            : { maintenanceWave: this.options.registration.maintenanceWave })
        });
        for (const [channelName, channel] of this.serverChannels(spotNodeName)) {
          node.addChannelName(channelName);
          if (channel.weight !== undefined) {
            await node.setChannelWeight(channelName, channel.weight);
          }
        }
        node.setMessageFollowHandler?.((record) => this.options.messageFollowReceiver?.(record));
        node.start('preparing');
        node.setActorJoinIngressRouter?.(
          (...args) => this.options.routeActorJoinIngress?.(spotNodeName, ...args) === true
        );
        const admission = this.options.admission;
        if (admission !== undefined)
          node.setObjectIngressOpen?.(() => admission.ownerAdmissionOpen());
        node.setRelocationRequestAdmission?.((request) =>
          this.options.relocationRequestAdmission?.(spotNodeName, request)
        );
        node.setActorMessageFollowResolver?.(
          (fence) => this.options.actorHandoffRuntime?.acceptsDepartedRoute?.(fence) === true
        );
        this.publishers.set(spotNodeName, node.createPublisher());
        for (const endpoint of spotNode.router?.manualConnections ?? []) {
          await node.connectPeer({ endpoint });
        }
        for (const peer of spotNode.router?.manualPeerConnections ?? []) {
          const expectedRid = toBackendRoutingId(peer.peerRid);
          node.markManualPeerRoutingId?.(String(expectedRid));
          await node.connectPeer({
            endpoint: peer.endpoint,
            expectedRid
          });
        }
        pump = new ZLinkMeshDispatchPump(node, {
          applicationJobQueue: this.applicationJobQueue,
          dispatch: (owner, record) => this.dispatchMeshRecord(spotNodeName, owner, record),
          reportError: (error, context) =>
            this.options.dispatchErrors?.report({
              surface: ZLinkDispatchErrorSurface.Node,
              messageKind: ZLinkDispatchMessageKind.Control,
              reason: ZLinkDispatchErrorReason.HandlerException,
              action: ZLinkDispatchErrorAction.Drop,
              meshName: spotNodeName,
              packetName: context?.packetName,
              sourceRid: context?.sourceNodeRid,
              commandId: context?.commandId,
              error
            })
        });
        pump.start();
        this.meshNodes.set(spotNodeName, node);
        this.meshPumps.set(spotNodeName, pump);
        this.meshCompletions.set(spotNodeName, completions);
        const status = node.status();
        this.meshNodeIdentities.set(spotNodeName, {
          routingId: status.routingId,
          lifecycleGeneration: status.lifecycleGeneration
        });
        const listenerEndpoint = status.localEndpoint;
        if (listenerEndpoint.length > 0) {
          this.options.listenerRecords?.record('routeMesh', spotNodeName, listenerEndpoint);
        }
      } catch (error) {
        this.entryActivations.delete(spotNodeName);
        this.publishers.get(spotNodeName)?.close();
        this.publishers.delete(spotNodeName);
        this.meshCompletions.delete(spotNodeName);
        this.meshPumps.delete(spotNodeName);
        this.meshNodeIdentities.delete(spotNodeName);
        this.meshNodes.delete(spotNodeName);
        completions.dispose(error);
        await pump?.dispose();
        await node.close();
        throw error;
      }
    }
  }

  async publishMeshNodeState(
    state: ZLinkFrameworkRuntimeState,
    signal?: AbortSignal,
    selectedMeshName?: string
  ): Promise<void> {
    const previous = this.statePublication;
    let release!: () => void;
    this.statePublication = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      await this.publishMeshNodeStateCore(state, signal, selectedMeshName);
      if (state === ZLinkFrameworkRuntimeState.Serving) {
        for (const [meshName, node] of this.meshNodes) {
          if (selectedMeshName !== undefined && meshName !== selectedMeshName) continue;
          await node.markServiceReady?.();
        }
      }
      // A confirmed local publication is a discovery mutation too. Refresh through the
      // existing serialized loop before completing publication, including the first startup row.
      await Promise.all(
        [...this.meshNodes]
          .filter(([meshName]) => selectedMeshName === undefined || meshName === selectedMeshName)
          .map(([meshName, node]) =>
            this.requestPeerReconcile(meshName, String(node.status().routingId))
          )
      );
    } finally {
      release();
    }
  }

  private async publishMeshNodeStateCore(
    state: ZLinkFrameworkRuntimeState,
    signal?: AbortSignal,
    selectedMeshName?: string
  ): Promise<void> {
    const location = this.locationAutoConnect;
    const owner = location?.runtime.currentOwnerToken;
    if (location === undefined || owner === undefined) return;
    let releaseDelayPending: ZLinkOwnerLeaseReleaseDelayPendingError | undefined;
    for (const [meshName, registration] of this.options.registration.spotNodes) {
      if (selectedMeshName !== undefined && meshName !== selectedMeshName) continue;
      const node = this.meshNodes.get(meshName);
      if (node === undefined) continue;
      const status = node.status();
      const userSpots = effectiveUserSpotRegistrations(registration);
      const instanceSpots = effectiveInstanceSpotRegistrations(registration);
      const actors = effectiveActorRegistrations(registration);
      const capabilities = [
        ...userSpots.map(([stableType, factory]) =>
          objectCapability('user_spot', stableType, factory)
        ),
        ...instanceSpots.map(([stableType, factory]) =>
          objectCapability('instance_spot', stableType, factory)
        ),
        ...actors.map(([stableType, factory]) =>
          objectCapability(
            'actor',
            stableType,
            factory,
            registrationAcceptsNewActor(registration, stableType)
          )
        )
      ].sort((left, right) => {
        const kindOrder = left.objectKind.localeCompare(right.objectKind);
        return kindOrder !== 0 ? kindOrder : left.stableType.localeCompare(right.stableType);
      });
      const published = this.publishedMeshNodeDescriptors.get(meshName);
      // Publication belongs to a mesh lifecycle; cached population belongs to its lease.
      const current =
        published !== undefined && sameOwnerToken(published, owner) ? published : undefined;
      const previousRevision = this.descriptorRevisionByMesh.get(meshName) ?? 0n;
      const descriptor = {
        meshName,
        rid: status.routingId,
        lifecycleGeneration: status.lifecycleGeneration,
        descriptorRevision: maxBigInt(previousRevision, current?.descriptorRevision ?? 0n) + 1n,
        // The raw MeshNode resolves port zero and applies AdvertiseHost once.
        // Discovery and RouteMesh hello must publish that same public identity.
        endpoint: status.localEndpoint,
        ...this.localDescriptorFields(meshName, registration, state),
        entrySpotId: this.entrySpotId(meshName, registration),
        populationCapacity: {
          actors: {
            active: current?.populationCapacity.actors.active ?? 0,
            reserved: current?.populationCapacity.actors.reserved ?? 0,
            limit: registration.actorLimit ?? 0
          },
          spots: {
            active: current?.populationCapacity.spots.active ?? 0,
            reserved: current?.populationCapacity.spots.reserved ?? 0,
            limit: registration.spotLimit ?? 0
          },
          spotTypes: capabilities
            .filter((capability) => capability.objectKind !== 'actor')
            .map((capability) => {
              const previous = current?.populationCapacity.spotTypes.find(
                (candidate) =>
                  candidate.objectKind === capability.objectKind &&
                  candidate.stableType === capability.stableType
              );
              return {
                objectKind: capability.objectKind as 'user_spot' | 'instance_spot',
                stableType: capability.stableType,
                active: previous?.active ?? 0,
                reserved: previous?.reserved ?? 0,
                limit: capability.limit
              };
            })
        },
        activationConcurrency: this.options.activationConcurrency?.(meshName) ?? {
          active: 0,
          limit: registration.activationConcurrencyLimit ?? DEFAULT_ACTIVATION_CONCURRENCY_LIMIT
        },
        maintenanceWave: this.options.registration.maintenanceWave,
        spotTypes: [
          ...userSpots.map(([stableType]) => stableType),
          ...instanceSpots.map(([stableType]) => stableType),
          ...(registration.entrySpotType === undefined ? [] : [registration.entrySpotType.name])
        ].sort(),
        objectCapabilities: capabilities,
        state,
        securityIdentity: 'default'
      };
      // Revision is issued before submission: an unconfirmed Store write may
      // already have applied, so the next publication must not reuse it.
      this.descriptorRevisionByMesh.set(meshName, descriptor.descriptorRevision);
      const configuredRoutingId = configuredRoutingIdFor(registration);
      // A new OwnerId (e.g. after Store replacement) must claim rather than renew (§5.1).
      const isNewOwner = published !== undefined && published.ownerId !== owner.ownerId;
      const isFirstForLifecycle =
        configuredRoutingId !== undefined &&
        published?.lifecycleGeneration !== descriptor.lifecycleGeneration;
      // Fixed RID release delay applies until this lifecycle confirms its first publication.
      const result = await location.runtime
        .writeMeshNode(
          descriptor,
          isFirstForLifecycle
            ? previousRevision === 0n || isNewOwner
              ? ZLinkInternalMeshNodeWriteIntent.FixedRidNewClaim
              : ZLinkInternalMeshNodeWriteIntent.FixedRidRenew
            : previousRevision === 0n || isNewOwner
              ? ZLinkLocationWriteIntent.NewClaim
              : ZLinkLocationWriteIntent.Renew,
          signal
        )
        .catch((error: unknown) => {
          if (!(error instanceof ZLinkOwnerLeaseReleaseDelayPendingError)) throw error;
          releaseDelayPending ??= error;
          return undefined;
        });
      if (result === undefined) continue;
      if (result.status !== ZLinkLocationWriteStatus.Stored) {
        throw new ZLinkMeshNodeDescriptorConflictException(
          `MeshNode '${meshName}' descriptor publication failed: ${result.status}.`
        );
      }
      this.publishedMeshNodeDescriptors.set(meshName, {
        ...descriptor,
        ownerId: owner.ownerId,
        leaseGeneration: owner.leaseGeneration,
        updatedAt: result.updatedAt
      });
    }
    if (releaseDelayPending !== undefined) throw releaseDelayPending;
    if (
      location.runtime.currentOwnerToken?.ownerId === owner.ownerId &&
      location.runtime.currentOwnerToken.leaseGeneration === owner.leaseGeneration &&
      this.allMeshNodesPublishedFor(owner)
    ) {
      (
        location.runtime as {
          descriptorPublished?(token: typeof owner): void;
        }
      ).descriptorPublished?.(owner);
    }
  }

  private allMeshNodesPublishedFor(owner: {
    readonly ownerId: string;
    readonly leaseGeneration: bigint;
  }): boolean {
    for (const meshName of this.options.registration.spotNodes.keys()) {
      if (!this.meshNodes.has(meshName)) continue;
      const published = this.publishedMeshNodeDescriptors.get(meshName);
      if (published === undefined || !sameOwnerToken(published, owner)) return false;
    }
    return true;
  }

  private localDescriptorFields(
    meshName: string,
    registration: ZLinkSpotNodeOptions,
    state: ZLinkFrameworkRuntimeState
  ): Pick<
    ZLinkMeshNodeDescriptor,
    'objectRole' | 'placementWeight' | 'channelWeights' | 'applicationVersion'
  > {
    return {
      objectRole: effectiveObjectRole(registration),
      placementWeight: this.placementWeight(meshName),
      channelWeights: Object.fromEntries(
        this.serverChannels(meshName).map(([channelName, channel]) => [
          channelName,
          state === ZLinkFrameworkRuntimeState.Draining
            ? 0
            : this.effectiveChannelWeight(
                meshName,
                channelName,
                channel.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT
              )
        ])
      ),
      applicationVersion: this.options.registration.applicationVersion
    };
  }

  async reconcileAndPublishMeshNodeState(
    state: ZLinkFrameworkRuntimeState,
    meshName: string,
    signal?: AbortSignal
  ): Promise<void> {
    const location = this.locationAutoConnect;
    const node = this.meshNodes.get(meshName);
    if (location === undefined || node === undefined) return;
    const status = node.status();
    const owner = location.runtime.currentOwnerToken;
    if (owner === undefined) return;
    const current = (await location.runtime.listLiveMeshNodes(meshName, signal)).find(
      (descriptor) =>
        routingIdsEqual(descriptor.rid, status.routingId) &&
        descriptor.lifecycleGeneration === status.lifecycleGeneration &&
        descriptor.ownerId === owner.ownerId &&
        descriptor.leaseGeneration === owner.leaseGeneration
    );
    if (current !== undefined) {
      this.publishedMeshNodeDescriptors.set(meshName, {
        ...current,
        ...this.localDescriptorFields(
          meshName,
          this.options.registration.spotNodes.get(meshName)!,
          state
        )
      });
      this.descriptorRevisionByMesh.set(
        meshName,
        maxBigInt(this.descriptorRevisionByMesh.get(meshName) ?? 0n, current.descriptorRevision)
      );
    }
    await this.publishMeshNodeState(state, signal, meshName);
  }

  private entrySpotId(meshName: string, registration: ZLinkSpotNodeOptions): string | undefined {
    if (effectiveObjectRole(registration) !== ZLinkObjectRole.Server) {
      return undefined;
    }
    let entrySpotId = this.entrySpotIds.get(meshName);
    if (entrySpotId !== undefined) return entrySpotId;
    const prefix = registration.routingIdPrefix ?? meshName;
    entrySpotId = createFrameworkEntrySpotId(prefix);
    this.entrySpotIds.set(meshName, entrySpotId);
    return entrySpotId;
  }

  get meshNodesByName(): ReadonlyMap<string, ZLinkBackendMeshNode> {
    return this.meshNodes;
  }

  meshNode(meshName: string): ZLinkBackendMeshNode | undefined {
    return this.meshNodes.get(meshName);
  }

  async sendMessageFollowNotification(
    meshName: string,
    sourceNodeRid: RoutingId,
    targetNodeRid: RoutingId,
    record: Omit<ServiceMessageFollowRecord, 'kind'>
  ): Promise<boolean> {
    const node = this.meshNodes.get(meshName);
    if (node === undefined || !routingIdsEqual(node.status().routingId, sourceNodeRid))
      return false;
    if (node.sendMessageFollowNotification === undefined) return false;
    return await node.sendMessageFollowNotification(targetNodeRid, record);
  }

  entrySpotIdForMesh(meshName: string): string | undefined {
    const registration = this.options.registration.spotNodes.get(meshName);
    return registration === undefined ? undefined : this.entrySpotId(meshName, registration);
  }

  meshNodeDescriptor(meshName: string): ZLinkMeshNodeDescriptor | undefined {
    return this.publishedMeshNodeDescriptors.get(meshName);
  }

  placementWeight(meshName: string): number {
    const registration = this.options.registration.spotNodes.get(meshName);
    if (registration === undefined) {
      throw new ZLinkConfigurationException(`Mesh '${meshName}' is not registered.`);
    }
    return (
      this.runtimePlacementWeights.get(meshName) ??
      registration.placementWeight ??
      ZLINK_DEFAULT_PUBLIC_WEIGHT
    );
  }

  channelWeight(channelName: string): number {
    const match = this.resolveChannel(channelName);
    return this.effectiveChannelWeight(match.meshName, channelName, match.configuredWeight);
  }

  setRuntimePlacementWeight(meshName: string, weight: number): void {
    const node = this.meshNodes.get(meshName);
    if (node === undefined) {
      throw new ZLinkConfigurationException(
        `Mesh '${meshName}' runtime placement weight requires a started MeshNode.`
      );
    }
    const validated = requirePublicRuntimeWeight(weight, 'Placement weight');
    if (this.placementWeight(meshName) === validated) return;
    this.runtimePlacementWeights.set(meshName, validated);
    this.scheduleRuntimeWeightPublication(meshName, async () => {
      await node.setPlacementWeight(validated);
    });
  }

  setRuntimeChannelWeight(channelName: string, weight: number): void {
    const match = this.resolveChannel(channelName);
    const node = this.meshNodes.get(match.meshName);
    if (node === undefined) {
      throw new ZLinkConfigurationException(
        `Channel '${channelName}' runtime weight requires a started MeshNode.`
      );
    }
    const validated = requirePublicRuntimeWeight(weight, 'Channel weight');
    if (
      this.effectiveChannelWeight(match.meshName, channelName, match.configuredWeight) === validated
    )
      return;
    let weights = this.runtimeChannelWeights.get(match.meshName);
    if (weights === undefined) {
      weights = new Map();
      this.runtimeChannelWeights.set(match.meshName, weights);
    }
    weights.set(channelName, validated);
    this.scheduleRuntimeWeightPublication(match.meshName, async () => {
      await node.setChannelWeight(channelName, validated);
    });
  }

  waitForRuntimeWeightPublication(): Promise<void> {
    return this.runtimeWeightPublication;
  }

  meshCompletionTable(meshName: string): ZLinkMeshCompletionTable | undefined {
    return this.meshCompletions.get(meshName);
  }

  private resolveMeshName(meshName: string | undefined): string | undefined {
    const trimmed = meshName?.trim();
    if (trimmed !== undefined && trimmed.length > 0) {
      return trimmed;
    }
    return this.meshNodes.size === 1 ? this.meshNodes.keys().next().value : undefined;
  }

  resolveMeshNode(meshName: string | undefined): ZLinkBackendMeshNode | undefined {
    const resolved = this.resolveMeshName(meshName);
    return resolved === undefined ? undefined : this.meshNodes.get(resolved);
  }

  requireMeshNode(meshName: string | undefined): ZLinkBackendMeshNode {
    const node = this.resolveMeshNode(meshName);
    if (node !== undefined) return node;
    const trimmed = meshName?.trim();
    throw new ZLinkConfigurationException(
      trimmed !== undefined && trimmed.length > 0
        ? `MeshNode '${trimmed}' is not registered on this host.`
        : this.meshNodes.size === 0
          ? 'No MeshNode is registered on this host.'
          : 'MeshName is required when multiple MeshNodes are registered on this host.'
    );
  }

  resolveMeshCompletionTable(meshName: string | undefined): ZLinkMeshCompletionTable | undefined {
    const resolved = this.resolveMeshName(meshName);
    return resolved === undefined ? undefined : this.meshCompletions.get(resolved);
  }

  resolveEntryActivation(meshName: string | undefined): ZLinkEntrySpotActivation | undefined {
    const resolved = this.resolveMeshName(meshName);
    return resolved === undefined ? undefined : this.entryActivations.get(resolved);
  }

  get primaryMeshNode(): ZLinkBackendMeshNode | undefined {
    return this.options.primaryMeshName === undefined
      ? this.meshNodes.values().next().value
      : this.meshNodes.get(this.options.primaryMeshName);
  }

  private effectiveChannelWeight(
    meshName: string,
    channelName: string,
    configuredWeight: number
  ): number {
    return this.runtimeChannelWeights.get(meshName)?.get(channelName) ?? configuredWeight;
  }

  private resolveChannel(channelName: string): {
    readonly meshName: string;
    readonly configuredWeight: number;
  } {
    const route = resolveChannelRoute(this.options.registration, channelName);
    if (route?.kind !== 'route-mesh') {
      throw new ZLinkConfigurationException(
        `RouteMesh channel '${channelName}' is not registered.`
      );
    }
    const match = requireUniqueRouteMeshChannel(
      route.matches,
      `RouteMesh channel '${channelName}' is registered in more than one Mesh.`
    );
    return {
      meshName: match.meshName,
      configuredWeight:
        match.mesh.meshChannels?.[channelName]?.weight ?? ZLINK_DEFAULT_PUBLIC_WEIGHT
    };
  }

  private scheduleRuntimeWeightPublication(
    meshName: string,
    applyWeight: () => Promise<void>
  ): void {
    const publish = this.runtimeWeightPublication
      .catch(() => undefined)
      .then(async () => {
        await applyWeight();
        const state =
          this.publishedMeshNodeDescriptors.get(meshName)?.state ??
          ZLinkFrameworkRuntimeState.Serving;
        await this.publishMeshNodeState(state, undefined, meshName);
      });
    this.runtimeWeightPublication = publish;
    this.options.detachedTaskRunner.runDetached(
      `RouteMesh '${meshName}' runtime weight publication`,
      async () => await publish
    );
  }

  async notifyEntrySpotActorCreated(
    meshName: string,
    nodeRid: RoutingId,
    actor: ZLinkActor,
    createRequest: ZLinkMessage,
    signal?: AbortSignal
  ): Promise<import('../../contracts').ZLinkActorCreateResponse | undefined> {
    const node = this.meshNodes.get(meshName);
    if (node === undefined || !routingIdsEqual(node.status().routingId, nodeRid)) return undefined;
    if (this.options.registration.spotNodes.get(meshName)?.entrySpotType === undefined)
      return undefined;
    let activation = this.entryActivations.get(meshName);
    if (activation === undefined) {
      try {
        await this.ensureEntryActivation(meshName);
      } catch (error) {
        throw creationPreparationError(error);
      }
      activation = this.entryActivations.get(meshName);
    }
    return activation?.notifyCreateActor(actor, createRequest, signal);
  }

  async notifyEntrySpotActorJoined(actor: ZLinkActor, signal?: AbortSignal): Promise<void> {
    let activation = this.resolveEntryActivation(actor.context.meshName);
    if (activation === undefined) {
      const targetMeshName = this.resolveMeshName(actor.context.meshName);
      if (
        targetMeshName !== undefined &&
        this.options.registration.spotNodes.get(targetMeshName)?.entrySpotType !== undefined
      ) {
        await this.ensureEntryActivation(targetMeshName);
        activation = this.resolveEntryActivation(targetMeshName);
      }
    }
    if (activation === undefined) return;
    await activation.notifyJoinActor(actor, signal, (error) =>
      reportActorJoinCallbackFailure(
        { closeErrorSink: this.options.errorSink, dispatchErrors: this.options.dispatchErrors },
        actor.context.meshName,
        actor.context.actorId,
        'OnJoinedActor',
        error
      )
    );
  }

  discardActorActivation(actor: ZLinkActor, error: unknown): void {
    this.entryActivations.get(actor.context.meshName)?.discardActor(actor.context.actorId, error);
  }

  terminateActorActivation(
    actor: ZLinkActor,
    publishClosing: () => Promise<void>,
    terminal: () => Promise<void>
  ) {
    const activation = this.entryActivations.get(actor.context.meshName);
    if (activation !== undefined) {
      return activation.terminateActor(actor.context.actorId, publishClosing, terminal);
    }
    return startActorTeardown(publishClosing, terminal);
  }

  currentEntrySpotTurn(actor: ZLinkActor): object | undefined {
    return this.entryActivations.get(actor.context.meshName)?.spotSerialExecutor.currentSpotTurn;
  }

  notifyEntrySpotActorLeft(
    actor: ZLinkActor,
    signal?: AbortSignal,
    actorRef?: ActorRef,
    membershipEpoch?: bigint
  ): Promise<void> {
    const activation = this.resolveEntryActivation(actor.context.meshName);
    return (
      activation?.notifyLeaveActor(actor, signal, actorRef, membershipEpoch) ?? Promise.resolve()
    );
  }

  async notifyEntrySpotActorDisconnected(
    meshName: string,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<void> {
    await this.ensureEntryActivation(meshName);
    await this.entryActivations.get(meshName)?.notifyDisconnectActor(actor, signal);
  }

  serverChannels(meshName: string) {
    return Object.entries(
      this.options.registration.spotNodes.get(meshName)?.meshChannels ?? {}
    ).filter(([, channel]) => channel.server === true);
  }

  dispose(
    signal?: AbortSignal,
    deadline?: SpotClosingDeadline,
    routerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    return this.disposal.run(() => this.disposeCore(signal, deadline, routerLingerDeadline));
  }

  private async disposeCore(
    signal?: AbortSignal,
    deadline?: SpotClosingDeadline,
    routerLingerDeadline?: { readonly wallTime: Date; readonly signal: AbortSignal }
  ): Promise<void> {
    const autoConnectLoops = [...this.autoConnectLoops];
    const entryActivations = [...this.entryActivations.values()];
    const meshPumps = [...this.meshPumps.values()];
    const meshNodes = [...this.meshNodes.values()];
    const meshCompletions = [...this.meshCompletions.values()];
    const publishers = [...this.publishers.values()];
    const errors: unknown[] = [];
    const settle = async (operations: readonly Promise<unknown>[]) => {
      const results = await Promise.allSettled(operations);
      errors.push(
        ...results
          .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
          .map((result) => result.reason)
      );
    };
    const gracefulClose = computeGracefulRouterLingerMs(routerLingerDeadline) > 0;
    try {
      await settle(publishers.map(async (publisher) => publisher.close()));
      await settle(
        autoConnectLoops.map(async (loop) => {
          await loop.prepareTransportShutdown();
          if (gracefulClose) loop.clearPeers();
          else loop.disconnectPeers();
        })
      );
      this.locationAutoConnect?.requestSources.dispose();
      await settle(entryActivations.reverse().map((activation) => activation.dispose(deadline)));
      await settle(meshPumps.reverse().map((pump) => pump.dispose(signal)));
      await settle(
        meshNodes.reverse().map(async (node) => {
          await node.shutdown(DEFAULT_SPOT_NODE_SHUTDOWN_TIMEOUT_MS, () =>
            computeGracefulRouterLingerMs(routerLingerDeadline)
          );
          await node.close();
        })
      );
      for (const completions of meshCompletions) {
        completions.dispose();
      }
      await settle(autoConnectLoops.map((loop) => loop.finishTransportShutdown(signal)));
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1) throw new AggregateError(errors, 'SPOT node runtime cleanup failed.');
    } finally {
      this.locationAutoConnect?.requestSources.dispose();
      this.releaseLocationAutoConnectBindings();
    }
    this.entryActivations.clear();
    this.autoConnectLoops.length = 0;
    this.meshPumps.clear();
    this.publishers.clear();
    this.meshNodeIdentities.clear();
    this.meshNodes.clear();
    this.meshCompletions.clear();
  }

  private releaseLocationAutoConnectBindings(): void {
    this.unsubscribeTargetCandidateChanges.splice(0).forEach((unsubscribe) => unsubscribe());
    this.unsubscribeStallConfirmation?.();
    this.unsubscribeStallConfirmation = undefined;
    this.unsubscribeStoreReplaced?.();
    this.unsubscribeStoreReplaced = undefined;
    this.unsubscribePeerOwnerReadObserver?.();
    this.unsubscribePeerOwnerReadObserver = undefined;
  }

  /**
   * Node and Channel records go straight to the framework dispatcher in the
   * pump's turn. Only Spot and Actor records addressed to the Entry Spot wait
   * for its activation first.
   */
  private dispatchMeshRecord(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ): void | Promise<void> {
    if (
      (record.kind === ReceiveKind.ActorSend ||
        record.kind === ReceiveKind.ActorRequest ||
        record.kind === ReceiveKind.SpotSend ||
        record.kind === ReceiveKind.SpotRequest ||
        record.kind === ReceiveKind.SpotMulticast) &&
      this.targetsEntrySpot(meshName, owner)
    ) {
      return this.ensureEntryActivation(meshName).then(() =>
        this.dispatchFrameworkRecord(meshName, owner, record)
      );
    }
    return this.dispatchFrameworkRecord(meshName, owner, record);
  }

  private targetsEntrySpot(meshName: string, owner: ReadyRecord): boolean {
    if (owner.spotId === null) return true;
    return routingIdsEqual(owner.spotId, this.entrySpotIdForMesh(meshName));
  }

  private dispatchFrameworkRecord(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord
  ): void | Promise<void> {
    const dispatcher = this.options.meshRecordDispatcher;
    if (dispatcher === undefined) {
      return Promise.reject(
        new ZLinkConfigurationException(
          `MeshNode '${meshName}' received a record before its framework dispatcher was registered.`
        )
      );
    }
    return dispatcher(meshName, owner, record);
  }

  async dispatchEntrySpotRecord(
    meshName: string,
    owner: ReadyRecord,
    record: ReceiveRecord,
    admit?: ZLinkMeshDispatchAdmission
  ): Promise<boolean> {
    if (
      record.kind !== ReceiveKind.SpotSend &&
      record.kind !== ReceiveKind.SpotRequest &&
      record.kind !== ReceiveKind.SpotMulticast
    ) {
      return false;
    }
    await this.ensureEntryActivation(meshName);
    const activation = this.entryActivations.get(meshName);
    if (activation === undefined || owner.spotId === null || activation.spotId !== owner.spotId) {
      return false;
    }
    if (record.kind === ReceiveKind.SpotMulticast) {
      if (record.topic === null || record.topic.length === 0) {
        throw new ZLinkConfigurationException(
          'MeshNode Entry Spot multicast record is missing its topic.'
        );
      }
      const dispatch = () =>
        activation.dispatchSubscriptionRecord(
          record.topic!,
          record.parts,
          record.sourceNodeRid as unknown as RoutingId | null,
          record.applicationMetadata
        );
      await (admit === undefined ? dispatch() : admit(dispatch));
      return true;
    }
    const envelope = decodeChannelEnvelope(
      record.parts,
      undefined,
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    );
    const codecs = { serializers: this.options.registration.messageSerializers };
    const decodePayload = (messageType?: Type) =>
      decodeChannelPayload(envelope, codecs, messageType);
    const context = {
      channelName: envelope.header.channelName,
      contentType: envelope.header.contentType
    };
    const reply = { submitted: false };
    try {
      const dispatch = async () => {
        if (record.kind === ReceiveKind.SpotSend) {
          await activation.dispatchPacketEncoded(
            envelope.packetName,
            decodePayload,
            context,
            false
          );
          return;
        }
        await activation.dispatchPacketEncoded(
          envelope.packetName,
          decodePayload,
          context,
          true,
          (response) => encodeChannelReplyParts(envelope.header, response, codecs),
          (encoded) => {
            reply.submitted = true;
            requireEntrySpotReply(record.reply(encoded));
          }
        );
      };
      await (admit === undefined ? dispatch() : admit(dispatch));
    } catch (error) {
      if (reply.submitted || record.kind !== ReceiveKind.SpotRequest) throw error;
      requireEntrySpotReply(record.reply(encodeChannelErrorReplyParts(envelope.header, error)));
    }
    return true;
  }

  async ensureEntryActivation(spotNodeName: string): Promise<void> {
    if (this.entryActivations.has(spotNodeName)) {
      return;
    }
    const pending = this.entryActivationStarts.get(spotNodeName);
    if (pending !== undefined) {
      await pending;
      return;
    }
    const spotNode = this.options.registration.spotNodes.get(spotNodeName);
    const node = this.meshNodes.get(spotNodeName);
    if (spotNode === undefined || node === undefined || spotNode.entrySpotType === undefined) {
      return;
    }
    const start = this.initializeEntrySpot(spotNodeName, node, spotNode);
    this.entryActivationStarts.set(spotNodeName, start);
    try {
      await start;
    } finally {
      if (this.entryActivationStarts.get(spotNodeName) === start) {
        this.entryActivationStarts.delete(spotNodeName);
      }
    }
  }

  async initializeEntrySpot(
    spotNodeName: string,
    node: ZLinkBackendMeshNode,
    spotNode: ZLinkSpotNodeOptions
  ): Promise<void> {
    if (spotNode.entrySpotType === undefined) {
      return;
    }
    const activation = new ZLinkEntrySpotActivation({
      admission: this.options.admission,
      entrySpotType: spotNode.entrySpotType,
      nativeSpot: node.entrySpot() as never,
      nativeNode: node as unknown as ZLinkBackendSpotNode,
      createTopicMessage: () => this.options.backendAdapterFactory.createTopicMessage(),
      nodeRid: String(node.status().routingId),
      spotNodeName,
      providerResolver: this.options.providerResolver,
      channelClient: this.options.channelClient,
      fanoutClient: this.options.fanoutClient,
      spotPublisherClient: this.options.spotPublisherClient,
      routedTransport: this.options.routedTransport,
      addressTransport: this.options.addressTransport,
      spotRouterChannelIdForMesh: this.options.spotRouterChannelIdForMesh,
      timerHandlers: spotNode.entrySpotTimerHandlers,
      packetHandlers: spotNode.entrySpotPacketHandlers,
      subscriptionHandlers: spotNode.entrySpotSubscriptionHandlers,
      actorSendHandlers: spotNode.entrySpotActorSendHandlers,
      actorRequestHandlers: spotNode.entrySpotActorRequestHandlers,
      messageSerializers: this.options.registration.messageSerializers,
      entryActorRuntime: this.options.entryActorRuntime,
      boundSessionRuntime: this.options.boundSessionRuntime,
      actorHandoffRuntime: this.options.actorHandoffRuntime,
      detachedTaskRunner: this.options.detachedTaskRunner,
      dispatchErrors: this.options.dispatchErrors,
      runtimeEventPublisher: this.options.runtimeEventPublisher,
      metrics: this.options.metrics
    });
    try {
      await activation.create();
      await activation.configure();
      await activation.initialize();
      this.entryActivations.set(spotNodeName, activation);
    } catch (error) {
      try {
        await activation.dispose();
      } catch (disposeError) {
        throw new AggregateError(
          [error, disposeError],
          `Entry Spot '${spotNodeName}' materialization cleanup failed.`
        );
      }
      throw error;
    }
  }

  dispatchEntryActorPacket(
    origin: ApplicationJobOrigin,
    actorId: string,
    parts: readonly Message[],
    returnResponse = false,
    remoteBoundSessionTarget?: ZLinkRemoteBoundSessionTarget,
    fallbackActorRef?: ActorRef,
    requestTerminal?: (response: unknown) => Promise<void> | void,
    messageFollowOrigin?: ZLinkMessageFollowOrigin,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation,
    onLocalSendAdmitted?: () => void
  ): Promise<unknown> {
    return this.dispatchEntryActorDelivery(
      {
        origin,
        actorId,
        parts,
        returnResponse,
        remoteBoundSessionTarget,
        fallbackActorRef,
        requestTerminal,
        messageFollowOrigin,
        onLocalSendAdmitted
      },
      preparation,
      onLocalSendAdmitted === undefined ? undefined : { onAdmitted: onLocalSendAdmitted }
    );
  }

  async dispatchEntryActorDelivery(
    delivery: ZLinkActorPacketDelivery,
    preparation?: import('../execution/serial-execution-queue').ZLinkSerialWorkPreparation,
    workOptions?: import('../execution/serial-execution-queue').ZLinkSerialWorkOptions
  ): Promise<unknown> {
    const meshName = delivery.fallbackActorRef?.meshName.trim();
    let activation = this.resolveEntryActivation(meshName);
    if (activation === undefined) {
      const targetMeshName =
        meshName !== undefined && meshName.length > 0
          ? meshName
          : this.options.registration.spotNodes.size === 1
            ? this.options.registration.spotNodes.keys().next().value
            : undefined;
      if (
        targetMeshName !== undefined &&
        this.options.registration.spotNodes.get(targetMeshName)?.entrySpotType !== undefined
      ) {
        await this.ensureEntryActivation(targetMeshName);
        activation = this.entryActivations.get(targetMeshName);
      }
    }
    if (activation === undefined) {
      throw new ZLinkConfigurationException(
        'Entry Spot actor packet dispatch requires an Entry Spot.'
      );
    }
    return await activation.dispatchActorPacket(delivery, preparation, workOptions);
  }

  async dispatchEntryActorJoin(
    meshName: string,
    actor: ZLinkActor,
    handoffBacklog: readonly ZLinkActorHandoffPacket[] = [],
    onCallbackFailure?: (error: unknown) => void
  ): Promise<void> {
    await this.ensureEntryActivation(meshName);
    const activation = this.entryActivations.get(meshName);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(
        `Entry Spot actor join requires an Entry Spot for MeshNode '${meshName}'.`
      );
    }
    await activation.commitServiceActorJoin(actor, handoffBacklog, undefined, onCallbackFailure);
  }

  admitEntryActorPacketPrefix(
    meshName: string,
    actorId: string,
    records: readonly import('../actors/actor-handoff').ZLinkActorHandoffPrefixRecord[]
  ): import('../actors/actor-handoff').ZLinkActorHandoffPrefixAdmission {
    const activation = this.entryActivations.get(meshName);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(
        `Entry Spot Actor '${actorId}' has no activation for MeshNode '${meshName}'.`
      );
    }
    return activation.admitActorPacketPrefix(actorId, records);
  }

  async executeEntryActor<T>(
    meshName: string,
    actorId: string,
    operation: () => Promise<T>,
    onFailure?: (error: unknown) => T
  ): Promise<T> {
    if (this.options.registration.spotNodes.get(meshName)?.entrySpotType !== undefined) {
      await this.ensureEntryActivation(meshName);
    }
    const activation = this.entryActivations.get(meshName);
    if (activation === undefined) {
      throw new ZLinkConfigurationException(
        `Entry Spot Actor '${actorId}' has no activation for MeshNode '${meshName}'.`
      );
    }
    return activation.executeActor(actorId, operation, onFailure);
  }

  publish(
    meshName: string,
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: Message,
    signal?: AbortSignal,
    metadata: ReadonlyMap<string, string> = EMPTY_SPOT_METADATA
  ): Promise<ZLinkSubmitResult> {
    if (this.disposal.started) {
      return Promise.reject(runtimeShutdownError());
    }
    if (signal?.aborted === true) {
      return Promise.reject(signal.reason ?? createAbortError());
    }
    const publisher = this.publishers.get(meshName);
    if (publisher === undefined) {
      throw new ZLinkConfigurationException(`RouteMesh '${meshName}' publisher is not started.`);
    }
    return this.executePublish(
      publisher,
      meshName,
      channelName,
      topic,
      packetName,
      event,
      metadata
    );
  }

  private encodePublish(
    meshName: string,
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: unknown
  ): ReturnType<typeof encodeChannelPublishEnvelopeParts> {
    const { dispatchErrors } = this.options;
    const createFlow = dispatchErrors?.flow.flowCreationEnabled() ?? true;
    return runWithOutboundFlow(createFlow, () => {
      try {
        return encodeChannelPublishEnvelopeParts(
          channelName,
          topic,
          packetName,
          event,
          { serializers: this.options.registration.messageSerializers },
          createFlow
        );
      } catch (error) {
        dispatchErrors?.reportEncodeFailure(error, event, packetName, {
          surface: ZLinkDispatchErrorSurface.SpotSubscription,
          messageKind: ZLinkDispatchMessageKind.Send,
          meshName,
          channelName,
          topic
        });
        throw error;
      }
    });
  }

  private async executePublish(
    publisher: ReturnType<ZLinkBackendMeshNode['createPublisher']>,
    meshName: string,
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: Message,
    metadata: ReadonlyMap<string, string>
  ): Promise<ZLinkSubmitResult> {
    const applicationMetadata = createServiceMetadata(metadata);
    const parts = this.encodePublish(meshName, channelName, topic, packetName, event);
    const processing = publisher.publishAsync(
      channelName,
      topic,
      parts,
      { applicationMetadata },
      undefined
    );
    void Promise.resolve(processing).catch(() => undefined);
    return Promise.resolve({ status: ZLinkSubmitStatus.Submitted });
  }

  tryPublish(
    meshName: string,
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: Message,
    metadata: ReadonlyMap<string, string> = EMPTY_SPOT_METADATA
  ): ZLinkSubmitResult {
    return this.publishWithFlags(
      meshName,
      channelName,
      topic,
      packetName,
      event,
      ZLINK_SEND_DONT_WAIT,
      metadata
    );
  }

  private publishWithFlags(
    meshName: string,
    channelName: string,
    topic: string,
    packetName: string | undefined,
    event: Message,
    flags: number,
    metadata: ReadonlyMap<string, string>
  ): ZLinkSubmitResult {
    if (this.disposal.started) {
      throw runtimeShutdownError();
    }
    const publisher = this.publishers.get(meshName);
    if (publisher === undefined) {
      throw new ZLinkConfigurationException(`RouteMesh '${meshName}' publisher is not started.`);
    }
    const applicationMetadata = createServiceMetadata(metadata);
    const parts = this.encodePublish(meshName, channelName, topic, packetName, event);
    try {
      const processing = publisher.publish(channelName, topic, parts, {
        flags,
        applicationMetadata
      });
      void Promise.resolve(processing).catch(() => undefined);
      return { status: ZLinkSubmitStatus.Submitted };
    } catch (error) {
      if (isZLinkBackendResultError(error) && error.operation === 'submit') {
        return { status: mapPublishSubmitStatus(error.result) };
      }
      throw error;
    }
  }
}

function runtimeShutdownError(): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
    'SPOT publisher runtime is shutting down.'
  );
}

export function createFrameworkEntrySpotId(prefix: string): string {
  if (!/^[A-Za-z0-9._-]{1,64}$/.test(prefix)) {
    throw new ZLinkConfigurationException(
      'Entry Spot diagnostic prefix must contain 1..64 ASCII letters, digits, dot, underscore, or hyphen.'
    );
  }
  return `${prefix}-entry-${randomUUID()}`;
}

function mapPublishSubmitStatus(result: number): ZLinkSubmitStatus {
  // Source publication preserves its local admission status before commit.
  if (result === SubmitResult.NotAdmitted || result === SubmitResult.Backpressured)
    return ZLinkSubmitStatus.Backpressured;
  // A publish with no matching subscriber succeeds with zero recipients.
  if (result === SubmitResult.NotFound) return ZLinkSubmitStatus.Submitted;
  return classifySubmitResult(result, 'Logical Multicast').status;
}

function requireEntrySpotReply(result: number): void {
  if (result !== SubmitResult.Ok) {
    throw new ZLinkConfigurationException(
      `MeshNode Entry Spot reply was not accepted (submit result ${result}).`
    );
  }
}

function requirePublicRuntimeWeight(value: number, label: string): number {
  if (!isValidPublicWeight(value)) {
    throw new ZLinkConfigurationException(
      `${label} must be an integer in 0..${ZLINK_MAX_PUBLIC_WEIGHT}.`
    );
  }
  return value;
}

interface DescriptorFactoryRegistration {
  readonly options?: {
    readonly stableTypeLimit?: number;
  };
  readonly relocation?: {
    readonly kind: 'disabled' | 'recreate' | 'snapshot';
  };
}

function configuredRoutingIdFor(registration: ZLinkSpotNodeOptions) {
  return registration.routingId ?? registration.router?.routingId ?? registration.pubSub?.routingId;
}

function effectiveUserSpotRegistrations(
  registration: ZLinkSpotNodeOptions
): Array<[string, DescriptorFactoryRegistration]> {
  const registrations = new Map<string, DescriptorFactoryRegistration>(
    Object.entries(registration.spotFactoryRegistrations ?? {})
  );
  const explicitImplementations = new Set(
    Object.values(registration.spotFactoryRegistrations ?? {}).map(
      ({ implementation }) => implementation
    )
  );
  for (const implementation of registration.spotFactories ?? []) {
    // `spotFactories` is also retained as the runtime implementation set.
    // When the caller supplied an explicit stable type, the implementation
    // must not be projected a second time under its JavaScript class name.
    // That legacy alias advertises a different public placement type and can
    // make location routing disagree with the configured factory.
    if (!explicitImplementations.has(implementation) && !registrations.has(implementation.name)) {
      registrations.set(implementation.name, {});
    }
  }
  return [...registrations];
}

function effectiveInstanceSpotRegistrations(
  registration: ZLinkSpotNodeOptions
): Array<[string, DescriptorFactoryRegistration]> {
  const registrations = new Map<string, DescriptorFactoryRegistration>(
    Object.entries(registration.instanceSpotFactoryRegistrations ?? {})
  );
  for (const stableType of Object.keys(registration.instanceSpotFactories ?? {})) {
    if (!registrations.has(stableType)) registrations.set(stableType, {});
  }
  return [...registrations];
}

function effectiveActorRegistrations(
  registration: ZLinkSpotNodeOptions
): Array<[string, DescriptorFactoryRegistration]> {
  const registrations = new Map<string, DescriptorFactoryRegistration>(
    Object.entries(registration.actorFactoryRegistrations ?? {})
  );
  const legacy =
    registration.actorFactories instanceof Map
      ? registration.actorFactories.keys()
      : Object.keys(registration.actorFactories ?? {});
  for (const stableType of legacy) {
    if (!registrations.has(stableType)) registrations.set(stableType, {});
  }
  return [...registrations];
}

function effectiveObjectRole(registration: ZLinkSpotNodeOptions): ZLinkObjectRole {
  if (registration.objectRole === 'server') return ZLinkObjectRole.Server;
  if (registration.objectRole === 'client') return ZLinkObjectRole.Client;
  return effectiveUserSpotRegistrations(registration).length > 0 ||
    effectiveInstanceSpotRegistrations(registration).length > 0 ||
    effectiveActorRegistrations(registration).length > 0
    ? ZLinkObjectRole.Server
    : ZLinkObjectRole.None;
}

function objectCapability(
  objectKind: 'actor' | 'user_spot' | 'instance_spot',
  stableType: string,
  factory: DescriptorFactoryRegistration,
  entryAccepted = false
) {
  const policy = factory.relocation?.kind ?? 'disabled';
  return {
    objectKind,
    stableType,
    policy,
    hasSnapshotAdapter: policy === 'snapshot',
    limit: objectKind === 'actor' ? 0 : (factory.options?.stableTypeLimit ?? 0),
    entryAccepted
  };
}

/**
 * The one decision for creating a new Actor on this node (Actor model §6.3): the node registered
 * an Entry Spot type that accepts the Actor type and an Actor factory for it. Publication and the
 * target refusal both read it.
 */
export function registrationAcceptsNewActor(
  registration: ZLinkSpotNodeOptions,
  stableType: string
): boolean {
  return (
    registration.entrySpotType !== undefined &&
    registration.entrySpotActorType === stableType &&
    effectiveActorRegistrations(registration).some(([type]) => type === stableType)
  );
}

function aggregatePlacementCapacity(actorLimit: number, spotLimit: number): number {
  const unlimited = ZLINK_MAX_CAPACITY;
  const actors = actorLimit === 0 ? unlimited : actorLimit;
  const spots = spotLimit === 0 ? unlimited : spotLimit;
  return Math.min(unlimited, actors + spots);
}

function maxBigInt(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}

function sameOwnerToken(left: ZLinkLocationOwnerToken, right: ZLinkLocationOwnerToken): boolean {
  return left.ownerId === right.ownerId && left.leaseGeneration === right.leaseGeneration;
}
