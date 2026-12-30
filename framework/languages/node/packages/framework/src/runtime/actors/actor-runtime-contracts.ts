import type { DefaultZLinkActorContext } from './actor-context';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type {
  RoutingId,
  ActorRef,
  Type,
  ZLinkActor,
  ZLinkActorFactory,
  ZLinkBoundSession,
  ZLinkMessage,
  ZLinkActorCreateResponse,
  ZLinkMessageSerializer
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type {
  ZLinkBackendActorRef,
  ZLinkBackendMeshNode,
  ZLinkMeshCompletionTable
} from '../backend';
import type { ZLinkLocationLifecycle } from '../locations';
import type {
  ZLinkActorDestroyOperation,
  ZLinkActorRuntimeState,
  ZLinkRemoteBoundSessionTarget
} from './actor-runtime-state';
import type { ZLinkActorTransferRegistry } from './actor-transfer-registry';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkActivationAdmission } from '../activation-admission';

export interface ZLinkActorJoinRuntimeResult<TReply> {
  /** Relay-ready transferred completion; this continuation only releases source work. */
  readonly sourceCleanup?: () => Promise<void>;
  readonly accepted: boolean;
  readonly actor?: import('../../contracts').ActorRef;
  readonly reply?: TReply;
  /** Internal terminal work that must run after the completion callback. */
  readonly finalizeDeferredJoin?: () => Promise<void>;
}

export interface ZLinkActorManagerOptions {
  readonly actorFactories: ReadonlyMap<string, Type | ZLinkActorFactory>;
  readonly joinCoordinator?: ZLinkActorJoinCoordinator;
  readonly actorMeshNameProvider?: (actorType: string) => string | undefined;
  readonly actorLeaveSpot?: (
    meshName: string,
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ) => Promise<void>;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly nativeActorNode?: ZLinkBackendMeshNode;
  readonly nativeActorNodeProvider?: (
    meshName: string | undefined
  ) => ZLinkBackendMeshNode | undefined;
  readonly sessionBindingNode?: (meshName: string | undefined) => ZLinkBackendMeshNode | undefined;
  readonly projectBoundSession?: (
    actor: ZLinkBackendActorRef,
    meshName: string | undefined
  ) => ZLinkRemoteBoundSessionTarget | null | undefined;
  readonly nativeActorCompletionTableProvider?: (
    meshName: string | undefined
  ) => ZLinkMeshCompletionTable | undefined;
  readonly actorCreatedNodeRidProvider?: (meshName: string | undefined) => RoutingId | undefined;
  readonly actorRefResolver?: ZLinkActorRuntimeLocationLookup;
  readonly actorCreatedNotifier?: (
    nodeRid: RoutingId,
    actor: ZLinkActor,
    createRequest: ZLinkMessage,
    signal?: AbortSignal
  ) => Promise<ZLinkActorCreateResponse | undefined>;
  readonly discardActorActivation?: (actor: ZLinkActor, error: unknown) => void;
  readonly actorDestroyedCleanup?: (actorId: string) => void | Promise<void>;
  readonly terminateActorActivation?: (
    actor: ZLinkActor,
    publishClosing: () => Promise<void>,
    terminal: () => Promise<void>
  ) => ZLinkActorDestroyOperation;
  /** The Spot turn this call runs in, when the Actor's Entry Spot owns that turn. */
  readonly currentEntrySpotTurn?: (actor: ZLinkActor) => object | undefined;
  readonly publishActorAuthority?: (
    actorType: string,
    actorRef: ActorRef,
    ownerNodeGeneration: bigint,
    requestBytes: Uint8Array,
    signal?: AbortSignal
  ) => Promise<void>;
  readonly locationLifecycle?: ZLinkLocationLifecycle;
  readonly boundSessionFactory?: ZLinkActorBoundSessionFactory;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly actorTransferRegistry?: ZLinkActorTransferRegistry;
  readonly shutdownSignal?: AbortSignal;
  readonly metrics?: import('../diagnostics').ZLinkRuntimeMetrics;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly activationAdmission?: ZLinkActivationAdmission;
  readonly remoteDestroy?: (actor: ActorRef, signal?: AbortSignal) => Promise<boolean>;
  readonly placementCreate?: (
    actorId: string,
    actorType: string,
    createOnly: boolean,
    options: {
      readonly meshName?: string;
      readonly request?: unknown;
      readonly timeoutMs: number;
    },
    signal?: AbortSignal
  ) => Promise<import('../../contracts').ZLinkActorCreateResult>;
}

export interface ZLinkActorRuntimeLocationLookup {
  resolveActorRef(actorId: string, signal?: AbortSignal): Promise<ActorRef | undefined>;
}

export interface ZLinkBoundSessionActorOwner {
  readonly state: ZLinkActorRuntimeState;
  readonly context: DefaultZLinkActorContext;
}

export type ZLinkActorBoundSessionFactory = (
  actorId: string,
  owner: ZLinkBoundSessionActorOwner
) => ZLinkBoundSession;

export interface ZLinkActorLeave {
  ensureSource(): void;
  committed(): void;
  readonly insideJoin?: () => boolean;
}

export interface ZLinkActorJoinCoordinator {
  /**
   * The message flow tracer, when the host wired one. A deferred Join that ends
   * in `failed` reports its cause here so the failure carries the same flow
   * identity as the Join that produced it.
   */
  messageFlow?(): import('../diagnostics/message-flow').ZLinkMessageFlowTracer | undefined;
  /** Records a Join request whose payload could not be encoded. */
  dispatchErrors?():
    import('../channels/dispatch-error-reporter').ZLinkDispatchErrorReporter | undefined;
  /**
   * Starts the internal packet handoff before a Deferred Join performs target
   * lookup. This is an internal ordering fence; it is not part of the public
   * actor context contract.
   */
  beginDeferredJoin?(actor: ZLinkActor, state: ZLinkActorRuntimeState): void;
  abortDeferredJoin?(actor: ZLinkActor, state: ZLinkActorRuntimeState): Promise<void>;
  onAcceptedJoinCompletionFailure?(actor: ZLinkActor, error: unknown): void;
  joinSpot(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    spotId: RoutingId,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: import('../../contracts').ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void
  ): Promise<ZLinkActorJoinRuntimeResult<Message>>;
  joinEntrySpot(
    actor: ZLinkActor,
    state: ZLinkActorRuntimeState,
    nodeRid: RoutingId | undefined,
    request: Message,
    timeoutMs: number | undefined,
    signal: AbortSignal | undefined,
    completionOperationId?: import('../../contracts').ZLinkActorJoinOperationId,
    deadlineAtMs?: number,
    releaseClaim?: () => void,
    leave?: ZLinkActorLeave
  ): Promise<ZLinkActorJoinRuntimeResult<Message>>;
}
