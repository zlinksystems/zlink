import {
  type ActorRef,
  type RoutingId,
  type ZLinkActor,
  type ZLinkActorContext,
  type ZLinkActorJoinOperationId,
  type ZLinkSpot,
  ZLinkSpotKind
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBackendActorRef, ZLinkBackendMeshNode } from '../backend/contracts';
import { ZLinkConfigurationException } from '../configuration';
import { isStructuralGuardEnabled } from '../execution/state-lane';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { routingIdsEqual } from '../routing-id';
import type { ServiceSessionRelocationSeal } from '../foundation/service-stateful-wire-codec';
import type { DefaultZLinkActorContext } from './actor-context';
import { lookupNativeActorRef } from './actor-native-lookup';

export interface ZLinkRemoteBoundSessionTarget {
  readonly routerChannelId: string;
  readonly targetNodeRid: RoutingId;
  readonly spotId: RoutingId;
  readonly sessionNodeRid?: RoutingId;
  readonly sessionRid?: RoutingId;
  readonly sessionOwnerNodeGeneration?: bigint;
  readonly sessionOwnerId?: string;
  readonly sessionOwnerLeaseGeneration?: bigint;
  readonly bindingGeneration?: bigint;
  readonly previousAuthorityOwnerGeneration?: bigint;
  readonly previousOwnerLeaseGeneration?: bigint;
  readonly relocationSealId?: string;
  readonly serviceWireRelocation?: {
    readonly seal?: ServiceSessionRelocationSeal;
    readonly relocation: {
      readonly high: bigint;
      readonly low: bigint;
    };
    readonly coordinator: {
      readonly ownerId: string;
      readonly leaseGeneration: bigint;
      readonly nodeRid: string;
      readonly nodeGeneration: bigint;
      readonly expectedAuthorityStoreVersion: string;
    };
    readonly session: {
      readonly sessionOwnerNodeRid: string;
      readonly sessionOwnerNodeGeneration: bigint;
      readonly sessionOwnerId: string;
      readonly sessionOwnerLeaseGeneration: bigint;
      readonly sessionRid: string;
      readonly bindingGeneration: bigint;
    };
  };
}

/**
 * Session–Actor binding §5·§6: the Actor owner keeps one current binding. The
 * stored value is the binding identity and the route to its Session owner; a
 * relocation fence belongs to the relocation operation that created it.
 */
function boundSessionIdentity(
  target: ZLinkRemoteBoundSessionTarget
): ZLinkRemoteBoundSessionTarget {
  return {
    routerChannelId: target.routerChannelId,
    targetNodeRid: target.targetNodeRid,
    spotId: target.spotId,
    sessionNodeRid: target.sessionNodeRid,
    sessionRid: target.sessionRid,
    sessionOwnerNodeGeneration: target.sessionOwnerNodeGeneration,
    sessionOwnerId: target.sessionOwnerId,
    sessionOwnerLeaseGeneration: target.sessionOwnerLeaseGeneration,
    bindingGeneration: target.bindingGeneration
  };
}

type ZLinkRemoteSessionOwnerIdentity = Pick<
  ZLinkRemoteBoundSessionTarget,
  | 'sessionNodeRid'
  | 'sessionRid'
  | 'sessionOwnerNodeGeneration'
  | 'sessionOwnerId'
  | 'sessionOwnerLeaseGeneration'
>;

type ZLinkRemoteSessionOwnerLifecycle = Omit<ZLinkRemoteSessionOwnerIdentity, 'sessionRid'>;

function sameRemoteSessionOwnerLifecycle(
  left: ZLinkRemoteBoundSessionTarget,
  right: ZLinkRemoteSessionOwnerLifecycle
): boolean {
  return (
    left.sessionNodeRid !== undefined &&
    right.sessionNodeRid !== undefined &&
    left.sessionOwnerNodeGeneration !== undefined &&
    right.sessionOwnerNodeGeneration !== undefined &&
    routingIdsEqual(left.sessionNodeRid, right.sessionNodeRid) &&
    left.sessionOwnerNodeGeneration === right.sessionOwnerNodeGeneration
  );
}

function sameRemoteSessionOwner(
  left: ZLinkRemoteBoundSessionTarget,
  right: ZLinkRemoteSessionOwnerIdentity
): boolean {
  return (
    left.sessionRid !== undefined &&
    right.sessionRid !== undefined &&
    routingIdsEqual(left.sessionRid, right.sessionRid) &&
    sameRemoteSessionOwnerLifecycle(left, right)
  );
}

type ZLinkBoundSessionBindingIdentity = Pick<
  ZLinkRemoteBoundSessionTarget,
  keyof ZLinkRemoteSessionOwnerIdentity | 'bindingGeneration'
>;

function sameRemoteSessionBinding(
  left: ZLinkRemoteBoundSessionTarget,
  right: ZLinkBoundSessionBindingIdentity
): boolean {
  return (
    sameRemoteSessionOwner(left, right) &&
    left.bindingGeneration !== undefined &&
    right.bindingGeneration !== undefined &&
    left.bindingGeneration === right.bindingGeneration
  );
}

export interface ZLinkRemoteActorPacketTarget {
  readonly routerChannelId: string;
  readonly targetNodeRid: RoutingId;
  readonly spotId: RoutingId;
  readonly spotKind?: ZLinkSpotKind;
  readonly targetSpotGeneration?: bigint;
  readonly targetNodeGeneration?: bigint;
  readonly authorityOwnerGeneration?: bigint;
  readonly targetOwnerId?: string;
  readonly ownerLeaseGeneration?: bigint;
  readonly authorityStoreVersion?: string;
}

export interface ZLinkActorCreationOperation {
  readonly task: Promise<ZLinkActorCreationAttemptResult>;
  readonly created: boolean;
}

export type ZLinkActorCreationAttemptResult =
  | {
      readonly status: 'created';
      readonly actor: ZLinkActor;
      readonly reply?: unknown;
    }
  | {
      readonly status: 'rejected';
      readonly reply?: unknown;
    }
  | {
      readonly status: 'failed';
      readonly error: unknown;
    };

export interface ZLinkActorDestroyOperation {
  readonly accepted: Promise<void>;
  readonly terminal: Promise<void>;
  /** The turns that started or joined this destroy (Actor model §6.5, §6.8). */
  readonly callerTurns: Set<object>;
}

export function startActorTeardown(
  publishClosing: () => Promise<void>,
  teardown: () => Promise<void>,
  drained?: Promise<void>
): ZLinkActorDestroyOperation {
  const accepted = publishClosing();
  const ready = drained === undefined ? accepted : Promise.all([accepted, drained]);
  return { accepted, terminal: ready.then(teardown), callerTurns: new Set() };
}

export class ZLinkActorRuntimeState {
  private creationTask: Promise<ZLinkActorCreationAttemptResult> | undefined;
  private configured = false;
  private context: DefaultZLinkActorContext | undefined;
  private actorTypeValue: string | undefined;
  private meshNameValue: string | undefined;
  private actorValue: ZLinkActor | undefined;
  private spotValue: ZLinkSpot | undefined;
  private spotIdValue: RoutingId | undefined;
  private spotGenerationValue: bigint | undefined;
  private spotMembershipEpochValue = 0n;
  // Preserve the exact incarnation until teardown finalization, even after native removal.
  private nativeActorRefValue: ZLinkBackendActorRef | undefined;
  private nativeActorDestroyed = false;
  private entryNodeRidValue: RoutingId | undefined;
  boundSessionValue: ZLinkRemoteBoundSessionTarget | undefined;
  private remoteActorPacketTargetValue: ZLinkRemoteActorPacketTarget | undefined;
  private createRequestPayloadValue: Buffer | undefined;
  private ownsLocationValue = false;
  private locationGenerationValue: bigint | undefined;
  private movingValue = false;
  private deferredJoinId: ZLinkActorJoinOperationId | undefined;
  private destroyTask: ZLinkActorDestroyOperation | undefined;
  createdInTerm?: number;
  private destroyDecision: Promise<boolean> | undefined;
  private closingConfirmed = false;
  private executionDiscardedValue = false;
  private destroyAttempt = 0;

  constructor(
    readonly actorId: string,
    private readonly onLocationOwned?: () => void,
    private readonly onLocationReleased?: () => void,
    private readonly projectBoundSession?: (
      actor: ZLinkBackendActorRef,
      meshName: string | undefined
    ) => ZLinkRemoteBoundSessionTarget | null | undefined,
    private readonly sessionBindingNode?: (
      meshName: string | undefined
    ) => ZLinkBackendMeshNode | undefined,
    private readonly executionDecision?: (
      actor: ZLinkActor
    ) => import('../admission').ZLinkExecutionDecision | undefined
  ) {
    if (isStructuralGuardEnabled()) {
      guardBoundSessionTargetWrites(this);
    }
  }

  get actorType(): string | undefined {
    return this.actorTypeValue;
  }

  // The manager resolves RouteMesh membership once when it registers the
  // actor, so identity reads never re-enter the application provider.
  get meshName(): string | undefined {
    return this.meshNameValue;
  }

  rememberMeshName(meshName: string): void {
    this.meshNameValue = meshName;
  }

  get actor(): ZLinkActor | undefined {
    return this.actorValue;
  }

  /**
   * Location runtime §5.1: an Actor whose execution right was lost or whose local slot was
   * replaced by another instance must not invoke unstarted Join completion callbacks.
   * Normal destroy (`clearAfterDestroy`) clears `actorValue` without marking execution lost,
   * so an in-flight Join still delivers its completion callback.
   */
  canDeliverJoinCompletion(actor: ZLinkActor): boolean {
    return (
      this.executionDecision?.(actor) !== 'lost' &&
      (this.actorValue === undefined || this.actorValue === actor)
    );
  }

  get spot(): ZLinkSpot | undefined {
    return this.spotValue;
  }

  get spotId(): RoutingId | undefined {
    return this.spotIdValue;
  }

  get spotMembershipEpoch(): bigint {
    return this.spotMembershipEpochValue;
  }

  get spotGeneration(): bigint | undefined {
    return this.spotGenerationValue;
  }

  get nativeActorRef(): ZLinkBackendActorRef | undefined {
    return this.nativeActorRefValue;
  }

  currentActorRef(): ZLinkBackendActorRef {
    if (this.nativeActorRefValue === undefined) {
      throw new ZLinkConfigurationException(
        `Actor '${this.actorId}' lifecycle identity is not initialized.`
      );
    }
    return this.nativeActorRefValue;
  }

  get boundSessionBindingGeneration(): bigint {
    return this.boundSession?.bindingGeneration ?? 0n;
  }

  get entryNodeRid(): RoutingId | undefined {
    return this.entryNodeRidValue;
  }

  /** The one current Session binding of this Actor (Session–Actor binding §6). */
  get boundSession(): ZLinkRemoteBoundSessionTarget | undefined {
    const actorRef = this.nativeActorRefValue;
    const projected =
      actorRef === undefined ? undefined : this.projectBoundSession?.(actorRef, this.meshName);
    return projected === undefined ? this.boundSessionValue : (projected ?? undefined);
  }

  /**
   * The current binding when its Session owner is another node. A same-node
   * binding is served by the local Session registry, so remote routing sees
   * no target for it.
   */
  get remoteBoundSessionTarget(): ZLinkRemoteBoundSessionTarget | undefined {
    return this.remoteBoundSessionTargetFor(this.boundSession);
  }

  remoteBoundSessionTargetFor(
    binding: ZLinkRemoteBoundSessionTarget | undefined
  ): ZLinkRemoteBoundSessionTarget | undefined {
    const actorNodeRid = this.nativeActorRefValue?.nodeRid;
    return binding?.sessionNodeRid !== undefined &&
      actorNodeRid !== undefined &&
      routingIdsEqual(binding.sessionNodeRid, toFrameworkRoutingId(actorNodeRid))
      ? undefined
      : binding;
  }

  get remoteActorPacketTarget(): ZLinkRemoteActorPacketTarget | undefined {
    return this.remoteActorPacketTargetValue;
  }

  get createRequestPayload(): Buffer | undefined {
    return this.createRequestPayloadValue;
  }

  get isJoined(): boolean {
    return this.spotIdValue !== undefined;
  }

  get ownsLocation(): boolean {
    return this.ownsLocationValue;
  }

  get locationGeneration(): bigint | undefined {
    return this.locationGenerationValue;
  }

  get isDestroying(): boolean {
    return this.destroyTask !== undefined;
  }

  get isClosingConfirmed(): boolean {
    return this.closingConfirmed;
  }

  get isExecutionDiscarded(): boolean {
    return this.executionDiscardedValue;
  }

  markExecutionDiscarded(): void {
    this.executionDiscardedValue = true;
  }

  get destroyAttemptSequence(): number {
    return this.destroyAttempt;
  }

  /**
   * Waits for an in-flight Closing authority write without waiting for destroy teardown.
   * Returns true when Closing is confirmed (or completed), false when the actor remains active.
   */
  async awaitClosingDecision(): Promise<boolean> {
    while (this.destroyTask !== undefined) {
      if (this.closingConfirmed) return true;
      const current = this.destroyTask;
      const decided = await this.destroyDecision;
      if (decided === true) return true;
      if (this.destroyTask === current) return false;
    }
    return this.closingConfirmed;
  }

  /** True while a destroy that one of these turns started or joined is running. */
  isDestroyCalledFrom(turns: readonly object[]): boolean {
    return turns.some((turn) => this.destroyTask?.callerTurns.has(turn) === true);
  }

  get isSteadyReady(): boolean {
    return (
      this.actorValue !== undefined &&
      this.ownsLocationValue &&
      !this.movingValue &&
      !this.isDestroying
    );
  }

  get isMoving(): boolean {
    return this.movingValue;
  }

  get hasPendingMembershipTransition(): boolean {
    return this.movingValue || this.deferredJoinId !== undefined;
  }

  tryBeginDeferredJoin(operationId: ZLinkActorJoinOperationId): boolean {
    if (this.hasPendingMembershipTransition || this.isDestroying) {
      return false;
    }
    this.deferredJoinId = operationId;
    return true;
  }

  endDeferredJoin(operationId: ZLinkActorJoinOperationId): void {
    if (this.deferredJoinId === operationId) this.deferredJoinId = undefined;
  }

  get hasActorOrCreation(): boolean {
    return this.actorValue !== undefined || this.creationTask !== undefined;
  }

  beginMove(joinId?: ZLinkActorJoinOperationId): void {
    if (
      (this.deferredJoinId !== undefined && this.deferredJoinId !== joinId) ||
      this.isDestroying
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorMoving,
        `Actor '${this.actorId}' has a pending lifecycle operation.`,
        true
      );
    }
    if (this.movingValue) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor '${this.actorId}' is already moving.`
      );
    }
    this.movingValue = true;
  }

  endMove(): void {
    this.movingValue = false;
  }

  markLocationOwned(): void {
    this.ownsLocationValue = true;
    this.onLocationOwned?.();
  }

  markLocationReleased(): void {
    this.ownsLocationValue = false;
    this.onLocationReleased?.();
  }

  setLocationGeneration(generation: bigint): void {
    this.locationGenerationValue = generation;
  }

  getOrStartDestroy(
    entryNodeRid: RoutingId,
    start: (actorRef: ZLinkBackendActorRef | undefined) => ZLinkActorDestroyOperation
  ): ZLinkActorDestroyOperation {
    if (this.destroyTask !== undefined) {
      return this.destroyTask;
    }
    const actorRef = this.nativeActorRefValue;
    if (
      actorRef !== undefined &&
      !routingIdsEqual(toFrameworkRoutingId(actorRef.nodeRid), entryNodeRid)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor '${this.actorId}' is not owned by this Entry Spot.`
      );
    }

    const operation = start(this.nativeActorDestroyed ? undefined : actorRef);
    this.destroyAttempt += 1;
    this.destroyTask = operation;
    this.destroyDecision = operation.accepted.then(
      () => {
        if (this.destroyTask === operation) this.closingConfirmed = true;
        return true;
      },
      () => {
        if (this.destroyTask === operation) {
          this.destroyTask = undefined;
          this.destroyDecision = undefined;
        }
        return false;
      }
    );
    return operation;
  }

  markNativeActorDestroyed(actorRef: ZLinkBackendActorRef): void {
    if (this.nativeActorRefValue === actorRef) {
      this.nativeActorDestroyed = true;
    }
  }

  ownsContext(context: ZLinkActorContext): boolean {
    return this.context === context;
  }

  ensureContext(createContext: () => DefaultZLinkActorContext): DefaultZLinkActorContext {
    this.context ??= createContext();
    return this.context;
  }

  getOrStartCreation(
    actorType: string,
    failIfExists: boolean,
    createActor: () => Promise<ZLinkActorCreationAttemptResult>
  ): ZLinkActorCreationOperation {
    if (this.actorTypeValue !== undefined && this.actorTypeValue !== actorType) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorTypeMismatch,
        `Actor '${this.actorId}' already uses actor type '${this.actorTypeValue}', not '${actorType}'.`
      );
    }

    if (this.actorValue !== undefined) {
      if (failIfExists) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorAlreadyExists,
          `Actor '${this.actorId}' already exists.`
        );
      }
      return {
        task: Promise.resolve({ status: 'created', actor: this.actorValue }),
        created: false
      };
    }

    if (this.creationTask !== undefined) {
      if (failIfExists) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorAlreadyExists,
          `Actor '${this.actorId}' is already being created.`
        );
      }
      return { task: this.creationTask, created: false };
    }

    this.actorTypeValue = actorType;
    this.creationTask = createActor();
    return { task: this.creationTask, created: true };
  }

  clearFailedCreation(task: Promise<ZLinkActorCreationAttemptResult>): boolean {
    if (this.creationTask === task && this.actorValue === undefined) {
      this.context?.markAuthorityAbsent();
      this.context = undefined;
      this.creationTask = undefined;
      this.actorTypeValue = undefined;
      this.createRequestPayloadValue = undefined;
      this.configured = false;
      this.nativeActorRefValue = undefined;
      this.nativeActorDestroyed = false;
      this.entryNodeRidValue = undefined;
      return true;
    }
    return false;
  }

  bindActor(actor: ZLinkActor, context: ZLinkActorContext): void {
    if (actor.context.actorId !== this.actorId) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
        `Actor state id '${this.actorId}' does not match actor id '${actor.context.actorId}'.`
      );
    }
    if (actor.context !== context) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
        `Actor '${this.actorId}' must expose the context provided by its factory.`
      );
    }

    this.actorValue = actor;
    this.creationTask = undefined;
    if (!this.configured) {
      actor.configure?.();
      this.configured = true;
    }
  }

  ensureNativeActorRef(node: ZLinkBackendMeshNode, request?: Message): ZLinkBackendActorRef {
    if (this.nativeActorRefValue === undefined) {
      const existing = lookupNativeActorRef(node, this.actorId);
      const native =
        existing ??
        node.createActor(
          this.actorId,
          request === undefined ? undefined : Buffer.from(request.data())
        );
      this.nativeActorRefValue = {
        nodeRid: native.nodeRid as ZLinkBackendActorRef['nodeRid'],
        actorId: native.actorId,
        generation: native.generation
      };
    }
    this.entryNodeRidValue ??= toFrameworkRoutingId(this.nativeActorRefValue.nodeRid);
    return this.nativeActorRefValue;
  }

  setNativeActorRef(actorRef: ZLinkBackendActorRef): void {
    this.nativeActorRefValue = actorRef;
    this.nativeActorDestroyed = false;
    this.entryNodeRidValue ??= toFrameworkRoutingId(actorRef.nodeRid);
  }

  /** @internal Installs one authority-confirmed binding inside its Actor owner turn. */
  installBoundSessionBinding(target: ZLinkRemoteBoundSessionTarget): boolean {
    if (
      target.sessionNodeRid === undefined ||
      target.sessionRid === undefined ||
      target.sessionOwnerNodeGeneration === undefined ||
      target.sessionOwnerId === undefined ||
      target.sessionOwnerLeaseGeneration === undefined ||
      target.bindingGeneration === undefined
    ) {
      throw new TypeError('An installed bound Session target requires its binding identity.');
    }
    // The service registry accepted this identity in the Actor owner turn.
    this.boundSessionValue = boundSessionIdentity(target);
    return true;
  }

  /** Disconnect compares the registry identity even when no push route is available. */
  captureDisconnect(
    identity: import('./session-disconnected-wire').SessionDisconnectedIdentity
  ): (() => void) | false {
    const actor = this.nativeActorRefValue;
    const node = actor === undefined ? undefined : this.sessionBindingNode?.(this.meshName);
    const binding = actor === undefined ? undefined : node?.actorSessionBinding?.(actor);
    const current =
      binding === undefined
        ? node?.actorSessionBinding === undefined
          ? this.boundSession
          : undefined
        : { ...binding, sessionNodeRid: binding.sessionOwnerNodeRid };
    if (
      current !== undefined &&
      (!routingIdsEqual(current.sessionNodeRid, identity.sessionOwnerNodeRid) ||
        current.sessionOwnerNodeGeneration !== identity.sessionOwnerNodeGeneration ||
        current.bindingGeneration !== identity.bindingGeneration)
    )
      return false;
    return () => {
      if (binding !== undefined) node?.retireActorSessionBinding?.(binding);
      if (current !== undefined) this.retireBoundSessionBinding(current);
    };
  }

  /** @internal Removes only the exact authority-confirmed Session incarnation. */
  retireBoundSessionBinding(target: ZLinkBoundSessionBindingIdentity): boolean {
    if (
      target.sessionNodeRid === undefined ||
      target.sessionRid === undefined ||
      target.sessionOwnerNodeGeneration === undefined ||
      target.sessionOwnerId === undefined ||
      target.sessionOwnerLeaseGeneration === undefined ||
      target.bindingGeneration === undefined
    ) {
      throw new TypeError('A retired bound Session target requires its binding identity.');
    }
    const current = this.boundSessionValue;
    if (current === undefined || !sameRemoteSessionBinding(current, target)) return false;
    this.boundSessionValue = undefined;
    return true;
  }

  setEntryNodeRid(entryNodeRid: RoutingId): void {
    this.entryNodeRidValue = entryNodeRid;
  }

  setRemoteActorPacketTarget(target: ZLinkRemoteActorPacketTarget | undefined): void {
    this.remoteActorPacketTargetValue = target;
  }

  setCreateRequestPayload(payload: Buffer | Uint8Array): void {
    this.createRequestPayloadValue = Buffer.from(payload);
  }

  setJoinedSpot(
    spotId: RoutingId,
    spot?: ZLinkSpot,
    membershipEpoch = 0n,
    spotGeneration?: bigint
  ): void {
    this.spotIdValue = spotId;
    this.spotValue = spot;
    if (spotGeneration !== undefined && spotGeneration > 0n) {
      this.spotGenerationValue = spotGeneration;
    }
    this.spotMembershipEpochValue = membershipEpoch;
  }

  clearJoinedSpot(): void {
    this.spotIdValue = undefined;
    this.spotValue = undefined;
    this.spotGenerationValue = undefined;
    this.spotMembershipEpochValue = 0n;
  }

  clearAfterDestroy(authorityAbsent = false): void {
    if (authorityAbsent) this.context?.markAuthorityAbsent();
    this.creationTask = undefined;
    this.configured = false;
    this.context = undefined;
    this.actorTypeValue = undefined;
    this.actorValue = undefined;
    this.spotValue = undefined;
    this.spotIdValue = undefined;
    this.spotGenerationValue = undefined;
    this.spotMembershipEpochValue = 0n;
    this.nativeActorRefValue = undefined;
    this.nativeActorDestroyed = false;
    this.entryNodeRidValue = undefined;
    this.boundSessionValue = undefined;
    this.remoteActorPacketTargetValue = undefined;
    this.createRequestPayloadValue = undefined;
    this.ownsLocationValue = false;
    this.locationGenerationValue = undefined;
    this.movingValue = false;
    this.deferredJoinId = undefined;
    this.destroyTask = undefined;
    this.destroyDecision = undefined;
    this.closingConfirmed = false;
  }

  prepareForRemoteReentry(): void {
    if (this.remoteActorPacketTargetValue === undefined) return;
    this.markLocationReleased();
    this.creationTask = undefined;
    this.configured = false;
    this.context = undefined;
    this.actorTypeValue = undefined;
    this.actorValue = undefined;
    this.spotValue = undefined;
    this.spotIdValue = undefined;
    this.nativeActorRefValue = undefined;
    this.nativeActorDestroyed = false;
    // The arriving relocation installs the binding it carries.
    this.boundSessionValue = undefined;
    this.remoteActorPacketTargetValue = undefined;
    this.createRequestPayloadValue = undefined;
    this.locationGenerationValue = undefined;
    this.movingValue = false;
    this.deferredJoinId = undefined;
    this.destroyTask = undefined;
    this.destroyDecision = undefined;
    this.closingConfirmed = false;
  }
}

function guardBoundSessionTargetWrites(actor: ZLinkActorRuntimeState): void {
  let current: ZLinkRemoteBoundSessionTarget | undefined;
  Object.defineProperty(actor, 'boundSessionValue', {
    configurable: true,
    enumerable: true,
    get: () => current,
    set: (target: ZLinkRemoteBoundSessionTarget | undefined) => {
      if (
        target !== undefined &&
        new Error().stack?.includes('installBoundSessionBinding') !== true
      ) {
        throw new Error('Bound Session target must be installed by installBoundSessionBinding.');
      }
      current = target;
    }
  });
}

export function toFrameworkRoutingId(routingId: unknown): RoutingId {
  // Runtime routing identities are opaque binary values. Preserve binding
  // RoutingId instances so a later native call cannot reinterpret their
  // hexadecimal display string as different literal bytes.
  return routingId as unknown as RoutingId;
}

export function toFrameworkActorRef(actor: ZLinkBackendActorRef, meshName: string): ActorRef {
  const actorRef = {
    actorId: actor.actorId,
    objectGeneration: actor.generation,
    meshName,
    nodeRid: toFrameworkRoutingId(actor.nodeRid)
  };
  Object.defineProperty(actorRef, 'generation', {
    configurable: false,
    enumerable: false,
    value: actor.generation
  });
  return actorRef;
}
