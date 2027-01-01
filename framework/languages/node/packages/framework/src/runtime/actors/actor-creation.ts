import { isCreationPreparationError } from '../creation-preparation-error';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type RoutingId,
  type Type,
  type ZLinkActor,
  type ZLinkActorCreateResponse,
  type ZLinkActorFactory
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { ZLinkMessage } from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import { ZLinkConfigurationException } from '../configuration';
import { disposeLifecycleHandlers } from '../handlers/handler-instance-scope';
import type { ZLinkDetachedTaskRunner } from '../spots/spot-actor-join-dispatch';
import { DefaultZLinkActorContext } from './actor-context';
import {
  ZLinkActorRuntimeState,
  toFrameworkActorRef,
  toFrameworkRoutingId,
  type ZLinkActorCreationAttemptResult
} from './actor-runtime-state';
import type { ZLinkActorManagerOptions } from './actor-runtime-contracts';

export interface ZLinkActorCreateRequest {
  readonly nativeRequest: Message | undefined;
  readonly callbackRequest: ZLinkMessage;
}

export class ZLinkActorCreationCoordinator {
  constructor(
    private readonly options: ZLinkActorManagerOptions,
    private readonly detachedTaskRunner: ZLinkDetachedTaskRunner
  ) {}

  async createActor(
    actorId: string,
    actorType: string,
    state: ZLinkActorRuntimeState,
    createRequest: ZLinkActorCreateRequest,
    claimLocation: boolean,
    signal?: AbortSignal,
    createdInTerm?: number
  ): Promise<ZLinkActorCreationAttemptResult> {
    const lifecycle = this.options.locationLifecycle;
    state.createdInTerm = createdInTerm ?? captureLifecycleExecutionTerm(lifecycle);
    if (lifecycle !== undefined && claimLocation) {
      const nodeRid = this.resolveLocationNodeRid(state.meshName);
      const activation = await lifecycle.executeActorClaimThenActivate(
        actorType,
        actorId,
        nodeRid,
        async () => {
          // A target takeover is the commit point of an in-flight remote move.
          // Keep the source runtime state until the commit reply installs the
          // remote ActorRef used to finish the caller's current request.
          if (state.isMoving || state.remoteActorPacketTarget !== undefined) {
            return;
          }
          if (state.actor !== undefined) lifecycle.discardExecution(state.actor);
          // Execution discard can already have cleared the Actor and its creation.
          if (!state.hasActorOrCreation) return;
          try {
            await this.options.actorDestroyedCleanup?.(actorId);
          } finally {
            state.clearAfterDestroy();
          }
        },
        () => this.createActorAfterClaim(actorId, actorType, state, createRequest, true, signal)
      );
      if (activation.activated !== undefined) {
        if (activation.activated.status !== 'created') {
          await lifecycle.releaseActor(actorType, actorId);
          return activation.activated;
        }
        if (activation.generation !== undefined) {
          state.setLocationGeneration(activation.generation);
        }
        state.markLocationOwned();
        return activation.activated;
      }
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorCreateFailed,
        activation.existingLocation === undefined
          ? `Actor '${actorId}' location claim was rejected and no live location row was found.`
          : `Actor '${actorId}' is already active on node '${activation.existingLocation.ownerNodeRid}' (location claim conflict).`
      );
    }

    return await this.createActorAfterClaim(
      actorId,
      actorType,
      state,
      createRequest,
      claimLocation,
      signal
    );
  }

  async materializeTransferredActor(
    actorId: string,
    actorType: string,
    state: ZLinkActorRuntimeState,
    restore: ((actor: ZLinkActor) => Promise<void>) | undefined
  ): Promise<ZLinkActorCreationAttemptResult> {
    const lifecycle = this.options.locationLifecycle;
    const createdInTerm = captureLifecycleExecutionTerm(lifecycle);
    state.createdInTerm = createdInTerm;
    const context = state.ensureContext(
      () =>
        new DefaultZLinkActorContext(
          state,
          this.options.joinCoordinator,
          this.options.boundSessionFactory,
          this.options.messageSerializers,
          this.options.actorMeshNameProvider
        )
    );
    let actor: ZLinkActor | undefined;
    try {
      actor = await (await this.createFactory(actorType)).create(context);
      attachTransferredActorContext(actor, context);
      await restore?.(actor);
      if (
        createdInTerm !== undefined &&
        checkLifecycleExecutionTerm(lifecycle, createdInTerm) === 'lost'
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          `Actor '${actorId}' execution authority was discarded during transfer.`
        );
      }
      state.bindActor(actor, context);
    } catch (error) {
      if (actor !== undefined && state.actor !== actor) {
        await disposeLifecycleHandlers(actor, this.detachedTaskRunner);
      }
      throw error;
    }
    const nativeActorNode =
      this.options.nativeActorNode ?? this.options.nativeActorNodeProvider?.(state.meshName);
    if (nativeActorNode !== undefined) {
      state.ensureNativeActorRef(nativeActorNode);
    }
    return { status: 'created', actor };
  }

  private async createActorAfterClaim(
    actorId: string,
    actorType: string,
    state: ZLinkActorRuntimeState,
    createRequest: ZLinkActorCreateRequest,
    updateLocation: boolean,
    signal?: AbortSignal
  ): Promise<ZLinkActorCreationAttemptResult> {
    const nativeActorNode =
      this.options.nativeActorNode ?? this.options.nativeActorNodeProvider?.(state.meshName);
    let factory: ZLinkActorFactory;
    try {
      await this.options.admission?.waitForExecutionTerm(state.createdInTerm, signal);
      factory = await this.createFactory(actorType);
      signal?.throwIfAborted();
    } catch (error) {
      await this.discardStagingActor(state, nativeActorNode);
      throw error;
    }
    const context = state.ensureContext(
      () =>
        new DefaultZLinkActorContext(
          state,
          this.options.joinCoordinator,
          this.options.boundSessionFactory,
          this.options.messageSerializers,
          this.options.actorMeshNameProvider
        )
    );
    let actor: ZLinkActor;
    try {
      actor = await factory.create(context, signal);
    } catch (error) {
      await this.discardStagingActor(state, nativeActorNode);
      return { status: 'failed', error };
    }
    let meshName: string;
    let nodeRid: RoutingId | undefined;
    try {
      signal?.throwIfAborted();
      if (actor.context !== context || actor.context.actorId !== context.actorId) {
        throw new ZLinkConfigurationException(
          `Actor factory '${actorType}' must return an Actor bound to the exact supplied context.`
        );
      }
      meshName = state.meshName ?? '';
      if (meshName.length === 0 && state.nativeActorRef === undefined) {
        throw new ZLinkConfigurationException(`Actor '${actorId}' has no RouteMesh identity.`);
      }
      if (nativeActorNode !== undefined) {
        const actorRef = state.ensureNativeActorRef(nativeActorNode, createRequest.nativeRequest);
        nodeRid = toFrameworkRoutingId(actorRef.nodeRid);
      } else {
        nodeRid = this.options.actorCreatedNodeRidProvider?.(meshName);
      }
    } catch (error) {
      await this.discardStagingActor(state, nativeActorNode, actor);
      throw error;
    }

    let response: ZLinkActorCreateResponse;
    try {
      response =
        nodeRid === undefined
          ? { accepted: true }
          : ((await this.options.actorCreatedNotifier?.(
              nodeRid,
              actor,
              createRequest.callbackRequest,
              signal
            )) ?? { accepted: true });
    } catch (error) {
      await this.discardStagingActor(state, nativeActorNode, actor);
      if (isCreationPreparationError(error)) throw error;
      return { status: 'failed', error };
    }
    if (!response.accepted) {
      await this.discardStagingActor(state, nativeActorNode, actor);
      return { status: 'rejected', reply: response.reply };
    }

    try {
      signal?.throwIfAborted();
      const createdInTerm = state.createdInTerm;
      await this.options.admission?.waitForExecutionTerm(createdInTerm, signal);
      if (
        createdInTerm !== undefined &&
        checkLifecycleExecutionTerm(this.options.locationLifecycle, createdInTerm) === 'lost'
      ) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          `Actor '${actorId}' execution authority was discarded during creation.`
        );
      }
      if (this.options.admission?.isInMembershipOperation !== true) {
        this.options.admission?.requireActorCreate(actorId, state.meshName);
      }
      state.bindActor(actor, context);
      if (nativeActorNode !== undefined) {
        const actorRef = state.nativeActorRef!;
        if (updateLocation) {
          await this.options.locationLifecycle?.setActorRef(
            actorType,
            actorId,
            toFrameworkActorRef(actorRef, meshName),
            nativeActorNode.status().lifecycleGeneration
          );
          const requestBytes = createRequest.nativeRequest?.data();
          if (requestBytes === undefined) {
            throw new TypeError(`Actor '${actorId}' creation requires its native request bytes.`);
          }
          await this.options.publishActorAuthority?.(
            actorType,
            toFrameworkActorRef(actorRef, meshName),
            nativeActorNode.status().lifecycleGeneration,
            requestBytes,
            signal
          );
        }
      } else if (nodeRid !== undefined && updateLocation) {
        await this.options.locationLifecycle?.setActorRef(
          actorType,
          actorId,
          toFrameworkActorRef(state.currentActorRef(), meshName),
          0n
        );
      }
      return { status: 'created', actor, reply: response.reply };
    } catch (error) {
      await this.discardStagingActor(state, nativeActorNode, actor);
      throw error;
    }
  }

  private async discardStagingActor(
    state: ZLinkActorRuntimeState,
    nativeActorNode: ZLinkActorManagerOptions['nativeActorNode'],
    actor?: ZLinkActor
  ): Promise<void> {
    try {
      const actorRef = state.nativeActorRef;
      if (nativeActorNode !== undefined && actorRef !== undefined) {
        await nativeActorNode.destroyActor(actorRef, 0);
        state.markNativeActorDestroyed(actorRef);
      }
    } finally {
      if (actor !== undefined && state.actor !== actor) {
        await disposeLifecycleHandlers(actor, this.detachedTaskRunner);
      }
    }
  }

  private resolveLocationNodeRid(meshName?: string): RoutingId {
    const nativeActorNode =
      this.options.nativeActorNode ?? this.options.nativeActorNodeProvider?.(meshName);
    const nodeRid =
      nativeActorNode === undefined
        ? this.options.actorCreatedNodeRidProvider?.(meshName)
        : toFrameworkRoutingId(nativeActorNode.status().routingId as never);
    if (nodeRid === undefined) {
      throw new ZLinkConfigurationException('Location actor claim requires a node routing id.');
    }
    return nodeRid;
  }

  private async createFactory(actorType: string): Promise<ZLinkActorFactory> {
    const factoryOrType = this.options.actorFactories.get(actorType);
    if (factoryOrType === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        `Actor factory '${actorType}' is not registered.`
      );
    }
    if (typeof factoryOrType === 'function') {
      const type = factoryOrType as Type<ZLinkActorFactory>;
      return await createProviderInstance(type, this.options.providerResolver);
    }
    return factoryOrType;
  }
}

function attachTransferredActorContext(actor: ZLinkActor, context: ZLinkActor['context']): void {
  const current = (actor as { context?: ZLinkActor['context'] }).context;
  if (current === context) {
    return;
  }
  Object.defineProperty(actor, 'context', {
    configurable: false,
    enumerable: true,
    writable: false,
    value: context
  });
}

async function createProviderInstance<T>(
  type: Type<T>,
  resolver: ZLinkProviderResolver | undefined
): Promise<T> {
  const existing = resolver?.get?.(type);
  if (existing !== undefined) {
    return existing;
  }
  const created = await resolver?.create?.(type);
  if (created !== undefined) {
    return created;
  }
  return new (type as new () => T)();
}

function captureLifecycleExecutionTerm(lifecycle: unknown): number | undefined {
  const candidate = lifecycle as { captureExecutionTerm?(): number | undefined } | undefined;
  return candidate?.captureExecutionTerm?.();
}

function checkLifecycleExecutionTerm(
  lifecycle: unknown,
  createdInTerm: number
): 'allowed' | 'paused' | 'lost' | undefined {
  const candidate = lifecycle as
    { checkExecutionTerm?(term: number): 'allowed' | 'paused' | 'lost' } | undefined;
  return candidate?.checkExecutionTerm?.(createdInTerm);
}
