import { requireUnreliableChannel } from '../streams/session-calls';
import { routingIdsEqual } from '../routing-id';
import {
  type RoutingId,
  type SpotId,
  type Type,
  type ZLinkActor,
  type ZLinkActorContext,
  type ZLinkActorJoinCompletion,
  type ZLinkActorJoinEntrySpotCall,
  type ZLinkActorJoinSpotCall,
  type ZLinkBoundSession,
  type ZLinkBoundSessionSendCall,
  ZLinkEncodedPayload,
  ZLinkFrameworkException,
  ZLinkMessage,
  type ZLinkMessageSerializer
} from '../../contracts';

import type { Message } from '../../contracts/Common/Message';
import { createZLinkMessageFromEncoded } from '../../contracts/Common/ZLinkMessage';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import { ZLinkConfigurationException } from '../configuration';
import { dispatchErrorDetails } from '../diagnostics/dispatch-error-details';
import { captureZLinkSpotSerialTurn, type ZLinkSpotSerialTurn } from '../execution';
import { createRandomOperationIdentity } from '../foundation/operation-identity';
import {
  isActorJoinSourcePreserved,
  ServiceRelocationAuthorityUnsettledAtStopError
} from '../foundation/service-relocation-coordinator';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { encodeFrameworkPayloadMessage, selectSerializer } from '../messaging/payload-codec';
import { deferActorJoin, ensureActorJoinScope } from './actor-join-deferred-scope';
import {
  ZLINK_ACTOR_LIFECYCLE_SNAPSHOT,
  type ZLinkActorLifecycleSnapshotSource
} from './actor-lifecycle-snapshot';
import type {
  ZLinkActorBoundSessionFactory,
  ZLinkActorJoinCoordinator,
  ZLinkActorLeave,
  ZLinkActorJoinRuntimeResult,
  ZLinkActorManagerOptions
} from './actor-runtime-contracts';
import { ZLinkActorRuntimeState, toFrameworkActorRef } from './actor-runtime-state';
const DEFAULT_ACTOR_JOIN_TIMEOUT_MS = 5_000;

const MAX_ACTOR_JOIN_TIMEOUT_MS = 2_147_483_647;

export const ZLINK_ACTOR_RETURN_TO_LOCAL_ENTRY = Symbol('zlink.actor.return-to-local-entry');

export class DefaultZLinkActorContext implements ZLinkActorContext {
  readonly boundSession: ZLinkBoundSession;
  private resolvedMeshName: string | undefined;
  // A retained bound Session keeps the terminal of the context that created it.
  private authorityAbsentValue = false;

  constructor(
    private readonly state: ZLinkActorRuntimeState,
    private readonly joinCoordinator: ZLinkActorJoinCoordinator | undefined,
    boundSessionFactory: ZLinkActorBoundSessionFactory | undefined,
    private readonly messageSerializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
    private readonly meshNameProvider: ZLinkActorManagerOptions['actorMeshNameProvider']
  ) {
    this.boundSession =
      boundSessionFactory?.(state.actorId, { state, context: this }) ?? new UnboundZLinkSession();
  }

  get authorityAbsent(): boolean {
    return this.authorityAbsentValue;
  }

  markAuthorityAbsent(): void {
    this.authorityAbsentValue = true;
  }

  canDeliverJoinCompletion(actor: ZLinkActor): boolean {
    return this.state.canDeliverJoinCompletion(actor);
  }

  get meshName(): string {
    // The membership resolves once per actor. A getter that re-entered the
    // application provider on every read would make an observable side effect
    // out of reading identity.
    if (this.resolvedMeshName !== undefined) {
      return this.resolvedMeshName;
    }
    const remembered = this.state.meshName;
    if (remembered !== undefined) {
      this.resolvedMeshName = remembered;
      return remembered;
    }
    const actorType = this.state.actorType;
    const meshName = actorType === undefined ? undefined : this.meshNameProvider?.(actorType);
    if (meshName === undefined) {
      throw new ZLinkConfigurationException(
        `Actor '${this.state.actorId}' does not belong to a registered RouteMesh.`
      );
    }
    this.resolvedMeshName = meshName;
    return meshName;
  }

  get actorId(): string {
    return this.state.actorId;
  }

  /** Actor-turn view of the single current Session binding (§7). */
  get currentSessionBinding() {
    return this.state.boundSession;
  }

  captureDisconnect(identity: import('./session-disconnected-wire').SessionDisconnectedIdentity) {
    return this.state.captureDisconnect(identity);
  }

  get objectGeneration(): bigint {
    return this.state.currentActorRef().generation;
  }

  get spotId(): SpotId | undefined {
    return this.state.spotId;
  }

  [ZLINK_ACTOR_LIFECYCLE_SNAPSHOT](): ZLinkActorLifecycleSnapshotSource {
    const nativeActorRef = this.state.nativeActorRef;
    const actorType = this.state.actorType;
    if (nativeActorRef === undefined || actorType === undefined) {
      throw new ZLinkConfigurationException(
        `Actor '${this.state.actorId}' lifecycle identity is not initialized.`
      );
    }
    return {
      actorRef: toFrameworkActorRef(nativeActorRef, this.meshName),
      actorType,
      membershipEpoch: this.state.spotMembershipEpoch
    };
  }

  joinSpot(spotId: SpotId, request?: unknown): ZLinkActorJoinSpotCall {
    return new DefaultZLinkActorJoinSpotCall(
      this.state,
      this.requireActor(),
      this.requireJoinCoordinator(),
      spotId,
      request,
      this.messageSerializers
    );
  }

  joinEntrySpot(request?: unknown): ZLinkActorJoinEntrySpotCall {
    return new DefaultZLinkActorJoinSpotCall(
      this.state,
      this.requireActor(),
      this.requireJoinCoordinator(),
      undefined,
      request,
      this.messageSerializers
    );
  }

  async [ZLINK_ACTOR_RETURN_TO_LOCAL_ENTRY](
    nodeRid: RoutingId | undefined,
    request: unknown,
    ensureSource: () => void,
    insideJoin?: () => boolean
  ): Promise<boolean> {
    return new Promise<boolean>((resolve, reject) => {
      this.returnToEntry(nodeRid, request, {
        ensureSource,
        committed: () => resolve(true),
        insideJoin
      }).then(resolve, reject);
    });
  }

  private async returnToEntry(
    nodeRid: RoutingId | undefined,
    request: unknown,
    leave: ZLinkActorLeave
  ): Promise<boolean> {
    const requestMessage = encodeJoinRequest(
      this.state,
      this.joinCoordinator,
      request,
      this.messageSerializers
    );
    try {
      const result = await this.requireJoinCoordinator().joinEntrySpot(
        this.requireActor(),
        this.state,
        nodeRid,
        requestMessage,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        leave
      );
      try {
        if (result.sourceCleanup !== undefined) {
          await result.sourceCleanup();
          return result.accepted;
        }
      } finally {
        result.reply?.close();
      }
      await result.finalizeDeferredJoin?.();
      return result.accepted;
    } finally {
      requestMessage.close();
    }
  }

  private requireActor(): ZLinkActor {
    if (this.state.actor === undefined) {
      throw new ZLinkConfigurationException('Actor context is not bound to an actor.');
    }
    return this.state.actor;
  }

  private requireJoinCoordinator(): ZLinkActorJoinCoordinator {
    if (this.joinCoordinator === undefined) {
      throw new ZLinkConfigurationException('Actor join runtime is not started.');
    }
    return this.joinCoordinator;
  }
}

class DefaultZLinkActorJoinSpotCall implements ZLinkActorJoinSpotCall, ZLinkActorJoinEntrySpotCall {
  private timeoutMs: number = DEFAULT_ACTOR_JOIN_TIMEOUT_MS;
  private deferred = false;

  constructor(
    private readonly state: ZLinkActorRuntimeState,
    private readonly actor: ZLinkActor,
    private readonly coordinator: ZLinkActorJoinCoordinator,
    private readonly spotId: SpotId | undefined,
    private readonly request: unknown,
    private readonly messageSerializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined
  ) {}

  timeout(timeoutMs: number): this {
    this.timeoutMs = validateJoinTimeout(timeoutMs);
    return this;
  }

  defer(): void {
    if (this.deferred) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.AlreadySubmitted,
        'Actor join call was already deferred.'
      );
    }
    this.deferred = true;
    ensureActorJoinScope();
    const { actor, state, coordinator, spotId, messageSerializers } = this;
    const sourceNodeRid = state.nativeActorRef?.nodeRid;
    const operationId = createJoinOperationId();
    const deadline = createJoinDeadline(this.timeoutMs);
    let request: Message | undefined;
    try {
      request = encodeJoinRequest(state, coordinator, this.request, messageSerializers, spotId);
      claimDeferredJoin(state, operationId);
    } catch (error) {
      deadline.close();
      request?.close();
      throw error;
    }

    const snapshot = request;
    const start = async (): Promise<ZLinkActorJoinRuntimeResult<Message>> => {
      coordinator.beginDeferredJoin?.(actor, state);
      const args = [
        snapshot,
        remainingJoinTimeout(deadline.atMs),
        deadline.signal,
        operationId,
        deadline.atMs,
        releaseClaim
      ] as const;
      return spotId === undefined
        ? coordinator.joinEntrySpot(actor, state, undefined, ...args)
        : coordinator.joinSpot(actor, state, spotId, ...args);
    };
    let pending: Promise<ZLinkActorJoinRuntimeResult<Message>> | undefined;
    const closeRequest = () => {
      deadline.close();
      snapshot.close();
    };
    let claimHeld = true;
    const releaseClaim = () => {
      if (!claimHeld) return;
      claimHeld = false;
      state.endDeferredJoin(operationId);
    };
    const reportFailure = (error: unknown) =>
      traceJoinError(actor, error, coordinator, ZLinkDispatchErrorAction.Drop);
    deferActorJoin({
      actorId: state.actorId,
      reportFailure,
      prepare: async () => {
        pending = start();
        void pending.catch(() => undefined);
        if (captureZLinkSpotSerialTurn() === undefined) await pending.catch(() => undefined);
      },
      discard: async () => {
        try {
          if (pending !== undefined) await coordinator.abortDeferredJoin?.(actor, state);
        } finally {
          releaseClaim();
          closeRequest();
        }
      },
      execute: async () => {
        const turn = captureZLinkSpotSerialTurn();
        try {
          let result: ZLinkActorJoinRuntimeResult<Message>;
          try {
            const admission = pending ?? start();
            result = await (turn === undefined ? admission : turn.yieldFrameworkPromise(admission));
          } catch (error) {
            if (isActorJoinSourcePreserved(error)) return;
            await coordinator.abortDeferredJoin?.(actor, state).catch(reportFailure);
            await notifyJoinFailure(state, actor, operationId, error, coordinator, releaseClaim);
            return;
          } finally {
            closeRequest();
          }
          await settleDeferredJoin(
            sourceNodeRid,
            turn,
            state,
            actor,
            operationId,
            result,
            coordinator,
            messageSerializers,
            releaseClaim
          );
        } finally {
          releaseClaim();
        }
      }
    });
  }
}

// Spec 04-actor-model §8.1: an operation needing a bound session with no valid
// binding fails, and the failure surfaces at the call's terminal like every
// other call failure — not thrown while the call is being built. send() used to
// throw, so a caller could not await the rejection the way the other languages
// do.
class UnboundZLinkSession implements ZLinkBoundSession {
  send(): ZLinkBoundSessionSendCall {
    return new UnboundZLinkSessionSendCall();
  }

  async disconnect(): Promise<void> {
    throw unboundSessionFailure();
  }
}

class UnboundZLinkSessionSendCall implements ZLinkBoundSessionSendCall {
  unreliable(channel: number): this {
    requireUnreliableChannel(channel);
    return this;
  }

  metadata(): this {
    return this;
  }

  async submit(): Promise<void> {
    throw unboundSessionFailure();
  }
}

function unboundSessionFailure(): Error {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
    'Actor session is not bound.',
    true
  );
}

function encodeJoinRequest(
  state: ZLinkActorRuntimeState,
  coordinator: ZLinkActorJoinCoordinator | undefined,
  request: unknown,
  serializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  spotId?: SpotId
): Message {
  if (request === undefined) return RuntimeMessage.from(Buffer.alloc(0));
  try {
    return encodeFrameworkPayloadMessage(request, serializers);
  } catch (error) {
    coordinator?.dispatchErrors?.()?.reportEncodeFailure(error, request, undefined, {
      surface: ZLinkDispatchErrorSurface.SpotActor,
      messageKind: ZLinkDispatchMessageKind.ActorRequest,
      actorId: state.actorId,
      meshName: state.meshName,
      spotId: spotId === undefined ? undefined : String(spotId)
    });
    throw error;
  }
}

function validateJoinTimeout(timeoutMs: number): number {
  const rounded = Math.ceil(timeoutMs);
  if (!Number.isFinite(timeoutMs) || rounded < 1 || rounded > MAX_ACTOR_JOIN_TIMEOUT_MS) {
    throw new ZLinkConfigurationException(
      `Actor join timeout must be a finite value from 1 through ${MAX_ACTOR_JOIN_TIMEOUT_MS} milliseconds.`
    );
  }
  return rounded;
}

function claimDeferredJoin(
  state: ZLinkActorRuntimeState,
  operationId: ReturnType<typeof createJoinOperationId>
): void {
  if (!state.tryBeginDeferredJoin(operationId)) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.ActorMoving,
      `Actor '${state.actorId}' already has a pending membership transition.`,
      true
    );
  }
}

function remainingJoinTimeout(deadline: number): number {
  const remaining = deadline - performance.now();
  if (remaining <= 0) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
      'Deferred Actor join deadline elapsed before activation.',
      true
    );
  }
  return Math.ceil(remaining);
}

export function createJoinDeadline(timeoutMs: number): {
  readonly atMs: number;
  readonly signal: AbortSignal;
  close(): void;
} {
  const controller = new AbortController();
  const atMs = performance.now() + timeoutMs;
  const timer = setTimeout(
    () =>
      controller.abort(
        createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
          'Actor join exceeded its absolute deadline.',
          true
        )
      ),
    timeoutMs
  );
  return {
    atMs,
    signal: controller.signal,
    close: () => clearTimeout(timer)
  };
}

function createJoinOperationId(): { readonly high: bigint; readonly low: bigint } {
  return createRandomOperationIdentity();
}

async function settleDeferredJoin(
  sourceNodeRid: RoutingId | undefined,
  turn: ZLinkSpotSerialTurn | undefined,
  state: ZLinkActorRuntimeState,
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  result: ZLinkActorJoinRuntimeResult<Message>,
  coordinator: ZLinkActorJoinCoordinator,
  messageSerializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  releaseClaim: () => void
): Promise<void> {
  if (result.sourceCleanup !== undefined) {
    await completeRelayedJoin(
      result.sourceCleanup,
      turn,
      actor,
      operationId,
      coordinator,
      releaseClaim
    );
    return;
  }
  try {
    if (
      !result.accepted ||
      sourceNodeRid === undefined ||
      result.actor === undefined ||
      routingIdsEqual(sourceNodeRid, result.actor.nodeRid)
    ) {
      await notifyJoinCompletion(
        state,
        actor,
        operationId,
        result,
        coordinator,
        messageSerializers,
        releaseClaim
      );
    } else {
      result.reply?.close();
      releaseClaim();
    }
  } finally {
    releaseClaim();
    const finalization = result.finalizeDeferredJoin?.();
    if (finalization !== undefined) {
      // Releasing a rejected provisional handoff can enqueue source
      // backlog behind this same Spot turn. Yield the lifecycle boundary
      // so replay can run without overtaking the completion callback.
      await (turn === undefined ? finalization : turn.yieldFrameworkPromise(finalization));
    }
  }
}

async function notifyJoinCompletion(
  state: ZLinkActorRuntimeState,
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  result: ZLinkActorJoinRuntimeResult<Message>,
  coordinator: ZLinkActorJoinCoordinator,
  serializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  releaseClaim: () => void
): Promise<void> {
  try {
    if (!state.canDeliverJoinCompletion(actor)) {
      result.reply?.close();
      return;
    }
    const reply = result.reply === undefined ? undefined : joinReply(result.reply, serializers);
    result.reply?.close();
    // `reply`는 계약상 선택 항목이라 없을 때는 key 자체를 만들지 않는다.
    const replyField = reply === undefined ? {} : { reply };
    const completion: ZLinkActorJoinCompletion = result.accepted
      ? {
          status: 'accepted',
          operationId,
          actor: result.actor!,
          ...replyField
        }
      : {
          status: 'rejected',
          operationId,
          ...replyField
        };
    try {
      const callback = actor.onJoinCompleted?.(completion);
      if (callback !== undefined) await callback;
    } catch (error) {
      if (
        completion.status !== 'accepted' ||
        coordinator.onAcceptedJoinCompletionFailure === undefined
      )
        throw error;
      coordinator.onAcceptedJoinCompletionFailure(actor, error);
    }
  } finally {
    releaseClaim();
  }
}

/**
 * A reply from another node arrives without the content type its Spot encoded it with, so the class
 * the application asks for selects the serializer, as the class of the reply did at the Spot.
 */
function joinReply(
  reply: Message,
  serializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined
): ZLinkMessage {
  const payload = ZLinkEncodedPayload.from(reply.data());
  return createZLinkMessageFromEncoded(payload, <T>(type?: Type<T>) => {
    const serializer =
      type === undefined ? undefined : selectSerializer(undefined, serializers, type);
    return serializer === undefined
      ? ZLinkMessage.fromEncoded(payload).decode(type)
      : serializer.deserialize(payload, type!);
  });
}

async function completeRelayedJoin(
  sourceCleanup: () => Promise<void>,
  turn: ZLinkSpotSerialTurn | undefined,
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  coordinator: ZLinkActorJoinCoordinator,
  releaseClaim: () => void
): Promise<void> {
  try {
    const cleanup = sourceCleanup();
    await (turn === undefined ? cleanup : turn.yieldFrameworkPromise(cleanup));
  } catch (error) {
    if (isActorJoinSourcePreserved(error)) {
      return;
    }
    if (error instanceof ServiceRelocationAuthorityUnsettledAtStopError) {
      // Membership §4 and §11: the target may already have accepted this operation.
      traceJoinError(actor, error, coordinator, ZLinkDispatchErrorAction.Drop, operationId);
    } else {
      traceJoinError(actor, error, coordinator, ZLinkDispatchErrorAction.Drop);
      throw error;
    }
  } finally {
    releaseClaim();
  }
}

async function notifyJoinFailure(
  state: ZLinkActorRuntimeState,
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  error: unknown,
  coordinator: ZLinkActorJoinCoordinator | undefined,
  releaseClaim: () => void
): Promise<void> {
  try {
    if (!state.canDeliverJoinCompletion(actor)) return;
    const frameworkError =
      error instanceof ZLinkFrameworkException
        ? error
        : createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.RequestFailed,
            'Deferred actor join failed.',
            false,
            error
          );
    traceJoinError(actor, error, coordinator, ZLinkDispatchErrorAction.ReplyError);
    const callback = actor.onJoinCompleted?.({
      status: 'failed',
      operationId,
      kind: frameworkError.kind
    });
    if (callback !== undefined) await callback;
  } finally {
    releaseClaim();
  }
}

function traceJoinError(
  actor: ZLinkActor,
  error: unknown,
  coordinator: ZLinkActorJoinCoordinator | undefined,
  errorAction: ZLinkDispatchErrorAction,
  operationId?: { readonly high: bigint; readonly low: bigint }
): void {
  //  The completion carries only an error kind, so trace the cause on the
  //  message flow under the same flow id as the Join that produced it.
  const tracePoint = coordinator?.messageFlow?.()?.begin(ZLinkMessageFlowOutcome.Error);
  const errorDetails = tracePoint === undefined ? undefined : dispatchErrorDetails(error);
  tracePoint?.trace({
    outcome: ZLinkMessageFlowOutcome.Error,
    surface: ZLinkDispatchErrorSurface.SpotActor,
    messageKind: ZLinkDispatchMessageKind.ActorRequest,
    packetName: 'JoinSpot',
    actorId: actor.context.actorId,
    errorReason: ZLinkDispatchErrorReason.HandlerException,
    errorAction,
    correlationId: operationId === undefined ? undefined : `${operationId.high}:${operationId.low}`,
    errorType: errorDetails?.errorType,
    errorMessage: errorDetails?.errorMessage
  });
}
