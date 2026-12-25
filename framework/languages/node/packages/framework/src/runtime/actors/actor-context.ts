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
import { deferActorJoin } from './actor-join-deferred-scope';
import {
  ZLINK_ACTOR_LIFECYCLE_SNAPSHOT,
  type ZLinkActorLifecycleSnapshotSource
} from './actor-lifecycle-snapshot';
import type {
  ZLinkActorBoundSessionFactory,
  ZLinkActorJoinCoordinator,
  ZLinkActorManagerOptions
} from './actor-runtime-contracts';
import { ZLinkActorRuntimeState, toFrameworkActorRef } from './actor-runtime-state';
const DEFAULT_ACTOR_JOIN_TIMEOUT_MS = 5_000;

const MAX_ACTOR_JOIN_TIMEOUT_MS = 2_147_483_647;

export const ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME = Symbol('zlink.actor.join-entry-spot-runtime');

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
    return new DefaultZLinkActorJoinEntrySpotCall(
      this.state,
      this.requireActor(),
      this.requireJoinCoordinator(),
      request,
      this.messageSerializers
    );
  }

  async [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](
    nodeRid: RoutingId | undefined,
    request: unknown,
    signal?: AbortSignal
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
        signal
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

class DefaultZLinkActorJoinSpotCall implements ZLinkActorJoinSpotCall {
  private timeoutMs: number = DEFAULT_ACTOR_JOIN_TIMEOUT_MS;
  private deferred = false;
  private readonly turn = captureZLinkSpotSerialTurn();

  constructor(
    private readonly state: ZLinkActorRuntimeState,
    private readonly actor: ZLinkActor,
    private readonly coordinator: ZLinkActorJoinCoordinator,
    private readonly spotId: SpotId,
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
    const deadline = createDeferredJoinDeadline(this.timeoutMs);
    const sourceNodeRid = this.state.nativeActorRef?.nodeRid;
    const requestMessage = encodeJoinRequest(
      this.state,
      this.coordinator,
      this.request,
      this.messageSerializers,
      this.spotId
    );
    try {
      claimDeferredJoin(this.state);
    } catch (error) {
      deadline.close();
      requestMessage.close();
      throw error;
    }
    const operationId = createJoinOperationId();
    let discarded = false;
    let prepared = false;
    let pendingJoin:
      Promise<import('./actor-runtime-contracts').ZLinkActorJoinRuntimeResult<Message>> | undefined;
    const discard = async (): Promise<void> => {
      if (discarded) return;
      discarded = true;
      this.state.endDeferredJoin();
      try {
        await this.coordinator.abortDeferredJoin?.(this.actor, this.state);
      } finally {
        deadline.close();
        requestMessage.close();
      }
    };
    try {
      deferActorJoin({
        prepare: async () => {
          if (prepared) return;
          prepared = true;
          this.state.endDeferredJoin();
          try {
            // The provisional ingress fence is installed only after the
            // handler terminal. Target admission starts before reply encoding,
            // while completion and finalization remain in execute().
            this.coordinator.beginDeferredJoin?.(this.actor, this.state);
            pendingJoin = this.coordinator.joinSpot(
              this.actor,
              this.state,
              this.spotId,
              requestMessage,
              remainingJoinTimeout(deadline.atMs),
              deadline.signal,
              operationId,
              deadline.atMs
            );
            if (this.turn === undefined) {
              await pendingJoin.catch(() => undefined);
            }
          } catch (error) {
            pendingJoin = Promise.reject(error);
            void pendingJoin.catch(() => undefined);
          }
        },
        discard,
        execute: async () => {
          let result: import('./actor-runtime-contracts').ZLinkActorJoinRuntimeResult<Message>;
          try {
            const pending =
              pendingJoin ??
              this.coordinator.joinSpot(
                this.actor,
                this.state,
                this.spotId,
                requestMessage,
                remainingJoinTimeout(deadline.atMs),
                deadline.signal,
                operationId,
                deadline.atMs
              );
            result =
              this.turn === undefined
                ? await pending
                : await this.turn.yieldFrameworkPromise(pending);
          } catch (error) {
            this.state.endDeferredJoin();
            await this.coordinator
              .abortDeferredJoin?.(this.actor, this.state)
              .catch(() => undefined);
            await notifyJoinFailure(this.actor, operationId, error, this.coordinator);
            return;
          } finally {
            deadline.close();
            requestMessage.close();
          }
          if (result.sourceCleanup !== undefined) {
            try {
              await completeRelayedJoin(
                result.sourceCleanup,
                this.turn,
                this.actor,
                operationId,
                this.coordinator
              );
            } finally {
              this.state.endDeferredJoin();
            }
            return;
          }
          if (
            !result.accepted ||
            sourceNodeRid === undefined ||
            result.actor === undefined ||
            routingIdsEqual(sourceNodeRid, result.actor.nodeRid)
          ) {
            await notifyJoinCompletion(
              this.actor,
              operationId,
              result,
              this.coordinator,
              this.messageSerializers
            );
          } else {
            result.reply?.close();
          }
          const finalization = result.finalizeDeferredJoin?.();
          if (finalization !== undefined) {
            // Releasing a rejected provisional handoff can enqueue source
            // backlog behind this same Spot turn. Yield the lifecycle boundary
            // so replay can run without overtaking the completion callback.
            await (this.turn === undefined
              ? finalization
              : this.turn.yieldFrameworkPromise(finalization));
          }
        }
      });
    } catch (error) {
      void discard().catch(() => undefined);
      throw error;
    }
  }
}

class DefaultZLinkActorJoinEntrySpotCall implements ZLinkActorJoinEntrySpotCall {
  private timeoutMs: number = DEFAULT_ACTOR_JOIN_TIMEOUT_MS;
  private deferred = false;
  private readonly turn = captureZLinkSpotSerialTurn();

  constructor(
    private readonly state: ZLinkActorRuntimeState,
    private readonly actor: ZLinkActor,
    private readonly coordinator: ZLinkActorJoinCoordinator,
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
    const deadline = createDeferredJoinDeadline(this.timeoutMs);
    const sourceNodeRid = this.state.nativeActorRef?.nodeRid;
    const requestMessage = encodeJoinRequest(
      this.state,
      this.coordinator,
      this.request,
      this.messageSerializers
    );
    try {
      claimDeferredJoin(this.state);
    } catch (error) {
      deadline.close();
      requestMessage.close();
      throw error;
    }
    const operationId = createJoinOperationId();
    let discarded = false;
    let prepared = false;
    let pendingJoin:
      Promise<import('./actor-runtime-contracts').ZLinkActorJoinRuntimeResult<Message>> | undefined;
    const discard = async (): Promise<void> => {
      if (discarded) return;
      discarded = true;
      this.state.endDeferredJoin();
      try {
        await this.coordinator.abortDeferredJoin?.(this.actor, this.state);
      } finally {
        deadline.close();
        requestMessage.close();
      }
    };
    try {
      deferActorJoin({
        prepare: async () => {
          if (prepared) return;
          prepared = true;
          this.state.endDeferredJoin();
          try {
            this.coordinator.beginDeferredJoin?.(this.actor, this.state);
            pendingJoin = this.coordinator.joinEntrySpot(
              this.actor,
              this.state,
              undefined,
              requestMessage,
              remainingJoinTimeout(deadline.atMs),
              deadline.signal,
              operationId,
              deadline.atMs
            );
            if (this.turn === undefined) {
              await pendingJoin.catch(() => undefined);
            }
          } catch (error) {
            pendingJoin = Promise.reject(error);
            void pendingJoin.catch(() => undefined);
          }
        },
        discard,
        execute: async () => {
          let result: import('./actor-runtime-contracts').ZLinkActorJoinRuntimeResult<Message>;
          try {
            const pending =
              pendingJoin ??
              this.coordinator.joinEntrySpot(
                this.actor,
                this.state,
                undefined,
                requestMessage,
                remainingJoinTimeout(deadline.atMs),
                deadline.signal,
                operationId,
                deadline.atMs
              );
            result =
              this.turn === undefined
                ? await pending
                : await this.turn.yieldFrameworkPromise(pending);
          } catch (error) {
            this.state.endDeferredJoin();
            await this.coordinator
              .abortDeferredJoin?.(this.actor, this.state)
              .catch(() => undefined);
            await notifyJoinFailure(this.actor, operationId, error, this.coordinator);
            return;
          } finally {
            deadline.close();
            requestMessage.close();
          }
          if (result.sourceCleanup !== undefined) {
            try {
              await completeRelayedJoin(
                result.sourceCleanup,
                this.turn,
                this.actor,
                operationId,
                this.coordinator
              );
            } finally {
              this.state.endDeferredJoin();
            }
            return;
          }
          if (
            !result.accepted ||
            sourceNodeRid === undefined ||
            result.actor === undefined ||
            routingIdsEqual(sourceNodeRid, result.actor.nodeRid)
          ) {
            await notifyJoinCompletion(
              this.actor,
              operationId,
              result,
              this.coordinator,
              this.messageSerializers
            );
          } else {
            result.reply?.close();
          }
          const finalization = result.finalizeDeferredJoin?.();
          if (finalization !== undefined) {
            await (this.turn === undefined
              ? finalization
              : this.turn.yieldFrameworkPromise(finalization));
          }
        }
      });
    } catch (error) {
      void discard().catch(() => undefined);
      throw error;
    }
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

function claimDeferredJoin(state: ZLinkActorRuntimeState): void {
  if (!state.tryBeginDeferredJoin()) {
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

function createDeferredJoinDeadline(timeoutMs: number): {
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
          'Deferred Actor join exceeded its absolute deadline.',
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

async function notifyJoinCompletion(
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  result: import('./actor-runtime-contracts').ZLinkActorJoinRuntimeResult<Message>,
  coordinator: ZLinkActorJoinCoordinator,
  serializers: ReadonlyMap<string, ZLinkMessageSerializer> | undefined
): Promise<void> {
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
    await actor.onJoinCompleted?.(completion);
  } catch (error) {
    if (
      completion.status !== 'accepted' ||
      coordinator.onAcceptedJoinCompletionFailure === undefined
    )
      throw error;
    coordinator.onAcceptedJoinCompletionFailure(actor, error);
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
  coordinator: ZLinkActorJoinCoordinator
): Promise<void> {
  try {
    const cleanup = sourceCleanup();
    await (turn === undefined ? cleanup : turn.yieldFrameworkPromise(cleanup));
  } catch (error) {
    if (isActorJoinSourcePreserved(error)) {
      return;
    }
    if (error instanceof ServiceRelocationAuthorityUnsettledAtStopError) {
      await notifyJoinFailure(actor, operationId, error, coordinator);
      return;
    }
    traceJoinError(actor, error, coordinator, ZLinkDispatchErrorAction.Drop);
    throw error;
  }
}

async function notifyJoinFailure(
  actor: ZLinkActor,
  operationId: { readonly high: bigint; readonly low: bigint },
  error: unknown,
  coordinator?: ZLinkActorJoinCoordinator
): Promise<void> {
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
  await actor.onJoinCompleted?.({
    status: 'failed',
    operationId,
    kind: frameworkError.kind
  });
}

function traceJoinError(
  actor: ZLinkActor,
  error: unknown,
  coordinator: ZLinkActorJoinCoordinator | undefined,
  errorAction: ZLinkDispatchErrorAction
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
    errorType: errorDetails?.errorType,
    errorMessage: errorDetails?.errorMessage
  });
}
