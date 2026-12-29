import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import {
  type RoutingId,
  type ZLinkActor,
  type ZLinkMessageSerializer,
  type ZLinkSpot,
  type ZLinkSpotActorJoinResult,
  ZLinkEncodedPayload,
  ZLinkMessage,
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind
} from '../../contracts';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';

import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import { routingIdsEqual } from '../routing-id';
import { awaitWithAbort, throwIfAborted } from '../abort';
import { ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME, ZLinkSpotActorDispatcher } from '../actors';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import { ZLinkDispatchErrorReporter } from '../channels';
import { ZLinkConfigurationException } from '../configuration';
import { dispatchReasonFromError } from '../diagnostics/dispatch-error-details';
import type { ZLinkDispatchErrorSink } from '../diagnostics/dispatch-error-port';
import { encodeFrameworkPayloadMessage } from '../messaging/payload-codec';
import type { ZLinkSpotActivation } from './spot-activation-state';
import type { ZLinkSpotRouteResolver } from './spot-routing-internal';
import type { ZLinkSpotActorTransferRuntime } from './spot-runtime-ports';

export interface ZLinkSpotActorMembershipOptions {
  readonly resolveActivation: (
    spotId: RoutingId,
    meshName?: string
  ) => ZLinkSpotActivation | undefined;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly closeErrorSink?: ZLinkDispatchErrorSink;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly entrySpotCallbacks?: {
    onLeaveActor(actor: ZLinkActor, signal?: AbortSignal): Promise<void>;
  };
  readonly nodeRid?: RoutingId;
  readonly nodeRidProvider?: (meshName: string) => RoutingId | undefined;
  readonly entryNodeRid?: RoutingId;
  readonly entryNodeRidProvider?: () => RoutingId | undefined;
  readonly entrySpotIdProvider?: (meshName: string) => string | undefined;
  readonly spotRouteResolver?: ZLinkSpotRouteResolver;
  readonly actorTransferRuntime?: ZLinkSpotActorTransferRuntime;
  readonly admission?: ZLinkRuntimeAdmissionGate;
}

/**
 * OnJoinedActor and OnJoinCompleted run after the Join commit, so their failure is
 * reported and does not change the committed result.
 */
export function reportActorJoinCallbackFailure(
  sinks: Pick<ZLinkSpotActorMembershipOptions, 'closeErrorSink' | 'dispatchErrors'>,
  meshName: string,
  actorId: string,
  packetName: 'OnJoinedActor' | 'OnJoinCompleted',
  error: unknown
): void {
  sinks.closeErrorSink?.reportRuntimeTaskException(`${packetName} ${actorId}`, error);
  const reporter = sinks.dispatchErrors;
  if (reporter?.captureEnabled() === true) {
    reporter.report({
      surface: ZLinkDispatchErrorSurface.ActorRelocation,
      messageKind: ZLinkDispatchMessageKind.Control,
      reason: dispatchReasonFromError(error),
      action: ZLinkRuntimeDispatchErrorAction.Drop,
      packetName,
      meshName,
      actorId,
      error
    });
  }
}

export class ZLinkSpotActorMembership {
  constructor(private readonly options: ZLinkSpotActorMembershipOptions) {}

  async admitActorJoin(
    spotId: RoutingId,
    actor: ZLinkActor,
    request: Message,
    commit: (spot: ZLinkSpot) => Promise<void> | void,
    signal?: AbortSignal,
    leaveSource?: () => Promise<void>,
    contentType: string = ZlinkStreamContentType.Json
  ): Promise<ZLinkSpotActorJoinResult> {
    throwIfAborted(signal);
    const activation = this.requireActivation(spotId);
    return await this.runLifecycleOperation(activation, async () => {
      return await this.admitActorJoinCore(
        activation,
        actor,
        request,
        commit,
        leaveSource,
        contentType
      );
    });
  }

  private async admitActorJoinCore(
    activation: ZLinkSpotActivation,
    actor: ZLinkActor,
    request: Message,
    commit: (spot: ZLinkSpot) => Promise<void> | void,
    leaveSource: (() => Promise<void>) | undefined,
    contentType: string
  ): Promise<ZLinkSpotActorJoinResult> {
    const dispatcher = this.createActorDispatcher(activation);
    const response = await dispatcher.evaluateActorJoin(actor, request, contentType);
    if (response.accepted) {
      await commit(activation.spot);
      activation.commitActorJoin(actor);
      try {
        await dispatcher.notifyJoinActor(actor);
      } catch (error) {
        reportActorJoinCallbackFailure(
          this.options,
          activation.meshName,
          actor.context.actorId,
          'OnJoinedActor',
          error
        );
      }
      if (leaveSource === undefined) {
        // The Join is committed: a cancelled wait does not skip the source's OnLeaveActor.
        void this.options.entrySpotCallbacks?.onLeaveActor(actor).catch((error) => {
          this.options.dispatchErrors?.report({
            surface: ZLinkDispatchErrorSurface.SpotActor,
            messageKind: ZLinkDispatchMessageKind.ActorSend,
            reason: ZLinkRuntimeDispatchErrorReason.HandlerException,
            action: ZLinkRuntimeDispatchErrorAction.Drop,
            actorId: actor.context.actorId,
            error
          });
        });
      } else {
        await leaveSource();
      }
    }
    return {
      accepted: response.accepted,
      reply:
        response.reply === undefined
          ? undefined
          : encodeFrameworkPayloadMessage(response.reply, this.options.messageSerializers)
    };
  }

  async leaveActor(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal,
    meshName?: string
  ): Promise<void> {
    throwIfAborted(signal);
    const run = async (): Promise<void> => {
      const activation = this.requireActivation(spotId, meshName);
      const barrier = (activation as { executionBarrier?: { allowsExecution(): boolean } })
        .executionBarrier;
      if (barrier?.allowsExecution() === false) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
          `Spot '${String(spotId)}' LeaveActor was rejected because execution right is closed.`
        );
      }
      const inline = activation.serial.ownsLifecycleTurn;
      const ensureSource = () => {
        const source = actor.context.spotId;
        if (source !== undefined && !routingIdsEqual(source, spotId)) {
          throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            'Actor belongs to another Spot.'
          );
        }
      };
      const leave = () => {
        ensureSource();
        return this.leaveActorCore(
          activation,
          actor,
          ensureSource,
          inline ? signal : undefined,
          meshName
        );
      };
      // A lifecycle callback owns the FIFO until it returns. Only its commit
      // may run inline, never the subsequent departure callback.
      if (inline) {
        await leave();
      } else {
        await this.runLifecycleOperation(activation, leave, signal);
      }
    };
    if (this.options.admission !== undefined) {
      await this.options.admission.runMembershipOperation('LeaveActor', run);
      return;
    }
    await run();
  }

  private async leaveActorCore(
    activation: ZLinkSpotActivation,
    actor: ZLinkActor,
    ensureSource: () => void,
    signal?: AbortSignal,
    meshName?: string
  ): Promise<void> {
    const localEntryNodeRid =
      (meshName === undefined ? undefined : this.options.nodeRidProvider?.(meshName)) ??
      this.options.entryNodeRidProvider?.() ??
      this.options.entryNodeRid ??
      this.options.nodeRid;
    const entrySpotId =
      meshName === undefined ? undefined : this.options.entrySpotIdProvider?.(meshName);
    const resolvedEntry =
      entrySpotId === undefined
        ? undefined
        : await this.options.spotRouteResolver?.resolve(entrySpotId);
    const entryNodeRid =
      resolvedEntry?.targetNodeRid ??
      this.options.actorTransferRuntime?.actorEntryNodeRid(actor) ??
      localEntryNodeRid;
    if (entryNodeRid === undefined) {
      throw new ZLinkConfigurationException(
        'Spot actor leave requires an Entry Spot node routing id.'
      );
    }
    const request = RuntimeMessage.from(Buffer.alloc(0));
    try {
      const context = actor.context as typeof actor.context & {
        [ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](
          nodeRid: RoutingId | undefined,
          request: unknown,
          ensureSource: () => void
        ): Promise<boolean>;
      };
      const joinEntry = context[ZLINK_ACTOR_JOIN_ENTRY_SPOT_RUNTIME](
        entryNodeRid,
        ZLinkMessage.fromEncoded(ZLinkEncodedPayload.from(request.data())),
        ensureSource
      );
      // An Actor request may leave its Spot before producing its terminal
      // response.  Rejoining Entry can require control work that is queued
      // behind this Spot turn, so retain the request's turn identity but yield
      // the gate while that Framework operation is in flight.
      const turn = activation.serial.currentTurn;
      const pending = awaitWithAbort(joinEntry, signal);
      const accepted =
        turn !== undefined ? await turn.yieldFrameworkPromise(pending) : await pending;
      if (!accepted) {
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'The Entry Spot did not accept the Actor.'
        );
      }
    } finally {
      request.close();
    }
  }

  async notifyActorLeftAfterTransfer(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal,
    joined?: Promise<void>
  ): Promise<void> {
    throwIfAborted(signal);
    const activation = this.requireActivation(spotId);
    const notify = async () => {
      activation.beginActorTransfer(actor.context.actorId);
      try {
        await activation.spot.onLeaveActor(actor);
      } finally {
        activation.commitActorDeparture(actor.context.actorId);
      }
    };
    if (joined === undefined) return this.runDeparture(activation, notify);
    await activation.serial.executeLifecycleOperation(async () => {
      await joined;
      return activation.serial.executeForMember(notify);
    }, true);
  }

  async prepareActorLeaveForTransfer(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    const activation = this.requireActivation(spotId);
    await this.runDeparture(activation, () => activation.spot.onLeaveActor(actor));
  }

  async commitActorLeaveAfterTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    const activation = this.requireActivation(spotId);
    await this.runDeparture(activation, () => activation.commitActorDeparture(actorId));
  }

  async beginActorTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    const activation = this.requireActivation(spotId);
    await this.runDeparture(activation, () => activation.beginActorTransfer(actorId));
  }

  async cancelActorTransfer(spotId: RoutingId, actorId: string): Promise<void> {
    const activation = this.requireActivation(spotId);
    await this.runDeparture(activation, () => activation.cancelActorTransfer(actorId));
  }

  async notifyJoinedActorDisconnected(
    spotId: RoutingId,
    actor: ZLinkActor,
    signal?: AbortSignal
  ): Promise<boolean> {
    throwIfAborted(signal);
    const activation = this.options.resolveActivation(spotId);
    if (activation === undefined) {
      return false;
    }
    const joinedActor = activation.resolveJoinedActor(actor.context.actorId);
    if (joinedActor === undefined) {
      return false;
    }
    await activation.serial.executeForMember(() =>
      activation.spot.onDisconnectActor?.(joinedActor)
    );
    return true;
  }

  private requireActivation(spotId: RoutingId, meshName?: string): ZLinkSpotActivation {
    const activation = this.options.resolveActivation(spotId, meshName);
    if (activation === undefined) {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        `Spot '${spotId}' is not active.`
      );
    }
    return activation;
  }

  private runLifecycleOperation<T>(
    activation: ZLinkSpotActivation,
    operation: () => Promise<T> | T,
    signal?: AbortSignal
  ): Promise<T> {
    return this.awaitLifecycle(
      activation,
      awaitWithAbort(activation.serial.executeLifecycleOperation(operation), signal)
    );
  }

  private runDeparture<T>(
    activation: ZLinkSpotActivation,
    operation: () => Promise<T> | T
  ): Promise<T> {
    return this.awaitLifecycle(activation, activation.serial.executeDeparture(operation));
  }

  private async awaitLifecycle<T>(
    activation: ZLinkSpotActivation,
    pending: Promise<T>
  ): Promise<T> {
    return activation.serial.isCurrentTurn
      ? await activation.serial.currentTurn!.yieldFrameworkPromise(pending)
      : await pending;
  }

  private createActorDispatcher(activation: ZLinkSpotActivation): ZLinkSpotActorDispatcher {
    return new ZLinkSpotActorDispatcher({
      registry: activation.actorHandlers,
      spot: activation.spot,
      providerResolver: this.options.providerResolver,
      serial: activation.serial,
      messageSerializers: this.options.messageSerializers
    });
  }
}
