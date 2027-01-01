import type { ServiceMetadataWire } from '../foundation/service-metadata-codec';
import type {
  ServiceSpotPublishTurn,
  ServiceSpotTargetAdmission
} from '../foundation/service-stateful-runtime';
import type {
  RoutingId,
  ZLinkActor,
  ZLinkMessage,
  ZLinkMessageSerializer,
  ZLinkSpot,
  ZLinkSpotActorJoinResult
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type { ZLinkApplicationWorkClaim } from '../admission';
import {
  type ZLinkBackendActorRecvInfo,
  type ZLinkBackendActorRef,
  type ZLinkBackendSpot,
  type ZLinkBackendTopicMessage,
  ZLinkBackendSpotDispatchEvent
} from '../backend/contracts';

import type { RequestResult } from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { ZLinkSpotActorLifecycleDrain } from './spot-actor-lifecycle-drain';
import type { ZLinkActorPacketDelivery } from './spot-actor-packet-dispatch';
import { ZLinkSpotActorPacketDrain, type ZLinkActorDispatchPart } from './spot-actor-packet-drain';
import type { ZLinkSpotHandlerRegistration } from './spot-handler-registry';
import { ZLinkSpotRoutedFrameDispatch } from './spot-routed-frame-dispatch';
import type { ZLinkSpotBoundSessionRuntime } from './spot-runtime-ports';
import type { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import { ZLinkSpotSubscriptionDispatch } from './spot-subscription-dispatch';
const ACTOR_JOIN_POLL_INTERVAL_MS = 5;

type RuntimeMessage = Message;

const ZLINK_SPOT_DISPATCH_SUBJECT_SPOT = 1;
const ZLINK_SPOT_DISPATCH_SUBJECT_CHANNEL_DEALER = 3;

/**
 * Minimal lifecycle callback surface required by the native join and actor
 * lifecycle drains. User and Entry Spots differ in ownership policy, but both
 * drains only need the callbacks declared here.
 */
interface ZLinkActorJoinAdmissionTarget {
  onActorJoin?(actorId: string, request: ZLinkMessage): Promise<ZLinkSpotActorJoinResult>;
  onJoinedActor?(actor: ZLinkActor): Promise<void>;
  onLeaveActor?(actor: ZLinkActor): Promise<void>;
  onDisconnectActor?(actor: ZLinkActor): Promise<void>;
}

interface ZLinkSpotActorAdmissionRuntime {
  readonly resolveActor: (actorId: string) => ZLinkActor | undefined;
  readonly getTarget: () => ZLinkActorJoinAdmissionTarget;
  readonly defaultAccept: boolean;
  readonly commitActorDeparture?: (actorId: string) => void;
}

interface ZLinkSpotActorPacketRuntime {
  readonly handle: (delivery: ZLinkActorPacketDelivery) => Promise<unknown>;
  readonly bindRemoteSession?: (
    actor: ZLinkBackendActorRef,
    sourceNodeRid: RoutingId,
    sourceSessionRid: RoutingId
  ) => void;
  readonly replyNoBind?: (
    info: ZLinkBackendActorRecvInfo,
    parts: readonly Message[],
    result: RequestResult
  ) => void;
}

export interface ZLinkDetachedTaskRunner {
  runDetached(taskName: string, callback: () => Promise<void>): void;
}

interface ZLinkSpotActorJoinDispatchOptions {
  readonly nativeSpot: ZLinkBackendSpot;
  readonly createTopicMessage: () => ZLinkBackendTopicMessage;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly actors: ZLinkSpotActorAdmissionRuntime;
  readonly packets?: ZLinkSpotActorPacketRuntime;
  readonly boundSessionRuntime?: ZLinkSpotBoundSessionRuntime;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly admission?: import('../admission').ZLinkRuntimeAdmissionGate;
  readonly claimApplicationWork?: () => ZLinkApplicationWorkClaim;
  readonly detachedTaskRunner?: ZLinkDetachedTaskRunner;
}

export class ZLinkSpotActorJoinDispatch {
  private readonly nativeSpotId: string;
  private readonly subscriptions: ZLinkSpotSubscriptionDispatch;
  private readonly actorLifecycleDrain: ZLinkSpotActorLifecycleDrain;
  private readonly actorPacketDrain: ZLinkSpotActorPacketDrain;
  private readonly routedFrames: ZLinkSpotRoutedFrameDispatch;
  private readonly nativeSpot: ZLinkBackendSpot;

  constructor(private readonly options: ZLinkSpotActorJoinDispatchOptions) {
    const actors = options.actors;
    this.nativeSpot = options.nativeSpot;
    this.nativeSpotId = String(options.nativeSpot.routingId);
    this.actorLifecycleDrain = new ZLinkSpotActorLifecycleDrain({
      nativeSpot: options.nativeSpot,
      serial: options.serial,
      resolveActor: actors.resolveActor,
      getTarget: actors.getTarget,
      commitActorDeparture: actors.commitActorDeparture,
      waitIdle: waitSpotDispatchIdle
    });
    this.actorPacketDrain = new ZLinkSpotActorPacketDrain({
      messageSerializers: options.messageSerializers,
      actorPacketHandler: options.packets?.handle,
      bindRemoteActorSession: options.packets?.bindRemoteSession,
      replyActorNoBind: options.packets?.replyNoBind,
      waitIdle: waitSpotDispatchIdle,
      flowEnabled: () => options.dispatchErrors?.flow.flowCreationEnabled() ?? true
    });
    this.routedFrames = new ZLinkSpotRoutedFrameDispatch({
      nativeSpotId: this.nativeSpotId,
      serial: options.serial,
      resolveActor: actors.resolveActor,
      getTarget: () => actors.getTarget() as ZLinkActorJoinAdmissionTarget & ZLinkSpot,
      defaultAccept: actors.defaultAccept,
      routedBoundSessionReceiver: options.boundSessionRuntime?.receiveRoutedBoundSession.bind(
        options.boundSessionRuntime
      ),
      routedBoundSessionResponseReceiver:
        options.boundSessionRuntime?.receiveRoutedBoundSessionResponse.bind(
          options.boundSessionRuntime
        ),
      routedBoundSessionErrorReceiver:
        options.boundSessionRuntime?.receiveRoutedBoundSessionError.bind(
          options.boundSessionRuntime
        ),
      messageSerializers: options.messageSerializers,
      providerResolver: options.providerResolver,
      dispatchErrors: options.dispatchErrors,
      admission: options.admission,
      claimApplicationWork: options.claimApplicationWork
    });
    this.subscriptions = new ZLinkSpotSubscriptionDispatch({
      nativeSpot: options.nativeSpot,
      createTopicMessage: options.createTopicMessage,
      serial: options.serial,
      getTarget: () => actors.getTarget() as ZLinkSpot,
      messageSerializers: options.messageSerializers,
      providerResolver: options.providerResolver,
      dispatchErrors: options.dispatchErrors,
      waitIdle: waitSpotDispatchIdle
    });
  }

  configureHandlers(registrations: readonly ZLinkSpotHandlerRegistration[]): void {
    this.subscriptions.configure(registrations);
    this.routedFrames.configurePacketHandlers(registrations);
  }

  openSubscriptions(): void {
    this.subscriptions.open();
  }

  closeSubscriptions(): void {
    this.subscriptions.close();
  }

  async dispatchSubscriptionRecord(
    topic: string,
    parts: readonly RuntimeMessage[],
    sourceRid: RoutingId | null,
    applicationMetadata?: ServiceMetadataWire | null,
    relocationAdmission?: ServiceSpotTargetAdmission,
    turn?: ServiceSpotPublishTurn
  ): Promise<void> {
    await this.subscriptions.dispatchRecord(
      topic,
      parts,
      sourceRid,
      applicationMetadata,
      relocationAdmission,
      turn
    );
  }

  dispose(): void {
    this.actorPacketDrain.dispose();
  }

  attach(): void {
    if (typeof this.nativeSpot.setDispatchHandler !== 'function') {
      return;
    }
    this.nativeSpot.setDispatchHandler((info) => {
      if (info.event === ZLinkBackendSpotDispatchEvent.SubscribeReadable) {
        this.runDetached('spot subscription drain', () => this.subscriptions.drain());
        return;
      }
      if (info.event === ZLinkBackendSpotDispatchEvent.ChannelReplyReadable) {
        if (
          info.subjectKind === ZLINK_SPOT_DISPATCH_SUBJECT_CHANNEL_DEALER &&
          info.subjectHandle !== undefined
        ) {
          this.nativeSpot.drainChannelReply(info.subjectHandle);
          return;
        }
        if (
          info.subjectKind === ZLINK_SPOT_DISPATCH_SUBJECT_SPOT ||
          info.subjectKind === undefined
        ) {
          this.nativeSpot.drainReply();
        }
        return;
      }
      if (info.event === ZLinkBackendSpotDispatchEvent.RoutedReadable) {
        if (info.routed !== undefined && info.routed !== null) {
          this.runDetached('spot routed frame dispatch', () =>
            this.routedFrames.dispatchFromEvent(info.routed!)
          );
        }
        return;
      }
      if (info.event === ZLinkBackendSpotDispatchEvent.ActorReadable) {
        this.runDetached('spot actor packet drain', () =>
          this.actorPacketDrain.drain(
            info as unknown as {
              recvActorPart(flags?: number): ZLinkActorDispatchPart | null;
            }
          )
        );
        return;
      }
      if (info.event === ZLinkBackendSpotDispatchEvent.ActorLifecycleReadable) {
        this.runDetached('spot actor lifecycle drain', () => this.actorLifecycleDrain.drain());
      }
    });
  }

  private runDetached(taskName: string, callback: () => Promise<void>): void {
    if (this.options.detachedTaskRunner !== undefined) {
      this.options.detachedTaskRunner.runDetached(taskName, callback);
      return;
    }
    void callback().catch(() => undefined);
  }
}

function waitSpotDispatchIdle(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ACTOR_JOIN_POLL_INTERVAL_MS));
}
