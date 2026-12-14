import { Inject } from '@nestjs/common';
import {
  ZLINK_SPOT_MANAGER,
  ZLINK_SPOT_OUTBOUND,
  zlinkEntrySpotActorRequestHandler
} from '@zlink-systems/nestjs';
import { BingoEntrySpot } from '../bingo-entry-spot';
import { PlayerActor } from '../../../Actors/player-actor';
import { PacketNames } from '../../../../../../../Shared/Contracts/messages';
import { ZLinkFrameworkException, ZLinkFrameworkErrorKind } from '@zlink-systems/framework';
import type {
  ZLinkEntrySpotActorRequestHandler,
  ZLinkMessageContext,
  ZLinkSpotManager,
  ZLinkSpotOutbound
} from '@zlink-systems/framework';
import type { PlayerActor as PlayerActorType } from '../../../Actors/player-actor';
import { ObserveBingoEventsReq } from '../../../../../../../Shared/Contracts/messages';
import {
  BingoRoomJoinReq,
  BingoRoomCreateReq,
  BingoRoomSettingsPayload,
  GetBingoObservationReq,
  GetBingoObservationRes,
  ObserveBingoEventsRes
} from '../../../../../../../Shared/Contracts/bingo-messages.generated';
import { createObserverRoomSettings } from '../../../../../Domain/Bingo/bingo-room-models';
import { SampleNames } from '../../../../../../Configuration/sample-names';

@zlinkEntrySpotActorRequestHandler({
  actor: () => PlayerActor,
  entrySpot: () => BingoEntrySpot,
  packetName: PacketNames.observeBingoEventsReq
})
class ObserveBingoEventsHandler implements ZLinkEntrySpotActorRequestHandler<
  BingoEntrySpot,
  PlayerActorType,
  ObserveBingoEventsReq,
  ObserveBingoEventsRes
> {
  static readonly messageType = () => ObserveBingoEventsReq;

  constructor(
    @Inject(ZLINK_SPOT_MANAGER) private readonly spots: ZLinkSpotManager,
    @Inject(ZLINK_SPOT_OUTBOUND) private readonly outbound: ZLinkSpotOutbound
  ) {}

  async handle(
    _spot: BingoEntrySpot,
    actor: PlayerActorType,
    context: ZLinkMessageContext,
    request: ObserveBingoEventsReq
  ): Promise<ObserveBingoEventsRes> {
    let observation: GetBingoObservationRes;
    try {
      observation = await this.outbound
        .requestToSpot(request.roomId, new GetBingoObservationReq({}))
        .submit(GetBingoObservationRes);
    } catch (error) {
      if (
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.NotFound
      ) {
        return new ObserveBingoEventsRes({ subscribed: false });
      }
      throw error;
    }
    if (observation.state.status === 'Finished') {
      return new ObserveBingoEventsRes({ subscribed: false });
    }

    const observerSpotId = `observe:${request.roomId}:${actor.actorId}`;
    const settings = createObserverRoomSettings(request.roomId, actor.actorId);
    await this.spots
      .getOrCreate(observerSpotId, SampleNames.roomSpotType)
      .inMesh(SampleNames.roomSpotNode)
      .request(
        new BingoRoomCreateReq({
          settings: new BingoRoomSettingsPayload({
            ...settings,
            purpose: settings.purpose,
            observedRoomId: settings.observedRoomId
          })
        })
      )
      .submit();
    actor.context
      .joinSpot(
        observerSpotId,
        new BingoRoomJoinReq({
          roomId: request.roomId,
          actorId: actor.actorId,
          displayName: actor.displayName,
          observeOnly: true
        })
      )
      .defer();
    void context;
    return new ObserveBingoEventsRes({
      subscribed: true
    });
  }
}

export { ObserveBingoEventsHandler };
