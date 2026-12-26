import { Injectable } from '@nestjs/common';
import { PlayerActor } from '../../Actors/player-actor';
import { PlayerActorCreateReq } from '../../../../../../Shared/Contracts/bingo-messages.generated';
import type {
  ZLinkActorCreateResponse,
  ZLinkEntrySpot,
  ZLinkEntrySpotContext,
  ZLinkMessage,
  ZLinkSpotActorJoinResult
} from '@zlink-systems/framework';

@Injectable()
class BingoEntrySpot implements ZLinkEntrySpot<PlayerActor> {
  readonly context!: ZLinkEntrySpotContext<PlayerActor>;

  // --8<-- [start:doc-bingo-entry-destroy]
  async onJoinedActor(actor: PlayerActor): Promise<void> {
    if (!actor.consumeDestroyAfterEntrySpotJoin()) {
      console.error(`bingo-lifecycle entry-joined actor=${actor.actorId} destroy=false`);
      return;
    }
    console.error(`bingo-lifecycle entry-destroy-start actor=${actor.actorId}`);
    await this.context.destroyActor(actor);
    console.error(`bingo-lifecycle entry-destroy-complete actor=${actor.actorId}`);
  }
  // --8<-- [end:doc-bingo-entry-destroy]

  async onActorJoin(_actorId: string, _request: ZLinkMessage): Promise<ZLinkSpotActorJoinResult> {
    return { accepted: true };
  }

  async onCreateActor(
    actor: PlayerActor,
    createRequest: ZLinkMessage
  ): Promise<ZLinkActorCreateResponse> {
    const request = createRequest.decode(PlayerActorCreateReq);
    actor.displayName = request.displayName;
    return { accepted: true };
  }

  async onLeaveActor(actor: PlayerActor): Promise<void> {
    console.error(`bingo-lifecycle entry-leave actor=${actor.actorId}`);
  }

  async onDisconnectActor(_actor: PlayerActor): Promise<void> {}
}

export { BingoEntrySpot };
