package systems.zlink.samples.zoneworld.server.zone.handlers;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.handlers.ZLinkHandlerGroup;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.samples.zoneworld.server.zone.actors.PlayerActor;
import systems.zlink.samples.zoneworld.server.zone.spots.ZoneSpot;
import systems.zlink.samples.zoneworld.shared.Messages;
import systems.zlink.samples.zoneworld.shared.ZoneWorldNames;

import java.util.concurrent.CompletionStage;

@ZLinkHandlerGroup(ZoneWorldNames.ZONE_CHANNEL)
public final class DeliverWorldAnnouncementHandler {
    @ZLinkSpotActorSend
    public CompletionStage<Void> handle(
            ZoneSpot spot,
            PlayerActor actor,
            ZLinkMessageContext context,
            Messages.DeliverWorldAnnounceMsg message) {
        return actor.deliverWorldAnnouncement(message);
    }
}
