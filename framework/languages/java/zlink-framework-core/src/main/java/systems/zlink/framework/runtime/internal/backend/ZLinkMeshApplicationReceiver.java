package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

public interface ZLinkMeshApplicationReceiver extends Consumer<ZLinkMeshDispatchRecord> {
    default void setLocalNodeReadyHandler(Runnable handler) {}

    CompletionStage<Integer> submitLocalNodeSend(
            RoutingId sourceNodeRid, MetadataFrame metadata, List<Message> parts);
}
