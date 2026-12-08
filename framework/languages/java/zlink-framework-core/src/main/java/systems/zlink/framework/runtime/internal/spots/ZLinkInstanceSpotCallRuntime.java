package systems.zlink.framework.runtime.internal.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Internal bridge from the public fluent call to Instance Spot activation. */
public interface ZLinkInstanceSpotCallRuntime {
    long activationDeadline(String meshName);

    default String metricMeshName(String requestedMesh, String callerMesh) {
        return callerMesh;
    }

    CompletionStage<Void> send(
            String spotId,
            String stableType,
            String meshName,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            String contentType,
            Map<String, String> metadata,
            long activationDeadline,
            SpotTransportAddress readyRoute);

    <T> CompletionStage<T> request(
            String spotId,
            String stableType,
            String meshName,
            Message payload,
            Optional<String> packetName,
            String contentType,
            Map<String, String> metadata,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<T> operation,
            Function<List<Message>, T> replyDecoder,
            SpotTransportAddress readyRoute,
            SpotTransportAddressResolver resolver,
            CompletableFuture<Void> requestAdmission);
}
