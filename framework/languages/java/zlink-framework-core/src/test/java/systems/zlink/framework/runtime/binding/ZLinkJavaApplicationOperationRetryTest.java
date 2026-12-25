/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** One application operation that sends a second request, to a target without a connection. */
class ZLinkJavaApplicationOperationRetryTest {
    private static final Duration LONG = Duration.ofSeconds(30);

    @Test
    void retryThatWaitsForItsConnectionIsNotCountedAsSent() throws Exception {
        String endpoint = "inproc://application-operation-target-" + System.nanoTime();
        RoutingId connected = RoutingId.from("application-operation-target");
        RoutingId missing = RoutingId.from("application-operation-missing");
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(connected);
            target.setBind(endpoint);
            target.setUserSpotOperationHandler(new Creator());
            source.setRoutingId(RoutingId.from("application-operation-source"));
            source.setBind("inproc://application-operation-source-" + System.nanoTime());
            target.start();
            source.start();
            source.connectPeer(endpoint, connected);
            var application = ZLinkJavaRawMeshNodeTestAccess.applicationOperation();

            source.requestUserSpotCreate(
                            connected,
                            intent(connected, target.lifecycleGeneration()),
                            LONG,
                            application)
                    .toCompletableFuture()
                    .get(LONG.toSeconds(), TimeUnit.SECONDS);
            var answered = source.awaitSentRequests().toCompletableFuture();
            assertFalse(answered.isDone(), "the application has no result yet");

            source.observePeerAdmissionExpectation(
                            missing,
                            "inproc://application-operation-missing",
                            8,
                            "security",
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .get(LONG.toSeconds(), TimeUnit.SECONDS);
            var retry =
                    source.requestUserSpotCreate(missing, intent(missing, 8), LONG, application)
                            .toCompletableFuture();

            answered.get(5, TimeUnit.SECONDS);
            assertFalse(retry.isDone(), "the second request still waits for its connection");
            assertFalse(application.isDone());
        }
    }

    private static ZLinkInternalMeshNode.UserSpotCreateIntent intent(
            RoutingId target, long targetGeneration) {
        return new ZLinkInternalMeshNode.UserSpotCreateIntent(
                "room",
                "room",
                target,
                targetGeneration,
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                        .ApplicationPayload(
                        "ZLinkFrameworkCreationRequest", "application/json", new byte[] {'{', '}'}),
                System.currentTimeMillis() + LONG.toMillis());
    }

    private static final class Creator implements ZLinkInternalMeshNode.UserSpotOperationHandler {
        @Override
        public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
                ZLinkInternalMeshNode.UserSpotCreateRequest request) {
            return CompletableFuture.completedFuture(
                    new ZLinkInternalMeshNode.UserSpotCreateResponse(
                            ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED,
                            request.intent().spotId(),
                            17,
                            List.of()));
        }

        @Override
        public CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> close(
                ZLinkInternalMeshNode.UserSpotCloseRequest request) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }
    }
}
