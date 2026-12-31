package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class InstanceSpotRelocationReplyRowIntegrationTest
        extends InstanceSpotHostRelocationFixture {
    InstanceSpotRelocationReplyRowIntegrationTest() {
        super(true);
    }

    @Test
    void requestHeldDuringRestoreRepliesFromTheRelocatedInstance() throws Exception {
        heldReply("node");
    }

    @Test
    void aHeldRequestPreservesTheRelocatedHandlerError() throws Exception {
        heldReply("refuse");
    }

    private void heldReply(String query) throws Exception {
        Room.additionalHandlers = List.of(CapturedRequestHandler.class);
        Room.releaseRestore = new CompletableFuture<>();
        try (var source = start(SOURCE);
                var caller = start(CLIENT)) {
            var client = activateFrom(caller);
            try (var target = start(TARGET)) {
                awaitPeer(source, TARGET);
                awaitPeer(caller, TARGET);
                var move = relocate(source);
                var received = new CompletableFuture<Void>();
                var flow = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
                var listener =
                        new Handler() {
                            @Override
                            public void publish(LogRecord record) {
                                if (record.getMessage()
                                        .contains(
                                                "phase=received surface=spot kind=request packet=CapturedRequest spot=room ")) {
                                    received.complete(null);
                                }
                            }

                            @Override
                            public void flush() {}

                            @Override
                            public void close() {}
                        };
                CompletionStage<String> reply;
                flow.addHandler(listener);
                try {
                    await(Room.restoreEntered);
                    assertEquals(SOURCE, authority().allocation().descriptor().rid());
                    reply =
                            client.outbound()
                                    .requestToSpot(SPOT_ID, new CapturedRequest(query))
                                    .instanceSpot(SPOT_TYPE)
                                    .inMesh(MESH)
                                    .timeout(DEADLINE)
                                    .submit(String.class);
                    await(received);
                    assertFalse(reply.toCompletableFuture().isDone());
                } finally {
                    flow.removeHandler(listener);
                    Room.releaseRestore.complete(null);
                }
                var result = await(move);
                assertEquals(
                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                        result.outcome(),
                        result::toString);
                var rows =
                        assertInstanceOf(
                                        ZLinkStoreScanPageResult.class,
                                        await(
                                                store.scan(
                                                        new ZLinkStoreScanRequest(
                                                                "$zlink/relocation-reply/",
                                                                null,
                                                                10),
                                                        () -> false)))
                                .value()
                                .items();
                assertEquals(1, rows.size(), "the held request must contribute one commit row");
                if (query.equals("refuse")) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> reply.toCompletableFuture().get(5, TimeUnit.SECONDS));
                    var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
                    assertEquals("relocated room refused", error.getMessage());
                } else {
                    assertEquals("target", await(reply));
                }
            }
        }
    }

    @Test
    void followsActualRemoteFenceRefusal() throws Exception {
        try (var source = start(SOURCE);
                var caller = start(CLIENT)) {
            activateFrom(caller);
            var authority = authority();
            var stale =
                    new SpotTransportAddress(
                            MESH,
                            SOURCE,
                            SPOT_ID,
                            authority.objectGeneration(),
                            authority.allocation().descriptorLifecycleGeneration(),
                            authority.authorityOwnerGeneration() + 1,
                            authority.ownerLeaseGeneration(),
                            ZLinkSpotKind.INSTANCE,
                            SPOT_TYPE,
                            authority.ownerId(),
                            authority.storeVersion());
            var reply =
                    await(
                            ZLinkSpotRuntimeTestAccess.requestInstanceSpot(
                                    caller,
                                    SPOT_ID,
                                    SPOT_TYPE,
                                    MESH,
                                    Message.from("\"after-fence-refusal\""),
                                    Optional.of("String"),
                                    null,
                                    Map.of(),
                                    DEADLINE,
                                    stale,
                                    spot -> CompletableFuture.completedFuture(Optional.empty()),
                                    new CompletableFuture<>()));
            try {
                assertEquals(
                        "\"room:after-fence-refusal\"",
                        new String(reply.getLast().toByteArray(), StandardCharsets.UTF_8));
            } finally {
                Message.closeAll(reply);
            }
        }
    }

    @Test
    void localOperationDeadlineEndsCallerWhileInstanceRequestIsHeld() throws Exception {
        assertOperationDeadlineEndsCaller(false);
    }

    @Test
    void remoteOperationDeadlineEndsCallerWhileInstanceRequestIsHeld() throws Exception {
        assertOperationDeadlineEndsCaller(true);
    }

    private void assertOperationDeadlineEndsCaller(boolean remote) throws Exception {
        Room.additionalHandlers = List.of(HeldRequestHandler.class);
        HeldRequestHandler.entered = new CompletableFuture<>();
        HeldRequestHandler.release = new CompletableFuture<>();
        try (var source = start(SOURCE);
                var caller = start(CLIENT)) {
            var client = activateFrom(caller);
            var payload = new CapturedRequest("hold");
            var call =
                    remote
                            ? client.outbound().requestToSpot(SPOT_ID, payload)
                            : source.route().requestToSpot(SPOT_ID, payload);
            CompletionStage<String> request =
                    call.instanceSpot(SPOT_TYPE)
                            .inMesh(MESH)
                            .timeout(Duration.ofMillis(300))
                            .submit(String.class);
            try {
                await(HeldRequestHandler.entered);
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> request.toCompletableFuture().get(5, TimeUnit.SECONDS));
                var frameworkFailure =
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        frameworkFailure.kind(),
                        () ->
                                frameworkFailure.toString()
                                        + "; cause="
                                        + frameworkFailure.getCause());
            } finally {
                HeldRequestHandler.release.complete("released");
            }
        }
    }

    public record CapturedRequest(String query) {}

    public static final class CapturedRequestHandler
            implements ZLinkSpotRequestHandler<Room, CapturedRequest, String> {
        @Override
        public CompletionStage<String> handle(Room spot, CapturedRequest request) {
            if (request.query().equals("refuse"))
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "relocated room refused");
            return CompletableFuture.completedFuture(
                    new String(spot.context().nodeRid().toBytes(), StandardCharsets.UTF_8));
        }
    }

    public static final class HeldRequestHandler
            implements ZLinkSpotRequestHandler<Room, CapturedRequest, String> {
        static CompletableFuture<Void> entered;
        static CompletableFuture<String> release;

        @Override
        public CompletionStage<String> handle(Room spot, CapturedRequest request) {
            entered.complete(null);
            return release;
        }
    }
}
