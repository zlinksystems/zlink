package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.messaging.OneWayTestStatus;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

final class ZLinkActorClientRuntimeTest {
    private static final systems.zlink.framework.runtime.internal.service
                    .ZLinkServiceOperationRegistry
            OPERATIONS =
                    new systems.zlink.framework.runtime.internal.service
                            .ZLinkServiceOperationRegistry(
                            new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.SHUTTING_DOWN, "closed"),
                            () ->
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                            "timed out"));

    @org.junit.jupiter.api.AfterAll
    static void closeOperations() {
        OPERATIONS.close();
    }

    @Test
    void unavailableBeforeReceiveRecordsCallerTerminalOnce() {
        var options =
                new systems.zlink.framework.runtime.configuration
                        .ZLinkDispatchOptionsRegistration();
        options.messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.DETAILED);
        var tracer =
                new systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer(
                        options,
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        Runnable::run);
        var records = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var logger = java.util.logging.Logger.getLogger(tracer.getClass().getName());
        var listener =
                new java.util.logging.Handler() {
                    public void publish(java.util.logging.LogRecord record) {
                        records.add(record.getMessage());
                    }

                    public void flush() {}

                    public void close() {}
                };
        logger.addHandler(listener);
        try {
            var node = new RequestFailingSpotNode(RequestResult.NOT_CONNECTED);
            var client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            new ZLinkStoreLocationResolvers(
                                    ZLinkRegisteredLocationStores.fromUnified(
                                            storeWithActor("actor-1")),
                                    new ZLinkLocationOptions()),
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofSeconds(5),
                            CompletableFuture.completedFuture(null),
                            tracer::captureEnabled);
            client.setFlowTracer(tracer);
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    client.requestToActor("actor-1", new Ping("unavailable"))
                                            .submit(Pong.class)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            assertEquals(
                    RequestResult.NOT_CONNECTED,
                    ((ZlinkRequestException) failure.getCause().getCause()).getResult());
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            var terminals =
                    records.stream()
                            .filter(
                                    line ->
                                            line.contains("phase=completed")
                                                    && line.contains("actor=actor-1")
                                                    && line.contains("outcome=failed"))
                            .toList();
            assertEquals(1, terminals.size(), records.toString());
            assertTrue(terminals.getFirst().contains("flow="));
            assertEquals(1, node.requestAttempts);
        } finally {
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(listener);
        }
    }

    @Test
    void actorSendEncodeFailureRecordsOneErrorAndPreservesCallerFailure() {
        var options =
                new systems.zlink.framework.runtime.configuration
                        .ZLinkDispatchOptionsRegistration();
        options.messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.DETAILED);
        var tracer =
                new systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer(
                        options,
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        Runnable::run);
        var records = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var logger = java.util.logging.Logger.getLogger(tracer.getClass().getName());
        var listener =
                new java.util.logging.Handler() {
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getMessage().contains(" packet=SnapshotForEncodeFailure")) {
                            records.add(record.getMessage());
                        }
                    }

                    public void flush() {}

                    public void close() {}
                };
        logger.addHandler(listener);
        try {
            var node = new RecordingSpotNode();
            var typedJson = new ZLinkJsonMessageSerializer();
            var thrown = new java.util.concurrent.atomic.AtomicReference<RuntimeException>();
            ZLinkMessageSerializer serializer =
                    new ZLinkMessageSerializer() {
                        @Override
                        public <T> ZLinkEncodedPayload serialize(T value) {
                            try {
                                return typedJson.serialize(value);
                            } catch (RuntimeException failure) {
                                var wrapper =
                                        new IllegalArgumentException("encode wrapper", failure);
                                thrown.set(wrapper);
                                throw wrapper;
                            }
                        }

                        @Override
                        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
                            return typedJson.deserialize(payload, type);
                        }
                    };
            var client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            new ZLinkStoreLocationResolvers(
                                    ZLinkRegisteredLocationStores.fromUnified(
                                            storeWithActor("actor-1")),
                                    new ZLinkLocationOptions()),
                            serializer,
                            Duration.ofSeconds(5),
                            CompletableFuture.completedFuture(null),
                            tracer::captureEnabled);
            client.setFlowTracer(tracer);
            var flow =
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext.create(
                            systems.zlink.framework.monitoring.ZLinkFlowOrigin.APPLICATION);
            CompletionException failure;
            try (var scope =
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext.enter(
                            flow)) {
                failure =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        client.sendToActor(
                                                        "actor-1",
                                                        new SnapshotForEncodeFailure(null))
                                                .submit()
                                                .toCompletableFuture()
                                                .join());
            }

            assertSame(thrown.get(), failure.getCause());
            assertEquals(0, node.sendAttempts);
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, records.size(), records.toString());
            String record = records.getFirst();
            assertTrue(record.contains("event_id=zlink.dispatch_error"), record);
            assertTrue(record.contains("outcome=failed"), record);
            assertTrue(record.contains("reason=encode_error"), record);
            assertTrue(record.contains("action=fail_caller"), record);
            assertTrue(record.contains("flow=" + flow.flowId()), record);
            assertFalse(record.contains("phase="), record);
            assertTrue(
                    record.contains("error_message=" + thrown.get().getCause().getMessage()),
                    record);
            assertTrue(record.contains("Property 'value' does not allow null."), record);
        } finally {
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(listener);
        }
    }

    @Test
    void actorErrorPayloadFollowsSharedVectors() throws Exception {
        var fixture =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        ZLinkWireFiles.conformance("actor-error-payload-v1.json")));
        for (var vector : fixture.get("cases")) {
            var parts = new java.util.ArrayList<Message>();
            for (var part : vector.get("parts"))
                parts.add(Message.from(java.util.HexFormat.of().parseHex(part.asText())));
            var expected = ZLinkFrameworkErrorKind.fromValue(vector.get("expectedKind").asInt());
            try {
                var typed =
                        assertThrows(
                                ZLinkFrameworkException.class,
                                () ->
                                        ZLinkActorReplyDecoder.decode(
                                                parts,
                                                new ZLinkJsonMessageSerializer(),
                                                Pong.class));
                assertEquals(expected, typed.kind(), vector.get("id").asText());
                var terminal =
                        assertThrows(
                                ZLinkFrameworkException.class,
                                () -> ZLinkActorReplyDecoder.decodeTerminal(parts));
                assertEquals(expected, terminal.kind(), vector.get("id").asText());
                if (vector.get("valid").asBoolean()) {
                    assertEquals(vector.get("message").asText(), typed.getMessage());
                    assertEquals(vector.get("message").asText(), terminal.getMessage());
                }
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    @Test
    void actorReplyDecoderFollowsSharedFramingVectors() throws Exception {
        var fixture =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        ZLinkWireFiles.conformance("actor-reply-framing-v1.json")));
        for (var vector : fixture.get("cases")) {
            var parts = new java.util.ArrayList<Message>();
            for (var part : vector.get("parts")) {
                parts.add(Message.from(java.util.HexFormat.of().parseHex(part.asText())));
            }
            try {
                if (vector.get("accepted").asBoolean()) {
                    assertEquals(
                            "pong",
                            ZLinkActorReplyDecoder.decode(
                                            parts, new ZLinkJsonMessageSerializer(), Pong.class)
                                    .value());
                    ZLinkActorReplyDecoder.decodeTerminal(parts);
                } else {
                    var typed =
                            assertThrows(
                                    ZLinkFrameworkException.class,
                                    () ->
                                            ZLinkActorReplyDecoder.decode(
                                                    parts,
                                                    new ZLinkJsonMessageSerializer(),
                                                    Pong.class));
                    assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, typed.kind());
                    var terminal =
                            assertThrows(
                                    ZLinkFrameworkException.class,
                                    () -> ZLinkActorReplyDecoder.decodeTerminal(parts));
                    assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, terminal.kind());
                }
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    private record ActorTypedReceiverSubmission(
            boolean pendingRegistered, Object pendingReceiver, Object backendReceiver) {}

    @Test
    void actorTypedReceiverExistsBeforeBackendSubmit() throws Exception {
        var backendSubmission = new CompletableFuture<ActorTypedReceiverSubmission>();
        var bindingReply = new CompletableFuture<List<Message>>();
        var client =
                new ZLinkActorClientRuntime(
                        () ->
                                new RecordingSpotNode() {
                                    @Override
                                    public CompletionStage<List<Message>> requestToActor(
                                            ZLinkServiceM6BWireCodec.ActorRouteFence target,
                                            List<Message> parts,
                                            SendFlags flags,
                                            Duration timeout,
                                            CompletableFuture<Void> admission) {
                                        admission.complete(null);
                                        return bindingReply;
                                    }

                                    @Override
                                    public <T> void requestToActor(
                                            ZLinkServiceM6BWireCodec.ActorRouteFence actor,
                                            List<Message> parts,
                                            SendFlags flags,
                                            Duration timeout,
                                            CompletableFuture<Void> admission,
                                            java.util.function.Function<List<Message>, T>
                                                    decodeReply,
                                            Consumer<T> discardReply,
                                            java.util.function.Function<Throwable, Throwable>
                                                    mapFailure,
                                            systems.zlink.framework.runtime.internal.service
                                                                    .ZLinkServiceOperationRegistry
                                                                    .Operation<
                                                            T>
                                                    completion) {
                                        backendSubmission.complete(
                                                new ActorTypedReceiverSubmission(
                                                        systems.zlink.framework.runtime.internal
                                                                .service
                                                                .ZLinkServiceOperationRegistryTesting
                                                                .pendingRegistered(OPERATIONS),
                                                        systems.zlink.framework.runtime.internal
                                                                .service
                                                                .ZLinkServiceOperationRegistryTesting
                                                                .pendingReceiver(OPERATIONS),
                                                        completion));
                                        super.requestToActor(
                                                actor,
                                                parts,
                                                flags,
                                                timeout,
                                                admission,
                                                decodeReply,
                                                discardReply,
                                                mapFailure,
                                                completion);
                                    }
                                },
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));
        try {
            var result =
                    client.requestToActor("actor-1", new Ping("hello"))
                            .submit(Pong.class)
                            .toCompletableFuture();
            var submission = backendSubmission.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(
                    submission.pendingRegistered(),
                    "the final receiver must be registered before backend submission");
            assertSame(
                    result,
                    submission.pendingReceiver(),
                    "the registered receiver must be the public stage result");
            assertSame(
                    result,
                    submission.backendReceiver(),
                    "the backend must receive the registered final receiver");
        } finally {
            bindingReply.completeExceptionally(new IllegalStateException("test cleanup"));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "entry-spot, false, actor-b, false, false",
        "per-actor-spot, false, actor-b, false, false",
        "per-actor-spot, false, actor-a, false, true",
        "shared-spot, true, actor-a, false, false",
        "shared-spot, true, actor-a, true, true",
        "shared-spot, true, actor-b, true, false"
    })
    void requestAdmissionFollowsActorClaimAndTerminal(
            String spot, boolean shared, String sourceActor, boolean yield, boolean accepted) {
        var submissions = new java.util.concurrent.atomic.AtomicInteger();
        var node =
                new RecordingSpotNode() {
                    @Override
                    public CompletionStage<List<Message>> requestToActor(
                            ZLinkServiceM6BWireCodec.ActorRouteFence target,
                            List<Message> parts,
                            SendFlags flags,
                            Duration timeout,
                            CompletableFuture<Void> admission) {
                        submissions.incrementAndGet();
                        admission.complete(null);
                        return CompletableFuture.completedFuture(reply("ok"));
                    }
                };
        var client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-b")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));
        var execution =
                new ZLinkSuspendInvocationContext.ApplicationExecution(
                        spot, sourceActor, shared, shared, "actor-b"::equals);
        try (var worker = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var policy =
                    shared
                            ? ZLinkExecutionLanePolicy.spot()
                            : ZLinkExecutionLanePolicy.actorDelivery();
            var queue = new ZLinkSerialExecutionQueue(worker, policy);
            try {
                var turn =
                        queue.enqueue(
                                () -> {
                                    try (var ignored =
                                            ZLinkSuspendInvocationContext.enterApplicationExecution(
                                                    execution)) {
                                        var call =
                                                client.requestToActor("actor-b", new Ping("hello"));
                                        if (accepted) {
                                            var result =
                                                    yield
                                                            ? call.yield(Pong.class)
                                                            : call.submit(Pong.class);
                                            return result.thenAccept(
                                                    value -> assertEquals("ok", value.value()));
                                        }
                                        var failure =
                                                assertThrows(
                                                        ZLinkFrameworkException.class,
                                                        () -> {
                                                            if (yield) call.yield(Pong.class);
                                                            else call.submit(Pong.class);
                                                        });
                                        assertEquals(
                                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                                failure.kind());
                                        assertEquals(0, submissions.get());
                                        if (yield) {
                                            ZLinkSuspendInvocationContext.requireYieldAllowed(
                                                    "another call");
                                        }
                                        return CompletableFuture.completedFuture(null);
                                    }
                                },
                                null);
                turn.toCompletableFuture()
                        .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                        .join();
                assertEquals(accepted ? 1 : 0, submissions.get());
            } finally {
                queue.close();
            }
        }
    }

    @Test
    void callerCancellationReachesTheSubmittedActorRequest() throws Exception {
        var bindingReply = new CompletableFuture<List<Message>>();
        var submitted = new CompletableFuture<Void>();
        var client =
                new ZLinkActorClientRuntime(
                        () ->
                                new RecordingSpotNode() {
                                    @Override
                                    public CompletionStage<List<Message>> requestToActor(
                                            ZLinkServiceM6BWireCodec.ActorRouteFence target,
                                            List<Message> parts,
                                            SendFlags flags,
                                            Duration timeout,
                                            CompletableFuture<Void> admission) {
                                        admission.complete(null);
                                        submitted.complete(null);
                                        return bindingReply;
                                    }
                                },
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));
        var caller =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        submitted.get(1, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(caller.cancel(false));
        bindingReply.handle((reply, failure) -> null).get(1, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(
                bindingReply.isCancelled(), "caller cancellation did not reach binding operation");
    }

    @Test
    void cancellingReadinessWaitPreventsActorSubmissionAndKeepsSharedReadiness() throws Exception {
        var ready = new CompletableFuture<Void>();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var client =
                new ZLinkActorClientRuntime(
                        () ->
                                new RecordingSpotNode() {
                                    @Override
                                    public CompletionStage<List<Message>> requestToActor(
                                            ZLinkServiceM6BWireCodec.ActorRouteFence target,
                                            List<Message> parts,
                                            SendFlags flags,
                                            Duration timeout,
                                            CompletableFuture<Void> admission) {
                                        attempts.incrementAndGet();
                                        return CompletableFuture.completedFuture(List.of());
                                    }
                                },
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5),
                        ready);
        var caller =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        assertTrue(caller.cancel(false));
        assertFalse(ready.isDone(), "shared runtime readiness belongs to the runtime");
        ready.complete(null);
        assertEquals(0, attempts.get());
        assertEquals(0, client.runtimeReadyWaiterCountForTest());
    }

    @Test
    void actorSendForwardsReceivedProtobufBytesAndCodec() {
        ZLinkCodecRegistration codecs = new ZLinkCodecRegistration();
        codecs.freeze();
        RecordingSpotNode node = new RecordingSpotNode();
        var serializer = codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
        var ticket = com.google.protobuf.StringValue.of("ticket-7");
        var received =
                ZLinkReceivedPayload.fromEncoded(
                        ZLinkEncodedPayload.from(ticket.toByteArray()),
                        serializer,
                        "application/x-protobuf");
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        serializer,
                        Duration.ofSeconds(5));

        client.sendToActor("actor-1", received).submit().toCompletableFuture().join();
        assertEquals(ZLinkStreamCodec.PROTOBUF, node.sentCodec);
        assertEquals(ticket.toByteString().toStringUtf8(), node.sentPayload);
    }

    @Test
    void actorSendUsesDeclaredTypeForPayloadAndStreamCodec() {
        ZLinkCodecRegistration codecs = new ZLinkCodecRegistration();
        codecs.addSerializer(
                "application/x-broad",
                new MarkerSerializer("BROAD"),
                type -> type == BaseActorMessage.class || type == DerivedActorMessage.class);
        codecs.addStreamCodec("application/x-broad", ZLinkStreamCodec.MESSAGE_PACK);
        codecs.addSerializer(
                "application/x-base", new MarkerSerializer("BASE"), BaseActorMessage.class::equals);
        codecs.addStreamCodec("application/x-base", ZLinkStreamCodec.PROTOBUF);
        codecs.freeze();
        RecordingSpotNode node = new RecordingSpotNode();
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        codecs.serializerWithFallback(new ZLinkJsonMessageSerializer()),
                        Duration.ofSeconds(5));

        client.sendToActor(
                        "actor-1",
                        ZLinkMessage.of(new DerivedActorMessage(), BaseActorMessage.class))
                .submit()
                .toCompletableFuture()
                .join();

        assertEquals(ZLinkStreamCodec.PROTOBUF, node.sentCodec);
        assertEquals(2, node.sentPartCount);
        assertEquals("BaseActorMessage", node.sentPacketName);
        assertEquals("BASE", node.sentPayload);
    }

    @Test
    void actorReplyUsesTheSerializerMappedByItsWireCodec() {
        ZLinkCodecRegistration codecs = new ZLinkCodecRegistration();
        codecs.addSerializer(
                "application/x-reply", new ReplyMarkerSerializer("CUSTOM"), Pong.class::equals);
        codecs.addStreamCodec("application/x-reply", ZLinkStreamCodec.PROTOBUF);
        codecs.freeze();
        RecordingSpotNode node =
                new RecordingSpotNode(streamReply(ZLinkStreamCodec.PROTOBUF, "wire"));
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        codecs.serializerWithFallback(new ZLinkJsonMessageSerializer()),
                        Duration.ofSeconds(5));

        Pong reply =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture()
                        .join();

        assertEquals("CUSTOM", reply.value());
    }

    @Test
    void actorReplyWithUnmappedWireCodecIsProtocolError() {
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> new RecordingSpotNode(streamReply(ZLinkStreamCodec.PROTOBUF, "wire")),
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                client.requestToActor("actor-1", new Ping("hello"))
                                        .submit(Pong.class)
                                        .toCompletableFuture()
                                        .join());

        ZLinkFrameworkException protocolError = (ZLinkFrameworkException) failure.getCause();
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, protocolError.kind());
    }

    @Test
    void sendAndRequestResolveGlobalActorIdAndUseBackendNoBindOperations() {
        ZLinkLocationRepository store = storeWithActor("actor-1");
        RecordingSpotNode node = new RecordingSpotNode(reply("pong"));
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(store),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        client.sendToActor("actor-1", new Ping("hello")).metadata("trace-id", "send-1").submit();
        Pong pong =
                client.requestToActor("actor-1", new Ping("hello"))
                        .metadata("trace-id", "request-1")
                        .submit(Pong.class)
                        .toCompletableFuture()
                        .join();

        assertEquals("actor-1", node.sentActor.actorId());
        assertEquals(7, node.sentActor.generation());
        assertEquals("actor-1", node.requestedActor.actorId());
        assertEquals(node.sentActor, node.sentRoute.actor());
        assertEquals(3, node.sentRoute.targetNodeGeneration());
        assertEquals(5, node.sentRoute.authorityOwnerGeneration());
        assertEquals(1, node.sentRoute.ownerLeaseGeneration());
        assertEquals(node.sentRoute, node.requestedRoute);
        assertEquals("send-1", node.sentMetadata.get("trace-id"));
        assertEquals("request-1", node.requestedMetadata.get("trace-id"));
        assertEquals("pong", pong.value());
    }

    @Test
    void actorRequestTerminatesWhenRuntimeClosesDuringRouteLookup() throws Exception {
        var routeReadStarted = new CompletableFuture<Void>();
        var pendingRouteRead = new CompletableFuture<ZLinkAuthoritySnapshot>();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkActorClientRuntimeTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "read" -> {
                                                routeReadStarted.complete(null);
                                                yield pendingRouteRead;
                                            }
                                            case "readOwnerLease" ->
                                                    CompletableFuture.completedFuture(
                                                            new ZLinkOwnerLeaseFound(
                                                                    new ZLinkLocationOwnerToken(
                                                                            "owner", 1),
                                                                    Instant.now().plusSeconds(60),
                                                                    Instant.now()));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var closeFailure =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN, "runtime is closed");
        var operations = new ZLinkServiceOperationRegistry(closeFailure);
        RecordingSpotNode node =
                new RecordingSpotNode() {
                    @Override
                    public ZLinkServiceOperationRegistry operationRegistry() {
                        return operations;
                    }
                };
        var client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(store),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        var request =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        try {
            routeReadStarted.get(5, java.util.concurrent.TimeUnit.SECONDS);
            operations.close();

            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> request.get(1, java.util.concurrent.TimeUnit.SECONDS));
            assertSame(closeFailure, failure.getCause());
        } finally {
            operations.close();
            pendingRouteRead.cancel(false);
        }
    }

    @Test
    void globalActorIdRequiresCanonicalAuthorityResolution() {
        RecordingSpotNode node = new RecordingSpotNode(reply("pong"));
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-direct", 17)),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));
        client.sendToActor("actor-direct", new Ping("hello")).submit();
        Pong pong =
                client.requestToActor("actor-direct", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture()
                        .join();

        assertEquals("actor-direct", node.sentActor.actorId());
        assertEquals(RoutingId.from("actor-node"), node.sentActor.nodeRid());
        assertEquals(17, node.sentActor.generation());
        assertEquals("actor-direct", node.requestedActor.actorId());
        assertEquals("pong", pong.value());
    }

    @Test
    void actorManagerFindReturnsEmptyWhenNativeLookupReportsNotFound() {
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        new MissingLookupSpotNode(),
                        Map.of("probe", ProbeActorFactory.class),
                        Duration.ofSeconds(5),
                        new ZLinkJsonMessageSerializer());

        assertEquals(Optional.empty(), actors.find("missing").toCompletableFuture().join());
    }

    @Test
    void actorManagerFindReturnsEmptyWhenMeshLookupReturnsNoActor() {
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        new EmptyLookupSpotNode(),
                        Map.of("probe", ProbeActorFactory.class),
                        Duration.ofSeconds(5),
                        new ZLinkJsonMessageSerializer());

        assertEquals(Optional.empty(), actors.find("missing").toCompletableFuture().join());
    }

    @Test
    void explicitActorSendReturnsRouteNotConnectedWithoutPolling() {
        ZLinkLocationRepository store = storeWithActor("actor-1");
        RecordingSpotNode node = new RecordingSpotNode();
        node.sendFailure = SubmitResult.NOT_CONNECTED;
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(store),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofMillis(250));

        var result = client.sendToActor("actor-1", new Ping("hello")).submit();

        assertEquals(3, OneWayTestStatus.status(result));
        assertEquals(1, node.sendAttempts);
    }

    @Test
    void sameNodeActorSendTerminatesMissingOwnerWithoutFrameworkRetry() {
        LocalRecordingSpotNode node = new LocalRecordingSpotNode();
        node.acceptSend = false;
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        CompletionStage<Void> result = client.sendToActor("actor-1", new Ping("hello")).submit();

        assertEquals(4, OneWayTestStatus.status(result));
        assertEquals(1, node.sendAttempts);
        node.signalActorReady("actor-1", 7);
        assertEquals(1, node.sendAttempts);
    }

    @Test
    void actorSendWaitsForFrameworkStartupBeforeTransportAdmission() {
        CompletableFuture<Void> runtimeReady = new CompletableFuture<>();
        RecordingSpotNode node = new RecordingSpotNode();
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5),
                        runtimeReady);

        CompletionStage<Void> result = client.sendToActor("actor-1", new Ping("hello")).submit();

        assertEquals(0, node.sendAttempts);
        runtimeReady.complete(null);
        result.toCompletableFuture().join();
        assertEquals(1, node.sendAttempts);
    }

    @Test
    void actorSendStartupWaitHasNoTimeoutAndCallerCancellationDoesNotStopSubmission()
            throws Exception {
        for (boolean cancelCaller : List.of(false, true)) {
            var runtimeReady = new CompletableFuture<Void>();
            var node = new RecordingSpotNode();
            var client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            new ZLinkStoreLocationResolvers(
                                    ZLinkRegisteredLocationStores.fromUnified(
                                            storeWithActor("actor-1")),
                                    new ZLinkLocationOptions()),
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofMillis(1),
                            runtimeReady);
            var pending =
                    client.sendToActor("actor-1", new Ping("hello")).submit().toCompletableFuture();
            Thread.sleep(50);
            assertFalse(pending.isDone());
            if (cancelCaller) assertTrue(pending.cancel(false));
            runtimeReady.complete(null);
            if (!cancelCaller) pending.get(1, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, node.sendAttempts);
        }
    }

    @Test
    void explicitActorSendPreservesTargetNotFoundAndShutdownResults() {
        for (var expected :
                List.of(
                        Map.entry(SubmitResult.NOT_FOUND, 4),
                        Map.entry(SubmitResult.TERMINATED, 5))) {
            RecordingSpotNode node = new RecordingSpotNode();
            node.sendFailure = expected.getKey();
            ZLinkActorClientRuntime client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            new ZLinkStoreLocationResolvers(
                                    ZLinkRegisteredLocationStores.fromUnified(
                                            storeWithActor("actor-1")),
                                    new ZLinkLocationOptions()),
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofSeconds(5));

            var result = client.sendToActor("actor-1", new Ping("hello")).submit();

            assertEquals(expected.getValue(), OneWayTestStatus.status(result));
            assertEquals(1, node.sendAttempts);
        }
    }

    @Test
    void staleActorSendInvalidatesOnlyTheRouteFenceItUsed() throws Exception {
        for (boolean replaceRoute : List.of(false, true)) {
            var snapshot =
                    new java.util.concurrent.atomic.AtomicReference<>(actorSnapshot("actor-1", 7));
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var locations =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(
                                    storeWithActor(snapshot, reads)),
                            new ZLinkLocationOptions());
            var submission = new CompletableFuture<Void>();
            var node =
                    new RecordingSpotNode() {
                        @Override
                        public CompletionStage<Void> sendToActorAsync(
                                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                                List<Message> parts) {
                            sentRoute = target;
                            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls
                                    .closeAfterAdmission(submission, parts);
                        }
                    };
            var client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            locations,
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofSeconds(5));

            var result = client.sendToActor("actor-1", new Ping("hello")).submit();
            assertEquals(7, node.sentRoute.actor().generation());
            if (replaceRoute) {
                snapshot.set(actorSnapshot("actor-1", 8));
                locations.readActor("actor-1").toCompletableFuture().get();
            }
            submission.completeExceptionally(new ZlinkSubmitException(SubmitResult.NOT_FOUND));

            assertThrows(CompletionException.class, () -> result.toCompletableFuture().join());
            var cached = locations.resolveActor("actor-1").toCompletableFuture().get();
            assertEquals(replaceRoute ? 8 : 7, cached.actorRef().objectGeneration());
            assertEquals(
                    2,
                    reads.get(),
                    "stale send must invalidate its matching route and preserve a replacement");
        }
    }

    @ParameterizedTest
    @CsvSource({"CONFLICT, UNAVAILABLE", "NOT_FOUND, NOT_FOUND"})
    void staleRequestInvalidatesCacheWithoutRetryingTheSameOperation(
            RequestResult result, ZLinkFrameworkErrorKind expected) {
        RequestFailingSpotNode node = new RequestFailingSpotNode(result);
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        CompletionException error =
                assertThrows(
                        CompletionException.class,
                        () ->
                                client.requestToActor("actor-1", new Ping("hello"))
                                        .submit(Pong.class)
                                        .toCompletableFuture()
                                        .join());

        ZLinkFrameworkException frameworkError = (ZLinkFrameworkException) error.getCause();
        assertEquals(expected, frameworkError.kind());
        assertEquals(1, node.requestAttempts);
    }

    @RepeatedTest(100)
    void lateStaleActorFailureInvalidatesMatchingRouteAfterPublicTimeout() throws Exception {
        var snapshot =
                new java.util.concurrent.atomic.AtomicReference<>(actorSnapshot("actor-1", 7));
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(storeWithActor(snapshot, reads)),
                        new ZLinkLocationOptions());
        var node = new DelayedActorSpotNode();
        var client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        locations,
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        var result =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        node.submitted.get(1, java.util.concurrent.TimeUnit.SECONDS);
        node.timeoutPublicResult();
        node.deliverFailure(new ZlinkRequestException(RequestResult.CONFLICT));

        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureKind(result));
        assertNotNull(locations.resolveActor("actor-1").toCompletableFuture().get());
        assertEquals(2, reads.get(), "late failure must evict the matching route cache entry");
        node.assertRequestPartsReleased();
    }

    @Test
    void decodedStaleActorFailureInvalidatesTheMatchingRoute() throws Exception {
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(
                                storeWithActor(
                                        new java.util.concurrent.atomic.AtomicReference<>(
                                                actorSnapshot("actor-1", 7)),
                                        reads)),
                        new ZLinkLocationOptions());
        var client =
                new ZLinkActorClientRuntime(
                        () ->
                                new RecordingSpotNode(
                                        errorReply(
                                                "{\"code\":\"not_found\",\"message\":\"stale\"}")),
                        locations,
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        var result =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();

        assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failureKind(result));
        assertEquals(
                "stale",
                assertThrows(CompletionException.class, result::join).getCause().getMessage());
        assertNotNull(locations.resolveActor("actor-1").toCompletableFuture().get());
        assertEquals(2, reads.get(), "decoded stale failure must invalidate its used fence");
    }

    @Test
    void admissionStaleActorFailureInvalidatesOnlyTheMatchingRoute() throws Exception {
        for (boolean replaceRoute : List.of(false, true)) {
            var snapshot =
                    new java.util.concurrent.atomic.AtomicReference<>(actorSnapshot("actor-1", 7));
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var locations =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(
                                    storeWithActor(snapshot, reads)),
                            new ZLinkLocationOptions());
            var submittedParts = new java.util.concurrent.atomic.AtomicReference<List<Message>>();
            var node =
                    new RecordingSpotNode() {
                        @Override
                        public CompletionStage<List<Message>> requestToActor(
                                ZLinkServiceM6BWireCodec.ActorRouteFence actor,
                                List<Message> parts,
                                SendFlags flags,
                                Duration timeout,
                                CompletableFuture<Void> requestAdmission) {
                            submittedParts.set(List.copyOf(parts));
                            if (replaceRoute) {
                                snapshot.set(actorSnapshot("actor-1", 8));
                                locations.readActor("actor-1").toCompletableFuture().join();
                            }
                            throw new ZlinkSubmitException(SubmitResult.NOT_FOUND);
                        }
                    };
            var client =
                    new ZLinkActorClientRuntime(
                            () -> node,
                            locations,
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofSeconds(5));

            var result =
                    client.requestToActor("actor-1", new Ping("hello"))
                            .submit(Pong.class)
                            .toCompletableFuture();

            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failureKind(result));
            var route = locations.resolveActor("actor-1").toCompletableFuture().get();
            assertEquals(replaceRoute ? 8 : 7, route.actorRef().objectGeneration());
            assertEquals(2, reads.get(), "admission failure must invalidate only its used fence");
            assertTrue(submittedParts.get().stream().allMatch(part -> part.size() == 0));
        }
    }

    @RepeatedTest(100)
    void lateStaleActorFailureKeepsReplacementRouteAfterPublicTimeout() throws Exception {
        var snapshot =
                new java.util.concurrent.atomic.AtomicReference<>(actorSnapshot("actor-1", 7));
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(storeWithActor(snapshot, reads)),
                        new ZLinkLocationOptions());
        var node = new DelayedActorSpotNode();
        var client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        locations,
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        var result =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        node.submitted.get(1, java.util.concurrent.TimeUnit.SECONDS);
        node.timeoutPublicResult();
        snapshot.set(actorSnapshot("actor-1", 8));
        var replacement = locations.readActor("actor-1").toCompletableFuture().get();
        node.deliverFailure(new ZlinkRequestException(RequestResult.CONFLICT));

        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failureKind(result));
        assertNotNull(locations.resolveActor("actor-1").toCompletableFuture().get());
        assertEquals(8, replacement.actorRef().objectGeneration());
        assertEquals(2, reads.get(), "a replacement route must remain cached");
        node.assertRequestPartsReleased();
    }

    @Test
    void ordinaryStaleActorFailureInvalidatesExactlyOnce() throws Exception {
        var snapshot =
                new java.util.concurrent.atomic.AtomicReference<>(actorSnapshot("actor-1", 7));
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var locations =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(storeWithActor(snapshot, reads)),
                        new ZLinkLocationOptions());
        var node = new DelayedActorSpotNode();
        var client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        locations,
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        var result =
                client.requestToActor("actor-1", new Ping("hello"))
                        .submit(Pong.class)
                        .toCompletableFuture();
        node.submitted.get(1, java.util.concurrent.TimeUnit.SECONDS);
        node.deliverFailure(new ZlinkRequestException(RequestResult.CONFLICT));

        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failureKind(result));
        assertNotNull(locations.resolveActor("actor-1").toCompletableFuture().get());
        assertEquals(2, reads.get(), "ordinary stale failure must evict the route once");
        assertEquals(1, node.physicalFailureDeliveries);
        node.assertRequestPartsReleased();
    }

    private static ZLinkFrameworkErrorKind failureKind(CompletableFuture<?> result) {
        CompletionException failure = assertThrows(CompletionException.class, () -> result.join());
        return ((ZLinkFrameworkException) failure.getCause()).kind();
    }

    @Test
    void publicActorTimeoutRecordsSourceMeshRequestMetrics() throws Exception {
        RequestFailingSpotNode node = new RequestFailingSpotNode(RequestResult.TIMED_OUT);
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            assertThrows(
                    CompletionException.class,
                    () ->
                            client.requestToActor("actor-1", new Ping("hello"))
                                    .submit(Pong.class)
                                    .toCompletableFuture()
                                    .join());

            assertEquals(0L, metrics.inflight("recording", "actor"));
            assertEquals(1L, metrics.durationCount("recording", "actor", "timed_out"));
            assertEquals(1L, metrics.timeoutCount("recording", "actor"));
        }
    }

    @Test
    void cancelledActorRequestCompletesMetricsBeforeRuntimeReady() throws Exception {
        CompletableFuture<Void> runtimeReady = new CompletableFuture<>();
        RequestFailingSpotNode node = new RequestFailingSpotNode(RequestResult.INTERNAL_ERROR);
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> node,
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5),
                        runtimeReady);

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            CompletableFuture<Pong> result =
                    client.requestToActor("actor-1", new Ping("hello"))
                            .submit(Pong.class)
                            .toCompletableFuture();

            assertEquals(1L, metrics.inflight("recording", "actor"));
            assertTrue(result.cancel(false));
            result.handle((reply, failure) -> null).get(1, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(0L, metrics.inflight("recording", "actor"));
            assertEquals(1L, metrics.durationCount("recording", "actor", "cancelled"));

            runtimeReady.complete(null);
            assertEquals(0L, metrics.inflight("recording", "actor"));
            assertEquals(1L, metrics.durationCount("recording", "actor", "cancelled"));
        }
    }

    @Test
    void actorRequestDoesNotInferBindingResultFromExceptionMessage() {
        for (String token : List.of("NOT_CONNECTED", "NOT_FOUND", "CONFLICT")) {
            RuntimeException failure = new IllegalStateException("Backend failure: " + token);
            ZLinkActorClientRuntime client =
                    new ZLinkActorClientRuntime(
                            () ->
                                    new RecordingSpotNode() {

                                        public CompletionStage<List<Message>> requestToActor(
                                                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                                                List<Message> parts,
                                                SendFlags flags,
                                                Duration timeout,
                                                CompletableFuture<Void> requestAdmission) {

                                            return ZLinkTestAdmissionFactory.acceptedRequest(
                                                    CompletableFuture.failedFuture(failure),
                                                    requestAdmission);
                                        }
                                    },
                            new ZLinkStoreLocationResolvers(
                                    ZLinkRegisteredLocationStores.fromUnified(
                                            storeWithActor("actor-1")),
                                    new ZLinkLocationOptions()),
                            new ZLinkJsonMessageSerializer(),
                            Duration.ofSeconds(5));

            CompletionException error =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    client.requestToActor("actor-1", new Ping("hello"))
                                            .submit(Pong.class)
                                            .toCompletableFuture()
                                            .join());

            assertSame(failure, error.getCause(), token);
        }
    }

    @Test
    void actorRequestMapsMalformedErrorEnvelopeToProtocolError() {
        ZLinkActorClientRuntime client =
                new ZLinkActorClientRuntime(
                        () -> new RecordingSpotNode(errorReply("not-json")),
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        storeWithActor("actor-1")),
                                new ZLinkLocationOptions()),
                        new ZLinkJsonMessageSerializer(),
                        Duration.ofSeconds(5));

        CompletionException error =
                assertThrows(
                        CompletionException.class,
                        () ->
                                client.requestToActor("actor-1", new Ping("hello"))
                                        .submit(Pong.class)
                                        .toCompletableFuture()
                                        .join());

        ZLinkFrameworkException frameworkError = (ZLinkFrameworkException) error.getCause();
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, frameworkError.kind());
    }

    private static ZLinkLocationRepository storeWithActor(String actorId) {
        return storeWithActor(actorId, 7);
    }

    private static ZLinkLocationRepository storeWithActor(String actorId, long generation) {
        return storeWithActor(
                new java.util.concurrent.atomic.AtomicReference<>(
                        actorSnapshot(actorId, generation)));
    }

    private static ZLinkLocationRepository storeWithActor(
            java.util.concurrent.atomic.AtomicReference<ZLinkAuthoritySnapshot> snapshot) {
        return storeWithActor(snapshot, new java.util.concurrent.atomic.AtomicInteger());
    }

    private static ZLinkLocationRepository storeWithActor(
            java.util.concurrent.atomic.AtomicReference<ZLinkAuthoritySnapshot> snapshot,
            java.util.concurrent.atomic.AtomicInteger reads) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkActorClientRuntimeTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "read" -> {
                                        reads.incrementAndGet();
                                        yield CompletableFuture.completedFuture(snapshot.get());
                                    }
                                    case "readOwnerLease" ->
                                            CompletableFuture.completedFuture(
                                                    new ZLinkOwnerLeaseFound(
                                                            new ZLinkLocationOwnerToken("owner", 1),
                                                            Instant.now().plusSeconds(60),
                                                            Instant.now()));
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static ZLinkAuthoritySnapshot actorSnapshot(String actorId, long generation) {
        return actorSnapshot(actorId, generation, "mesh");
    }

    private static ZLinkAuthoritySnapshot actorSnapshot(
            String actorId, long generation, String meshName) {
        var codec = new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec();
        return authoritySnapshot(
                "v1",
                codec.encode(
                        systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec
                                .State.READY,
                        "test",
                        actorId,
                        "entry-spot",
                        1,
                        1,
                        "owner",
                        1,
                        meshName,
                        RoutingId.from("actor-node"),
                        3),
                generation,
                5,
                "owner",
                1,
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "test",
                        new ZLinkMeshNodeDescriptorKey(meshName, RoutingId.from("actor-node")),
                        3,
                        ZLinkPlacementCapacityBundle.actor(1)),
                Instant.now());
    }

    private static List<Message> reply(String value) {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.RESPONSE,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "Pong",
                        Map.of());
        return List.of(
                Message.from(
                        ZLinkStreamFrameCodec.encode(
                                header, serializer.serialize(new Pong(value)).bytes())));
    }

    private static List<Message> streamReply(ZLinkStreamCodec codec, String value) {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.RESPONSE,
                        codec,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "Pong",
                        Map.of());
        return List.of(
                Message.from(
                        ZLinkStreamFrameCodec.encode(
                                header, value.getBytes(StandardCharsets.UTF_8))));
    }

    private static List<Message> errorReply(String body) {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.ERROR,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "",
                        Map.of());
        return List.of(
                Message.from(
                        ZLinkStreamFrameCodec.encode(
                                header, body.getBytes(StandardCharsets.UTF_8))));
    }

    private record SnapshotForEncodeFailure(String value) {}

    private record Ping(String value) {}

    private record Pong(String value) {}

    private static class BaseActorMessage {}

    private static final class DerivedActorMessage extends BaseActorMessage {}

    private record MarkerSerializer(String marker) implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(marker.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }

    private record ReplyMarkerSerializer(String marker) implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(marker.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            return type.cast(new Pong(marker));
        }
    }

    public static final class ProbeActor implements ZLinkActor {
        private final String actorId;

        ProbeActor(String actorId) {
            this.actorId = actorId;
        }

        @Override
        public ZLinkActorContext context() {
            return null;
        }
    }

    public static final class ProbeActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new ProbeActor(context.actorId()));
        }
    }

    private static final class MissingLookupSpotNode extends RecordingSpotNode {
        @Override
        public ZLinkBackendActorRef actorLookup(String actorId) {
            throw new ZlinkConfigException(ConfigResult.NOT_FOUND);
        }
    }

    private static final class EmptyLookupSpotNode extends RecordingSpotNode {
        @Override
        public ZLinkBackendActorRef actorLookup(String actorId) {
            return null;
        }
    }

    private static class RecordingSpotNode
            implements ZLinkInternalSpotNode, ZLinkTestAdmissionFactory.Backend {
        @Override
        public systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                operationRegistry() {
            return OPERATIONS;
        }

        @Override
        public java.util.concurrent.CompletionStage<
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived>
                requestToNode(
                        systems.zlink.contracts.core.RoutingId targetNodeRid,
                        MetadataFrame metadata,
                        java.util.List<systems.zlink.contracts.messaging.Message> parts,
                        java.time.Duration timeout,
                        systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationRegistry
                                operations,
                        java.util.UUID operationId,
                        java.util.concurrent.CompletableFuture<Void> requestAdmission) {
            return systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory.acceptedRequest(
                    java.util.concurrent.CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode node request is unavailable")),
                    requestAdmission);
        }

        @Override
        public java.util.concurrent.CompletionStage<
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived>
                requestToChannel(
                        String channelName,
                        MetadataFrame metadata,
                        java.util.List<systems.zlink.contracts.messaging.Message> parts,
                        java.time.Duration timeout,
                        systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationRegistry
                                operations,
                        java.util.UUID operationId,
                        java.util.concurrent.CompletableFuture<Void> requestAdmission) {
            return systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory.acceptedRequest(
                    java.util.concurrent.CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode channel request is unavailable")),
                    requestAdmission);
        }

        private final List<Message> reply;
        ZLinkBackendActorRef sentActor;
        ZLinkBackendActorRef requestedActor;
        ZLinkServiceM6BWireCodec.ActorRouteFence sentRoute;
        ZLinkServiceM6BWireCodec.ActorRouteFence requestedRoute;
        Map<String, String> sentMetadata = Map.of();
        Map<String, String> requestedMetadata = Map.of();
        ZLinkStreamCodec sentCodec;
        int sentPartCount;
        String sentPacketName;
        String sentPayload;
        int sendAttempts;
        SubmitResult sendFailure;
        boolean acceptSend = true;
        long knownAuthorityOwnerGeneration;
        long knownOwnerLeaseGeneration;
        private Consumer<systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdmissionKey>
                admissionReady = ignored -> {};

        RecordingSpotNode() {
            this(reply("unused"));
        }

        RecordingSpotNode(List<Message> reply) {
            this.reply = reply;
        }

        @Override
        public RoutingId routingId() {
            return RoutingId.from("caller");
        }

        @Override
        public long actorAuthorityOwnerGeneration(ZLinkBackendActorRef actor) {
            return knownAuthorityOwnerGeneration;
        }

        @Override
        public long actorAuthorityOwnerLeaseGeneration(ZLinkBackendActorRef actor) {
            return knownOwnerLeaseGeneration;
        }

        @Override
        public void rememberActorAuthority(
                ZLinkBackendActorRef actor,
                long authorityOwnerGeneration,
                long ownerLeaseGeneration,
                long targetNodeGeneration) {
            knownAuthorityOwnerGeneration = authorityOwnerGeneration;
            knownOwnerLeaseGeneration = ownerLeaseGeneration;
        }

        @Override
        public void observeActorAuthority(
                ZLinkBackendActorRef actor,
                long authorityOwnerGeneration,
                long ownerLeaseGeneration,
                long targetNodeGeneration) {
            if (knownAuthorityOwnerGeneration < authorityOwnerGeneration) {
                rememberActorAuthority(
                        actor,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        targetNodeGeneration);
            }
        }

        @Override
        public void setAdmissionReadyHandler(
                Consumer<systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdmissionKey>
                        handler) {
            admissionReady = handler;
        }

        void signalActorReady(String actorId, long generation) {
            admissionReady.accept(
                    systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdmissionKey.actor(
                            RoutingId.from("actor-node"), actorId, generation));
        }

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setPublisherRoutingId(RoutingId routingId) {}

        @Override
        public void setSubscriberRoutingId(RoutingId routingId) {}

        @Override
        public void setRouterBind(String endpoint) {}

        @Override
        public void setPubBind(String endpoint) {}

        @Override
        public void connectPeer(String endpoint) {}

        @Override
        public void connectPeer(RoutingId peerRid, String endpoint) {}

        @Override
        public void disconnectPeer(String endpoint) {}

        @Override
        public void disconnectPeer(RoutingId peerRid) {}

        @Override
        public ZLinkBackendSpotRouteBridge createRouteBridge() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSpot createSpot() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSpot entrySpot() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendActorRef createActor(String actorId, Message createRequest) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendActorRef actorLookup(String actorId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletionStage<ZLinkBackendActorJoinResult> joinActor(
                ZLinkBackendActorRef actor,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts,
                Duration timeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletionStage<Void> destroyActor(ZLinkBackendActorRef actor, Duration timeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean sendActorBoundSession(
                ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void replyActorNoBind(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                long requestId,
                int flags,
                List<Message> parts) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean sendToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags) {
            ZLinkBackendActorRef actor = target.actor();
            sendAttempts++;
            if (sendFailure != null) {
                throw new ZlinkSubmitException(sendFailure);
            }
            if (!acceptSend) {
                return false;
            }
            sentActor = actor;
            sentRoute = target;
            ZLinkStreamHeader header = ZLinkStreamHeaderCodec.decodeOrPlain(parts.get(0).data());
            sentMetadata = header.metadata();
            sentCodec = header.codec();
            sentPartCount = parts.size();
            sentPacketName = header.packetName();
            sentPayload = parts.get(1).toUtf8String();
            return true;
        }

        public CompletionStage<List<Message>> requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            ZLinkBackendActorRef actor = target.actor();
            requestedActor = actor;
            requestedRoute = target;
            requestedMetadata =
                    ZLinkStreamHeaderCodec.decodeOrPlain(parts.get(0).data()).metadata();
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(reply.stream().map(Message::from).toList()),
                    requestAdmission);
        }

        @Override
        public boolean forwardActorBoundSession(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                List<Message> parts,
                SendFlags flags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout) {}

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public void close() {}
    }

    private static final class LocalRecordingSpotNode extends RecordingSpotNode {
        @Override
        public RoutingId routingId() {
            return RoutingId.from("actor-node");
        }

        @Override
        public CompletionStage<Void> sendToActorAsync(
                ZLinkServiceM6BWireCodec.ActorRouteFence target, List<Message> parts) {

            return sendToActor(target, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.NOT_FOUND)),
                            true);
        }
    }

    private static final class RequestFailingSpotNode extends RecordingSpotNode {
        private final RequestResult result;
        private int requestAttempts;

        RequestFailingSpotNode(RequestResult result) {
            this.result = result;
        }

        public CompletionStage<List<Message>> requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {

            requestAttempts++;
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.failedFuture(new ZlinkRequestException(result)),
                    requestAdmission);
        }
    }

    private static final class DelayedActorSpotNode extends RecordingSpotNode {
        private final CompletableFuture<Void> submitted = new CompletableFuture<>();
        private systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                                .Operation<
                        ?>
                completion;
        private java.util.function.Function<Throwable, Throwable> mapFailure;
        private List<Message> requestParts;
        private int physicalFailureDeliveries;

        @Override
        public <T> void requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence actor,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission,
                java.util.function.Function<List<Message>, T> decodeReply,
                Consumer<T> discardReply,
                java.util.function.Function<Throwable, Throwable> mapFailure,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                                        .Operation<
                                T>
                        completion) {
            this.requestParts = List.copyOf(parts);
            this.mapFailure = mapFailure;
            this.completion = completion;
            requestAdmission.complete(null);
            submitted.complete(null);
        }

        private void timeoutPublicResult() {
            @SuppressWarnings("unchecked")
            var typed =
                    (systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                                            .Operation<
                                    Object>)
                            completion;
            OPERATIONS.completeExceptionally(
                    typed.id(),
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, "request timed out"));
        }

        private void deliverFailure(Throwable failure) {
            physicalFailureDeliveries++;
            @SuppressWarnings("unchecked")
            var typed =
                    (systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                                            .Operation<
                                    Object>)
                            completion;
            OPERATIONS.completeExceptionally(typed.id(), mapFailure.apply(failure));
        }

        private void assertRequestPartsReleased() {
            assertNotNull(requestParts);
            assertEquals(2, requestParts.size());
            assertTrue(requestParts.stream().allMatch(part -> part.size() == 0));
        }
    }
}
