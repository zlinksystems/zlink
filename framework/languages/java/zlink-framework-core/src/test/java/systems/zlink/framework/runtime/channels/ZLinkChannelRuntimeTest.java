package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.channels.ZLinkChannelSubmissionAssertions.assertSubmitFailure;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkLegacyTopology;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime;
import systems.zlink.framework.runtime.messaging.OneWayTestStatus;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpotKind;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

final class ZLinkChannelRuntimeTest {
    private static volatile CompletableFuture<Void> closeHandlerEntered;
    private static volatile CompletableFuture<String> closeHandlerTerminal;

    public static final class PendingCloseRequestHandler
            implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            closeHandlerEntered.complete(null);
            return closeHandlerTerminal;
        }
    }

    private static ZLinkHandlerActivator handlers() {
        SpotTransportAddressResolver resolver =
                spotId ->
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        new SpotTransportAddress(
                                                "play.route",
                                                RoutingId.from("play-node"),
                                                spotId,
                                                1L,
                                                ZLinkSpotKind.USER)));
        return handlers(resolver);
    }

    private static ZLinkHandlerActivator handlers(SpotTransportAddressResolver resolver) {
        return ZLinkHandlerActivator.services().add(SpotTransportAddressResolver.class, resolver);
    }

    static ZLinkChannelRuntime spotRequestRuntime(
            String channel,
            SpotTransportAddressResolver resolver,
            Message reply,
            LongSupplier nanoTime) {
        var options = new DefaultZLinkFrameworkOptions();
        var backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestReplyParts = List.of(reply);
        var runtime =
                new ZLinkChannelRuntime(
                        backend,
                        backend.createContext(),
                        true,
                        null,
                        null,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(resolver),
                        null,
                        ZLinkTestAdmissionFactory.create(),
                        nanoTime,
                        null,
                        null);
        runtime.registerSpotRouterNode(channel, backend.spotNode);
        return runtime;
    }

    private static ZLinkChannelDispatchRegistry dispatchRegistry(ZLinkChannelRuntime runtime)
            throws ReflectiveOperationException {
        return runtime.dispatchRegistry;
    }

    @Test
    void closeWaitsForAcceptedChannelHandlerTerminal() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers());
        var registry = dispatchRegistry(runtime);
        registry.registerClientServer(
                "orders",
                Map.of(),
                Map.of(
                        "Request",
                        new ChannelRequestHandlerRegistration(
                                PendingCloseRequestHandler.class,
                                String.class,
                                String.class,
                                "Request",
                                java.util.List.of())));
        closeHandlerEntered = new CompletableFuture<>();
        closeHandlerTerminal = new CompletableFuture<>();
        AtomicInteger replies = new AtomicInteger();
        CompletableFuture<String> reply = new CompletableFuture<>();
        ZLinkDispatchErrorReporter errors =
                new ZLinkDispatchErrorReporter(
                        options.registration().dispatchOptions(), handlers(), Runnable::run);
        ZLinkChannelMessageDispatcher dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        new ZLinkChannelHandlerInvoker(
                                new ZLinkStringMessageSerializer(),
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                Runnable::run,
                                List.of()),
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());
        dispatcher.dispatchClientServerRaw(
                "orders",
                ZLinkTestReceived.fromBackend(
                        new ZLinkBackendReceived(
                                ZLinkBackendRequestResult.OK,
                                Optional.of(RoutingId.from("client")),
                                Optional.empty(),
                                Optional.of(7L),
                                ZLinkChannelEnvelope.encodeRecord(
                                        ZLinkChannelEnvelope.create(
                                                ZLinkChannelEnvelope.KIND_REQUEST,
                                                "orders",
                                                "Request",
                                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                                null,
                                                Map.of(),
                                                null),
                                        Message.from("first")),
                                parts -> {
                                    replies.incrementAndGet();
                                    reply.complete(
                                            java.nio.charset.StandardCharsets.UTF_8
                                                    .decode(
                                                            ZLinkChannelEnvelope.decodeRecord(
                                                                            parts, false)
                                                                    .payload())
                                                    .toString());
                                },
                                () -> {})),
                null);
        closeHandlerEntered.get(2, TimeUnit.SECONDS);

        CompletableFuture<Void> closing = CompletableFuture.runAsync(runtime::close);
        try {
            assertThrows(
                    java.util.concurrent.TimeoutException.class,
                    () -> closing.get(1, TimeUnit.SECONDS));
            assertEquals(0, replies.get());
        } finally {
            closeHandlerTerminal.complete("done");
        }
        assertEquals("done", reply.get(2, TimeUnit.SECONDS));
        closing.get(2, TimeUnit.SECONDS);
        assertEquals(1, replies.get());
        closeHandlerEntered = null;
        closeHandlerTerminal = null;
    }

    @Test
    void channelCloseDeadlineStillClosesOwnedContext() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers());
        var registry = dispatchRegistry(runtime);
        registry.registerClientServer("orders", Map.of(), Map.of());
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        registry.enqueueChannel(
                registry.clientServerQueue("orders"),
                () -> {
                    entered.complete(null);
                    return release;
                },
                null);
        entered.get(2, TimeUnit.SECONDS);

        try {
            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    runtime.closeAsync(
                                                    System.nanoTime()
                                                            + TimeUnit.MILLISECONDS.toNanos(150))
                                            .toCompletableFuture()
                                            .get(2, TimeUnit.SECONDS));
            assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
            assertEquals(1, backend.context.closeCount.get());
        } finally {
            release.complete(null);
        }
        registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    @Test
    void onlyClassicFanoutTimeoutReachesSocketFactory() {
        Duration publisherTimeout = Duration.ofMillis(625);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("client").client();
        options.addFanoutChannel("fanout")
                .setSendTimeout(publisherTimeout)
                .enablePublisher("inproc://configured-timeout");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            assertEquals(1, backend.dealerCreations);
            assertEquals(List.of(publisherTimeout), backend.publisherSendTimeouts);
        }
    }

    @Test
    void exactMessageContextsExposeTheirContractFields() {
        Map<String, String> metadata = Map.of("tenant", "blue");
        var request =
                new DefaultRequestContext(
                        "profile", "ProfileRequest", "application/json", metadata);
        assertEquals(Optional.empty(), request.meshName());
        assertEquals(Optional.of("profile"), request.channelName());
        assertEquals("ProfileRequest", request.packetName());
        assertEquals(Optional.of("application/json"), request.contentType());
        assertEquals(metadata, request.metadata());
        assertEquals(Optional.empty(), request.correlationId());

        var publish =
                new DefaultPublishContext(
                        "events",
                        "ProfileChanged",
                        "profile.changed",
                        "application/json",
                        metadata);
        assertEquals("profile.changed", publish.topic());
        assertEquals(Optional.empty(), publish.source());

        RoutingId sourceNodeRid = RoutingId.from("source-node");
        var route =
                new DefaultRouteRequestContext(
                        "mesh", "ProfileRequest", sourceNodeRid, "application/json", metadata);
        assertEquals(sourceNodeRid, route.sourceNodeRid());
    }

    @Test
    void copiedTransportPartsPreserveTheCallerPayloadForFallback() {
        try (Message payload = Message.from("payload");
                var retained = ZLinkFrameworkMultipartView.owned(payload)) {
            List<Message> copied =
                    ZLinkChannelCallRuntime.envelopeParts(
                            ZLinkChannelEnvelope.KIND_COMMAND,
                            "work",
                            Optional.of("Packet"),
                            retained,
                            ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE,
                            Map.of());
            try {
                assertEquals("payload", payload.toUtf8String());
                assertEquals("payload", copied.get(1).toUtf8String());
            } finally {
                ZLinkFrameworkMultipartView.closeAll(copied);
            }
        }
    }

    @Test
    void channelRequestWithoutAnEgressRouteIsNotFound() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var call = runtime.requestToChannel("missing", new TestRequest("missing"));
            ZLinkFrameworkException failure =
                    assertSubmitFailure(
                            ZLinkFrameworkException.class, () -> call.submit(TestReply.class));

            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failure.kind());
        }
    }

    @Test
    void channelSendUsesExplicitDeclaredTypeForCodecAndPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("typed").client().connect("inproc://typed");
        ZLinkCodecRegistration codecs = options.registration().codecs();
        codecs.addSerializer(
                "application/x-broad",
                new OutboundMarkerSerializer("BROAD"),
                type -> type == BaseOutbound.class || type == DerivedOutbound.class);
        codecs.addSerializer(
                "application/x-base",
                new OutboundMarkerSerializer("BASE"),
                BaseOutbound.class::equals);
        ZLinkMessageSerializer serializer =
                codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        serializer,
                        handlers(),
                        ZLinkTestAdmissionFactory.create())) {
            runtime.sendToChannel(
                            "typed", ZLinkMessage.of(new DerivedOutbound(), BaseOutbound.class))
                    .submit()
                    .toCompletableFuture()
                    .join();

            assertEquals(1, backend.dealer.lastSendParts.size());
            var record = ZLinkChannelEnvelope.decodeRecord(backend.dealer.lastSendParts, false);
            var header = record.header();
            assertEquals("BaseOutbound", header.messageName());
            assertEquals(
                    "BASE",
                    java.nio.charset.StandardCharsets.UTF_8.decode(record.payload()).toString());
            assertEquals("application/x-base", header.contentType());
        }
    }

    @Test
    void serverOnlyClientServerRequestIsNotConfigured() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("api").server();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            // A registered ClientServer Channel that lacks the Client role is a
            // missing-role configuration (spec 32-framework-error-model
            // NotConfigured = "required role isn't registered"; 09-client-server
            // -channel: a Server can't start an outbound business call), not a
            // missing target (NotFound).
            var call = runtime.requestToChannel("api", new TestRequest("server-only"));
            ZLinkFrameworkException failure =
                    assertSubmitFailure(
                            ZLinkFrameworkException.class, () -> call.submit(TestReply.class));

            assertEquals(ZLinkFrameworkErrorKind.NOT_CONFIGURED, failure.kind());
        }
    }

    @Test
    void serverOnlyClientServerSendIsNotConfigured() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("api").server();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var call = runtime.sendToChannel("api", new TestRequest("server-only"));
            ZLinkFrameworkException failure =
                    assertSubmitFailure(ZLinkFrameworkException.class, () -> call.submit());

            assertEquals(ZLinkFrameworkErrorKind.NOT_CONFIGURED, failure.kind());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void meshSubmissionUnexpectedFailureContract(boolean nodeDirect, boolean asynchronous) {
        RuntimeException original = new RuntimeException("submission failed");
        Throwable failure = meshSubmissionFailure(nodeDirect, asynchronous, original);
        ZLinkFrameworkException framework =
                assertInstanceOf(ZLinkFrameworkException.class, failure);
        assertEquals(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, framework.kind());
        assertSame(original, framework.getCause());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void meshSubmissionKnownFailureContract(boolean nodeDirect, boolean asynchronous) {
        List<RuntimeException> known = new ArrayList<>();
        for (var kind : ZLinkFrameworkErrorKind.values()) {
            known.add(new ZLinkFrameworkException(kind, "typed failure"));
        }
        known.add(new ZlinkConfigException(ConfigResult.INVALID_ARGUMENT));
        known.add(new ZLinkConfigurationException("missing configuration"));
        known.add(new CancellationException("cancelled"));
        known.add(new IllegalArgumentException("invalid argument"));
        known.add(new NullPointerException("missing argument"));
        known.add(new IllegalStateException("invalid state"));
        known.add(new UnsupportedOperationException("unsupported operation"));
        for (RuntimeException original : known) {
            assertSame(original, meshSubmissionFailure(nodeDirect, asynchronous, original));
        }
        var submit = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED, 2);
        var submitFailure =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        meshSubmissionFailure(nodeDirect, asynchronous, submit));
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, submitFailure.kind());
        assertSame(submit, submitFailure.getCause());
        for (var result : RequestResult.values()) {
            if (result == RequestResult.OK) continue;
            var original = new ZlinkRequestException(result);
            var failure =
                    assertInstanceOf(
                            ZLinkFrameworkException.class,
                            meshSubmissionFailure(nodeDirect, asynchronous, original));
            assertEquals(
                    switch (result) {
                        case TIMED_OUT -> ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED;
                        case NOT_FOUND -> ZLinkFrameworkErrorKind.NOT_FOUND;
                        case TERMINATED -> ZLinkFrameworkErrorKind.SHUTTING_DOWN;
                        case PROTOCOL_ERROR -> ZLinkFrameworkErrorKind.PROTOCOL_ERROR;
                        case REJECTED -> ZLinkFrameworkErrorKind.REJECTED;
                        case CONFLICT, BUSY, NOT_CONNECTED, BACKPRESSURED ->
                                ZLinkFrameworkErrorKind.UNAVAILABLE;
                        case INVALID_ARGUMENT, INVALID_STATE ->
                                ZLinkFrameworkErrorKind.INVALID_OPERATION;
                        case OK, INTERNAL_ERROR, NOT_SUPPORTED ->
                                ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
                    },
                    failure.kind(),
                    result.name());
            assertSame(original, failure.getCause());
        }
        TimeoutException timeout = new TimeoutException("request timed out");
        ZLinkFrameworkException deadline =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        meshSubmissionFailure(
                                nodeDirect, asynchronous, new CompletionException(timeout)));
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, deadline.kind());
        assertSame(timeout, deadline.getCause());
    }

    private Throwable meshSubmissionFailure(
            boolean nodeDirect, boolean asynchronous, RuntimeException original) {
        var options = new DefaultZLinkFrameworkOptions();
        var backend = new FakeChannelBackendAdapter();
        backend.spotNode.submissionFailure = original;
        backend.spotNode.asynchronousSubmissionFailure = asynchronous;
        try (var runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play", backend.spotNode);
            var call =
                    nodeDirect
                            ? runtime.requestToNode(
                                    "play", RoutingId.from("target"), new TestRequest("hello"))
                            : runtime.requestToChannel("play", new TestRequest("hello"));
            var submitted = call.submit(TestReply.class).toCompletableFuture();
            assertThrows(RuntimeException.class, submitted::join);
            Throwable failure = submitted.handle((reply, error) -> error).join();
            assertEquals(1, backend.spotNode.requestAttempts);
            return failure instanceof CompletionException ? failure.getCause() : failure;
        }
    }

    @Test
    void meshChannelRequestTerminatesOnBackendNotConnectedWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.requestFailuresRemaining = 1;
        backend.spotNode.requestFailureResult = SubmitResult.NOT_CONNECTED;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play", backend.spotNode);

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToChannel("play", new TestRequest("hello"))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            ZLinkFrameworkException framework =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, framework.kind());
            ZlinkSubmitException terminal =
                    assertInstanceOf(ZlinkSubmitException.class, framework.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, terminal.getResult());
            assertEquals(1, backend.spotNode.requestAttempts);
            assertEquals(
                    0,
                    backend.spotNode.channelClassifications,
                    "channel submission must not preflight the selector before actual selection");
        }
    }

    @Test
    void meshChannelRequestReturnsTargetNotFoundBeforeTheRequestTimeout() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(2));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.channelTargetClassification =
                Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play", backend.spotNode);

            ExecutionException error =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () ->
                                    runtime.requestToChannel("play", new TestRequest("no-target"))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .get(1, TimeUnit.SECONDS));

            assertEquals(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    ((ZLinkFrameworkException) error.getCause()).kind());
            assertEquals(0, backend.spotNode.requestAttempts);
            assertEquals(0, backend.spotNode.channelClassifications);
        }
    }

    @Test
    void clientBuilderConnectsEveryConfiguredEndpoint() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("work")
                .client()
                .connect("inproc://first")
                .connect("inproc://second");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();

        try (ZLinkChannelRuntime ignored =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            assertEquals(List.of("inproc://first", "inproc://second"), backend.dealer.connected);
        }
    }

    @Test
    void methodArgumentsBindMessageAndContextOnly() throws Exception {
        FakeRequestContext context = new FakeRequestContext();
        Method method =
                ContextHandler.class.getMethod("handle", String.class, ZLinkMessageContext.class);

        Object[] arguments =
                systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker.prepareChannel(
                                ContextHandler.class,
                                method,
                                String.class,
                                ZLinkMessageContext.class,
                                java.util.List.of())
                        .arguments("hello", context);

        assertSame("hello", arguments[0]);
        assertSame(context, arguments[1]);
        assertEquals(2, arguments.length);
    }

    @Test
    void routeBridgeAsyncRequestCompletesFromCanonicalBackendTerminal() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from(
                                "{\"ok\":true,\"response\":{\"value\":\"reply\"}}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"ok\":true,\"response\":{\"value\":\"reply\"}}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertFalse(backend.bridge.nativeCallbackInvoked);
        }
    }

    @Test
    void routeClientSpotRequestUsesRouteBridge() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from(
                                "{\"ok\":true,\"response\":{\"value\":\"reply\"}}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);

            TestReply reply =
                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                            .timeout(Duration.ofMillis(300))
                            .submit(TestReply.class)
                            .toCompletableFuture()
                            .join();

            assertEquals("reply", reply.value());
            assertEquals("play.route", backend.bridge.lastChannelName);
            assertEquals(RoutingId.from("play-node"), backend.bridge.lastTargetNodeRid);
            assertEquals("room-spot", backend.bridge.lastTargetSpotId);
            assertEquals(
                    "TestRequest",
                    ZLinkChannelEnvelope.decodeHeader(backend.bridge.lastParts.get(0), false)
                            .messageName());
        }
    }

    @Test
    void routeClientSpotSendUsesRouteBridge() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);

            runtime.sendToSpot("room-spot", new TestRequest("hello"))
                    .submit()
                    .toCompletableFuture()
                    .join();

            assertEquals("play.route", backend.bridge.lastChannelName);
            assertEquals(RoutingId.from("play-node"), backend.bridge.lastTargetNodeRid);
            assertEquals("room-spot", backend.bridge.lastTargetSpotId);
            assertEquals(
                    "TestRequest",
                    ZLinkChannelEnvelope.decodeHeader(backend.bridge.lastParts.get(0), false)
                            .messageName());
        }
    }

    @Test
    void routedSpotSendWaitsBeyondDefaultRequestTimeoutForAdmission() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(30));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.pendingSend = new CompletableFuture<>();
        CountDownLatch submitted = new CountDownLatch(1);
        backend.bridge.onSend = submitted::countDown;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            CompletableFuture<Void> send =
                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                            .submit()
                            .toCompletableFuture();
            assertTrue(submitted.await(1, TimeUnit.SECONDS));
            try {
                assertThrows(TimeoutException.class, () -> send.get(200, TimeUnit.MILLISECONDS));
            } finally {
                backend.bridge.pendingSend.complete(null);
            }
            send.get(1, TimeUnit.SECONDS);
            assertTrue(backend.bridge.lastAttemptParts.stream().allMatch(Message::empty));
        }
    }

    @Test
    void routedSpotPendingSendCompletesUnavailableWhenRouteDisappears() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(1));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.pendingSend = new CompletableFuture<>();
        CountDownLatch submitted = new CountDownLatch(1);
        backend.bridge.onSend = submitted::countDown;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            CompletableFuture<Void> send =
                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                            .submit()
                            .toCompletableFuture();
            assertTrue(submitted.await(1, TimeUnit.SECONDS));
            backend.bridge.pendingSend.completeExceptionally(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
            ExecutionException completion =
                    assertThrows(ExecutionException.class, () -> send.get(1, TimeUnit.SECONDS));
            ZLinkFrameworkException failure =
                    assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind());
            assertTrue(backend.bridge.lastAttemptParts.stream().allMatch(Message::empty));
        }
    }

    @Test
    void routedSpotPendingSendCompletesShuttingDownWhenRuntimeCloses() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(1));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.pendingSend = new CompletableFuture<>();
        CountDownLatch submitted = new CountDownLatch(1);
        backend.bridge.onSend = submitted::countDown;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            CompletableFuture<Void> send =
                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                            .submit()
                            .toCompletableFuture();
            assertTrue(submitted.await(1, TimeUnit.SECONDS));
            runtime.beginClose();
            ExecutionException completion =
                    assertThrows(ExecutionException.class, () -> send.get(1, TimeUnit.SECONDS));
            ZLinkFrameworkException failure =
                    assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failure.kind());
            backend.bridge.pendingSend.complete(null);
            assertTrue(backend.bridge.lastAttemptParts.stream().allMatch(Message::empty));
        }
    }

    @Test
    void routedSpotRequestStillHonorsTimeout() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(30));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.completeRequests = false;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                            .submit(TestReply.class)
                            .toCompletableFuture();
            ExecutionException completion =
                    assertThrows(ExecutionException.class, () -> request.get(1, TimeUnit.SECONDS));
            ZLinkFrameworkException failure =
                    assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failure.kind());
        }
    }

    @Test
    void routedSpotSendRegistersLifecycleBeforeFirstAttemptAndClosesPayloads() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(1));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.acceptSends = false;
        try (ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backend,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                handlers());
                Message payload = Message.from("payload")) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            backend.bridge.onSend = runtime::beginClose;

            CompletableFuture<Void> send =
                    runtime.sendToSpotViaRouterChannel(
                                    "play.route",
                                    RoutingId.from("play-node"),
                                    "room-spot",
                                    0L,
                                    0L,
                                    List.of(payload))
                            .toCompletableFuture();

            CompletionException completion = assertThrows(CompletionException.class, send::join);
            ZLinkFrameworkException failure =
                    assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failure.kind());
            assertEquals("channel runtime is closed", failure.getMessage());
            assertEquals(1, backend.bridge.sendAttempts);
            assertTrue(backend.bridge.lastAttemptParts.stream().allMatch(Message::empty));
        }
    }

    @Test
    void routeReceiveLoopSkipsRouterProbeFrame() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);

            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("route-a-peer")),
                            Optional.empty(),
                            Optional.empty(),
                            List.of(Message.from(new byte[0]))));

            Thread.sleep(50);
            assertEquals(0, backend.router.replyCount);
            assertFalse(backend.bridge.routerReceivedInvoked);
        }
    }

    @Test
    void routeMeshDoesNotApplyClientServerMessageSizeOption() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();

        try (ZLinkChannelRuntime ignored =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            assertEquals(0, backend.router.maxMessageSize());
            assertEquals(100, backend.router.peerWeight);
        }
    }

    @Test
    void channelRequestTerminatesOnBackendNotConnectedWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        options.addClientServerChannel("profile").client().connect("inproc://profile");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.dealer.requestFailuresRemaining = 1;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToChannel("profile", new TestRequest("hello"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            ZLinkFrameworkException framework =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, framework.kind());
            ZlinkSubmitException terminal =
                    assertInstanceOf(ZlinkSubmitException.class, framework.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, terminal.getResult());
            assertEquals(1, backend.dealer.requestAttempts);
        }
    }

    @Test
    void routeRequestTerminatesOnBackendNotConnectedWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route")
                .enableClient("inproc://play-peer");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.router.requestFailuresRemaining = 1;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToNode(
                                                    "play.route",
                                                    RoutingId.from("play-node"),
                                                    new TestRequest("hello"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            ZLinkFrameworkException framework =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, framework.kind());
            ZlinkSubmitException terminal =
                    assertInstanceOf(ZlinkSubmitException.class, framework.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, terminal.getResult());
            assertEquals(1, backend.router.requestAttempts);
        }
    }

    @Test
    void publicRequestsRecordNodeChannelSpotAndInstanceSpotMetrics() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        options.addClientServerChannel("profile").client().connect("inproc://profile");
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route")
                .enableClient("inproc://play-peer");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.dealer.requestFailuresRemaining = 1;
        backend.router.requestFailuresRemaining = 1;
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from(
                                "{\"ok\":true,\"response\":{\"value\":\"reply\"}}".getBytes()));

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install();
                ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backend,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                handlers())) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            runtime.registerRequestSourceMeshOwner(() -> backend.spotNode);
            runtime.registerInstanceSpotCallRuntime(
                    new ZLinkInstanceSpotCallRuntime() {
                        @Override
                        public String metricMeshName(String requestedMesh, String callerMesh) {
                            return "placement".equals(requestedMesh) ? requestedMesh : callerMesh;
                        }

                        @Override
                        public long activationDeadline(String meshName) {
                            return System.currentTimeMillis()
                                    + options.registration().defaultRequestTimeout().toMillis();
                        }

                        @Override
                        public CompletionStage<Void> send(
                                String spotId,
                                String stableType,
                                String meshName,
                                ZLinkFrameworkMultipartView payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                long activationDeadline,
                                SpotTransportAddress readyRoute) {
                            throw new AssertionError("ready route must not activate");
                        }

                        @Override
                        public <T> CompletionStage<T> request(
                                String spotId,
                                String stableType,
                                String meshName,
                                Message payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                ZLinkServiceOperationRegistry operationOwner,
                                ZLinkServiceOperationRegistry.Operation<T> operation,
                                java.util.function.Function<List<Message>, T> replyDecoder,
                                SpotTransportAddress readyRoute,
                                SpotTransportAddressResolver resolver,
                                CompletableFuture<Void> requestAdmission) {
                            if (requestAdmission != null) requestAdmission.complete(null);
                            return CompletableFuture.completedFuture(
                                    replyDecoder.apply(backend.bridge.requestReplyParts));
                        }
                    });

            assertThrows(
                    CompletionException.class,
                    () ->
                            runtime.requestToChannel("profile", new TestRequest("channel"))
                                    .submit(TestReply.class)
                                    .toCompletableFuture()
                                    .join());
            assertThrows(
                    CompletionException.class,
                    () ->
                            runtime.requestToNode(
                                            "play.route",
                                            RoutingId.from("play-node"),
                                            new TestRequest("node"))
                                    .submit(TestReply.class)
                                    .toCompletableFuture()
                                    .join());
            assertSubmitFailure(
                    ZLinkConfigurationException.class,
                    () ->
                            runtime.requestToChannel("not-registered", new TestRequest("invalid"))
                                    .submit(TestReply.class));
            runtime.requestToSpot("room-spot", new TestRequest("spot"))
                    .submit(TestReply.class)
                    .toCompletableFuture()
                    .join();
            backend.bridge.requestReplyParts =
                    List.of(
                            Message.from(
                                    "{\"ok\":true,\"response\":{\"value\":\"reply\"}}".getBytes()));
            runtime.requestToSpot("room-instance", new TestRequest("instance"))
                    .instanceSpot("room")
                    .inMesh("placement")
                    .submit(TestReply.class)
                    .toCompletableFuture()
                    .join();

            awaitCondition(
                    () ->
                            metrics.durationCount("profile", "channel", "failed") == 1L
                                    && metrics.durationCount("fake-node", "node", "failed") == 1L
                                    && metrics.durationCount("fake-node", "spot", "completed") == 1L
                                    && metrics.durationCount(
                                                    "placement", "instance_spot", "completed")
                                            == 1L);
            assertEquals(0L, metrics.inflight("profile", "channel"));
            assertEquals(1L, metrics.durationCount("profile", "channel", "failed"));
            assertEquals(0L, metrics.durationCount("not-registered", "channel", "failed"));
            assertEquals(0L, metrics.inflight("fake-node", "node"));
            assertEquals(1L, metrics.durationCount("fake-node", "node", "failed"));
            assertEquals(0L, metrics.inflight("fake-node", "spot"));
            assertEquals(1L, metrics.durationCount("fake-node", "spot", "completed"));
            assertEquals(0L, metrics.inflight("placement", "instance_spot"));
            assertEquals(1L, metrics.durationCount("placement", "instance_spot", "completed"));
        }
    }

    @Test
    void cancelledSpotRequestCompletesMetricsBeforeResolverTerminal() throws Exception {
        CompletableFuture<Optional<SpotTransportAddress>> resolution = new CompletableFuture<>();
        SpotTransportAddressResolver resolver = ignored -> resolution;
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install();
                ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backend,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                handlers(resolver))) {
            runtime.registerRequestSourceMeshOwner(() -> backend.spotNode);
            CompletableFuture<TestReply> result =
                    runtime.requestToSpot("pending", new TestRequest("request"))
                            .submit(TestReply.class)
                            .toCompletableFuture();

            assertEquals(1L, metrics.inflight("fake-node", "spot"));
            assertTrue(result.cancel(false));
            assertEquals(0L, metrics.inflight("fake-node", "spot"));
            assertEquals(1L, metrics.durationCount("fake-node", "spot", "cancelled"));

            resolution.complete(Optional.empty());
            assertEquals(0L, metrics.inflight("fake-node", "spot"));
            assertEquals(1L, metrics.durationCount("fake-node", "spot", "cancelled"));
        }
    }

    @Test
    void meshNodeAndChannelCallsEncodeImmutableApplicationMetadata() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(),
                        ZLinkTestAdmissionFactory.create())) {
            runtime.registerSpotRouterNode("mesh", backend.spotNode);
            runtime.registerSpotRouterNode("play", backend.spotNode);

            runtime.sendToNode("mesh", RoutingId.from("peer"), new TestRequest("node"))
                    .metadata("trace-id", "node")
                    .submit();
            backend.spotNode.metadataObserved.orTimeout(1, TimeUnit.SECONDS).join();
            assertEquals(
                    Map.of("trace-id", "node"),
                    ZLinkApplicationMetadata.values(backend.spotNode.lastMetadata));

            Map<String, String> source = new LinkedHashMap<>(Map.of("tenant", "blue"));
            TestReply reply =
                    runtime.requestToChannel("play", new TestRequest("channel"))
                            .metadata(source)
                            .metadata("tenant", "green")
                            .submit(TestReply.class)
                            .toCompletableFuture()
                            .join();
            source.put("tenant", "mutated");

            assertEquals("reply", reply.value());
            assertEquals(Map.of("tenant", "green"), backend.spotNode.lastChannelMetadata);
        }
    }

    @Test
    void immutableMeshNodeSendOptionsShareTheSingleUseTerminal() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(),
                        ZLinkTestAdmissionFactory.create())) {
            runtime.registerSpotRouterNode("mesh", backend.spotNode);

            var base = runtime.sendToNode("mesh", RoutingId.from("peer"), new TestRequest("once"));
            var configured = base.metadata("trace-id", "once");
            configured.submit().toCompletableFuture().join();

            CompletionException duplicate =
                    assertThrows(
                            CompletionException.class,
                            () -> base.submit().toCompletableFuture().join());
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    ((ZLinkFrameworkException) duplicate.getCause()).kind());
        }
    }

    @Test
    void localNodeSendTerminatesBackpressureWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.localNodeStatuses.add(1);
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(),
                        ZLinkTestAdmissionFactory.create())) {
            runtime.registerSpotRouterNode("mesh", backend.spotNode);

            var result =
                    runtime.sendToNode(
                                    "mesh", RoutingId.from("owner-node"), new TestRequest("local"))
                            .submit()
                            .toCompletableFuture();

            assertTrue(result.isDone());
            assertEquals(3, OneWayTestStatus.status(result));
            assertEquals(1, backend.spotNode.localNodeAttempts);
            backend.spotNode.signalLocalNodeReady();
            assertEquals(1, backend.spotNode.localNodeAttempts);
        }
    }

    @Test
    void spotRouterNodeRequestTerminatesOnBackendNotConnectedWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestFailuresRemaining = 1;
        backend.spotNode.entrySpot.requestFailureResult = SubmitResult.NOT_CONNECTED;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            ZlinkSubmitException terminal =
                    assertInstanceOf(ZlinkSubmitException.class, failure.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, terminal.getResult());
            assertEquals(1, backend.spotNode.entrySpot.requestAttempts);
            assertEquals(SendFlags.NONE, backend.spotNode.entrySpot.lastRequestFlags);
            assertEquals(1L, backend.spotNode.entrySpot.lastSpotGeneration);
        }
    }

    @Test
    void spotRouterNodeCallsInstallTheResolvedAuthorityBeforeSubmit() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestReplyParts =
                List.of(Message.from("{\"value\":\"reply\"}".getBytes()));
        RoutingId owner = RoutingId.from("play-node");
        SpotTransportAddressResolver resolver =
                spotId ->
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        new SpotTransportAddress(
                                                "play.route",
                                                owner,
                                                spotId,
                                                17L,
                                                23L,
                                                29L,
                                                31L,
                                                ZLinkSpotKind.USER)));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(resolver))) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            runtime.sendToSpot("room-spot", new TestRequest("send"))
                    .submit()
                    .toCompletableFuture()
                    .join();
            runtime.requestToSpot("room-spot", new TestRequest("request"))
                    .submit(TestReply.class)
                    .toCompletableFuture()
                    .join();

            assertEquals(2, backend.spotNode.entrySpot.authorityRemembers);
            assertEquals(owner, backend.spotNode.entrySpot.authorityNodeRid);
            assertEquals("room-spot", backend.spotNode.entrySpot.authoritySpotId);
            assertEquals(17L, backend.spotNode.entrySpot.authoritySpotGeneration);
            assertEquals(29L, backend.spotNode.entrySpot.authorityOwnerGeneration);
            assertEquals(31L, backend.spotNode.entrySpot.authorityOwnerLeaseGeneration);
            assertEquals(1, backend.spotNode.entrySpot.sendAttempts);
            assertEquals(1, backend.spotNode.entrySpot.requestAttempts);
        }
    }

    @Test
    void spotRouterNodeRequestCompletesUnavailableOnTransportNotConnectedReply() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestResults.add(ZLinkBackendRequestResult.NOT_CONNECTED);
        backend.spotNode.entrySpot.requestReplyParts =
                List.of(Message.from("{\"value\":\"reply\"}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            var failure =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            var frameworkError =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkError.kind());
            assertEquals(1, backend.spotNode.entrySpot.requestAttempts);
        }
    }

    @Test
    void spotRouterNodeSendCompletesUnavailableWithoutFrameworkRetry() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.sendFailuresRemaining = 1;
        backend.spotNode.entrySpot.sendFailureResult = SubmitResult.NOT_CONNECTED;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                                            .submit()
                                            .toCompletableFuture()
                                            .join());

            ZLinkFrameworkException terminal =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, terminal.kind());
            assertEquals(1, backend.spotNode.entrySpot.sendAttempts);
            assertEquals(SendFlags.NONE, backend.spotNode.entrySpot.lastSendFlags);
            assertEquals(1L, backend.spotNode.entrySpot.lastSpotGeneration);
        }
    }

    @Test
    void spotRouterNodeRequestFailsOnBackendRequestResultWithoutTreatingEmptyReplyAsSuccess() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestResult = ZLinkBackendRequestResult.NOT_FOUND;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            CompletionException error =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
            assertTrue(error.getCause().getMessage().contains("NOT_FOUND"));
            assertEquals(1L, backend.spotNode.entrySpot.lastSpotGeneration);
        }
    }

    @Test
    void staleSpotReplyEndsTheRequestWithoutResolvingOrSubmittingAgain() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.requestResults.add(ZLinkBackendRequestResult.NOT_FOUND);
        backend.spotNode.entrySpot.requestResults.add(ZLinkBackendRequestResult.OK);
        AtomicInteger resolves = new AtomicInteger();
        AtomicInteger invalidations = new AtomicInteger();
        SpotTransportAddressResolver resolver =
                new SpotTransportAddressResolver() {
                    @Override
                    public CompletionStage<Optional<SpotTransportAddress>> resolve(String spotId) {
                        long generation = resolves.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                Optional.of(
                                        new SpotTransportAddress(
                                                "play.route",
                                                RoutingId.from("play-node"),
                                                spotId,
                                                generation,
                                                ZLinkSpotKind.USER)));
                    }

                    @Override
                    public void invalidate(String spotId) {
                        invalidations.incrementAndGet();
                    }
                };
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(resolver))) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);

            CompletionException failure =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToSpot("room-spot", new TestRequest("stale"))
                                            .timeout(Duration.ofMillis(300))
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            ZLinkFrameworkException terminal =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, terminal.kind());
            assertEquals(1, resolves.get());
            assertEquals(1, invalidations.get());
            assertEquals(1L, backend.spotNode.entrySpot.lastSpotGeneration);
            assertEquals(1, backend.spotNode.entrySpot.requestResults.size());
        }
    }

    @Test
    void instanceSpotIntentDelegatesUnavailableAuthorityToCoordinator() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        AtomicInteger sendActivationAttempts = new AtomicInteger();
        AtomicInteger activationAttempts = new AtomicInteger();
        SpotTransportAddressResolver resolver =
                spotId ->
                        CompletableFuture.failedFuture(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "ready owner lease expired"));
        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install();
                ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backend,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                handlers(resolver))) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);
            runtime.registerRequestSourceMeshOwner(() -> backend.spotNode);
            runtime.registerInstanceSpotCallRuntime(
                    new ZLinkInstanceSpotCallRuntime() {
                        @Override
                        public String metricMeshName(String requestedMesh, String callerMesh) {
                            return "play.route".equals(requestedMesh) ? requestedMesh : callerMesh;
                        }

                        @Override
                        public long activationDeadline(String meshName) {
                            return System.currentTimeMillis()
                                    + options.registration().defaultRequestTimeout().toMillis();
                        }

                        @Override
                        public CompletionStage<Void> send(
                                String spotId,
                                String stableType,
                                String meshName,
                                ZLinkFrameworkMultipartView payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                long activationDeadline,
                                SpotTransportAddress readyRoute) {
                            sendActivationAttempts.incrementAndGet();
                            return CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "repository did not release Ready authority"));
                        }

                        @Override
                        public <T> CompletionStage<T> request(
                                String spotId,
                                String stableType,
                                String meshName,
                                Message payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                ZLinkServiceOperationRegistry operationOwner,
                                ZLinkServiceOperationRegistry.Operation<T> operation,
                                java.util.function.Function<List<Message>, T> replyDecoder,
                                SpotTransportAddress readyRoute,
                                SpotTransportAddressResolver resolver,
                                CompletableFuture<Void> requestAdmission) {
                            if (requestAdmission != null) requestAdmission.complete(null);
                            activationAttempts.incrementAndGet();
                            return CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "repository did not release Ready authority"));
                        }
                    });

            CompletionException sendFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                                            .instanceSpot("room")
                                            .inMesh("play.route")
                                            .submit()
                                            .toCompletableFuture()
                                            .join());
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.requestToSpot("room-spot", new TestRequest("hello"))
                                            .instanceSpot("room")
                                            .inMesh("play.route")
                                            .submit(TestReply.class)
                                            .toCompletableFuture()
                                            .join());

            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, sendFailure.getCause()).kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(1, sendActivationAttempts.get());
            assertEquals(1, activationAttempts.get());
            assertEquals(0, backend.spotNode.entrySpot.sendAttempts);
            assertEquals(0, backend.spotNode.entrySpot.requestAttempts);
            assertEquals(0L, metrics.inflight("play.route", "instance_spot"));
            assertEquals(1L, metrics.durationCount("play.route", "instance_spot", "failed"));
        }
    }

    @ParameterizedTest
    // 01-execution/01-submit-and-completion.ko.md:193: the NOT_ADMITTED case maps to Rejected.
    @CsvSource({"NOT_CONNECTED, UNAVAILABLE", "NOT_ADMITTED, REJECTED"})
    void instanceSpotSendPreservesTypedAdmissionFailureWithoutColdActivation(
            SubmitResult submitResult, ZLinkFrameworkErrorKind expectedKind) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.spotNode.entrySpot.sendFailuresRemaining = 1;
        backend.spotNode.entrySpot.sendFailureResult = submitResult;
        backend.spotNode.entrySpot.sendFailureErrno = 113;
        AtomicInteger activationAttempts = new AtomicInteger();
        SpotTransportAddressResolver resolver =
                spotId ->
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        new SpotTransportAddress(
                                                "play.route",
                                                RoutingId.from("lost-owner"),
                                                spotId,
                                                17L,
                                                23L,
                                                29L,
                                                31L,
                                                ZLinkSpotKind.INSTANCE)));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers(resolver))) {
            runtime.registerSpotRouterNode("play.route", backend.spotNode);
            runtime.registerInstanceSpotCallRuntime(
                    new ZLinkInstanceSpotCallRuntime() {
                        @Override
                        public long activationDeadline(String meshName) {
                            return System.currentTimeMillis()
                                    + options.registration().defaultRequestTimeout().toMillis();
                        }

                        @Override
                        public CompletionStage<Void> send(
                                String spotId,
                                String stableType,
                                String meshName,
                                ZLinkFrameworkMultipartView payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                long activationDeadline,
                                SpotTransportAddress readyRoute) {
                            return resolver.resolve(spotId)
                                    .thenCompose(
                                            address -> {
                                                var route = address.orElseThrow();
                                                return runtime.sendToSpotViaRouterChannel(
                                                        route.routerChannelId(),
                                                        route.targetNodeRid(),
                                                        route.spotId(),
                                                        route.spotGeneration(),
                                                        route.targetNodeGeneration(),
                                                        payload);
                                            });
                        }

                        @Override
                        public <T> CompletionStage<T> request(
                                String spotId,
                                String stableType,
                                String meshName,
                                Message payload,
                                Optional<String> packetName,
                                String contentType,
                                Map<String, String> metadata,
                                ZLinkServiceOperationRegistry operationOwner,
                                ZLinkServiceOperationRegistry.Operation<T> operation,
                                java.util.function.Function<List<Message>, T> replyDecoder,
                                SpotTransportAddress readyRoute,
                                SpotTransportAddressResolver resolver,
                                CompletableFuture<Void> requestAdmission) {
                            if (requestAdmission != null) requestAdmission.complete(null);
                            throw new AssertionError("request activation is not expected");
                        }
                    });

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.sendToSpot("room-spot", new TestRequest("hello"))
                                            .instanceSpot("room")
                                            .inMesh("play.route")
                                            .submit()
                                            .toCompletableFuture()
                                            .join());

            assertEquals(
                    expectedKind,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(1, backend.spotNode.entrySpot.sendAttempts);
            assertEquals(0, activationAttempts.get());
        }
    }

    @Test
    void routeBridgeAsyncRequestCompletesWithoutRouterRequestSequence() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from(
                                "{\"ok\":true,\"response\":{\"value\":\"reply\"}}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"ok\":true,\"response\":{\"value\":\"reply\"}}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertFalse(backend.bridge.routerReceivedInvoked);
            assertEquals(0, backend.router.replyCount);
        }
    }

    @Test
    void routeBridgeAsyncRequestUnwrapsRoutedSpotEnvelopeReply() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from("__zlink.routed_spot.egress.request".getBytes()),
                        Message.from("StateReply".getBytes()),
                        Message.from("{\"spotId\":\"room-spot\",\"value\":\"pong\"}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(
                                    Message.from("StateRequest".getBytes()),
                                    Message.from("{\"op\":\"ping\"}".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"spotId\":\"room-spot\",\"value\":\"pong\"}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertFalse(backend.bridge.routerReceivedInvoked);
            assertEquals(0, backend.router.replyCount);
        }
    }

    @Test
    void routeBridgeNativeCallbackRequestUnwrapsRoutedSpotEnvelopeReply() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from("__zlink.routed_spot.egress.request".getBytes()),
                        Message.from("StateReply".getBytes()),
                        Message.from("{\"spotId\":\"room-spot\",\"value\":\"pong\"}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(
                                    Message.from("StateRequest".getBytes()),
                                    Message.from("{\"op\":\"ping\"}".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"spotId\":\"room-spot\",\"value\":\"pong\"}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void routeBridgeNativeCallbackRequestStripsSpotPacketNameReply() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from("StateReply".getBytes()),
                        Message.from("{\"spotId\":\"room-spot\",\"value\":\"pong\"}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(
                                    Message.from("StateRequest".getBytes()),
                                    Message.from("{\"op\":\"ping\"}".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"spotId\":\"room-spot\",\"value\":\"pong\"}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void routeBridgeAsyncRequestUsesCanonicalBackendReplyRatherThanEcho() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(
                        Message.from("__zlink.routed_spot.egress.request".getBytes()),
                        Message.from("StateReply".getBytes()),
                        Message.from("{\"spotId\":\"room-spot\",\"value\":\"pong\"}".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(
                                    Message.from("StateRequest".getBytes()),
                                    Message.from("{\"op\":\"ping\"}".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"spotId\":\"room-spot\",\"value\":\"pong\"}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void routeBridgeAsyncRequestCompletesFromBackendTerminalAfterRouterEcho() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.completeRequests = false;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(
                                    Message.from("StateRequest".getBytes()),
                                    Message.from("{\"op\":\"ping\"}".getBytes())),
                            Duration.ofMillis(300),
                            null);

            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.of(6L),
                            List.of(
                                    Message.from("__zlink.routed_spot.egress.request".getBytes()),
                                    Message.from("StateRequest".getBytes()))));
            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.of(7L),
                            List.of(
                                    Message.from("__zlink.routed_spot.egress.request".getBytes()),
                                    Message.from("StateReply".getBytes()),
                                    Message.from(
                                            "{\"spotId\":\"room-spot\",\"value\":\"pong\"}"
                                                    .getBytes()))));
            backend.bridge.completePendingRequest(
                    List.of(
                            Message.from("__zlink.routed_spot.egress.request".getBytes()),
                            Message.from("StateReply".getBytes()),
                            Message.from(
                                    "{\"spotId\":\"room-spot\",\"value\":\"pong\"}".getBytes())));

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "{\"spotId\":\"room-spot\",\"value\":\"pong\"}",
                        reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void routeBridgeLateRequestAfterNativeCompletionIsRepliedAsMissingRouteHandler()
            throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null)
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);

            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.of(7L),
                            ZLinkChannelEnvelope.encode(
                                    ZLinkChannelEnvelope.create(
                                            ZLinkChannelEnvelope.KIND_REQUEST,
                                            "play.route",
                                            "StateRequest",
                                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                            null,
                                            Map.of(),
                                            null),
                                    Message.from("{\"op\":\"late\"}"))));
            ZLinkChannelEnvelope.Header reply = backend.router.firstReply.get(1, TimeUnit.SECONDS);
            assertTrue(backend.router.inbound.isEmpty());
            assertEquals(1, backend.router.replyCount);
            assertTrue(reply.isError());
        }
    }

    @Test
    void routeBridgeAsyncRequestCompletesWithoutBridgeFeedback() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                List.of(Message.from("true\nactor-node\nplayer-x\n1\ncmVwbHk=".getBytes()));
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals(
                        "true\nactor-node\nplayer-x\n1\ncmVwbHk=", reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertFalse(backend.bridge.routerReceivedInvoked);
        }
    }

    @Test
    void routeBridgeAsyncRequestFailsOnCanonicalFrameworkErrorReply() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.requestReplyParts =
                ZLinkFrameworkErrorReply.create(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                        "missing route handler");
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);
            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);

            ExecutionException error =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> request.toCompletableFuture().get(1, TimeUnit.SECONDS));
            assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
            assertEquals("missing route handler", error.getCause().getMessage());
            assertFalse(backend.bridge.routerReceivedInvoked);
        }
    }

    @Test
    void routeMeshFrameworkErrorRequestIsDroppedWithoutErrorReply() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.of(7L),
                            ZLinkFrameworkErrorReply.create(
                                    ZLinkFrameworkErrorKind.NOT_FOUND, "missing route handler")));

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (!backend.router.inbound.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            assertTrue(backend.router.inbound.isEmpty());
            Thread.sleep(50);
            assertEquals(0, backend.router.replyCount);
            assertFalse(backend.bridge.routerReceivedInvoked);
        }
    }

    @Test
    void routeBridgeDrainFailureDoesNotStopLaterAsyncTerminalCompletion() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.completeRequests = false;
        backend.bridge.drainFailuresRemaining = 1;
        backend.bridge.firstDrainFailed = new CountDownLatch(1);
        backend.bridge.nextDrainAfterFailure = new CountDownLatch(1);
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);

            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);
            backend.router.readable.release();
            assertTrue(backend.bridge.firstDrainFailed.await(1, TimeUnit.SECONDS));

            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.empty(),
                            List.of(Message.from("{\"ok\":true}".getBytes()))));
            backend.router.readable.release();
            assertTrue(backend.bridge.nextDrainAfterFailure.await(1, TimeUnit.SECONDS));
            backend.bridge.completePendingRequest(
                    List.of(Message.from("{\"ok\":true}".getBytes())));

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals("{\"ok\":true}", reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertEquals(0, backend.bridge.drainFailuresRemaining);
        }
    }

    @Test
    void routeBridgeNoDataDrainDoesNotStopLaterAsyncTerminalCompletion() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        ZLinkLegacyTopology.addRouteMeshChannel(options, "play.route")
                .enableServer("inproc://play-route");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.bridge.completeRequests = false;
        backend.bridge.noDataDrainsRemaining = 1;
        backend.bridge.firstDrainFailed = new CountDownLatch(1);
        backend.bridge.nextDrainAfterFailure = new CountDownLatch(1);
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            runtime.registerSpotRouteBridgeOwner(() -> backend.spotNode);

            var request =
                    runtime.requestToSpotViaRouterChannel(
                            "play.route",
                            RoutingId.from("play-node"),
                            "room-spot",
                            List.of(Message.from("raw-request".getBytes())),
                            Duration.ofMillis(300),
                            null);
            backend.router.readable.release();
            assertTrue(backend.bridge.firstDrainFailed.await(1, TimeUnit.SECONDS));

            backend.router.inbound.add(
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("play-node")),
                            Optional.empty(),
                            Optional.empty(),
                            List.of(Message.from("{\"ok\":true}".getBytes()))));
            backend.router.readable.release();
            assertTrue(backend.bridge.nextDrainAfterFailure.await(1, TimeUnit.SECONDS));
            backend.bridge.completePendingRequest(
                    List.of(Message.from("{\"ok\":true}".getBytes())));

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals(1, reply.size());
                assertEquals("{\"ok\":true}", reply.get(0).toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            assertEquals(0, backend.bridge.noDataDrainsRemaining);
        }
    }

    @Test
    void clientServerRequestCompletesExceptionallyWhenBackendResultIsNotOk() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofMillis(300));
        options.addClientServerChannel("api").client().connect("inproc://api");
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        backend.dealer.requestResult = ZLinkBackendRequestResult.TIMED_OUT;
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var request =
                    runtime.requestToChannel("api", "payload")
                            .timeout(Duration.ofMillis(300))
                            .submit(String.class);

            ExecutionException error =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> request.toCompletableFuture().get(1, TimeUnit.SECONDS));
            ZLinkFrameworkException failure =
                    assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, failure.kind());
        }
    }

    @Test
    void clientServerRuntimeOptionsKeepPublicWeightOutOfCoreAvailability() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var server = options.addClientServerChannel("api").server().listen();
        server.setWeight(0);
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var socket = runtime.clientServerChannel("api").configureServerSocket();

            assertEquals(0, socket.weight());
            assertEquals(100, backend.router.peerWeight());
            socket.weight(10_000);
            assertEquals(10_000, socket.weight());
            assertEquals(100, backend.router.peerWeight());
        }
    }

    @Test
    void processLocalClientServerUsesManagedAdmissionAndDescriptorUpdates() throws Exception {
        String endpoint = "tcp://127.0.0.1:40501";
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").client();
        options.addClientServerChannel("orders").server().setBindHost("127.0.0.1").listen(40501);
        ManagedLocalBackend backend = new ManagedLocalBackend(endpoint, 100);
        ManagedLocalProvider provider = new ManagedLocalProvider(backend);

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        provider,
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            ManagedAdmissionDealer local = null;
            while (local == null && System.nanoTime() < deadline) {
                local =
                        backend.dealers.stream()
                                .filter(dealer -> dealer.admissionRequests == 1)
                                .findFirst()
                                .orElse(null);
                if (local == null) {
                    Thread.sleep(1);
                }
            }
            if (local == null) {
                throw new AssertionError("managed admission did not start");
            }

            assertEquals(List.of(endpoint), local.connected);
            assertEquals(1, local.admissionRequests);
            assertTrue(canSelect(runtime, "orders"));

            local.enqueueUpdate(local.descriptorWith(2, 0, ZLinkFrameworkRuntimeState.SERVING))
                    .get(1, TimeUnit.SECONDS);
            assertFalse(canSelect(runtime, "orders"));

            local.enqueueUpdate(local.descriptorWith(3, 100, ZLinkFrameworkRuntimeState.SERVING))
                    .get(1, TimeUnit.SECONDS);
            assertTrue(canSelect(runtime, "orders"));

            local.enqueueUpdate(local.descriptorWith(4, 100, ZLinkFrameworkRuntimeState.DRAINING))
                    .get(1, TimeUnit.SECONDS);
            assertFalse(canSelect(runtime, "orders"));
        }
    }

    private static boolean canSelect(ZLinkChannelRuntime runtime, String channelName) {
        try {
            assertEquals(
                    "probe",
                    runtime.requestToChannel(channelName, "probe")
                            .timeout(Duration.ofMillis(100))
                            .submit(String.class)
                            .toCompletableFuture()
                            .join());
            return true;
        } catch (CompletionException failure) {
            // Framework API #channel-selection-result: ready but ineligible is Unavailable.
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            return false;
        }
    }

    @Test
    void clientServerRuntimeOptionsReadAndWriteServerMaxMessageSize() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("api").server().listen();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var socket = runtime.clientServerChannel("api").configureServerSocket();

            assertEquals(16_777_216L, socket.maxMessageSize());
            socket.maxMessageSize(2 * 1024 * 1024L);
            assertEquals(2 * 1024 * 1024L, socket.maxMessageSize());
        }
    }

    @Test
    void clientServerRuntimeOptionsRejectNegativeMaxMessageSize() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("api").server().listen();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var socket = runtime.clientServerChannel("api").configureServerSocket();

            Assertions.assertThrows(
                    ZLinkConfigurationException.class, () -> socket.maxMessageSize(-1));
        }
    }

    @Test
    void clientServerRuntimeOptionsRejectInvalidServerWeight() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("api").server().listen();
        FakeChannelBackendAdapter backend = new FakeChannelBackendAdapter();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        handlers())) {
            var socket = runtime.clientServerChannel("api").configureServerSocket();

            Assertions.assertThrows(ZLinkConfigurationException.class, () -> socket.weight(-1));
            Assertions.assertThrows(ZLinkConfigurationException.class, () -> socket.weight(10_001));
        }
    }

    public static final class ContextHandler {
        public void handle(String request, ZLinkMessageContext context) {}
    }

    private static final class FakeRequestContext implements ZLinkMessageContext {
        @Override
        public Optional<String> meshName() {
            return Optional.empty();
        }

        @Override
        public Optional<String> channelName() {
            return Optional.of("profile");
        }

        @Override
        public String packetName() {
            return "Echo";
        }

        @Override
        public Optional<String> contentType() {
            return Optional.empty();
        }

        @Override
        public Map<String, String> metadata() {
            return Map.of();
        }

        @Override
        public Optional<String> correlationId() {
            return Optional.empty();
        }

        @Override
        public java.time.Instant receivedAt() {
            return java.time.Instant.EPOCH;
        }
    }

    private static final class ManagedLocalProvider implements ZLinkBackendAdapterProvider {
        private final ManagedLocalBackend backend;

        private ManagedLocalProvider(ManagedLocalBackend backend) {
            this.backend = backend;
        }

        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return backend;
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            return socket ->
                    new ZLinkBackendSocketMonitor() {
                        private final Semaphore readable = new Semaphore(1);
                        private boolean emitted;
                        private volatile boolean closed;

                        @Override
                        public boolean waitForReadable(Duration timeout) {
                            try {
                                readable.acquire();
                                return !closed;
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                return false;
                            }
                        }

                        @Override
                        public synchronized ZLinkBackendSocketMonitorEvent recvDontWait() {
                            if (emitted) {
                                return null;
                            }
                            emitted = true;
                            return new ZLinkBackendSocketMonitorEvent(
                                    "CONNECTION_READY", Optional.empty(), "", "");
                        }

                        @Override
                        public boolean isClosed() {
                            return closed;
                        }

                        @Override
                        public String name() {
                            return "managed-local-monitor";
                        }

                        @Override
                        public void close() {
                            closed = true;
                            readable.release();
                        }
                    };
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class ManagedLocalBackend implements ZLinkChannelBackendAdapter {
        private final FakeContext context = new FakeContext();
        private final FakeRouterSocket router = new FakeRouterSocket();
        private final String endpoint;
        private final List<ManagedAdmissionDealer> dealers = new ArrayList<>();

        private ManagedLocalBackend(String endpoint, int weight) {
            this.endpoint = endpoint;
            router.peerWeight = weight;
        }

        @Override
        public ZLinkBackendContext createContext() {
            return context;
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            ManagedAdmissionDealer dealer = new ManagedAdmissionDealer(endpoint, router.peerWeight);
            dealers.add(dealer);
            return dealer;
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            return router;
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        private ManagedAdmissionDealer admissionDealer() {
            return dealers.stream()
                    .filter(dealer -> dealer.admissionRequests == 1)
                    .findFirst()
                    .orElseThrow();
        }
    }

    private static final class ManagedAdmissionDealer implements ZLinkBackendDealerSocket {
        private volatile Runnable receiveAdmission;

        @Override
        public Runnable receiveAdmission() {
            return receiveAdmission;
        }

        @Override
        public void setReceiveAdmission(Runnable admission) {
            receiveAdmission = admission;
        }

        private final java.util.Queue<ZLinkBackendReceived> inbound =
                new java.util.concurrent.ConcurrentLinkedQueue<>();
        private final String endpoint;
        private final RoutingId serverRid = RoutingId.from("local-server");
        private final int initialWeight;
        private final List<String> connected = new ArrayList<>();
        private int admissionRequests;

        private ManagedAdmissionDealer(String endpoint, int initialWeight) {
            this.endpoint = endpoint;
            this.initialWeight = initialWeight;
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {
            connected.add(endpoint);
        }

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts,
                Duration timeout,
                Runnable receiveAdmission,
                CompletableFuture<Void> requestAdmission) {
            if (systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.messages(parts)
                            .kind()
                    == systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.CHANNEL) {
                var record = ZLinkChannelEnvelope.decodeRecord(parts, false);
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.completedFuture(
                                        new ZLinkBackendReceived(
                                                Optional.empty(),
                                                Optional.empty(),
                                                Optional.empty(),
                                                ZLinkChannelEnvelope.encodeRecord(
                                                        ZLinkChannelEnvelope.reply(record.header()),
                                                        Message.from(record.payload()))))
                                .whenComplete(
                                        (received, failure) -> {
                                            if (failure == null && receiveAdmission != null)
                                                receiveAdmission.run();
                                        }),
                        requestAdmission);
            }
            assertInstanceOf(
                    ZLinkClientServerServiceWire.Hello.class,
                    ZLinkClientServerServiceWire.decode(parts));
            admissionRequests++;
            Message response =
                    Message.from(
                            ZLinkClientServerServiceWire.encodeAdmit(
                                    descriptorWith(
                                            1, initialWeight, ZLinkFrameworkRuntimeState.SERVING),
                                    Integer.MAX_VALUE));
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                                    new ZLinkBackendReceived(
                                            ZLinkBackendRequestResult.OK,
                                            Optional.empty(),
                                            Optional.empty(),
                                            Optional.empty(),
                                            List.of(response)))
                            .whenComplete(
                                    (received, failure) -> {
                                        if (failure == null && receiveAdmission != null)
                                            receiveAdmission.run();
                                    }),
                    requestAdmission);
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return inbound.poll();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return !inbound.isEmpty();
        }

        private ZLinkClientServerServerDescriptor descriptorWith(
                long revision, int weight, ZLinkFrameworkRuntimeState state) {
            return new ZLinkClientServerServerDescriptor(
                    "orders",
                    serverRid,
                    1,
                    revision,
                    endpoint,
                    weight,
                    state,
                    "default",
                    "local",
                    1,
                    Instant.EPOCH);
        }

        private CompletableFuture<Void> enqueueUpdate(
                ZLinkClientServerServerDescriptor descriptor) {
            CompletableFuture<Void> consumed = new CompletableFuture<>();
            inbound.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            List.of(
                                    Message.from(
                                            ZLinkClientServerServiceWire.encodeUpdate(
                                                    descriptor, Integer.MAX_VALUE))),
                            null,
                            () -> consumed.complete(null)));
            return consumed;
        }

        @Override
        public String name() {
            return "managed-local-dealer";
        }

        @Override
        public void close() {
            while (!inbound.isEmpty()) {
                inbound.remove().close();
            }
        }
    }

    private static final class FakeChannelBackendAdapter implements ZLinkChannelBackendAdapter {
        final FakeContext context = new FakeContext();
        final FakeDealerSocket dealer = new FakeDealerSocket();
        final FakeRouterSocket router = new FakeRouterSocket();
        final FakePublisherSocket publisher = new FakePublisherSocket();
        final FakeSpotRouteBridge bridge = new FakeSpotRouteBridge();
        final FakeSpotNode spotNode = new FakeSpotNode(bridge);
        int dealerCreations;
        final List<Duration> publisherSendTimeouts = new ArrayList<>();

        @Override
        public ZLinkBackendContext createContext() {
            return context;
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            dealerCreations++;
            return dealer;
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            return router;
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            publisherSendTimeouts.add(sendTimeout);
            return publisher;
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class FakePublisherSocket implements ZLinkBackendPublisherSocket {
        private String boundEndpoint;

        @Override
        public String name() {
            return "publisher";
        }

        @Override
        public void bind(String endpoint) {
            boundEndpoint = endpoint;
        }

        @Override
        public String lastEndpoint() {
            return boundEndpoint;
        }

        @Override
        public void close() {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setNoDrop(boolean noDrop) {}

        @Override
        public boolean publish(String topic, List<Message> parts, SendFlags flags) {
            return false;
        }
    }

    private static final class FakeDealerSocket
            implements ZLinkBackendDealerSocket, ZLinkTestAdmissionFactory.Backend {
        private volatile Runnable receiveAdmission;

        @Override
        public Runnable receiveAdmission() {
            return receiveAdmission;
        }

        @Override
        public void setReceiveAdmission(Runnable admission) {
            receiveAdmission = admission;
        }

        final List<String> connected = new ArrayList<>();
        final List<String> disconnected = new ArrayList<>();
        List<Message> lastSendParts = List.of();
        ZLinkBackendRequestResult requestResult = ZLinkBackendRequestResult.OK;
        int requestAttempts;
        int requestFailuresRemaining;
        final List<String> requestThreads = new CopyOnWriteArrayList<>();
        List<Message> requestReplyParts = List.of();

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {
            connected.add(endpoint);
        }

        @Override
        public void disconnect(String endpoint) {
            disconnected.add(endpoint);
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            lastSendParts.forEach(Message::close);
            lastSendParts = parts.stream().map(Message::from).toList();
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts,
                Duration timeout,
                Runnable receiveAdmission,
                CompletableFuture<Void> requestAdmission) {
            requestAttempts++;
            requestThreads.add(Thread.currentThread().getName());
            if (requestFailuresRemaining > 0) {
                requestFailuresRemaining--;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<ZLinkBackendReceived>failedFuture(
                                        new ZlinkSubmitException(SubmitResult.NOT_CONNECTED, 107))
                                .whenComplete(
                                        (received, failure) -> {
                                            if (failure == null && receiveAdmission != null)
                                                receiveAdmission.run();
                                        }),
                        requestAdmission);
            }
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                                    new ZLinkBackendReceived(
                                            requestResult,
                                            Optional.empty(),
                                            Optional.empty(),
                                            Optional.empty(),
                                            requestReplyParts.stream().map(Message::from).toList()))
                            .whenComplete(
                                    (received, failure) -> {
                                        if (failure == null && receiveAdmission != null)
                                            receiveAdmission.run();
                                    }),
                    requestAdmission);
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public String name() {
            return "fake-dealer";
        }

        @Override
        public void close() {
            lastSendParts.forEach(Message::close);
        }
    }

    private static final class FakeContext implements ZLinkBackendContext {
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override
        public void shutdown() {}

        @Override
        public String name() {
            return "fake-context";
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }
    }

    private static final class FakeRouterSocket implements ZLinkBackendRouterSocket {
        private String boundEndpoint;

        final java.util.concurrent.Semaphore readable = new java.util.concurrent.Semaphore(0);
        final java.util.Queue<ZLinkBackendReceived> inbound =
                new java.util.concurrent.ConcurrentLinkedQueue<>();
        long maxMessageSize;
        int peerWeight = 100;
        final CompletableFuture<ZLinkChannelEnvelope.Header> firstReply = new CompletableFuture<>();
        int replyCount;
        int requestAttempts;
        int requestFailuresRemaining;
        final List<String> requestThreads = new CopyOnWriteArrayList<>();
        ZLinkBackendRequestResult requestResult = ZLinkBackendRequestResult.OK;
        RoutingId connectRoutingId;
        List<Message> requestReplyParts = List.of();

        @Override
        public void setReceiveFlowState(systems.zlink.contracts.sockets.ReceiveFlowState state) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {
            connectRoutingId = routingId;
        }

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return maxMessageSize;
        }

        @Override
        public void setMaxMessageSize(long value) {
            maxMessageSize = value;
        }

        @Override
        public int peerWeight() {
            return peerWeight;
        }

        @Override
        public void setPeerWeight(int weight) {
            peerWeight = weight;
        }

        @Override
        public void bind(String endpoint) {
            boundEndpoint = endpoint;
        }

        @Override
        public String lastEndpoint() {
            return boundEndpoint;
        }

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public boolean recv(systems.zlink.contracts.messaging.Received target, ZLinkBackendRecvMode mode) {
            return ZLinkTestReceived.populate(target, inbound.poll(), this);
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            if (!inbound.isEmpty()) return true;
            try {
                return readable.tryAcquire(
                        timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            requestAttempts++;
            requestThreads.add(Thread.currentThread().getName());
            if (requestFailuresRemaining > 0) {
                requestFailuresRemaining--;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<ZLinkBackendReceived>failedFuture(
                                new ZlinkSubmitException(SubmitResult.NOT_CONNECTED, 107)),
                        requestAdmission);
            }
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                            new ZLinkBackendReceived(
                                    requestResult,
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.empty(),
                                    requestReplyParts.stream().map(Message::from).toList())),
                    requestAdmission);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {
            replyCount++;
            firstReply.complete(ZLinkChannelEnvelope.tryDecodeHeader(parts, false));
        }

        @Override
        public String name() {
            return "fake-router";
        }

        @Override
        public void close() {}
    }

    private static final class FakeSpotRouteBridge implements ZLinkBackendSpotRouteBridge {
        boolean nativeCallbackInvoked;
        boolean routerReceivedInvoked;
        int drains;
        boolean completeRequests = true;
        boolean consumeRouterReceived;
        ZLinkBackendRequestResult requestResult = ZLinkBackendRequestResult.OK;
        List<Message> requestReplyParts = List.of();
        private CompletableFuture<List<Message>> pendingRequest;
        String lastChannelName;
        RoutingId lastTargetNodeRid;
        String lastTargetSpotId;
        List<Message> lastParts = List.of();
        int drainFailuresRemaining;
        int noDataDrainsRemaining;
        CountDownLatch firstDrainFailed;
        CountDownLatch nextDrainAfterFailure;
        boolean acceptSends = true;
        CompletableFuture<Void> pendingSend;
        int sendAttempts;
        Runnable onSend;
        List<Message> lastAttemptParts = List.of();

        @Override
        public void attachRouterChannel(String channelName, ZLinkBackendRouterSocket router) {}

        @Override
        public CompletionStage<Void> send(
                String channelName,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts) {
            sendAttempts++;
            lastAttemptParts = List.copyOf(parts);
            recordBridgeCall(channelName, targetNodeRid, targetSpotId, parts);
            if (onSend != null) {
                onSend.run();
            }
            if (pendingSend != null) {
                return pendingSend;
            }
            return acceptSends
                    ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.failedFuture(
                            new ZlinkSubmitException(SubmitResult.BACKPRESSURED));
        }

        public CompletionStage<List<Message>> request(
                String channelName,
                RoutingId targetNodeRid,
                String targetSpotId,
                long targetNodeGeneration,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            recordBridgeCall(channelName, targetNodeRid, targetSpotId, parts);
            if (!completeRequests) {
                pendingRequest = new CompletableFuture<>();
                return ZLinkTestAdmissionFactory.acceptedRequest(pendingRequest, requestAdmission);
            }
            if (requestResult != ZLinkBackendRequestResult.OK) {
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<List<Message>>failedFuture(
                                new IllegalStateException(
                                        "SPOT route bridge request failed: " + requestResult)),
                        requestAdmission);
            }
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(requestReplyParts), requestAdmission);
        }

        void completePendingRequest(List<Message> reply) {
            if (pendingRequest == null) {
                throw new AssertionError("no pending backend route request");
            }
            pendingRequest.complete(reply);
        }

        private void recordBridgeCall(
                String channelName,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts) {
            lastChannelName = channelName;
            lastTargetNodeRid = targetNodeRid;
            lastTargetSpotId = targetSpotId;
            lastParts.forEach(Message::close);
            lastParts = parts.stream().map(Message::toByteArray).map(Message::from).toList();
        }

        @Override
        public boolean handleRouterReceived(
                String channelName, RoutingId sourceNodeRid, long requestSeq, List<Message> parts) {
            routerReceivedInvoked = true;
            return consumeRouterReceived;
        }

        @Override
        public int drain() {
            drains++;
            if (noDataDrainsRemaining > 0) {
                noDataDrainsRemaining--;
                if (firstDrainFailed != null) {
                    firstDrainFailed.countDown();
                }
                throw new ZlinkRecvException(RecvResult.NO_DATA);
            }
            if (drainFailuresRemaining > 0) {
                drainFailuresRemaining--;
                if (firstDrainFailed != null) {
                    firstDrainFailed.countDown();
                }
                throw new IllegalStateException("synthetic drain failure");
            }
            if (firstDrainFailed != null
                    && firstDrainFailed.getCount() == 0
                    && nextDrainAfterFailure != null) {
                nextDrainAfterFailure.countDown();
            }
            return drains;
        }

        @Override
        public String name() {
            return "fake-bridge";
        }

        @Override
        public void close() {
            lastParts.forEach(Message::close);
        }
    }

    private record TestRequest(String value) {}

    private record TestReply(String value) {}

    private static class BaseOutbound {}

    private static final class DerivedOutbound extends BaseOutbound {}

    private record OutboundMarkerSerializer(String marker) implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(marker.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class FakeSpotNode
            implements ZLinkInternalSpotNode, ZLinkTestAdmissionFactory.Backend {
        private final FakeSpotRouteBridge bridge;
        private final FakeSpot entrySpot = new FakeSpot();
        private volatile MetadataFrame lastMetadata = MetadataFrame.getDefaultInstance();
        private volatile Map<String, String> lastChannelMetadata = Map.of();
        private final CompletableFuture<Void> metadataObserved = new CompletableFuture<>();
        private int requestAttempts;
        private int channelClassifications;
        private RuntimeException submissionFailure;
        private boolean asynchronousSubmissionFailure;
        private int requestFailuresRemaining;
        private SubmitResult requestFailureResult = SubmitResult.NOT_CONNECTED;
        private Optional<Integer> channelTargetClassification = Optional.empty();
        private final ArrayDeque<Integer> localNodeStatuses = new ArrayDeque<>();
        private Consumer<ZLinkBackendAdmissionKey> admissionReady = ignored -> {};
        private int localNodeAttempts;

        FakeSpotNode(FakeSpotRouteBridge bridge) {
            this.bridge = bridge;
        }

        @Override
        public RoutingId routingId() {
            return RoutingId.from("owner-node");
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
            return bridge;
        }

        @Override
        public ZLinkBackendSpot createSpot() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSpot entrySpot() {
            return entrySpot;
        }

        @Override
        public void setAdmissionReadyHandler(Consumer<ZLinkBackendAdmissionKey> handler) {
            admissionReady = handler;
        }

        @Override
        public Optional<CompletionStage<Integer>> submitLocalNodeSend(
                RoutingId sourceNodeRid, MetadataFrame metadata, List<Message> parts) {
            localNodeAttempts++;
            Integer status = localNodeStatuses.isEmpty() ? 0 : localNodeStatuses.removeFirst();
            return Optional.of(CompletableFuture.completedFuture(status));
        }

        @Override
        public Optional<Integer> classifyChannelTarget(String channelName) {
            channelClassifications++;
            return channelTargetClassification;
        }

        void signalLocalNodeReady() {
            admissionReady.accept(ZLinkBackendAdmissionKey.node(routingId()));
        }

        @Override
        public CompletionStage<Void> sendToNode(
                RoutingId targetNodeRid, MetadataFrame metadata, List<Message> parts) {
            lastMetadata = metadata;
            metadataObserved.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> requestToNode(
                RoutingId targetNodeRid,
                MetadataFrame metadata,
                List<Message> parts,
                Duration timeout,
                ZLinkServiceOperationRegistry operations,
                java.util.UUID operationId,
                CompletableFuture<Void> requestAdmission) {
            if (submissionFailure != null) {
                requestAttempts++;
                if (!asynchronousSubmissionFailure) throw submissionFailure;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.failedFuture(new CompletionException(submissionFailure)),
                        requestAdmission);
            }
            lastMetadata = metadata;
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                            new ZLinkBackendReceived(
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.empty(),
                                    List.of(Message.from("{\"value\":\"reply\"}".getBytes())))),
                    requestAdmission);
        }

        @Override
        public CompletionStage<Void> sendToChannel(
                String channelName, MetadataFrame metadata, List<Message> parts) {
            lastChannelMetadata =
                    ZLinkChannelEnvelope.decodeHeader(parts.getFirst().dataBuffer(), false)
                            .metadata();
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> requestToChannel(
                String channelName,
                MetadataFrame metadata,
                List<Message> parts,
                Duration timeout,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        operations,
                java.util.UUID operationId,
                CompletableFuture<Void> requestAdmission) {
            if (submissionFailure != null) {
                requestAttempts++;
                if (!asynchronousSubmissionFailure) throw submissionFailure;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.failedFuture(new CompletionException(submissionFailure)),
                        requestAdmission);
            }
            // The backend's selection result owns absence classification.
            if (channelTargetClassification.isPresent()) {
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<ZLinkBackendReceived>failedFuture(
                                ZLinkOneWayCalls.failureForStatus(
                                        channelTargetClassification.orElseThrow())),
                        requestAdmission);
            }
            requestAttempts++;
            if (requestFailuresRemaining > 0) {
                requestFailuresRemaining--;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<ZLinkBackendReceived>failedFuture(
                                new ZlinkSubmitException(requestFailureResult, 2)),
                        requestAdmission);
            }
            lastChannelMetadata =
                    ZLinkChannelEnvelope.decodeHeader(parts.getFirst().dataBuffer(), false)
                            .metadata();
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                            new ZLinkBackendReceived(
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.empty(),
                                    List.of(Message.from("{\"value\":\"reply\"}".getBytes())))),
                    requestAdmission);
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
            return false;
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

            return false;
        }

        public CompletionStage<List<Message>> requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {

            throw new UnsupportedOperationException();
        }

        @Override
        public boolean forwardActorBoundSession(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                List<Message> parts,
                SendFlags flags) {
            return false;
        }

        @Override
        public void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout) {}

        @Override
        public String name() {
            return "fake-node";
        }

        @Override
        public void close() {}
    }

    private static final class FakeSpot implements ZLinkBackendSpot {
        int sendAttempts;
        int sendFailuresRemaining;
        SubmitResult sendFailureResult = SubmitResult.BACKPRESSURED;
        int sendFailureErrno;
        SendFlags lastSendFlags;
        int requestAttempts;
        int requestFailuresRemaining;
        SubmitResult requestFailureResult = SubmitResult.BACKPRESSURED;
        ZLinkBackendRequestResult requestResult = ZLinkBackendRequestResult.OK;
        final ArrayDeque<ZLinkBackendRequestResult> requestResults = new ArrayDeque<>();
        SendFlags lastRequestFlags;
        long lastSpotGeneration;
        int authorityRemembers;
        RoutingId authorityNodeRid;
        String authoritySpotId;
        long authoritySpotGeneration;
        long authorityOwnerGeneration;
        long authorityOwnerLeaseGeneration;
        List<Message> requestReplyParts = List.of();

        @Override
        public String spotId() {
            return "entry-spot";
        }

        @Override
        public void setRoutingId(String spotId) {}

        @Override
        public void setSubscription(String channelName, String topic) {}

        @Override
        public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public ZLinkBackendReceived recvRoute(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public void rememberSpotAuthority(
                RoutingId targetNodeRid,
                String spotId,
                long objectGeneration,
                long authorityOwnerGeneration,
                long ownerLeaseGeneration) {
            authorityRemembers++;
            authorityNodeRid = targetNodeRid;
            authoritySpotId = spotId;
            authoritySpotGeneration = objectGeneration;
            this.authorityOwnerGeneration = authorityOwnerGeneration;
            this.authorityOwnerLeaseGeneration = ownerLeaseGeneration;
        }

        @Override
        public boolean publish(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public CompletionStage<Void> publishAsync(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> sendToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                List<Message> parts) {
            lastSpotGeneration = spotGeneration;
            sendAttempts++;
            lastSendFlags = SendFlags.NONE;
            if (sendFailuresRemaining > 0) {
                sendFailuresRemaining--;
                return CompletableFuture.failedFuture(
                        new ZlinkSubmitException(sendFailureResult, sendFailureErrno));
            }
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> requestToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                MetadataFrame metadata,
                List<Message> parts,
                ZLinkServiceOperationRegistry operations,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                CompletableFuture<Void> requestAdmission) {
            lastSpotGeneration = spotGeneration;
            requestAttempts++;
            lastRequestFlags = SendFlags.NONE;
            if (requestFailuresRemaining > 0) {
                requestFailuresRemaining--;
                return ZLinkTestAdmissionFactory.acceptedRequest(
                        CompletableFuture.<ZLinkBackendReceived>failedFuture(
                                new ZlinkSubmitException(requestFailureResult)),
                        requestAdmission);
            }
            ZLinkBackendRequestResult result =
                    requestResults.isEmpty() ? requestResult : requestResults.removeFirst();
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    CompletableFuture.completedFuture(
                            new ZLinkBackendReceived(
                                    result,
                                    Optional.empty(),
                                    Optional.of(spotId),
                                    Optional.empty(),
                                    requestReplyParts.stream().map(Message::from).toList())),
                    requestAdmission);
        }

        @Override
        public void onDispatchEvent(ZLinkBackendSpotDispatchHandler handler) {}

        @Override
        public ZLinkBackendActorJoinRequest recvActorJoin(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public void replyActorJoin(
                ZLinkBackendActorJoinRequest request, int joinResultCode, List<Message> parts) {}

        @Override
        public String name() {
            return "fake-spot";
        }

        @Override
        public void close() {
            requestReplyParts.forEach(Message::close);
        }
    }

    private static void awaitCondition(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0L) {
                throw new AssertionError("runtime state transition was not observed");
            }
            Thread.yield();
        }
    }
}
