package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

final class ZLinkClientServerMetadataTest {
    static Map<String, String> sent;
    static Map<String, String> requested;
    static CompletableFuture<Void> sendHandled;

    @Test
    void publicSendAndRequestExposeMetadataSnapshotAndReplyDoesNotCopyIt() throws Exception {
        sent = null;
        requested = null;
        sendHandled = new CompletableFuture<>();
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("work").client();
        var reporter =
                new ZLinkDispatchErrorReporter(
                        options.registration().dispatchOptions(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run);
        var registry = new ZLinkChannelDispatchRegistry(Runnable::run);
        registry.registerClientServer(
                "work",
                Map.of(
                        "Send",
                        new ChannelSendHandlerRegistration(
                                SendHandler.class, Send.class, "Send", java.util.List.of())),
                Map.of(
                        "Request",
                        new ChannelRequestHandlerRegistration(
                                RequestHandler.class,
                                Request.class,
                                String.class,
                                "Request",
                                java.util.List.of())));
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkJsonMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(reporter, null),
                        reporter.flow());
        {
            var backend =
                    (ZLinkChannelBackendAdapter)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkChannelBackendAdapter.class},
                                    (proxy, method, args) ->
                                            method.getName().equals("createContext")
                                                    ? Proxy.newProxyInstance(
                                                            getClass().getClassLoader(),
                                                            new Class<?>[] {
                                                                ZLinkBackendContext.class
                                                            },
                                                            (p, m, a) -> null)
                                                    : null);
            var runtime =
                    new ZLinkChannelRuntime(
                            backend,
                            new DefaultZLinkFrameworkOptions().registration(),
                            new ZLinkJsonMessageSerializer());
            var sockets = runtime.channelSocketRegistry();
            systems.zlink.framework.channels.ZLinkRouteClient client = runtime;
            sockets.registerChannel(options.registration().channels().getFirst());
            var pollerStopped = new java.util.concurrent.CountDownLatch(1);
            var dealer =
                    (ZLinkBackendDealerSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendDealerSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("waitForClientServerEvents")) {
                                            java.time.Duration wait = (java.time.Duration) args[0];
                                            try {
                                                return pollerStopped.await(
                                                                Math.max(1L, wait.toMillis()),
                                                                TimeUnit.MILLISECONDS)
                                                        ? ZLinkBackendDealerSocket.EVENT_OWNER_WAKE
                                                        : 0;
                                            } catch (InterruptedException interrupted) {
                                                Thread.currentThread().interrupt();
                                                return 0;
                                            }
                                        }
                                        if (method.getName().equals("signalClientServerPoller")
                                                || method.getName().equals("close")) {
                                            pollerStopped.countDown();
                                            return null;
                                        }
                                        if (method.isDefault()
                                                && method.getName().equals("sendDirect"))
                                            return java.lang.reflect.InvocationHandler
                                                    .invokeDefault(proxy, method, args);
                                        if (method.getName().equals("send")
                                                || method.getName().equals("submitRequestDirect")) {
                                            boolean request =
                                                    method.getName().equals("submitRequestDirect");
                                            List<Message> original =
                                                    request
                                                            ? List.of((Message) args[0])
                                                            : (List<Message>) args[0];
                                            var parts = ZLinkChannelRuntime.copyMessages(original);
                                            assertEquals(1, parts.size());
                                            var reply = new CompletableFuture<List<Message>>();
                                            var received =
                                                    new ZLinkBackendReceived(
                                                            ZLinkBackendRequestResult.OK,
                                                            Optional.of(RoutingId.from("client")),
                                                            Optional.empty(),
                                                            request
                                                                    ? Optional.of(1L)
                                                                    : Optional.empty(),
                                                            parts,
                                                            request
                                                                    ? response -> {
                                                                        assertTrue(
                                                                                ZLinkChannelEnvelope
                                                                                        .decodeRecord(
                                                                                                response,
                                                                                                false)
                                                                                        .header()
                                                                                        .metadata()
                                                                                        .isEmpty());
                                                                        reply.complete(
                                                                                ZLinkChannelRuntime
                                                                                        .copyMessages(
                                                                                                response));
                                                                    }
                                                                    : null,
                                                            () -> {});
                                            dispatcher.dispatchClientServerRaw(
                                                    "work",
                                                    ZLinkTestReceived.fromBackend(received),
                                                    null);
                                            if (!request) {
                                                return CompletableFuture.completedFuture(null);
                                            }
                                            return new systems.zlink.contracts.messaging
                                                    .RequestSubmission() {
                                                @Override
                                                public systems.zlink.contracts.sockets.SubmitResult
                                                        result() {
                                                    return systems.zlink.contracts.sockets
                                                            .SubmitResult.OK;
                                                }

                                                @Override
                                                public java.util.concurrent.CompletionStage<Void>
                                                        admitted() {
                                                    return CompletableFuture.completedFuture(null);
                                                }

                                                @Override
                                                public java.util.concurrent.CompletionStage<
                                                                List<Message>>
                                                        reply() {
                                                    return reply;
                                                }
                                            };
                                        }
                                        return null;
                                    });
            sockets.registerClientServerClient(
                    "work",
                    new ZLinkClientServerClientRuntime(
                            "work",
                            dealer,
                            sockets::signalTopologyChanged,
                            (ignoredChannel, ignoredFailure) -> {},
                            System::nanoTime));
            try {
                var duplicateEntry =
                        zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry.newBuilder()
                                .setKey("tenant")
                                .setValue("blue")
                                .build();
                var duplicateHeader =
                        zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader.newBuilder()
                                .setKindValue(1)
                                .setChannelName("work")
                                .setMessageName("Request")
                                .setCorrelationId("test-2")
                                .setContentType("application/json")
                                .addMetadata(duplicateEntry)
                                .addMetadata(duplicateEntry.toBuilder().setValue("green"))
                                .build()
                                .toByteArray();
                var oversizedHeader =
                        zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader.newBuilder()
                                .setKindValue(1)
                                .setChannelName("work")
                                .setMessageName("Request")
                                .setCorrelationId("test-2")
                                .setContentType("application/json")
                                .addMetadata(
                                        zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry
                                                .newBuilder()
                                                .setKey("tenant")
                                                .setValue("x".repeat(1100)))
                                .build()
                                .toByteArray();
                for (byte[] invalidHeader : List.of(duplicateHeader, oversizedHeader)) {
                    var rejected =
                            new CompletableFuture<
                                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind>();
                    var invalid =
                            new ZLinkBackendReceived(
                                    ZLinkBackendRequestResult.OK,
                                    Optional.of(RoutingId.from("client")),
                                    Optional.empty(),
                                    Optional.of(2L),
                                    List.of(
                                            Message.from(
                                                    systems.zlink.framework.testfixtures
                                                            .ZLinkWireFiles.record(
                                                            2,
                                                            invalidHeader,
                                                            "{}"
                                                                    .getBytes(
                                                                            java.nio.charset
                                                                                    .StandardCharsets
                                                                                    .UTF_8)))),
                                    response ->
                                            rejected.complete(
                                                    ZLinkChannelEnvelope.errorKindFromCode(
                                                            ZLinkChannelEnvelope.decodeRecord(
                                                                            response, false)
                                                                    .header()
                                                                    .errorCode())),
                                    () -> {});
                    dispatcher.dispatchClientServerRaw(
                            "work", ZLinkTestReceived.fromBackend(invalid), null);
                    assertEquals(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            rejected.get(2, TimeUnit.SECONDS));
                    assertNull(requested);
                    assertNull(sent);
                }
                client.sendToChannel("work", new Send("send"))
                        .metadata("tenant", "blue")
                        .submit()
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                sendHandled.get(2, TimeUnit.SECONDS);
                String reply =
                        client.requestToChannel("work", new Request("request"))
                                .metadata("tenant", "blue")
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS);
                assertEquals("blue", reply);
                assertEquals(Map.of("tenant", "blue"), sent);
                assertEquals(Map.of("tenant", "blue"), requested);

                sendHandled = new CompletableFuture<>();
                client.sendToChannel("work", new Send("new"))
                        .submit()
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                sendHandled.get(2, TimeUnit.SECONDS);
                assertTrue(sent.isEmpty());
                assertEquals(
                        "empty",
                        client.requestToChannel("work", new Request("new"))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS));
                assertTrue(requested.isEmpty());
            } finally {
                runtime.close();
                sockets.closeAll();
            }
        }
    }

    public record Send(String value) {}

    public record Request(String value) {}

    public static final class SendHandler implements ZLinkSendHandler<Send> {
        public CompletionStage<Void> handle(Send value, ZLinkMessageContext context) {
            assertThrows(
                    UnsupportedOperationException.class, () -> context.metadata().put("x", "y"));
            sent = Map.copyOf(context.metadata());
            sendHandled.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RequestHandler implements ZLinkRequestHandler<Request, String> {
        public CompletionStage<String> handle(Request value, ZLinkMessageContext context) {
            requested = Map.copyOf(context.metadata());
            return CompletableFuture.completedFuture(
                    context.metadata().getOrDefault("tenant", "empty"));
        }
    }
}
