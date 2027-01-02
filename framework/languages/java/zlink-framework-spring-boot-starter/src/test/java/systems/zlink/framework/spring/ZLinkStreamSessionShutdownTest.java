package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamCloseReason;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ZLinkStreamSessionShutdownTest {
    private static final Duration DEADLINE = Duration.ofSeconds(2);

    // The first WebSocket of a JVM also sets up the JDK HTTP client and TLS.
    private static final Duration CONNECT_LIMIT = Duration.ofSeconds(10);

    @Test
    void shutdownWaitsForConnectedCallbackAfterDeadline() throws Exception {
        var deadline = Duration.ofMillis(500);
        try (var fixture = new Fixture(false)) {
            fixture.pauseConnectorReceive();
            var lateSend = fixture.session.client().send(new ProbePacket("late"));
            var shutdown = fixture.host.shutdown(deadline).toCompletableFuture();
            assertThrows(
                    TimeoutException.class,
                    () -> shutdown.get(deadline.toMillis() + 500, TimeUnit.MILLISECONDS));
            assertEquals(List.of(), fixture.probe.callbacks);
            fixture.probe.release.complete(null);
            var result = await(shutdown);
            assertEquals(
                    new ZLinkFrameworkTerminationResult(
                            ZLinkFrameworkTerminationOutcome.FORCE_STOPPED,
                            ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED),
                    result);
            fixture.resumeConnector.complete(null);
            await(fixture.probe.disconnected);

            await(fixture.probe.finished);
            var send = assertThrows(ExecutionException.class, () -> await(lateSend.submit()));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, send.getCause()).kind());
            await(fixture.session.close());
            assertEquals(List.of("connected"), fixture.probe.callbacks);
        }
    }

    @Test
    void connectedErrorReleasesItsTurn() throws Exception {
        try (var fixture = new Fixture(false, "ws", true)) {
            fixture.probe.release.complete(null);
            await(fixture.probe.finished);
            await(fixture.host.shutdown(DEADLINE));
        }
    }

    @Test
    void hostDrainsWhenConnectedCallbackFinishesBeforeDeadline() throws Exception {
        try (var fixture = new Fixture(true)) {
            var shutdown = fixture.host.shutdown(DEADLINE);
            fixture.probe.release.complete(null);
            assertEquals(
                    new ZLinkFrameworkTerminationResult(
                            ZLinkFrameworkTerminationOutcome.STOPPED,
                            ZLinkFrameworkTerminationReason.NONE),
                    await(shutdown));
            assertEquals(ZLinkStreamCloseReason.SERVER_DRAIN, await(fixture.probe.disconnected));
            assertEquals(ZLinkSpotCloseReason.HOST_SHUTDOWN, await(fixture.probe.spotCloseReason));
            var lifecycle =
                    fixture.probe.callbacks.stream()
                            .filter(callback -> !callback.equals("dispatch"))
                            .toList();
            assertEquals(List.of("connected", "disconnected", "spot_closing"), lifecycle);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"tcp", "tls", "ws", "wss"})
    void finalPacketPrecedesServerDrain(String scheme) throws Exception {
        try (var fixture = new Fixture(false, scheme)) {
            fixture.client.on(
                    ProbePacket.class,
                    packet -> {
                        fixture.probe.clientEvents.add("packet");
                        return CompletableFuture.completedFuture(null);
                    });
            fixture.probe.release.complete(null);
            await(fixture.session.client().send(new ProbePacket("last")).submit());
            assertEquals(
                    ZLinkFrameworkTerminationOutcome.STOPPED,
                    await(fixture.host.shutdown(DEADLINE)).outcome());
            assertEquals(ZLinkStreamCloseReason.SERVER_DRAIN, await(fixture.probe.disconnected));
            assertEquals(List.of("packet", "client_close"), fixture.probe.clientEvents);
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    public record ProbePacket(String value) {}

    public static final class Probe {
        boolean failConnected;
        final CompletableFuture<ZLinkSessionContext> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final CompletableFuture<Void> finished = new CompletableFuture<>();
        final CompletableFuture<ZLinkStreamCloseReason> disconnected = new CompletableFuture<>();
        final CompletableFuture<ZLinkSpotCloseReason> spotCloseReason = new CompletableFuture<>();
        final List<String> clientEvents = new CopyOnWriteArrayList<>();
        final List<String> callbacks = new CopyOnWriteArrayList<>();
    }

    public static final class Session implements ZLinkSession {
        private final ZLinkSessionContext context;
        private final Probe probe;

        public Session(ZLinkSessionContext context, Probe probe) {
            this.context = context;
            this.probe = probe;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            probe.entered.complete(context);
            if (probe.failConnected) {
                probe.release.join();
                probe.finished.complete(null);
                throw new AssertionError("connected failed");
            }
            return probe.release.thenRun(
                    () -> {
                        probe.callbacks.add("connected");
                        probe.finished.complete(null);
                    });
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            probe.callbacks.add("disconnected");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            probe.callbacks.add("error");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            probe.callbacks.add("dispatch");
            return CompletableFuture.completedFuture(null);
        }
    }

    public record EntrySpot(ZLinkEntrySpotContext context, Probe probe)
            implements ZLinkEntrySpot<ZLinkActor> {
        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            probe.callbacks.add("spot_closing");
            probe.spotCloseReason.complete(closing.reason());
            return probe.disconnected.thenApply(reason -> null);
        }
    }

    @EnableZLinkFramework
    static class Enabled {}

    private static final class Fixture implements AutoCloseable {
        final AnnotationConfigApplicationContext app = new AnnotationConfigApplicationContext();
        final Probe probe = new Probe();
        final ZLinkFrameworkRuntime host;
        final ZLinkSessionContext session;
        final CompletableFuture<Void> resumeConnector = new CompletableFuture<>();
        private ZLinkStreamConnector client;

        Fixture(boolean registerSpot) throws Exception {
            this(registerSpot, "ws");
        }

        Fixture(boolean registerSpot, String scheme) throws Exception {
            this(registerSpot, scheme, false);
        }

        Fixture(boolean registerSpot, String scheme, boolean failConnected) throws Exception {
            probe.failConnected = failConnected;
            try {
                app.registerBean(Probe.class, () -> probe);
                app.registerBean(
                        ZLinkFrameworkConfigurer.class,
                        () ->
                                options -> {
                                    var node = options.addStreamNode("probe");
                                    node.bind(scheme + "://127.0.0.1:0");
                                    if (scheme.equals("tls") || scheme.equals("wss")) {
                                        var certs =
                                                java.nio.file.Path.of(
                                                        "../../../../bindings/java/tests/certs");
                                        node.setTlsServer(
                                                certs.resolve("server.crt").toString(),
                                                certs.resolve("server.key").toString());
                                    }
                                    node.registerSession(Session.class);
                                    if (registerSpot) {
                                        options.addLocationStore(
                                                new ZLinkInMemoryLocationRepository());
                                        var mesh = options.addRouteMesh("probe-mesh");
                                        mesh.listen("tcp://127.0.0.1:0");
                                        mesh.objects().server().addEntrySpot(EntrySpot.class);
                                    }
                                });
                app.register(Enabled.class);
                app.refresh();
                host = app.getBean(ZLinkFrameworkRuntime.class);
                await(host.setMessageFlowModeAsync(ZLinkMessageFlowLogMode.NORMAL));
                var endpoint =
                        URI.create(
                                host.listenerStatus(ZLinkListenerKind.STREAM, "probe").endpoint());
                client =
                        ZLinkStreamConnectorFactory.create(
                                new ZLinkStreamConnectorOptions(
                                        endpoint,
                                        ZLinkStreamDispatchMode.IMMEDIATE,
                                        DEADLINE,
                                        1,
                                        CONNECT_LIMIT,
                                        false,
                                        DEADLINE,
                                        DEADLINE,
                                        false,
                                        Duration.ofMillis(250),
                                        DEADLINE,
                                        2.0,
                                        scheme.equals("tls") || scheme.equals("wss")));
                client.onDisconnected(
                        event -> {
                            probe.clientEvents.add("client_close");
                            probe.disconnected.complete(event.closeReason());
                            return CompletableFuture.completedFuture(null);
                        });
                await(client.connect().submit());
                await(client.send(new ProbePacket("prime")).submit());
                session = await(probe.entered);
            } catch (Exception | AssertionError failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        void pauseConnectorReceive() throws Exception {
            var connectorEntered = new CompletableFuture<Void>();
            client.on(
                    ProbePacket.class,
                    message -> {
                        connectorEntered.complete(null);
                        resumeConnector.join();
                        return CompletableFuture.completedFuture(null);
                    });
            await(session.client().send(new ProbePacket("pause")).submit());
            await(connectorEntered);
        }

        @Override
        public void close() throws Exception {
            resumeConnector.complete(null);
            probe.release.complete(null);
            try {
                if (client != null) {
                    await(client.close().submit());
                }
            } finally {
                app.close();
            }
        }
    }
}
