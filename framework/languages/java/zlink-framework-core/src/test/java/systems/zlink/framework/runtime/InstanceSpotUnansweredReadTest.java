package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.*;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** A first one-way message whose target-side Store read has no answer, on a host that serves on. */
final class InstanceSpotUnansweredReadTest {
    private static CompletableFuture<String> closing;

    @Test
    void anotherSpotActivatesWhileTheReadHasNoAnswer() throws Exception {
        try (var host = new HeldReadHost()) {
            assertEquals(new Answer("other"), host.ask("other-" + UUID.randomUUID(), "other"));
            assertFalse(host.store.answer.isDone());
        }
    }

    @Test
    void closeEndsTheOtherSpotsWhileTheReadHasNoAnswer() throws Exception {
        closing = new CompletableFuture<>();
        try (var host = new HeldReadHost()) {
            var closed = CompletableFuture.runAsync(host.runtime::close);
            assertEquals(host.readySpotId, closing.get(5, TimeUnit.SECONDS));
            assertFalse(host.store.answer.isDone());
            host.store.answer.complete(null);
            closed.get(10, TimeUnit.SECONDS);
        }
    }

    /** 06-spot-address-messaging §4.2: a one-way message that fails leaves its drop record. */
    @Test
    void stopRecordsTheDropOfTheMessageWhoseReadHasNoAnswer() throws Exception {
        var dropped = new CompletableFuture<String>();
        var logger =
                java.util.logging.Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        try (var host = new HeldReadHost()) {
            var listener =
                    new java.util.logging.Handler() {
                        @Override
                        public void publish(java.util.logging.LogRecord record) {
                            if (record.getMessage().contains(host.store.spotId)
                                    && record.getMessage().contains("phase=dropped"))
                                dropped.complete(record.getMessage());
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void close() {}
                    };
            logger.addHandler(listener);
            try {
                host.runtime
                        .shutdown(Duration.ofSeconds(1))
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS);
                assertTrue(dropped.isDone(), "the stop ended before the message was dropped");
                assertTrue(dropped.join().contains("reason=shutdown"), dropped.join());
                assertFalse(host.store.answer.isDone());
            } finally {
                logger.removeHandler(listener);
            }
        }
    }

    private static final class HeldReadHost implements AutoCloseable {
        final String readySpotId = "ready-" + UUID.randomUUID();
        final HeldReadStore store = new HeldReadStore("held-" + UUID.randomUUID());
        final ZLinkFrameworkRuntime runtime;

        HeldReadHost() throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store);
            options.configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
            options.addRouteMesh("held-read")
                    .listen("inproc://held-read-" + UUID.randomUUID())
                    .setActivationConcurrency(1)
                    .objects()
                    .server()
                    .addInstanceSpotFactory(
                            "room", Room.class, factory -> factory.disableRelocation());
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            options,
                            new InstanceActivationObserverBackend(
                                    envelope ->
                                            store.targetReads =
                                                    envelope.targetSpotId().equals(store.spotId)));
            try {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                assertEquals(new Answer("ready"), ask(readySpotId, "ready"));
                runtime.route()
                        .sendToSpot(store.spotId, new Tell("first"))
                        .instanceSpot("room")
                        .submit()
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                store.entered.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        Answer ask(String spotId, String text) throws Exception {
            return runtime.route()
                    .requestToSpot(spotId, new Ask(text))
                    .instanceSpot("room")
                    .timeout(Duration.ofSeconds(5))
                    .submit(Answer.class)
                    .toCompletableFuture()
                    .get(6, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            store.answer.complete(null);
            runtime.close();
        }
    }

    /** Holds the read of one Spot ID that its target starts after the sender resolved it. */
    private static final class HeldReadStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationStore delegate = new ZLinkInMemoryLocationStore();
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> answer = new CompletableFuture<>();
        private final String spotId;
        private volatile boolean targetReads;

        HeldReadStore(String spotId) {
            this.spotId = spotId;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.value().equals("authority\0spot\0" + spotId) && targetReads) {
                entered.complete(null);
                return answer.thenCompose(ignored -> delegate.read(key, cancellation));
            }
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    public record Tell(String text) {}

    public record Ask(String text) {}

    public record Answer(String text) {}

    public static final class Room implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Room(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(TellHandler.class);
            context.handlers().addPacket(AskHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext ending) {
            if (closing != null) closing.complete(context.spotId());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TellHandler implements ZLinkSpotPacketHandler<Room, Tell> {
        @Override
        public CompletionStage<Void> handle(Room spot, Tell message) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class AskHandler implements ZLinkSpotRequestHandler<Room, Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Room spot, Ask request) {
            return CompletableFuture.completedFuture(new Answer(request.text()));
        }
    }
}
