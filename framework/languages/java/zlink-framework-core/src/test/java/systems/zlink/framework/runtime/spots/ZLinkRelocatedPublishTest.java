package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotSubscription;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/** A relocation target runs the publishes its source had queued, on the line they came from. */
final class ZLinkRelocatedPublishTest {
    private static final String MESH = "relocated-publish";
    private static final String CHANNEL = "relocated-events";
    private static final String TOPIC = "orders";
    private static final String UNHANDLED_TOPIC = "unhandled";
    private static final String FAILING_TOPIC = "failing";
    private static final String HANDLER_FAILURE = "subscription handler failed";
    private static final String PACKET = "RelocatedStep";
    private static final long WAIT_SECONDS = 5;

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void savedAndRelayedPublishesRunInLineOrderAfterCommit(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        var probe = new Probe(6);
        try (var target = new UserSpotTarget(mode, probe)) {
            target.stage(message(target.spotId, 1), publish(TOPIC, 2), message(target.spotId, 3));
            target.relay(message(target.spotId, 4), publish(TOPIC, 5), message(target.spotId, 6));

            target.commit();
            assertEquals(List.of(), probe.steps, "no record may run before the target opens");

            var opened = target.open();
            await(probe.publishEntered);
            assertEquals(
                    List.of("message:1", "publish:2"),
                    probe.steps,
                    "the running publish must hold the records behind it");
            probe.publishRelease.complete(null);
            probe.awaitSteps();
            await(opened);

            assertEquals(
                    List.of(
                            "message:1",
                            "publish:2",
                            "message:3",
                            "message:4",
                            "publish:5",
                            "message:6"),
                    probe.steps);
            String context = CHANNEL + "/" + TOPIC + "/" + RoutingId.from("journal-node");
            assertEquals(List.of(context, context), probe.publishContexts);
        } finally {
            probe.publishRelease.complete(null);
        }
    }

    /** A relocation saves the publish that waits behind a running handler with the queue. */
    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void publishWaitingWhenTheSourceStopsIsSavedAndReturnsWhenTheMoveIsCancelled(
            ZLinkUserSpotExecutionMode mode) throws Exception {
        var probe = new Probe(2);
        probe.publishRelease.complete(null);
        try (var source = new UserSpotTarget(mode, probe)) {
            source.stage();
            source.commit();
            await(source.open());
            var context = source.spots.spotLifecycle().spotActivationFor(source.spotId).context;
            var barrier = context.relocationBarrier(source.spots.actorSessions());
            var checks = new AtomicInteger();
            // The move asks again once every lane has stopped, right before it seals the queue.
            var seal =
                    await(
                                    barrier.sealForRelocation(
                                            ignored -> true,
                                            () -> {
                                                if (checks.incrementAndGet() == 2) {
                                                    source.accept(context, 1);
                                                }
                                                return false;
                                            },
                                            new CompletableFuture<>()))
                            .orElseThrow();
            try {
                source.accept(context, 2);

                var captured = seal.capturedRecords().get(ZLinkSpotSerialExecutor.SPOT_LANE);
                assertEquals(1, captured.size());
                var saved = ZLinkSpotAcceptedJournal.decode(captured.getFirst().payload());
                assertEquals(CHANNEL, saved.publication().channelName());
                assertEquals(TOPIC, saved.publication().topic());
                assertEquals(body(1), new String(saved.parts().getLast(), StandardCharsets.UTF_8));
                assertEquals(List.of(), probe.steps, "the queue has stopped");
                assertEquals(
                        0L,
                        source.jobs.queuedApplicationJobs(),
                        "work that cannot run returns its job permit");
            } finally {
                assertTrue(await(barrier.abort(seal)));
            }
            probe.awaitSteps();
            assertEquals(List.of("publish:1", "publish:2"), probe.steps);
        }
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void unhandledPublishLeavesTheOrdinaryReportAndTheRelocationSucceeds(
            ZLinkUserSpotExecutionMode mode) throws Exception {
        var probe = new Probe(2);
        try (var target = new UserSpotTarget(mode, probe);
                var errors = new DispatchErrors(target.spotId)) {
            target.stage(
                    message(target.spotId, 1),
                    publish(UNHANDLED_TOPIC, 2),
                    message(target.spotId, 3));
            target.commit();
            await(target.open());
            probe.awaitSteps();
            assertEquals(List.of("message:1", "message:3"), probe.steps);
            String relocated = errors.next();

            target.receive(UNHANDLED_TOPIC, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE, body(2));
            String ordinary = errors.next();

            assertTrue(relocated.contains(" reason=no_handler"), relocated);
            assertTrue(relocated.contains(" topic=" + UNHANDLED_TOPIC), relocated);
            assertEquals(ordinary, relocated);
        }
    }

    /**
     * Spot messaging §6.1: a failed Logical Multicast handler is recorded, and the Spot goes on.
     */
    @ParameterizedTest
    @CsvSource({
        "handler_exception, " + ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
        "decode_error, " + ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
        "decode_error, application/x-unregistered"
    })
    void failedPublishIsReportedOnceAndLaterRecordsRun(String reason, String contentType)
            throws Exception {
        boolean handlerFails = reason.equals("handler_exception");
        String topic = handlerFails ? FAILING_TOPIC : TOPIC;
        String body = handlerFails ? body(1) : "not json";
        var probe = new Probe(2);
        probe.publishRelease.complete(null);
        try (var target = new UserSpotTarget(ZLinkUserSpotExecutionMode.SPOT_WIDE, probe);
                var errors = new DispatchErrors(target.spotId)) {
            target.stage(publish(topic, contentType, body), message(target.spotId, 2));
            target.commit();
            await(target.open());
            String relocated = errors.next();
            errors.assertNoMore();

            target.receive(topic, contentType, body);
            String ordinary = errors.next();
            target.receive(TOPIC, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE, body(3));
            probe.awaitSteps();

            assertEquals(List.of("message:2", "publish:3"), probe.steps);
            assertTrue(relocated.contains(" reason=" + reason), relocated);
            assertTrue(relocated.contains(" topic=" + topic), relocated);
            if (handlerFails) {
                assertTrue(relocated.contains(" error_message=" + HANDLER_FAILURE), relocated);
            }
            assertEquals(ordinary, relocated);
            errors.assertNoMore();
        }
    }

    /** An Instance Spot cannot subscribe (Spot messaging §5.3), so its publish is only reported. */
    @Test
    void instanceSpotReportsThePublishAndRunsTheMessagesAroundIt() throws Exception {
        var probe = new Probe(2);
        String spotId = "relocated-instance-" + UUID.randomUUID();
        Probe.current = probe;
        var options = options();
        options.addRouteMesh(MESH)
                .listen("inproc://" + spotId)
                .objects()
                .server()
                .addInstanceSpotFactory(
                        "instance", Instance.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
                var errors = new DispatchErrors(spotId)) {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            await(
                    runtime.route()
                            .requestToSpot(spotId, new Ready())
                            .instanceSpot("instance")
                            .inMesh(MESH)
                            .timeout(Duration.ofSeconds(WAIT_SECONDS))
                            .submit(Ready.class));
            var activation =
                    ZLinkFrameworkRuntimeTestAccess.spots(runtime)
                            .instanceSpotActivations
                            .get(spotId);
            var turns = new ArrayList<CompletionStage<Void>>();
            for (WireRecord record :
                    List.of(message(spotId, 1), publish(TOPIC, 2), message(spotId, 3))) {
                turns.add(
                        ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                                activation.context.ownerQueue(),
                                () -> record,
                                record.size(),
                                () ->
                                        activation
                                                .replayAccepted(
                                                        ZLinkSpotAcceptedJournal.decode(record),
                                                        received ->
                                                                activation.replayMessage(
                                                                        received, null))
                                                .thenApply(ignored -> (Void) null),
                                () -> {},
                                new CompletableFuture<>()));
            }
            for (var turn : turns) await(turn);

            assertEquals(List.of("message:1", "message:3"), probe.steps);
            String error = errors.next();
            assertTrue(error.contains(" reason=no_handler"), error);
            assertTrue(error.contains(" topic=" + TOPIC), error);
        }
    }

    private static WireRecord message(String spotId, int step) {
        var parts =
                parts(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "",
                        null,
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        body(step));
        try {
            return ZLinkAcceptedJournalTestRecords.spotMultipart("source-spot", spotId, 0, parts);
        } finally {
            parts.forEach(Message::close);
        }
    }

    private static WireRecord publish(String topic, int step) {
        return publish(topic, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE, body(step));
    }

    private static WireRecord publish(String topic, String contentType, String body) {
        var parts = parts(ZLinkChannelEnvelope.KIND_PUBLISH, CHANNEL, topic, contentType, body);
        try {
            return ZLinkAcceptedJournalTestRecords.publish(CHANNEL, topic, parts);
        } finally {
            parts.forEach(Message::close);
        }
    }

    private static String body(int step) {
        return "{\"value\":" + step + "}";
    }

    private static List<Message> parts(
            int kind, String channelName, String topic, String contentType, String body) {
        return List.of(
                ZLinkChannelEnvelope.encodeHeader(
                        ZLinkChannelEnvelope.create(
                                kind, channelName, PACKET, contentType, topic, Map.of(), null)),
                Message.from(body));
    }

    private static DefaultZLinkFrameworkOptions options() {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.DETAILED);
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        return options;
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    /** What the handlers of one test observed. The first publish waits for its release. */
    private static final class Probe {
        private static volatile Probe current;
        private final List<String> steps = new CopyOnWriteArrayList<>();
        private final List<String> publishContexts = new CopyOnWriteArrayList<>();
        private final CompletableFuture<Void> publishEntered = new CompletableFuture<>();
        private final CompletableFuture<Void> publishRelease = new CompletableFuture<>();
        private final CountDownLatch remaining;

        private Probe(int steps) {
            remaining = new CountDownLatch(steps);
        }

        private void record(String step) {
            steps.add(step);
            remaining.countDown();
        }

        private void awaitSteps() throws InterruptedException {
            assertTrue(
                    remaining.await(WAIT_SECONDS, TimeUnit.SECONDS), "handlers that ran: " + steps);
        }
    }

    /** The production staging owner of one User Spot on a started host. */
    private static final class UserSpotTarget implements AutoCloseable {
        private final String spotId = "relocated-room-" + UUID.randomUUID();
        private final ZLinkFrameworkRuntime runtime;
        private final ZLinkSpotRuntime spots;
        private final ZLinkApplicationJobQueue jobs;
        private final ZLinkUserSpotAggregateStagingOwner owner;
        private ZLinkUserSpotAggregateStagingOwner.Request request;
        private ZLinkUserSpotAggregateStagingOwner.Staged staged;

        private UserSpotTarget(ZLinkUserSpotExecutionMode mode, Probe probe) throws Exception {
            Probe.current = probe;
            var options = options();
            var mesh = options.addRouteMesh(MESH).listen("inproc://" + spotId);
            // A subscribing Spot needs a mesh that takes part in the channel.
            mesh.channelName(CHANNEL).server();
            mesh.objects()
                    .server()
                    .addSpotFactory(
                            "room",
                            Room.class,
                            factory -> {
                                factory.executionMode(mode);
                                factory.recreateOnRelocation();
                            });
            jobs = options.registration().applicationJobQueue();
            runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
            try {
                await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
                spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                owner =
                        new ZLinkUserSpotAggregateStagingOwner(
                                spots,
                                new ZLinkRelocationAdapterRegistry(
                                        options.registration(), ZLinkHandlerActivator.reflection()),
                                MESH);
            } catch (Exception | Error failure) {
                runtime.close();
                throw failure;
            }
        }

        /** Delivers a publish and waits until the queue of the Spot has accepted it. */
        private void accept(DefaultSpotContext context, int step) {
            receive(TOPIC, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE, body(step));
            ZLinkSpotRuntimeTesting.retainsApplicationAfterPublication(context)
                    .toCompletableFuture()
                    .orTimeout(WAIT_SECONDS, TimeUnit.SECONDS)
                    .join();
        }

        private void stage(WireRecord... savedWork) throws Exception {
            var journal = new ArrayList<ZLinkQueuedWireRecord>();
            for (WireRecord record : savedWork) {
                journal.add(new ZLinkQueuedWireRecord(journal.size() + 1, record));
            }
            request =
                    new ZLinkUserSpotAggregateStagingOwner.Request(
                            Room.class,
                            "room",
                            spotId,
                            1,
                            new byte[0],
                            false,
                            ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of()),
                            List.of(),
                            Map.of(ZLinkSpotSerialExecutor.SPOT_LANE, journal));
            staged = await(owner.stage(request, () -> false));
        }

        private void relay(WireRecord... records) throws Exception {
            for (WireRecord record : records) {
                await(owner.stageRelayedRecord(staged, spotId, false, record));
            }
        }

        private void commit() throws Exception {
            var backlog =
                    await(
                            owner.closeDurableBacklog(
                                    staged,
                                    request,
                                    new ZLinkAcceptedJournalReplayer(
                                            record -> owner.replaySpot(staged, record),
                                            record -> owner.replayActor(staged, record),
                                            new NoReplies())));
            String key = ZLinkAuthorityKeyCodec.spot(spotId);
            owner.setCommittedAuthorities(
                    staged,
                    Map.of(
                            key,
                            ZLinkLocationRuntimeTestAccess.committed(
                                    key, new ZLinkLocationOwnerToken("owner", 1))));
            await(owner.publishHidden(backlog, Map.of()));
            await(owner.drainDurableBacklog(backlog));
        }

        private CompletionStage<Void> open() {
            return owner.openAdmission(staged);
        }

        /** Delivers one publish the way the opened Spot receives it from its subscription. */
        private void receive(String topic, String contentType, String body) {
            var activation = spots.spotLifecycle().spotActivationFor(spotId);
            assertNotNull(activation);
            activation.admitTopic(
                    new ZLinkBackendTopicMessage(
                            Optional.of(RoutingId.from("journal-node")),
                            CHANNEL,
                            topic,
                            MetadataFrame.getDefaultInstance(),
                            parts(
                                    ZLinkChannelEnvelope.KIND_PUBLISH,
                                    CHANNEL,
                                    topic,
                                    contentType,
                                    body)));
        }

        @Override
        public void close() throws Exception {
            runtime.close();
        }
    }

    private static final class NoReplies implements ZLinkAcceptedJournalReplayer.ReplyRelay {
        @Override
        public CompletionStage<Void> completeSpot(
                ZLinkSpotAcceptedJournal.Record record,
                long sequence,
                List<byte[]> reply,
                Throwable failure) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> completeActor(
                ZLinkActorAcceptedJournal.Record record,
                long sequence,
                Optional<byte[]> reply,
                Throwable failure) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Dispatch errors one Spot reports, without the flow identity that differs per record. */
    private static final class DispatchErrors extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        private final Level previousLevel = logger.getLevel();
        private final BlockingQueue<String> errors = new LinkedBlockingQueue<>();
        private final String spotId;

        private DispatchErrors(String spotId) {
            this.spotId = spotId;
            logger.addHandler(this);
            logger.setLevel(Level.ALL);
        }

        private String next() throws InterruptedException {
            String error = errors.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(error, "the publish failure must be reported");
            return error;
        }

        private void assertNoMore() {
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(List.of(), List.copyOf(errors));
        }

        @Override
        public void publish(LogRecord record) {
            String line = record.getMessage();
            if (line.contains("event_id=zlink.dispatch_error")
                    && line.contains(" spot=" + spotId)) {
                errors.add(line.replaceAll(" (flow|origin)=\\S+", ""));
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.setLevel(previousLevel);
            logger.removeHandler(this);
        }
    }

    @ZLinkPacket(PACKET)
    public record Step(int value) {}

    public record Ready() {}

    public static final class Room implements ZLinkSpot<ZLinkActor> {
        private final Probe probe = Probe.current;
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomMessageHandler.class);
            context.handlers().addHandler(RoomPublishHandler.class);
            context.handlers().addHandler(FailingPublishHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomMessageHandler implements ZLinkSpotPacketHandler<Room, Step> {
        @Override
        public CompletionStage<Void> handle(Room spot, Step step) {
            spot.probe.record("message:" + step.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = TOPIC)
    public static final class RoomPublishHandler
            implements ZLinkSpotSubscriptionHandler<Room, Step> {
        @Override
        public CompletionStage<Void> handle(Room spot, Step step) {
            throw new AssertionError("the runtime must pass the publish context");
        }

        @Override
        public CompletionStage<Void> handle(
                Room spot, Step step, ZLinkPublishMessageContext context) {
            spot.probe.publishContexts.add(
                    context.channelName().orElseThrow()
                            + "/"
                            + context.topic()
                            + "/"
                            + context.source().orElseThrow());
            spot.probe.record("publish:" + step.value());
            spot.probe.publishEntered.complete(null);
            return spot.probe.publishRelease;
        }
    }

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = FAILING_TOPIC)
    public static final class FailingPublishHandler
            implements ZLinkSpotSubscriptionHandler<Room, Step> {
        @Override
        public CompletionStage<Void> handle(Room spot, Step step) {
            return CompletableFuture.failedFuture(new IllegalStateException(HANDLER_FAILURE));
        }
    }

    public static final class Instance implements ZLinkInstanceSpot {
        private final Probe probe = Probe.current;
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceMessageHandler.class);
            context.handlers().addPacket(ReadyHandler.class);
        }
    }

    public static final class InstanceMessageHandler
            implements ZLinkSpotPacketHandler<Instance, Step> {
        @Override
        public CompletionStage<Void> handle(Instance spot, Step step) {
            spot.probe.record("message:" + step.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ReadyHandler
            implements ZLinkSpotRequestHandler<Instance, Ready, Ready> {
        @Override
        public CompletionStage<Ready> handle(Instance spot, Ready ready) {
            return CompletableFuture.completedFuture(ready);
        }
    }
}
