package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.StreamSessionTest.assertBoundControl;
import static systems.zlink.framework.runtime.StreamSessionTest.assertReply;
import static systems.zlink.framework.runtime.StreamSessionTest.bytes;
import static systems.zlink.framework.runtime.StreamSessionTest.frame;
import static systems.zlink.framework.runtime.StreamSessionTest.requestHeader;
import static systems.zlink.framework.runtime.StreamSessionTest.startActorRelayRuntime;
import static systems.zlink.framework.runtime.StreamSessionTest.streamPort;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.StreamSessionTest.ActorRelaySession;
import systems.zlink.framework.runtime.StreamSessionTest.JoinUserSpotRequest;
import systems.zlink.framework.runtime.StreamSessionTest.MembershipProbe;
import systems.zlink.framework.runtime.StreamSessionTest.PlayerActor;
import systems.zlink.framework.runtime.StreamSessionTest.UserSpot;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testsupport.ZLinkStreamTestFrames;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * One Actor runs its messages in the order its queue accepted them, whichever way they came in
 * (spec 03-spot-actor/04-actor-model §9).
 */
final class ActorIngressOrderTest {
    private static final int WAIT_SECONDS = 10;
    private static final long REQUEST_SEQUENCE = 2L;
    private static final String ACTOR = "player-1";
    private static final String ROOM = "room-a";
    private static final String SEND = "ActorIngressOrderSend";
    private static final String REQUEST = "ActorIngressOrderRequest";
    private static final char PUSH = 'P';
    private static final char STREAM_SEND = 'S';
    private static final char STREAM_REQUEST = 'R';
    private static volatile Turns turns;

    enum Surface {
        ENTRY_SPOT(null),
        PER_ACTOR_SPOT(ZLinkUserSpotExecutionMode.PER_ACTOR),
        SPOT_WIDE_SPOT(ZLinkUserSpotExecutionMode.SPOT_WIDE);

        private final ZLinkUserSpotExecutionMode userSpot;

        Surface(ZLinkUserSpotExecutionMode userSpot) {
            this.userSpot = userSpot;
        }
    }

    /** The first message of each sequence holds the Actor until the others are accepted. */
    static Stream<Arguments> arrivals() {
        var sequences =
                List.of(
                        "P" + "P".repeat(20) + "R",
                        "P" + "R" + "P".repeat(20),
                        "S" + "S".repeat(20) + "P",
                        "P" + "PS".repeat(10) + "R" + "SP".repeat(10));
        return Stream.of(Surface.values())
                .flatMap(
                        surface ->
                                sequences.stream()
                                        .map(sequence -> Arguments.of(surface, sequence)));
    }

    @ParameterizedTest
    @MethodSource("arrivals")
    void messagesRunInTheOrderTheActorQueueAcceptedThem(Surface surface, String sequence)
            throws Exception {
        var expected =
                IntStream.range(0, sequence.length())
                        .mapToObj(index -> label(sequence, index))
                        .toList();
        Turns current = new Turns();
        turns = current;
        try (var runtime = start(surface);
                var client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout((int) TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            client.getOutputStream()
                    .write(frame(requestHeader(1L, "Bind"), bytes("\"" + ACTOR + "\"")));
            assertBoundControl(client, ACTOR);
            assertReply(client, 1L, "\"bound\"");
            if (surface.userSpot != null) joinRoom(runtime);
            try {
                submit(runtime, client, sequence, 0);
                await(current.entered);
                var queue = actorQueue(runtime);
                assertNotNull(ZLinkSerialExecutionQueueTestAccess.activeRecord(queue));
                for (int index = 1; index < sequence.length(); index++) {
                    submit(runtime, client, sequence, index);
                    awaitAccepted(queue, index, label(sequence, index));
                }
                assertEquals(expected.subList(0, 1), current.started());
            } finally {
                current.release.complete(null);
            }
            eventually(
                    () -> current.started().size() == expected.size(),
                    () -> "every accepted message must run: " + current.started());
            assertEquals(expected, current.started());
            if (sequence.indexOf(STREAM_REQUEST) >= 0) assertRequestReply(client);
        } finally {
            turns = null;
        }
    }

    private static ZLinkFrameworkRuntime start(Surface surface) {
        return startActorRelayRuntime(
                PipelinedRelaySession.class,
                (options, objects) -> {
                    if (surface.userSpot == null) return;
                    options.addRelocationStore(new InMemoryRelocationStore());
                    objects.addSpotFactory(
                            "room",
                            UserSpot.class,
                            factory -> {
                                factory.executionMode(surface.userSpot);
                                factory.recreateOnRelocation();
                            });
                });
    }

    private static void joinRoom(ZLinkFrameworkRuntime runtime) throws Exception {
        await(runtime.spotManager().getOrCreate(ROOM, "room").submit());
        await(
                runtime.actorClient()
                        .requestToActor(ACTOR, new JoinUserSpotRequest("join"))
                        .submit(String.class));
        eventually(
                () ->
                        ROOM.equals(
                                await(
                                        runtime.actorClient()
                                                .requestToActor(ACTOR, new MembershipProbe())
                                                .submit(String.class))),
                () -> "the Actor must join " + ROOM);
    }

    private static void submit(
            ZLinkFrameworkRuntime runtime, Socket client, String sequence, int index)
            throws Exception {
        String label = label(sequence, index);
        switch (sequence.charAt(index)) {
            case PUSH ->
                    await(
                            runtime.actorClient()
                                    .sendToActor(ACTOR, new OrderedSend(label))
                                    .submit());
            case STREAM_SEND ->
                    write(client, ZLinkStreamMessageKind.SEND, Optional.empty(), SEND, label);
            case STREAM_REQUEST ->
                    write(
                            client,
                            ZLinkStreamMessageKind.REQUEST,
                            Optional.of(REQUEST_SEQUENCE),
                            REQUEST,
                            label);
            default -> throw new IllegalArgumentException(sequence);
        }
    }

    private static void write(
            Socket client,
            ZLinkStreamMessageKind kind,
            Optional<Long> requestSequence,
            String packetName,
            String label)
            throws Exception {
        var header =
                new ZLinkStreamHeader(
                        kind,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        requestSequence,
                        packetName,
                        Map.of());
        client.getOutputStream()
                .write(
                        frame(
                                ZLinkStreamHeaderCodec.encode(header),
                                bytes("{\"label\":\"" + label + "\"}")));
    }

    private static ZLinkSerialExecutionQueue actorQueue(ZLinkFrameworkRuntime runtime)
            throws Exception {
        return await(
                ZLinkFrameworkRuntimeTestAccess.actors(runtime).actorRelocationLaneAsync(ACTOR));
    }

    /** The held Actor starts nothing, so each accepted message adds exactly one waiting entry. */
    private static void awaitAccepted(ZLinkSerialExecutionQueue queue, int waiting, String label)
            throws Exception {
        eventually(
                () -> ZLinkSerialExecutionQueueTestAccess.waitingApplications(queue) == waiting,
                () ->
                        "the Actor queue must accept "
                                + label
                                + ", waiting="
                                + ZLinkSerialExecutionQueueTestAccess.waitingApplications(queue));
    }

    private static void assertRequestReply(Socket client) throws Exception {
        ZLinkStreamTestFrames.Frame reply;
        do {
            reply = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        } while (reply.header().kind() == ZLinkStreamMessageKind.CONTROL);
        assertEquals(Optional.of(REQUEST_SEQUENCE), reply.header().requestSequence());
        assertEquals("\"handled\"", new String(reply.body(), StandardCharsets.UTF_8));
    }

    private static String label(String sequence, int index) {
        return index + ":" + sequence.charAt(index);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static void eventually(Callable<Boolean> condition, Supplier<String> failure)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (!condition.call()) {
            assertTrue(System.nanoTime() < deadline, failure);
            Thread.sleep(1);
        }
    }

    @ZLinkPacket(SEND)
    public record OrderedSend(String label) {}

    @ZLinkPacket(REQUEST)
    public record OrderedRequest(String label) {}

    /** Takes the next STREAM packet while a relayed request still waits for the Actor. */
    public static final class PipelinedRelaySession extends ActorRelaySession {
        public PipelinedRelaySession(ZLinkSessionContext context, ZLinkActorManager actors) {
            super(context, actors);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            var relayed = super.onDispatch(dispatch, payload);
            return REQUEST.equals(dispatch.packetName())
                    ? CompletableFuture.completedFuture(null)
                    : relayed;
        }
    }

    public static final class OrderedHandler {
        @ZLinkSpotActorSend(packetName = SEND)
        public CompletionStage<Void> send(PlayerActor actor, OrderedSend message) {
            return turns.start(message.label());
        }

        @ZLinkSpotActorRequest(packetName = REQUEST)
        public CompletionStage<String> request(PlayerActor actor, OrderedRequest message) {
            return turns.start(message.label()).thenApply(ignored -> "handled");
        }
    }

    private static final class Turns {
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private final List<String> started = new ArrayList<>();

        private synchronized CompletionStage<Void> start(String label) {
            started.add(label);
            if (started.size() > 1) return CompletableFuture.completedFuture(null);
            entered.complete(null);
            return release;
        }

        private synchronized List<String> started() {
            return List.copyOf(started);
        }
    }
}
