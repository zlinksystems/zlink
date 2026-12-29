package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.testsupport.ZLinkStreamTestFrames.readSkippingHeartbeatPings;

import org.junit.jupiter.api.RepetitionInfo;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.testsupport.ZLinkStreamTestFrames.Frame;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;
import systems.zlink.runtime.framework.FrameworkStreamOperations;
import systems.zlink.stream.connector.*;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkSessionActorRebindStreamOrderTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String MESH = "mesh";
    private static final String ACTOR = "player";
    private static final String OLD_SLOT_PROBE = "old-slot-probe";
    private static final String UNSLOTTED_PROBE = "unslotted-probe";

    @RepeatTest(40)
    void sendsUnboundBeforeReplacementBoundAndPush(RepetitionInfo repetition) throws Exception {
        var ready = new LinkedBlockingQueue<RoutingId>();
        verifyRebind(new CompletableFuture<>(), ready, repetition);
    }

    private static void verifyRebind(
            CompletableFuture<Void> releaseOldSlot,
            LinkedBlockingQueue<RoutingId> ready,
            RepetitionInfo repetition)
            throws Exception {
        var socketOwner = new ZLinkStateLane(Runnable::run);
        var replacementRegistered = new CompletableFuture<Void>();
        var replacementBeforeGate = new CompletableFuture<Void>();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, MESH);
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                node,
                                null,
                                null,
                                socketOwner,
                                (socket, rid, frames, timeout) ->
                                        holdOldPushTerminal(
                                                socket,
                                                rid,
                                                frames,
                                                timeout,
                                                releaseOldSlot,
                                                replacementBeforeGate));
                var relay = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                var create = Message.from("create")) {
            node.setRoutingId(RoutingId.from("rebind-order"));
            node.setBind("inproc://rebind-order");
            node.start();
            ZLinkTestSessionOwners.install(node);
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            var old = spots.createActor(ACTOR, 1, create);
            stream.startSessionService();
            stream.onTransportError(
                    (rid, event, code, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) ready.add(rid);
                    });
            stream.bind("tcp://127.0.0.1:0");

            var endpoint = URI.create(stream.lastEndpoint());
            var clientEndpoint = URI.create("tcp://127.0.0.1:" + relay.getLocalPort());
            var connector = newConnector(clientEndpoint);
            var firstBound = new CompletableFuture<ZLinkStreamActor>();
            var disconnected = new CompletableFuture<ZLinkStreamDisconnected>();
            var error = new CompletableFuture<ZLinkStreamError>();
            var before = new CompletableFuture<String>();
            var after = new CompletableFuture<String>();
            connector.onActorBound(actor -> complete(firstBound, actor));
            connector.onDisconnected(event -> complete(disconnected, event));
            connector.onErrorReceived(event -> complete(error, event));
            connector.on("before", packet -> complete(before, packet.actorId()));
            connector.on("after", packet -> complete(after, packet.actorId()));
            try (var upstream = new Socket(endpoint.getHost(), endpoint.getPort())) {
                upstream.setSoTimeout((int) TIMEOUT.toMillis());
                relay.setSoTimeout((int) TIMEOUT.toMillis());
                await(connector.connect().submit());
                try (var downstream = relay.accept()) {
                    var rid = ready.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    assertNotNull(rid);
                    var session =
                            new ZLinkSessionActorsRuntime(
                                    spots,
                                    observeReplacementRegistration(stream, replacementRegistered),
                                    rid,
                                    null,
                                    new ZLinkStringMessageSerializer(),
                                    null,
                                    true,
                                    ZLinkStreamCodec.RAW,
                                    null,
                                    new ZLinkLocationOptions().sessionRelocationSealTimeout(),
                                    new AtomicLong()::incrementAndGet,
                                    null,
                                    () -> true,
                                    Map.of(MESH, spots),
                                    ignored -> {});
                    var original = await(session.bind(ref(old)));
                    var initial = readSkippingHeartbeatPings(upstream);
                    assertControl(
                            initial,
                            ZLinkStreamActorControl.BOUND,
                            ZLinkStreamActorControl.bound(1, ACTOR));
                    // The server announces the binding generation right after bound on the
                    // same ordered path (Stream Connector §4.6).
                    var initialGeneration = readSkippingHeartbeatPings(upstream);
                    assertControl(
                            initialGeneration,
                            ZLinkStreamActorControl.GENERATION,
                            ZLinkStreamActorControl.generation(1, 1));
                    forward(downstream, initial, initialGeneration);
                    var handle = await(firstBound);
                    assertEquals(ACTOR, handle.actorId());

                    try (var frame = pushFrame("before")) {
                        assertTrue(
                                spots.sendLocalActorBoundSession(
                                        old, List.of(frame), SendFlags.DONT_WAIT));
                    }
                    var beforeFrame = readSkippingHeartbeatPings(upstream);
                    assertEquals(1, beforeFrame.header().actorSlot().orElseThrow());
                    forward(downstream, beforeFrame);
                    assertEquals(ACTOR, await(before));
                    assertEquals(ZLinkStreamConnectionState.CONNECTED, connector.state());

                    ZLinkBackendActorRef next;
                    ZLinkSessionActor replacement;
                    boolean bindWaitedForOldSlot;
                    try (var unslotted = Message.from(UNSLOTTED_PROBE)) {
                        var probeHeader =
                                new ZLinkStreamHeader("lane-probe", Map.of(), Optional.empty());
                        assertTrue(
                                stream.send(
                                        rid, probeHeader, List.of(unslotted), SendFlags.DONT_WAIT));
                        assertEquals(
                                "lane-probe", readSkippingHeartbeatPings(upstream).header().name());

                        var oldPush = sendPush(spots, old, OLD_SLOT_PROBE);
                        try {
                            assertFalse(oldPush.toCompletableFuture().isDone());
                            try (var other = new Socket(endpoint.getHost(), endpoint.getPort())) {
                                other.setSoTimeout((int) TIMEOUT.toMillis());
                                var otherRid =
                                        ready.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                                assertNotNull(otherRid);
                                assertTrue(
                                        stream.send(
                                                otherRid,
                                                probeHeader,
                                                List.of(unslotted),
                                                SendFlags.DONT_WAIT));
                                assertEquals(
                                        "lane-probe",
                                        readSkippingHeartbeatPings(other).header().name());
                            }
                            var unslottedPush =
                                    stream.sendAsync(
                                            rid,
                                            new ZLinkStreamHeader(
                                                    UNSLOTTED_PROBE, Map.of(), Optional.empty()),
                                            List.of(unslotted));
                            assertFalse(unslottedPush.toCompletableFuture().isDone());
                            await(spots.destroyActor(old, TIMEOUT));
                            next = spots.createActor(ACTOR, 2, create);
                            var pending = session.bind(ref(next));
                            await(replacementRegistered);
                            bindWaitedForOldSlot = !pending.toCompletableFuture().isDone();
                            assertFalse(
                                    replacementBeforeGate.isDone(),
                                    "replacement BOUND reached Core while the old slot was held");
                            releaseOldSlot.complete(null);
                            replacement = await(pending);
                            await(oldPush);
                            await(unslottedPush);
                        } finally {
                            releaseOldSlot.complete(null);
                        }
                    }
                    assertNotSame(original, replacement);
                    assertEquals(replacement, session.find(ACTOR).orElseThrow());

                    await(sendPush(spots, next, "after"));
                    var wire = new ArrayList<Frame>(6);
                    for (int i = 0; i < 6; i++) {
                        wire.add(readSkippingHeartbeatPings(upstream));
                    }
                    var actorFrames =
                            wire.stream()
                                    .filter(frame -> !UNSLOTTED_PROBE.equals(frame.header().name()))
                                    .toList();
                    assertEquals(
                            List.of(
                                    OLD_SLOT_PROBE,
                                    ZLinkStreamActorControl.UNBOUND,
                                    ZLinkStreamActorControl.BOUND,
                                    ZLinkStreamActorControl.GENERATION,
                                    "after"),
                            actorFrames.stream().map(frame -> frame.header().name()).toList());
                    var first = actorFrames.get(1);
                    var second = actorFrames.get(2);
                    var secondGeneration = actorFrames.get(3);
                    var afterFrame = actorFrames.get(4);
                    assertEquals(1, actorFrames.getFirst().header().actorSlot().orElseThrow());
                    assertControl(
                            first,
                            ZLinkStreamActorControl.UNBOUND,
                            ZLinkStreamActorControl.unbound(1));
                    assertControl(
                            second,
                            ZLinkStreamActorControl.BOUND,
                            ZLinkStreamActorControl.bound(2, ACTOR));
                    assertControl(
                            secondGeneration,
                            ZLinkStreamActorControl.GENERATION,
                            ZLinkStreamActorControl.generation(2, 1));
                    assertEquals(2, afterFrame.header().actorSlot().orElseThrow());
                    assertEquals("after", afterFrame.header().name());
                    assertTrue(bindWaitedForOldSlot);

                    // Relay the controls and new push in the order observed on the Core TCP peer.
                    forward(downstream, first, second, secondGeneration, afterFrame);
                    assertEquals(ACTOR, await(after));
                    assertEquals(ZLinkStreamConnectionState.CONNECTED, connector.state());
                    assertFalse(handle.isBound());
                    assertFalse(disconnected.isDone());
                    assertFalse(error.isDone());
                    System.out.printf(
                            "rebind %d wire=%s,%s connector=%s pushReceived=true%n",
                            repetition.getCurrentRepetition(),
                            first.header().name(),
                            second.header().name(),
                            connector.state());
                }
            } finally {
                await(connector.close().submit());
            }
        }
    }

    private static ZLinkStreamConnector newConnector(URI endpoint) {
        return ZLinkStreamConnectorFactory.create(
                new ZLinkStreamConnectorOptions(
                        endpoint,
                        ZLinkStreamDispatchMode.IMMEDIATE,
                        Duration.ofSeconds(30),
                        3,
                        TIMEOUT,
                        false,
                        Duration.ofSeconds(1),
                        TIMEOUT,
                        false,
                        Duration.ofMillis(250),
                        TIMEOUT,
                        2.0));
    }

    private static ActorRef ref(ZLinkBackendActorRef actor) {
        return new ActorRef(actor.actorId(), actor.generation(), MESH, actor.nodeRid());
    }

    private static CompletionStage<Void> sendPush(
            ZLinkJavaRawSpotNode spots, ZLinkBackendActorRef actor, String name) {
        try (var frame = pushFrame(name)) {
            return spots.sendLocalActorBoundSessionAsync(actor, List.of(frame));
        }
    }

    private static Message pushFrame(String name) {
        var header = new ZLinkStreamHeader(name, Map.of(), Optional.empty());
        return Message.from(
                ZLinkStreamFrameCodec.encode(header, name.getBytes(StandardCharsets.UTF_8)));
    }

    private static CompletionStage<Void> holdOldPushTerminal(
            StreamSocket socket,
            RoutingId rid,
            List<Message> frames,
            Duration timeout,
            CompletableFuture<Void> release,
            CompletableFuture<Void> replacementBeforeGate) {
        var frame = ZLinkStreamFrameCodec.tryDecode(frames.getFirst().toByteArray()).orElseThrow();
        var header = ZLinkStreamHeaderCodec.decodeOrPlain(frame.header());
        if (ZLinkStreamActorControl.BOUND.equals(header.name())
                && Arrays.equals(frame.body(), ZLinkStreamActorControl.bound(2, ACTOR))
                && !release.isDone()) {
            replacementBeforeGate.complete(null);
        }
        var admission = FrameworkStreamOperations.send(socket, rid, frames, timeout);
        return OLD_SLOT_PROBE.equals(header.name())
                ? admission.thenCompose(ignored -> release)
                : admission;
    }

    private static ZLinkBackendStreamSocket observeReplacementRegistration(
            ZLinkJavaStreamSocket stream, CompletableFuture<Void> registered) {
        return (ZLinkBackendStreamSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendStreamSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendStreamSocket.class},
                        (proxy, method, arguments) -> {
                            Object result;
                            try {
                                result = method.invoke(stream, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                            if (method.getName().equals("admitActorBound")
                                    && Arrays.equals(
                                            ((Message) arguments[2]).toByteArray(),
                                            ZLinkStreamActorControl.bound(2, ACTOR))) {
                                // The BOUND call returns after registering both RID items.
                                registered.complete(null);
                            }
                            return result;
                        });
    }

    private static void assertControl(Frame frame, String name, byte[] body) {
        assertEquals(name, frame.header().name());
        assertArrayEquals(body, frame.body());
    }

    private static void forward(Socket downstream, Frame... frames) throws Exception {
        var output = new ByteArrayOutputStream();
        for (var frame : frames) {
            output.write(ZLinkStreamFrameCodec.encode(frame.headerBytes(), frame.body()));
        }
        output.writeTo(downstream.getOutputStream());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static <T> CompletionStage<Void> complete(CompletableFuture<T> future, T value) {
        future.complete(value);
        return CompletableFuture.completedFuture(null);
    }
}
