package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

final class ZLinkJavaBoundSessionSendSourceAcceptanceTest {
    private static final String ACTOR_ID = "actor-1";
    private static final long ACTOR_GENERATION = 3L;
    private static final long AUTHORITY_OWNER_GEN = 4L;
    private static final long ACTOR_LEASE_GEN = 1L;
    private static final long BINDING_GEN = 2L;
    private static final String SESSION_OWNER_ID = "session-owner-1";
    private static final long INITIAL_SESSION_LEASE_GEN = 10L;
    private static final String TARGET_OWNER_ID = "target-owner-1";
    private static final long TARGET_LEASE_GEN = 20L;
    private static final RoutingId SESSION_RID = RoutingId.from("session-1");

    private record Fixture(
            ZLinkJavaRawMeshNode source,
            ZLinkJavaRawMeshNode target,
            ZLinkBackendActorRef actorRef,
            ZLinkServiceM6BWireCodec.ActorRouteFence actorFence,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner) {}

    @FunctionalInterface
    private interface ActorHandler {
        boolean handle(
                ZLinkInternalMeshNode.PeerAuthorityFence acceptedSource,
                ZLinkServiceM6BWireCodec.ActorMessage header,
                Supplier<WireRecord> acceptedJournalRecord,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure);
    }

    private static ZLinkInternalSpotNode.RelocationStagingIngressHandler actorHandler(
            ActorHandler handler) {
        return new ZLinkInternalSpotNode.RelocationStagingIngressHandler() {
            @Override
            public boolean handleSpot(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.SpotMessage header,
                    MetadataFrame metadata,
                    Supplier<WireRecord> acceptedJournalRecord,
                    int acceptedJournalRecordSizeHint,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure) {
                return false;
            }

            @Override
            public boolean handleActor(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.ActorMessage header,
                    Supplier<WireRecord> acceptedJournalRecord,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure) {
                return handler.handle(
                        source, header, acceptedJournalRecord, parts, contentType, reply, failure);
            }
        };
    }

    private static Fixture connect(ZLinkJavaRawMeshNode source, ZLinkJavaRawMeshNode target)
            throws Exception {
        start(source, "session");
        start(target, "actor");
        source.preparePeerConnectionAsync(
                        target.advertisedEndpoint(),
                        target.routingId(),
                        target.lifecycleGeneration(),
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        Duration.ofSeconds(30))
                .toCompletableFuture()
                .get(30, TimeUnit.SECONDS);

        var actorRef = new ZLinkBackendActorRef(target.routingId(), ACTOR_ID, ACTOR_GENERATION);
        var actorFence =
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        actorRef,
                        target.lifecycleGeneration(),
                        AUTHORITY_OWNER_GEN,
                        ACTOR_LEASE_GEN);
        var sourceSpot = (ZLinkJavaRawSpotNode) source.spotNode();
        sourceSpot.observeActorAuthority(
                actorRef, AUTHORITY_OWNER_GEN, ACTOR_LEASE_GEN, target.lifecycleGeneration());

        var targetOwner =
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        target.routingId(),
                        target.lifecycleGeneration(),
                        TARGET_OWNER_ID,
                        TARGET_LEASE_GEN);
        return new Fixture(source, target, actorRef, actorFence, targetOwner);
    }

    private static ZLinkJavaRawSpotNode.ActorSessionBinding installBinding(
            Fixture f, long sessionLeaseGeneration, long bindingGeneration, RoutingId sessionRid) {
        var binding =
                new ZLinkJavaRawSpotNode.ActorSessionBinding(
                        f.source().routingId(),
                        f.source().lifecycleGeneration(),
                        SESSION_OWNER_ID,
                        sessionLeaseGeneration,
                        sessionRid,
                        f.actorRef(),
                        f.target().lifecycleGeneration(),
                        bindingGeneration,
                        AUTHORITY_OWNER_GEN,
                        ACTOR_LEASE_GEN,
                        true);
        ((ZLinkJavaRawSpotNode) f.target().spotNode())
                .installActorBinding(binding, new ZLinkBoundSessionSequence());
        return binding;
    }

    private static List<Message> streamParts(String packetName, String body) {
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        return List.of(
                Message.from(ZLinkStreamHeaderCodec.encode(header)),
                Message.from(body.getBytes(StandardCharsets.UTF_8)));
    }

    private static List<Message> disconnectParts(Fixture f) {
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME,
                        Map.of());
        var identity =
                new ZLinkSessionDisconnected(
                        f.source().routingId(), f.source().lifecycleGeneration(), BINDING_GEN);
        return List.of(
                Message.from(ZLinkStreamHeaderCodec.encode(header)),
                Message.from(identity.encode()));
    }

    private static void start(ZLinkJavaRawMeshNode node, String id) {
        node.setRoutingId(RoutingId.from("zl291-" + id + "-" + System.nanoTime()));
        node.setBind("inproc://zl291-" + id + "-" + System.nanoTime());
        node.start();
    }

    private static ZLinkInternalMeshNode.PeerAuthorityResolver missingSenderResolver(
            Fixture f, AtomicInteger senderResolveCalls) {
        return new ZLinkInternalMeshNode.PeerAuthorityResolver() {
            @Override
            public boolean managesLocalOwner() {
                return true;
            }

            @Override
            public Optional<ZLinkInternalMeshNode.PeerAuthorityFence> resolveSelf(
                    RoutingId nodeRid, long lifecycleGeneration) {
                if (f.target().routingId().equals(nodeRid)) {
                    return Optional.of(f.targetOwner());
                }
                return Optional.empty();
            }

            @Override
            public CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> resolve(
                    String meshName, RoutingId nodeRid, long lifecycleGeneration) {
                if (f.target().routingId().equals(nodeRid)) {
                    return CompletableFuture.completedFuture(Optional.of(f.targetOwner()));
                }
                senderResolveCalls.incrementAndGet();
                return CompletableFuture.completedFuture(Optional.empty());
            }
        };
    }

    @Test
    void boundSessionSendAndDisconnectAcceptedWhenSenderLeaseMissing() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var f = connect(source, target);
            installBinding(f, INITIAL_SESSION_LEASE_GEN, BINDING_GEN, SESSION_RID);

            var senderResolveCalls = new AtomicInteger();
            target.setPeerAuthorityResolver(missingSenderResolver(f, senderResolveCalls));

            var observed = new CopyOnWriteArrayList<String>();
            var sendSource = new AtomicReference<ZLinkInternalMeshNode.PeerAuthorityFence>();
            var disconnectSource = new AtomicReference<ZLinkInternalMeshNode.PeerAuthorityFence>();
            var done = new CountDownLatch(2);

            ((ZLinkJavaRawSpotNode) target.spotNode())
                    .setRelocationStagingIngressHandler(
                            actorHandler(
                                    (acceptedSource, header, jr, parts, ct, reply, failure) -> {
                                        try {
                                            if (!header.request()) {
                                                sendSource.set(acceptedSource);
                                                observed.add("send");
                                            } else {
                                                disconnectSource.set(acceptedSource);
                                                observed.add("disconnect");
                                                reply.accept(
                                                        List.of(
                                                                Message.from(
                                                                        "ack"
                                                                                .getBytes(
                                                                                        StandardCharsets
                                                                                                .UTF_8))));
                                            }
                                            done.countDown();
                                            return true;
                                        } finally {
                                            Message.closeAll(parts);
                                        }
                                    }));

            var sendParts = streamParts("Relay1", "{}");
            try {
                source.sendBoundActor(f.actorRef(), SESSION_RID, BINDING_GEN, 1L, sendParts)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(sendParts);
            }

            var discParts = disconnectParts(f);
            List<Message> reply;
            try {
                reply =
                        source.spotNode()
                                .requestToActor(
                                        f.actorFence(),
                                        discParts,
                                        SendFlags.NONE,
                                        Duration.ofSeconds(30),
                                        new CompletableFuture<>())
                                .toCompletableFuture()
                                .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(discParts);
            }

            try {
                assertTrue(done.await(30, TimeUnit.SECONDS));
                assertEquals(0, senderResolveCalls.get());
                assertEquals(List.of("send", "disconnect"), observed);
                assertEquals(
                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                source.routingId(),
                                source.lifecycleGeneration(),
                                SESSION_OWNER_ID,
                                INITIAL_SESSION_LEASE_GEN),
                        sendSource.get());
                assertEquals(f.targetOwner(), disconnectSource.get());
                assertEquals(1, reply.size());
                assertEquals("ack", new String(reply.get(0).toByteArray(), StandardCharsets.UTF_8));
            } finally {
                Message.closeAll(reply);
            }
        }
    }

    @Test
    void boundSessionSendRecordsRefreshedSessionOwnerLeaseFromCurrentBindingSnapshot()
            throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var f = connect(source, target);
            installBinding(f, INITIAL_SESSION_LEASE_GEN, BINDING_GEN, SESSION_RID);
            // Update the Actor's binding copy to a refreshed session owner lease generation.
            installBinding(f, 15L, BINDING_GEN, SESSION_RID);

            var senderResolveCalls = new AtomicInteger();
            target.setPeerAuthorityResolver(missingSenderResolver(f, senderResolveCalls));

            var capturedSource = new AtomicReference<ZLinkInternalMeshNode.PeerAuthorityFence>();
            var arrived = new CountDownLatch(1);
            ((ZLinkJavaRawSpotNode) target.spotNode())
                    .setRelocationStagingIngressHandler(
                            actorHandler(
                                    (acceptedSource, header, jr, parts, ct, reply, failure) -> {
                                        try {
                                            capturedSource.set(acceptedSource);
                                            arrived.countDown();
                                            return true;
                                        } finally {
                                            Message.closeAll(parts);
                                        }
                                    }));

            var sendParts = streamParts("RelayRefreshed", "{}");
            try {
                source.sendBoundActor(f.actorRef(), SESSION_RID, BINDING_GEN, 1L, sendParts)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(sendParts);
            }

            assertTrue(arrived.await(30, TimeUnit.SECONDS));
            assertEquals(0, senderResolveCalls.get());
            assertNotNull(capturedSource.get());
            assertEquals(15L, capturedSource.get().ownerLeaseGeneration());
            assertEquals(SESSION_OWNER_ID, capturedSource.get().ownerId());
        }
    }

    @Test
    void boundSessionSendWithMismatchedIdentityOrUnboundFallsThroughToStore() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var f = connect(source, target);
            installBinding(f, INITIAL_SESSION_LEASE_GEN, BINDING_GEN, SESSION_RID);

            var senderResolveCalls = new AtomicInteger();
            var threeLookups = new CountDownLatch(3);
            target.setPeerAuthorityResolver(
                    new ZLinkInternalMeshNode.PeerAuthorityResolver() {
                        @Override
                        public boolean managesLocalOwner() {
                            return true;
                        }

                        @Override
                        public Optional<ZLinkInternalMeshNode.PeerAuthorityFence> resolveSelf(
                                RoutingId nodeRid, long lifecycleGeneration) {
                            if (f.target().routingId().equals(nodeRid)) {
                                return Optional.of(f.targetOwner());
                            }
                            return Optional.empty();
                        }

                        @Override
                        public CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>
                                resolve(
                                        String meshName,
                                        RoutingId nodeRid,
                                        long lifecycleGeneration) {
                            if (f.target().routingId().equals(nodeRid)) {
                                return CompletableFuture.completedFuture(
                                        Optional.of(f.targetOwner()));
                            }
                            senderResolveCalls.incrementAndGet();
                            threeLookups.countDown();
                            return CompletableFuture.completedFuture(Optional.empty());
                        }
                    });

            var acceptedCount = new AtomicInteger();
            ((ZLinkJavaRawSpotNode) target.spotNode())
                    .setRelocationStagingIngressHandler(
                            actorHandler(
                                    (acceptedSource, header, jr, parts, ct, reply, failure) -> {
                                        acceptedCount.incrementAndGet();
                                        Message.closeAll(parts);
                                        return true;
                                    }));

            // 1) Wrong bindingGeneration
            var p1 = streamParts("WrongBindingGen", "{}");
            try {
                source.sendBoundActor(f.actorRef(), SESSION_RID, BINDING_GEN + 1, 1L, p1)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(p1);
            }

            // 2) Wrong sessionRid
            var p2 = streamParts("WrongSession", "{}");
            try {
                source.sendBoundActor(
                                f.actorRef(), RoutingId.from("other-session"), BINDING_GEN, 1L, p2)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(p2);
            }

            // 3) Unbound ActorSend (must still go through Store)
            var p3 = streamParts("UnboundSend", "{}");
            try {
                source.spotNode()
                        .sendToActorAsync(f.actorFence(), p3)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(p3);
            }

            assertTrue(threeLookups.await(30, TimeUnit.SECONDS));
            assertEquals(3, senderResolveCalls.get());
            assertEquals(0, acceptedCount.get());
        }
    }

    @Test
    void fastPathBoundSessionSendAndDisconnectStayBehindEarlierMessageWaitingOnStore()
            throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var f = connect(source, target);
            installBinding(f, INITIAL_SESSION_LEASE_GEN, BINDING_GEN, SESSION_RID);

            var storeEntered = new CountDownLatch(1);
            var targetAuthorityReads = new CountDownLatch(3);
            var releaseStore =
                    new CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>();
            var senderResolveCalls = new AtomicInteger();
            target.setPeerAuthorityResolver(
                    new ZLinkInternalMeshNode.PeerAuthorityResolver() {
                        @Override
                        public boolean managesLocalOwner() {
                            return false;
                        }

                        @Override
                        public Optional<ZLinkInternalMeshNode.PeerAuthorityFence> resolveSelf(
                                RoutingId nodeRid, long lifecycleGeneration) {
                            return Optional.empty();
                        }

                        @Override
                        public CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>
                                resolve(
                                        String meshName,
                                        RoutingId nodeRid,
                                        long lifecycleGeneration) {
                            if (f.target().routingId().equals(nodeRid)) {
                                targetAuthorityReads.countDown();
                                return CompletableFuture.completedFuture(
                                        Optional.of(f.targetOwner()));
                            }
                            senderResolveCalls.incrementAndGet();
                            storeEntered.countDown();
                            return releaseStore;
                        }
                    });

            var observed = Collections.synchronizedList(new ArrayList<String>());
            var allDelivered = new CountDownLatch(3);
            ((ZLinkJavaRawSpotNode) target.spotNode())
                    .setRelocationStagingIngressHandler(
                            actorHandler(
                                    (acceptedSource, header, jr, parts, ct, reply, failure) -> {
                                        try {
                                            if (header.request()) {
                                                observed.add("disconnect");
                                                reply.accept(
                                                        List.of(
                                                                Message.from(
                                                                        "ack"
                                                                                .getBytes(
                                                                                        StandardCharsets
                                                                                                .UTF_8))));
                                            } else if (header.boundSession() != null) {
                                                observed.add("FastBoundSend");
                                            } else {
                                                observed.add("StoreWaitSend");
                                            }
                                            allDelivered.countDown();
                                            return true;
                                        } finally {
                                            Message.closeAll(parts);
                                        }
                                    }));

            // 1) Unbound ActorSend waits on Store.
            var p1 = streamParts("StoreWaitSend", "{}");
            try {
                source.spotNode()
                        .sendToActorAsync(f.actorFence(), p1)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(p1);
            }
            assertTrue(storeEntered.await(30, TimeUnit.SECONDS));

            // 2) Fast-path bound session Send arrives while (1) is waiting on Store.
            var p2 = streamParts("FastBoundSend", "{}");
            try {
                source.sendBoundActor(f.actorRef(), SESSION_RID, BINDING_GEN, 1L, p2)
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                Message.closeAll(p2);
            }

            // 3) Disconnect arrives after (2).
            var discParts = disconnectParts(f);
            CompletableFuture<List<Message>> discFuture;
            try {
                discFuture =
                        source.spotNode()
                                .requestToActor(
                                        f.actorFence(),
                                        discParts,
                                        SendFlags.NONE,
                                        Duration.ofSeconds(30),
                                        new CompletableFuture<>())
                                .toCompletableFuture();
            } finally {
                Message.closeAll(discParts);
            }

            assertTrue(
                    targetAuthorityReads.await(30, TimeUnit.SECONDS),
                    "fast-path Send and disconnect must reach target ingress queue");
            assertTrue(
                    observed.isEmpty(), "fast-path Send/disconnect must not overtake Store wait");
            assertEquals(1, senderResolveCalls.get());

            releaseStore.complete(
                    Optional.of(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    source.routingId(),
                                    source.lifecycleGeneration(),
                                    "other-owner",
                                    1L)));

            var discReply = discFuture.get(30, TimeUnit.SECONDS);
            Message.closeAll(discReply);
            assertTrue(allDelivered.await(30, TimeUnit.SECONDS));
            assertEquals(1, senderResolveCalls.get());
            assertEquals(List.of("StoreWaitSend", "FastBoundSend", "disconnect"), observed);
        }
    }
}
