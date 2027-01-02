package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture.decode;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkStandaloneActorRelocationLateIngressTest {
    private static final String MESH = "aggregate-membership";
    private static final String ACTOR_ID = "restored-player";
    private static final long WAIT_SECONDS = 5;

    @Test
    void lateIngressIsAdmittedToPreparedActorBeforePublication() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh(MESH)
                        .listen("inproc://aggregate-membership-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            host);
            var owner =
                    new ZLinkStandaloneActorRelocationStagingOwner(
                            spots.primaryNode(),
                            spots.actorSessions(),
                            new ZLinkRelocationAdapterRegistry(
                                    options.registration(), ZLinkHandlerActivator.reflection()),
                            spots,
                            MESH);
            var id = UUID.randomUUID();
            var request =
                    new ZLinkStandaloneActorRelocationStagingOwner.Request(
                            id,
                            ACTOR_ID,
                            "player",
                            7,
                            11,
                            false,
                            spots.primaryNode().entrySpot().spotId());
            var root =
                    decode(
                            ZLinkCanonicalActorRelocationEnvelope.encode(
                                    id, ACTOR_ID, 7, 11, false, new byte[0], List.of()));
            var staged = owner.stage(request, root).toCompletableFuture().join();
            var backlog =
                    owner.closeDurableBacklog(
                            staged,
                            root,
                            (lane, record) -> CompletableFuture.completedFuture(null));
            var failure = new CompletableFuture<Throwable>();
            var reply = new CompletableFuture<List<byte[]>>();
            assertTrue(
                    owner.acceptIngress(
                            staged,
                            ZLinkAcceptedJournalTestRecords.actor(
                                    ACTOR_ID,
                                    1,
                                    Probe.class.getSimpleName(),
                                    Map.of(),
                                    "{\"value\":\"late\"}".getBytes(StandardCharsets.UTF_8)),
                            parts -> {
                                try {
                                    reply.complete(
                                            parts.stream().map(Message::toByteArray).toList());
                                } finally {
                                    parts.forEach(Message::close);
                                }
                            },
                            failure::complete));
            var terminal = owner.drainDurableBacklog(backlog).toCompletableFuture().join();
            try {
                assertFalse(
                        failure.isDone(),
                        "accepted late ingress failed before publication: " + failure.getNow(null));
                assertFalse(
                        terminal.toCompletableFuture().isDone(),
                        "prepared FIFO must stay closed before publication");
            } finally {
                owner.setCommittedAuthority(
                        staged,
                        systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess
                                .committed(
                                        systems.zlink.framework.runtime.locations
                                                .ZLinkAuthorityKeyCodec.actor(ACTOR_ID),
                                        new systems.zlink.framework.runtime.internal.locations
                                                .ZLinkLocationOwnerToken("owner", 1)));
                owner.publishHidden(backlog, 11).toCompletableFuture().join();
                owner.openAdmission(staged);
                terminal.toCompletableFuture()
                        .get(WAIT_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
            }
            var parts = reply.get(WAIT_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, parts.size());
            var frame = ZLinkStreamFrameCodec.tryDecode(parts.getFirst());
            assertTrue(
                    frame.isPresent(),
                    () ->
                            "staged Actor reply must contain a STREAM frame, bytes="
                                    + HexFormat.of().formatHex(parts.getFirst()));
            var header = ZLinkStreamHeaderCodec.decodeOrPlain(frame.orElseThrow().header());
            assertEquals(ZLinkStreamMessageKind.RESPONSE, header.kind());
            assertEquals(ZLinkStreamCodec.JSON, header.codec());
            assertEquals("", header.packetName());
            try (Message payload = Message.from(frame.orElseThrow().body())) {
                assertEquals(
                        "late",
                        new ZLinkJsonMessageSerializer()
                                .deserializeBorrowed(payload.dataBuffer(), String.class));
            }
            assertFalse(failure.isDone());
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(Handler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Probe(String value) {}

    public static final class Handler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Probe, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, Probe request) {
            return CompletableFuture.completedFuture(request.value());
        }
    }
}
