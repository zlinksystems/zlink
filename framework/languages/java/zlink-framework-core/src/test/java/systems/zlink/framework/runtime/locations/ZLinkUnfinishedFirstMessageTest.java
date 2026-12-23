package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.locations.ZLinkEndedOwnerFixture.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkInstanceSpotFactoryBuilder;
import systems.zlink.framework.configuration.ZLinkMeshNodeBuilder;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * An Instance Spot whose host ended before the first message completed (location runtime §6.1,
 * §7.1): the next Instance intent message creates the ID again and the old message never runs.
 */
final class ZLinkUnfinishedFirstMessageTest {
    private static final RoutingId ENDED_RID = RoutingId.from("ended-host");
    private static final RoutingId HOST_RID = RoutingId.from("next-host");
    private static final String ID = "unfinished";
    private static final String KEY = ZLinkAuthorityKeyCodec.spot(ID);
    private static final String OLD_MESSAGE = "old-message";
    private static final AtomicInteger factories = new AtomicInteger();
    private static final List<String> handled = new CopyOnWriteArrayList<>();
    private static final Map<String, CompletableFuture<Void>> gates = new ConcurrentHashMap<>();

    enum Policy {
        DISABLED,
        RECREATE,
        SNAPSHOT;

        void apply(ZLinkInstanceSpotFactoryBuilder<Instance> factory) {
            switch (this) {
                case DISABLED -> factory.disableRelocation();
                case RECREATE -> factory.recreateOnRelocation();
                case SNAPSHOT -> factory.preserveStateWith(Adapter.class);
            }
        }
    }

    private final ZLinkEndedOwnerFixture fixture = new ZLinkEndedOwnerFixture();

    @BeforeEach
    void reset() {
        factories.set(0);
        handled.clear();
        gates.clear();
    }

    private static Consumer<ZLinkMeshNodeBuilder> server(Policy policy) {
        return mesh ->
                mesh.objects()
                        .server()
                        .addInstanceSpotFactory(TYPE, Instance.class, policy::apply)
                        .addInstanceSpotFactory(
                                "other", Other.class, factory -> factory.disableRelocation());
    }

    private static CompletionStage<Reply> request(
            ZLinkFrameworkRuntime host, String id, String value) {
        return host.route()
                .requestToSpot(id, new Probe(value))
                .instanceSpot(TYPE)
                .inMesh(MESH)
                .timeout(Duration.ofSeconds(10))
                .submit(Reply.class);
    }

    private ZLinkAuthoritySnapshot endedSpot() {
        return fixture.ended(
                ZLinkPlacementObjectKind.INSTANCE_SPOT, ID, ENDED_RID, Optional.of(OLD_MESSAGE));
    }

    private void assertUnchanged(ZLinkAuthoritySnapshot before) {
        assertEquals(before.storeVersion(), fixture.authority(KEY).storeVersion());
        assertEquals(1, fixture.activeSlots(before.allocation().descriptor().rid(), false));
    }

    @ParameterizedTest
    @EnumSource(Policy.class)
    void theIdOfAnEndedHostIsFreeAfterTheReleaseWait(Policy policy) throws Exception {
        var ended = endedSpot();
        try (var host = fixture.start(HOST_RID, server(policy))) {
            // A request that is refused during the wait leaves nothing of its own.
            for (int attempt = 0; attempt < 3; attempt++) {
                assertUnavailable(request(host, ID, "refused"));
                assertUnchanged(ended);
                assertEquals(Set.of(OLD_MESSAGE), fixture.messages.references());
            }
            fixture.endReleaseWait();

            // Only an Instance intent starts the release.
            assertUnavailable(
                    host.route()
                            .requestToSpot(ID, new Probe("ordinary"))
                            .inMesh(MESH)
                            .submit(Reply.class));
            await(host.spotManager().find(ID));
            assertUnchanged(ended);
            assertEquals(0, factories.get());

            var reply = await(request(host, ID, "next"));
            assertTrue(reply.generation() > ended.objectGeneration());
            assertEquals(1, factories.get());
            assertEquals(0, fixture.activeSlots(ENDED_RID, false));
            fixture.awaitNoMessages();
            assertEquals(List.of("next"), handled);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aStoredMessageThatCannotBeDeletedDoesNotFailTheRequest(boolean fails) throws Exception {
        endedSpot();
        fixture.messages.answerDelete(
                OLD_MESSAGE,
                fails
                        ? CompletableFuture.failedFuture(new IllegalStateException("delete failed"))
                        : new CompletableFuture<>());
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            assertUnavailable(request(host, ID, "refused"));
            fixture.endReleaseWait();
            await(request(host, ID, "next"));
            assertEquals(List.of("next"), handled);
            assertTrue(fixture.messages.references().contains(OLD_MESSAGE));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aReleaseWithoutAnAnswerKeepsTheStoredMessage(boolean applied) throws Exception {
        var ended = endedSpot();
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            assertUnavailable(request(host, ID, "refused"));
            fixture.endReleaseWait();
            fixture.store.loseRelease(KEY, applied);
            failure(request(host, ID, "unanswered"));
            assertTrue(fixture.store.faultsUsed());
            if (applied) assertInstanceOf(ZLinkAuthorityMissing.class, fixture.read(KEY));
            else assertUnchanged(ended);
            assertEquals(Set.of(OLD_MESSAGE), fixture.messages.references());

            var reply = await(request(host, ID, "next"));
            assertTrue(reply.generation() > ended.objectGeneration());
            assertEquals(List.of("next"), handled);
        }
    }

    @Test
    void aReservationWithoutAnAnswerKeepsItsStoredMessage() throws Exception {
        var gate = new CompletableFuture<Void>();
        gates.put("first", gate);
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            fixture.store.loseReservation(KEY, true);
            var first = request(host, ID, "first");
            awaitHandled("first");
            assertTrue(fixture.store.faultsUsed());
            assertEquals(
                    fixture.messages.references(),
                    Set.of(storedMessage(fixture.authority(KEY)).orElseThrow()));
            gate.complete(null);
            await(first);
            fixture.awaitNoMessages();
            assertEquals(1, factories.get());
            assertEquals(List.of("first"), handled);
        }
    }

    @Test
    void aReservationThatMayStillArriveKeepsItsStoredMessage() throws Exception {
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            fixture.store.loseReservation(KEY, false);
            failure(request(host, ID, "lost"));
            assertTrue(fixture.store.faultsUsed());
            assertInstanceOf(ZLinkAuthorityMissing.class, fixture.read(KEY));
            assertEquals(1, fixture.messages.references().size());
            assertEquals(0, factories.get());
        }
    }

    @Test
    void aFailureBeforeTheReservationIsWrittenLeavesNoMessage() throws Exception {
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            for (int attempt = 0; attempt < 3; attempt++) {
                fixture.messages.afterNextPut(() -> fixture.store.failNextRead(KEY));
                failure(request(host, ID, "refused"));
                assertTrue(fixture.store.faultsUsed());
                assertEquals(Set.of(), fixture.messages.references());
            }
            await(request(host, ID, "next"));
            assertEquals(List.of("next"), handled);
        }
    }

    /** The host loses its lease and gets a new one while its first handler still runs. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anOldHandlerThatEndsLateChangesNothing(boolean storedMessageExpired) throws Exception {
        var oldGate = new CompletableFuture<Void>();
        var newGate = new CompletableFuture<Void>();
        gates.put("old", oldGate);
        gates.put("new", newGate);
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            try {
                var old = request(host, ID, "old");
                awaitHandled("old");
                var ended = fixture.authority(KEY);
                var stored = storedMessage(ended).orElseThrow();
                fixture.replaceOwnerLease(host);
                if (storedMessageExpired) fixture.messages.expireAll();

                assertUnavailable(request(host, ID, "refused"));
                assertUnchanged(ended);
                assertEquals(
                        storedMessageExpired ? Set.of() : Set.of(stored),
                        fixture.messages.references());
                fixture.endReleaseWait();
                var next = request(host, ID, "new");
                awaitHandled("new");
                var current = fixture.authority(KEY);
                assertTrue(current.objectGeneration() > ended.objectGeneration());
                var message = storedMessage(current).orElseThrow();
                assertEquals(Set.of(message), fixture.messages.references());

                oldGate.complete(null);
                // Its own timeout ends the old request if the ended activation cannot answer.
                old.toCompletableFuture()
                        .handle((reply, failure) -> null)
                        .get(20, TimeUnit.SECONDS);
                assertEquals(current.storeVersion(), fixture.authority(KEY).storeVersion());
                assertEquals(Set.of(message), fixture.messages.references());

                newGate.complete(null);
                assertEquals(current.objectGeneration(), await(next).generation());
                fixture.awaitNoMessages();
                assertEquals(List.of("old", "new"), handled);
            } finally {
                oldGate.complete(null);
                newGate.complete(null);
            }
        }
    }

    /** Location runtime §5: the lease ended, and the host has no new one yet. */
    @Test
    void aMessageDoesNotJoinWhileTheHostHasNoOwnerLease() throws Exception {
        var gate = new CompletableFuture<Void>();
        gates.put("old", gate);
        try (var host =
                fixture.start(ZLinkEndedInstanceIntentTest.TARGET_RID, server(Policy.DISABLED))) {
            fixture.keepObservedLeases();
            try (var sender = fixture.start(HOST_RID, mesh -> mesh.objects().client())) {
                ZLinkEndedInstanceIntentTest.awaitTargetPeer(sender);
                var old = request(sender, ID, "old");
                awaitHandled("old");
                fixture.loseOwnerLease(host, fixture.authority(KEY));

                // The sender takes the ended lease for valid: the message goes to the Ready owner.
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        failure(request(sender, ID, "ready")).kind());
                // A sender that knows only the descriptor asks the target to create the Spot.
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        failure(
                                        ZLinkSpotRuntimeTestAccess.readInstanceSpotActivationTarget(
                                                ZLinkFrameworkRuntimeTestAccess.spots(host),
                                                ZLinkSpotRuntimeTestAccess.coldActivation(
                                                        ZLinkFrameworkRuntimeTestAccess.meshNode(
                                                                host, MESH),
                                                        MESH,
                                                        TYPE,
                                                        ID)))
                                .kind());
                gate.complete(null);
                old.toCompletableFuture()
                        .handle((reply, failure) -> null)
                        .get(20, TimeUnit.SECONDS);
                assertEquals(List.of("old"), handled);
            } finally {
                gate.complete(null);
            }
        }
    }

    /** Requests that arrive together do not join the ended activation, and share the next one. */
    @Test
    void requestsThatOverlapLeaveTheOldActivationTogether() throws Exception {
        var oldGate = new CompletableFuture<Void>();
        gates.put("old", oldGate);
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            try {
                request(host, ID, "old");
                awaitHandled("old");
                var ended = fixture.authority(KEY);
                fixture.replaceOwnerLease(host);

                var refused =
                        List.of(request(host, ID, "refused-a"), request(host, ID, "refused-b"));
                for (var request : refused) assertUnavailable(request);
                assertUnchanged(ended);

                fixture.endReleaseWait();
                var a = request(host, ID, "next-a");
                var b = request(host, ID, "next-b");
                long generation = await(a).generation();
                assertTrue(generation > ended.objectGeneration());
                assertEquals(generation, await(b).generation());
                assertEquals(2, factories.get());
                assertEquals(3, handled.size());
                assertEquals(Set.of("old", "next-a", "next-b"), Set.copyOf(handled));
            } finally {
                oldGate.complete(null);
            }
        }
    }

    @Test
    void aFullHostThatComesBackCreatesItsEndedSpotAgain() throws Exception {
        var ended = endedSpot();
        try (var host =
                fixture.start(
                        ENDED_RID,
                        mesh -> {
                            mesh.setSpotCapacity(1);
                            mesh.objects()
                                    .server()
                                    .addInstanceSpotFactory(
                                            TYPE,
                                            Instance.class,
                                            factory -> {
                                                factory.stableTypeLimit(1);
                                                factory.disableRelocation();
                                            });
                        })) {
            assertUnavailable(request(host, "another", "another"));
            assertUnavailable(request(host, ID, "refused"));
            assertUnchanged(ended);
            fixture.endReleaseWait();
            assertUnavailable(request(host, "another", "another"));
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    fixture.read(ZLinkAuthorityKeyCodec.spot("another")));

            var reply = await(request(host, ID, "next"));
            assertTrue(reply.generation() > ended.objectGeneration());
            assertEquals(1, fixture.activeSlots(ENDED_RID, false));
            assertUnavailable(request(host, "another", "another"));
        }
    }

    @Test
    void anotherTypeDoesNotReleaseTheRecord() throws Exception {
        var ended = endedSpot();
        try (var host = fixture.start(HOST_RID, server(Policy.DISABLED))) {
            assertUnavailable(request(host, ID, "refused"));
            fixture.endReleaseWait();
            for (String type : List.of("other", "unregistered"))
                assertEquals(
                        ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                        failure(
                                        host.route()
                                                .requestToSpot(ID, new Probe(type))
                                                .instanceSpot(type)
                                                .inMesh(MESH)
                                                .submit(Reply.class))
                                .kind());
            assertUnchanged(ended);
            assertEquals(Set.of(OLD_MESSAGE), fixture.messages.references());
            assertEquals(0, factories.get());

            // Without a type the record names it, although this host provides two.
            await(
                    host.route()
                            .requestToSpot(ID, new Probe("next"))
                            .instanceSpot()
                            .inMesh(MESH)
                            .submit(Reply.class));
            var current = fixture.authority(KEY);
            assertEquals(TYPE, current.allocation().stableType());
            assertEquals(ZLinkPlacementAllocationState.ACTIVE, current.allocation().state());
        }
    }

    @Test
    void anEndedRecordWithoutAHostForItsTypeIsNotNotFound() throws Exception {
        var ended = endedSpot();
        try (var host = fixture.start(HOST_RID, mesh -> mesh.objects().client())) {
            fixture.endReleaseWait();
            assertUnavailable(request(host, ID, "refused"));
            assertUnchanged(ended);
            assertEquals(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    failure(request(host, "another", "another")).kind());
        }
    }

    private static void awaitHandled(String value) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!handled.contains(value)) {
            assertTrue(System.nanoTime() < until, () -> value + " was not handled: " + handled);
            Thread.sleep(10);
        }
    }

    public record Probe(String value) {}

    public record Reply(long generation) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
            factories.incrementAndGet();
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addPacket(Handler.class);
        }
    }

    public static final class Other implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Other(ZLinkInstanceSpotContext context) {
            this.context = context;
            factories.incrementAndGet();
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }
    }

    public static final class Handler implements ZLinkSpotRequestHandler<Instance, Probe, Reply> {
        public CompletionStage<Reply> handle(Instance spot, Probe probe) {
            handled.add(probe.value());
            return gates.getOrDefault(probe.value(), CompletableFuture.completedFuture(null))
                    .thenApply(ignored -> new Reply(spot.context.objectGeneration()));
        }
    }

    public static final class Adapter implements ZLinkSpotRelocationAdapter<Instance> {
        public CompletionStage<byte[]> capture(
                Instance spot, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        public CompletionStage<Void> restore(
                Instance spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
