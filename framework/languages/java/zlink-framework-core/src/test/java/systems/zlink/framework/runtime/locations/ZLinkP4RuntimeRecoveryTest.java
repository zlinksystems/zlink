package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Objects of a real owner lease: a renewed lease keeps them, and another lease ends them. */
final class ZLinkP4RuntimeRecoveryTest {
    private static final Duration RELEASE_WAIT = Duration.ofNanos(30);

    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return this;
        }

        public Instant instant() {
            return now;
        }
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    static final class Fixture {
        final MutableClock clock = new MutableClock();
        final AtomicLong nanos = new AtomicLong();
        final ZLinkInMemoryLocationStore raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        private final Map<String, ZLinkAuthorityReadResult> replacedReads =
                new ConcurrentHashMap<>();
        final ZLinkLocationRepository repository;
        ZLinkLocationOwnerToken owner;
        ZLinkMeshNodeDescriptorKey node =
                new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node"));

        Fixture(boolean provider) {
            this(provider, RoutingId.from("node"));
        }

        Fixture(boolean provider, RoutingId rid) {
            node = new ZLinkMeshNodeDescriptorKey("game", rid);
            repository =
                    withReplacedReads(
                            provider
                                    ? new ZLinkProviderLocationRepository(
                                            raw, nanos::get, RELEASE_WAIT)
                                    : new ZLinkInMemoryLocationRepository(
                                            clock, nanos::get, RELEASE_WAIT));
            owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(
                                            repository.claimOwnerLease(
                                                    "owner", Duration.ofSeconds(30))))
                            .token();
            publish(1);
        }

        long publishedLifecycle;
        long descriptorRevision;

        void publish(long lifecycle) {
            boolean renew = lifecycle == publishedLifecycle;
            var d =
                    new ZLinkMeshNodeDescriptor(
                            node.meshName(),
                            node.rid(),
                            lifecycle,
                            ++descriptorRevision,
                            "tcp://127.0.0.1:7100",
                            Map.of(),
                            1,
                            List.of(
                                    new ZLinkObjectCapability(
                                            ZLinkPlacementObjectKind.USER_SPOT,
                                            "room",
                                            ZLinkObjectMaintenancePolicyKind.DISABLED,
                                            false,
                                            0),
                                    new ZLinkObjectCapability(
                                            ZLinkPlacementObjectKind.ACTOR,
                                            "player",
                                            ZLinkObjectMaintenancePolicyKind.DISABLED,
                                            false,
                                            0)),
                            ZLinkMeshNodeObjectRole.SERVER,
                            Optional.of("entry-" + node.meshName()),
                            100,
                            new ZLinkPlacementCapacity(
                                    new ZLinkCapacityUsage(0, 0, 10000),
                                    new ZLinkCapacityUsage(0, 0, 10000),
                                    List.of()),
                            new ZLinkActivationConcurrency(0, 10000),
                            Optional.empty(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            "security",
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            clock.instant());
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(
                                    repository.updateMeshNode(
                                            d,
                                            renew
                                                    ? ZLinkLocationWriteIntent.RENEW
                                                    : ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            publishedLifecycle = lifecycle;
        }

        void expireAndClaim() {
            clock.now = clock.now.plus(Duration.ofHours(2));
            owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(repository.claimOwnerLease("owner", Duration.ofHours(1))))
                            .token();
        }

        ZLinkAuthoritySnapshot read(String key) {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
        }

        ZLinkObjectReservation reserve(String key, boolean actor, byte[] payload) {
            return assertInstanceOf(
                            ZLinkObjectReserved.class,
                            await(
                                    repository.reserve(
                                            new ZLinkObjectReservationRequest(
                                                    actor
                                                            ? ZLinkPlacementObjectKind.ACTOR
                                                            : ZLinkPlacementObjectKind.USER_SPOT,
                                                    key,
                                                    actor ? "player" : "room",
                                                    systems.zlink.framework.testing
                                                            .ZLinkTestCreationOperations.next(),
                                                    node,
                                                    1,
                                                    owner,
                                                    payload,
                                                    actor
                                                            ? ZLinkPlacementCapacityBundle.actor(1)
                                                            : ZLinkPlacementCapacityBundle.spot(
                                                                    ZLinkPlacementObjectKind
                                                                            .USER_SPOT,
                                                                    "room",
                                                                    1)),
                                            () -> false)))
                    .reservation();
        }

        ZLinkAuthoritySnapshot spot(String id) {
            String key = ZLinkAuthorityKeyCodec.spot(id);
            byte[] payload =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .encodeUser(
                                    ZLinkServiceAuthorityPayloadCodec.State.READY,
                                    "room",
                                    id,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    node.meshName(),
                                    node.rid(),
                                    1);
            var reservation = reserve(key, false, payload);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(repository.commit(reservation, payload, () -> false)));
            return read(key);
        }

        ZLinkAuthoritySnapshot actor(String id, String spot, long generation) {
            String key = ZLinkAuthorityKeyCodec.actor(id);
            byte[] payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "player",
                                    id,
                                    spot,
                                    generation,
                                    2,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    node.meshName(),
                                    node.rid(),
                                    1);
            var reservation = reserve(key, true, payload);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(repository.commit(reservation, payload, () -> false)));
            return read(key);
        }

        byte[] closing(String id) {
            return new ZLinkServiceAuthorityPayloadCodec()
                    .encodeUser(
                            ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                            "room",
                            id,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            node.meshName(),
                            node.rid(),
                            1);
        }

        /** Writes past the runtime, so the runtime does not record it. */
        void rewrite(String key, byte[] payload) {
            assertInstanceOf(
                    ZLinkAuthorityStored.class,
                    await(
                            repository.compareExchange(
                                    key,
                                    new ZLinkAuthorityExpectFound(read(key).storeVersion()),
                                    new ZLinkAuthorityPut(payload),
                                    () -> false)));
        }

        /**
         * Lets reads show the Actor under the current lease of its owner. This framework ends such
         * an Actor with the lease (Location runtime §5.1), but a peer that keeps it may not.
         */
        void showUnderCurrentLease(String id, ZLinkAuthoritySnapshot before) {
            var actor = before.requireActor(id);
            byte[] payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    actor.state(),
                                    actor.stableType(),
                                    id,
                                    actor.currentSpotId(),
                                    actor.currentSpotGeneration(),
                                    actor.currentSpotKind(),
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    actor.meshName(),
                                    actor.nodeRid(),
                                    actor.nodeGeneration());
            replacedReads.put(
                    ZLinkAuthorityKeyCodec.actor(id),
                    authoritySnapshot(
                            before.storeVersion() + "-next",
                            payload,
                            before.objectGeneration(),
                            before.authorityOwnerGeneration(),
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            before.allocation(),
                            clock.instant()));
        }

        private ZLinkLocationRepository withReplacedReads(ZLinkLocationRepository backing) {
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, args) -> {
                                var replaced =
                                        method.getName().equals("read")
                                                ? replacedReads.get((String) args[0])
                                                : null;
                                if (replaced != null)
                                    return CompletableFuture.completedFuture(replaced);
                                try {
                                    return method.invoke(backing, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    private static final class RuntimeFixture implements AutoCloseable {
        final Fixture f;
        final ZLinkLocationRuntime runtime;
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger publications = new AtomicInteger();

        /** What the host asked the Store to clean up, in order. */
        final List<ZLinkAuthoritySnapshot> cleanups = new CopyOnWriteArrayList<>();

        boolean unavailable;
        boolean cleanupError;

        // Holds the reply of a renewal that the Store already applied.
        CompletableFuture<Void> renewReply = CompletableFuture.completedFuture(null);
        CompletableFuture<Void> publication = CompletableFuture.completedFuture(null);

        RuntimeFixture(boolean provider) {
            f = new Fixture(provider);
            runtime =
                    new ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(new CountingStore()),
                            "owner",
                            Duration.ofSeconds(30),
                            ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                            ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                            f.nanos::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            runtime.awaitDescriptorPublication();
            runtime.setOwnerLeaseRecoveryListener(
                    published -> published ? CompletableFuture.completedFuture(null) : publish());
            await(runtime.start(f.node.rid()));
            await(runtime.publishWithStartupOwnerLease());
            assertTrue(runtime.isOwnerAdmissionOpen());
        }

        private CompletionStage<Void> publish() {
            publications.incrementAndGet();
            var owner = runtime.descriptorPublicationOwnerToken();
            f.owner = owner;
            return runtime.writeDescriptor(
                            () -> {
                                f.publish(1);
                                return publication;
                            })
                    .thenRun(() -> runtime.descriptorPublished(owner));
        }

        ZLinkLocationRuntime.Execution bind(String id, AtomicInteger disposed) {
            var committed = f.spot(id);
            var execution =
                    runtime.execution(
                            ZLinkAuthorityKeyCodec.spot(id),
                            () -> true,
                            () -> null,
                            disposed::incrementAndGet);
            await(execution.ready(committed));
            return execution;
        }

        boolean stored(String key) {
            return await(f.repository.read(key, () -> false)) instanceof ZLinkAuthoritySnapshot;
        }

        /** Both clocks reach this time after the start. No renewal has run meanwhile. */
        void at(long seconds) {
            f.nanos.set(Duration.ofSeconds(seconds).toNanos());
            f.clock.now = Instant.parse("2026-01-01T00:00:00Z").plusSeconds(seconds);
            ZLinkTimerAdmissionTestRuntime.latch(runtime);
        }

        /** The Store ended the lease, so one renewal takes the next one. */
        void replaceExpiredLease() {
            long previous = runtime.descriptorPublicationOwnerToken().leaseGeneration();
            at(31);
            assertTrue(await(runtime.renewOwnerLeaseOnce()));
            assertTrue(runtime.currentOwnerToken().leaseGeneration() > previous);
        }

        void assertClosed(ZLinkLocationRuntime.Execution execution) {
            assertTrue(execution.paused());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, refusal(execution));
            assertFalse(runtime.isOwnerAdmissionOpen());
        }

        static ZLinkFrameworkErrorKind refusal(ZLinkLocationRuntime.Execution execution) {
            return assertThrows(ZLinkFrameworkException.class, () -> execution.check(true)).kind();
        }

        public void close() {
            runtime.close();
        }

        private final class CountingStore extends ZLinkLocationStoreTestAdapter {
            @Override
            public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                    String owner, Duration ttl) {
                return f.repository.claimOwnerLease(owner, ttl);
            }

            @Override
            public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String owner) {
                return f.repository.readOwnerLease(owner);
            }

            @Override
            public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                    ZLinkLocationOwnerToken owner, Duration ttl) {
                if (unavailable)
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("Store unavailable"));
                var renewed = f.repository.renewOwnerLease(owner, ttl);
                return renewReply.thenCompose(ignored -> renewed);
            }

            @Override
            public CompletionStage<ZLinkAuthorityReadResult> read(
                    String key, ZLinkStoreCancellation cancellation) {
                reads.incrementAndGet();
                return f.repository.read(key, cancellation);
            }

            @Override
            public CompletionStage<Boolean> cleanupDiscarded(
                    String key,
                    ZLinkAuthoritySnapshot snapshot,
                    ZLinkLocationOwnerToken owner,
                    ZLinkStoreCancellation cancellation) {
                cleanups.add(snapshot);
                return cleanupError
                        ? CompletableFuture.failedFuture(
                                new TimeoutException("cleanup provider unavailable"))
                        : f.repository.cleanupDiscarded(key, snapshot, owner, cancellation);
            }

            @Override
            public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner) {
                return f.repository.removeAllByOwner(owner);
            }

            @Override
            public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                    ZLinkLocationOwnerToken owner) {
                return f.repository.releaseOwnerLease(owner);
            }
        }
    }

    /** §5.1: a renewed lease keeps every object, and no object is read to confirm it. */
    @Test
    void aRenewalOfTheSameLeaseKeepsEveryObjectAndReadsNone() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                var executions = new ArrayList<ZLinkLocationRuntime.Execution>();
                for (int index = 0; index < 100; index++)
                    executions.add(f.bind("kept-" + index, disposed));
                var token = f.runtime.currentOwnerToken();
                String rewritten = ZLinkAuthorityKeyCodec.spot("kept-0");
                f.f.rewrite(rewritten, f.f.closing("kept-0"));
                f.unavailable = true;
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                f.at(9);
                executions.forEach(f::assertClosed);

                f.unavailable = false;
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(token, f.runtime.currentOwnerToken());
                for (var execution : executions) {
                    assertFalse(execution.paused());
                    execution.check(true);
                }
                assertEquals(0, f.reads.get());
                assertEquals(List.of(), f.cleanups);
                assertEquals(0, disposed.get());
            }
        }
    }

    @Test
    void aDiscardedObjectOfALiveLeaseIsDeletedAtTheNextRenewal() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                var execution = f.bind("discarded", disposed);
                execution.discard();
                execution.close();
                assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, RuntimeFixture.refusal(execution));
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(1, disposed.get());
                assertEquals(1, f.cleanups.size());
                assertFalse(f.stored(ZLinkAuthorityKeyCodec.spot("discarded")));
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(1, f.cleanups.size(), "a finished cleanup is not repeated");
            }
        }
    }

    /** §5.1 and §6.1: this process recorded the discard, so nobody waits for its old lease. */
    @Test
    void aLostLeaseDiscardsItsObjectsAndRemovesTheirRecordsWithoutAWait() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                var execution = f.bind("lost", disposed);
                String key = ZLinkAuthorityKeyCodec.spot("lost");
                f.replaceExpiredLease();
                assertEquals(1, disposed.get());
                assertFalse(f.stored(key), "the release wait of the old lease has not passed");
                assertEquals(1, f.cleanups.size());
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(1, f.cleanups.size());
                assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, RuntimeFixture.refusal(execution));

                var fresh = f.bind("lost", disposed);
                fresh.check(true);
                assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, RuntimeFixture.refusal(execution));
                assertEquals(1, disposed.get());
            }
        }
    }

    @RepeatedTest(100)
    void aClosedHostKeepsAcceptedMessagesAndContinuations() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                var queue = spotQueue();
                ZLinkSpotCloseCallAccess.executionPolicy(queue, f.bind("a", disposed));
                var remote = new CompletableFuture<Void>();
                var yielded = new CompletableFuture<Void>();
                var calls = new AtomicInteger();
                var first =
                        queue.enqueue(
                                () -> {
                                    var continuation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                    yielded.complete(null);
                                    return continuation.thenRun(calls::incrementAndGet);
                                },
                                null);
                await(yielded);
                f.at(9);
                var pending =
                        queue.enqueue(
                                () -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                },
                                null);
                remote.complete(null);
                // Infrastructure still progresses through the same gate while applications wait.
                await(queue.enqueueLifecycleBarrier(() -> CompletableFuture.completedFuture(null)));
                assertEquals(0, calls.get());
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(pending.toCompletableFuture().isDone());

                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                await(first);
                await(pending);
                assertEquals(2, calls.get());
                assertEquals(0, disposed.get());
                queue.close();
            }
        }
    }

    /** §5: a new lease opens the host only after the Store holds the descriptor that names it. */
    @Test
    void anUnconfirmedDescriptorKeepsANewLeaseClosedUntilTheNextRenewal() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                assertEquals(1, f.publications.get());
                f.publication =
                        CompletableFuture.failedFuture(
                                new TimeoutException("descriptor confirmation lost"));
                f.at(31);
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                assertTrue(f.runtime.holdsOwnerLease());
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertThrows(
                                        ZLinkFrameworkException.class,
                                        f.runtime::ensureOwnerAdmissionOpen)
                                .kind());
                assertEquals(2, f.publications.get());

                f.publication = CompletableFuture.completedFuture(null);
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(3, f.publications.get());
                assertTrue(f.runtime.isOwnerAdmissionOpen());
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(3, f.publications.get(), "a confirmed descriptor is not repeated");
            }
        }
    }

    @Test
    void aMemberIsRemovedBeforeItsSpot() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                f.bind("parent", disposed);
                String parentKey = ZLinkAuthorityKeyCodec.spot("parent");
                String memberKey = ZLinkAuthorityKeyCodec.actor("member");
                var member =
                        f.runtime.execution(
                                memberKey, () -> true, () -> parentKey, disposed::incrementAndGet);
                await(
                        member.ready(
                                f.f.actor(
                                        "member",
                                        "parent",
                                        f.f.read(parentKey).objectGeneration())));
                f.replaceExpiredLease();
                assertEquals(2, disposed.get());
                var kinds =
                        f.cleanups.stream()
                                .map(cleaned -> cleaned.allocation().objectKind())
                                .toList();
                assertEquals(ZLinkPlacementObjectKind.USER_SPOT, kinds.getLast());
                assertEquals(
                        kinds.size() - 1,
                        kinds.indexOf(ZLinkPlacementObjectKind.USER_SPOT),
                        "the Spot waits for its member");
                assertFalse(f.stored(memberKey));
                assertFalse(f.stored(parentKey));
            }
        }
    }

    @Test
    void aFailedCleanupHoldsNoOtherObjectAndIsTriedOncePerHeartbeat() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                f.bind("a", disposed).discard();
                var kept = f.bind("b", disposed);
                f.cleanupError = true;
                f.at(9);
                assertFalse(await(f.runtime.renewOwnerLeaseOnce()));
                kept.check(true);
                assertEquals(1, f.cleanups.size());
                assertTrue(f.stored(ZLinkAuthorityKeyCodec.spot("a")));

                f.cleanupError = false;
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(2, f.cleanups.size());
                assertFalse(f.stored(ZLinkAuthorityKeyCodec.spot("a")));
                assertEquals(1, disposed.get());
                kept.check(true);
            }
        }
    }

    /** A slow local disposal delays its own Store cleanup, not the host. */
    @Test
    void theNextLeaseOpensBeforeALostObjectHasEndedLocally() throws Exception {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var key = ZLinkAuthorityKeyCodec.spot("lost");
                var committed = f.f.spot("lost");
                var disposal = new CompletableFuture<Void>();
                var lost =
                        f.runtime.executionAsync(
                                () -> key, () -> true, () -> false, () -> null, () -> disposal);
                await(lost.ready(committed));
                var opened = new CompletableFuture<Void>();
                f.at(31);
                try (var ignored =
                        f.runtime.addOwnerAdmissionListener(
                                open -> {
                                    if (open) opened.complete(null);
                                })) {
                    var renewal = f.runtime.renewOwnerLeaseOnce().toCompletableFuture();
                    opened.get(30, TimeUnit.SECONDS);
                    assertFalse(renewal.isDone());
                    assertEquals(List.of(), f.cleanups);
                    assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, RuntimeFixture.refusal(lost));
                    f.bind("next", new AtomicInteger()).check(true);
                    disposal.complete(null);
                    assertTrue(renewal.get(30, TimeUnit.SECONDS));
                }
                assertEquals(1, f.cleanups.size());
                assertFalse(f.stored(key));
            }
        }
    }

    @RepeatedTest(100)
    void runtimeCloseKeepsQueuedApplicationShutdownResult() {
        assertAll(
                () -> runtimeCloseKeepsQueuedApplicationShutdownResult(false, false),
                () -> runtimeCloseKeepsQueuedApplicationShutdownResult(false, true),
                () -> runtimeCloseKeepsQueuedApplicationShutdownResult(true, false),
                () -> runtimeCloseKeepsQueuedApplicationShutdownResult(true, true));
    }

    private void runtimeCloseKeepsQueuedApplicationShutdownResult(
            boolean provider, boolean renewing) {
        try (var f = new RuntimeFixture(provider)) {
            var disposed = new AtomicInteger();
            var calls = new AtomicInteger();
            var queue = spotQueue();
            var committed = f.f.spot("a");
            var a =
                    f.runtime.execution(
                            ZLinkAuthorityKeyCodec.spot("a"),
                            () -> true,
                            () -> null,
                            () -> {
                                disposed.incrementAndGet();
                                queue.discardApplications();
                            });
            await(a.ready(committed));
            ZLinkSpotCloseCallAccess.executionPolicy(queue, a);
            var active = new CompletableFuture<Void>();
            var entered = new CompletableFuture<Void>();
            queue.enqueue(
                    () -> {
                        entered.complete(null);
                        return active;
                    },
                    null);
            await(entered);
            f.at(9);
            CompletionStage<Boolean> renewal = null;
            if (renewing) {
                f.renewReply = new CompletableFuture<>();
                renewal = f.runtime.renewOwnerLeaseOnce();
            }
            var pending =
                    queue.enqueue(
                            () -> {
                                calls.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            },
                            null);
            assertFalse(pending.toCompletableFuture().isDone());
            f.runtime.close();
            active.complete(null);
            var failure = assertThrows(CompletionException.class, () -> await(pending));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            if (renewing) {
                f.renewReply.complete(null);
                assertFalse(await(renewal), "a late renewal does not open a closed runtime");
                assertFalse(f.runtime.isOwnerAdmissionOpen());
            }
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, RuntimeFixture.refusal(a));
            assertEquals(0, calls.get());
            assertEquals(0, disposed.get(), "host shutdown owns remaining object cleanup");
            queue.close();
        }
    }

    /** Close owns the disposal and the Store delete of an object that ended normally. */
    @Test
    void aLostLeaseLeavesAClosedObjectToItsOwnEnd() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var disposed = new AtomicInteger();
                f.bind("a", disposed).close();
                f.replaceExpiredLease();
                assertEquals(0, disposed.get());
                assertEquals(List.of(), f.cleanups);
                assertTrue(f.stored(ZLinkAuthorityKeyCodec.spot("a")));
            }
        }
    }

    /** §9: a moving object waits for its relocation, and then its lost lease discards it. */
    @Test
    void aLostLeaseDiscardsAMovingObjectWhenItsMoveEnds() {
        for (boolean provider : new boolean[] {false, true}) {
            for (boolean actor : new boolean[] {false, true}) {
                for (boolean message : new boolean[] {false, true}) {
                    try (var f = new RuntimeFixture(provider)) {
                        var disposed = new AtomicInteger();
                        var moving = new AtomicBoolean(true);
                        var key =
                                actor
                                        ? ZLinkAuthorityKeyCodec.actor("moving")
                                        : ZLinkAuthorityKeyCodec.spot("moving");
                        var ready = actor ? f.f.actor("moving", "entry", 1) : f.f.spot("moving");
                        // A sealed Spot is not steady; a sealed Actor reports its relocation.
                        var execution =
                                f.runtime.executionAsync(
                                        () -> key,
                                        () -> actor || !moving.get(),
                                        () -> actor && moving.get(),
                                        () -> null,
                                        () -> {
                                            disposed.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        });
                        await(execution.ready(ready));
                        f.replaceExpiredLease();
                        assertEquals(0, disposed.get());
                        assertEquals(List.of(), f.cleanups);
                        moving.set(false);
                        if (message)
                            assertEquals(
                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                    RuntimeFixture.refusal(execution));
                        else assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                        assertEquals(1, disposed.get());
                        assertEquals(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                RuntimeFixture.refusal(execution));
                        assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                        assertFalse(f.stored(key));
                    }
                }
            }
        }
    }

    /** The cleanup of a discarded object names the last write of this host for this object. */
    @Test
    void anOwnWriteIsRecordedOnlyForTheSameIncarnationAndOwner() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var execution = f.bind("a", new AtomicInteger());
                var key = ZLinkAuthorityKeyCodec.spot("a");
                var ready = f.f.read(key);
                long object = ready.objectGeneration();
                long owner = ready.authorityOwnerGeneration();
                await(
                        f.runtime.recordAuthorityWrite(
                                key, () -> written(ready, "own", object, owner)));
                await(
                        f.runtime.recordAuthorityWrite(
                                key, () -> written(ready, "another object", object + 1, owner)));
                await(
                        f.runtime.recordAuthorityWrite(
                                key, () -> written(ready, "earlier owner", object, owner - 1)));
                execution.discard();
                assertTrue(await(f.runtime.renewOwnerLeaseOnce()));
                assertEquals(
                        List.of("own"),
                        f.cleanups.stream().map(ZLinkAuthoritySnapshot::storeVersion).toList());
            }
        }
    }

    private static ZLinkAuthoritySnapshot written(
            ZLinkAuthoritySnapshot ready,
            String storeVersion,
            long objectGeneration,
            long authorityOwnerGeneration) {
        return authoritySnapshot(
                storeVersion,
                ready.payload(),
                objectGeneration,
                authorityOwnerGeneration,
                ready.ownerId(),
                ready.ownerLeaseGeneration(),
                ready.allocation(),
                ready.storeNow());
    }

    @Test
    void theMaterializationOwnerRegistersAuthorityAtTheReadyBoundary() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new RuntimeFixture(provider)) {
                var lifecycle = new ZLinkLocationLifecycle(f.runtime);
                var disposed = new AtomicInteger();
                var actorId = "registered";
                var key = ZLinkAuthorityKeyCodec.actor(actorId);
                var committed = f.f.actor(actorId, "entry-game", 1);
                var execution =
                        lifecycle.execution(
                                actorId, () -> true, () -> null, disposed::incrementAndGet);
                await(execution.ready());
                await(
                        lifecycle.setActorRef(
                                "player",
                                actorId,
                                new systems.zlink.framework.actors.ActorRef(
                                        actorId,
                                        committed.objectGeneration(),
                                        f.f.node.meshName(),
                                        f.f.node.rid())));
                await(execution.ready(committed));
                assertEquals(0, f.reads.get(), "Ready reads nothing back");
                f.replaceExpiredLease();
                assertEquals(1, disposed.get(), "both Ready calls name one execution");
                assertEquals(1, f.cleanups.size());
                assertFalse(f.stored(key));
            }
        }
    }

    private static ZLinkSerialExecutionQueue spotQueue() {
        return new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
    }
}
