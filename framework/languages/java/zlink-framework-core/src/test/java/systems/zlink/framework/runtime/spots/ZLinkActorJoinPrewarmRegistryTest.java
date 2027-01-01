package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocolTest.opaqueJournal;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Covers spec 15 §4.2 registry mechanics: attempt registration before the Accepted reply, reuse at
 * PREPARE, Rejected/expiry cleanup, newest- attempt-wins eviction (placeholder and live), and the
 * atomic install-and-migrate transition. Ingress arrivals are always driven through {@link
 * ZLinkActorJoinPrewarmRegistry#parkOrDeliver} — the production ingress entry point — never through
 * a private queue poke; the equivalent end-to-end coverage through {@code
 * ZLinkUserSpotRetireTargetEndpoint#handleActor} lives in {@code
 * ZLinkCanonicalDirectJoinHostIntegrationTest}.
 */
final class ZLinkActorJoinPrewarmRegistryTest {
    private static final String ACTOR_ID = "actor-a";
    private static final long OBJECT_GENERATION = 7L;

    @Test
    void lostLeaseInsideRegistrationStartsDiscardWithoutReenteringTheRegistryOwner() {
        for (var mode : systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.values()) {
            try (var fixture =
                    new systems.zlink.framework.runtime.locations.ZLinkLocationStoreOutageTest
                            .Fixture(false)) {
                var queue =
                        new systems.zlink.framework.execution.ZLinkSerialExecutionQueue(
                                Runnable::run,
                                systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
                var serials =
                        new ZLinkSpotSerialExecutor(
                                queue, Runnable::run, Runnable::run, mode, false);
                var registry = new ZLinkActorJoinPrewarmRegistry();
                var id = UUID.randomUUID();
                var execution =
                        fixture.runtime.executionAsync(
                                () -> null,
                                () -> true,
                                () -> false,
                                () -> null,
                                () ->
                                        serials.discardApplications()
                                                .thenCompose(ignored -> registry.discard(id)));
                ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
                execution.ready().toCompletableFuture().join();
                fixture.leaveTheEndOfTheRightToTheNextCheck();
                assertThrows(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        () ->
                                registry.register(
                                        id,
                                        ACTOR_ID,
                                        OBJECT_GENERATION,
                                        () -> serials.requireExecution(true),
                                        ignored -> {}));
                execution.discardAsync().toCompletableFuture().join();
                assertTrue(registry.isEmpty());
                serials.closeAsync().toCompletableFuture().join();
            }
        }
    }

    @Test
    void registrationAfterTheDiscardTurnUsesTheExistingExecutionOwnerInBothModes() {
        for (var mode : systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode.values()) {
            try (var fixture =
                    new systems.zlink.framework.runtime.locations.ZLinkLocationStoreOutageTest
                            .Fixture(false)) {
                var queue =
                        new systems.zlink.framework.execution.ZLinkSerialExecutionQueue(
                                Runnable::run,
                                systems.zlink.framework.execution.ZLinkExecutionLanePolicy.spot());
                var serials =
                        new ZLinkSpotSerialExecutor(
                                queue, Runnable::run, Runnable::run, mode, false);
                var execution = fixture.runtime.execution(() -> true, () -> {});
                ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
                var registry = new ZLinkActorJoinPrewarmRegistry();
                var id = UUID.randomUUID();
                execution.discardAsync().toCompletableFuture().join();
                registry.discard(id).toCompletableFuture().join();
                assertThrows(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        () ->
                                registry.register(
                                        id,
                                        ACTOR_ID,
                                        OBJECT_GENERATION,
                                        () -> serials.requireExecution(true),
                                        ignored -> {}));
                assertTrue(registry.isEmpty());
                serials.closeAsync().toCompletableFuture().join();
            }
        }
    }

    @Test
    void discardWaitsForTheAcceptedTargetTerminalAndPropagatesCleanupFailure() throws Exception {
        for (boolean fail : new boolean[] {false, true}) {
            var registry = new ZLinkActorJoinPrewarmRegistry();
            UUID id = UUID.randomUUID();
            var aborts = new java.util.concurrent.atomic.AtomicInteger();
            var aborted = new java.util.concurrent.CompletableFuture<Void>();
            var terminal = new java.util.concurrent.CompletableFuture<Void>();
            registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
            registry.begin(
                            id,
                            Instant.EPOCH,
                            () -> Instant.MAX,
                            terminal,
                            () -> {
                                aborts.incrementAndGet();
                                aborted.complete(null);
                            })
                    .toCompletableFuture()
                    .join();
            var discarded = registry.discard(id).toCompletableFuture();
            aborted.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, aborts.get());
            assertFalse(discarded.isDone(), "accepted target still owns its Store publication");
            assertTrue(registry.find(id).isPresent());
            registry.releaseAsync(id, terminal).toCompletableFuture().join();
            if (fail) {
                var failure = new IllegalStateException("target cleanup failed");
                terminal.completeExceptionally(failure);
                assertSame(
                        failure,
                        assertThrows(
                                        java.util.concurrent.CompletionException.class,
                                        discarded::join)
                                .getCause());
            } else {
                terminal.complete(null);
                discarded.join();
            }
            assertTrue(registry.isEmpty());
        }
    }

    @Test
    void discardReleasesAnAdmissionThatHasNoAcceptedTargetOwner() {
        List<UUID> released = new ArrayList<>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(attempt -> released.add(attempt.relocationId()));
        UUID id = UUID.randomUUID();
        registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        registry.discard(id).toCompletableFuture().join();
        assertTrue(registry.isEmpty());
        assertEquals(List.of(id), released);
    }

    @Test
    void journalFactoryRunsOnlyAfterTheIngressOwnerAccepts() {
        var registry = new ZLinkActorJoinPrewarmRegistry();
        var evaluations = new java.util.concurrent.atomic.AtomicInteger();
        java.util.function.Supplier<ZLinkActorJoinPrewarmRegistry.ParkedMessage> factory =
                () -> {
                    evaluations.incrementAndGet();
                    return new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                            opaqueJournal(new byte[] {1}), null, null);
                };
        assertEquals(
                ZLinkActorJoinPrewarmRegistry.IngressRoute.NOT_FOUND,
                registry.parkOrDeliver(ACTOR_ID, OBJECT_GENERATION, factory));
        assertEquals(0, evaluations.get());
        var relocation = UUID.randomUUID();
        registry.register(relocation, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        assertEquals(
                ZLinkActorJoinPrewarmRegistry.IngressRoute.PARKED,
                registry.parkOrDeliver(ACTOR_ID, OBJECT_GENERATION, factory));
        assertEquals(1, evaluations.get());
        var delivered = new java.util.concurrent.atomic.AtomicInteger();
        registry.completeMigration(
                relocation, ignored -> delivered.incrementAndGet(), () -> {}, () -> {});
        assertEquals(1, delivered.get());
        assertEquals(
                ZLinkActorJoinPrewarmRegistry.IngressRoute.DELIVERED,
                registry.parkOrDeliver(ACTOR_ID, OBJECT_GENERATION, factory));
        assertEquals(2, evaluations.get());
        assertEquals(2, delivered.get());
    }

    @Test
    void supersessionUsesTheAcceptedTargetOwnerAfterStageInstallation() {
        var registry = new ZLinkActorJoinPrewarmRegistry();
        UUID old = UUID.randomUUID();
        var ownerAbort = new java.util.concurrent.atomic.AtomicInteger();
        var stageAbort = new java.util.concurrent.atomic.AtomicInteger();
        registry.register(old, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var terminal = new java.util.concurrent.CompletableFuture<Void>();
        registry.begin(old, Instant.EPOCH, () -> Instant.MAX, terminal, ownerAbort::incrementAndGet)
                .toCompletableFuture()
                .join();
        registry.completeMigration(old, ignored -> {}, () -> {}, stageAbort::incrementAndGet);
        registry.register(UUID.randomUUID(), ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        assertEquals(1, ownerAbort.get());
        assertEquals(0, stageAbort.get());
        assertFalse(terminal.isDone(), "the accepted restore still owns terminal completion");
        registry.releaseAsync(old, terminal).toCompletableFuture().join();
        terminal.complete(null);
    }

    @Test
    void supersededRestoreKeepsItsClaimedAdmissionUntilTheTargetTerminal() {
        var resources = new java.util.concurrent.ConcurrentHashMap<UUID, UUID>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(
                        attempt -> resources.remove(attempt.relocationId()));
        UUID old = UUID.randomUUID();
        UUID replacement = UUID.randomUUID();
        registry.register(old, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var terminal = new java.util.concurrent.CompletableFuture<Void>();
        registry.begin(old, Instant.EPOCH, () -> Instant.MAX, terminal, () -> {})
                .toCompletableFuture()
                .join();
        resources.put(old, old);
        registry.register(replacement, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        assertTrue(resources.containsKey(old), "the accepted target owns its bound admission");
        // Recovery may finish its claim after the old queue was evicted.
        resources.put(old, old);
        registry.releaseAsync(old, terminal).toCompletableFuture().join();
        terminal.complete(null);
        assertFalse(resources.containsKey(old), "terminal cleanup includes the late claim");
        assertTrue(registry.find(replacement).isPresent());
    }

    @Test
    void prepareAtDeadlineCannotTakeOverOrReleaseAnEarlierOwner() {
        var registry = new ZLinkActorJoinPrewarmRegistry();
        UUID id = UUID.randomUUID();
        var deadline = Instant.EPOCH.plusSeconds(1);
        var owner = new CompletableFuture<Void>();
        var late = new CompletableFuture<Void>();
        var reservation = registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var rejected =
                assertThrows(
                        CompletionException.class,
                        () ->
                                registry.begin(id, deadline, () -> deadline, late, () -> {})
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause()).kind());

        registry.begin(id, deadline.minusNanos(1), () -> deadline, owner, () -> {})
                .toCompletableFuture()
                .join();
        assertThrows(
                CompletionException.class,
                () ->
                        registry.begin(id, deadline, () -> deadline, late, () -> {})
                                .toCompletableFuture()
                                .join());
        registry.releaseAsync(id, late).toCompletableFuture().join();
        registry.expire(reservation).toCompletableFuture().join();
        assertSame(reservation, registry.find(id).orElseThrow());
        registry.releaseAsync(id, owner).toCompletableFuture().join();
        assertTrue(registry.find(id).isEmpty());

        // Expiry removes the reservation on the lane before releasing its admission.
        var afterRemoval =
                assertThrows(
                        CompletionException.class,
                        () ->
                                registry.begin(id, deadline, () -> deadline, late, () -> {})
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, afterRemoval.getCause()).kind());
    }

    @Test
    void preparationExpiryReleasesUnstartedResources() {
        List<UUID> released = new ArrayList<>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(attempt -> released.add(attempt.relocationId()));
        UUID id = UUID.randomUUID();
        var attempt = registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        registry.expire(attempt).toCompletableFuture().join();
        assertTrue(registry.isEmpty());
        assertEquals(List.of(id), released);
    }

    @Test
    void acceptedPrepareOwnsResourcesUntilItsTerminalEvenBeforeRestore() {
        List<UUID> released = new ArrayList<>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(attempt -> released.add(attempt.relocationId()));
        UUID id = UUID.randomUUID();
        var attempt = registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var terminal = new java.util.concurrent.CompletableFuture<Void>();
        registry.begin(id, Instant.EPOCH, () -> Instant.MAX, terminal, () -> {})
                .toCompletableFuture()
                .join();
        registry.expire(attempt).toCompletableFuture().join();
        assertTrue(registry.find(id).isPresent());
        assertTrue(released.isEmpty());
        registry.releaseAsync(id, terminal).toCompletableFuture().join();
        terminal.complete(null);
        assertTrue(registry.isEmpty());
        assertEquals(List.of(id), released);
    }

    @Test
    void failedRestoreTerminalReleasesResourcesOnce() {
        List<UUID> released = new ArrayList<>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(attempt -> released.add(attempt.relocationId()));
        UUID id = UUID.randomUUID();
        var attempt = registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var terminal = new java.util.concurrent.CompletableFuture<Void>();
        registry.begin(id, Instant.EPOCH, () -> Instant.MAX, terminal, () -> {})
                .toCompletableFuture()
                .join();
        registry.releaseAsync(id, terminal).toCompletableFuture().join();
        terminal.completeExceptionally(new IllegalStateException("restore failed"));
        registry.expire(attempt).toCompletableFuture().join();
        assertTrue(registry.isEmpty());
        assertEquals(List.of(id), released);
    }

    @Test
    void newerIdentityReplacesActivePrepareAndOldTerminalPreservesReplacement() {
        List<UUID> released = new ArrayList<>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(attempt -> released.add(attempt.relocationId()));
        UUID old = UUID.randomUUID();
        UUID replacement = UUID.randomUUID();
        registry.register(old, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        var terminal = new java.util.concurrent.CompletableFuture<Void>();
        registry.begin(old, Instant.EPOCH, () -> Instant.MAX, terminal, () -> {})
                .toCompletableFuture()
                .join();
        registry.register(replacement, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        assertTrue(registry.find(old).isEmpty());
        registry.releaseAsync(old, terminal).toCompletableFuture().join();
        terminal.complete(null);
        assertTrue(registry.find(replacement).isPresent());
        assertEquals(List.of(old), released);
    }

    @Test
    void prewarmOnAcceptRegistersTheAttemptBeforePrepareArrives() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();

        ZLinkActorJoinPrewarmRegistry.Attempt attempt =
                registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});

        assertTrue(registry.find(relocationId).isPresent());
        assertSame(attempt, registry.find(relocationId).orElseThrow());
        assertEquals(
                new ZLinkActorJoinPrewarmRegistry.ObjectKey(ACTOR_ID, OBJECT_GENERATION),
                attempt.objectKey());

        //  Production ingress parks an arrival for this object before any
        //  real stage is installed.
        var route =
                registry.parkOrDeliver(
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () ->
                                new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                        opaqueJournal(new byte[] {1}), null, null));
        assertEquals(ZLinkActorJoinPrewarmRegistry.IngressRoute.PARKED, route);
    }

    @Test
    void reuseOnPrepareDoesNotDoubleRegister() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();
        List<ZLinkActorJoinPrewarmRegistry.Attempt> evictions = new ArrayList<>();

        ZLinkActorJoinPrewarmRegistry.Attempt first =
                registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);
        registry.parkOrDeliver(
                ACTOR_ID,
                OBJECT_GENERATION,
                () ->
                        new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                opaqueJournal(new byte[] {1}), null, null));

        //  A retried admission round trip (or the PREPARE-time lookup)
        //  for the exact same RelocationId must not replace the existing
        //  instance — it returns null and keeps the first attempt.
        ZLinkActorJoinPrewarmRegistry.Attempt second =
                registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);

        assertNull(second);
        assertSame(first, registry.find(relocationId).orElseThrow());
        assertTrue(evictions.isEmpty());

        //  The parked arrival from before the reuse is still in order,
        //  migrated by the same completeMigration call below.
        List<byte[]> delivered = new ArrayList<>();
        registry.completeMigration(
                relocationId,
                parked -> delivered.add(parked.record().payload()),
                () -> {},
                () -> {});
        assertEquals(1, delivered.size());
        assertArrayEquals(new byte[] {1}, delivered.getFirst());
    }

    @Test
    void rejectCleansUpTheRegisteredAttempt() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();
        registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});
        assertTrue(registry.find(relocationId).isPresent());

        //  OnActorJoin returned Rejected: the target cleans up the
        //  temporary queue and factory preparation in the same handling.
        registry.releaseAsync(relocationId, null).toCompletableFuture().join();

        assertFalse(registry.find(relocationId).isPresent());
        assertTrue(registry.isEmpty());
        //  A late PREPARE/Restore for the rejected identity finds nothing
        //  to reuse and cannot resurrect the discarded attempt.
        assertEquals(
                ZLinkActorJoinPrewarmRegistry.IngressRoute.NOT_FOUND,
                registry.parkOrDeliver(
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () ->
                                new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                        opaqueJournal(new byte[] {1}), null, null)));
    }

    @Test
    void rejectFailsAnyArrivalAlreadyParked() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();
        registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});
        AtomicReference<Throwable> failed = new AtomicReference<>();
        registry.parkOrDeliver(
                ACTOR_ID,
                OBJECT_GENERATION,
                () ->
                        new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                opaqueJournal(new byte[] {1}), null, failed::set));

        registry.releaseAsync(relocationId, null).toCompletableFuture().join();

        assertTrue(failed.get() instanceof IllegalStateException);
    }

    @Test
    void newestAttemptWinsForAPlaceholderOnlyObject() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID oldRelocationId = UUID.randomUUID();
        UUID newRelocationId = UUID.randomUUID();
        List<ZLinkActorJoinPrewarmRegistry.Attempt> evictions = new ArrayList<>();

        ZLinkActorJoinPrewarmRegistry.Attempt oldAttempt =
                registry.register(oldRelocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);
        AtomicReference<Throwable> failed = new AtomicReference<>();
        registry.parkOrDeliver(
                ACTOR_ID,
                OBJECT_GENERATION,
                () ->
                        new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                opaqueJournal(new byte[] {1}), null, failed::set));

        ZLinkActorJoinPrewarmRegistry.Attempt newAttempt =
                registry.register(newRelocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);

        //  Only one relocation temporary queue exists per object: the
        //  older exact identity is aborted, its parked arrival is failed
        //  exactly once, and the eviction is reported so the caller can
        //  release its own admission bookkeeping for the old identity.
        assertEquals(List.of(oldAttempt), evictions);
        assertTrue(failed.get() instanceof IllegalStateException);
        assertFalse(registry.find(oldRelocationId).isPresent());
        assertTrue(registry.find(newRelocationId).isPresent());
        assertSame(newAttempt, registry.find(newRelocationId).orElseThrow());
    }

    @Test
    void newestAttemptAbortsAnAlreadyInstalledLiveStage() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID oldRelocationId = UUID.randomUUID();
        UUID newRelocationId = UUID.randomUUID();
        List<ZLinkActorJoinPrewarmRegistry.Attempt> evictions = new ArrayList<>();

        registry.register(oldRelocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);
        //  PREPARE installs the real stage for the old identity.
        AtomicReference<Boolean> aborted = new AtomicReference<>(false);
        registry.completeMigration(
                oldRelocationId, parked -> {}, () -> {}, () -> aborted.set(true));

        //  A newer exact identity for the same object arrives before the
        //  old identity publishes: the installed-but-not-yet-published
        //  stage is aborted via its own liveAbort, not the "evicted"
        //  admission-bookkeeping callback (which never fires for an
        //  already-installed attempt).
        registry.register(newRelocationId, ACTOR_ID, OBJECT_GENERATION, evictions::add);

        assertTrue(aborted.get());
        assertTrue(
                evictions.isEmpty(),
                "an installed live stage is torn down through liveAbort, not "
                        + "the placeholder eviction callback");
        assertFalse(registry.find(oldRelocationId).isPresent());
        assertTrue(registry.find(newRelocationId).isPresent());
    }

    @Test
    void validityWindowExpiryRemovesAnAcceptedButNeverStartedAttempt() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();
        registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});
        assertTrue(registry.find(relocationId).isPresent());

        //  Accepted, but the move never started at the source
        //  (DisableRelocation/capacity/compat failure): the caller's
        //  Restore-validity timer fires this same release once the
        //  preparation validity window elapses.
        registry.releaseAsync(relocationId, null).toCompletableFuture().join();

        assertFalse(registry.find(relocationId).isPresent());
        assertTrue(registry.isEmpty());
    }

    @Test
    void atomicMigrationDeliversParkedArrivalsInOrderThenInstalls() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID relocationId = UUID.randomUUID();
        registry.register(relocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});
        registry.parkOrDeliver(
                ACTOR_ID,
                OBJECT_GENERATION,
                () ->
                        new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                opaqueJournal(new byte[] {1}), null, null));
        registry.parkOrDeliver(
                ACTOR_ID,
                OBJECT_GENERATION,
                () ->
                        new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                opaqueJournal(new byte[] {2}), null, null));

        List<String> transitions = new ArrayList<>();
        registry.completeMigration(
                relocationId,
                parked -> transitions.add("deliver:" + parked.record().payload()[0]),
                () -> transitions.add("actorStages:insert"),
                () -> {});

        assertEquals(
                List.of("deliver:1", "deliver:2", "actorStages:insert"),
                transitions,
                "the real stage is published only after every parked arrival is "
                        + "migrated while the registry monitor remains held");

        //  Once installed, a further arrival for the same object is
        //  delivered straight through the installed sink — not re-parked.
        var route =
                registry.parkOrDeliver(
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () ->
                                new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                        opaqueJournal(new byte[] {3}), null, null));
        assertEquals(
                ZLinkActorJoinPrewarmRegistry.IngressRoute.DELIVERED,
                route,
                "once the real stage is installed, further arrivals for the "
                        + "same object are delivered straight through, not parked");
    }

    @Test
    void completeMigrationRejectsAnAlreadyEvictedIdentity() {
        ZLinkActorJoinPrewarmRegistry registry = new ZLinkActorJoinPrewarmRegistry();
        UUID oldRelocationId = UUID.randomUUID();
        UUID newRelocationId = UUID.randomUUID();
        registry.register(oldRelocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});
        registry.register(newRelocationId, ACTOR_ID, OBJECT_GENERATION, evicted -> {});

        //  A late PREPARE for the evicted old identity must be discarded,
        //  not installed (spec 15 §4.2).
        assertThrows(
                IllegalStateException.class,
                () ->
                        registry.completeMigration(
                                oldRelocationId, parked -> {}, () -> {}, () -> {}));
    }

    @Test
    void attemptExpiryAndReleaseAffectOnlyTheRegisteredAttemptIdentity() {
        List<ZLinkActorJoinPrewarmRegistry.Attempt> released = new ArrayList<>();
        var registry = new ZLinkActorJoinPrewarmRegistry(released::add);
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(4);
        UUID id = UUID.randomUUID();
        var terminal1 = new CompletableFuture<Void>();
        var permit1 = admission.acquire("attempt-1");
        var attempt1 =
                registry.register(
                        id, ACTOR_ID, OBJECT_GENERATION, () -> {}, permit1, null, ignored -> {});
        registry.begin(id, Instant.EPOCH, () -> Instant.MAX, terminal1, () -> {})
                .toCompletableFuture()
                .join();

        var displacer =
                registry.register(UUID.randomUUID(), ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        terminal1.complete(null);
        assertEquals(List.of(attempt1), released);
        assertFalse(permit1.isHeld());

        var permit2 = admission.acquire("attempt-2");
        var attempt2 =
                registry.register(
                        id, ACTOR_ID, OBJECT_GENERATION, () -> {}, permit2, null, ignored -> {});
        assertTrue(registry.hasAdmissionPermit(id));

        registry.releaseAsync(id, terminal1).toCompletableFuture().join();
        registry.expire(attempt1).toCompletableFuture().join();

        assertSame(attempt2, registry.find(id).orElseThrow());
        assertTrue(permit2.isHeld());
        assertEquals(1, admission.snapshot().active());
        assertEquals(List.of(attempt1, displacer), released);

        registry.expire(attempt2).toCompletableFuture().join();
        assertTrue(registry.find(id).isEmpty());
        assertFalse(permit2.isHeld());
        assertEquals(0, admission.snapshot().active());
        assertEquals(List.of(attempt1, displacer, attempt2), released);
    }

    @Test
    void attemptRegisteredWithoutPermitDoesNotSatisfyAdmissionPermitCheck() {
        var registry = new ZLinkActorJoinPrewarmRegistry();
        UUID id = UUID.randomUUID();
        registry.register(id, ACTOR_ID, OBJECT_GENERATION, ignored -> {});
        assertFalse(registry.hasAdmissionPermit(id));
    }

    @Test
    void registerRejectsClosedPermitWithoutDisplacingExistingAttempt() {
        var released = new ArrayList<ZLinkActorJoinPrewarmRegistry.Attempt>();
        var registry = new ZLinkActorJoinPrewarmRegistry(released::add);
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(2);
        UUID firstId = UUID.randomUUID();
        var firstPermit = admission.acquire("first");
        var first =
                registry.register(
                        firstId,
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () -> {},
                        firstPermit,
                        new Object(),
                        ignored -> {});

        UUID secondId = UUID.randomUUID();
        var closedPermit = admission.acquire("second");
        closedPermit.close();
        assertThrows(
                IllegalStateException.class,
                () ->
                        registry.register(
                                secondId,
                                ACTOR_ID,
                                OBJECT_GENERATION,
                                () -> {},
                                closedPermit,
                                new Object(),
                                ignored -> {}));

        assertSame(first, registry.find(firstId).orElseThrow());
        assertTrue(registry.find(secondId).isEmpty());
        assertTrue(released.isEmpty());
        assertTrue(firstPermit.isHeld());
        assertEquals(1, admission.snapshot().active());

        registry.discardUnclaimedForShutdown().toCompletableFuture().join();
        assertTrue(registry.isEmpty());
        assertFalse(firstPermit.isHeld());
        assertEquals(0, admission.snapshot().active());
        assertEquals(List.of(first), released);
    }

    @Test
    void claimedAttemptReleasesWhenBeginFollowsEarlyReleaseAsync() throws Exception {
        var released =
                new java.util.concurrent.CopyOnWriteArrayList<
                        ZLinkActorJoinPrewarmRegistry.Attempt>();
        var releasedSignal = new CompletableFuture<Void>();
        var registry =
                new ZLinkActorJoinPrewarmRegistry(
                        attempt -> {
                            released.add(attempt);
                            releasedSignal.complete(null);
                        });
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(1);
        UUID id = UUID.randomUUID();
        var permit = admission.acquire("early-release");
        var attempt =
                registry.register(
                        id,
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () -> {},
                        permit,
                        new Object(),
                        ignored -> {});
        var terminal = new CompletableFuture<Void>();

        registry.releaseAsync(id, terminal).toCompletableFuture().join();
        assertTrue(
                registry.begin(id, Instant.EPOCH, () -> Instant.MAX, terminal, () -> {})
                        .toCompletableFuture()
                        .join());
        assertTrue(registry.find(id).isPresent());
        assertTrue(permit.isHeld());

        terminal.complete(null);
        releasedSignal.get(5, java.util.concurrent.TimeUnit.SECONDS);
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (permit.isHeld() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertTrue(registry.isEmpty());
        assertFalse(permit.isHeld());
        assertEquals(0, admission.snapshot().active());
        assertEquals(List.of(attempt), released);
    }

    @Test
    void discardUnclaimedForShutdownRejectsSubsequentRegistrationAndKeepsPermitWithCaller()
            throws Exception {
        var released =
                new java.util.concurrent.CopyOnWriteArrayList<
                        ZLinkActorJoinPrewarmRegistry.Attempt>();
        var registry = new ZLinkActorJoinPrewarmRegistry(released::add);
        var admission = new systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission(3);

        UUID claimedId = UUID.randomUUID();
        var claimedPermit = admission.acquire("claimed");
        var claimed =
                registry.register(
                        claimedId,
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () -> {},
                        claimedPermit,
                        new Object(),
                        ignored -> {});
        var claimedTerminal = new CompletableFuture<Void>();
        assertTrue(
                registry.begin(
                                claimedId,
                                Instant.EPOCH,
                                () -> Instant.MAX,
                                claimedTerminal,
                                () -> {})
                        .toCompletableFuture()
                        .join());

        UUID unclaimedId = UUID.randomUUID();
        var unclaimedPermit = admission.acquire("unclaimed");
        var unclaimed =
                registry.register(
                        unclaimedId,
                        ACTOR_ID + "-2",
                        OBJECT_GENERATION,
                        () -> {},
                        unclaimedPermit,
                        new Object(),
                        ignored -> {});

        registry.discardUnclaimedForShutdown().toCompletableFuture().join();

        assertFalse(unclaimedPermit.isHeld());
        assertEquals(List.of(unclaimed), released);
        assertTrue(registry.find(claimedId).isPresent());
        assertEquals(1, admission.snapshot().active());

        // Duplicate registration for an already-accepted relocation stays idempotent.
        var duplicatePermit = admission.acquire("duplicate");
        assertNull(
                registry.register(
                        claimedId,
                        ACTOR_ID,
                        OBJECT_GENERATION,
                        () -> {},
                        duplicatePermit,
                        new Object(),
                        ignored -> {}));
        assertTrue(duplicatePermit.isHeld());
        duplicatePermit.closeIfUntransferred();
        assertFalse(duplicatePermit.isHeld());

        // New registration after shutdown seal is rejected and leaves the permit with the caller.
        UUID lateId = UUID.randomUUID();
        var latePermit = admission.acquire("late");
        var rejected =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () ->
                                registry.register(
                                        lateId,
                                        ACTOR_ID + "-3",
                                        OBJECT_GENERATION,
                                        () -> {},
                                        latePermit,
                                        new Object(),
                                        ignored -> {}));
        assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, rejected.kind());
        assertTrue(registry.find(lateId).isEmpty());
        assertTrue(latePermit.isHeld());
        latePermit.closeIfUntransferred();
        assertFalse(latePermit.isHeld());
        assertEquals(1, admission.snapshot().active());

        claimedTerminal.complete(null);
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (claimedPermit.isHeld() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertTrue(registry.isEmpty());
        assertEquals(0, admission.snapshot().active());
    }
}
