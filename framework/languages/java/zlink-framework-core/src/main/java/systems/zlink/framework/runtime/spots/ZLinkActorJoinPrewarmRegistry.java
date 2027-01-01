package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Target-side owner of the relocation temporary queue for cross-node Actor Join admission. */
final class ZLinkActorJoinPrewarmRegistry {
    record ObjectKey(String actorId, long objectGeneration) {
        ObjectKey {
            Objects.requireNonNull(actorId, "actorId");
        }
    }

    record ParkedMessage(
            WireRecord record, Consumer<List<Message>> reply, Consumer<Throwable> failure) {
        ParkedMessage {
            Objects.requireNonNull(record, "record");
        }
    }

    enum IngressRoute {
        DELIVERED,
        PARKED,
        NOT_FOUND
    }

    static final class SupersededAttemptException extends IllegalStateException {
        SupersededAttemptException(UUID relocationId) {
            super(
                    "Actor Join relocation attempt was superseded before PREPARE "
                            + "installed its stage: "
                            + relocationId);
        }
    }

    static final class Attempt {
        private final UUID relocationId;
        private final ObjectKey objectKey;
        private final Queue<ParkedMessage> parked = new ArrayDeque<>();
        private Consumer<ParkedMessage> installedSink;
        private Runnable liveAbort;
        private boolean migrationInProgress;
        // The accepted canonical target attempt owns this completion.
        private CompletionStage<Void> terminal;
        private final ZLinkActivationAdmission.Permit admissionPermit;
        private final Object owner;

        private Attempt(
                UUID relocationId,
                ObjectKey objectKey,
                ZLinkActivationAdmission.Permit admissionPermit,
                Object owner) {
            this.relocationId = relocationId;
            this.objectKey = objectKey;
            this.admissionPermit = admissionPermit;
            this.owner = owner;
        }

        Object owner() {
            return owner;
        }

        private void closeAdmission() {
            if (admissionPermit != null) admissionPermit.close();
        }

        boolean hasAdmissionPermit() {
            return admissionPermit != null && admissionPermit.isHeld();
        }

        private boolean hasTargetOwner() {
            return terminal != null;
        }

        UUID relocationId() {
            return relocationId;
        }

        ObjectKey objectKey() {
            return objectKey;
        }
    }

    private final Consumer<Attempt> released;

    ZLinkActorJoinPrewarmRegistry() {
        this(ignored -> {});
    }

    ZLinkActorJoinPrewarmRegistry(Consumer<Attempt> released) {
        this.released = Objects.requireNonNull(released, "released");
    }

    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<UUID, Attempt> byRelocation = new HashMap<>();
    private final Map<ObjectKey, UUID> byObject = new HashMap<>();
    private boolean shutdownSealed;

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    Attempt register(
            UUID relocationId, String actorId, long objectGeneration, Consumer<Attempt> evicted) {
        return register(relocationId, actorId, objectGeneration, () -> {}, evicted);
    }

    Attempt register(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            Runnable requireAdmission,
            Consumer<Attempt> evicted) {
        return registerAttempt(
                        relocationId,
                        actorId,
                        objectGeneration,
                        requireAdmission,
                        null,
                        null,
                        evicted)
                .created();
    }

    Attempt register(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            Runnable requireAdmission,
            Object owner,
            Consumer<Attempt> evicted) {
        return registerAttempt(
                        relocationId,
                        actorId,
                        objectGeneration,
                        requireAdmission,
                        null,
                        owner,
                        evicted)
                .created();
    }

    /**
     * Registers a new attempt and transfers {@code admissionPermit} to it when this call creates
     * the entry. Returns {@code null} if {@code relocationId} was already registered, leaving
     * {@code admissionPermit} with the caller.
     */
    Attempt register(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            Runnable requireAdmission,
            ZLinkActivationAdmission.Permit admissionPermit,
            Object owner,
            Consumer<Attempt> evicted) {
        return registerAttempt(
                        relocationId,
                        actorId,
                        objectGeneration,
                        requireAdmission,
                        Objects.requireNonNull(admissionPermit, "admissionPermit"),
                        owner,
                        evicted)
                .created();
    }

    private RegistrationState registerAttempt(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            Runnable requireAdmission,
            ZLinkActivationAdmission.Permit admissionPermit,
            Object owner,
            Consumer<Attempt> evicted) {
        RegistrationState registration =
                inStateLane(
                        () -> {
                            requireAdmission.run();
                            return registerOnLane(
                                    relocationId,
                                    actorId,
                                    objectGeneration,
                                    admissionPermit,
                                    owner);
                        });
        if (registration.displaced() != null) {
            Attempt displaced = registration.displaced().attempt();
            if (!displaced.hasTargetOwner()) {
                released.accept(displaced);
                displaced.closeAdmission();
            } else {
                displaced.terminal.whenComplete(
                        (ignored, failure) -> {
                            released.accept(displaced);
                            displaced.closeAdmission();
                        });
            }
        }
        evictOutsideLane(registration.displaced(), evicted);
        return registration;
    }

    private RegistrationState registerOnLane(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            ZLinkActivationAdmission.Permit admissionPermit,
            Object owner) {
        Objects.requireNonNull(relocationId, "relocationId");
        ObjectKey key = new ObjectKey(actorId, objectGeneration);
        Attempt existing = byRelocation.get(relocationId);
        if (existing != null) return new RegistrationState(null, null);
        if (shutdownSealed) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    "Actor Join preparation is sealed for shutdown");
        }
        Attempt attempt = new Attempt(relocationId, key, admissionPermit, owner);
        if (admissionPermit != null) {
            admissionPermit.transfer();
        }
        Attempt displaced = null;
        UUID displacedId = byObject.get(key);
        if (displacedId != null && !displacedId.equals(relocationId)) {
            displaced = byRelocation.remove(displacedId);
            byObject.remove(key, displacedId);
        }
        byRelocation.put(relocationId, attempt);
        byObject.put(key, relocationId);
        return new RegistrationState(attempt, detachEvictionOnLane(displaced));
    }

    boolean hasAdmissionPermit(UUID relocationId) {
        return inStateLane(
                () -> {
                    Attempt attempt = byRelocation.get(relocationId);
                    return attempt != null && attempt.hasAdmissionPermit();
                });
    }

    Optional<Attempt> find(UUID relocationId) {
        return inStateLane(() -> Optional.ofNullable(byRelocation.get(relocationId)));
    }

    IngressRoute parkOrDeliver(
            String actorId, long objectGeneration, Supplier<ParkedMessage> message) {
        DeliveryState delivery =
                inStateLane(() -> parkOrDeliverOnLane(actorId, objectGeneration, message));
        if (delivery == null) return IngressRoute.NOT_FOUND;
        if (delivery.sink() == null) return IngressRoute.PARKED;
        delivery.sink().accept(message.get());
        return IngressRoute.DELIVERED;
    }

    private DeliveryState parkOrDeliverOnLane(
            String actorId, long objectGeneration, Supplier<ParkedMessage> message) {
        UUID relocationId = byObject.get(new ObjectKey(actorId, objectGeneration));
        if (relocationId == null) return null;
        Attempt attempt = byRelocation.get(relocationId);
        if (attempt == null) return null;
        if (attempt.installedSink != null && !attempt.migrationInProgress) {
            return new DeliveryState(attempt.installedSink);
        }
        attempt.parked.add(message.get());
        return new DeliveryState(null);
    }

    void completeMigration(
            UUID relocationId,
            Consumer<ParkedMessage> deliver,
            Runnable installed,
            Runnable liveAbort) {
        MigrationState migration =
                inStateLane(() -> completeMigrationOnLane(relocationId, deliver, liveAbort));
        migration.parked().forEach(deliver);
        installed.run();
        List<ParkedMessage> arrivalsDuringInstall =
                inStateLane(
                        () ->
                                completeMigrationInstallOnLane(
                                        relocationId, migration.attempt(), deliver));
        arrivalsDuringInstall.forEach(deliver);
    }

    private MigrationState completeMigrationOnLane(
            UUID relocationId, Consumer<ParkedMessage> deliver, Runnable liveAbort) {
        Objects.requireNonNull(deliver, "deliver");
        Objects.requireNonNull(liveAbort, "liveAbort");
        Attempt attempt = byRelocation.get(relocationId);
        if (attempt == null) throw new SupersededAttemptException(relocationId);
        if (attempt.liveAbort == null) attempt.liveAbort = liveAbort;
        attempt.migrationInProgress = true;
        return new MigrationState(attempt, drainParkedOnLane(attempt));
    }

    private List<ParkedMessage> completeMigrationInstallOnLane(
            UUID relocationId, Attempt expected, Consumer<ParkedMessage> deliver) {
        if (byRelocation.get(relocationId) != expected) return List.of();
        expected.installedSink = deliver;
        expected.migrationInProgress = false;
        return drainParkedOnLane(expected);
    }

    ZLinkStateLane stateLane() {
        return stateLane;
    }

    CompletionStage<Boolean> begin(
            UUID relocationId,
            Instant arrivedAt,
            Supplier<Instant> preparationDeadline,
            CompletionStage<Void> terminal,
            Runnable superseded) {
        Supplier<Boolean> takeover =
                () -> {
                    boolean claimed =
                            beginOnLane(
                                    relocationId,
                                    arrivedAt,
                                    preparationDeadline,
                                    terminal,
                                    superseded);
                    if (claimed) {
                        // Release even if endPrepare ran before beginOnLane on this lane.
                        terminal.whenComplete(
                                (ignored, failure) -> releaseAsync(relocationId, terminal));
                    }
                    return claimed;
                };
        return stateLane.isOnLane()
                ? CompletableFuture.completedFuture(takeover.get())
                : stateLane.runAsync(takeover);
    }

    private boolean beginOnLane(
            UUID relocationId,
            Instant arrivedAt,
            Supplier<Instant> preparationDeadline,
            CompletionStage<Void> terminal,
            Runnable superseded) {
        Attempt current = byRelocation.get(relocationId);
        if (current != null && current.terminal == terminal) return true;
        Instant deadline = preparationDeadline.get();
        // Ordinary Actor relocation shares PREPARE (relocation flow §4.3)
        // and has no command-28 preparation. After assembly, claimRecovery
        // requires an approval for any Join identified by Join saved work.
        if (current == null && deadline == null) return false;
        if (current == null || deadline == null || !arrivedAt.isBefore(deadline)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor Join preparation is unavailable at PREPARE arrival");
        }
        current.terminal = terminal;
        current.liveAbort = superseded;
        return true;
    }

    CompletionStage<Void> expire(Attempt expected) {
        Objects.requireNonNull(expected, "expected");
        CompletionStage<Release> expiry;
        synchronized (stateLane) {
            expiry = stateLane.runAsync(() -> releaseUnclaimedOnLane(expected));
        }
        return expiry.thenAccept(
                release -> {
                    if (release != null) finishRelease(release);
                });
    }

    void expireNow(Attempt expected) {
        Objects.requireNonNull(expected, "expected");
        Release release = inStateLane(() -> releaseUnclaimedOnLane(expected));
        if (release != null) finishRelease(release);
    }

    CompletionStage<Void> discardUnclaimedForShutdown() {
        var releases =
                inStateLane(
                        () -> {
                            shutdownSealed = true;
                            var discarded = new ArrayList<Release>();
                            for (Attempt attempt : List.copyOf(byRelocation.values())) {
                                var release = releaseUnclaimedOnLane(attempt);
                                if (release != null) discarded.add(release);
                            }
                            return discarded;
                        });
        return releases.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : ZLinkTeardownExecutor.submit(() -> releases.forEach(this::finishRelease));
    }

    private Release releaseUnclaimedOnLane(Attempt expected) {
        Attempt attempt = byRelocation.get(expected.relocationId());
        return attempt == expected && !attempt.hasTargetOwner()
                ? releaseOnLane(expected.relocationId())
                : null;
    }

    CompletionStage<Void> discard(UUID relocationId) {
        var prepared =
                stateLane.isOnLane()
                        ? CompletableFuture.completedFuture(prepareDiscardOnLane(relocationId))
                        : stateLane
                                .runAsync(() -> prepareDiscardOnLane(relocationId))
                                .toCompletableFuture();
        var result = new CompletableFuture<Void>();
        ZLinkStateLane.publishOutsideLane(
                prepared,
                (action, failure) -> {
                    if (failure != null) result.completeExceptionally(failure);
                    else
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages
                                .fromStageSupplier(action)
                                .whenComplete(
                                        (ignored, terminal) -> {
                                            if (terminal == null) result.complete(null);
                                            else result.completeExceptionally(terminal);
                                        });
                });
        return result;
    }

    private Supplier<CompletionStage<Void>> prepareDiscardOnLane(UUID relocationId) {
        Attempt attempt = byRelocation.get(relocationId);
        if (attempt == null) return () -> CompletableFuture.completedFuture(null);
        if (!attempt.hasTargetOwner()) {
            var release = releaseOnLane(relocationId);
            return () -> {
                if (release != null) finishRelease(release);
                return CompletableFuture.completedFuture(null);
            };
        }
        var terminal = attempt.terminal;
        var abort = attempt.liveAbort;
        return () -> {
            if (abort != null) abort.run();
            return terminal;
        };
    }

    void detachIngress(UUID relocationId) {
        List<ParkedMessage> parked =
                inStateLane(
                        () -> {
                            Attempt attempt = byRelocation.get(relocationId);
                            if (attempt == null) return List.of();
                            byObject.remove(attempt.objectKey(), relocationId);
                            attempt.installedSink = null;
                            attempt.liveAbort = null;
                            return drainParkedOnLane(attempt);
                        });
        failParkedOutsideLane(parked);
    }

    CompletionStage<Void> releaseAsync(UUID relocationId, CompletionStage<Void> terminal) {
        return stateLane
                .runAsync(
                        () -> {
                            Attempt current = byRelocation.get(relocationId);
                            if (current == null || current.terminal != terminal) {
                                // Supersession removes the displaced attempt and binds its cleanup
                                // to its own terminal, so never remove a later attempt by ID.
                                return null;
                            }
                            return releaseOnLane(relocationId);
                        })
                .thenAccept(
                        release -> {
                            if (release != null) finishRelease(release);
                        });
    }

    private void finishRelease(Release release) {
        released.accept(release.attempt());
        release.attempt().closeAdmission();
        if (release.parked() != null) failParkedOutsideLane(release.parked());
    }

    private Release releaseOnLane(UUID relocationId) {
        Attempt attempt = byRelocation.remove(relocationId);
        if (attempt == null) return null;
        byObject.remove(attempt.objectKey(), relocationId);
        return new Release(attempt, drainParkedOnLane(attempt));
    }

    boolean isEmpty() {
        return inStateLane(byRelocation::isEmpty);
    }

    private EvictionState detachEvictionOnLane(Attempt displaced) {
        return displaced == null
                ? null
                : new EvictionState(displaced, displaced.liveAbort, drainParkedOnLane(displaced));
    }

    private static List<ParkedMessage> drainParkedOnLane(Attempt attempt) {
        List<ParkedMessage> parked = List.copyOf(attempt.parked);
        attempt.parked.clear();
        return parked;
    }

    private static void evictOutsideLane(EvictionState displaced, Consumer<Attempt> evicted) {
        if (displaced == null) return;
        if (displaced.abort() != null) displaced.abort().run();
        else if (evicted != null) evicted.accept(displaced.attempt());
        failParkedOutsideLane(displaced.parked());
    }

    private static void failParkedOutsideLane(List<ParkedMessage> parked) {
        if (parked.isEmpty()) return;
        IllegalStateException aborted =
                new IllegalStateException("Actor Join relocation temporary queue was aborted");
        for (ParkedMessage message : parked) {
            if (message.failure() != null) message.failure().accept(aborted);
        }
    }

    private record Release(Attempt attempt, List<ParkedMessage> parked) {}

    private record RegistrationState(Attempt created, EvictionState displaced) {}

    private record EvictionState(Attempt attempt, Runnable abort, List<ParkedMessage> parked) {}

    private record DeliveryState(Consumer<ParkedMessage> sink) {}

    private record MigrationState(Attempt attempt, List<ParkedMessage> parked) {}
}
