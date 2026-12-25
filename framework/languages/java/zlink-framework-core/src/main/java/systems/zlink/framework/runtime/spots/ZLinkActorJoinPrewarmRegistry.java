package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkJoinDiag;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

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

        private Attempt(UUID relocationId, ObjectKey objectKey) {
            this.relocationId = relocationId;
            this.objectKey = objectKey;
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

    private final Consumer<UUID> released;

    ZLinkActorJoinPrewarmRegistry() {
        this(ignored -> {});
    }

    ZLinkActorJoinPrewarmRegistry(Consumer<UUID> released) {
        this.released = Objects.requireNonNull(released, "released");
    }

    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<UUID, Attempt> byRelocation = new HashMap<>();
    private final Map<ObjectKey, UUID> byObject = new HashMap<>();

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
        RegistrationState registration =
                inStateLane(
                        () -> {
                            requireAdmission.run();
                            return registerOnLane(relocationId, actorId, objectGeneration);
                        });
        if (registration.displaced() != null
                && !registration.displaced().attempt().hasTargetOwner()) {
            released.accept(registration.displaced().attempt().relocationId());
        }
        evictOutsideLane(registration.displaced(), evicted);
        return registration.attempt();
    }

    private RegistrationState registerOnLane(
            UUID relocationId, String actorId, long objectGeneration) {
        Objects.requireNonNull(relocationId, "relocationId");
        ObjectKey key = new ObjectKey(actorId, objectGeneration);
        Attempt existing = byRelocation.get(relocationId);
        if (existing != null) return new RegistrationState(existing, null);
        Attempt displaced = null;
        UUID displacedId = byObject.get(key);
        if (displacedId != null && !displacedId.equals(relocationId)) {
            displaced = byRelocation.remove(displacedId);
            byObject.remove(key, displacedId);
        }
        Attempt attempt = new Attempt(relocationId, key);
        byRelocation.put(relocationId, attempt);
        byObject.put(key, relocationId);
        return new RegistrationState(attempt, detachEvictionOnLane(displaced));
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
        ZLinkJoinDiag.record("reserve.prewarmCompleteMigration", "reloc=" + relocationId);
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
                () ->
                        beginOnLane(
                                relocationId, arrivedAt, preparationDeadline, terminal, superseded);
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

    CompletionStage<Void> expire(UUID relocationId) {
        CompletionStage<List<ParkedMessage>> expiry;
        synchronized (stateLane) {
            expiry = stateLane.runAsync(() -> releaseUnclaimedOnLane(relocationId));
        }
        return expiry.thenAccept(
                parked -> {
                    if (parked != null) finishRelease(relocationId, parked);
                });
    }

    CompletionStage<Void> discardUnclaimedForShutdown() {
        return stateLane
                .runAsync(
                        () -> {
                            var releases = new ArrayList<Release>();
                            for (UUID relocationId : List.copyOf(byRelocation.keySet())) {
                                var parked = releaseUnclaimedOnLane(relocationId);
                                if (parked != null) releases.add(new Release(relocationId, parked));
                            }
                            return releases;
                        })
                .thenCompose(
                        releases ->
                                releases.isEmpty()
                                        ? CompletableFuture.completedFuture(null)
                                        : ZLinkTeardownExecutor.submit(
                                                () -> releases.forEach(this::finishRelease)));
    }

    private List<ParkedMessage> releaseUnclaimedOnLane(UUID relocationId) {
        Attempt attempt = byRelocation.get(relocationId);
        return attempt == null || attempt.hasTargetOwner() ? null : releaseOnLane(relocationId);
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
            var parked = releaseOnLane(relocationId);
            return () -> {
                finishRelease(relocationId, parked);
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
        ZLinkJoinDiag.record("discard.prewarmDetach", "reloc=" + relocationId);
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
                            if (current == null) {
                                // Supersession can remove the queue before its owner ends.
                                return List.<ParkedMessage>of();
                            }
                            return current.terminal == terminal
                                    ? releaseOnLane(relocationId)
                                    : null;
                        })
                .thenAccept(
                        parked -> {
                            if (parked != null) finishRelease(relocationId, parked);
                        });
    }

    private void finishRelease(Release release) {
        finishRelease(release.relocationId(), release.parked());
    }

    private void finishRelease(UUID relocationId, List<ParkedMessage> parked) {
        released.accept(relocationId);
        if (parked != null) failParkedOutsideLane(parked);
    }

    private List<ParkedMessage> releaseOnLane(UUID relocationId) {
        Attempt attempt = byRelocation.remove(relocationId);
        if (attempt == null) return null;
        ZLinkJoinDiag.record("discard.prewarmRelease", "reloc=" + relocationId);
        byObject.remove(attempt.objectKey(), relocationId);
        return drainParkedOnLane(attempt);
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

    private record Release(UUID relocationId, List<ParkedMessage> parked) {}

    private record RegistrationState(Attempt attempt, EvictionState displaced) {}

    private record EvictionState(Attempt attempt, Runnable abort, List<ParkedMessage> parked) {}

    private record DeliveryState(Consumer<ParkedMessage> sink) {}

    private record MigrationState(Attempt attempt, List<ParkedMessage> parked) {}
}
