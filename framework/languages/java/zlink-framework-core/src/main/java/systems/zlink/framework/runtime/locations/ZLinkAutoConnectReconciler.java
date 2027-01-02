package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeerResolver;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

final class ZLinkAutoConnectReconciler {
    private final ZLinkAutoConnectPlanner.Local local;
    private final ZLinkAutoConnectPeerResolver peers;
    private final ZLinkAutoConnectExecutor executor;
    private final ZLinkLocationOptions options;
    private final LongSupplier nanoTime;
    private final Consumer<? super ZlinkConnectException> runtimeErrorSink;
    private final Map<String, ZLinkAutoConnectPlanner.Target> active = new HashMap<>();
    private final Map<String, ZLinkAutoConnectPlanner.Target> notRequired = new HashMap<>();
    private Map<String, ZLinkAutoConnectPlanner.Target> lastDesired = Map.of();
    private final Map<String, ZLinkAutoConnectPlanner.Target> observedManual = new HashMap<>();
    private final Map<String, ZLinkAutoConnectPlanner.Target> admissionExpectations =
            new HashMap<>();
    private boolean storeFailed;
    private long storeFailureStartedNanos = -1;
    private long recoveryDeferUntilNanos = Long.MIN_VALUE;

    ZLinkAutoConnectReconciler(
            ZLinkAutoConnectPlanner.Local local,
            ZLinkAutoConnectPeerResolver peers,
            ZLinkAutoConnectExecutor executor,
            ZLinkLocationOptions options,
            LongSupplier nanoTime,
            Consumer<? super ZlinkConnectException> runtimeErrorSink) {
        this.local = Objects.requireNonNull(local, "local");
        this.peers = Objects.requireNonNull(peers, "peers");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.options = Objects.requireNonNull(options, "options");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.runtimeErrorSink = Objects.requireNonNull(runtimeErrorSink, "runtimeErrorSink");
    }

    boolean storeFailed() {
        return storeFailed;
    }

    CompletionStage<Void> tick() {
        return tick(Runnable::run, () -> false);
    }

    CompletionStage<Void> tick(
            Executor continuationExecutor, ZLinkStoreCancellation.Admission cancellation) {
        long scanStarted = nanoTime.getAsLong();
        boolean recovering = storeFailed || scanStarted < recoveryDeferUntilNanos;
        return peers.scanPeers(local.type(), local.meshName(), null, cancellation)
                .handleAsync(
                        (scan, failure) -> {
                            if (failure != null) {
                                if (!storeFailed) storeFailureStartedNanos = nanoTime.getAsLong();
                                storeFailed = true;
                                retryPendingTargetsWithinStoreFailureGrace();
                                return CompletableFuture.<Void>completedFuture(null);
                            }
                            if (!recovering) scan.confirmAbsence().run();
                            return reconcile(scan.rows(), continuationExecutor, recovering);
                        },
                        continuationExecutor)
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> shutdown() {
        active.values()
                .forEach(target -> attemptConnection(() -> executor.disconnectOnShutdown(target)));
        CompletionStage<Void> removed = CompletableFuture.completedFuture(null);
        for (var target : admissionExpectations.values()) {
            removed = removed.thenCompose(ignored -> executor.forgetAdmissionExpectation(target));
        }
        return removed.thenRun(
                () -> {
                    notRequired.values().forEach(executor::clearNotRequired);
                    active.clear();
                    notRequired.clear();
                    admissionExpectations.clear();
                });
    }

    CompletionStage<Void> markDraining() {
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> reconcile(
            List<ZLinkAutoConnectPeer> rows, Executor continuationExecutor, boolean recovering) {
        if (storeFailed) {
            storeFailed = false;
            storeFailureStartedNanos = -1;
            recoveryDeferUntilNanos = nanoTime.getAsLong() + options.ownerLeaseTtl().toNanos();
        }
        Map<String, ZLinkAutoConnectPlanner.Target> desired =
                ZLinkAutoConnectPlanner.computeDesired(local, rows);
        Map<String, ZLinkAutoConnectPlanner.Target> nextNotRequired =
                ZLinkAutoConnectPlanner.computeNotRequired(local, rows);
        Map<String, ZLinkAutoConnectPlanner.Target> nextExpectations = new HashMap<>();
        Set<RoutingId> livePeers = new HashSet<>();
        for (ZLinkAutoConnectPeer row : rows) {
            ZLinkAutoConnectPlanner.Target target =
                    ZLinkAutoConnectPlanner.trackableTarget(local, row);
            if (target != null && ZLinkAutoConnectPlanner.hasRid(target.nodeRid())) {
                livePeers.add(target.nodeRid());
                nextExpectations.put(target.nodeRid().toHex(), target);
            }
        }
        executor.updateLiveDiscoveryPeers(livePeers);
        // MeshNode §7.1: keep an existing admission on either side, never redial
        // a missing peer or let it occupy an endpoint claimed by its replacement.
        var endpoints = new HashSet<String>();
        nextExpectations.values().forEach(target -> endpoints.add(target.endpoint()));
        var retained = new HashSet<String>();
        admissionExpectations.forEach(
                (rid, previous) -> {
                    if (!nextExpectations.containsKey(rid)
                            && !endpoints.contains(previous.endpoint())
                            && (recovering || executor.admitted(previous))) {
                        if (!recovering) executor.retireDeferredTarget(previous);
                        nextExpectations.put(rid, previous);
                        retained.add(previous.key());
                    }
                });
        if (recovering) {
            lastDesired.forEach(
                    (key, target) -> {
                        if (retained.contains(key)
                                || !ZLinkAutoConnectPlanner.hasRid(target.nodeRid()))
                            desired.putIfAbsent(key, target);
                    });
        }
        // Runtime monitoring §5: a peer that needs no connection is never shown as not connected.
        // It is marked before its expectation is registered and cleared after that is forgotten.
        nextNotRequired.forEach(
                (key, target) -> {
                    ZLinkAutoConnectPlanner.Target current = notRequired.get(key);
                    if (current == null || !current.endpoint().equals(target.endpoint())) {
                        notRequired.put(key, target);
                        executor.markNotRequired(target);
                    }
                });
        CompletionStage<Void> registered = CompletableFuture.completedFuture(null);
        for (var entry : admissionExpectations.entrySet()) {
            if (!nextExpectations.containsKey(entry.getKey())) {
                registered =
                        registered.thenComposeAsync(
                                ignored -> executor.forgetAdmissionExpectation(entry.getValue()),
                                continuationExecutor);
            }
        }
        for (var entry : nextExpectations.entrySet()) {
            if (!entry.getValue().equals(admissionExpectations.get(entry.getKey()))) {
                registered =
                        registered.thenComposeAsync(
                                ignored -> executor.observeAdmissionExpectation(entry.getValue()),
                                continuationExecutor);
            }
        }
        CompletionStage<Void> refreshed =
                registered.thenComposeAsync(
                        ignored -> executor.refreshSessionFences(rows), continuationExecutor);
        CompletionStage<Void> reconciled =
                registered.thenRunAsync(
                        () -> {
                            admissionExpectations.clear();
                            admissionExpectations.putAll(nextExpectations);
                            lastDesired = Map.copyOf(desired);
                            notRequired.values().stream()
                                    .filter(
                                            previous ->
                                                    nextNotRequired.values().stream()
                                                            .noneMatch(
                                                                    next ->
                                                                            samePeerIdentity(
                                                                                    previous,
                                                                                    next)))
                                    .forEach(executor::clearNotRequired);
                            notRequired.clear();
                            notRequired.putAll(nextNotRequired);
                            Map<String, ZLinkAutoConnectPlanner.Target> manualSnapshot =
                                    new HashMap<>();
                            for (ZLinkAutoConnectPeer row : rows) {
                                ZLinkAutoConnectPlanner.Target target =
                                        ZLinkAutoConnectPlanner.trackableTarget(local, row);
                                if (target == null
                                        || !executor.isManual(target)
                                        || desired.containsKey(target.key())) continue;
                                ZLinkAutoConnectPlanner.Target previous =
                                        observedManual.values().stream()
                                                .filter(
                                                        candidate ->
                                                                samePeerIdentity(candidate, target))
                                                .findFirst()
                                                .orElse(null);
                                if (previous != null
                                        && (!previous.key().equals(target.key())
                                                || !previous.endpoint().equals(target.endpoint())
                                                || !Objects.equals(
                                                        previous.ownerId(), target.ownerId()))) {
                                    if (!attemptConnection(
                                            () -> executor.replace(previous, target))) continue;
                                    observedManual.remove(previous.key());
                                }
                                manualSnapshot.put(target.key(), target);
                            }
                            observedManual.putAll(manualSnapshot);
                            List<String> toRemove = new ArrayList<>();
                            active.keySet().stream()
                                    .filter(
                                            key ->
                                                    !desired.containsKey(key)
                                                            && !retained.contains(key))
                                    .forEach(toRemove::add);
                            toRemove.forEach(
                                    key -> {
                                        ZLinkAutoConnectPlanner.Target target = active.get(key);
                                        if (attemptConnection(() -> executor.disconnect(target)))
                                            active.remove(key);
                                    });
                            for (Map.Entry<String, ZLinkAutoConnectPlanner.Target> entry :
                                    desired.entrySet()) {
                                ZLinkAutoConnectPlanner.Target current = active.get(entry.getKey());
                                ZLinkAutoConnectPlanner.Target target = entry.getValue();
                                if (current == null) {
                                    if (attemptConnection(() -> executor.connect(target)))
                                        active.put(entry.getKey(), target);
                                } else if ((!current.endpoint().equals(target.endpoint())
                                                || !Objects.equals(
                                                        current.ownerId(), target.ownerId()))
                                        && attemptConnection(
                                                () -> executor.replace(current, target))) {
                                    active.put(entry.getKey(), target);
                                }
                            }
                        },
                        continuationExecutor);
        return CompletableFuture.allOf(
                refreshed.toCompletableFuture(), reconciled.toCompletableFuture());
    }

    private boolean attemptConnection(BooleanSupplier operation) {
        try {
            return operation.getAsBoolean();
        } catch (ZlinkConnectException failure) {
            runtimeErrorSink.accept(failure);
            return false;
        }
    }

    private static boolean samePeerIdentity(
            ZLinkAutoConnectPlanner.Target left, ZLinkAutoConnectPlanner.Target right) {
        return ZLinkAutoConnectPlanner.hasRid(left.nodeRid())
                        && ZLinkAutoConnectPlanner.hasRid(right.nodeRid())
                ? left.role() == right.role() && left.nodeRid().equals(right.nodeRid())
                : left.role() == right.role() && left.endpoint().equals(right.endpoint());
    }

    private void retryPendingTargetsWithinStoreFailureGrace() {
        if (storeFailureStartedNanos < 0
                || options.storeFailureGrace().isZero()
                || options.storeFailureGrace().isNegative()
                || nanoTime.getAsLong() - storeFailureStartedNanos
                        > options.storeFailureGrace().toNanos()) return;
        lastDesired.forEach(
                (key, target) -> {
                    if (!active.containsKey(key)
                            && attemptConnection(() -> executor.connect(target)))
                        active.put(key, target);
                });
    }
}
