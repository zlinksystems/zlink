package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Owns the transfer-only backlog and bounded source-retirement state. */
final class ZLinkActorTransferHandoff implements AutoCloseable {
    private final ScheduledExecutorService retirementsExecutor =
            Executors.newSingleThreadScheduledExecutor(
                    runnable -> {
                        Thread thread = new Thread(runnable, "zlink-actor-transfer-retirement");
                        thread.setDaemon(true);
                        return thread;
                    });

    // This transfer's C2 state is owned by one lane. Scheduler, packet terminal,
    // suppression, and removal callbacks deliberately run after their state turn.
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<String, Backlog> backlogs = new HashMap<>();
    private long arrivalIndex;
    // The authoritative tenure registry is partitioned by Actor id. Only existence is read
    // outside the lane; each token map and the coupled handoff state remain lane-owned.
    // Tokens preserve A->B->A tenures and fence older retirement callbacks.
    private final Map<String, Map<Long, MessageFollowSource>> messageFollowSources =
            new ConcurrentHashMap<>();
    private final Set<Retention> retirements = new HashSet<>();
    private long messageFollowToken;
    private final ZLinkMessageFollowSuppressionRegistry messageFollowSuppression =
            new ZLinkMessageFollowSuppressionRegistry();
    private boolean closed;

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    void begin(String actorId) {
        inStateLane(
                () -> {
                    requireOpen();
                    backlogs.put(actorId, new Backlog());
                    return null;
                });
    }

    ZLinkActorHandoffPacket capture(
            String actorId,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute,
            WireRecord acceptedJournalRecord) {
        CaptureResult result =
                inStateLane(
                        () -> {
                            Backlog backlog = backlogs.get(actorId);
                            if (backlog == null) {
                                return null;
                            }
                            ZLinkActorHandoffPacket packet =
                                    new ZLinkActorHandoffPacket(
                                            ++arrivalIndex,
                                            header,
                                            payload,
                                            replyRoute,
                                            acceptedJournalRecord);
                            if (backlogs.get(actorId) != backlog) {
                                return new CaptureResult(null, packet);
                            }
                            long bytes = packet.retainedBytes();
                            backlog.packets.add(packet);
                            backlog.bytes += bytes;
                            return new CaptureResult(packet, null);
                        });
        if (result == null) {
            return null;
        }
        if (result.discarded() != null) {
            result.discarded().close();
        }
        return result.captured();
    }

    List<ZLinkActorHandoffPacket> take(String actorId) {
        return inStateLane(
                () -> {
                    Backlog backlog = backlogs.get(actorId);
                    if (backlog == null) {
                        return List.of();
                    }
                    List<ZLinkActorHandoffPacket> snapshot = List.copyOf(backlog.packets);
                    backlog.packets.clear();
                    backlog.bytes = 0;
                    return snapshot;
                });
    }

    int pendingCount(String actorId) {
        return inStateLane(
                () -> {
                    Backlog backlog = backlogs.get(actorId);
                    return backlog == null ? 0 : backlog.packets.size();
                });
    }

    List<ZLinkActorHandoffPacket> finish(String actorId) {
        return inStateLane(
                () -> {
                    Backlog backlog = backlogs.remove(actorId);
                    return backlog == null ? List.of() : List.copyOf(backlog.packets);
                });
    }

    void fail(String actorId, Throwable error) {
        List<ZLinkActorHandoffPacket> packets =
                inStateLane(
                        () -> {
                            Backlog backlog = backlogs.remove(actorId);
                            return backlog == null ? List.of() : List.copyOf(backlog.packets);
                        });
        packets.forEach(
                packet -> {
                    if (packet.fail(error)) {
                        packet.close();
                    }
                });
    }

    void retain(
            String actorId,
            String sourceMeshName,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            String targetMeshName,
            Duration duration,
            Consumer<MessageFollowSource> removal) {
        retain(
                actorId,
                sourceMeshName,
                sourceActorRef,
                targetActorRef,
                null,
                targetMeshName,
                null,
                null,
                duration,
                removal);
    }

    void retain(
            String actorId,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            String targetMeshName,
            Duration duration,
            Consumer<MessageFollowSource> removal) {
        retain(
                actorId,
                targetMeshName,
                sourceActorRef,
                targetActorRef,
                targetMeshName,
                duration,
                removal);
    }

    void retain(
            String actorId,
            String sourceMeshName,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress,
            String targetMeshName,
            Duration duration,
            Consumer<MessageFollowSource> removal) {
        retain(
                actorId,
                sourceMeshName,
                sourceActorRef,
                targetActorRef,
                targetAddress,
                targetMeshName,
                null,
                null,
                duration,
                removal);
    }

    void retain(
            String actorId,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            Duration duration,
            Consumer<MessageFollowSource> removal) {
        retain(
                actorId,
                targetMeshName,
                sourceActorRef,
                targetActorRef,
                targetAddress,
                targetMeshName,
                sourceRoute,
                targetRoute,
                duration,
                removal);
    }

    void retain(
            String actorId,
            String sourceMeshName,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            Duration duration,
            Consumer<MessageFollowSource> removal) {
        if (sourceMeshName == null || sourceMeshName.isBlank()) {
            throw new IllegalArgumentException("Message Follow source Mesh name is required");
        }
        if (targetMeshName == null || targetMeshName.isBlank()) {
            throw new IllegalArgumentException("Message Follow target Mesh name is required");
        }
        RetainState retainedState =
                inStateLane(
                        () -> {
                            requireOpen();
                            if (targetAddress != null
                                    && (sourceRoute == null || targetRoute == null)) {
                                throw new IllegalArgumentException(
                                        "exact source and target routes are required when a Message"
                                                + " Follow target address is set");
                            }
                            MessageFollowSource source =
                                    new MessageFollowSource(
                                            sourceActorRef,
                                            sourceMeshName,
                                            targetActorRef,
                                            targetAddress,
                                            targetMeshName,
                                            sourceRoute,
                                            targetRoute,
                                            null,
                                            ++messageFollowToken,
                                            true,
                                            messageFollowSuppression);
                            MessageFollowSource replaced =
                                    sourceRoute == null
                                            ? newestSource(actorId, false)
                                            : exactSource(sourceRoute);
                            if (replaced != null) {
                                removeSource(replaced);
                            }
                            putSource(source);
                            Retention retained = new Retention(actorId, source, removal);
                            retirements.add(retained);
                            return new RetainState(source, replaced, retained);
                        });
        if (retainedState.replaced() != null) {
            retainedState.replaced().expireMessageFollowNotices();
        }
        ScheduledFuture<?> future =
                retirementsExecutor.schedule(
                        () -> retire(retainedState.retained()),
                        duration.toMillis(),
                        TimeUnit.MILLISECONDS);
        boolean retained =
                inStateLane(
                        () -> {
                            if (!retirements.contains(retainedState.retained())) {
                                return false;
                            }
                            retainedState.retained().future(future);
                            return true;
                        });
        if (!retained) {
            future.cancel(false);
        }
    }

    boolean hasMessageFollowSource(String actorId) {
        return messageFollowSources.containsKey(actorId);
    }

    Optional<MessageFollowSource> messageFollowSource(String actorId) {
        return messageFollowSource(actorId, true);
    }

    Optional<MessageFollowSource> messageFollowSource(String actorId, boolean committedOnly) {
        return inStateLane(() -> Optional.ofNullable(newestSource(actorId, committedOnly)));
    }

    Optional<MessageFollowSource> messageFollowSource(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute) {
        return inStateLane(() -> Optional.ofNullable(exactSource(sourceRoute)));
    }

    Optional<ZLinkServiceMessageFollowWireCodec.ActorRoute> messageFollowSource(
            ZLinkBackendActorRef actor) {
        return inStateLane(
                () ->
                        Optional.ofNullable(
                                        newestSource(
                                                actor.actorId(),
                                                source ->
                                                        actor.equals(source.sourceActorRef())
                                                                && source.sourceRoute() != null))
                                .map(MessageFollowSource::sourceRoute));
    }

    void stageRelocationRoute(
            String sourceMeshName,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    rawTargetRoute) {
        inStateLane(
                        () ->
                                stageRelocationRouteOnLane(
                                        sourceMeshName,
                                        targetMeshName,
                                        sourceRoute,
                                        actorRef(targetRoute),
                                        targetRoute,
                                        CompletableFuture.completedFuture(rawTargetRoute)))
                .releasePrevious();
    }

    void stageRelocationRoute(
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    rawTargetRoute) {
        stageRelocationRoute(
                targetMeshName, targetMeshName, sourceRoute, targetRoute, rawTargetRoute);
    }

    private StageRouteState stageRelocationRouteOnLane(
            String sourceMeshName,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkBackendActorRef targetActor,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            CompletableFuture<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec.ActorRouteFence>
                    rawTargetRoute) {
        requireOpen();
        MessageFollowSource previous = exactSource(sourceRoute);
        if (previous != null) {
            if (previous.committed()) {
                throw new IllegalStateException(
                        "committed Message Follow source route cannot be staged again");
            }
            removeSource(previous);
        }
        MessageFollowSource staged =
                new MessageFollowSource(
                        actorRef(sourceRoute),
                        sourceMeshName,
                        targetActor,
                        null,
                        targetMeshName,
                        sourceRoute,
                        targetRoute,
                        rawTargetRoute,
                        ++messageFollowToken,
                        false,
                        messageFollowSuppression);
        putSource(staged);
        return new StageRouteState(staged, previous);
    }

    CompletionStage<Void> stageRelocationRouteAsync(
            String sourceMeshName,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkBackendActorRef targetActor,
            CompletionStage<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec.ActorRouteFence>
                    targetFence) {
        return stateLane
                .runNowOrQueue(
                        () ->
                                stageRelocationRouteOnLane(
                                        sourceMeshName,
                                        targetMeshName,
                                        sourceRoute,
                                        targetActor,
                                        null,
                                        new CompletableFuture<>()))
                .thenApply(StageRouteState::releasePrevious)
                .thenAccept(
                        staged ->
                                targetFence.whenComplete(
                                        (target, failure) -> {
                                            if (failure != null)
                                                staged.targetReady()
                                                        .toCompletableFuture()
                                                        .completeExceptionally(failure);
                                            else if (target == null)
                                                staged.targetReady()
                                                        .toCompletableFuture()
                                                        .complete(null);
                                            else
                                                staged.refreshTarget(
                                                        ZLinkActorRuntime.messageFollowRoute(
                                                                target),
                                                        target);
                                        }));
    }

    void commitRelocationRoute(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute, Duration duration) {
        requireMessageFollowDuration(duration);
        CommitRouteState state =
                inStateLane(() -> commitRelocationRouteOnLane(sourceRoute, duration));
        if (state == null) {
            return;
        }
        ScheduledFuture<?> future =
                retirementsExecutor.schedule(
                        () -> retire(state.retained()), duration.toMillis(), TimeUnit.MILLISECONDS);
        boolean retained = inStateLane(() -> finishCommitRelocationRouteOnLane(state, future));
        if (!retained) {
            future.cancel(false);
        }
    }

    CompletionStage<Void> commitRelocationRouteAsync(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute, Duration duration) {
        requireMessageFollowDuration(duration);
        return stateLane
                .runNowOrQueue(() -> exactSource(sourceRoute))
                .thenCompose(
                        source -> {
                            if (source == null)
                                return CompletableFuture.<CommitRouteState>failedFuture(
                                        new IllegalStateException(
                                                "Message Follow source is unavailable"));
                            return source.targetReady()
                                    .thenCompose(
                                            target ->
                                                    target == null
                                                            ? abortRelocationRouteAsync(sourceRoute)
                                                                    .thenApply(
                                                                            ignored ->
                                                                                    (CommitRouteState)
                                                                                            null)
                                                            : stateLane.runNowOrQueue(
                                                                    () ->
                                                                            commitRelocationRouteOnLane(
                                                                                    sourceRoute,
                                                                                    duration)));
                        })
                .thenCompose(
                        state -> {
                            if (state == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            ScheduledFuture<?> future =
                                    retirementsExecutor.schedule(
                                            () -> retire(state.retained()),
                                            duration.toMillis(),
                                            TimeUnit.MILLISECONDS);
                            return stateLane
                                    .runNowOrQueue(
                                            () -> finishCommitRelocationRouteOnLane(state, future))
                                    .thenAccept(
                                            retained -> {
                                                if (!retained) {
                                                    future.cancel(false);
                                                }
                                            });
                        });
    }

    CompletionStage<Void> stageRelocationRouteAsync(
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkBackendActorRef targetActor,
            CompletionStage<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec.ActorRouteFence>
                    targetFence) {
        return stageRelocationRouteAsync(
                targetMeshName, targetMeshName, sourceRoute, targetActor, targetFence);
    }

    private static void requireMessageFollowDuration(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("Message Follow duration must not be negative");
        }
    }

    private CommitRouteState commitRelocationRouteOnLane(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute, Duration duration) {
        MessageFollowSource source = exactSource(sourceRoute);
        if (source == null) {
            throw new IllegalStateException(
                    "pre-commit Message Follow source route is unavailable");
        }
        source.commit();
        if (duration.isZero()) {
            removeSource(source);
            source.expireMessageFollowNotices();
            return null;
        }
        Retention retained = new Retention(sourceRoute.actorId(), source, ignored -> {});
        retirements.add(retained);
        return new CommitRouteState(source, retained);
    }

    private boolean finishCommitRelocationRouteOnLane(
            CommitRouteState state, ScheduledFuture<?> future) {
        if (!retirements.contains(state.retained())) {
            return false;
        }
        state.retained().future(future);
        return true;
    }

    void refreshRelocationRoute(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    rawTargetRoute) {
        inStateLane(
                () -> {
                    MessageFollowSource source = exactSource(sourceRoute);
                    if (source == null) {
                        return null;
                    }
                    source.refreshTarget(targetRoute, rawTargetRoute);
                    return null;
                });
    }

    void abortRelocationRoute(ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute) {
        abortRelocationRoute(sourceRoute, null);
    }

    void abortRelocationRoute(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute) {
        MessageFollowSource removed =
                inStateLane(() -> abortRelocationRouteOnLane(sourceRoute, targetRoute));
        if (removed != null) {
            removed.expireMessageFollowNotices();
        }
    }

    CompletionStage<Void> abortRelocationRouteAsync(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute) {
        return stateLane
                .runNowOrQueue(() -> abortRelocationRouteOnLane(sourceRoute, null))
                .thenAccept(
                        removed -> {
                            if (removed != null) {
                                removed.expireMessageFollowNotices();
                            }
                        });
    }

    private MessageFollowSource abortRelocationRouteOnLane(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute) {
        MessageFollowSource source = exactSource(sourceRoute);
        if (source == null
                || source.committed()
                || (targetRoute != null && !targetRoute.equals(source.targetRoute()))) {
            return null;
        }
        removeSource(source);
        return source;
    }

    Optional<MessageFollowSource> takeMessageFollowSource(String actorId) {
        TakeSourceState taken =
                inStateLane(
                        () -> {
                            MessageFollowSource source = newestSource(actorId, true);
                            if (source == null) {
                                return null;
                            }
                            removeSource(source);
                            Retention retained =
                                    retirements.stream()
                                            .filter(
                                                    candidate ->
                                                            candidate.actorId().equals(actorId)
                                                                    && candidate
                                                                            .source()
                                                                            .equals(source))
                                            .findFirst()
                                            .orElse(null);
                            if (retained != null) {
                                retirements.remove(retained);
                            }
                            return new TakeSourceState(source, retained);
                        });
        if (taken == null) {
            return Optional.empty();
        }
        taken.source().expireMessageFollowNotices();
        if (taken.retained() != null && taken.retained().future() != null) {
            taken.retained().future().cancel(false);
        }
        return Optional.of(taken.source());
    }

    int messageFollowSourceCount() {
        return inStateLane(() -> messageFollowSources.values().stream().mapToInt(Map::size).sum());
    }

    int messageFollowSuppressionCount() {
        return messageFollowSuppression.size();
    }

    <T> CompletionStage<T> follow(
            String actorId,
            long objectGeneration,
            long payloadBytes,
            Supplier<CompletionStage<T>> submission) {
        return followWithQueueSnapshot(actorId, objectGeneration, payloadBytes, submission)
                .thenApply(FollowResult::value);
    }

    <T> CompletionStage<FollowResult<T>> followWithQueueSnapshot(
            String actorId,
            long objectGeneration,
            long payloadBytes,
            Supplier<CompletionStage<T>> submission) {
        MessageFollowSource source = inStateLane(() -> newestSource(actorId, true));
        if (source == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "committed Message Follow route is unavailable"));
        }
        return followWithQueueSnapshot(source, objectGeneration, payloadBytes, submission);
    }

    <T> CompletionStage<FollowResult<T>> followWithQueueSnapshot(
            MessageFollowSource source,
            long objectGeneration,
            long payloadBytes,
            Supplier<CompletionStage<T>> submission) {
        boolean current = inStateLane(() -> containsSource(source));
        if (!current) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Message Follow tenure is unavailable"));
        }
        if (source.sourceActorRef().generation() != objectGeneration
                || source.targetActorRef().generation() != objectGeneration) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            "committed Message Follow generation does not match"));
        }
        if (!source.tryAcquire(payloadBytes)) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            "committed Message Follow payload size is invalid"));
        }
        MessageFollowQueueSnapshot queueSnapshot = source.queueSnapshot();
        CompletionStage<T> submitted;
        try {
            submitted =
                    Objects.requireNonNull(
                            submission.get(), "Message Follow submission returned null");
        } catch (RuntimeException failure) {
            source.release(payloadBytes);
            return CompletableFuture.failedFuture(failure);
        }
        return submitted
                .thenApply(value -> new FollowResult<>(value, queueSnapshot))
                .whenComplete((ignored, failure) -> source.release(payloadBytes));
    }

    @Override
    public void close() {
        CloseState state =
                inStateLane(
                        () -> {
                            if (closed) {
                                return null;
                            }
                            closed = true;
                            List<Retention> retained = List.copyOf(retirements);
                            retirements.clear();
                            List<Backlog> heldBacklogs = List.copyOf(backlogs.values());
                            backlogs.clear();
                            List<MessageFollowSource> sources =
                                    messageFollowSources.values().stream()
                                            .flatMap(values -> values.values().stream())
                                            .toList();
                            messageFollowSources.clear();
                            return new CloseState(retained, heldBacklogs, sources);
                        });
        if (state == null) {
            return;
        }
        List<Supplier<? extends CompletionStage<Void>>> cleanup = new ArrayList<>();
        cleanup.add(() -> ZLinkHandlerStages.fromRunnable(retirementsExecutor::shutdownNow));
        for (MessageFollowSource source : state.sources()) {
            cleanup.add(() -> ZLinkHandlerStages.fromRunnable(source::expireMessageFollowNotices));
        }
        for (Retention retained : state.retained()) {
            cleanup.add(
                    () ->
                            ZLinkHandlerStages.fromRunnable(
                                    () -> {
                                        ScheduledFuture<?> future = retained.future();
                                        if (future != null) future.cancel(false);
                                    }));
            cleanup.add(
                    () ->
                            ZLinkHandlerStages.fromRunnable(
                                    () -> retained.removal().accept(retained.source())));
        }
        for (Backlog backlog : state.backlogs()) {
            for (ZLinkActorHandoffPacket packet : backlog.packets) {
                cleanup.add(
                        () ->
                                ZLinkHandlerStages.fromRunnable(
                                        () -> {
                                            if (packet.fail(
                                                    new IllegalStateException(
                                                            "Actor runtime closed during"
                                                                    + " transfer."))) {
                                                packet.close();
                                            }
                                        }));
            }
        }
        try {
            ZLinkHandlerStages.completeAll(cleanup).toCompletableFuture().join();
        } catch (java.util.concurrent.CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) throw cause;
            if (failure.getCause() instanceof Error cause) throw cause;
            throw failure;
        }
    }

    private void retire(Retention retained) {
        RetireState state =
                inStateLane(
                        () -> {
                            if (!retirements.remove(retained)) {
                                return null;
                            }
                            removeSource(retained.source());
                            return new RetireState(retained.source(), retained.removal());
                        });
        if (state == null) {
            return;
        }
        state.source().expireMessageFollowNotices();
        state.removal().accept(state.source());
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Actor transfer handoff is closed.");
        }
    }

    private void putSource(MessageFollowSource source) {
        messageFollowSources
                .computeIfAbsent(source.sourceActorRef().actorId(), ignored -> new HashMap<>())
                .put(source.token(), source);
    }

    private void removeSource(MessageFollowSource source) {
        String actorId = source.sourceActorRef().actorId();
        Map<Long, MessageFollowSource> sources = messageFollowSources.get(actorId);
        if (sources == null) return;
        sources.remove(source.token(), source);
        if (sources.isEmpty()) messageFollowSources.remove(actorId, sources);
    }

    private boolean containsSource(MessageFollowSource source) {
        Map<Long, MessageFollowSource> sources =
                messageFollowSources.get(source.sourceActorRef().actorId());
        return sources != null && sources.get(source.token()) == source;
    }

    private MessageFollowSource exactSource(ZLinkServiceMessageFollowWireCodec.ActorRoute route) {
        return newestSource(route.actorId(), source -> route.equals(source.sourceRoute()));
    }

    private MessageFollowSource newestSource(String actorId, boolean committedOnly) {
        return newestSource(actorId, source -> !committedOnly || source.committed());
    }

    private MessageFollowSource newestSource(String actorId, Predicate<MessageFollowSource> match) {
        Map<Long, MessageFollowSource> sources = messageFollowSources.get(actorId);
        if (sources == null) return null;
        return sources.values().stream()
                .filter(match)
                .max(Comparator.comparingLong(MessageFollowSource::token))
                .orElse(null);
    }

    private static ZLinkBackendActorRef actorRef(
            ZLinkServiceMessageFollowWireCodec.ActorRoute route) {
        return new ZLinkBackendActorRef(
                route.targetNodeRid(), route.actorId(), route.objectGeneration());
    }

    private static final class Retention {
        private final String actorId;
        private final MessageFollowSource source;
        private final Consumer<MessageFollowSource> removal;
        private ScheduledFuture<?> future;

        private Retention(
                String actorId, MessageFollowSource source, Consumer<MessageFollowSource> removal) {
            this.actorId = actorId;
            this.source = source;
            this.removal = removal;
        }

        String actorId() {
            return actorId;
        }

        MessageFollowSource source() {
            return source;
        }

        Consumer<MessageFollowSource> removal() {
            return removal;
        }

        ScheduledFuture<?> future() {
            return future;
        }

        void future(ScheduledFuture<?> future) {
            this.future = future;
        }
    }

    private static final class Backlog {
        private final List<ZLinkActorHandoffPacket> packets = new ArrayList<>();
        private long bytes;
    }

    private record CaptureResult(
            ZLinkActorHandoffPacket captured, ZLinkActorHandoffPacket discarded) {}

    private record StageRouteState(MessageFollowSource source, MessageFollowSource previous) {
        MessageFollowSource releasePrevious() {
            if (previous != null) previous.expireMessageFollowNotices();
            return source;
        }
    }

    private record RetainState(
            MessageFollowSource source, MessageFollowSource replaced, Retention retained) {}

    private record CommitRouteState(MessageFollowSource source, Retention retained) {}

    private record TakeSourceState(MessageFollowSource source, Retention retained) {}

    private record RetireState(MessageFollowSource source, Consumer<MessageFollowSource> removal) {}

    private record CloseState(
            List<Retention> retained, List<Backlog> backlogs, List<MessageFollowSource> sources) {}

    static final class MessageFollowSource {
        private final ZLinkBackendActorRef sourceActorRef;
        private final String sourceMeshName;
        private final ZLinkBackendActorRef targetActorRef;
        private final SpotTransportAddress targetAddress;
        private final String targetMeshName;
        private final ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute;
        private ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute;
        private CompletableFuture<
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                                .ActorRouteFence>
                rawTargetRoute;
        private final long token;
        private boolean committed;
        private final ZLinkMessageFollowSuppressionRegistry suppression;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final Set<ZLinkMessageFollowSuppressionRegistry.Key> suppressionKeys =
                new HashSet<>();
        private boolean suppressionExpired;
        private int pendingMessages;
        private long pendingBytes;

        private MessageFollowSource(
                ZLinkBackendActorRef sourceActorRef,
                String sourceMeshName,
                ZLinkBackendActorRef targetActorRef,
                SpotTransportAddress targetAddress,
                String targetMeshName,
                ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
                ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
                CompletableFuture<
                                systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.ActorRouteFence>
                        rawTargetRoute,
                long token,
                boolean committed,
                ZLinkMessageFollowSuppressionRegistry suppression) {
            this.sourceActorRef = Objects.requireNonNull(sourceActorRef, "sourceActorRef");
            this.sourceMeshName = Objects.requireNonNull(sourceMeshName, "sourceMeshName");
            this.targetActorRef = Objects.requireNonNull(targetActorRef, "targetActorRef");
            this.targetAddress = targetAddress;
            this.targetMeshName = targetMeshName;
            this.sourceRoute = sourceRoute;
            this.targetRoute = targetRoute;
            this.rawTargetRoute = rawTargetRoute;
            this.token = token;
            this.committed = committed;
            this.suppression = Objects.requireNonNull(suppression, "suppression");
        }

        ZLinkBackendActorRef sourceActorRef() {
            return sourceActorRef;
        }

        String sourceMeshName() {
            return sourceMeshName;
        }

        ZLinkBackendActorRef targetActorRef() {
            return targetActorRef;
        }

        SpotTransportAddress targetAddress() {
            return targetAddress;
        }

        String targetMeshName() {
            return targetMeshName;
        }

        ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute() {
            return sourceRoute;
        }

        ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute() {
            return inStateLane(() -> targetRoute);
        }

        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorRouteFence
                rawTargetRoute() {
            return inStateLane(() -> rawTargetRoute == null ? null : rawTargetRoute.getNow(null));
        }

        long token() {
            return token;
        }

        boolean committed() {
            return inStateLane(() -> committed);
        }

        void commit() {
            inStateLane(
                    () -> {
                        Objects.requireNonNull(targetRoute, "targetRoute");
                        Objects.requireNonNull(rawTargetRoute.getNow(null), "rawTargetRoute");
                        committed = true;
                        return null;
                    });
        }

        CompletionStage<
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                                .ActorRouteFence>
                targetReady() {
            return inStateLane(() -> rawTargetRoute);
        }

        void refreshTarget(
                ZLinkServiceMessageFollowWireCodec.ActorRoute target,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                                .ActorRouteFence
                        rawTarget) {
            var pending =
                    inStateLane(
                            () -> {
                                targetRoute = Objects.requireNonNull(target, "target");
                                var previous = rawTargetRoute;
                                rawTargetRoute =
                                        CompletableFuture.completedFuture(
                                                Objects.requireNonNull(rawTarget, "rawTarget"));
                                return previous;
                            });
            pending.complete(rawTarget);
        }

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }

        boolean matchesSourceRoute(ZLinkServiceMessageFollowWireCodec.ActorRoute candidate) {
            return sourceRoute != null && sourceRoute.equals(candidate);
        }

        Optional<ZLinkMessageFollowSuppressionRegistry.Claim> beginMessageFollowNotice(
                ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute) {
            ZLinkMessageFollowSuppressionRegistry.Key key =
                    inStateLane(
                            () -> {
                                if (!matchesSourceRoute(sourceRoute)
                                        || targetRoute == null
                                        || suppressionExpired) {
                                    return null;
                                }
                                ZLinkMessageFollowSuppressionRegistry.Key candidate =
                                        ZLinkMessageFollowSuppressionRegistry.Key.actor(
                                                sourceRoute, targetRoute);
                                suppressionKeys.add(candidate);
                                return candidate;
                            });
            if (key == null) {
                return Optional.empty();
            }
            Optional<ZLinkMessageFollowSuppressionRegistry.Claim> claim = suppression.begin(key);
            boolean accepted = inStateLane(() -> !suppressionExpired);
            if (accepted) {
                return claim;
            }
            suppression.expire(key);
            return Optional.empty();
        }

        void markMessageFollowNoticeSent(ZLinkMessageFollowSuppressionRegistry.Claim claim) {
            suppression.markSent(claim);
        }

        void abortMessageFollowNotice(ZLinkMessageFollowSuppressionRegistry.Claim claim) {
            suppression.abort(claim);
        }

        void expireMessageFollowNotices() {
            var pending = targetReady();
            if (pending != null && !pending.toCompletableFuture().isDone()) {
                pending.toCompletableFuture()
                        .completeExceptionally(
                                new IllegalStateException("Message Follow tenure expired"));
            }
            List<ZLinkMessageFollowSuppressionRegistry.Key> keys =
                    inStateLane(
                            () -> {
                                suppressionExpired = true;
                                List<ZLinkMessageFollowSuppressionRegistry.Key> snapshot =
                                        List.copyOf(suppressionKeys);
                                suppressionKeys.clear();
                                return snapshot;
                            });
            keys.forEach(suppression::expire);
        }

        private boolean tryAcquire(long bytes) {
            return inStateLane(
                    () -> {
                        if (bytes < 0) {
                            return false;
                        }
                        pendingMessages++;
                        pendingBytes += bytes;
                        return true;
                    });
        }

        private void release(long bytes) {
            inStateLane(
                    () -> {
                        pendingMessages--;
                        pendingBytes -= bytes;
                        return null;
                    });
        }

        int pendingMessages() {
            return inStateLane(() -> pendingMessages);
        }

        long pendingBytes() {
            return inStateLane(() -> pendingBytes);
        }

        MessageFollowQueueSnapshot queueSnapshot() {
            return inStateLane(() -> new MessageFollowQueueSnapshot(pendingMessages, pendingBytes));
        }
    }

    record MessageFollowQueueSnapshot(long messages, long bytes) {
        MessageFollowQueueSnapshot {
            if (messages < 0 || bytes < 0) {
                throw new IllegalArgumentException(
                        "Message Follow queue diagnostics must be non-negative");
            }
        }
    }

    record FollowResult<T>(T value, MessageFollowQueueSnapshot queue) {}
}
