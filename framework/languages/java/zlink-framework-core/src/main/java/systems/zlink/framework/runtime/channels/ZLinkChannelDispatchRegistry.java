package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Supplier;
import java.util.stream.Stream;

final class ZLinkChannelDispatchRegistry {
    private final Executor executor;
    private final ZLinkApplicationExecutionScheduler scheduler;
    private final ZLinkMeshDrainCoordinator handlerDrains =
            new ZLinkMeshDrainCoordinator(List.of("channels"));
    private final Map<String, Map<String, ChannelRequestHandlerRegistration>> requestHandlers =
            new HashMap<>();
    private final Map<String, Map<String, ChannelSendHandlerRegistration>> sendHandlers =
            new HashMap<>();
    private final Map<String, Map<String, ChannelPublishHandlerRegistration>> publishHandlers =
            new HashMap<>();
    private final Map<String, Map<String, ChannelRouteRequestHandlerRegistration>>
            routeRequestHandlers = new HashMap<>();
    private final Map<String, Map<String, ChannelRouteSendHandlerRegistration>> routeSendHandlers =
            new HashMap<>();
    private final Map<String, ZLinkChannelRuntime.RouteInternalRequestHandler> internalRequests =
            new HashMap<>();
    private final Map<String, ZLinkApplicationExecutionScheduler.Owner> clientServerQueues =
            new HashMap<>();
    private final Map<String, ZLinkSerialExecutionQueue> publishQueues = new HashMap<>();
    private final Map<String, ZLinkApplicationExecutionScheduler.Owner> routeQueues =
            new HashMap<>();

    private final Map<String, ZLinkSerialExecutionQueue> internalQueues = new HashMap<>();
    private volatile boolean closing;

    ZLinkChannelDispatchRegistry(Executor executor) {
        this(
                executor,
                executor,
                systems.zlink.framework.execution.ZLinkWorkerPool.defaultMaxThreads());
    }

    ZLinkChannelDispatchRegistry(Executor executor, Executor applicationExecutor, int workers) {
        scheduler = ZLinkApplicationExecutionScheduler.shared(applicationExecutor, workers);
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    void registerClientServer(
            String channelName,
            Map<String, ChannelSendHandlerRegistration> sends,
            Map<String, ChannelRequestHandlerRegistration> requests) {
        sendHandlers.put(channelName, sends);
        requestHandlers.put(channelName, requests);
        clientServerQueues.put(channelName, scheduler.register());
    }

    void registerFanout(
            String channelName, Map<String, ChannelPublishHandlerRegistration> publishes) {
        publishHandlers.put(channelName, publishes);
        publishQueues.put(
                channelName,
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic()));
    }

    void registerRoute(
            String channelName,
            Map<String, ChannelRouteSendHandlerRegistration> sends,
            Map<String, ChannelRouteRequestHandlerRegistration> requests) {
        routeSendHandlers.put(channelName, sends);
        routeRequestHandlers.put(channelName, requests);
        routeQueues.put(channelName, scheduler.register());
        internalQueues.put(
                channelName,
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.generic()));
    }

    void registerInternalRequest(
            String packetName, ZLinkChannelRuntime.RouteInternalRequestHandler handler) {
        if (internalRequests.putIfAbsent(packetName, handler) != null) {
            throw new ZLinkConfigurationException(
                    "duplicate internal route packet handler: " + packetName);
        }
    }

    ChannelRequestHandlerRegistration requestHandler(String channelName, String packetName) {
        return requestHandlers.getOrDefault(channelName, Map.of()).get(packetName);
    }

    ChannelSendHandlerRegistration sendHandler(String channelName, String packetName) {
        return sendHandlers.getOrDefault(channelName, Map.of()).get(packetName);
    }

    ChannelPublishHandlerRegistration publishHandler(String channelName, String packetName) {
        return publishHandlers.getOrDefault(channelName, Map.of()).get(packetName);
    }

    ChannelRouteRequestHandlerRegistration routeRequestHandler(
            String channelName, String packetName) {
        return routeRequestHandlers.getOrDefault(channelName, Map.of()).get(packetName);
    }

    ChannelRouteSendHandlerRegistration routeSendHandler(String channelName, String packetName) {
        return routeSendHandlers.getOrDefault(channelName, Map.of()).get(packetName);
    }

    ZLinkChannelRuntime.RouteInternalRequestHandler internalRequest(String packetName) {
        return internalRequests.get(packetName);
    }

    ZLinkApplicationExecutionScheduler.Owner clientServerQueue(String channelName) {
        return clientServerQueues.get(channelName);
    }

    ZLinkSerialExecutionQueue publishQueue(String channelName) {
        return publishQueues.get(channelName);
    }

    ZLinkApplicationExecutionScheduler.Owner routeQueue(String channelName) {
        return routeQueues.get(channelName);
    }

    ZLinkSerialExecutionQueue internalQueue(String channelName) {
        return internalQueues.get(channelName);
    }

    ZLinkApplicationExecutionScheduler.ChannelRecord stageClientServer(
            ZLinkClientServerServerState serverState,
            Received received,
            ZLinkApplicationJobQueue.Permit permit,
            java.util.function.Function<
                            ZLinkApplicationExecutionScheduler.ChannelRecord, CompletionStage<Void>>
                    operation,
            ZLinkApplicationExecutionScheduler.FailureHandler onFailure) {
        if (!handlerDrains.tryAcquire("channels")) {
            return null;
        }
        if (serverState != null && !serverState.isAcceptingWork()) {
            handlerDrains.release("channels");
            return null;
        }
        return clientServerRecord(serverState, received, permit, operation, onFailure);
    }

    private ZLinkApplicationExecutionScheduler.ChannelRecord clientServerRecord(
            ZLinkClientServerServerState serverState,
            Received received,
            ZLinkApplicationJobQueue.Permit permit,
            java.util.function.Function<
                            ZLinkApplicationExecutionScheduler.ChannelRecord, CompletionStage<Void>>
                    operation,
            ZLinkApplicationExecutionScheduler.FailureHandler onFailure) {
        var record =
                new ZLinkApplicationExecutionScheduler.ChannelRecord(
                        received,
                        permit,
                        handlerDrains,
                        "channels",
                        scheduler.executor(),
                        operation,
                        onFailure);
        ZLinkClientServerReplyQueue replies = serverState == null ? null : serverState.replies();
        if (replies != null && received.replyToken().isPresent()) {
            record.installOrigin(replies.connection(received), replies.arrival());
        }
        return record;
    }

    /**
     * Offers the staged records and empties {@code batch}. Records that were not accepted, which
     * includes every record of a channel without an {@code owner}, all go to {@code onRejected};
     * its failures are thrown after the last one.
     */
    int flushClientServerBatch(
            ZLinkApplicationExecutionScheduler.Owner owner,
            List<ZLinkApplicationExecutionScheduler.ChannelRecord> batch,
            java.util.function.Consumer<ZLinkApplicationExecutionScheduler.ChannelRecord>
                    onRejected) {
        int count = batch.size();
        if (count == 0) {
            return 0;
        }
        int accepted = 0;
        Throwable rejectedFailure = null;
        try {
            accepted = owner == null ? 0 : owner.offerClientServerBatch(batch);
            if (accepted == 0) {
                for (int i = 0; i < count; i++) {
                    try {
                        onRejected.accept(batch.get(i));
                    } catch (RuntimeException | Error failure) {
                        if (rejectedFailure == null) {
                            rejectedFailure = failure;
                        } else if (rejectedFailure != failure) {
                            rejectedFailure.addSuppressed(failure);
                        }
                    }
                }
            }
        } finally {
            batch.clear();
        }
        if (rejectedFailure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (rejectedFailure instanceof Error error) {
            throw error;
        }
        return accepted;
    }

    boolean enqueueClientServer(
            ZLinkApplicationExecutionScheduler.Owner owner,
            ZLinkClientServerServerState serverState,
            Received received,
            ZLinkApplicationJobQueue.Permit permit,
            java.util.function.Function<
                            ZLinkApplicationExecutionScheduler.ChannelRecord, CompletionStage<Void>>
                    operation,
            ZLinkApplicationExecutionScheduler.FailureHandler onFailure) {
        if (!handlerDrains.tryAcquire("channels")) {
            return false;
        }
        boolean accepted = false;
        try {
            if (serverState != null && !serverState.isAcceptingWork()) {
                return false;
            }
            var record = clientServerRecord(serverState, received, permit, operation, onFailure);
            accepted = owner.offerClientServer(record);
            return accepted;
        } finally {
            if (!accepted) {
                handlerDrains.release("channels");
            }
        }
    }

    CompletionStage<Void> enqueueChannel(
            ZLinkApplicationExecutionScheduler.Owner owner,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return enqueueChannel(owner, operation, admission, null);
    }

    CompletionStage<Void> enqueueChannel(
            ZLinkApplicationExecutionScheduler.Owner owner,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            java.util.function.Consumer<Throwable> completion) {
        var claim = handlerDrains.tryClaim("channels");
        if (claim == null) {
            var failure =
                    new java.util.concurrent.RejectedExecutionException("channels are sealed");
            if (admission != null) admission.completeExceptionally(failure);
            return CompletableFuture.<Void>failedFuture(failure)
                    .whenComplete(
                            (ignored, error) -> {
                                if (completion != null) completion.accept(error);
                            });
        }
        return ZLinkHandlerDispatch.enqueue(owner, operation, admission, claim, completion);
    }

    CompletionStage<Void> enqueueChannel(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return enqueueChannel(queue, operation, admission, null);
    }

    CompletionStage<Void> enqueueChannel(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            java.util.function.Consumer<Throwable> completion) {
        return ZLinkHandlerDispatch.enqueue(
                queue, operation, admission, handlerDrains.tryClaim("channels"), completion);
    }

    CompletionStage<Void> awaitQuiescence() {
        List<CompletableFuture<Void>> waiters =
                queues().map(queue -> queue.awaitQuiescence().toCompletableFuture()).toList();
        return CompletableFuture.allOf(waiters.toArray(CompletableFuture[]::new))
                .thenCompose(ignored -> handlerDrains.sealAndAwaitZero("channels"));
    }

    void expire() {
        closing = true;
        clientServerQueues.values().forEach(ZLinkApplicationExecutionScheduler.Owner::expire);
        routeQueues.values().forEach(ZLinkApplicationExecutionScheduler.Owner::expire);
        queues().forEach(ZLinkSerialExecutionQueue::discardApplications);
    }

    void collectRunning(List<String> items) {
        clientServerQueues.forEach((name, queue) -> queue.collectRunning(items, name));
        routeQueues.forEach((name, queue) -> queue.collectRunning(items, name));
        queues().forEach(
                        queue ->
                                systems.zlink.framework.runtime.internal.execution
                                        .ZLinkSpotCloseCallAccess.collectRunning(
                                        queue, items, "host channel"));
    }

    boolean isClosing() {
        return closing;
    }

    void sealClosingAdmission() {
        closing = true;
        queues().forEach(ZLinkSerialExecutionQueue::sealClosingAdmission);
        Stream.concat(clientServerQueues.values().stream(), routeQueues.values().stream())
                .forEach(ZLinkApplicationExecutionScheduler.Owner::sealClosingAdmission);
        handlerDrains.sealAll();
    }

    private Stream<ZLinkSerialExecutionQueue> queues() {
        return Stream.of(publishQueues, internalQueues).flatMap(map -> map.values().stream());
    }
}
