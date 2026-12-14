package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

final class DefaultZLinkStreamSequenceCall implements ZLinkStreamSequenceCall {
    private final ZLinkStreamConnector connector;
    private final String name;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();
    private Duration timeout;
    private final ZLinkStreamTypedCodec codec;
    private List<Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> predicates = List.of();

    DefaultZLinkStreamSequenceCall(
            ZLinkStreamConnector connector,
            String name,
            Duration timeout,
            ZLinkStreamTypedCodec codec) {
        this.connector = Objects.requireNonNull(connector, "connector");
        this.name = Objects.requireNonNull(name, "name");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        this.codec = codec;
    }

    @Override
    public ZLinkStreamSequenceCall expect(
            Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        List<Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> next =
                new ArrayList<>(predicates);
        next.add(predicate);
        predicates = List.copyOf(next);
        return this;
    }

    @Override
    public <TPayload> ZLinkStreamSequenceCall expect(
            Class<TPayload> payloadType, Predicate<ZLinkStreamMessage<TPayload>> predicate) {
        Objects.requireNonNull(payloadType, "payloadType");
        Objects.requireNonNull(predicate, "predicate");
        if (codec == null) {
            throw ZLinkStreamException.configurationError(
                    "typed stream payload API requires ZLinkStreamConnectorOptions.typedCodec");
        }
        return expect(message -> predicate.test(decodeMessage(message, payloadType)));
    }

    @Override
    public ZLinkStreamSequenceCall timeout(Duration timeout) {
        if (timeout == null) {
            throw ZLinkStreamException.validationFailed("timeout is required");
        }
        if (timeout.isNegative()) {
            throw ZLinkStreamException.validationFailed("timeout must not be negative");
        }
        this.timeout = timeout;
        return this;
    }

    @Override
    public CompletionStage<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> submit() {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        var predicates = this.predicates;
        if (predicates.isEmpty()) {
            throw ZLinkStreamException.validationFailed(
                    "waitForSequence requires at least one expectation");
        }
        if (connector instanceof DefaultZLinkStreamConnector concrete) {
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages = new ArrayList<>();
            Object sequenceLock = new Object();
            AtomicReference<CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>>
                    currentWaiter = new AtomicReference<>();
            CompletableFuture<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> result =
                    ZLinkStreamWaitFailure.withCancellation(
                            () -> {
                                CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>
                                        waiter;
                                List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> abandoned;
                                synchronized (sequenceLock) {
                                    waiter = currentWaiter.getAndSet(null);
                                    abandoned = List.copyOf(messages);
                                    messages.clear();
                                }
                                closeMessages(abandoned);
                                if (waiter != null) {
                                    waiter.cancel(false);
                                }
                            });
            long deadline = System.nanoTime() + timeout.toNanos();
            awaitNext(
                    concrete,
                    result,
                    messages,
                    deadline,
                    0,
                    sequenceLock,
                    currentWaiter,
                    predicates);
            return result;
        }
        CompletableFuture<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> result =
                new CompletableFuture<>();
        List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages = new ArrayList<>();
        Object sequenceLock = new Object();
        AtomicReference<CompletableFuture<Void>> processingTail =
                new AtomicReference<>(CompletableFuture.completedFuture(null));
        AutoCloseable subscription =
                connector.on(
                        name,
                        message -> {
                            CompletableFuture<Void> turn = new CompletableFuture<>();
                            //  getAndSet is already the atomic swap this needs; a lock around
                            //  it adds nothing.
                            CompletableFuture<Void> predecessor = processingTail.getAndSet(turn);
                            predecessor.whenComplete(
                                    (ignored, predecessorError) ->
                                            processGenericMessage(
                                                    message,
                                                    result,
                                                    messages,
                                                    sequenceLock,
                                                    turn,
                                                    predicates));
                            return turn;
                        });
        result.whenComplete(
                (ignored, error) -> {
                    ZLinkStreamCleanup.close(subscription);
                    if (error != null) {
                        List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> pending;
                        synchronized (sequenceLock) {
                            pending = List.copyOf(messages);
                            messages.clear();
                        }
                        closeMessages(pending);
                    }
                });
        ZLinkStreamExecutionResources.scheduleTimeout(
                connector,
                result,
                timeout.toNanos(),
                TimeUnit.NANOSECONDS,
                () ->
                        result.completeExceptionally(
                                ZLinkStreamException.validationFailed(
                                        "Timed out waiting for '" + name + "' sequence.")));
        return result;
    }

    private void processGenericMessage(
            ZLinkStreamMessage<ZLinkStreamEncodedPayload> message,
            CompletableFuture<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> result,
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages,
            Object sequenceLock,
            CompletableFuture<Void> turn,
            List<Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> predicates) {
        Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate;
        boolean closeBeforePredicate = false;
        synchronized (sequenceLock) {
            if (result.isDone()) {
                closeBeforePredicate = true;
                predicate = null;
            } else {
                predicate = predicates.get(messages.size());
            }
        }
        if (closeBeforePredicate) {
            ZLinkStreamCleanup.closeMessage(message);
            turn.complete(null);
            return;
        }

        boolean matches;
        try {
            matches = predicate.test(message);
        } catch (RuntimeException error) {
            ZLinkStreamCleanup.closeMessage(message);
            result.completeExceptionally(error);
            turn.complete(null);
            return;
        }

        List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> completed = null;
        Throwable failure = null;
        boolean closeCurrent = false;
        synchronized (sequenceLock) {
            if (result.isDone()) {
                closeCurrent = true;
            } else if (!matches) {
                closeCurrent = true;
                //  Spec 32 10.1: this surface checks that messages
                //  arrived in the given order, and a violation is
                //  ValidationFailed.
                failure =
                        ZLinkStreamException.validationFailed(
                                "Message '" + name + "' arrived out of the expected sequence.");
            } else {
                messages.add(message);
                if (messages.size() == predicates.size()) {
                    completed = List.copyOf(messages);
                }
            }
        }
        if (closeCurrent) {
            ZLinkStreamCleanup.closeMessage(message);
        }
        if (failure != null) {
            result.completeExceptionally(failure);
        } else if (completed != null) {
            result.complete(completed);
        }
        turn.complete(null);
    }

    private void awaitNext(
            DefaultZLinkStreamConnector concrete,
            CompletableFuture<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> result,
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages,
            long deadline,
            int index,
            Object sequenceLock,
            AtomicReference<CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>>
                    currentWaiter,
            List<Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> predicates) {
        long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0) {
            //  result is the future the application holds. Completing it
            //  runs its dependents on this thread, so it is completed with
            //  no lock of this call held - otherwise application code would
            //  run inside sequenceLock and could order its own lock against
            //  a lock it cannot see.
            if (result.completeExceptionally(
                    ZLinkStreamException.validationFailed(
                            "Timed out waiting for '" + name + "' sequence."))) {
                closeMessages(takeMessages(messages, sequenceLock));
            }
            return;
        }
        CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> waiter =
                ZLinkStreamExecutionResources.withTimeout(
                        concrete,
                        concrete.awaitMessage(name, ignored -> true).toCompletableFuture(),
                        remainingNanos,
                        TimeUnit.NANOSECONDS);
        currentWaiter.set(waiter);
        if (result.isCancelled() && currentWaiter.compareAndSet(waiter, null)) {
            waiter.cancel(false);
            return;
        }
        waiter.whenComplete(
                (message, error) -> {
                    boolean continueSequence = false;
                    boolean closeCurrent = false;
                    List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> completed = null;
                    Throwable observationFailure = error;
                    if (error == null && !result.isCancelled()) {
                        try {
                            if (!predicates.get(index).test(message)) {
                                observationFailure =
                                        ZLinkStreamException.validationFailed(
                                                "Message '"
                                                        + name
                                                        + "' arrived out of the expected sequence.");
                            }
                        } catch (RuntimeException predicateFailure) {
                            observationFailure = predicateFailure;
                        }
                    }
                    synchronized (sequenceLock) {
                        currentWaiter.compareAndSet(waiter, null);
                        if (observationFailure == null) {
                            if (result.isCancelled()) {
                                closeCurrent = true;
                            } else {
                                messages.add(message);
                                if (messages.size() == predicates.size()) {
                                    completed = List.copyOf(messages);
                                    messages.clear();
                                } else {
                                    continueSequence = true;
                                }
                            }
                        }
                    }
                    if (observationFailure != null && message != null) {
                        closeCurrent = true;
                    }
                    if (closeCurrent) {
                        ZLinkStreamCleanup.closeMessage(message);
                    }
                    //  Same rule as the timeout path above: the application
                    //  future is completed with no lock held.
                    if (observationFailure != null) {
                        Throwable failure =
                                observationFailure instanceof TimeoutException
                                        ? ZLinkStreamException.validationFailed(
                                                "Timed out waiting for '" + name + "' sequence.")
                                        : observationFailure;
                        if (result.completeExceptionally(failure)) {
                            closeMessages(takeMessages(messages, sequenceLock));
                        }
                    } else if (completed != null && !result.complete(completed)) {
                        closeMessages(completed);
                    }
                    if (continueSequence) {
                        awaitNext(
                                concrete,
                                result,
                                messages,
                                deadline,
                                index + 1,
                                sequenceLock,
                                currentWaiter,
                                predicates);
                    }
                });
    }

    @Override
    public <TPayload> CompletionStage<List<ZLinkStreamMessage<TPayload>>> submit(
            Class<TPayload> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType");
        if (codec == null) {
            throw ZLinkStreamException.configurationError(
                    "typed stream payload API requires ZLinkStreamConnectorOptions.typedCodec");
        }
        CompletionStage<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> source = submit();
        CompletableFuture<List<ZLinkStreamMessage<TPayload>>> result =
                ZLinkStreamWaitFailure.withCancellation(
                        () -> source.toCompletableFuture().cancel(false));
        source.whenComplete(
                (messages, error) -> {
                    if (error != null) {
                        result.completeExceptionally(error);
                        return;
                    }
                    List<ZLinkStreamMessage<TPayload>> decoded = new ArrayList<>();
                    try {
                        for (ZLinkStreamMessage<ZLinkStreamEncodedPayload> message : messages) {
                            decoded.add(decodeMessage(message, payloadType));
                        }
                        result.complete(List.copyOf(decoded));
                    } catch (Throwable failure) {
                        result.completeExceptionally(failure);
                    } finally {
                        messages.forEach(message -> message.payload().payload().close());
                    }
                });
        return result;
    }

    /**
     * Empties the accumulated messages under the lock and hands them back, so the caller closes
     * them without holding it and no later path can close the same message twice.
     */
    private static List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> takeMessages(
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages, Object sequenceLock) {
        synchronized (sequenceLock) {
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> taken = List.copyOf(messages);
            messages.clear();
            return taken;
        }
    }

    private static void closeMessages(
            List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> messages) {
        messages.forEach(ZLinkStreamCleanup::closeMessage);
    }

    private <TPayload> ZLinkStreamMessage<TPayload> decodeMessage(
            ZLinkStreamMessage<ZLinkStreamEncodedPayload> message, Class<TPayload> payloadType) {
        return new ZLinkStreamMessage<>(
                message.packetName(),
                codec.decode(message.payload(), payloadType),
                message.metadata(),
                message.actorId());
    }
}
