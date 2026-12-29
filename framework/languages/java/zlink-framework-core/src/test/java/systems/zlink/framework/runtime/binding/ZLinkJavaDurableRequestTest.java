package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerRouteObservation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaDurableRequestTest {
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aReplyDecodedAfterTheDeadlineReleasesItsApplicationMessages(boolean spot)
            throws Exception {
        try (var operations = new ZLinkServiceOperationRegistry();
                var part = Message.from(new byte[] {1})) {
            var caller = ZLinkServiceOperationRegistry.<Object>prepareOperation(UUID.randomUUID());
            var submitted =
                    new CompletableFuture<java.util.function.BiConsumer<Object, Throwable>>();
            var pending = new CompletableFuture<Void>();
            var result =
                    ZLinkJavaDurableRequest.<Object, Object>request(
                            Object::new,
                            (prepared, remaining, admission, terminal) -> {
                                submitted.complete(terminal);
                                return pending;
                            },
                            () -> new PeerRouteObservation(1, true),
                            (changed, ended) -> () -> {},
                            action -> {
                                action.run();
                                return CompletableFuture.completedStage(null);
                            },
                            Duration.ofSeconds(1),
                            operations,
                            new CompletableFuture<>(),
                            List::of,
                            caller,
                            null,
                            () -> false);
            var answer = submitted.get(5, TimeUnit.SECONDS);
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> result.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(1, part.size());
            answer.accept(
                    spot
                            ? new ZLinkInternalMeshNode.UserSpotCreateResponse(
                                    ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED,
                                    "late",
                                    1,
                                    List.of(part))
                            : new ZLinkInternalMeshNode.CanonicalActorJoinReply(
                                    true, 0, List.of(part), UUID.randomUUID()),
                    null);
            assertEquals(0, part.size());
            pending.complete(null);
        }
    }

    @Test
    void aDeadlineCannotObserveAnInFlightSubmissionThatThenBacksOut() {
        var deadline = new java.util.concurrent.TimeoutException();
        var request =
                new ZLinkServiceOperationRegistry.Operation<Void>(true, UUID.randomUUID()) {
                    @Override
                    public boolean isDone() {
                        if (!wasDefinitelyNotSubmitted()) completeExceptionally(deadline);
                        return super.isDone();
                    }
                };
        var abort = request.handle((value, failure) -> request.wasDefinitelyNotSubmitted());
        boolean submitting = request.tryMarkSubmissionStarted();
        request.completeExceptionally(deadline);
        assertEquals(!submitting, abort.join());
        assertEquals(!submitting, request.wasDefinitelyNotSubmitted());
    }

    @Test
    void submissionDispositionUsesStartAndAdmissionFacts() {
        var waiting = ZLinkServiceOperationRegistry.<Object>prepareOperation(UUID.randomUUID());
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(waiting));

        assertTrue(waiting.tryMarkSubmissionStarted());
        assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(waiting));
        waiting.markSubmissionRejected();
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(waiting));

        var accepted = ZLinkServiceOperationRegistry.<Object>prepareOperation(UUID.randomUUID());
        assertTrue(accepted.tryMarkSubmissionStarted());
        accepted.markSubmissionAccepted();
        assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(accepted));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void inFlightSubmissionRemainsReservedWhetherAdmissionIsUnknownOrAccepted(boolean admitted) {
        try (var operations = new ZLinkServiceOperationRegistry()) {
            var caller =
                    ZLinkServiceOperationRegistry.<List<byte[]>>prepareOperation(UUID.randomUUID());
            var admission = new CompletableFuture<Void>();
            var pending = new CompletableFuture<List<byte[]>>();
            var request =
                    ZLinkJavaDurableRequest.<List<byte[]>, List<byte[]>>request(
                            () -> List.of(new byte[] {1}),
                            (frames, remaining, requestAdmission, terminal) -> pending,
                            () -> new PeerRouteObservation(1, true),
                            (changed, ended) -> () -> {},
                            action -> {
                                action.run();
                                return CompletableFuture.completedStage(null);
                            },
                            Duration.ofSeconds(5),
                            operations,
                            admission,
                            List::of,
                            caller,
                            null,
                            () -> false);
            assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(request));
            if (admitted) admission.complete(null);
            caller.completeExceptionally(new TimeoutException("request ended"));
            assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(request));
            pending.completeExceptionally(new TimeoutException("late binding completion"));
        }
    }

    @Test
    void oneThousandReadinessWaitsUseOneEntryEachAndCancellationReleasesAllObservers()
            throws Exception {
        var observers = new AtomicInteger();
        var releasedAll = new CompletableFuture<Void>();
        try (var operations =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"))) {
            var requests = new java.util.ArrayList<CompletableFuture<List<byte[]>>>();
            for (int request = 0; request < 1_000; request++) {
                requests.add(
                        ZLinkJavaDurableRequest.<List<byte[]>>request(
                                        () -> List.of(new byte[] {1}),
                                        (frames, remaining, admission, terminal) -> {
                                            throw new AssertionError(
                                                    "unready route cannot start binding");
                                        },
                                        () -> new PeerRouteObservation(1, false),
                                        (changed, ended) -> {
                                            observers.incrementAndGet();
                                            changed.run();
                                            return () -> {
                                                if (observers.decrementAndGet() == 0)
                                                    releasedAll.complete(null);
                                            };
                                        },
                                        action -> {
                                            action.run();
                                            return CompletableFuture.completedStage(null);
                                        },
                                        Duration.ofHours(1),
                                        operations)
                                .toCompletableFuture());
            }
            assertEquals(1_000, operations.pendingCount());
            assertEquals(1_000, observers.get());
            for (var request : requests) assertTrue(request.cancel(false));
            assertEquals(0, operations.pendingCount());
            // §10.1/§11: C1 removal precedes dispatcher delivery and observer cleanup.
            releasedAll.get(1, TimeUnit.SECONDS);
            assertEquals(0, observers.get());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void selectedRouteChangeDoesNotResubmitAStartedBindingRequest(boolean readyAtObservation) {
        var source = new Source();
        var pending = new CompletableFuture<List<byte[]>>();
        var attempts = new AtomicInteger();
        var failure = new ZlinkRequestException(RequestResult.NOT_CONNECTED);
        var result =
                source.request(
                                () -> List.of(new byte[] {1}),
                                (wire, remaining) -> {
                                    attempts.incrementAndGet();
                                    return pending;
                                },
                                () -> false,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();
        source.route = new PeerRouteObservation(2, readyAtObservation);
        source.signal();
        // §5: route replacement does not cancel or restart a started binding operation.
        assertFalse(pending.isCancelled());
        assertEquals(1, attempts.get());
        pending.completeExceptionally(failure);
        assertFailure(result, ZLinkFrameworkErrorKind.UNAVAILABLE, failure);
        source.route = new PeerRouteObservation(2, true);
        source.signal();
        assertEquals(1, attempts.get());
    }

    @Test
    void initialUnreadyRouteDoesNotSubmitEvenWithPreparedFrames() {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var attempts = new AtomicInteger();
        var terminal = List.of(new byte[] {9});
        var result =
                source.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.completedFuture(terminal);
                                },
                                () -> false,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();
        assertEquals(0, attempts.get());
        assertFalse(result.isDone());
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(result));
        source.route = new PeerRouteObservation(1, true);
        source.signal();
        assertSame(terminal, result.join());
        assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(result));
        assertEquals(1, attempts.get());
    }

    @Test
    void bindingTerminalClaimsTheEntryBeforeAQueuedRouteTurn() {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var turns = new java.util.ArrayDeque<Runnable>();
        var pending = new CompletableFuture<List<byte[]>>();
        var terminal = List.of(new byte[] {9});
        var attempts = new AtomicInteger();
        var result =
                ZLinkJavaDurableRequestTest.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining, admission) -> {
                                    admission.complete(null);
                                    attempts.incrementAndGet();
                                    return pending;
                                },
                                () -> source.route,
                                (changed, ended) -> source.observe(changed),
                                action -> {
                                    turns.add(action);
                                    return CompletableFuture.completedStage(null);
                                },
                                Duration.ofSeconds(5),
                                () -> 0)
                        .toCompletableFuture();
        turns.remove().run();
        assertEquals(0, attempts.get());
        source.route = new PeerRouteObservation(1, true);
        turns.remove().run();
        source.route = new PeerRouteObservation(2, true);
        source.signal();
        pending.complete(terminal);
        while (!turns.isEmpty()) turns.remove().run();
        assertSame(terminal, result.join());
        assertEquals(1, attempts.get());
    }

    @Test
    void receivedReplyWinsOverQueuedLifecycleRemoval() throws Exception {
        lifecycleRemovalAfterReceivedTerminal(null);
    }

    @Test
    void receivedTerminalFailureWinsOverQueuedLifecycleRemoval() throws Exception {
        lifecycleRemovalAfterReceivedTerminal(new IllegalArgumentException("terminal"));
    }

    @Test
    void receivedTransientFailureClaimsTheEntryBeforeLaterLifecycleRemoval() throws Exception {
        lifecycleRemovalAfterReceivedTerminal(
                new ZlinkRequestException(RequestResult.NOT_CONNECTED));
    }

    private void lifecycleRemovalAfterReceivedTerminal(Throwable failure) throws Exception {
        var ready = new AtomicBoolean();
        var turns = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var removed = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var pending = new CompletableFuture<List<byte[]>>();
        var terminal = List.of(new byte[] {9});
        var attempts = new AtomicInteger();
        var result =
                ZLinkJavaDurableRequestTest.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining, admission) -> {
                                    attempts.incrementAndGet();
                                    admission.complete(null);
                                    return pending;
                                },
                                () -> new PeerRouteObservation(1, ready.get()),
                                (changed, ended) -> {
                                    removed.set(ended);
                                    changed.run();
                                    return () -> {};
                                },
                                action -> {
                                    turns.add(action);
                                    return CompletableFuture.completedStage(null);
                                },
                                Duration.ofSeconds(5),
                                () -> 0)
                        .toCompletableFuture();
        turns.remove().run();
        assertEquals(0, attempts.get());
        ready.set(true);
        turns.remove().run();
        if (failure == null) pending.complete(terminal);
        else pending.completeExceptionally(failure);
        // §10.1: binding notification claims C1 before later lifecycle removal.
        removed.get().run();
        while (!turns.isEmpty()) turns.remove().run();
        if (failure == null) assertSame(terminal, result.join());
        else {
            var ended = assertThrows(CompletionException.class, result::join);
            if (failure instanceof ZlinkRequestException) {
                var error = assertInstanceOf(ZLinkFrameworkException.class, ended.getCause());
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
            } else assertSame(failure, ended.getCause());
        }
        assertEquals(1, attempts.get(), "Lifecycle removal cannot submit another attempt");
    }

    @Test
    void routeChangeKeepsTheOriginalBindingTerminal() {
        var source = new Source();
        var original = new CompletableFuture<List<byte[]>>();
        var attempts = new AtomicInteger();
        var result =
                source.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return original;
                                },
                                () -> false,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();
        source.route = new PeerRouteObservation(2, true);
        source.signal();
        assertFalse(original.isCancelled());
        var terminal = List.of(new byte[] {9});
        original.complete(terminal);
        assertSame(terminal, result.join());
        assertEquals(1, attempts.get(), "§5 prohibits a replacement binding operation");
    }

    enum Operation {
        ACTOR_JOIN,
        ACTOR_CREATE,
        BOUND_SESSION_BIND
    }

    @Test
    void logicalTargetRemovalEndsThePendingBindingAsUnavailable() throws Exception {
        var ended = new AtomicBoolean();
        var disconnected = new ZlinkRequestException(RequestResult.NOT_CONNECTED);
        var submitted = new CompletableFuture<List<byte[]>>();
        var attempts = new AtomicInteger();
        var source = new Source();
        var completion =
                source.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return submitted;
                                },
                                ended::get,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();

        ended.set(true);
        source.signal();
        submitted.completeExceptionally(disconnected);

        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> completion.get(1, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(1, attempts.get(), "removed target must not be resubmitted");
        assertFalse(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(completion));
    }

    @Test
    void removedTargetIsNotSubmittedEvenBeforeFirstAdmission() {
        var attempts = new AtomicInteger();
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.completedFuture(List.of());
                                },
                                () -> true,
                                Duration.ofSeconds(5));
        assertFailure(completion.toCompletableFuture(), ZLinkFrameworkErrorKind.UNAVAILABLE, null);
        assertEquals(0, attempts.get());
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(completion));
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void bindingSubmitFailureEndsWithoutReplay(Operation operation) throws Exception {
        var failure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        var attempts = new AtomicInteger();
        List<byte[]> header = encode(operation);
        var source = new Source();
        var completion =
                source.request(
                        () -> header,
                        (frames, remaining) -> {
                            assertSame(header, frames);
                            attempts.incrementAndGet();
                            return CompletableFuture.failedFuture(failure);
                        },
                        () -> false,
                        Duration.ofMillis(80));
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.UNAVAILABLE, failure);
        source.signal();
        assertEquals(1, attempts.get(), "§5: a binding submission failure is terminal");
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void admittedLostReplyExhaustsAsDeadlineExceeded(Operation operation) throws Exception {
        var failure = new ZlinkRequestException(RequestResult.TIMED_OUT);
        AtomicInteger attempts = new AtomicInteger();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        List<byte[]> header = encode(operation);
        var completion =
                new Source(clock::get)
                        .request(
                                () -> header,
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    // Binding consumes the whole admitted attempt budget.
                                    clock.addAndGet(remaining.toNanos());
                                    return CompletableFuture.failedFuture(failure);
                                },
                                () -> false,
                                Duration.ofMillis(80));
        assertFailure(
                completion.toCompletableFuture(),
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                failure);
        assertEquals(1, attempts.get(), "the attempt owns the whole remaining deadline");
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void handoverFailureEndsTheSingleBindingSubmission(Operation operation) throws Exception {
        var preparations = new AtomicInteger();
        var attempts = new AtomicInteger();
        List<byte[]> header = encode(operation);
        byte[] snapshot = header.getFirst().clone();
        Duration timeout = Duration.ofSeconds(3);
        var failure = new ZlinkRequestException(RequestResult.NOT_CONNECTED);
        var source = new Source();
        var completion =
                source.request(
                        () -> {
                            preparations.incrementAndGet();
                            return header;
                        },
                        (frames, remaining) -> {
                            assertSame(header, frames);
                            assertArrayEquals(snapshot, frames.getFirst());
                            assertTrue(remaining.isPositive());
                            assertTrue(remaining.compareTo(timeout) <= 0);
                            attempts.incrementAndGet();
                            return CompletableFuture.failedFuture(failure);
                        },
                        () -> false,
                        timeout);
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.UNAVAILABLE, failure);
        source.route = new PeerRouteObservation(2, true);
        source.signal();
        assertEquals(1, preparations.get());
        assertEquals(1, attempts.get(), "§5 includes lifecycle requests in the no-replay rule");
    }

    @Test
    void preflightDoesNotInventAnAdmittedRequest() {
        AtomicInteger submits = new AtomicInteger();
        var completion =
                new Source()
                        .request(
                                () -> null,
                                (frames, remaining) -> {
                                    submits.incrementAndGet();
                                    return CompletableFuture.completedFuture(List.of());
                                },
                                () -> false,
                                Duration.ofMillis(30));
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, null);
        assertEquals(0, submits.get());
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(completion));
    }

    @Test
    void connectionWaitDeadlineExpiresBeforeSubmission() {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var attempts = new AtomicInteger();
        var completion =
                ZLinkJavaDurableRequestTest.request(
                        () -> List.of(new byte[] {1}),
                        (frames, remaining, admission) -> {
                            attempts.incrementAndGet();
                            return CompletableFuture.completedFuture(List.of());
                        },
                        () -> source.route,
                        (changed, ended) -> source.observe(changed),
                        action -> {
                            action.run();
                            return CompletableFuture.completedStage(null);
                        },
                        Duration.ofMillis(30));
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, null);
        assertEquals(0, attempts.get());
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(completion));
    }

    @Test
    void admittedFailureRemainsTerminalAcrossLaterSourceSignals() {
        var attempts = new AtomicInteger();
        var failure = new ZlinkRequestException(RequestResult.NOT_CONNECTED);
        var source = new Source();
        var completion =
                source.request(
                        () -> List.of(new byte[] {1}),
                        (frames, remaining) -> {
                            attempts.incrementAndGet();
                            return CompletableFuture.failedFuture(failure);
                        },
                        () -> false,
                        Duration.ofSeconds(5));
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.UNAVAILABLE, failure);
        source.route = new PeerRouteObservation(2, true);
        source.signal();
        assertEquals(1, attempts.get());
    }

    @Test
    void synchronousSubmitFailureRetainsItsTypedCause() {
        var failure = new ZlinkSubmitException(SubmitResult.BACKPRESSURED);
        var attempts = new AtomicInteger();
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    throw failure;
                                },
                                () -> false,
                                Duration.ofMillis(30));
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.UNAVAILABLE, failure);
        assertEquals(1, attempts.get(), "tokenless capacity rejection must not replay");
        assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(completion));
    }

    @Test
    void writableWaitTimeoutEndsAsDeadlineExceededWithoutReplay() {
        var failure = new ZlinkRequestException(RequestResult.TIMED_OUT);
        var attempts = new AtomicInteger();
        var pending = new CompletableFuture<List<byte[]>>();
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return pending;
                                },
                                () -> false,
                                Duration.ofSeconds(5));
        pending.completeExceptionally(ZLinkJavaRawMeshNode.requestFailure(failure));
        // Caller publication follows the terminal owner's turn (state-ownership §5).
        assertFailure(
                completion.toCompletableFuture(),
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                failure);
        assertTrue(completion.toCompletableFuture().isDone());
        assertEquals(1, attempts.get(), "binding writable timeout is already terminal");
    }

    @Test
    void terminalReplyAndDecodeFailureDoNotReplay() {
        AtomicInteger attempts = new AtomicInteger();
        var malformed = new IllegalArgumentException("malformed terminal");
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            List.of(new byte[] {0}));
                                },
                                () -> false,
                                Duration.ofSeconds(1))
                        .thenApply(
                                frames -> {
                                    throw malformed;
                                });
        assertSame(
                malformed,
                assertThrows(
                                CompletionException.class,
                                () -> completion.toCompletableFuture().join())
                        .getCause());
        assertEquals(1, attempts.get());
    }

    @Test
    void unknownBindingFailureIsPreserved() {
        var failure = new IllegalStateException("unknown binding failure");
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> CompletableFuture.failedFuture(failure),
                                () -> false,
                                Duration.ofSeconds(1));
        assertSame(
                failure,
                assertThrows(
                                CompletionException.class,
                                () -> completion.toCompletableFuture().join())
                        .getCause());
    }

    @Test
    void sourceSignalsDoNotDuplicateAnInFlightAttemptAndCancellationReleasesObserver()
            throws Exception {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var attempts = new AtomicInteger();
        var pending = new CompletableFuture<List<byte[]>>();
        var completion =
                source.request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return pending;
                                },
                                () -> false,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();
        assertEquals(0, attempts.get());
        source.route = new PeerRouteObservation(1, true);
        source.signal();
        source.signal();
        assertEquals(1, attempts.get());
        completion.cancel(false);
        var cancellation = completion.handle((reply, failure) -> failure).join();
        assertInstanceOf(java.util.concurrent.CancellationException.class, cancellation);
        source.observerClosed.get(1, TimeUnit.SECONDS);
        assertNull(source.listener);
        assertFalse(pending.isDone());
        var delivered = new AtomicInteger();
        pending.thenAccept(reply -> delivered.incrementAndGet());
        assertTrue(pending.complete(List.of(new byte[] {7})));
        assertEquals(1, delivered.get());
        assertSame(cancellation, completion.handle((reply, failure) -> failure).join());
        source.signal();
        assertEquals(1, attempts.get());
    }

    @Test
    void ownerFailureBeforeObservationDoesNotInstallAnObserver() {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var failure = new IllegalStateException("owner unavailable");
        var completion =
                ZLinkJavaDurableRequestTest.request(
                        () -> List.of(new byte[] {1}),
                        (frames, remaining, admission) ->
                                CompletableFuture.completedFuture(List.of()),
                        () -> source.route,
                        (changed, ended) -> source.observe(changed),
                        action -> CompletableFuture.failedStage(failure),
                        Duration.ofSeconds(5));
        assertSame(
                failure,
                assertThrows(
                                CompletionException.class,
                                () -> completion.toCompletableFuture().join())
                        .getCause());
        // The owner rejected initialization before observe was called; no close is due.
        assertFalse(source.observerClosed.isDone());
        assertNull(source.listener);
    }

    @Test
    void missingRouteWaitsForSourceAndTargetRemovalEndsPendingRequest() throws Exception {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var route = new AtomicBoolean();
        var ended = new AtomicBoolean();
        var attempts = new AtomicInteger();
        var pending = new CompletableFuture<List<byte[]>>();
        var completion =
                source.request(
                                () -> route.get() ? List.of(new byte[] {1}) : null,
                                (frames, remaining) -> {
                                    attempts.incrementAndGet();
                                    return pending;
                                },
                                ended::get,
                                Duration.ofSeconds(5))
                        .toCompletableFuture();
        assertEquals(0, attempts.get());
        route.set(true);
        source.route = new PeerRouteObservation(1, true);
        source.signal();
        assertEquals(1, attempts.get());
        ended.set(true);
        source.signal();
        assertFailure(completion, ZLinkFrameworkErrorKind.UNAVAILABLE, null);
        var targetFailure = assertThrows(CompletionException.class, completion::join).getCause();
        source.observerClosed.get(1, TimeUnit.SECONDS);
        assertNull(source.listener);
        assertFalse(pending.isDone());
        var delivered = new AtomicInteger();
        pending.thenAccept(reply -> delivered.incrementAndGet());
        assertTrue(pending.complete(List.of(new byte[] {7})));
        assertEquals(1, delivered.get());
        assertSame(
                targetFailure,
                assertThrows(CompletionException.class, completion::join).getCause());
        source.signal();
        assertEquals(1, attempts.get());
    }

    @Test
    void durableNotAdmittedRetainsItsTypedTerminalWithoutReplay() throws Exception {
        var source = new Source();
        source.route = new PeerRouteObservation(1, false);
        var terminal = new ZlinkSubmitException(SubmitResult.NOT_ADMITTED);
        var attempts = new AtomicInteger();
        var completion =
                source.request(
                        () -> List.of(new byte[] {1}),
                        (frames, remaining) -> {
                            attempts.incrementAndGet();
                            return CompletableFuture.failedFuture(terminal);
                        },
                        () -> false,
                        Duration.ofSeconds(5));
        assertEquals(0, attempts.get());
        source.route = new PeerRouteObservation(1, true);
        source.signal();
        assertSame(
                terminal,
                assertThrows(
                                CompletionException.class,
                                () -> completion.toCompletableFuture().join())
                        .getCause());
        source.signal();
        assertEquals(1, attempts.get());
        source.observerClosed.get(1, TimeUnit.SECONDS);
        assertNull(source.listener);
    }

    @Test
    void typedInternalFailureIsProjectedWithItsOriginalCause() {
        var failure = new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR);
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> CompletableFuture.failedFuture(failure),
                                () -> false,
                                Duration.ofSeconds(1));
        assertFailure(
                completion.toCompletableFuture(),
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                failure);
    }

    @Test
    void terminatedBindingFailureIsProjectedAsShuttingDownWithOriginalCause() {
        var failure = new ZlinkSubmitException(SubmitResult.TERMINATED);
        var completion =
                new Source()
                        .request(
                                () -> List.of(new byte[] {1}),
                                (frames, remaining) -> CompletableFuture.failedFuture(failure),
                                () -> false,
                                Duration.ofSeconds(1));
        // Spec: 07-framework-error-model.ko.md:84; 01-submit-and-completion.ko.md:191.
        assertFailure(
                completion.toCompletableFuture(), ZLinkFrameworkErrorKind.SHUTTING_DOWN, failure);
    }

    @FunctionalInterface
    interface TestSubmit {
        java.util.concurrent.CompletionStage<List<byte[]>> apply(
                List<byte[]> frames, Duration remaining, CompletableFuture<Void> admission);
    }

    static java.util.concurrent.CompletionStage<List<byte[]>> request(
            java.util.function.Supplier<List<byte[]>> prepare,
            TestSubmit submit,
            java.util.function.Supplier<PeerRouteObservation> route,
            java.util.function.BiFunction<Runnable, Runnable, AutoCloseable> observe,
            java.util.function.Function<Runnable, java.util.concurrent.CompletionStage<Void>> owner,
            Duration timeout) {
        return request(prepare, submit, route, observe, owner, timeout, System::nanoTime);
    }

    static java.util.concurrent.CompletionStage<List<byte[]>> request(
            java.util.function.Supplier<List<byte[]>> prepare,
            TestSubmit submit,
            java.util.function.Supplier<PeerRouteObservation> route,
            java.util.function.BiFunction<Runnable, Runnable, AutoCloseable> observe,
            java.util.function.Function<Runnable, java.util.concurrent.CompletionStage<Void>> owner,
            Duration timeout,
            java.util.function.LongSupplier nanoTime) {
        var operations =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"),
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "durable request deadline elapsed"),
                        nanoTime);
        var result =
                ZLinkJavaDurableRequest.<List<byte[]>>request(
                        prepare,
                        (frames, remaining, admission, terminal) -> {
                            var physical = submit.apply(frames, remaining, admission);
                            physical.whenComplete(terminal);
                            return physical;
                        },
                        route,
                        observe,
                        owner,
                        timeout,
                        operations);
        result.whenComplete((reply, failure) -> operations.closeAsync());
        return result;
    }

    private static class Source {
        volatile PeerRouteObservation route = new PeerRouteObservation(1, true);
        private final systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane =
                new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane();
        private final java.util.function.LongSupplier nanoTime;
        private volatile Runnable listener;
        // Each Source fixture observes one logical request; close publishes that one event.
        private final CompletableFuture<Void> observerClosed = new CompletableFuture<>();

        Source() {
            this(System::nanoTime);
        }

        Source(java.util.function.LongSupplier nanoTime) {
            this.nanoTime = nanoTime;
        }

        AutoCloseable observe(Runnable signal) {
            listener = signal;
            signal.run();
            return () -> {
                listener = null;
                observerClosed.complete(null);
            };
        }

        void signal() {
            var callback = listener;
            if (callback != null) callback.run();
        }

        java.util.concurrent.CompletionStage<List<byte[]>> request(
                java.util.function.Supplier<List<byte[]>> prepare,
                java.util.function.BiFunction<
                                List<byte[]>,
                                Duration,
                                java.util.concurrent.CompletionStage<List<byte[]>>>
                        submit,
                java.util.function.BooleanSupplier ended,
                Duration timeout) {
            return ZLinkJavaDurableRequestTest.request(
                    prepare,
                    (frames, remaining, admission) -> {
                        var pending = submit.apply(frames, remaining);
                        if (!pending.toCompletableFuture().isCompletedExceptionally())
                            admission.complete(null);
                        return pending;
                    },
                    // Match retireUnownedPeer: publish the removed route before its end event.
                    () -> ended.getAsBoolean() ? new PeerRouteObservation(0, false) : route,
                    (changed, removed) ->
                            observe(
                                    () -> {
                                        if (ended.getAsBoolean()) removed.run();
                                        else changed.run();
                                    }),
                    action -> {
                        try {
                            if (stateLane.isOnLane()) action.run();
                            else
                                stateLane
                                        .runNowOrQueue(
                                                () -> {
                                                    action.run();
                                                    return null;
                                                })
                                        .toCompletableFuture()
                                        .join();
                            return CompletableFuture.completedStage(null);
                        } catch (RuntimeException failure) {
                            return CompletableFuture.failedStage(failure);
                        }
                    },
                    timeout,
                    nanoTime);
        }
    }

    private static void assertFailure(
            CompletableFuture<?> completion, ZLinkFrameworkErrorKind kind, Throwable cause) {
        var failure = assertThrows(CompletionException.class, completion::join);
        var framework = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(kind, framework.kind());
        assertSame(cause, framework.getCause());
    }

    @Test
    void failFastWhenDrainingEndsInFlightReconnectWaitWithShuttingDown() throws Exception {
        var draining = new AtomicBoolean(false);
        var route =
                new java.util.concurrent.atomic.AtomicReference<>(
                        new PeerRouteObservation(1, false));
        var submitted = new AtomicBoolean(false);
        var observerClosed = new CompletableFuture<Void>();
        var listener = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var admission = new CompletableFuture<Void>();
        try (var operations =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"))) {
            var caller =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                            .<List<byte[]>>prepareOperation(
                                    systems.zlink.framework.runtime.internal.service
                                            .ZLinkServiceOperationIds.next());
            var result =
                    ZLinkJavaDurableRequest.<List<byte[]>, List<byte[]>>request(
                                    () -> List.of(new byte[] {1}),
                                    (frames, remaining, reqAdmission, terminal) -> {
                                        submitted.set(true);
                                        return new CompletableFuture<List<byte[]>>();
                                    },
                                    route::get,
                                    (changed, ended) -> {
                                        listener.set(changed);
                                        return () -> observerClosed.complete(null);
                                    },
                                    action -> {
                                        action.run();
                                        return CompletableFuture.completedStage(null);
                                    },
                                    Duration.ofSeconds(30),
                                    operations,
                                    admission,
                                    List::of,
                                    caller,
                                    null,
                                    draining::get)
                            .toCompletableFuture();
            assertFalse(result.isDone());
            assertFalse(admission.isDone());
            assertNotNull(listener.get());

            draining.set(true);
            listener.get().run();

            var failure = assertThrows(CompletionException.class, result::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var admissionFailure = assertThrows(CompletionException.class, admission::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, admissionFailure.getCause())
                            .kind());
            assertFalse(submitted.get());
            observerClosed.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void failFastWhenDrainingStopsSendWhenPeerDropsRightBeforeSubmit() {
        var route =
                new java.util.concurrent.atomic.AtomicReference<>(
                        new PeerRouteObservation(1, true));
        var submitted = new AtomicBoolean(false);
        var observed = new AtomicBoolean(false);
        var abandoned = new AtomicBoolean(false);
        var admission = new CompletableFuture<Void>();
        try (var operations =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"))) {
            var caller =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                            .<List<byte[]>>prepareOperation(
                                    systems.zlink.framework.runtime.internal.service
                                            .ZLinkServiceOperationIds.next());
            operations.<List<byte[]>>submitTerminal(
                    caller.id(),
                    Duration.ofSeconds(30),
                    terminal -> {
                        ZLinkJavaDurableRequest.<List<byte[]>, List<byte[]>>attempt(
                                () -> {
                                    // Peer disconnects between initial ready() check and submit().
                                    route.set(new PeerRouteObservation(1, false));
                                    return List.of(new byte[] {1});
                                },
                                (frames, remaining, reqAdmission, completed) -> {
                                    submitted.set(true);
                                    return new CompletableFuture<List<byte[]>>();
                                },
                                route::get,
                                List::of,
                                (changed, ended) -> {
                                    observed.set(true);
                                    return () -> {};
                                },
                                action -> {
                                    action.run();
                                    return CompletableFuture.completedStage(null);
                                },
                                operations,
                                caller,
                                terminal,
                                admission,
                                () -> abandoned.set(true),
                                null,
                                () -> true);
                        return null;
                    },
                    ignored -> {},
                    caller);

            var failure = assertThrows(CompletionException.class, caller::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var admissionFailure = assertThrows(CompletionException.class, admission::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, admissionFailure.getCause())
                            .kind());
            assertFalse(submitted.get());
            assertFalse(observed.get());
            assertTrue(abandoned.get());
            assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(caller));
        }
    }

    @Test
    void markServiceDrainingEndsInFlightUnbindWaitOnDisconnectedPeerImmediately() throws Exception {
        try (var context = systems.zlink.contracts.core.Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("drain-failfast-local"));
            node.setBind("inproc://drain-failfast-local-" + System.nanoTime());
            node.start();
            RoutingId peer = RoutingId.from("drain-failfast-peer");
            node.connectPeer("inproc://drain-failfast-missing-" + System.nanoTime(), peer);
            var admission = new CompletableFuture<Void>();
            var actor = new ZLinkBackendActorRef(peer, "actor-1", 1);
            var unbind =
                    node.bindRemoteStreamSession(
                                    RoutingId.from("session-1"),
                                    actor,
                                    1L,
                                    1L,
                                    1L,
                                    false,
                                    Duration.ofSeconds(30),
                                    admission)
                            .toCompletableFuture();
            assertFalse(unbind.isDone());
            assertFalse(admission.isDone());

            node.markServiceDraining();

            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> unbind.get(2, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var admissionFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> admission.get(2, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, admissionFailure.getCause())
                            .kind());
        }
    }

    @Test
    void markServiceDrainingEndsAllPendingDurableRequestsOnDisconnectedPeerImmediately()
            throws Exception {
        try (var silent =
                        new java.net.ServerSocket(
                                0, 16, java.net.InetAddress.getLoopbackAddress());
                var context = systems.zlink.contracts.core.Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("drain-pending-local"));
            node.setBind("tcp://127.0.0.1:0");
            node.start();
            RoutingId peer = RoutingId.from("drain-pending-peer");
            node.connectPeer("tcp://127.0.0.1:" + silent.getLocalPort(), peer);

            long deadlineUnixMs = System.currentTimeMillis() + 30_000L;
            var createPayload =
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .ApplicationPayload(
                            "ZLinkFrameworkCreationRequest",
                            "application/json",
                            new byte[] {'{', '}'});
            var joinRequest =
                    new systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                            .CanonicalActorJoinRequest(
                            new ZLinkBackendActorRef(node.routingId(), "actor-join", 1L),
                            node.lifecycleGeneration(),
                            1L,
                            1L,
                            peer,
                            1L,
                            "spot-join",
                            1L,
                            1L,
                            1L,
                            false,
                            "JoinPayload",
                            "application/octet-stream",
                            new byte[] {1});
            var join =
                    node.requestCanonicalActorJoin(joinRequest, Duration.ofSeconds(30))
                            .toCompletableFuture();
            var actorCreate =
                    node.requestActorCreate(
                                    peer,
                                    new systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalMeshNode.ActorCreateIntent(
                                            "actor-create",
                                            "actor-type",
                                            peer,
                                            1L,
                                            createPayload,
                                            1L,
                                            2L,
                                            deadlineUnixMs),
                                    Duration.ofSeconds(30),
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var spotCreate =
                    node.requestUserSpotCreate(
                                    peer,
                                    new systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalMeshNode.UserSpotCreateIntent(
                                            "spot-create",
                                            "spot-type",
                                            peer,
                                            1L,
                                            createPayload,
                                            deadlineUnixMs),
                                    Duration.ofSeconds(30),
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var spotClose =
                    node.requestUserSpotClose(
                                    peer,
                                    new systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalMeshNode.UserSpotCloseIntent(
                                            new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                                                    "spot-close", 1L, peer, 1L, 1L, "store-1"),
                                            deadlineUnixMs),
                                    Duration.ofSeconds(30),
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var prepare = loadCanonicalRelocationPrepare();
            var relocationPrepare =
                    node.requestCanonicalRelocationPrepare(
                                    peer,
                                    prepare,
                                    Duration.ofSeconds(30),
                                    new CompletableFuture<>(),
                                    1L)
                            .toCompletableFuture();
            var bindAdmission = new CompletableFuture<Void>();
            var sessionBind =
                    node.bindRemoteStreamSession(
                                    RoutingId.from("session-bind"),
                                    new ZLinkBackendActorRef(peer, "actor-bind", 1L),
                                    1L,
                                    1L,
                                    1L,
                                    true,
                                    Duration.ofSeconds(30),
                                    bindAdmission)
                            .toCompletableFuture();
            var sessionClose =
                    node.requestBoundSessionClose(
                                    new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                            1L,
                                            "actor-close",
                                            1L,
                                            new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                                    peer,
                                                    1L,
                                                    "owner-1",
                                                    1L,
                                                    RoutingId.from("session-close"),
                                                    1L)),
                                    Duration.ofSeconds(30))
                            .toCompletableFuture();
            var exactActorAdmission = new CompletableFuture<Void>();
            CompletableFuture<List<systems.zlink.contracts.messaging.Message>> exactActor;
            CompletableFuture<systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived>
                    nodeRequest;
            try (var payload = systems.zlink.contracts.messaging.Message.from(new byte[] {1})) {
                exactActor =
                        node.requestActor(
                                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                new ZLinkBackendActorRef(peer, "actor-req", 1L),
                                                1L,
                                                1L,
                                                1L),
                                        List.of(payload),
                                        Duration.ofSeconds(30),
                                        exactActorAdmission)
                                .toCompletableFuture();
                nodeRequest =
                        node.requestNode(
                                        peer,
                                        zlink.framework.service.v1.ServiceWireV1.MetadataFrame
                                                .getDefaultInstance(),
                                        List.of(payload),
                                        Duration.ofSeconds(30),
                                        null,
                                        null,
                                        new CompletableFuture<>())
                                .toCompletableFuture();
            }

            var named =
                    List.of(
                            java.util.Map.entry("join", join),
                            java.util.Map.entry("actorCreate", actorCreate),
                            java.util.Map.entry("spotCreate", spotCreate),
                            java.util.Map.entry("spotClose", spotClose),
                            java.util.Map.entry("relocationPrepare", relocationPrepare),
                            java.util.Map.entry("sessionBind", sessionBind),
                            java.util.Map.entry("sessionClose", sessionClose),
                            java.util.Map.entry("exactActor", exactActor),
                            java.util.Map.entry("nodeRequest", nodeRequest));
            // Drain the admission lane so all 9 requests have completed their initial attempt and
            // registered their peer/drain observers before asserting they stay pending.
            node.runAdmissionTurn(() -> {}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            for (var entry : named) {
                assertFalse(
                        entry.getValue().isDone(),
                        () -> entry.getKey() + " should stay pending before draining");
            }

            assertTrue(ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(spotCreate));
            node.markServiceDraining();

            for (var entry : named) {
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> entry.getValue().get(2, TimeUnit.SECONDS),
                                () -> entry.getKey() + " should fail during draining");
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind(),
                        () -> entry.getKey() + " should fail with SHUTTING_DOWN");
            }
            var bindAdmissionFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> bindAdmission.get(2, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, bindAdmissionFailure.getCause())
                            .kind());
            var exactActorAdmissionFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> exactActorAdmission.get(2, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(
                                    ZLinkFrameworkException.class,
                                    exactActorAdmissionFailure.getCause())
                            .kind());
        }
    }

    @Test
    void drainingSignalDoesNotAbortAlreadySubmittedRequest() throws Exception {
        var draining = new AtomicBoolean(false);
        var route =
                new java.util.concurrent.atomic.AtomicReference<>(
                        new PeerRouteObservation(1, false));
        var savedChanged = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var inFlight = new CompletableFuture<List<byte[]>>();
        var submitted = new CompletableFuture<Void>();
        try (var operations =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"))) {
            var caller =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                            .<List<byte[]>>prepareOperation(
                                    systems.zlink.framework.runtime.internal.service
                                            .ZLinkServiceOperationIds.next());
            var result =
                    ZLinkJavaDurableRequest.<List<byte[]>, List<byte[]>>request(
                                    () -> List.of(new byte[] {1}),
                                    (frames, remaining, reqAdmission, terminal) -> {
                                        submitted.complete(null);
                                        inFlight.whenComplete(terminal);
                                        return inFlight;
                                    },
                                    route::get,
                                    (changed, ended) -> {
                                        savedChanged.set(changed);
                                        return () -> {};
                                    },
                                    action -> {
                                        action.run();
                                        return CompletableFuture.completedStage(null);
                                    },
                                    Duration.ofSeconds(30),
                                    operations,
                                    new CompletableFuture<>(),
                                    List::of,
                                    caller,
                                    null,
                                    draining::get)
                            .toCompletableFuture();
            Runnable notifyChanged = savedChanged.get();
            org.junit.jupiter.api.Assertions.assertNotNull(notifyChanged);
            assertFalse(submitted.isDone());
            assertFalse(result.isDone());

            route.set(new PeerRouteObservation(1, true));
            notifyChanged.run();
            submitted.get(1, TimeUnit.SECONDS);

            draining.set(true);
            route.set(new PeerRouteObservation(1, false));
            notifyChanged.run();
            assertFalse(result.isDone());

            byte[] reply = new byte[] {42};
            inFlight.complete(List.of(reply));
            assertArrayEquals(reply, result.get(1, TimeUnit.SECONDS).getFirst());
        }
    }

    private static zlink.framework.service.v1.ServiceWireV1.RelocationPrepare
            loadCanonicalRelocationPrepare() throws java.io.IOException {
        var file =
                systems.zlink.framework.testfixtures.ZLinkWireFiles.golden(
                        "relocation-control-v2.json");
        var root =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(java.nio.file.Files.readString(file));
        for (var entry : root.path("canonical")) {
            byte[] head =
                    java.util.HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            var record = zlink.framework.service.v1.ServiceWireV1.ServiceRecord.parseFrom(head);
            if (record.getCommandCase().getNumber() == 40) {
                return record.getRelocationPrepare();
            }
        }
        throw new IllegalStateException("canonical relocation prepare command not found");
    }

    private static List<byte[]> encode(Operation operation) throws java.io.IOException {
        RoutingId source = RoutingId.from("source");
        RoutingId target = RoutingId.from("target");
        var codec = new ZLinkServiceM6BWireCodec();
        return switch (operation) {
            case ACTOR_JOIN -> {
                var fixture =
                        new com.fasterxml.jackson.databind.ObjectMapper()
                                .readTree(
                                        java.nio.file.Files.readString(
                                                systems.zlink.framework.testfixtures.ZLinkWireFiles
                                                        .golden("actor-join-request-v2.json")));
                var frames = fixture.path("canonical").get(1).path("framesHex");
                yield List.of(
                        java.util.HexFormat.of().parseHex(frames.get(0).asText()),
                        java.util.HexFormat.of().parseHex(frames.get(1).asText()));
            }
            case ACTOR_CREATE ->
                    List.of(
                            codec.encodeActorCreateHeader(
                                    new ZLinkServiceM6BWireCodec.ActorCreate(
                                            17,
                                            18,
                                            19,
                                            source,
                                            4,
                                            "actor",
                                            "player",
                                            target,
                                            8,
                                            new systems.zlink.framework.runtime.internal.service
                                                    .ZLinkServiceM6AWireCodec.ApplicationPayload(
                                                    "ZLinkFrameworkCreationRequest",
                                                    "application/json",
                                                    new byte[] {'{', '}'}),
                                            1_900_000_000_000L)));
            case BOUND_SESSION_BIND ->
                    List.of(
                            codec.encodeBoundSessionBindHeader(
                                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                            17,
                                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                    new ZLinkBackendActorRef(target, "actor", 3),
                                                    8,
                                                    9,
                                                    10),
                                            RoutingId.from("session"),
                                            true,
                                            11)));
        };
    }
}
