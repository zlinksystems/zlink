package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

final class ZLinkJavaRequestCapacityContractTest {
    @org.junit.jupiter.api.RepeatedTest(100)
    void bindingReplyMovesItsOriginalFrameToTheCompletionOwner() {
        var request = new PendingRequest(SubmitResult.OK);
        var delivered =
                new java.util.concurrent.atomic.AtomicReference<
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived>();
        try (var outbound = Message.from("request");
                var frame = Message.from("reply")) {
            ZLinkJavaSocketSupport.submitRequestTo(
                    request,
                    List.of(outbound),
                    Duration.ofSeconds(1),
                    null,
                    null,
                    (received, failure) -> {
                        assertNull(failure);
                        delivered.set(received);
                    });
            request.completeReply(List.of(frame));
            try (var received = delivered.get()) {
                assertSame(
                        frame,
                        received.parts().getFirst(),
                        "the completion owner receives the original binding frame");
                assertEquals("reply", frame.toUtf8String());
            }
        }
    }

    @org.junit.jupiter.api.RepeatedTest(100)
    void bindingReceiveKeepsItsOriginalPayloadBufferUntilTheRecordCloses() {
        try (var nativeRecord =
                new systems.zlink.contracts.messaging.Received(
                        systems.zlink.contracts.core.RoutingId.from("source"),
                        new Message[] {Message.from("Request"), Message.from("payload")})) {
            long address =
                    java.lang.foreign.MemorySegment.ofBuffer(
                                    nativeRecord.parts().get(1).dataBuffer())
                            .address();
            try (var received = ZLinkJavaSocketSupport.fromReceived(nativeRecord)) {
                assertEquals(
                        14,
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget
                                .bytesOf(received.parts()));
                assertEquals(
                        7,
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget
                                .bytesOf(
                                        java.util.Arrays.asList(
                                                null, nativeRecord.parts().get(1))));
                assertEquals(
                        address,
                        java.lang.foreign.MemorySegment.ofBuffer(
                                        systems.zlink.framework.runtime.internal.service
                                                .ZLinkFrameworkMultipartView.buffer(
                                                received.parts(), 1))
                                .address());
                assertEquals("payload", nativeRecord.parts().get(1).toUtf8String());
            }
            assertThrows(
                    IllegalStateException.class, () -> nativeRecord.parts().get(1).dataBuffer());
        }
    }

    private final ZLinkServiceOperationRegistry operations =
            new ZLinkServiceOperationRegistry(
                    new IllegalStateException("closed"), ZLinkJavaSocketSupport::requestTimeout);

    @AfterEach
    void closeOperations() {
        operations.close();
    }

    @Test
    void registeredRequestUsesOnePendingEntryThroughHwmAdmission() throws Exception {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        var id = systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds.next();
        try (var message = Message.from(new byte[] {1})) {
            var completion =
                    operations.submitTerminal(
                            id,
                            Duration.ofSeconds(1),
                            terminal ->
                                    ZLinkJavaSocketSupport.submitRequestTo(
                                            request,
                                            List.of(message),
                                            operations.remainingTimeout(id),
                                            null,
                                            null,
                                            terminal),
                            systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived
                                    ::close);
            assertEquals(1, operations.pendingCount());
            request.admitted.complete(null);
            assertEquals(1, operations.pendingCount());
            request.completeReply(List.of(Message.from(new byte[] {2})));
            try (var received = completion.get(1, TimeUnit.SECONDS)) {
                assertEquals(1, received.parts().size());
            }
            assertEquals(0, operations.pendingCount());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rawMeshServiceRequestUsesTheSameAdmissionDeadline(boolean admitBeforeDeadline)
            throws Exception {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        try (var port = new ZLinkJavaRawServicePort(contextOf(() -> request))) {
            var caller = port.openRouter(systems.zlink.contracts.core.RoutingId.from("caller"));
            var completion =
                    port.request(
                                    caller,
                                    systems.zlink.contracts.core.RoutingId.from("target"),
                                    List.of(new byte[] {1}),
                                    Duration.ofMillis(100),
                                    null)
                            .toCompletableFuture();
            if (admitBeforeDeadline) request.admitted.complete(null);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> completion.get(1, TimeUnit.SECONDS));
            var framework = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, framework.kind());
            assertEquals(
                    RequestResult.TIMED_OUT,
                    assertInstanceOf(ZlinkRequestException.class, framework.getCause())
                            .getResult());
            assertFalse(request.reply.isDone(), "binding completion must remain active");
            request.admitted.complete(null);
            var lateReply = Message.from(new byte[] {2});
            request.completeReply(List.of(lateReply));
            assertEquals(0, lateReply.size());
        }
    }

    private static systems.zlink.contracts.core.Context contextOf(
            java.util.function.Supplier<RequestOperation> request) {
        var router =
                (systems.zlink.contracts.sockets.RouterSocket)
                        java.lang.reflect.Proxy.newProxyInstance(
                                systems.zlink.contracts.sockets.RouterSocket.class.getClassLoader(),
                                new Class<?>[] {systems.zlink.contracts.sockets.RouterSocket.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "hashCode" -> System.identityHashCode(proxy);
                                            case "equals" -> proxy == args[0];
                                            case "setRoutingId", "close" -> null;
                                            case "request" -> request.get();
                                            default -> throw new AssertionError(method.getName());
                                        });
        return (systems.zlink.contracts.core.Context)
                java.lang.reflect.Proxy.newProxyInstance(
                        systems.zlink.contracts.core.Context.class.getClassLoader(),
                        new Class<?>[] {systems.zlink.contracts.core.Context.class},
                        (proxy, method, args) -> {
                            assertEquals("createRouterSocket", method.getName());
                            return router;
                        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rawMeshServiceRequestIsCountedAsSentBeforeItIsOut(boolean backpressured) throws Exception {
        var request =
                new PendingRequest(backpressured ? SubmitResult.BACKPRESSURED : SubmitResult.OK);
        var ports = new java.util.concurrent.atomic.AtomicReference<ZLinkJavaRawServicePort>();
        var countedAtSubmit = new CompletableFuture<Boolean>();
        var context =
                contextOf(
                        () -> {
                            // The wait is asked for once: a request that is not out releases it.
                            if (!backpressured) {
                                countedAtSubmit.complete(waitsForSentRequests(ports.get()));
                            }
                            return request;
                        });
        try (var port = new ZLinkJavaRawServicePort(context)) {
            ports.set(port);
            var admission = new CompletableFuture<Void>();
            var countedAtAdmission = admission.thenApply(ignored -> waitsForSentRequests(port));
            var caller =
                    ZLinkServiceOperationRegistry.<List<byte[]>>prepareOperation(
                            java.util.UUID.randomUUID());
            port.requestTo(
                    port.openRouter(systems.zlink.contracts.core.RoutingId.from("caller")),
                    systems.zlink.contracts.core.RoutingId.from("target"),
                    List.of(new byte[] {1}),
                    Duration.ofSeconds(5),
                    admission,
                    (reply, failure) -> caller.complete(reply),
                    caller);
            assertEquals(!backpressured, admission.isDone());
            request.admitted.complete(null);
            assertTrue(countedAtAdmission.get(1, TimeUnit.SECONDS));
            if (!backpressured) assertTrue(countedAtSubmit.get(1, TimeUnit.SECONDS));

            request.completeReply(List.of(Message.from(new byte[] {2})));
            assertEquals(2, caller.get(1, TimeUnit.SECONDS).getFirst()[0]);
            port.sentRequests.awaitAnswered().toCompletableFuture().get(1, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rawMeshServiceRequestThatIsNotOutIsNotCountedAsSent(boolean admittedAfterItsEnd) {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        try (var port = new ZLinkJavaRawServicePort(contextOf(() -> request))) {
            var caller =
                    ZLinkServiceOperationRegistry.<List<byte[]>>prepareOperation(
                            java.util.UUID.randomUUID());
            port.requestTo(
                    port.openRouter(systems.zlink.contracts.core.RoutingId.from("caller")),
                    systems.zlink.contracts.core.RoutingId.from("target"),
                    List.of(new byte[] {1}),
                    Duration.ofSeconds(5),
                    null,
                    (reply, failure) -> caller.complete(reply),
                    caller);
            if (admittedAfterItsEnd) {
                assertTrue(caller.cancel(false));
                request.admitted.complete(null);
            }
            assertFalse(waitsForSentRequests(port));
            request.completeReply(List.of(Message.from(new byte[] {2})));
        }
    }

    private static boolean waitsForSentRequests(ZLinkJavaRawServicePort port) {
        return !port.sentRequests.awaitAnswered().toCompletableFuture().isDone();
    }

    @Test
    void backpressuredRequestExpiresBeforeAdmissionAndBindingDiscardsLateReply() throws Exception {
        assertBackpressuredDeadline(false);
    }

    @Test
    void backpressuredRequestKeepsOriginalDeadlineAfterAdmission() throws Exception {
        assertBackpressuredDeadline(true);
    }

    private void assertBackpressuredDeadline(boolean admitBeforeDeadline) throws Exception {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        try (var message = Message.from(new byte[] {1})) {
            var completion =
                    ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofMillis(100),
                                    null,
                                    null,
                                    operations)
                            .toCompletableFuture();
            if (admitBeforeDeadline) request.admitted.complete(null);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> completion.get(1, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertFalse(request.reply.isDone(), "binding completion must remain active");
            if (!admitBeforeDeadline) {
                assertFalse(request.admitted.isDone(), "caller deadline must not stop admission");
                request.admitted.complete(null);
            }
            var lateReply = Message.from(new byte[] {2});
            request.completeReply(List.of(lateReply));
            assertEquals(0, lateReply.size(), "binding must close an unaccepted late reply");
        }
    }

    @Test
    void immediatelyAdmittedRequestSharesTheLogicalRequestDeadline() throws Exception {
        var request = new PendingRequest(SubmitResult.OK);
        try (var message = Message.from(new byte[] {1})) {
            var completion =
                    ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofMillis(30),
                                    null,
                                    null,
                                    operations)
                            .toCompletableFuture();
            // Spec §9 and §10.1 keep the logical deadline after immediate admission.
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> completion.get(1, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, operations.pendingCount());
            assertFalse(request.reply.isDone(), "physical reply remains binding-owned");
            var lateReply = Message.from(new byte[] {2});
            request.completeReply(List.of(lateReply));
            assertEquals(0, lateReply.size(), "late physical payload must be released");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publicAdmissionTracksBindingCapacityBeforeReply(boolean backpressured) throws Exception {
        var request =
                new PendingRequest(backpressured ? SubmitResult.BACKPRESSURED : SubmitResult.OK);
        var admission = new CompletableFuture<Void>();
        try (var message = Message.from(new byte[] {1})) {
            var result =
                    ZLinkRequestStages.observe(
                            ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofSeconds(1),
                                    null,
                                    admission,
                                    operations),
                            admission);
            assertEquals(!backpressured, result.admitted().toCompletableFuture().isDone());
            assertFalse(result.toCompletableFuture().isDone());
            request.admitted.complete(null);
            result.admitted().toCompletableFuture().get(1, TimeUnit.SECONDS);
            assertFalse(result.toCompletableFuture().isDone());
            request.completeReply(List.of(Message.from(new byte[] {2})));
            try (var reply = result.toCompletableFuture().get(1, TimeUnit.SECONDS)) {
                assertEquals(1, reply.parts().size());
            }
        }
    }

    @Test
    void publicTimeoutBeforeBindingAdmissionFailsBothStagesWithTheSameCause() throws Exception {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        var admission = new CompletableFuture<Void>();
        try (var message = Message.from(new byte[] {1})) {
            var result =
                    ZLinkRequestStages.observe(
                            ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofMillis(100),
                                    null,
                                    admission,
                                    operations),
                            admission);
            var replyFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> result.toCompletableFuture().get(1, TimeUnit.SECONDS));
            var admissionFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> result.admitted().toCompletableFuture().get(1, TimeUnit.SECONDS));
            assertSame(replyFailure.getCause(), admissionFailure.getCause());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, replyFailure.getCause())
                            .kind());
            request.admitted.complete(null);
            assertTrue(result.admitted().toCompletableFuture().isCompletedExceptionally());
            request.completeReply(List.of(Message.from(new byte[] {2})));
        }
    }

    @Test
    void publicCancellationBeforeBindingAdmissionFailsBothStagesWithTheSameCause() {
        var request = new PendingRequest(SubmitResult.BACKPRESSURED);
        var admission = new CompletableFuture<Void>();
        try (var message = Message.from(new byte[] {1})) {
            var result =
                    ZLinkRequestStages.observe(
                            ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofSeconds(1),
                                    null,
                                    admission,
                                    operations),
                            admission);
            assertTrue(result.toCompletableFuture().cancel(false));
            var replyFailure =
                    result.handle((ignored, failure) -> failure).toCompletableFuture().join();
            var admissionFailure =
                    result.admitted()
                            .handle((ignored, failure) -> failure)
                            .toCompletableFuture()
                            .join();
            assertInstanceOf(java.util.concurrent.CancellationException.class, replyFailure);
            assertSame(replyFailure, admissionFailure);
            request.admitted.complete(null);
            assertTrue(result.admitted().toCompletableFuture().isCancelled());
        }
    }

    @Test
    void publicBindingAdmissionsAreIsolatedBetweenCalls() throws Exception {
        var firstRequest = new PendingRequest(SubmitResult.OK);
        var secondRequest = new PendingRequest(SubmitResult.BACKPRESSURED);
        var firstAdmission = new CompletableFuture<Void>();
        var secondAdmission = new CompletableFuture<Void>();
        try (var firstMessage = Message.from(new byte[] {1});
                var secondMessage = Message.from(new byte[] {2})) {
            var first =
                    ZLinkRequestStages.observe(
                            ZLinkJavaSocketSupport.submitRequest(
                                    firstRequest,
                                    List.of(firstMessage),
                                    Duration.ofSeconds(1),
                                    null,
                                    firstAdmission,
                                    operations),
                            firstAdmission);
            var second =
                    ZLinkRequestStages.observe(
                            ZLinkJavaSocketSupport.submitRequest(
                                    secondRequest,
                                    List.of(secondMessage),
                                    Duration.ofSeconds(1),
                                    null,
                                    secondAdmission,
                                    operations),
                            secondAdmission);
            first.admitted()
                    .toCompletableFuture()
                    .obtrudeException(new IllegalStateException("caller mutation"));
            assertFalse(second.admitted().toCompletableFuture().isDone());
            assertFalse(second.toCompletableFuture().isDone());
            secondRequest.admitted.complete(null);
            second.admitted().toCompletableFuture().get(1, TimeUnit.SECONDS);
            secondRequest.completeReply(List.of(Message.from(new byte[] {3})));
            try (var reply = second.toCompletableFuture().get(1, TimeUnit.SECONDS)) {
                assertEquals(1, reply.parts().size());
            }
            firstRequest.completeReply(List.of(Message.from(new byte[] {4})));
            try (var reply = first.toCompletableFuture().get(1, TimeUnit.SECONDS)) {
                assertEquals(1, reply.parts().size());
            }
        }
    }

    private static final class PendingRequest implements RequestOperation, RequestSubmitOperation {
        private final SubmitResult result;
        private final CompletableFuture<Void> admitted = new CompletableFuture<>();
        private final CompletableFuture<List<Message>> reply = new CompletableFuture<>();

        private PendingRequest(SubmitResult result) {
            this.result = result;
        }

        void completeReply(List<Message> parts) {
            assertTrue(reply.complete(parts), "binding must still deliver its completion");
        }

        @Override
        public RequestSubmitOperation message(Message part) {
            return this;
        }

        @Override
        public RequestSubmitOperation timeout(Duration timeout) {
            return this;
        }

        @Override
        public RequestSubmission submit() {
            return new RequestSubmission() {
                @Override
                public SubmitResult result() {
                    return result;
                }

                @Override
                public CompletionStage<Void> admitted() {
                    return admitted;
                }

                @Override
                public CompletionStage<List<Message>> reply() {
                    return reply;
                }
            };
        }

        @Override
        public List<Message> submit_sync() {
            throw new UnsupportedOperationException();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "NOT_ADMITTED, REJECTED",
        "NOT_CONNECTED, UNAVAILABLE",
        "NOT_FOUND, NOT_FOUND",
        "TERMINATED, SHUTTING_DOWN",
        "INVALID_ARGUMENT, INVALID_OPERATION",
        "INVALID_HANDLE, INVALID_OPERATION",
        "INVALID_STATE, INVALID_OPERATION",
        "THREAD_VIOLATION, INVALID_OPERATION",
        "NOT_SUPPORTED, INTERNAL_FAILURE",
        "OUT_OF_MEMORY, INTERNAL_FAILURE",
        "SEQ_EXHAUSTED, INTERNAL_FAILURE",
        "INTERNAL_ERROR, INTERNAL_FAILURE"
    })
    void submitFailuresPreserveTheirTypedMeaning(
            SubmitResult result, ZLinkFrameworkErrorKind expected) {
        for (boolean initial : new boolean[] {true, false}) {
            var failure = new ZlinkSubmitException(result);
            var reply = new CompletableFuture<List<Message>>();
            var request = new CapacityRejectedRequest(initial, failure, reply);
            try (var message = Message.from(new byte[] {1})) {
                var completion =
                        ZLinkJavaSocketSupport.submitRequest(
                                        request,
                                        List.of(message),
                                        Duration.ofSeconds(1),
                                        null,
                                        null,
                                        operations)
                                .toCompletableFuture();
                if (!initial) reply.completeExceptionally(failure);
                var terminal =
                        assertInstanceOf(
                                ZLinkFrameworkException.class,
                                assertThrows(CompletionException.class, completion::join)
                                        .getCause());
                assertEquals(expected, terminal.kind());
                assertSame(failure, terminal.getCause());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void tokenlessRequestCapacityFailureIsUnavailableAtEitherBoundary(boolean initialSubmission) {
        var failure = new ZlinkSubmitException(SubmitResult.BACKPRESSURED);
        assertEquals(RequestResult.BACKPRESSURED, ZLinkJavaRawMeshNode.requestResult(failure));
        var reply = new CompletableFuture<List<Message>>();
        var request = new CapacityRejectedRequest(initialSubmission, failure, reply);
        try (var message = Message.from(new byte[] {1})) {
            var completion =
                    ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofSeconds(1),
                                    null,
                                    null,
                                    operations)
                            .toCompletableFuture();
            if (!initialSubmission) {
                assertFalse(completion.isDone());
                reply.completeExceptionally(failure);
            }
            // Spec §11 delivers even a submission failure through a completion turn.
            if (initialSubmission) {
                assertFalse(reply.isDone(), "a slot rejection must not wait for a reply");
            }
            var terminal =
                    assertInstanceOf(
                            ZLinkFrameworkException.class,
                            assertThrows(CompletionException.class, completion::join).getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, terminal.kind());
            assertTrue(terminal.getMessage().contains("submission capacity is unavailable"));
            assertSame(failure, terminal.getCause());
        }
        var oneWay =
                systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                                CompletableFuture.failedFuture(failure), initialSubmission)
                        .toCompletableFuture();
        var oneWayFailure =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        assertThrows(CompletionException.class, oneWay::join).getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, oneWayFailure.kind());
        assertSame(failure, oneWayFailure.getCause());
    }

    @Test
    void wrappedFailuresUseTheTypedRequestProjection() {
        assertNull(
                ZLinkJavaRawMeshNode.requestResult(
                        new CompletionException(new IllegalStateException("unknown"))));
        assertEquals(
                RequestResult.INTERNAL_ERROR,
                ZLinkJavaRawMeshNode.requestResult(
                        new CompletionException(
                                new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR))));
        assertEquals(
                RequestResult.INTERNAL_ERROR,
                ZLinkJavaRawMeshNode.requestResult(
                        new CompletionException(
                                new ZlinkRequestException(RequestResult.INTERNAL_ERROR))));
    }

    @ParameterizedTest
    @CsvSource({"true, false", "true, true", "false, false", "false, true"})
    void unknownRequestFailuresKeepTheirOriginalCause(boolean initialSubmission, boolean wrapped) {
        var original = new IllegalStateException("request fixture failure");
        RuntimeException failure = wrapped ? new CompletionException(original) : original;
        var reply = new CompletableFuture<List<Message>>();
        var request = new CapacityRejectedRequest(initialSubmission, failure, reply);
        try (var message = Message.from(new byte[] {1})) {
            var completion =
                    ZLinkJavaSocketSupport.submitRequest(
                                    request,
                                    List.of(message),
                                    Duration.ofSeconds(1),
                                    null,
                                    null,
                                    operations)
                            .toCompletableFuture();
            if (!initialSubmission) reply.completeExceptionally(failure);
            var terminal = assertThrows(CompletionException.class, completion::join);
            assertSame(original, terminal.getCause());
        }
    }

    private record CapacityRejectedRequest(
            boolean initialSubmission,
            RuntimeException failure,
            CompletableFuture<List<Message>> reply)
            implements RequestOperation, RequestSubmitOperation {
        @Override
        public RequestSubmitOperation message(Message part) {
            return this;
        }

        @Override
        public RequestSubmitOperation timeout(Duration timeout) {
            return this;
        }

        @Override
        public RequestSubmission submit() {
            if (initialSubmission) {
                throw failure;
            }
            return new RequestSubmission() {
                @Override
                public SubmitResult result() {
                    return SubmitResult.BACKPRESSURED;
                }

                @Override
                public CompletionStage<Void> admitted() {
                    return reply.thenApply(ignored -> null);
                }

                @Override
                public CompletionStage<List<Message>> reply() {
                    return reply;
                }
            };
        }

        @Override
        public List<Message> submit_sync() {
            throw new UnsupportedOperationException();
        }
    }
}
