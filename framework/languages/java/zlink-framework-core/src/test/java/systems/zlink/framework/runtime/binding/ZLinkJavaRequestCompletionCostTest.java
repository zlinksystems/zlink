package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import jdk.jfr.Event;
import jdk.jfr.Name;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTesting;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.testsupport.ChildJvm;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Measures actual request adapter objects and terminals through the binding interfaces. */
public final class ZLinkJavaRequestCompletionCostTest {
    private static final int REQUESTS = 128;
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Test
    void standaloneRequestsDeliverToTheirPreparedReceiverWithoutRawFuture() throws Exception {
        launchAllocationProbe(getClass(), "standalone");
    }

    @Test
    void registryRequestsUseOnlyBindingObserversBeforeTheirReservedCompletion() throws Exception {
        launchAllocationProbe(getClass(), "registry");
    }

    @Test
    void actorRequestsRegisterFrameworkCompletionBeforeBindingSubmit() throws Exception {
        try (var fixture = new Fixture(false)) {
            var local = RoutingId.from("actor-source");
            var remote = RoutingId.from("actor-target");
            var topology =
                    new systems.zlink.framework.runtime.internal.service
                            .ZLinkServiceTopologyRegistry(actorDescriptor(local));
            topology.admit(actorDescriptor(remote), "1", ServiceWireConstants.COMMAND_ADMIT);
            var mesh =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "actor-completion",
                            fixture.port,
                            fixture.router,
                            null,
                            topology,
                            java.util.Map.of(remote, 1L),
                            Runnable::run);
            var meshOperations = mesh.operationRegistry();
            try {
                var reply = new CompletableFuture<List<Message>>();
                fixture.pending.set(new Pending(CompletableFuture.completedFuture(null), reply));
                var target =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new systems.zlink.framework.runtime.internal.backend
                                        .ZLinkBackendActorRef(remote, "actor", 1),
                                1,
                                1,
                                1);
                var result =
                        ZLinkServiceOperationRegistry.<List<Message>>prepareOperation(
                                systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationIds.next());
                fixture.beforeSubmit =
                        () -> {
                            assertEquals(
                                    1,
                                    meshOperations.pendingCount(),
                                    "Framework entry and dispatcher slot must precede binding"
                                            + " submit");
                            assertTrue(
                                    ZLinkServiceOperationRegistryTesting.pendingRegistered(
                                            meshOperations),
                                    "dispatcher slot must precede submit");
                            assertSame(
                                    result,
                                    ZLinkServiceOperationRegistryTesting.pendingReceiver(
                                            meshOperations),
                                    "registry must dispatch straight to the final typed receiver");
                        };
                var requestPart = Message.from(new byte[] {1});
                try {
                    var admission = new CompletableFuture<Void>();
                    meshOperations.<List<Message>>submitTerminal(
                            result.id(),
                            TIMEOUT,
                            terminal -> {
                                mesh.requestActor(
                                        target,
                                        List.of(requestPart),
                                        TIMEOUT,
                                        admission,
                                        java.util.function.Function.identity(),
                                        Message::closeAll,
                                        java.util.function.Function.identity(),
                                        result);
                                return result;
                            },
                            Message::closeAll,
                            result);
                    admission.get(1, TimeUnit.SECONDS);
                    assertEquals(1, fixture.submits.get());
                    assertEquals(
                            1,
                            meshOperations.pendingCount(),
                            "Framework completion must remain registered while the binding reply is"
                                    + " pending");
                    // The binding submission captures the original wire correlation.
                    var wire =
                            new systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6AWireCodec();
                    var stateful =
                            new systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec();
                    long correlation =
                            stateful.decodeActorHeader(
                                            fixture.submittedMessages
                                                    .get()
                                                    .getFirst()
                                                    .toByteArray())
                                    .correlation();
                    var body = Message.from(new byte[] {42});
                    byte[] encoded;
                    try {
                        encoded = wire.encodeFrameworkMultipartFrame(List.of(body));
                    } finally {
                        body.close();
                    }
                    reply.complete(
                            List.of(
                                    Message.from(wire.encodeReplyHeader(correlation, 0, 0)),
                                    Message.from(encoded)));
                    var received = result.toCompletableFuture().get(1, TimeUnit.SECONDS);
                    try {
                        assertArrayEquals(new byte[] {42}, received.getFirst().toByteArray());
                    } finally {
                        received.forEach(Message::close);
                    }
                } finally {
                    requestPart.close();
                }
            } finally {
                meshOperations.close();
            }
        }
    }

    @Test
    void remoteActorReceiverMapsBindingAndDecodeFailuresAfterPublicTimeout() throws Exception {
        for (boolean late : List.of(false, true)) {
            for (boolean decodeFailure : List.of(false, true)) {
                try (var fixture = new Fixture(false)) {
                    var local = RoutingId.from("actor-source");
                    var remote = RoutingId.from("actor-target");
                    var topology =
                            new systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceTopologyRegistry(actorDescriptor(local));
                    topology.admit(
                            actorDescriptor(remote), "1", ServiceWireConstants.COMMAND_ADMIT);
                    var mesh =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "actor-completion",
                                    fixture.port,
                                    fixture.router,
                                    null,
                                    topology,
                                    java.util.Map.of(remote, 1L),
                                    Runnable::run);
                    mesh.setRoutingId(local);
                    try {
                        var reply = new CompletableFuture<List<Message>>();
                        fixture.pending.set(
                                new Pending(CompletableFuture.completedFuture(null), reply));
                        var target =
                                new systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendActorRef(remote, "actor", 1),
                                        1,
                                        1,
                                        1);
                        var result =
                                ZLinkServiceOperationRegistry.<Integer>prepareOperation(
                                        UUID.randomUUID());
                        var calls = new AtomicInteger();
                        var observed = new CompletableFuture<Void>();
                        var mapped =
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.NOT_FOUND, "stale actor");
                        var timeout =
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "public timeout");
                        var admission = new CompletableFuture<Void>();
                        try (var requestPart = Message.from(new byte[] {1})) {
                            mesh.operationRegistry()
                                    .<Integer>submitTerminal(
                                            result.id(),
                                            TIMEOUT,
                                            terminal -> {
                                                mesh.spotNode()
                                                        .requestToActor(
                                                                target,
                                                                List.of(requestPart),
                                                                systems.zlink.contracts.sockets
                                                                        .SendFlags.NONE,
                                                                TIMEOUT,
                                                                admission,
                                                                parts -> {
                                                                    throw mapped;
                                                                },
                                                                ignored -> {},
                                                                failure -> {
                                                                    calls.incrementAndGet();
                                                                    observed.complete(null);
                                                                    return mapped;
                                                                },
                                                                result);
                                                return result;
                                            },
                                            ignored -> {},
                                            result);
                            admission.get(1, TimeUnit.SECONDS);
                            if (late) {
                                assertTrue(
                                        mesh.operationRegistry()
                                                .completeExceptionally(result.id(), timeout));
                                assertSame(
                                        timeout,
                                        assertThrows(
                                                        java.util.concurrent.ExecutionException
                                                                .class,
                                                        () -> result.get(1, TimeUnit.SECONDS))
                                                .getCause());
                            }
                            List<Message> frames = List.of();
                            if (decodeFailure) {
                                var wire =
                                        new systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceM6AWireCodec();
                                var stateful =
                                        new systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceM6BWireCodec();
                                long correlation =
                                        stateful.decodeActorHeader(
                                                        fixture.submittedMessages
                                                                .get()
                                                                .getFirst()
                                                                .toByteArray())
                                                .correlation();
                                byte[] encoded;
                                try (var body = Message.from(new byte[] {42})) {
                                    encoded = wire.encodeFrameworkMultipartFrame(List.of(body));
                                }
                                frames =
                                        List.of(
                                                Message.from(
                                                        wire.encodeReplyHeader(correlation, 0, 0)),
                                                Message.from(encoded));
                                reply.complete(frames);
                            } else {
                                reply.completeExceptionally(
                                        new systems.zlink.contracts.errors.ZlinkRequestException(
                                                systems.zlink.contracts.sockets.RequestResult
                                                        .NOT_FOUND));
                            }
                            observed.get(1, TimeUnit.SECONDS);
                            assertEquals(1, calls.get());
                            assertSame(
                                    late ? timeout : mapped,
                                    assertThrows(
                                                    java.util.concurrent.ExecutionException.class,
                                                    () -> result.get(1, TimeUnit.SECONDS))
                                            .getCause());
                            fixture.operationLane.awaitResult(() -> null);
                            assertTrue(frames.stream().allMatch(part -> part.size() == 0));
                        }
                    } finally {
                        mesh.operationRegistry().close();
                    }
                }
            }
        }
    }

    private static systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor
            actorDescriptor(RoutingId rid) {
        var capability =
                systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor
                        .REQUIRED_CAPABILITY;
        return new systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor(
                "actor-completion",
                rid,
                1,
                1,
                "inproc://" + rid,
                List.of(),
                systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor.State
                        .SERVING,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor
                        .PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(capability),
                systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor
                        .ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }

    /** Runs allocation assertions with TLAB disabled, including under the normal Gradle JVM. */
    private static void launchAllocationProbe(Class<?> testClass, String mode) throws Exception {
        ChildJvm.runInJvm(
                testClass,
                List.of(
                        "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                        "-XX:-UseTLAB",
                        "-XX:-DoEscapeAnalysis",
                        "-XX:ActiveProcessorCount=2",
                        "-XX:FlightRecorderOptions=stackdepth=128"),
                mode);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 0 && args[0].equals("standalone")) {
            assertAll(() -> measureStandalone(false), () -> measureStandalone(true));
        } else {
            assertAll(() -> measure(false), () -> measure(true));
        }
    }

    /** Public test entry point for alternating original/current adapters in one JVM. */
    public static long[] benchmark(int batches, int width, boolean backpressured) throws Exception {
        try (var fixture = new Fixture(backpressured)) {
            var requests = new Submitted[width];
            long started = System.nanoTime();
            for (int batch = 0; batch < batches; batch++) {
                for (int index = 0; index < width; index++) requests[index] = fixture.submit();
                for (var request : requests) {
                    request.pending.admitted.complete(null);
                    request.pending.reply.complete(List.of(Message.from(new byte[] {2})));
                }
                for (var request : requests)
                    assertEquals(1, request.completion.get(1, TimeUnit.SECONDS));
            }
            long elapsed = System.nanoTime() - started;
            long operations = Math.multiplyExact(batches, width);
            assertEquals(operations, fixture.submits.get());
            assertEquals(operations, fixture.terminals.get());
            assertEquals(operations, fixture.decodes.get());
            assertEquals(0, fixture.discards.get());
            return new long[] {elapsed, operations, fixture.submits.get(), fixture.terminals.get()};
        }
    }

    private static void measureStandalone(boolean backpressured) throws Exception {
        Path recordingPath = Files.createTempFile("zlink-standalone-completion-", ".jfr");
        try (var fixture = new Fixture(backpressured)) {
            for (int i = 0; i < 32; i++) fixture.completeStandalone();
            try (var recording = new Recording()) {
                recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
                recording.enable("jdk.DataLoss");
                recording.enable("zlink.test.BindingSubmit");
                recording.start();
                for (int i = 0; i < REQUESTS; i++) fixture.completeStandalone();
                recording.stop();
                recording.dump(recordingPath);
            }
            long rawFutures = 0;
            long futures = 0;
            long preparedReceivers = 0;
            long submitted = 0;
            var events = RecordingFile.readAllEvents(recordingPath);
            events.sort(
                    java.util.Comparator.comparing(jdk.jfr.consumer.RecordedEvent::getStartTime));
            for (var event : events) {
                assertNotEquals("jdk.DataLoss", event.getEventType().getName());
                if (event.getEventType().getName().equals("zlink.test.BindingSubmit")) {
                    assertEquals(
                            ++submitted,
                            preparedReceivers,
                            "the final receiver must exist before binding submission");
                    continue;
                }
                if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB")
                        || !event.getClass("objectClass")
                                        .getName()
                                        .equals(CompletableFuture.class.getName())
                                && !event.getClass("objectClass")
                                        .getName()
                                        .equals(
                                                ZLinkServiceOperationRegistry.Operation.class
                                                        .getName())) continue;
                var stack = event.getStackTrace();
                assertNotNull(stack);
                assertFalse(stack.isTruncated());
                // The same prepared receiver now allocates in the registry factory.
                // Dependent CompletableFuture stages do not represent prepared receivers.
                var allocation = stack.getFrames().getFirst().getMethod();
                if (event.getClass("objectClass")
                                .getName()
                                .equals(ZLinkServiceOperationRegistry.Operation.class.getName())
                        && allocation
                                .getType()
                                .getName()
                                .equals(ZLinkServiceOperationRegistry.class.getName())
                        && allocation.getName().equals("prepareOperation")) preparedReceivers++;
                boolean portRequest = false;
                boolean rawReply = false;
                for (var frame : stack.getFrames()) {
                    var method = frame.getMethod();
                    if (method.getType().getName().equals(ZLinkJavaRawServicePort.class.getName())
                            && method.getName().equals("requestMessages")) portRequest = true;
                    if (method.getType().getName().equals(ZLinkJavaSocketSupport.class.getName())
                            && method.getName().equals("reply")) rawReply = true;
                }
                if (portRequest) futures++;
                if (portRequest && rawReply) rawFutures++;
            }
            System.out.printf(
                    "standalone backpressured=%s requests=%d rawFutures=%d futures=%d%n",
                    backpressured, REQUESTS, rawFutures, futures);
            assertEquals(REQUESTS, submitted);
            assertEquals(REQUESTS, preparedReceivers);
            assertEquals(0, rawFutures, "raw reply must reach the prepared receiver directly");
        } finally {
            Files.deleteIfExists(recordingPath);
        }
    }

    private static void measure(boolean backpressured) throws Exception {
        Path recordingPath = Files.createTempFile("zlink-request-completion-", ".jfr");
        try (var fixture = new Fixture(backpressured)) {
            for (int i = 0; i < 32; i++) fixture.completeRequest();
            int submittedBefore = fixture.submits.get();
            int terminalsBefore = fixture.terminals.get();
            int resultsBefore = fixture.results.get();
            int admissionsBefore = fixture.admissions.get();
            try (var recording = new Recording()) {
                recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
                recording.enable("jdk.DataLoss");
                recording.start();
                for (int i = 0; i < REQUESTS; i++) fixture.completeRequest();
                recording.stop();
                recording.dump(recordingPath);
            }
            long futures = 0;
            long timers = 0;
            try (var events = new RecordingFile(recordingPath)) {
                while (events.hasMoreEvents()) {
                    var event = events.readEvent();
                    assertNotEquals("jdk.DataLoss", event.getEventType().getName());
                    if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB"))
                        continue;
                    String allocated = event.getClass("objectClass").getName();
                    if (!(allocated.equals(CompletableFuture.class.getName())
                            || allocated.endsWith(
                                    "ScheduledThreadPoolExecutor$ScheduledFutureTask"))) continue;
                    var stack = event.getStackTrace();
                    assertNotNull(stack);
                    assertFalse(stack.isTruncated());
                    boolean portRequest = false;
                    for (var frame : stack.getFrames()) {
                        var method = frame.getMethod();
                        if (method.getType()
                                        .getName()
                                        .equals(ZLinkJavaRawServicePort.class.getName())
                                && method.getName().equals("requestMessagesTo")) portRequest = true;
                    }
                    if (!portRequest) continue;
                    if (allocated.equals(CompletableFuture.class.getName())) futures++;
                    else timers++;
                }
            }
            int submits = fixture.submits.get() - submittedBefore;
            int terminals = fixture.terminals.get() - terminalsBefore;
            int results = fixture.results.get() - resultsBefore;
            int admissions = fixture.admissions.get() - admissionsBefore;
            System.out.printf(
                    "backpressured=%s submits=%d terminals=%d results=%d admissions=%d futures=%d"
                            + " timers=%d%n",
                    backpressured, submits, terminals, results, admissions, futures, timers);
            assertEquals(REQUESTS, submits);
            assertEquals(REQUESTS, terminals);
            assertEquals(REQUESTS, results);
            assertEquals(backpressured ? REQUESTS : 0, admissions);
            // Reply observation and cancellation linkage, plus admission when required.
            // +1 future per request is the cleanup barrier stage (observeReply).
            assertEquals((backpressured ? 3L : 2L) * REQUESTS, futures);
            assertEquals(0, timers);
        } finally {
            Files.deleteIfExists(recordingPath);
        }
    }

    @Test
    void admissionFailureAndReplyFailureDeliverOneTerminalWithTheSameCause() throws Exception {
        try (var fixture = new Fixture(true)) {
            var request = fixture.submit();
            var failure = new IllegalStateException("binding admission failed");
            assertTrue(request.pending.admitted.completeExceptionally(failure));
            assertTrue(request.pending.reply.completeExceptionally(failure));
            var observed =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> request.completion.get(1, TimeUnit.SECONDS));
            assertSame(failure, observed.getCause());
            var admissionFailure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> request.admission.get(1, TimeUnit.SECONDS));
            assertSame(failure, admissionFailure.getCause());
            assertEquals(1, fixture.terminals.get());
            assertEquals(0, fixture.decodes.get());
            assertEquals(0, fixture.operations.pendingCount());
            assertFalse(request.pending.reply.completeExceptionally(failure));
            assertEquals(1, fixture.terminals.get());
        }
    }

    @Test
    void admissionSuccessPrecedesReplyAndLateReplyIsDiscardedAfterCancellation() throws Exception {
        try (var fixture = new Fixture(true)) {
            var request = fixture.submit();
            assertFalse(request.admission.isDone());
            assertFalse(request.completion.isDone());
            request.pending.admitted.complete(null);
            assertTrue(request.admission.isDone());
            assertFalse(request.completion.isDone());
            var callerTerminals = new AtomicInteger();
            // Cancellation completes on the registry lane; wait for this dependent itself.
            var callerTerminal =
                    request.completion.whenComplete(
                            (ignored, failure) -> callerTerminals.incrementAndGet());
            assertTrue(request.completion.cancel(false));
            var cancellation =
                    request.completion
                            .handle((ignored, failure) -> failure)
                            .get(1, TimeUnit.SECONDS);
            assertInstanceOf(java.util.concurrent.CancellationException.class, cancellation);
            assertEquals(0, fixture.operations.pendingCount());
            assertFalse(request.pending.reply.isDone());
            assertFalse(request.pending.reply.isCancelled());
            var late = Message.from(new byte[] {2});
            assertTrue(request.pending.reply.complete(List.of(late)));
            assertTrue(request.completion.isCancelled());
            assertSame(
                    cancellation,
                    request.completion
                            .handle((ignored, failure) -> failure)
                            .get(1, TimeUnit.SECONDS));
            callerTerminal.handle((ignored, failure) -> null).get(1, TimeUnit.SECONDS);
            assertEquals(1, callerTerminals.get());
            assertEquals(1, fixture.submits.get());
            assertEquals(1, fixture.terminals.get());
            assertEquals(1, fixture.decodes.get());
            assertEquals(1, fixture.discards.get());
            assertEquals(0, late.size());
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    @Test
    void registryCloseWinsWithoutEndingThePendingBindingOperation() throws Exception {
        try (var fixture = new Fixture(true)) {
            var request = fixture.submit();
            fixture.operations.close();
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> request.completion.get(1, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertFalse(request.pending.reply.isDone());
            assertFalse(request.pending.admitted.isDone());
            request.pending.admitted.complete(null);
            var late = Message.from(new byte[] {2});
            request.pending.reply.complete(List.of(late));
            assertEquals(1, fixture.terminals.get());
            assertEquals(1, fixture.decodes.get());
            assertEquals(1, fixture.discards.get());
            assertEquals(0, late.size());
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    @Test
    void standaloneCancellationRetainsThePreparedReceiverForThePhysicalReply() throws Exception {
        try (var fixture = new Fixture(true)) {
            var request = fixture.submitStandalone(TIMEOUT);
            assertTrue(request.completion.cancel(false));
            var cancellation =
                    request.completion
                            .handle((ignored, failure) -> failure)
                            .get(1, TimeUnit.SECONDS);
            assertInstanceOf(java.util.concurrent.CancellationException.class, cancellation);
            assertEquals(0, fixture.operations.pendingCount());
            assertFalse(request.pending.reply.isDone());
            assertFalse(request.pending.reply.isCancelled());
            request.pending.admitted.complete(null);
            var reply = Message.from(new byte[] {2});
            assertTrue(request.pending.reply.complete(List.of(reply)));
            assertTrue(request.completion.isCancelled());
            assertSame(
                    cancellation,
                    request.completion
                            .handle((ignored, failure) -> failure)
                            .get(1, TimeUnit.SECONDS));
            assertEquals(1, fixture.decodes.get());
            assertEquals(1, fixture.discards.get());
            assertEquals(0, reply.size());
        }
    }

    @Test
    void standaloneAdmissionDeadlineRetainsThePreparedReceiverForThePhysicalReply()
            throws Exception {
        try (var fixture = new Fixture(true)) {
            var request = fixture.submitStandalone(Duration.ofMillis(20));
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> request.completion.get(1, TimeUnit.SECONDS));
            var framework = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, framework.kind());
            request.pending.admitted.complete(null);
            var reply = Message.from(new byte[] {2});
            request.pending.reply.complete(List.of(reply));
            assertEquals(1, fixture.decodes.get());
            assertEquals(1, fixture.discards.get());
            assertEquals(0, reply.size());
        }
    }

    @Name("zlink.test.BindingSubmit")
    private static final class BindingSubmitEvent extends Event {}

    private record Pending(
            CompletableFuture<Void> admitted, CompletableFuture<List<Message>> reply) {}

    private record Submitted(
            Pending pending,
            CompletableFuture<Void> admission,
            CompletableFuture<Integer> completion) {}

    private static final class Fixture implements AutoCloseable {
        private final AtomicInteger submits = new AtomicInteger();
        private final AtomicInteger terminals = new AtomicInteger();
        private final AtomicInteger results = new AtomicInteger();
        private final AtomicInteger admissions = new AtomicInteger();
        private final AtomicInteger decodes = new AtomicInteger();
        private final AtomicInteger discards = new AtomicInteger();
        private final AtomicReference<Pending> pending = new AtomicReference<>();
        private final ZLinkStateLane operationLane = new ZLinkStateLane();
        private final ZLinkServiceOperationRegistry operations =
                new ZLinkServiceOperationRegistry(
                        operationLane,
                        new IllegalStateException("service runtime is closed"),
                        ZLinkJavaSocketSupport::requestTimeout,
                        System::nanoTime);
        private final ZLinkJavaRawServicePort port;
        private final RouterSocket router;
        private final Context context;
        private final AtomicReference<List<Message>> submittedMessages = new AtomicReference<>();
        private final boolean backpressured;
        private Runnable beforeSubmit = () -> {};

        private Fixture(boolean backpressured) {
            this.backpressured = backpressured;
            router =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "equals" -> proxy == args[0];
                                                case "setRoutingId", "close" -> null;
                                                case "request" -> operation();
                                                default ->
                                                        throw new AssertionError(method.getName());
                                            });
            context =
                    (Context)
                            Proxy.newProxyInstance(
                                    Context.class.getClassLoader(),
                                    new Class<?>[] {Context.class},
                                    (proxy, method, args) -> {
                                        assertEquals("createRouterSocket", method.getName());
                                        return router;
                                    });
            port = new ZLinkJavaRawServicePort(context, new ZLinkStateLane(), operations);
            port.openRouter(RoutingId.from("completion-cost-source"));
        }

        private RequestOperation operation() {
            class Operation implements RequestOperation, RequestSubmitOperation {
                private final java.util.ArrayList<Message> messages = new java.util.ArrayList<>();

                @Override
                public RequestSubmitOperation message(Message message) {
                    messages.add(message);
                    return this;
                }

                @Override
                public RequestSubmitOperation timeout(Duration timeout) {
                    return this;
                }

                @Override
                public RequestSubmission submit() {
                    beforeSubmit.run();
                    submittedMessages.set(List.copyOf(messages));
                    new BindingSubmitEvent().commit();
                    submits.incrementAndGet();
                    var next = pending.get();
                    return new RequestSubmission() {
                        @Override
                        public SubmitResult result() {
                            results.incrementAndGet();
                            return backpressured ? SubmitResult.BACKPRESSURED : SubmitResult.OK;
                        }

                        @Override
                        public CompletionStage<Void> admitted() {
                            admissions.incrementAndGet();
                            return next.admitted;
                        }

                        @Override
                        public CompletionStage<List<Message>> reply() {
                            return next.reply;
                        }
                    };
                }

                @Override
                public List<Message> submit_sync() {
                    throw new AssertionError();
                }
            }
            return new Operation();
        }

        private Submitted submit() throws Exception {
            var admission = new CompletableFuture<Void>();
            var next = new Pending(new CompletableFuture<>(), new CompletableFuture<>());
            pending.set(next);
            if (!backpressured) next.admitted.complete(null);
            var message = Message.from(new byte[] {1});
            CompletableFuture<Integer> completion =
                    operations.submitTerminal(
                            UUID.randomUUID(),
                            TIMEOUT,
                            terminal ->
                                    port.requestMessagesTo(
                                            router,
                                            RoutingId.from("completion-cost-target"),
                                            List.of(message),
                                            TIMEOUT,
                                            parts -> {
                                                decodes.incrementAndGet();
                                                return parts.getFirst().size();
                                            },
                                            null,
                                            (value, failure) -> {
                                                terminals.incrementAndGet();
                                                terminal.accept(value, failure);
                                            },
                                            null,
                                            admission),
                            ignored -> discards.incrementAndGet());
            operationLane.runAsync(() -> {}).toCompletableFuture().get(1, TimeUnit.SECONDS);
            var observed = ZLinkRequestStages.observe(completion, admission);
            return new Submitted(pending.get(), admission, observed.toCompletableFuture());
        }

        private Submitted submitStandalone(Duration timeout) {
            var next = new Pending(new CompletableFuture<>(), new CompletableFuture<>());
            pending.set(next);
            var admission = new CompletableFuture<Void>();
            var result =
                    port.requestMessages(
                            router,
                            RoutingId.from("standalone-target"),
                            List.of(Message.from(new byte[] {1})),
                            timeout,
                            parts -> {
                                decodes.incrementAndGet();
                                return parts.getFirst().size();
                            },
                            ignored -> discards.incrementAndGet(),
                            null,
                            admission);
            return new Submitted(next, admission, result.toCompletableFuture());
        }

        private void completeStandalone() throws Exception {
            var request = submitStandalone(TIMEOUT);
            assertFalse(request.completion.isDone());
            request.pending.admitted.complete(null);
            var reply = Message.from(new byte[] {2});
            request.pending.reply.complete(List.of(reply));
            assertEquals(1, request.completion.get(1, TimeUnit.SECONDS));
            assertEquals(0, reply.size());
        }

        private void completeRequest() throws Exception {
            var request = submit();
            request.pending.admitted.complete(null);
            assertTrue(request.admission.isDone());
            request.pending.reply.complete(List.of(Message.from(new byte[] {2})));
            assertEquals(1, request.completion.get(1, TimeUnit.SECONDS));
        }

        @Override
        public void close() {
            port.close();
        }
    }
}
