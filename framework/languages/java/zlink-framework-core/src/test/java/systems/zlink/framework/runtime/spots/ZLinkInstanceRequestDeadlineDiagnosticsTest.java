package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTestAccess;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress.InstanceReply;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testutil.PerCallAllocation;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

class ZLinkInstanceRequestDeadlineDiagnosticsTest {
    private static final String FLAG = "ZLINK_DEBUG_FRAMEWORK_RELOCATION";
    private static final String MARKER = "[zlink.runtime.relocation] node_request_deadline";
    private static final String CALLER_MARKER = "deadline callerFutureCompletedNanos: ";
    private static final int COMPLETION_WORKERS = 2;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(2);
    // Activation and child JVM start-up are not the measured deadline; they only need to finish.
    private static final Duration WARM_UP_TIMEOUT = Duration.ofSeconds(20);
    private static final long CHILD_TIMEOUT_SECONDS = 60;
    private static final String MESH = "deadline-mesh";
    private static final String TARGET = "deadline-owner";
    private static final CompletableFuture<HandlerEntry> ENTERED = new CompletableFuture<>();
    private static final CompletableFuture<Echo> BLOCKED = new CompletableFuture<>();

    @TempDir Path outputDir;

    @Test
    void boundsDeadlineWithIdleLaneAndOccupiedExecutionResources() throws Exception {
        assertDeadlineReport(run("1"));
        assertDeadlineReport(run("1", "owner-delay", "-ea"));
        assertDeadlineReport(run("1", "completion-delay", "-ea"));
    }

    @Test
    void completesCallerWhileDiagnosticStderrIsBlocked() throws Exception {
        assertTrue(run("1", "blocked-stderr", "-ea").contains(MARKER));
    }

    private static void assertDeadlineReport(String output) {
        System.out.print(output);
        assertEquals(1, output.lines().filter(line -> line.startsWith(MARKER)).count(), output);
        assertTrue(output.contains("meshName: 'deadline-mesh'"), output);
        assertTrue(output.contains("targetRid: 'deadline-owner'"), output);
        assertTrue(output.contains("stage: 'reply_wait'"), output);
        assertTrue(output.matches("(?s).*correlationId: '[1-9][0-9]*'.*"), output);
        assertTrue(output.matches("(?s).*routeGeneration: [1-9][0-9]*n.*"), output);
        double selected = elapsed(output, "routeSelectedMs");
        double admitted = elapsed(output, "peerAdmittedMs");
        double dispatched = elapsed(output, "localDispatchMs");
        assertTrue(0 <= selected && selected <= admitted && admitted <= dispatched, output);
        assertTrue(dispatched <= elapsed(output, "elapsedMs"), output);
        assertTrue(output.contains("bindingSubmittedMs: undefined"), output);
        assertTrue(output.contains("bindingAdmittedMs: undefined"), output);
        assertTrue(output.contains("replyReceivedMs: undefined"), output);
        long scheduled = timestamp(output, "scheduledDeadlineNanos: ");
        long ownerVisit = timestamp(output, "ownerVisitNanos: ");
        long terminal = timestamp(output, "terminalNanos: ");
        long dispatcher = timestamp(output, "dispatcherStartNanos: ");
        long caller = timestamp(output, CALLER_MARKER);
        assertTrue(scheduled <= ownerVisit && ownerVisit <= terminal, output);
        assertTrue(terminal <= dispatcher && dispatcher <= caller, output);
    }

    @Test
    void omitsTheExpiredRequestWithDiagnosticsDisabled() throws Exception {
        String output = run("0");
        assertFalse(output.contains(MARKER), output);
        assertFalse(output.contains(CALLER_MARKER), output);
    }

    @Test
    void disabledProgressAllocatesNoAdditionalBytes() throws Exception {
        String disabled = run("0", "allocations", "-XX:-DoEscapeAnalysis");
        String enabled = run("1", "allocations", "-XX:-DoEscapeAnalysis");
        assertTrue(disabled.contains("added="), disabled);
        System.out.print(disabled);
        System.out.print(enabled);
    }

    private static double elapsed(String output, String field) {
        var matcher =
                java.util.regex.Pattern.compile(field + ": ([0-9]+(?:[.][0-9]+)?(?:E-?[0-9]+)?)")
                        .matcher(output);
        assertTrue(matcher.find(), output);
        return Double.parseDouble(matcher.group(1));
    }

    private static long timestamp(String output, String label) {
        var matcher = java.util.regex.Pattern.compile(label + "(-?[0-9]+)").matcher(output);
        assertTrue(matcher.find(), output);
        return Long.parseLong(matcher.group(1));
    }

    private String run(String flag) throws Exception {
        return run(flag, "request", "-ea");
    }

    private String run(String flag, String mode, String vmFlag) throws Exception {
        Path output = outputDir.resolve(mode + "-" + flag + ".log");
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "--enable-native-access=ALL-UNNAMED",
                                vmFlag,
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                mode,
                                output.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile());
        if (mode.equals("completion-delay")) {
            process.command()
                    .add(
                            1,
                            "-Djava.util.concurrent.ForkJoinPool.common.parallelism="
                                    + COMPLETION_WORKERS);
        }
        process.environment().put(FLAG, flag);
        var child = process.start();
        try {
            if (!child.waitFor(CHILD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                fail("child timed out: " + output + "\n" + Files.readString(output));
            }
            String log = Files.readString(output);
            assertEquals(0, child.exitValue(), log);
            return log;
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("allocations")) {
            measureAllocations();
            return;
        }
        if (args[0].equals("blocked-stderr")) {
            observeBlockedStderr();
            return;
        }
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRelocationStore(new InMemoryRelocationStore());
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addRouteMesh(MESH)
                .listen("inproc://deadline-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from(TARGET))
                .objects()
                .server()
                .addInstanceSpotFactory("room", Room.class, factory -> factory.disableRelocation());

        var frozenRequestTime = new AtomicLong();
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .channelRequestNanoTime(
                                () -> {
                                    long frozen = frozenRequestTime.get();
                                    return frozen == 0 ? System.nanoTime() : frozen;
                                });
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(runtime.isReady());
            assertEquals(
                    new Echo(false),
                    runtime.route()
                            .requestToSpot("room-1", new Echo(false))
                            .instanceSpot("room")
                            .inMesh(MESH)
                            .timeout(WARM_UP_TIMEOUT)
                            .submit(Echo.class)
                            .toCompletableFuture()
                            .get(WARM_UP_TIMEOUT.toSeconds(), TimeUnit.SECONDS));
            var registry =
                    ZLinkFrameworkRuntimeTestAccess.channels(runtime).spotRequestOperations();
            try {
                frozenRequestTime.set(System.nanoTime());
                var pending =
                        runtime.route()
                                .requestToSpot("room-1", new Echo(true))
                                .instanceSpot("room")
                                .inMesh(MESH)
                                .timeout(REQUEST_TIMEOUT)
                                .submit(Echo.class)
                                .toCompletableFuture();
                observeDeadline(args[0], Path.of(args[1]), registry, pending, frozenRequestTime);
            } finally {
                frozenRequestTime.set(0);
                BLOCKED.complete(new Echo(true));
            }
        }
    }

    private static void observeBlockedStderr() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        PrintStream stderr = System.err;
        var sink =
                new OutputStream() {
                    @Override
                    public void write(int value) {
                        write(new byte[] {(byte) value}, 0, 1);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length) {
                        entered.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(failure);
                        }
                        stderr.write(bytes, offset, length);
                    }
                };

        try (var registry = new ZLinkServiceOperationRegistry();
                var blocked = new PrintStream(sink, true)) {
            System.setErr(blocked);
            try {
                var submitted = new CompletableFuture<Void>();
                var producer = new CompletableFuture<Void>();
                var id = ZLinkServiceOperationIds.next();
                var operation = ZLinkServiceOperationRegistry.<Void>prepareRequestOperation(id);
                var caller =
                        registry.submit(
                                operation,
                                WARM_UP_TIMEOUT,
                                () -> {
                                    submitted.complete(null);
                                    return producer;
                                },
                                ignored -> {});
                submitted.get(5, TimeUnit.SECONDS);
                assertEquals(id, ZLinkServiceOperationRegistryTestAccess.onlyPendingId(registry));
                var deadline = new TimeoutException("producer deadline");
                producer.completeExceptionally(deadline);

                assertTrue(entered.await(5, TimeUnit.SECONDS), "diagnostic never entered stderr");
                assertFalse(registry.isPending(id), "deadline did not settle the registry entry");
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> caller.get(2, TimeUnit.SECONDS),
                                "caller deadline must arrive while diagnostic stderr is blocked");
                assertSame(deadline, failure.getCause());
            } finally {
                release.countDown();
                System.setErr(stderr);
            }
        }
    }

    private static void observeDeadline(
            String mode,
            Path output,
            ZLinkServiceOperationRegistry registry,
            CompletableFuture<Echo> pending,
            AtomicLong frozenRequestTime)
            throws Exception {
        var lane = ZLinkServiceOperationRegistryTestAccess.ownerLane(registry);
        var pool = ForkJoinPool.commonPool();
        var callerCompletion = pending.handle((reply, failure) -> System.nanoTime());
        boolean holdOwner = mode.equals("owner-delay");
        boolean holdPool = mode.equals("completion-delay");
        var blocker = new Blocker(holdPool ? pool.getParallelism() : 1);
        var blockerTurnStartedNanos = new AtomicLong(-1);
        try {
            CompletableFuture.anyOf(ENTERED, pending).get();
            ENTERED.get();
            var id = ZLinkServiceOperationRegistryTestAccess.onlyPendingId(registry);
            if (holdOwner) {
                assertTrue(
                        lane.tryPost(
                                () -> {
                                    blockerTurnStartedNanos.set(
                                            ZLinkStateLaneTestAccess.activeTurnStartedNanos(lane));
                                    blocker.run();
                                    return CompletableFuture.completedFuture(null);
                                }));
            } else if (holdPool) {
                for (int worker = 0; worker < pool.getParallelism(); worker++) {
                    pool.execute(blocker::run);
                }
            }
            if (holdOwner || holdPool) blocker.entered.await();
            if (holdOwner) {
                long queueDrainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (ZLinkStateLaneTestAccess.queuedTurnCount(lane) > 0
                        && System.nanoTime() < queueDrainDeadline) {
                    Thread.onSpinWait();
                }
                assertEquals(0, ZLinkStateLaneTestAccess.queuedTurnCount(lane), mode);
            }

            // Start the real deadline clock only after the request and its blockers are in place.
            long deadline = frozenRequestTime.get() + registry.remainingTimeout(id).toNanos();
            frozenRequestTime.set(0);
            long ownerReleased = 0;
            if (holdOwner) {
                for (long delay; (delay = deadline - System.nanoTime()) > 0; ) {
                    TimeUnit.NANOSECONDS.sleep(delay);
                }
                long queueObservationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (ZLinkStateLaneTestAccess.queuedTurnCount(lane) < 1
                        && registry.isPending(id)
                        && !pending.isDone()
                        && System.nanoTime() < queueObservationDeadline) {
                    Thread.onSpinWait();
                }
                assertTrue(
                        ZLinkStateLaneTestAccess.queuedTurnCount(lane) >= 1,
                        "deadline visit did not queue behind the occupied owner lane");
                assertTrue(blockerTurnStartedNanos.get() >= 0, mode);
                assertEquals(
                        blockerTurnStartedNanos.get(),
                        ZLinkStateLaneTestAccess.activeTurnStartedNanos(lane),
                        "deadline visit was not queued behind the owner blocker");
                assertTrue(registry.isPending(id), mode);
                assertFalse(pending.isDone(), mode);
                ownerReleased = System.nanoTime();
                blocker.release.countDown();
            }

            long caller = callerCompletion.get();
            var failure = assertThrows(ExecutionException.class, pending::get);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertFalse(registry.isPending(id), mode);
            if (holdPool) assertEquals(pool.getParallelism(), blocker.exited.getCount(), mode);
            if ("1".equals(System.getenv(FLAG))) {
                ZLinkTelemetryTestFence.awaitIdle();
                String log = Files.readString(output);
                long scheduled = timestamp(log, "scheduledDeadlineNanos: ");
                long terminal = timestamp(log, "terminalNanos: ");
                assertTrue(scheduled <= terminal, log);
                if (holdOwner)
                    assertTrue(ownerReleased <= timestamp(log, "ownerVisitNanos: "), log);
                System.err.println(CALLER_MARKER + caller);
            }
        } catch (AssertionError | Exception failure) {
            var handler = ENTERED.getNow(null);
            System.err.printf(
                    "deadline failure mode=%s observedNanos=%d %s ownerQueuedTurns=%d"
                            + " pendingRequests=%d handlerKind=application handlerStartedNanos=%s"
                            + " handlerEnteredOnOwner=%s commonPoolActiveThreads=%d"
                            + " commonPoolQueuedTasks=%d commonPoolQueuedSubmissions=%d"
                            + " fixtureEnteredRemaining=%d fixtureExitedRemaining=%d%n",
                    mode,
                    System.nanoTime(),
                    ZLinkStateLaneTestAccess.describeActiveTurn(lane),
                    ZLinkStateLaneTestAccess.queuedTurnCount(lane),
                    registry.pendingCount(),
                    handler == null ? "none" : Long.toString(handler.startedNanos()),
                    handler == null ? "none" : Boolean.toString(handler.lane() == lane),
                    pool.getActiveThreadCount(),
                    pool.getQueuedTaskCount(),
                    pool.getQueuedSubmissionCount(),
                    blocker.entered.getCount(),
                    blocker.exited.getCount());
            throw failure;
        } finally {
            blocker.release.countDown();
        }
    }

    private static final class Blocker {
        private final CountDownLatch entered;
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch exited;

        Blocker(int workers) {
            entered = new CountDownLatch(workers);
            exited = new CountDownLatch(workers);
        }

        void run() {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            } finally {
                exited.countDown();
            }
        }
    }

    private record HandlerEntry(long startedNanos, ZLinkStateLane lane) {}

    private static void measureAllocations() {
        var lane = new ZLinkStateLane();
        var rid = RoutingId.from(TARGET);
        var route =
                new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                        rid, 1, "room-1", MESH, "room", "version", 1);
        var header =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        route, true, 1, rid, "source", true, 1, 1, 1L);
        MetadataFrame metadata = MetadataFrame.getDefaultInstance();
        var timeout = Duration.ofSeconds(20);
        int calls = 1_000;
        try (var registry =
                new ZLinkServiceOperationRegistry(
                        lane,
                        new IllegalStateException("closed"),
                        TimeoutException::new,
                        () -> 0L)) {
            var cost =
                    lane.awaitTurn(
                            () ->
                                    PerCallAllocation.minAlternatingWindow(
                                            new Supplier<>() {
                                                boolean observed;

                                                @Override
                                                public ZLinkBackendReceived get() {
                                                    var id = ZLinkServiceOperationIds.next();
                                                    var operation =
                                                            observed
                                                                    ? ZLinkServiceOperationRegistry
                                                                            .<List<Message>>
                                                                                    prepareRequestOperation(
                                                                                            id)
                                                                    : ZLinkServiceOperationRegistry
                                                                            .<List<Message>>
                                                                                    prepareOperation(
                                                                                            id);
                                                    registry.<List<Message>>submitTerminal(
                                                            id,
                                                            timeout,
                                                            terminal -> null,
                                                            Message::closeAll,
                                                            operation);
                                                    var progress = operation.requestProgress();
                                                    ZLinkBackendReceived received;
                                                    if (observed) {
                                                        progress.routeSelected(
                                                                MESH, rid, 1, 1, true);
                                                        var reply =
                                                                progress.localReply(
                                                                        parts ->
                                                                                registry.complete(
                                                                                        operation
                                                                                                .id(),
                                                                                        parts));
                                                        received =
                                                                reply.progress()
                                                                        .receiveInstance(
                                                                                rid, header,
                                                                                metadata, List.of(),
                                                                                reply, null);
                                                        received.requestProgress().peerAdmitted();
                                                        received.requestProgress().handlerStarted();
                                                        progress.bindingSubmitted();
                                                        progress.bindingAdmission(null);
                                                        progress.replyReceived();
                                                    } else {
                                                        InstanceReply reply =
                                                                parts ->
                                                                        registry.complete(
                                                                                operation.id(),
                                                                                parts);
                                                        received =
                                                                new ZLinkBackendReceived(
                                                                        ZLinkBackendRequestResult
                                                                                .OK,
                                                                        Optional.of(rid),
                                                                        Optional.of("source"),
                                                                        Optional.of(1L),
                                                                        metadata,
                                                                        null,
                                                                        List.of(),
                                                                        reply,
                                                                        null,
                                                                        null);
                                                    }
                                                    if (!registry.discard(operation.id()))
                                                        throw new AssertionError("discard");
                                                    observed = !observed;
                                                    return received;
                                                }
                                            },
                                            calls,
                                            10_000));
            long added = cost.measuredBytes() - cost.baselineBytes();
            System.out.printf(
                    "calls=%d baseline=%d measured=%d added=%d%n",
                    calls, cost.baselineBytes(), cost.measuredBytes(), added);
            if ("1".equals(System.getenv(FLAG))) assertTrue(added > 0, cost.toString());
            else {
                // Disabled diagnostics may add no bytes. The baseline can include one-off JVM
                // allocations, so only an increase over it is a cost.
                assertTrue(added <= 0, cost.toString());
            }
        }
    }

    public record Echo(boolean blocked) {}

    public static final class Room implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Room(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addPacket(Handler.class);
        }
    }

    public static final class Handler implements ZLinkSpotRequestHandler<Room, Echo, Echo> {
        public CompletionStage<Echo> handle(Room room, Echo echo) {
            if (!echo.blocked()) return CompletableFuture.completedFuture(echo);
            ENTERED.complete(new HandlerEntry(System.nanoTime(), ZLinkStateLane.current()));
            return BLOCKED;
        }
    }
}
