package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * The messages for one Spot enter its queue in the order its node received them, and one that
 * cannot be read ends alone (06-spot-address-messaging §5 and §10). A Ready Spot message reads the
 * owner of its sender, and a cold Instance Spot message reads the authority of its Spot.
 */
final class SpotArrivalOrderTest {
    private static final String MESH = "arrival-order";
    private static final Duration LONG = Duration.ofSeconds(30);
    private static volatile BlockingQueue<String> started;

    @ParameterizedTest
    @CsvSource({
        "true, succeeds", "true, fails", "true, expires",
        "false, succeeds", "false, fails", "false, expires"
    })
    void laterMessageStartsOnceTheReadOfTheEarlierOneEnds(boolean instance, String end)
            throws Exception {
        try (var hosts = new Hosts(instance, end.equals("expires") ? Duration.ofSeconds(3) : LONG);
                var failures = new Failures(hosts.spotId)) {
            hosts.held.arm();
            hosts.tell(hosts.source, hosts.spotId, "A");
            hosts.tell(hosts.source, hosts.spotId, "B");
            hosts.tell(hosts.source, hosts.otherId, "C");
            hosts.assertStarts("C");
            hosts.ask(hosts.source, hosts.otherId, "E", LONG);
            hosts.assertStarts("E");
            assertNull(started.peek(), "B waits for the read of A");

            if (end.equals("succeeds")) hosts.held.answer.complete(null);
            if (end.equals("fails"))
                hosts.held.answer.completeExceptionally(new IllegalStateException("no answer"));
            if (end.equals("succeeds")) hosts.assertStarts("A");
            else assertTrue(failures.next().contains("kind=send"));
            hosts.assertStarts("B");
            // A read that ends after its message does not bring the message back.
            hosts.held.answer.complete(null);
            hosts.ask(hosts.source, hosts.spotId, "D", LONG);
            hosts.assertStarts("D");
            assertNull(started.peek());
            assertNull(failures.records.peek(), "one message failed once");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void messageOfTheSameHostFollowsTheEarlierRemoteMessage(boolean instance) throws Exception {
        try (var hosts = new Hosts(instance, LONG)) {
            hosts.holdFirstMessage();
            var send = hosts.submit(hosts.target, hosts.spotId, "L");
            var request = hosts.submitAsk(hosts.target, hosts.spotId, "R", LONG);
            hosts.ask(hosts.target, hosts.otherId, "E", LONG);
            hosts.assertStarts("E");
            assertNull(started.peek(), "the messages of this host wait for the read of A");
            hosts.held.answer.complete(null);
            hosts.assertStarts("A");
            // 01-execution §4: resolves finish per call, so L/R order after A is not asserted.
            var first = started.poll(10, TimeUnit.SECONDS);
            var second = started.poll(10, TimeUnit.SECONDS);
            assertNotNull(first);
            assertNotNull(second);
            assertEquals(Set.of("L", "R"), Set.of(first, second));
            send.get(5, TimeUnit.SECONDS);
            assertEquals(new Answer("R"), request.get(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    void requestThatWaitsBehindAnotherReadEndsAtItsDeadline(boolean instance, boolean remote)
            throws Exception {
        try (var hosts = new Hosts(instance, LONG);
                var failures = new Failures(hosts.spotId)) {
            hosts.holdFirstMessage();
            var request =
                    hosts.submitAsk(
                            remote ? hosts.source : hosts.target,
                            hosts.spotId,
                            "R",
                            Duration.ofMillis(500));
            var failure =
                    assertThrows(ExecutionException.class, () -> request.get(10, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            if (remote) assertTrue(failures.next().contains("kind=request"));
            hosts.ask(hosts.source, hosts.otherId, "E", LONG);
            hosts.assertStarts("E");
            assertFalse(hosts.held.answer.isDone());
            hosts.held.answer.complete(null);
            hosts.assertStarts("A");
            hosts.ask(hosts.source, hosts.spotId, "D", LONG);
            hosts.assertStarts("D");
            assertNull(started.peek());
        }
    }

    /** The first read of a Spot that is not there yet has the same limit. */
    @Test
    void spotStartsWithTheNextMessageAfterTheFirstReadExpires() throws Exception {
        try (var hosts = new Hosts(true, Duration.ofSeconds(1));
                var failures = new Failures(hosts.missingId)) {
            hosts.held.arm();
            hosts.tell(hosts.source, hosts.missingId, "A");
            hosts.held.entered.get(5, TimeUnit.SECONDS);
            assertTrue(failures.next().contains("kind=send"));
            hosts.ask(hosts.source, hosts.missingId, "D", LONG);
            hosts.assertStarts("D");
            hosts.held.answer.complete(null);
            hosts.ask(hosts.source, hosts.missingId, "F", LONG);
            hosts.assertStarts("F");
            assertNull(started.peek());
        }
    }

    /** Collects the failure records of one Spot. */
    private static final class Failures extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        private final BlockingQueue<String> records = new LinkedBlockingQueue<>();
        private final String spotId;

        Failures(String spotId) {
            this.spotId = spotId;
            logger.addHandler(this);
        }

        String next() throws InterruptedException {
            var record = records.poll(10, TimeUnit.SECONDS);
            assertNotNull(record, "the failed message left no record");
            return record;
        }

        @Override
        public void publish(LogRecord record) {
            var line = record.getMessage();
            if (line.contains("zlink.dispatch_error") && line.contains(spotId)) records.add(line);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    /** A target host that owns the Spots, and a source host connected to it. */
    private static final class Hosts implements AutoCloseable {
        final String spotId = "spot-" + UUID.randomUUID();
        final String otherId = "other-" + UUID.randomUUID();
        final String missingId = "missing-" + UUID.randomUUID();
        final HeldRead held = new HeldRead();
        final boolean instance;
        final ZLinkFrameworkRuntime target;
        final ZLinkFrameworkRuntime source;

        Hosts(boolean instance, Duration targetTimeout) throws Exception {
            this.instance = instance;
            started = new LinkedBlockingQueue<>();
            var delegate = new ZLinkInMemoryLocationRepository();
            var targetOptions = options(instance ? new HeldStore(delegate, this) : delegate);
            targetOptions
                    .addRouteMesh(MESH)
                    .listen("tcp://127.0.0.1:0")
                    .setDefaultRequestTimeout(targetTimeout)
                    .objects()
                    .server()
                    .addInstanceSpotFactory(
                            "instance", InstanceRoom.class, factory -> factory.disableRelocation())
                    .addSpotFactory("user", UserRoom.class, factory -> factory.disableRelocation());
            var sourceOptions = options(delegate);
            sourceOptions.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").objects().client();
            target =
                    ZLinkFrameworkRuntimeTestAccess.startHost(
                            targetOptions,
                            ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                    new ZLinkJavaBackendAdapterFactory(),
                                    this::holdingSourceReads));
            ZLinkFrameworkRuntime connected = null;
            try {
                connected = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions);
                source = connected;
                awaitPeer();
                for (var spot : new String[] {spotId, otherId}) {
                    if (!instance)
                        target.spotManager()
                                .getOrCreate(spot, "user")
                                .submit()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                    ask(source, spot, "ready", LONG);
                    assertStarts("ready");
                }
            } catch (Exception | Error failure) {
                if (connected != null) connected.close();
                target.close();
                throw failure;
            }
        }

        /** Returns when the target has received a message for the Spot whose read is held. */
        void holdFirstMessage() throws Exception {
            held.arm();
            tell(source, spotId, "A");
            tell(source, otherId, "C");
            assertStarts("C");
        }

        void tell(ZLinkFrameworkRuntime from, String spot, String text) throws Exception {
            submit(from, spot, text).get(5, TimeUnit.SECONDS);
        }

        CompletableFuture<Void> submit(ZLinkFrameworkRuntime from, String spot, String text) {
            var call = from.route().sendToSpot(spot, new Tell(text));
            return (instance ? call.instanceSpot("instance") : call).submit().toCompletableFuture();
        }

        void ask(ZLinkFrameworkRuntime from, String spot, String text, Duration timeout)
                throws Exception {
            assertEquals(
                    new Answer(text),
                    submitAsk(from, spot, text, timeout).get(10, TimeUnit.SECONDS));
        }

        CompletableFuture<Answer> submitAsk(
                ZLinkFrameworkRuntime from, String spot, String text, Duration timeout) {
            var call = from.route().requestToSpot(spot, new Ask(text));
            return (instance ? call.instanceSpot("instance") : call)
                    .timeout(timeout)
                    .submit(Answer.class)
                    .toCompletableFuture();
        }

        void assertStarts(String text) throws InterruptedException {
            assertEquals(text, started.poll(10, TimeUnit.SECONDS));
        }

        private void awaitPeer() {
            var node = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (node.peers().stream()
                    .noneMatch(peer -> peer.state() == MeshPeerState.ADMITTED)) {
                assertTrue(System.nanoTime() < until, "the hosts must connect");
                Thread.onSpinWait();
            }
        }

        private static DefaultZLinkFrameworkOptions options(ZLinkLocationStore store) {
            var options = new DefaultZLinkFrameworkOptions();
            options.configureLocations().setPollingInterval(Duration.ofMillis(20));
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
            options.addLocationStore(store);
            return options;
        }

        private ZLinkInternalMeshNode holdingSourceReads(ZLinkInternalMeshNode node) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, arguments) -> {
                                if (method.getName().equals("setPeerAuthorityResolver")) {
                                    var resolver =
                                            (ZLinkInternalMeshNode.PeerAuthorityResolver)
                                                    arguments[0];
                                    ZLinkInternalMeshNode.PeerAuthorityResolver holding =
                                            (mesh, rid, generation) ->
                                                    held.read(
                                                            () ->
                                                                    resolver.resolve(
                                                                            mesh, rid, generation));
                                    arguments[0] = holding;
                                }
                                try {
                                    return method.invoke(node, arguments);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }

        @Override
        public void close() {
            held.answer.complete(null);
            source.close();
            target.close();
        }
    }

    /** Holds the first read after {@link #arm}. */
    private static final class HeldRead {
        private final Semaphore next = new Semaphore(0);
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> answer = new CompletableFuture<>();

        void arm() {
            next.release();
        }

        <T> CompletionStage<T> read(Supplier<CompletionStage<T>> read) {
            if (!next.tryAcquire()) return read.get();
            entered.complete(null);
            return answer.thenCompose(ignored -> read.get());
        }
    }

    private record HeldStore(ZLinkInMemoryLocationRepository delegate, Hosts hosts)
            implements ZLinkLocationStore {
        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return key.value().equals("authority\0spot\0" + hosts.missingId)
                    ? hosts.held.read(() -> delegate.read(key, cancellation))
                    : delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    public record Tell(String text) {}

    public record Ask(String text) {}

    public record Answer(String text) {}

    public static final class InstanceRoom implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public InstanceRoom(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceTell.class);
            context.handlers().addPacket(InstanceAsk.class);
        }
    }

    public static final class UserRoom implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public UserRoom(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(UserTell.class);
            context.handlers().addHandler(UserAsk.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class InstanceTell implements ZLinkSpotPacketHandler<InstanceRoom, Tell> {
        @Override
        public CompletionStage<Void> handle(InstanceRoom spot, Tell message) {
            return start(message);
        }
    }

    public static final class UserTell implements ZLinkSpotPacketHandler<UserRoom, Tell> {
        @Override
        public CompletionStage<Void> handle(UserRoom spot, Tell message) {
            return start(message);
        }
    }

    public static final class InstanceAsk
            implements ZLinkSpotRequestHandler<InstanceRoom, Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(InstanceRoom spot, Ask request) {
            return answer(request);
        }
    }

    public static final class UserAsk implements ZLinkSpotRequestHandler<UserRoom, Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(UserRoom spot, Ask request) {
            return answer(request);
        }
    }

    private static CompletionStage<Void> start(Tell message) {
        started.add(message.text());
        return CompletableFuture.completedFuture(null);
    }

    private static CompletionStage<Answer> answer(Ask request) {
        started.add(request.text());
        return CompletableFuture.completedFuture(new Answer(request.text()));
    }
}
