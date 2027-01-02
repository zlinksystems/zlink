package systems.zlink.framework.runtime.host;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkSmallSendSpaceBackend;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntimeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.testsupport.ZLinkBlockedCarriers;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Child JVM of {@link ZLinkBlockedCarrierShutdownTest}. In a host with {@code request}, an accepted
 * handler that never completes holds the drain, so only the deadline can end it. Its stage is
 * pending without a thread and it never replies; unrelated virtual threads hold the carriers.
 * Another Client of that host takes none of its replies, so they wait until the forced stop.
 */
public final class ZLinkBlockedCarrierShutdownProbe {
    static final Duration DEADLINE = Duration.ofSeconds(1);

    public record Ping(String value) {}

    public record Pong(String value) {}

    public static final class NeverCompletingHandler implements ZLinkRequestHandler<Ping, Pong> {
        static final CompletableFuture<Pong> RESPONSE = new CompletableFuture<>();
        static final CountDownLatch ENTERED = new CountDownLatch(1);

        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            ENTERED.countDown();
            return RESPONSE;
        }
    }

    public static final class LargeReplyHandler implements ZLinkRequestHandler<Ping, Pong> {
        static final CountDownLatch ALL_HANDLED =
                new CountDownLatch(ZLinkClientServerReplyWaitTest.BURST);

        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            ALL_HANDLED.countDown();
            return CompletableFuture.completedFuture(
                    new Pong("x".repeat(ZLinkClientServerReplyWaitTest.REPLY_BYTES)));
        }
    }

    public static void main(String[] args) {
        var features = List.of(args);
        ZLinkBlockedCarriers.runAndExit(
                () -> {
                    run(features);
                    return null;
                });
    }

    private static void run(List<String> features) throws Exception {
        boolean store = features.contains("store");
        boolean held = features.contains("blocked");
        var options = new DefaultZLinkFrameworkOptions();
        var pending = features.contains("renewal") ? new PendingLeaseStore() : null;
        if (store) {
            options.addLocationStore(
                    pending == null ? new ZLinkInMemoryLocationRepository() : pending);
            options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofSeconds(30));
            options.configureLocations().setOwnerLeaseTtl(Duration.ofSeconds(60));
            options.configureLocations().setOwnerIsolationTimeout(Duration.ofMinutes(2));
        }
        addHeldChannel(options);
        options.addClientServerChannel(ZLinkClientServerReplyWaitTest.CHANNEL)
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(LargeReplyHandler.class, Ping.class, Pong.class)
                .listen();
        var server =
                ZLinkFrameworkRuntime.startHost(
                        options,
                        new ZLinkSmallSendSpaceBackend(),
                        type ->
                                type == NeverCompletingHandler.class
                                        ? new NeverCompletingHandler()
                                        : type == LargeReplyHandler.class
                                                ? new LargeReplyHandler()
                                                : null,
                        null);
        ZLinkHostServing.await(server);
        if (features.contains("request")) {
            holdRequest(server);
            holdReplies(server);
        }
        if (pending != null) {
            pending.hold = true;
            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(server);
            pending.entered.get(10, TimeUnit.SECONDS);
        }
        if (store && held) holdLocationLaneAndCarriers(server);
        else if (held) ZLinkBlockedCarriers.hold();

        // The deadline maintenance of an outgoing operation posts such a turn.
        if (features.contains("operation-turn"))
            ZLinkChannelRuntimeTestAccess.operationLane(server.channels())
                    .tryPost(() -> CompletableFuture.completedFuture(null));

        if (features.contains("request") && !repliesWait(server))
            throw new AssertionError("reply wait ended before shutdown started");

        ZLinkBlockedCarriers.reportStop(
                options.registration(),
                DEADLINE,
                held,
                () -> !repliesWait(server),
                () -> features.contains("direct") ? closeDirectly(server) : shutDownTwice(server));
        if (pending != null) pending.release.complete(null);
        ZLinkBlockedCarriers.report("STATE", server.status().state());
    }

    private static void holdLocationLaneAndCarriers(ZLinkFrameworkRuntime server) throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        // Claim the lane before a renewal can submit a Store call. Once all carriers are held,
        // the turn needs a carrier to resume even after its gate opens.
        ZLinkLocationRuntimeTestAccess.holdStateLane(server.locationRuntime, entered, release);
        entered.get(10, TimeUnit.SECONDS);
        ZLinkBlockedCarriers.hold();
        release.complete(null);
    }

    private static CompletionStage<ZLinkFrameworkTerminationResult> closeDirectly(
            ZLinkFrameworkRuntime server) {
        return server.closeAsync(DEADLINE)
                .handle((closed, failure) -> server.status().terminationResult().orElseThrow());
    }

    private static CompletionStage<ZLinkFrameworkTerminationResult> shutDownTwice(
            ZLinkFrameworkRuntime server) {
        var first = server.shutdown(DEADLINE);
        return first.thenCombine(
                server.shutdown(Duration.ofSeconds(30)),
                (result, repeated) -> {
                    ZLinkBlockedCarriers.report("REPEATED_RESULT_SAME", result.equals(repeated));
                    return result;
                });
    }

    private static boolean repliesWait(ZLinkFrameworkRuntime server) {
        return ZLinkChannelRuntimeTestAccess.repliesWait(
                server.channels(), ZLinkClientServerReplyWaitTest.CHANNEL);
    }

    /** Returns when replies wait for a Client that reads nothing. */
    private static void holdReplies(ZLinkFrameworkRuntime server) throws Exception {
        var endpoint =
                server.listenerStatus(
                                ZLinkListenerKind.CLIENT_SERVER,
                                ZLinkClientServerReplyWaitTest.CHANNEL)
                        .endpoint();
        // The end of this JVM closes it.
        new ZLinkClientServerReplyWaitTest.Client(endpoint, "slow").requestBurst(null);
        if (!LargeReplyHandler.ALL_HANDLED.await(10, TimeUnit.SECONDS))
            throw new AssertionError("burst replies were not all handled");
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!repliesWait(server)) {
            if (System.nanoTime() > limit) throw new AssertionError("no reply waits");
            Thread.sleep(1);
        }
    }

    static void addHeldChannel(ZLinkFrameworkOptions options) {
        options.addClientServerChannel("held")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(NeverCompletingHandler.class, Ping.class, Pong.class)
                .listen();
    }

    static void holdRequest(ZLinkFrameworkRuntime server) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("held")
                .client()
                .connect(server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "held").endpoint());
        ZLinkFrameworkRuntime.startHost(
                        options, new ZLinkJavaBackendAdapterFactory(), type -> null, null)
                .client()
                .requestToChannel("held", new Ping("hold"))
                .timeout(Duration.ofSeconds(60))
                .submit(Pong.class);
        server.hostStop
                .forced()
                .thenRun(
                        () -> {
                            ZLinkBlockedCarriers.report(
                                    "HANDLER_AT_FORCE", !server.hostStop.settled());
                            NeverCompletingHandler.RESPONSE.complete(new Pong("returned"));
                        });
        if (!NeverCompletingHandler.ENTERED.await(10, TimeUnit.SECONDS))
            throw new AssertionError("handler was not entered");
    }

    private static final class PendingLeaseStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        volatile boolean hold;

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (hold && key.value().startsWith("owner-lease\0")) {
                hold = false;
                entered.complete(null);
                return release.thenCompose(ignored -> store.read(key, cancellation));
            }
            return store.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return store.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return store.scan(request, cancellation);
        }
    }
}
