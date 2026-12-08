package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;

final class ZLinkChannelSubmissionClockTest {
    private static final AtomicReference<ZLinkServiceOperationRegistry> ACTIVE_OPERATIONS =
            new AtomicReference<>();

    @ParameterizedTest
    @ValueSource(strings = {"channel", "node", "spot"})
    void untimedSubmissionDoesNotReadTheRequestClock(String route) {
        var reads = new AtomicInteger();
        LongSupplier clock = () -> reads.incrementAndGet();
        var sockets = new ZLinkChannelSocketRegistry(null, clock, () -> false);
        registerNode(sockets);
        try {
            var submissions = new AtomicInteger();
            for (int index = 0; index < 100; index++) {
                submit(
                                sockets,
                                clock,
                                route,
                                null,
                                null,
                                (node, timeout) -> {
                                    assertNull(timeout);
                                    submissions.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .join();
            }
            assertEquals(100, submissions.get());
            assertEquals(0, reads.get(), "untimed sends have no request budget to measure");
        } finally {
            sockets.closeAll();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "channel,false",
        "node,false",
        "spot,false",
        "channel,true",
        "node,true",
        "spot,true"
    })
    void timedSubmissionPreservesTheElapsedRequestBudget(String route, boolean overrideOnly) {
        var reads = new AtomicInteger();
        var now = new AtomicLong(1_000);
        LongSupplier clock =
                () -> {
                    reads.incrementAndGet();
                    return now.getAndAdd(25);
                };
        var sockets = new ZLinkChannelSocketRegistry(null, clock, () -> false);
        registerNode(sockets);
        try {
            var submissions = new AtomicInteger();
            submit(
                            sockets,
                            clock,
                            route,
                            overrideOnly ? Duration.ofNanos(100) : null,
                            overrideOnly ? null : Duration.ofNanos(100),
                            (node, timeout) -> {
                                assertEquals(Duration.ofNanos(75), timeout);
                                submissions.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .join();
            assertEquals(1, submissions.get());
            if (route.equals("spot")) assertEquals(0, reads.get());
            else assertEquals(2, reads.get());
        } finally {
            sockets.closeAll();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "channel,false",
        "node,false",
        "spot,false",
        "channel,true",
        "node,true",
        "spot,true"
    })
    void elapsedRequestBudgetRejectsBeforeBackendSubmission(String route, boolean overrideOnly) {
        var now = new AtomicLong(1_000);
        LongSupplier clock = () -> now.getAndAdd(100);
        var sockets = new ZLinkChannelSocketRegistry(null, clock, () -> false);
        registerNode(sockets);
        try {
            var submissions = new AtomicInteger();
            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    submit(
                                                    sockets,
                                                    clock,
                                                    route,
                                                    overrideOnly ? Duration.ofNanos(100) : null,
                                                    overrideOnly ? null : Duration.ofNanos(100),
                                                    (node, timeout) -> {
                                                        submissions.incrementAndGet();
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    },
                                                    true)
                                            .toCompletableFuture()
                                            .join());
            var cause = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, cause.kind());
            assertEquals(0, submissions.get());
        } finally {
            sockets.closeAll();
        }
    }

    private static CompletionStage<Void> submit(
            ZLinkChannelSocketRegistry sockets,
            LongSupplier clock,
            String route,
            Duration timeoutOverride,
            Duration defaultTimeout,
            BiFunction<ZLinkInternalSpotNode, Duration, CompletionStage<Void>> submission) {
        return submit(sockets, clock, route, timeoutOverride, defaultTimeout, submission, false);
    }

    private static CompletionStage<Void> submit(
            ZLinkChannelSocketRegistry sockets,
            LongSupplier clock,
            String route,
            Duration timeoutOverride,
            Duration defaultTimeout,
            BiFunction<ZLinkInternalSpotNode, Duration, CompletionStage<Void>> submission,
            boolean expireSourceEntry) {
        return switch (route) {
            case "channel" ->
                    sockets.submitToChannel(
                            "orders",
                            timeoutOverride,
                            defaultTimeout,
                            (client, remaining) -> {
                                throw new AssertionError("unexpected client");
                            },
                            submission,
                            failure -> {});
            case "node" ->
                    sockets.submitToNode(
                            "orders",
                            timeoutOverride,
                            defaultTimeout,
                            (router, remaining) -> {
                                throw new AssertionError("unexpected router");
                            },
                            submission,
                            failure -> {});
            case "spot" -> {
                Duration timeout = timeoutOverride == null ? defaultTimeout : timeoutOverride;
                if (timeout == null) {
                    yield sockets.submitToSpot(
                            "orders",
                            RoutingId.from("target"),
                            null,
                            bridge -> {
                                throw new AssertionError("unexpected bridge");
                            },
                            node -> submission.apply(node, null));
                }
                var now = new AtomicLong(1_000);
                var operations =
                        new ZLinkServiceOperationRegistry(
                                new IllegalStateException("closed"),
                                () ->
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                                "request deadline exceeded"),
                                now::get);
                ACTIVE_OPERATIONS.set(operations);
                var operation = operations.<Void>register(timeout).toCompletableFuture().join();
                now.addAndGet(expireSourceEntry ? 100 : 25);
                operations.submitRegistered(
                        operation.id(),
                        terminal -> {
                            var physical =
                                    sockets.submitToSpot(
                                            "orders",
                                            RoutingId.from("target"),
                                            null,
                                            bridge -> {
                                                throw new AssertionError("unexpected bridge");
                                            },
                                            node -> {
                                                var submitted =
                                                        submission.apply(
                                                                node,
                                                                node.operationRegistry()
                                                                        .remainingTimeout(
                                                                                operation.id()));
                                                submitted.whenComplete(terminal);
                                                return submitted;
                                            });
                            return physical;
                        },
                        ignored -> {});
                yield operation.whenComplete(
                        (ignored, failure) -> {
                            operations.close();
                            ACTIVE_OPERATIONS.set(null);
                        });
            }
            default -> throw new AssertionError(route);
        };
    }

    private static void registerNode(ZLinkChannelSocketRegistry sockets) {
        var node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkChannelSubmissionClockTest.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) -> {
                                    // Both default to null on ZLinkInternalSpotNode: no node-owned
                                    // turn.
                                    if (method.getName().equals("sourceTransportLane")) return null;
                                    if (method.getName().equals("operationRegistry"))
                                        return ACTIVE_OPERATIONS.get();
                                    throw new AssertionError("unexpected node call: " + method);
                                });
        sockets.registerSpotRouterNode("orders", node);
    }
}
