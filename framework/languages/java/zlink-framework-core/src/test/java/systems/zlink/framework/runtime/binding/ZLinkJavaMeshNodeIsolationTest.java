package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteSendHandler;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

final class ZLinkJavaMeshNodeIsolationTest {
    private static final String MESH_A = "a";
    private static final String MESH_B = "b";
    private static final String LOOPBACK = "tcp://127.0.0.1:";
    private static final Duration GUARD = Duration.ofSeconds(5);
    private static final RoutingId SOURCE = RoutingId.from("isolation-source");
    private static final RoutingId TARGET = RoutingId.from("isolation-target");
    private static final ArrayBlockingQueue<StringValue> MESSAGE_LITE_RECEIVED =
            new ArrayBlockingQueue<>(1);

    @Test
    void messageLiteUsesBuiltInCodecForSendRequestAndReplyWithoutRegistration() throws Exception {
        MESSAGE_LITE_RECEIVED.clear();
        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions
                .addRouteMesh(MESH_A)
                .listen(LOOPBACK + 0)
                .setRoutingId(TARGET)
                .addRouteSendHandler(MessageLiteSink.class, StringValue.class)
                .addRouteRequestHandler(MessageLiteEcho.class, StringValue.class, StringValue.class);
        var targetNodes = new ConcurrentHashMap<String, ZLinkInternalMeshNode>();
        try (var target =
                ZLinkFrameworkRuntimeTestAccess.start(targetOptions, capturingNodes(targetNodes))) {
            var sourceOptions = new DefaultZLinkFrameworkOptions();
            var sourceNode =
                    sourceOptions.addRouteMesh(MESH_A).listen(LOOPBACK + 0).setRoutingId(SOURCE);
            sourceNode
                    .peerConnections()
                    .connect(TARGET, targetNodes.get(MESH_A).advertisedEndpoint());
            try (var source =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            sourceOptions, new ZLinkJavaBackendAdapterFactory())) {
                await(
                        () ->
                                source.routeMeshRuntime().snapshot(MESH_A).readyPeerCount() == 1
                                        && target.routeMeshRuntime()
                                                        .snapshot(MESH_A)
                                                        .readyPeerCount()
                                                == 1);

                var sent = StringValue.of("built-in-send");
                source.route()
                        .sendToNode(MESH_A, TARGET, sent)
                        .submit()
                        .toCompletableFuture()
                        .join();
                assertEquals(
                        sent,
                        MESSAGE_LITE_RECEIVED.poll(GUARD.toMillis(), TimeUnit.MILLISECONDS));

                var request = StringValue.of("built-in-request");
                assertEquals(
                        request,
                        source.route()
                                .requestToNode(MESH_A, TARGET, request)
                                .submit(StringValue.class)
                                .toCompletableFuture()
                                .get(GUARD.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }

    @Test
    void blockedNodeTurnDoesNotHoldAnotherNodesSubmissionOrReceivePump() throws Exception {
        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions
                .configureLocations()
                .setOwnerLeaseFencingMargin(java.time.Duration.ofNanos(1));
        targetOptions
                .addRouteMesh(MESH_A)
                .listen(LOOPBACK + 0)
                .setRoutingId(TARGET)
                .addRouteSendHandler(Sink.class, Probe.class);
        targetOptions
                .addRouteMesh(MESH_B)
                .listen(LOOPBACK + 0)
                .setRoutingId(TARGET)
                .addRouteRequestHandler(Echo.class, Probe.class, String.class);
        var targetNodes = new ConcurrentHashMap<String, ZLinkInternalMeshNode>();
        var sourceNodes = new ConcurrentHashMap<String, ZLinkInternalMeshNode>();
        try (var target =
                ZLinkFrameworkRuntimeTestAccess.start(targetOptions, capturingNodes(targetNodes))) {
            var sourceOptions = new DefaultZLinkFrameworkOptions();
            sourceOptions
                    .configureLocations()
                    .setOwnerLeaseFencingMargin(java.time.Duration.ofNanos(1));
            for (String mesh : new String[] {MESH_A, MESH_B}) {
                var node =
                        sourceOptions.addRouteMesh(mesh).listen(LOOPBACK + 0).setRoutingId(SOURCE);
                node.peerConnections().connect(TARGET, targetNodes.get(mesh).advertisedEndpoint());
                if (mesh.equals(MESH_B))
                    node.addRouteRequestHandler(Echo.class, Probe.class, String.class);
            }
            try (var source =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    sourceOptions, capturingNodes(sourceNodes));
                    var callers = Executors.newVirtualThreadPerTaskExecutor()) {
                await(
                        () ->
                                source.routeMeshRuntime().snapshot(MESH_A).readyPeerCount() == 1
                                        && source.routeMeshRuntime()
                                                        .snapshot(MESH_B)
                                                        .readyPeerCount()
                                                == 1
                                        && target.routeMeshRuntime()
                                                        .snapshot(MESH_A)
                                                        .readyPeerCount()
                                                == 1
                                        && target.routeMeshRuntime()
                                                        .snapshot(MESH_B)
                                                        .readyPeerCount()
                                                == 1);
                assertEquals(
                        "warmup",
                        request(source, TARGET, "warmup")
                                .get(GUARD.toMillis(), TimeUnit.MILLISECONDS));
                assertEquals(
                        "reverse-warmup",
                        request(target, SOURCE, "reverse-warmup")
                                .get(GUARD.toMillis(), TimeUnit.MILLISECONDS));
                var entered = new CountDownLatch(1);
                var release = new CountDownLatch(1);
                var held =
                        lane(sourceNodes, MESH_A)
                                .runAsync(
                                        () -> {
                                            entered.countDown();
                                            try {
                                                release.await();
                                            } catch (InterruptedException interrupted) {
                                                Thread.currentThread().interrupt();
                                                throw new AssertionError(interrupted);
                                            }
                                            return null;
                                        })
                                .toCompletableFuture();
                var submissionStarted = new CompletableFuture<Void>();
                CompletableFuture<Void> sending = null;
                try {
                    if (!entered.await(GUARD.toMillis(), TimeUnit.MILLISECONDS))
                        throw new AssertionError("Node A did not enter its turn");
                    sending =
                            CompletableFuture.runAsync(
                                    () -> {
                                        submissionStarted.complete(null);
                                        var admitted =
                                                source.route()
                                                        .sendToNode(
                                                                MESH_A, TARGET, new Probe("load"))
                                                        .submit();
                                        admitted.toCompletableFuture().join();
                                    },
                                    callers);
                    submissionStarted.get(GUARD.toMillis(), TimeUnit.MILLISECONDS);
                    var forward =
                            CompletableFuture.supplyAsync(
                                    () -> request(source, TARGET, "forward").join(), callers);
                    var reverse =
                            CompletableFuture.supplyAsync(
                                    () -> request(target, SOURCE, "reverse").join(), callers);
                    // The guard only terminates a deadlocked test. Progress is checked
                    // while A still owns its turn, without a latency threshold.
                    CompletableFuture.allOf(forward, reverse)
                            .get(GUARD.toMillis(), TimeUnit.MILLISECONDS);
                    assertFalse(held.isDone());
                    assertFalse(sending.isDone());
                    assertEquals("forward", forward.join());
                    assertEquals("reverse", reverse.join());
                } finally {
                    release.countDown();
                    held.get(GUARD.toMillis(), TimeUnit.MILLISECONDS);
                    if (sending != null) sending.get(GUARD.toMillis(), TimeUnit.MILLISECONDS);
                }
            }
        }
    }

    private static CompletableFuture<String> request(
            ZLinkFrameworkRuntime runtime, RoutingId target, String value) {
        return runtime.route()
                .requestToNode(MESH_B, target, new Probe(value))
                .submit(String.class)
                .toCompletableFuture();
    }

    private static void await(BooleanSupplier ready) throws Exception {
        long guard = System.nanoTime() + GUARD.toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() >= guard)
                throw new AssertionError("Isolation test prerequisite did not progress");
            Thread.sleep(1);
        }
    }

    private static ZLinkStateLane lane(Map<String, ZLinkInternalMeshNode> nodes, String mesh) {
        return ((ZLinkJavaRawMeshNode) nodes.get(mesh)).sourceTransportLane();
    }

    private static ZLinkBackendAdapterProvider capturingNodes(
            Map<String, ZLinkInternalMeshNode> nodes) {
        var delegate = new ZLinkJavaBackendAdapterFactory();
        return (ZLinkBackendAdapterProvider)
                java.lang.reflect.Proxy.newProxyInstance(
                        ZLinkBackendAdapterProvider.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendAdapterProvider.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("createMeshAdapter")) {
                                var adapter =
                                        delegate.createMeshAdapter(
                                                (ZLinkBackendAdapterOptions) args[0]);
                                return (ZLinkMeshBackendAdapter)
                                        (context, name) -> {
                                            var node = adapter.createMeshNode(context, name);
                                            nodes.put(name, node);
                                            return node;
                                        };
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (java.lang.reflect.InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    public record Probe(String value) {}

    public static final class Echo implements ZLinkRouteRequestHandler<Probe, String> {
        @Override
        public CompletionStage<String> handle(Probe request, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class Sink implements ZLinkRouteSendHandler<Probe> {
        @Override
        public CompletionStage<Void> handle(Probe message, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class MessageLiteSink implements ZLinkRouteSendHandler<StringValue> {
        @Override
        public CompletionStage<Void> handle(
                StringValue message, ZLinkRouteMessageContext context) {
            MESSAGE_LITE_RECEIVED.offer(message);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class MessageLiteEcho
            implements ZLinkRouteRequestHandler<StringValue, StringValue> {
        @Override
        public CompletionStage<StringValue> handle(
                StringValue request, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }
}
