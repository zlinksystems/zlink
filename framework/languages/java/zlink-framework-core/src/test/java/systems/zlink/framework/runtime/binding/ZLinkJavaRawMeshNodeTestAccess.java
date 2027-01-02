package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.ReplyOperation;
import systems.zlink.contracts.messaging.ReplySubmitOperation;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceSpotFollow;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SpotRouteFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;

/** Test-only access to MeshNode state. */
public final class ZLinkJavaRawMeshNodeTestAccess {
    private ZLinkJavaRawMeshNodeTestAccess() {}

    /** Observes a real MeshNode's reply submission while retaining its receive poller. */
    public static final class ReplyObserver implements AutoCloseable {
        private final ZLinkJavaRawMeshNode node;
        private final RouterSocket original;
        private final RouterSocket observed;

        public ReplyObserver(ZLinkInternalMeshNode node, Runnable observer) {
            this(node, observer, null);
        }

        public static ReplyObserver rejectReady(
                ZLinkInternalMeshNode node, CompletableFuture<Void> rejected) {
            return new ReplyObserver(node, () -> {}, rejected);
        }

        private ReplyObserver(
                ZLinkInternalMeshNode node, Runnable observer, CompletableFuture<Void> rejected) {
            this.node = (ZLinkJavaRawMeshNode) node;
            original = this.node.router;
            observed =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("equals")) {
                                            return proxy == args[0];
                                        }
                                        if (method.getName().equals("reply")) {
                                            observer.run();
                                            if (rejected != null && !rejected.isDone()) {
                                                var reply =
                                                        (ReplyOperation)
                                                                PendingRelay.invoke(
                                                                        original, method, args);
                                                return rejectReadyReply(reply, rejected);
                                            }
                                        }
                                        return PendingRelay.invoke(original, method, args);
                                    });
            this.node.port.inStateLane(
                    () -> {
                        var pollers = this.node.port.receivePollers;
                        pollers.put(observed, pollers.get(original));
                        this.node.router = observed;
                        return null;
                    });
        }

        private static ReplyOperation rejectReadyReply(
                ReplyOperation reply, CompletableFuture<Void> rejected) {
            return first -> {
                if (!ZLinkServiceM6AWireCodec.parseRecord(first.dataBuffer())
                        .hasRelocationReady()) {
                    return reply.message(first);
                }
                return new ReplySubmitOperation() {
                    @Override
                    public ReplySubmitOperation message(Message part) {
                        return this;
                    }

                    @Override
                    public void submit() {
                        rejected.complete(null);
                        throw new IllegalStateException("Ready submit failed");
                    }
                };
            };
        }

        @Override
        public void close() {
            node.port.inStateLane(
                    () -> {
                        node.router = original;
                        node.port.receivePollers.remove(observed);
                        return null;
                    });
        }
    }

    /** Observe the binding reply of a real request while the destination holds its answer. */
    public static final class PendingRelay implements AutoCloseable {
        private final ZLinkJavaRawMeshNode source;
        private final RouterSocket original;
        private final RouterSocket observed;
        private final CompletableFuture<CompletableFuture<List<Message>>> pending =
                new CompletableFuture<>();

        public PendingRelay(ZLinkInternalMeshNode node, ZLinkInternalMeshNode target) {
            source = (ZLinkJavaRawMeshNode) node;
            original = source.router;
            var destination = target.routingId();
            observed =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("equals")) {
                                            return proxy == args[0];
                                        }
                                        if (method.getName().equals("request")
                                                && destination.equals(args[0])
                                                && !pending.isDone()) {
                                            var request = original.request(destination);
                                            return (RequestOperation)
                                                    first -> watch(request.message(first));
                                        }
                                        return invoke(original, method, args);
                                    });
            source.port.inStateLane(
                    () -> {
                        var pollers = source.port.receivePollers;
                        pollers.put(observed, pollers.get(original));
                        source.router = observed;
                        return null;
                    });
        }

        private RequestSubmitOperation watch(RequestSubmitOperation builder) {
            return (RequestSubmitOperation)
                    Proxy.newProxyInstance(
                            RequestSubmitOperation.class.getClassLoader(),
                            new Class<?>[] {RequestSubmitOperation.class},
                            (proxy, method, args) -> {
                                var value = invoke(builder, method, args);
                                if (value instanceof RequestSubmission submission) {
                                    pending.complete(submission.reply().toCompletableFuture());
                                }
                                if (value == builder) return proxy;
                                if (value instanceof RequestSubmitOperation next) {
                                    return watch(next);
                                }
                                return value;
                            });
        }

        static Object invoke(Object owner, Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(owner, args);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }

        public CompletionStage<CompletableFuture<List<Message>>> reply() {
            return pending;
        }

        @Override
        public void close() {
            source.port.inStateLane(
                    () -> {
                        source.router = original;
                        source.port.receivePollers.remove(observed);
                        return null;
                    });
        }
    }

    public static ZLinkServiceOperationRegistry operationRegistry(ZLinkInternalMeshNode node) {
        return ((ZLinkJavaRawMeshNode) node).operationRegistry();
    }

    public static CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>
            resolveSourceAuthority(ZLinkInternalMeshNode receiver, ZLinkInternalMeshNode sender) {
        return ((ZLinkJavaRawMeshNode) receiver)
                .resolveSourceAuthority(sender.routingId(), sender.lifecycleGeneration());
    }

    public static boolean observesPeer(ZLinkInternalMeshNode node, RoutingId target) {
        return ((ZLinkJavaRawMeshNode) node).observesPeerForTest(target);
    }

    /** What the application holds while a request is sent for it. */
    public static ZLinkServiceOperationRegistry.Operation<Object> applicationOperation() {
        return ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
    }

    public static CompletionStage<List<Message>> requestInstanceSpot(
            ZLinkInternalMeshNode node,
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        var owner = operationRegistry(node);
        var operation =
                ZLinkServiceOperationRegistry.<List<Message>>prepareRequestOperation(
                        ZLinkServiceOperationIds.next());
        return owner.submit(
                operation,
                timeout,
                () ->
                        node.requestInstanceSpot(
                                route,
                                stableType,
                                sourceSpotId,
                                metadata,
                                parts,
                                owner,
                                operation,
                                reply -> reply,
                                requestAdmission),
                Message::closeAll);
    }

    public static CompletionStage<InstanceSpotRequestSubmission>
            requestInstanceSpotUntilOperationTimeout(
                    ZLinkInternalMeshNode node,
                    ZLinkServiceM6BWireCodec.InstanceRoute route,
                    String stableType,
                    String sourceSpotId,
                    MetadataFrame metadata,
                    List<Message> parts,
                    Duration timeout) {
        var owner = operationRegistry(node);
        return owner.<List<Message>>register(timeout)
                .thenApply(
                        operation ->
                                new InstanceSpotRequestSubmission(
                                        operation,
                                        node.requestInstanceSpot(
                                                route,
                                                stableType,
                                                sourceSpotId,
                                                metadata,
                                                parts,
                                                owner,
                                                operation,
                                                reply -> reply,
                                                null)));
    }

    public record InstanceSpotRequestSubmission(
            ZLinkServiceOperationRegistry.Operation<?> operation,
            CompletionStage<List<Message>> producer) {}

    public static List<byte[]> instanceSpotFollowFrames(
            InstanceSpotFollow original, SpotRouteFence target, List<Message> parts) {
        var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
        return ZLinkRouteMeshApplicationWire.bytes(
                ZLinkRouteMeshApplicationWire.follow(
                        original,
                        target,
                        MetadataFrame.getDefaultInstance(),
                        zlink.framework.service.v1.ServiceWireV1.PayloadDescriptor.newBuilder()
                                .setPacketName(payload.packetName())
                                .setContentType(payload.contentType())
                                .build()),
                payload.payload());
    }

    public static CompletionStage<Void> sendFrames(
            ZLinkInternalMeshNode sender, SpotRouteFence target, List<byte[]> frames) {
        var node = (ZLinkJavaRawMeshNode) sender;
        return node.port.send(node.router, target.targetNodeRid(), frames);
    }

    /**
     * Completes when every message that now waits in arrival order has been admitted or refused.
     */
    public static CompletableFuture<Void> waitingIngressSettled(ZLinkInternalMeshNode node) {
        var raw = (ZLinkJavaRawMeshNode) node;
        return CompletableFuture.allOf(
                java.util.stream.Stream.concat(
                                raw.spotIngressOrder.tails().stream(),
                                raw.actorIngressOrder.tails().stream())
                        .toArray(CompletableFuture[]::new));
    }

    public static BooleanSupplier peerAdmissionSealed(ZLinkInternalMeshNode node) {
        return ((ZLinkJavaRawMeshNode) node).peerAdmissionSealed;
    }

    public static void observeInstanceSpotFollowHop(
            ZLinkInternalMeshNode node, java.util.function.IntConsumer observer) {
        ((ZLinkJavaRawMeshNode) node).instanceSpotFollowHopObserver = observer;
    }

    public static boolean enqueueRemoteInstanceSpot(
            ZLinkInternalMeshNode node,
            systems.zlink.contracts.core.RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            String contentType,
            java.util.function.Consumer<List<Message>> reply,
            java.util.function.Consumer<Throwable> failure) {
        return ((ZLinkJavaRawSpotNode) node.spotNode())
                .enqueueRemoteInstanceSpot(
                        sourceNodeRid,
                        header,
                        metadata,
                        parts,
                        contentType,
                        reply::accept,
                        failure);
    }

    public static CompletionStage<Void> activateReservedInstanceSpot(
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode node,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            String type,
            long deadline) {
        return ((ZLinkJavaRawSpotNode) ((ZLinkJavaRawMeshNode) node).spotNode())
                .instanceSpots
                .activate(
                        route.targetSpotId(),
                        type,
                        route,
                        deadline,
                        (spot, admitted) -> {
                            admitted.complete(null);
                            return CompletableFuture.completedFuture(null);
                        })
                .thenApply(ignored -> null);
    }

    public static void delayLocalInstanceReply(
            ZLinkInternalMeshNode node, java.util.function.Supplier<CompletionStage<Void>> delay) {
        ((ZLinkJavaRawMeshNode) node).localInstanceReplyDelayForTest = delay;
    }
}
