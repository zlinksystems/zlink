package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

/** Exercises the existing Ready owner ingress with the fixture's wire intent. */
public final class ZLinkJavaReadyRouteTestAccess {
    private ZLinkJavaReadyRouteTestAccess() {}

    public static CompletionStage<Void> sendReady(
            ZLinkInternalMeshNode source,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            long sourceGeneration,
            boolean intent,
            List<Message> parts) {
        var raw = (ZLinkJavaRawMeshNode) source;
        var port = raw.port;
        var router = (RouterSocket) raw.router;
        var header =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        route,
                        intent,
                        sourceGeneration,
                        source.routingId(),
                        null,
                        false,
                        0,
                        0,
                        null);
        return port.send(
                router,
                route.targetNodeRid(),
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.instance(
                                header, MetadataFrame.getDefaultInstance()),
                        parts));
    }

    public static CompletableFuture<Throwable> rejectReadyRequest(
            ZLinkInternalMeshNode node,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            boolean intent,
            AtomicInteger terminalCount) {
        return rejectReadyRequest(node, route, intent, List.of(), terminalCount);
    }

    /** Sends a Ready request with its encoded route parts; the result is its first terminal. */
    public static CompletableFuture<Throwable> rejectReadyRequest(
            ZLinkInternalMeshNode node,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            boolean intent,
            List<Message> parts,
            AtomicInteger terminalCount) {
        CompletableFuture<Throwable> terminal = new CompletableFuture<>();
        var header =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        route,
                        intent,
                        route.targetNodeGeneration(),
                        node.routingId(),
                        null,
                        true,
                        1,
                        2,
                        3L);
        var record =
                ZLinkServiceM6AWireCodec.parseHead(
                        ByteBuffer.wrap(
                                ZLinkRouteMeshApplicationWire.instance(
                                                header, MetadataFrame.getDefaultInstance())
                                        .toByteArray()));
        ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
        header = ZLinkRouteMeshApplicationWire.instance(record.getInstanceSpot());
        boolean accepted =
                ((ZLinkJavaRawSpotNode) node.spotNode())
                        .enqueueRemoteInstanceSpot(
                                node.routingId(),
                                header,
                                MetadataFrame.getDefaultInstance(),
                                parts,
                                null,
                                replyParts -> {
                                    terminalCount.incrementAndGet();
                                    replyParts.forEach(
                                            systems.zlink.contracts.messaging.Message::close);
                                    terminal.complete(
                                            new AssertionError(
                                                    "stale Ready ingress reached reply"));
                                },
                                failure -> {
                                    terminalCount.incrementAndGet();
                                    terminal.complete(failure);
                                });
        if (!accepted)
            terminal.complete(new AssertionError("stale Ready ingress was not classified"));
        return terminal;
    }

    public static boolean hasInstanceAuthority(
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode node,
            String spotId) {
        return ((ZLinkJavaRawSpotNode) node).instanceAuthorities.containsKey(spotId);
    }
}
