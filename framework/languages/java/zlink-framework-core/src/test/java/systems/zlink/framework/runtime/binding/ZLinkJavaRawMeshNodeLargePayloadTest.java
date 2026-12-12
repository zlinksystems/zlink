package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration.RouterSocketConfig;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

final class ZLinkJavaRawMeshNodeLargePayloadTest {
    @Test
    void oneMebibyteRequestCrossesTheTcpRouteMesh() throws Exception {
        RoutingId sourceRid = RoutingId.from("large-payload-source");
        RoutingId targetRid = RoutingId.from("large-payload-target");
        byte[] payloadBytes = new byte[1024 * 1024];
        Arrays.fill(payloadBytes, (byte) 'x');

        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://large-payload-source-" + System.nanoTime());
            var socketConfig = new RouterSocketConfig();
            socketConfig.setSendHighWaterMark(4_096_000L);
            socketConfig.setReceiveHighWaterMark(4_096_000L);
            source.setRouterSocketConfig(socketConfig);
            target.setRoutingId(targetRid);
            target.setBind("tcp://127.0.0.1:0");
            target.setRouterSocketConfig(socketConfig);
            source.start();
            target.start();
            String endpoint = target.status().localEndpoint();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            target.startDispatch(
                    record -> {
                        try (record;
                                Message packet = Message.from("reply");
                                Message payload =
                                        Message.from(record.parts().get(1).toByteArray())) {
                            assertEquals(RecordKind.NODE_REQUEST, record.receive().kind());
                            record.reply(List.of(packet, payload));
                        }
                    });

            CompletableFuture<ZLinkBackendReceived> completed = new CompletableFuture<>();
            try (Message packet = Message.from("request");
                    Message payload = Message.from(payloadBytes)) {
                completed =
                        source.spotNode()
                                .requestToNode(
                                        targetRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(5),
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture();
            }

            try (ZLinkBackendReceived reply = completed.get(10, TimeUnit.SECONDS)) {
                assertEquals(ZLinkBackendRequestResult.OK, reply.result());
                assertEquals("reply", reply.parts().getFirst().toUtf8String());
                assertArrayEquals(payloadBytes, reply.parts().get(1).toByteArray());
            }
        }
    }

    // Production wires the host Application Job Queue onto every mesh node
    // (ZLinkMeshNodeRuntime.start); the raw node's application dispatch no-ops
    // without it. Mirror that wiring for the direct-node test.
    private static ZLinkJavaRawMeshNode meshNode(Context context) {
        ZLinkJavaRawMeshNode node = new ZLinkJavaRawMeshNode(context, "mesh");
        node.setApplicationJobQueue(
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.empty(),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null)));
        return node;
    }

    private static void awaitAdmitted(ZLinkJavaRawMeshNode node) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (node.peers().stream().anyMatch(peer -> peer.state() == MeshPeerState.ADMITTED)) {
                return;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("RouteMesh peer did not become admitted");
    }
}
