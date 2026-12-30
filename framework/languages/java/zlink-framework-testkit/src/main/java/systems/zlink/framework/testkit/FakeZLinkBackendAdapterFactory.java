package systems.zlink.framework.testkit;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendObject;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotNodeMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.binding.spot.ActorTransferPrepare;
import systems.zlink.framework.runtime.internal.binding.spot.ActorTransferPrepareResult;
import systems.zlink.framework.runtime.internal.binding.spot.ActorTransferToken;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.OwnerKind;
import systems.zlink.framework.runtime.internal.binding.spot.PrepareActorTransferResult;
import systems.zlink.framework.runtime.internal.binding.spot.ReadyRecord;
import systems.zlink.framework.runtime.internal.binding.spot.ReceiveRecord;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testkit.internal.ActorTransferTokenFixture;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

public final class FakeZLinkBackendAdapterFactory implements ZLinkBackendAdapterProvider {
    private final List<String> calls = Collections.synchronizedList(new ArrayList<>());
    private final List<FakeStreamSocket> streams = new ArrayList<>();
    private final List<FakeSpot> spots = new ArrayList<>();
    private final List<FakeRouterSocket> routers = new ArrayList<>();
    private final List<FakeMeshNode> meshNodes = new ArrayList<>();
    private final Map<String, ZLinkBackendActorRef> actors = new ConcurrentHashMap<>();
    private Message nextActorJoinReply;
    private List<Message> nextSpotRequestReplyParts;
    private volatile Consumer<String> spotReplyObserver = ignored -> {};
    private volatile MetadataFrame lastApplicationMetadata = MetadataFrame.getDefaultInstance();

    private record FakeActorJoinReply(int resultCode, List<Message> parts) {}

    public List<String> calls() {
        synchronized (calls) {
            return List.copyOf(calls);
        }
    }

    /**
     * Returns the protobuf-serialized MetadataFrame captured from the most recent application call
     * that carries metadata. An empty frame serializes as an empty byte array.
     */
    public byte[] lastApplicationMetadata() {
        return lastApplicationMetadata.toByteArray();
    }

    private void captureApplicationMetadata(MetadataFrame metadata) {
        lastApplicationMetadata = metadata;
    }

    public void nextActorJoinReply(Message reply) {
        if (nextActorJoinReply != null) {
            nextActorJoinReply.close();
        }
        nextActorJoinReply = Message.from(reply);
    }

    public void nextSpotRequestReplyParts(List<Message> parts) {
        if (nextSpotRequestReplyParts != null) {
            nextSpotRequestReplyParts.forEach(Message::close);
        }
        nextSpotRequestReplyParts = parts.stream().map(Message::from).toList();
    }

    public void onSpotReply(Consumer<String> observer) {
        spotReplyObserver = observer == null ? ignored -> {} : observer;
    }

    private static Message jsonStringMessage(String value) {
        return Message.from(("\"" + value + "\"").getBytes(StandardCharsets.UTF_8));
    }

    public void dispatchStreamPacket(String packetName, String payload) {
        if (streams.isEmpty()) {
            throw new IllegalStateException("no fake stream socket is available");
        }
        streams.get(0)
                .dispatchPacket(
                        RoutingId.from("fake-session"),
                        Message.from(encodeStreamHeader(1, 0, packetName, Optional.empty())),
                        jsonStringMessage(payload));
    }

    public void dispatchStreamPacket(String packetName, Message payload, ZLinkStreamCodec codec) {
        if (streams.isEmpty()) {
            throw new IllegalStateException("no fake stream socket is available");
        }
        streams.get(0)
                .dispatchPacket(
                        RoutingId.from("fake-session"),
                        Message.from(
                                encodeStreamHeader(1, codec.value(), packetName, Optional.empty())),
                        payload);
    }

    public void dispatchStreamRequest(String packetName, String payload, long requestSeq) {
        dispatchStreamRequest(packetName, jsonStringMessage(payload), requestSeq, 0);
    }

    public void dispatchStreamRequest(
            String packetName, Message payload, long requestSeq, int flags) {
        if (streams.isEmpty()) {
            throw new IllegalStateException("no fake stream socket is available");
        }
        streams.get(0)
                .dispatchPacket(
                        RoutingId.from("fake-session"),
                        Message.from(
                                encodeStreamHeader(
                                        2, 0, packetName, Optional.of(requestSeq), flags)),
                        payload);
    }

    public void dispatchStreamControl(String packetName) {
        if (streams.isEmpty()) {
            throw new IllegalStateException("no fake stream socket is available");
        }
        streams.get(0)
                .dispatchPacket(
                        RoutingId.from("fake-session"),
                        Message.from(
                                encodeStreamHeader(
                                        ZLinkStreamMessageKind.CONTROL.value(),
                                        ZLinkStreamCodec.RAW.value(),
                                        packetName,
                                        Optional.empty())),
                        Message.from(new byte[0]));
    }

    public void dispatchStreamTransportError(int nativeCode, String message) {
        if (streams.isEmpty()) {
            throw new IllegalStateException("no fake stream socket is available");
        }
        streams.get(0).dispatchTransportError(RoutingId.from("fake-session"), nativeCode, message);
    }

    public void dispatchEntrySpotActorJoinReadable(String actorId) {
        dispatchEntrySpotActorJoinReadable(actorId, null, "join");
    }

    public void dispatchEntrySpotActorJoinReadable(
            String actorId, String packetName, String payload) {
        FakeSpot entrySpot =
                spots.stream()
                        .filter(spot -> "entrySpot".equals(spot.name()))
                        .findFirst()
                        .orElseThrow(
                                () -> new IllegalStateException("no fake entry spot is available"));
        entrySpot.enqueueActorJoin(actorId, packetName, payload);
        entrySpot.dispatchActorJoinReadable();
    }

    public void dispatchEntrySpotActorMessage(String actorId, String packetName, String payload) {
        FakeSpot entrySpot =
                spots.stream()
                        .filter(spot -> "entrySpot".equals(spot.name()))
                        .findFirst()
                        .orElseThrow(
                                () -> new IllegalStateException("no fake entry spot is available"));
        entrySpot.dispatchActorMessage(actorId, packetName, payload, Optional.empty());
    }

    public void dispatchEntrySpotActorRequest(
            String actorId, String packetName, String payload, long requestSeq) {
        FakeSpot entrySpot =
                spots.stream()
                        .filter(spot -> "entrySpot".equals(spot.name()))
                        .findFirst()
                        .orElseThrow(
                                () -> new IllegalStateException("no fake entry spot is available"));
        entrySpot.dispatchActorMessage(actorId, packetName, payload, Optional.of(requestSeq));
    }

    public void dispatchEntrySpotActorStreamRequest(
            String actorId, String packetName, String payload, long requestSeq) {
        FakeSpot entrySpot =
                spots.stream()
                        .filter(spot -> "entrySpot".equals(spot.name()))
                        .findFirst()
                        .orElseThrow(
                                () -> new IllegalStateException("no fake entry spot is available"));
        entrySpot.dispatchActorMessage(
                actorId,
                encodeStreamHeader(2, 0, packetName, Optional.of(requestSeq)),
                payload,
                Optional.empty());
    }

    public void dispatchSpotRoute(String packetName, String payload) {
        dispatchSpotRoute(packetName, payload, new byte[0]);
    }

    /**
     * @param metadata protobuf-serialized MetadataFrame bytes, or an empty array or null for absent
     *     application metadata
     */
    public void dispatchSpotRoute(String packetName, String payload, byte[] metadata) {
        FakeSpot spot = firstUserSpot();
        spot.enqueueRoute(packetName, payload, Optional.empty(), parseMetadata(metadata));
        spot.dispatchRouteReadable();
    }

    public void dispatchSpotRequest(String packetName, String payload, long requestSeq) {
        dispatchSpotRequest(packetName, payload, requestSeq, new byte[0]);
    }

    /**
     * @param metadata protobuf-serialized MetadataFrame bytes, or an empty array or null for absent
     *     application metadata
     */
    public void dispatchSpotRequest(
            String packetName, String payload, long requestSeq, byte[] metadata) {
        FakeSpot spot = firstUserSpot();
        spot.enqueueRoute(packetName, payload, Optional.of(requestSeq), parseMetadata(metadata));
        spot.dispatchRouteReadable();
    }

    public void dispatchEntrySpotRequest(String packetName, String payload, long requestSeq) {
        FakeSpot spot = entrySpot();
        spot.enqueueRoute(packetName, payload, Optional.of(requestSeq));
        spot.dispatchRouteReadable();
    }

    public void dispatchRouteMeshSpotRequest(
            RoutingId sourceRid, String targetSpotId, List<Message> spotParts, long requestSeq) {
        if (routers.isEmpty()) {
            throw new IllegalStateException("no fake route socket is available");
        }
        routers.get(0).enqueueReceived(sourceRid, Optional.of(requestSeq), copyMessages(spotParts));
    }

    public void dispatchSpotSubscription(String topic, String packetName, String payload) {
        dispatchSpotSubscription(topic, packetName, payload, new byte[0]);
    }

    /**
     * @param metadata protobuf-serialized MetadataFrame bytes, or an empty array or null for absent
     *     application metadata
     */
    public void dispatchSpotSubscription(
            String topic, String packetName, String payload, byte[] metadata) {
        FakeSpot spot = firstUserSpot();
        spot.enqueueSubscription(topic, packetName, payload, parseMetadata(metadata));
        spot.dispatchSubscribeReadable();
    }

    private static MetadataFrame parseMetadata(byte[] metadata) {
        if (metadata == null || metadata.length == 0) return MetadataFrame.getDefaultInstance();
        try {
            return MetadataFrame.parseFrom(metadata);
        } catch (java.io.IOException malformed) {
            throw new IllegalArgumentException("invalid application metadata", malformed);
        }
    }

    public void dispatchMeshNodeSend(String packetName, String jsonPayload) {
        dispatchMeshSend(RecordKind.NODE_SEND, null, packetName, jsonPayload);
    }

    public void dispatchMeshChannelSend(String channelName, String packetName, String jsonPayload) {
        dispatchMeshSend(RecordKind.CHANNEL_SEND, channelName, packetName, jsonPayload);
    }

    private void dispatchMeshSend(
            RecordKind kind, String channelName, String packetName, String jsonPayload) {
        if (meshNodes.isEmpty()) {
            throw new IllegalStateException("no fake MeshNode is available");
        }
        meshNodes
                .get(0)
                .dispatch(
                        new ZLinkMeshDispatchRecord(
                                new ReadyRecord(OwnerKind.NODE, 1, null, null),
                                new ReceiveRecord(
                                        kind,
                                        1,
                                        RoutingId.from("fake-mesh-source"),
                                        null,
                                        null,
                                        null,
                                        null,
                                        null,
                                        channelName,
                                        null,
                                        0,
                                        0,
                                        0,
                                        2),
                                List.of(
                                        ZLinkChannelEnvelope.encodeHeader(
                                                new ZLinkChannelEnvelope.Header(
                                                        ZLinkChannelEnvelope.KIND_COMMAND,
                                                        channelName,
                                                        packetName,
                                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        null,
                                                        Map.of(),
                                                        null,
                                                        null)),
                                        Message.from(
                                                jsonPayload.getBytes(StandardCharsets.UTF_8)))));
    }

    public void dispatchSpotActorJoinReadable(String actorId, String packetName, String payload) {
        FakeSpot spot = firstUserSpot();
        spot.enqueueActorJoin(actorId, packetName, payload);
        spot.dispatchActorJoinReadable();
    }

    public void dispatchSpotActorStreamRequest(
            String actorId, String packetName, String payload, long requestSeq) {
        FakeSpot spot = firstUserSpot();
        spot.dispatchActorMessage(
                actorId,
                encodeStreamHeader(2, 0, packetName, Optional.of(requestSeq)),
                payload,
                Optional.empty());
    }

    public List<String> spotReplies() {
        return spots.stream().flatMap(spot -> spot.replies().stream()).toList();
    }

    private FakeSpot firstUserSpot() {
        return spots.stream()
                .filter(spot -> spot.name().startsWith("spot."))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("no fake user spot is available"));
    }

    private FakeSpot entrySpot() {
        return spots.stream()
                .filter(spot -> "entrySpot".equals(spot.name()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("no fake entry spot is available"));
    }

    @Override
    public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
        calls.add("factory.channel");
        return new FakeChannelBackendAdapter(calls, routers, this);
    }

    @Override
    public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
        calls.add("factory.spot");
        return new FakeSpotBackendAdapter(calls, spots, this);
    }

    @Override
    public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
        calls.add("factory.mesh");
        return (context, meshName) -> {
            FakeMeshNode node = new FakeMeshNode(calls, meshName, spots, this);
            meshNodes.add(node);
            return node;
        };
    }

    @Override
    public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
        calls.add("factory.stream");
        return new FakeStreamBackendAdapter(calls, streams);
    }

    private static byte[] encodeStreamHeader(
            int kind, int codec, String packetName, Optional<Long> requestSeq) {
        return encodeStreamHeader(kind, codec, packetName, requestSeq, 0);
    }

    private static byte[] encodeStreamHeader(
            int kind,
            int codec,
            String packetName,
            Optional<Long> requestSeq,
            int additionalFlags) {
        EnumSet<ZLinkStreamHeaderFlag> flags = EnumSet.noneOf(ZLinkStreamHeaderFlag.class);
        if ((additionalFlags & ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED.value()) != 0) {
            flags.add(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED);
        }
        int supportedFlags = ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED.value();
        if ((additionalFlags & ~supportedFlags) != 0) {
            throw new IllegalArgumentException(
                    "fake STREAM dispatch does not have values for flags: " + additionalFlags);
        }
        return ZLinkStreamHeaderCodec.encode(
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.fromValue(kind),
                        ZLinkStreamCodec.fromValue(codec),
                        flags,
                        requestSeq,
                        packetName,
                        Map.of()));
    }

    @Override
    public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
            ZLinkBackendAdapterOptions options) {
        calls.add("factory.monitoring");
        return new FakeMonitoringBackendAdapter(calls);
    }

    private abstract static class FakeBackendObject implements ZLinkBackendObject {
        private final List<String> calls;
        private final String name;

        FakeBackendObject(List<String> calls, String name) {
            this.calls = calls;
            this.name = name;
            calls.add("create." + name);
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void close() {
            calls.add("close." + name);
        }

        void record(String call) {
            calls.add(name + "." + call);
        }

        List<String> calls() {
            return calls;
        }
    }

    private static final class FakeChannelBackendAdapter implements ZLinkChannelBackendAdapter {
        private final List<String> calls;
        private final List<FakeRouterSocket> routers;

        FakeChannelBackendAdapter(
                List<String> calls,
                List<FakeRouterSocket> routers,
                FakeZLinkBackendAdapterFactory owner) {
            this.calls = calls;
            this.routers = routers;
        }

        @Override
        public ZLinkBackendContext createContext() {
            return new FakeContext(calls);
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            return new FakeDealerSocket(calls, "dealer");
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            FakeRouterSocket router = new FakeRouterSocket(calls, "router");
            routers.add(router);
            return router;
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            calls.add("create.publisher.sendTimeout." + sendTimeout);
            return new FakePublisherSocket(calls, "publisher");
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            return new FakeSubscriberSocket(calls, "subscriber");
        }
    }

    private static final class FakeSpotBackendAdapter implements ZLinkSpotBackendAdapter {
        private final List<String> calls;
        private final List<FakeSpot> spots;
        private final FakeZLinkBackendAdapterFactory owner;

        FakeSpotBackendAdapter(
                List<String> calls, List<FakeSpot> spots, FakeZLinkBackendAdapterFactory owner) {
            this.calls = calls;
            this.spots = spots;
            this.owner = owner;
        }

        @Override
        public ZLinkInternalSpotNode createSpotNode(
                ZLinkBackendContext context, ZLinkBackendSpotNodeMode mode) {
            return new FakeSpotNode(calls, spots, owner);
        }
    }

    private static final class FakeStreamBackendAdapter implements ZLinkStreamBackendAdapter {
        private final List<String> calls;
        private final List<FakeStreamSocket> streams;

        FakeStreamBackendAdapter(List<String> calls, List<FakeStreamSocket> streams) {
            this.calls = calls;
            this.streams = streams;
        }

        @Override
        public ZLinkBackendStreamSocket createStreamSocket(
                ZLinkBackendContext context, ZLinkInternalMeshNode meshNode) {
            FakeStreamSocket stream = new FakeStreamSocket(calls);
            streams.add(stream);
            return stream;
        }
    }

    private static final class FakeMonitoringBackendAdapter
            implements ZLinkMonitoringBackendAdapter {
        private final List<String> calls;

        FakeMonitoringBackendAdapter(List<String> calls) {
            this.calls = calls;
        }

        @Override
        public ZLinkBackendSocketMonitor openSocketMonitor(ZLinkBackendSocket socket) {
            calls.add("monitoring.open." + socket.name());
            return new FakeSocketMonitor(calls);
        }
    }

    private static final class FakeContext extends FakeBackendObject
            implements ZLinkBackendContext {
        FakeContext(List<String> calls) {
            super(calls, "context");
        }

        @Override
        public void shutdown() {
            record("shutdown");
        }
    }

    private static final class FakeMeshNode extends FakeBackendObject
            implements ZLinkInternalMeshNode {
        @Override
        public java.util.concurrent.CompletionStage<
                        java.util.List<systems.zlink.contracts.messaging.Message>>
                requestInstanceSpot(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                                        .InstanceRoute
                                route,
                        String stableType,
                        String sourceSpotId,
                        MetadataFrame metadata,
                        java.util.List<systems.zlink.contracts.messaging.Message> parts,
                        ZLinkServiceOperationRegistry operationOwner,
                        ZLinkServiceOperationRegistry.Operation<?> operation,
                        java.util.function.Function<List<Message>, ?> replyDecoder,
                        CompletableFuture<Void> requestAdmission) {
            return requestReply(
                    CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "Remote Instance Spot request is unavailable")),
                    requestAdmission);
        }

        @Override
        public String advertisedEndpoint() {
            return status().localEndpoint();
        }

        private final String meshName;
        private RoutingId routingId = RoutingId.from("fake-mesh-node");
        private String endpoint = "";
        private MeshNodeState state = MeshNodeState.CREATED;
        private Consumer<ZLinkMeshDispatchRecord> receiver = ZLinkMeshDispatchRecord::close;
        private final List<Long> connectionIntents = new ArrayList<>();
        private final ZLinkInternalSpotNode spotNode;

        FakeMeshNode(
                List<String> calls,
                String name,
                List<FakeSpot> spots,
                FakeZLinkBackendAdapterFactory owner) {
            super(calls, "mesh." + name);
            meshName = name;
            spotNode = new FakeSpotNode(calls, spots, owner);
        }

        @Override
        public String name() {
            return meshName;
        }

        @Override
        public void setBind(String value) {
            endpoint = value;
            record("bind." + value);
        }

        @Override
        public void addChannel(String channelName) {
            record("channel." + channelName);
        }

        @Override
        public void setChannelWeight(String channelName, int weight) {
            record("weight." + channelName + "." + weight);
        }

        @Override
        public void setRoutingId(RoutingId value) {
            routingId = value;
        }

        @Override
        public void start() {
            state = MeshNodeState.STARTED;
            record("start");
        }

        @Override
        public long connectPeer(String endpoint) {
            return addConnection(endpoint);
        }

        @Override
        public long connectPeer(String endpoint, RoutingId expectedRoutingId) {
            return addConnection(endpoint);
        }

        @Override
        public MeshNodeStatus status() {
            return new MeshNodeStatus(
                    state,
                    routingId,
                    meshName,
                    endpoint,
                    1,
                    1,
                    0,
                    connectionIntents.size(),
                    connectionIntents.size(),
                    0,
                    0,
                    0,
                    0,
                    0,
                    System.currentTimeMillis());
        }

        @Override
        public RouteMeshTopology readRouteMeshTopology(
                List<ZLinkMeshPeerSnapshot> previousPeers, List<String> channelNames) {
            var topology = new RouteMeshTopology.Builder(previousPeers, channelNames.size());
            return topology.finish(status().state());
        }

        @Override
        public List<MeshPeerEntry> peers() {
            return List.of();
        }

        @Override
        public List<Long> connectionIntentIds() {
            return List.copyOf(connectionIntents);
        }

        @Override
        public void startDispatch(Consumer<ZLinkMeshDispatchRecord> value) {
            receiver = value;
            record("dispatch");
        }

        @Override
        public ZLinkInternalSpotNode spotNode() {
            return spotNode;
        }

        void dispatch(ZLinkMeshDispatchRecord record) {
            receiver.accept(record);
        }

        private long addConnection(String endpoint) {
            long id = connectionIntents.size() + 1L;
            connectionIntents.add(id);
            record("connect." + endpoint);
            return id;
        }
    }

    private abstract static class FakeSocket extends FakeBackendObject
            implements ZLinkBackendSocket {
        private String boundEndpoint;

        FakeSocket(List<String> calls, String name) {
            super(calls, name);
        }

        @Override
        public void bind(String endpoint) {
            boundEndpoint = endpoint;
            record("bind." + endpoint);
        }

        public String lastEndpoint() {
            return boundEndpoint;
        }
    }

    private abstract static class FakeConnectableSocket extends FakeSocket {
        FakeConnectableSocket(List<String> calls, String name) {
            super(calls, name);
        }

        public void connect(String endpoint) {
            record("connect." + endpoint);
        }

        public void disconnect(String endpoint) {
            record("disconnect." + endpoint);
        }
    }

    private static final class FakeDealerSocket extends FakeConnectableSocket
            implements ZLinkBackendDealerSocket {
        private final java.util.concurrent.CountDownLatch pollerStopped =
                new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.atomic.AtomicBoolean monitorClosed =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        private volatile ZLinkBackendSocketMonitor monitor;

        FakeDealerSocket(List<String> calls, String name) {
            super(calls, name);
        }

        @Override
        public void setChannelName(String channelName) {
            record("setChannelName." + channelName);
        }

        @Override
        public void enableClientServerPoller(ZLinkMonitoringBackendAdapter monitoringBackend) {
            if (monitoringBackend != null && monitor == null) {
                monitor = monitoringBackend.openSocketMonitor(this);
            }
        }

        @Override
        public int waitForClientServerEvents(Duration timeout) {
            ZLinkBackendSocketMonitor current = monitor;
            if (current != null) {
                boolean readable = current.waitForReadable(Duration.ofMillis(-1));
                return readable ? EVENT_MONITOR_READY : EVENT_OWNER_WAKE;
            }
            try {
                if (pollerStopped.await(Math.max(1L, timeout.toMillis()), TimeUnit.MILLISECONDS)) {
                    return EVENT_OWNER_WAKE;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }

        @Override
        public void signalClientServerPoller() {
            closeMonitorOnce();
            pollerStopped.countDown();
        }

        @Override
        public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
            ZLinkBackendSocketMonitor current = monitor;
            return current == null ? null : current.recvDontWait();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            record("send." + firstPart(parts));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
            record("request." + firstPart(List.of(record)));
            Message reply = jsonStringMessage("reply");
            CompletionStage<Void> admitted = CompletableFuture.completedFuture(null);
            CompletionStage<List<Message>> replyStage =
                    CompletableFuture.completedFuture(List.of(reply));
            return new RequestSubmission() {
                @Override
                public SubmitResult result() {
                    return SubmitResult.OK;
                }

                @Override
                public CompletionStage<Void> admitted() {
                    return admitted;
                }

                @Override
                public CompletionStage<List<Message>> reply() {
                    return replyStage;
                }
            };
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts, Duration timeout, CompletableFuture<Void> requestAdmission) {
            record("request." + firstPart(parts));
            Message reply = jsonStringMessage("reply");
            try {
                return requestReply(
                        CompletableFuture.completedFuture(
                                new ZLinkBackendReceived(
                                        Optional.empty(),
                                        Optional.empty(),
                                        Optional.empty(),
                                        List.of(Message.from(reply)))),
                        requestAdmission);
            } finally {
                reply.close();
            }
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public void close() {
            closeMonitorOnce();
            super.close();
            pollerStopped.countDown();
        }

        private void closeMonitorOnce() {
            ZLinkBackendSocketMonitor current = monitor;
            if (current != null && monitorClosed.compareAndSet(false, true)) {
                current.close();
            }
        }
    }

    private static final class FakeRouterSocket extends FakeConnectableSocket
            implements ZLinkBackendRouterSocket {
        private final Semaphore readable = new Semaphore(0);
        private final Object pollerLock = new Object();
        private final Map<RoutingId, DealerSocket> dealers = new HashMap<>();
        private long nextDealerSlot = 1L;
        private Context nativeContext;
        private RouterSocket nativeRouter;
        private Poller dealerPoller;
        private PollEvents dealerEvents;
        private Thread dealerPump;
        private volatile boolean closed;
        private String inprocEndpoint;
        private long maxMessageSize;
        private int peerWeight = 100;
        private Duration sendTimeout = Duration.ofSeconds(1);

        FakeRouterSocket(List<String> calls, String name) {
            super(calls, name);
        }

        @Override
        public void setReceiveFlowState(systems.zlink.contracts.sockets.ReceiveFlowState state) {}

        synchronized void enqueueReceived(
                RoutingId sourceRid, Optional<Long> requestSeq, List<Message> parts) {
            try {
                DealerSocket dealer = ensureDealer(sourceRid);
                if (parts.isEmpty()) {
                    return;
                }
                if (requestSeq.isPresent()) {
                    var req = dealer.request().message(parts.getFirst());
                    for (int i = 1; i < parts.size(); i++) {
                        req.message(parts.get(i));
                    }
                    var submission = req.timeout(Duration.ofSeconds(5)).submit();
                    submission
                            .reply()
                            .whenComplete(
                                    (replyParts, error) -> {
                                        if (replyParts == null) {
                                            return;
                                        }
                                        try {
                                            String summary =
                                                    "reply."
                                                            + sourceRid
                                                            + "."
                                                            + (replyParts.isEmpty()
                                                                    ? ""
                                                                    : firstPart(replyParts));
                                            synchronized (calls()) {
                                                record(summary);
                                            }
                                        } finally {
                                            Message.closeAll(replyParts);
                                        }
                                    });
                } else {
                    var send = dealer.send().message(parts.getFirst());
                    for (int i = 1; i < parts.size(); i++) {
                        send.message(parts.get(i));
                    }
                    send.submit();
                }
                readable.release();
            } finally {
                Message.closeAll(parts);
            }
        }

        private DealerSocket ensureDealer(RoutingId sourceRid) {
            if (nativeContext == null) {
                nativeContext = Zlink.createContext();
                nativeRouter = nativeContext.createRouterSocket();
                nativeRouter.options().recvTimeout(Duration.ofSeconds(1));
                inprocEndpoint =
                        "inproc://fake-router-" + System.nanoTime() + "-" + UUID.randomUUID();
                nativeRouter.bind(inprocEndpoint);
                dealerPoller = Zlink.createPoller();
                dealerEvents = new PollEvents(8);
                closed = false;
                Thread pump = new Thread(this::pumpDealerCompletions, "fake-router-dealer-pump");
                pump.setDaemon(true);
                dealerPump = pump;
                pump.start();
            }
            return dealers.computeIfAbsent(
                    sourceRid,
                    rid -> {
                        DealerSocket dealer = nativeContext.createDealerSocket();
                        dealer.setRoutingId(rid);
                        dealer.connect(inprocEndpoint);
                        synchronized (pollerLock) {
                            dealerPoller.add(
                                    dealer,
                                    nextDealerSlot++,
                                    PollEventFlags.POLLIN,
                                    PollEventFlags.POLLOUT,
                                    PollEventFlags.POLLCOMPLETION);
                        }
                        return dealer;
                    });
        }

        private void pumpDealerCompletions() {
            while (!closed) {
                try {
                    synchronized (pollerLock) {
                        if (closed || dealerPoller == null) {
                            return;
                        }
                        dealerPoller.wait(dealerEvents, Duration.ofMillis(10));
                    }
                } catch (RuntimeException ignored) {
                    if (closed) {
                        return;
                    }
                }
            }
        }

        @Override
        public void setChannelName(String channelName) {
            record("setChannelName." + channelName);
        }

        @Override
        public void setRoutingId(RoutingId routingId) {
            record("setRoutingId");
        }

        @Override
        public void setConnectRoutingId(RoutingId routingId) {
            record("setConnectRoutingId");
        }

        @Override
        public void setProbe(boolean enabled) {
            record("setProbe." + enabled);
        }

        @Override
        public long maxMessageSize() {
            return maxMessageSize;
        }

        @Override
        public void setMaxMessageSize(long value) {
            maxMessageSize = value;
            record("setMaxMessageSize." + value);
        }

        @Override
        public int peerWeight() {
            return peerWeight;
        }

        @Override
        public void setPeerWeight(int weight) {
            peerWeight = weight;
            record("setPeerWeight." + weight);
        }

        @Override
        public Duration sendTimeout() {
            return sendTimeout;
        }

        @Override
        public void setSendTimeout(Duration timeout) {
            sendTimeout = timeout;
            record("setSendTimeout." + timeout.toMillis());
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            try {
                return readable.tryAcquire(timeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            RouterSocket router;
            synchronized (this) {
                router = nativeRouter;
            }
            if (router == null) {
                return false;
            }
            try {
                return router.recv(
                        target,
                        mode == ZLinkBackendRecvMode.DONT_WAIT
                                ? RecvFlags.DONT_WAIT
                                : RecvFlags.NONE);
            } catch (ZlinkRecvException ex) {
                if (ex.getResult() == RecvResult.NO_DATA) {
                    return false;
                }
                throw ex;
            }
        }

        @Override
        public void close() {
            Thread pump;
            synchronized (this) {
                closed = true;
                pump = dealerPump;
                dealerPump = null;
            }
            if (pump != null) {
                pump.interrupt();
                try {
                    pump.join(TimeUnit.SECONDS.toMillis(2));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            synchronized (this) {
                synchronized (pollerLock) {
                    if (dealerPoller != null) {
                        dealerPoller.close();
                        dealerPoller = null;
                        dealerEvents = null;
                    }
                }
                for (DealerSocket dealer : dealers.values()) {
                    dealer.close();
                }
                dealers.clear();
                if (nativeRouter != null) {
                    nativeRouter.close();
                    nativeRouter = null;
                }
                if (nativeContext != null) {
                    nativeContext.close();
                    nativeContext = null;
                }
                super.close();
            }
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            record("send." + routingId + "." + firstPart(parts));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            record("request." + routingId + "." + firstPart(parts));
            Message reply = jsonStringMessage("reply");
            try {
                return requestReply(
                        CompletableFuture.completedFuture(
                                new ZLinkBackendReceived(
                                        Optional.empty(),
                                        Optional.empty(),
                                        Optional.empty(),
                                        List.of(Message.from(reply)))),
                        requestAdmission);
            } finally {
                reply.close();
            }
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {
            record("reply");
        }
    }

    private static final class FakePublisherSocket extends FakeSocket
            implements ZLinkBackendPublisherSocket {
        FakePublisherSocket(List<String> calls, String name) {
            super(calls, name);
        }

        @Override
        public void setChannelName(String channelName) {
            record("setChannelName." + channelName);
        }

        @Override
        public void setRoutingId(RoutingId routingId) {
            record("setRoutingId");
        }

        @Override
        public void setNoDrop(boolean noDrop) {
            record("setNoDrop." + noDrop);
        }

        @Override
        public boolean publish(String topic, List<Message> parts, SendFlags flags) {
            record("publish." + topic + "." + firstPart(parts));
            return true;
        }
    }

    private static final class FakeSubscriberSocket extends FakeConnectableSocket
            implements ZLinkBackendSubscriberSocket {
        private final Semaphore readable = new Semaphore(0);

        FakeSubscriberSocket(List<String> calls, String name) {
            super(calls, name);
        }

        @Override
        public void setChannelName(String channelName) {
            record("setChannelName." + channelName);
        }

        @Override
        public void setSubscription(String topic) {
            record("setSubscription." + topic);
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            try {
                return readable.tryAcquire(timeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
            return null;
        }
    }

    private static final class FakeSpotNode extends FakeBackendObject
            implements ZLinkInternalSpotNode {
        @Override
        public CompletionStage<ZLinkBackendReceived> requestToNode(
                RoutingId target,
                MetadataFrame metadata,
                List<Message> parts,
                Duration timeout,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        operations,
                java.util.UUID operationId,
                CompletableFuture<Void> requestAdmission) {
            return requestReply(
                    CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode node request is unavailable")),
                    requestAdmission);
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> requestToChannel(
                String target,
                MetadataFrame metadata,
                List<Message> parts,
                Duration timeout,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        operations,
                java.util.UUID operationId,
                CompletableFuture<Void> requestAdmission) {
            return requestReply(
                    CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode channel request is unavailable")),
                    requestAdmission);
        }

        private int nextSpotId = 1;
        private final List<FakeSpot> spots;
        private final FakeZLinkBackendAdapterFactory owner;
        private RoutingId routingId = RoutingId.from("spot-node");
        private FakeSpot entrySpot;

        FakeSpotNode(
                List<String> calls, List<FakeSpot> spots, FakeZLinkBackendAdapterFactory owner) {
            super(calls, "spotNode");
            this.spots = spots;
            this.owner = owner;
        }

        @Override
        public RoutingId routingId() {
            return routingId;
        }

        @Override
        public void setRoutingId(RoutingId routingId) {
            this.routingId = routingId;
            record("setRoutingId");
        }

        @Override
        public void setPublisherRoutingId(RoutingId routingId) {
            record("setPublisherRoutingId");
        }

        @Override
        public void setSubscriberRoutingId(RoutingId routingId) {
            record("setSubscriberRoutingId");
        }

        @Override
        public void setRouterBind(String endpoint) {
            record("setRouterBind." + endpoint);
        }

        @Override
        public void setPubBind(String endpoint) {
            record("setPubBind." + endpoint);
        }

        @Override
        public void connectPeer(String endpoint) {
            record("connectPeer." + endpoint);
        }

        @Override
        public void connectPeer(RoutingId peerRid, String endpoint) {
            record("connectPeer." + peerRid + "." + endpoint);
        }

        @Override
        public void disconnectPeer(String endpoint) {
            record("disconnectPeer." + endpoint);
        }

        @Override
        public void disconnectPeer(RoutingId peerRid) {
            record("disconnectPeer." + peerRid);
        }

        @Override
        public void publish(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            record("publish." + channelName + "." + topic + "." + firstPart(parts));
        }

        @Override
        public void publish(
                String channelName,
                String topic,
                MetadataFrame metadata,
                List<Message> parts,
                SendFlags flags) {
            owner.captureApplicationMetadata(metadata);
            record("publish." + channelName + "." + topic + "." + firstPart(parts));
        }

        @Override
        public ZLinkBackendSpotRouteBridge createRouteBridge() {
            record("createRouteBridge");
            return new FakeSpotRouteBridge(calls());
        }

        @Override
        public ZLinkBackendSpot createSpot() {
            record("createSpot");
            FakeSpot spot = new FakeSpot(calls(), "spot." + nextSpotId++, owner);
            spots.add(spot);
            return spot;
        }

        @Override
        public ZLinkBackendSpot entrySpot() {
            if (entrySpot == null) {
                record("entrySpot");
                entrySpot = new FakeSpot(calls(), "entrySpot", owner);
                spots.add(entrySpot);
            }
            return entrySpot;
        }

        @Override
        public ZLinkBackendActorRef createActor(String actorId, Message createRequest) {
            if (createRequest != null) {
                createRequest.close();
            }
            record("createActor." + actorId);
            ZLinkBackendActorRef actor = new ZLinkBackendActorRef(routingId(), actorId, 0);
            owner.actors.put(actorId, actor);
            return actor;
        }

        @Override
        public ZLinkBackendActorRef actorLookup(String actorId) {
            record("actorLookup." + actorId);
            ZLinkBackendActorRef actor = owner.actors.get(actorId);
            if (actor == null) {
                throw new ZlinkConfigException(ConfigResult.NOT_FOUND);
            }
            return actor;
        }

        @Override
        public CompletionStage<ZLinkBackendActorJoinResult> joinActor(
                ZLinkBackendActorRef actor,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts,
                Duration timeout) {
            record("joinActor." + actor.actorId() + "." + targetNodeRid + "." + targetSpotId);
            FakeSpot localSpot =
                    owner.spots.stream()
                            .filter(spot -> spot.spotId().equals(targetSpotId))
                            .findFirst()
                            .orElse(null);
            if (localSpot != null && routingId.equals(targetNodeRid)) {
                ZLinkBackendActorRef targetActor =
                        new ZLinkBackendActorRef(routingId, actor.actorId(), actor.generation());
                CompletableFuture<FakeActorJoinReply> admitted = new CompletableFuture<>();
                localSpot.enqueueActorJoin(actor, targetActor, parts, admitted);
                localSpot.dispatchActorJoinReadable();
                return admitted.thenApply(
                        reply ->
                                new ZLinkBackendActorJoinResult(
                                        ZLinkBackendRequestResult.OK,
                                        reply.resultCode(),
                                        targetActor,
                                        targetSpotId,
                                        1,
                                        0,
                                        reply.parts()));
            }
            RoutingId joinedNodeRid =
                    targetSpotId.toString().contains("native-remote")
                            ? RoutingId.from("native-remote-node")
                            : targetNodeRid;
            Message reply =
                    owner.nextActorJoinReply == null
                            ? jsonStringMessage("joined")
                            : Message.from(owner.nextActorJoinReply);
            if (owner.nextActorJoinReply != null) {
                owner.nextActorJoinReply.close();
                owner.nextActorJoinReply = null;
            }
            return CompletableFuture.completedFuture(
                    new ZLinkBackendActorJoinResult(
                            ZLinkBackendRequestResult.OK,
                            0,
                            new ZLinkBackendActorRef(
                                    joinedNodeRid, actor.actorId(), actor.generation()),
                            targetSpotId,
                            1,
                            0,
                            List.of(reply)));
        }

        @Override
        public CompletionStage<Void> destroyActor(ZLinkBackendActorRef actor, Duration timeout) {
            record("destroyActor." + actor.actorId());
            owner.actors.remove(actor.actorId());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public PrepareActorTransferResult prepareActorTransfer(
                ActorTransferPrepare prepare, Duration timeout) {
            record("prepareActorTransfer." + prepare.actor().actorId());
            ActorTransferToken token = ActorTransferTokenFixture.create(new byte[64]);
            return new PrepareActorTransferResult(
                    token,
                    new ActorTransferPrepareResult(
                            prepare.role(),
                            prepare.transferId(),
                            prepare.actor(),
                            prepare.finalSequence(),
                            prepare.reserveMessageCount(),
                            prepare.reserveByteCount()));
        }

        @Override
        public void commitActorTransfer(ActorTransferToken token, long newMembershipEpoch) {
            record("commitActorTransfer." + newMembershipEpoch);
        }

        @Override
        public void activateActorTransfer(ActorTransferToken token) {
            record("activateActorTransfer");
        }

        @Override
        public void abortActorTransfer(ActorTransferToken token) {
            record("abortActorTransfer");
        }

        @Override
        public void registerTransferredActor(
                ZLinkBackendActorRef actor, String spotId, long membershipEpoch) {
            record("registerTransferredActor." + actor.actorId());
            owner.actors.put(actor.actorId(), actor);
        }

        @Override
        public boolean sendActorBoundSession(
                ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
            record("sendActorBoundSession." + actor.actorId() + "." + firstPart(parts));
            return true;
        }

        @Override
        public void replyActorNoBind(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                long requestId,
                int flags,
                List<Message> parts) {
            record(
                    "replyActorNoBind."
                            + actor.actorId()
                            + "."
                            + sourceNodeRid
                            + "."
                            + sourceSessionRid
                            + "."
                            + requestId
                            + "."
                            + flags
                            + "."
                            + firstPart(parts));
        }

        @Override
        public boolean sendToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags) {
            ZLinkBackendActorRef actor = target.actor();
            record("sendToActor." + actor.actorId() + "." + firstPart(parts));
            return true;
        }

        @Override
        public CompletionStage<List<Message>> requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            ZLinkBackendActorRef actor = target.actor();
            record("requestToActor." + actor.actorId() + "." + firstPart(parts));
            return requestReply(
                    CompletableFuture.completedFuture(List.of(jsonStringMessage("actor-reply"))),
                    requestAdmission);
        }

        @Override
        public boolean forwardActorBoundSession(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                List<Message> parts,
                SendFlags flags) {
            record(
                    "forwardActorBoundSession."
                            + actor.actorId()
                            + "."
                            + sourceNodeRid
                            + "."
                            + sourceSessionRid
                            + "."
                            + firstPart(parts));
            return true;
        }

        @Override
        public void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout) {
            record("closeActorBoundSession." + actor.actorId());
        }
    }

    private static final class FakeSpotRouteBridge extends FakeBackendObject
            implements ZLinkBackendSpotRouteBridge {
        FakeSpotRouteBridge(List<String> calls) {
            super(calls, "spotRouteBridge");
        }

        @Override
        public void attachRouterChannel(String channelName, ZLinkBackendRouterSocket router) {
            record("bridge.attachRouterChannel." + channelName);
        }

        @Override
        public CompletionStage<Void> send(
                String channelName,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts) {
            record(
                    "bridge.send."
                            + channelName
                            + "."
                            + targetNodeRid
                            + "."
                            + targetSpotId
                            + "."
                            + firstPart(parts));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<List<Message>> request(
                String channelName,
                RoutingId targetNodeRid,
                String targetSpotId,
                long targetNodeGeneration,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            record(
                    "bridge.request."
                            + channelName
                            + "."
                            + targetNodeRid
                            + "."
                            + targetSpotId
                            + "."
                            + firstPart(parts));
            Message reply = jsonStringMessage("reply");
            try {
                return requestReply(
                        CompletableFuture.completedFuture(List.of(Message.from(reply))),
                        requestAdmission);
            } finally {
                reply.close();
            }
        }

        @Override
        public boolean handleRouterReceived(
                String channelName, RoutingId sourceNodeRid, long requestSeq, List<Message> parts) {
            record("bridge.handleRouterReceived." + channelName + "." + firstPart(parts));
            return true;
        }

        @Override
        public int drain() {
            record("bridge.drain");
            return 0;
        }

        @Override
        public void close() {
            record("bridge.close");
        }
    }

    private static final class FakeSpot extends FakeBackendObject implements ZLinkBackendSpot {
        private final FakeZLinkBackendAdapterFactory owner;
        private String routingId;
        private final Deque<ZLinkBackendActorJoinRequest> actorJoins = new ArrayDeque<>();
        private final Map<String, CompletableFuture<FakeActorJoinReply>> actorJoinReplies =
                new ConcurrentHashMap<>();
        private final Deque<ZLinkBackendReceived> routes = new ArrayDeque<>();
        private final Deque<ZLinkBackendTopicMessage> subscriptions = new ArrayDeque<>();
        private final List<String> replies = new ArrayList<>();
        private ZLinkBackendSpotDispatchHandler dispatchHandler;

        FakeSpot(List<String> calls, String name, FakeZLinkBackendAdapterFactory owner) {
            super(calls, name);
            this.owner = owner;
            this.routingId = name;
        }

        void enqueueActorJoin(String actorId, String packetName, String payload) {
            List<Message> parts =
                    packetName == null
                            ? List.of(Message.from(payload.getBytes(StandardCharsets.UTF_8)))
                            : List.of(jsonStringMessage(payload));
            ZLinkBackendActorRef targetActor =
                    new ZLinkBackendActorRef(RoutingId.from("spot-node"), actorId, 1);
            owner.actors.put(actorId, targetActor);
            actorJoins.add(
                    new ZLinkBackendActorJoinRequest(
                            new ZLinkBackendActorRef(RoutingId.from("source-node"), actorId, 1),
                            targetActor,
                            parts,
                            null));
        }

        void enqueueActorJoin(
                ZLinkBackendActorRef sourceActor,
                ZLinkBackendActorRef targetActor,
                List<Message> parts,
                CompletableFuture<FakeActorJoinReply> reply) {
            owner.actors.put(targetActor.actorId(), targetActor);
            actorJoins.add(
                    new ZLinkBackendActorJoinRequest(
                            sourceActor,
                            targetActor,
                            parts.stream().map(Message::from).toList(),
                            null));
            actorJoinReplies.put(targetActor.actorId(), reply);
        }

        void dispatchActorJoinReadable() {
            if (dispatchHandler == null) {
                throw new IllegalStateException("fake spot dispatch handler is not registered");
            }
            dispatchHandler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ACTOR_JOIN_READABLE, List.of()));
        }

        void enqueueRoute(String packetName, String payload, Optional<Long> requestSeq) {
            enqueueRoute(packetName, payload, requestSeq, MetadataFrame.getDefaultInstance());
        }

        void enqueueRoute(
                String packetName,
                String payload,
                Optional<Long> requestSeq,
                MetadataFrame metadata) {
            routes.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("source")),
                            Optional.of(name()),
                            requestSeq,
                            metadata,
                            List.of(Message.from(packetName), Message.from(payload)),
                            replyParts -> {
                                String reply =
                                        replyParts.isEmpty()
                                                ? ""
                                                : replyParts.get(0).toUtf8String();
                                replies.add(reply);
                                owner.spotReplyObserver.accept(reply);
                            },
                            () -> {}));
        }

        void dispatchRouteReadable() {
            if (dispatchHandler == null) {
                throw new IllegalStateException("fake spot dispatch handler is not registered");
            }
            dispatchHandler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ROUTED_READABLE, List.of()));
        }

        void enqueueSubscription(String topic, String packetName, String payload) {
            enqueueSubscription(topic, packetName, payload, MetadataFrame.getDefaultInstance());
        }

        void enqueueSubscription(
                String topic, String packetName, String payload, MetadataFrame metadata) {
            subscriptions.add(
                    new ZLinkBackendTopicMessage(
                            Optional.of(RoutingId.from("publisher")),
                            null,
                            topic,
                            metadata,
                            List.of(Message.from(packetName), Message.from(payload))));
        }

        void dispatchSubscribeReadable() {
            if (dispatchHandler == null) {
                throw new IllegalStateException("fake spot dispatch handler is not registered");
            }
            dispatchHandler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.SUBSCRIBE_READABLE, List.of()));
        }

        List<String> replies() {
            return List.copyOf(replies);
        }

        void dispatchActorMessage(
                String actorId, String packetName, String payload, Optional<Long> requestSeq) {
            dispatchActorMessage(
                    actorId, packetName.getBytes(StandardCharsets.UTF_8), payload, requestSeq);
        }

        void dispatchActorMessage(
                String actorId, byte[] header, String payload, Optional<Long> requestSeq) {
            if (dispatchHandler == null) {
                throw new IllegalStateException("fake spot dispatch handler is not registered");
            }
            ZLinkBackendActorRef actor =
                    new ZLinkBackendActorRef(RoutingId.from("spot-node"), actorId, 1);
            dispatchHandler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ACTOR_READABLE,
                            List.of(
                                    new ZLinkBackendActorReceived(
                                            actor,
                                            RoutingId.from("source-node"),
                                            RoutingId.from("source-session"),
                                            requestSeq,
                                            0,
                                            0,
                                            Message.from(header),
                                            true),
                                    new ZLinkBackendActorReceived(
                                            actor,
                                            RoutingId.from("source-node"),
                                            RoutingId.from("source-session"),
                                            requestSeq,
                                            0,
                                            0,
                                            Message.from(payload.getBytes(StandardCharsets.UTF_8)),
                                            false))));
        }

        @Override
        public String spotId() {
            return routingId;
        }

        @Override
        public void setRoutingId(String spotId) {
            this.routingId = spotId;
            record("setRoutingId");
        }

        @Override
        public void setSubscription(String channelName, String topic) {
            record("setSubscription." + topic);
        }

        @Override
        public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
            return subscriptions.pollFirst();
        }

        @Override
        public ZLinkBackendReceived recvRoute(ZLinkBackendRecvMode mode) {
            return routes.pollFirst();
        }

        @Override
        public boolean publish(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            record("publish." + channelName + "." + topic + "." + firstPart(parts));
            return true;
        }

        @Override
        public CompletionStage<Void> publishAsync(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            publish(channelName, topic, parts, flags);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean publish(
                String channelName,
                String topic,
                MetadataFrame metadata,
                List<Message> parts,
                SendFlags flags) {
            owner.captureApplicationMetadata(metadata);
            return publish(channelName, topic, parts, flags);
        }

        @Override
        public CompletionStage<Void> publishAsync(
                String channelName,
                String topic,
                MetadataFrame metadata,
                List<Message> parts,
                SendFlags flags) {
            owner.captureApplicationMetadata(metadata);
            return publishAsync(channelName, topic, parts, flags);
        }

        @Override
        public CompletionStage<Void> sendToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                List<Message> parts) {
            record("sendToSpot." + targetNodeRid + "." + spotId + "." + firstPart(parts));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> sendToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                MetadataFrame metadata,
                List<Message> parts) {
            owner.captureApplicationMetadata(metadata);
            return sendToSpot(targetNodeRid, spotId, spotGeneration, targetNodeGeneration, parts);
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> requestToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                MetadataFrame metadata,
                List<Message> parts,
                ZLinkServiceOperationRegistry operations,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                Function<ZLinkBackendReceived, ?> replyDecoder,
                CompletableFuture<Void> requestAdmission) {
            owner.captureApplicationMetadata(metadata);

            record("requestToSpot." + targetNodeRid + "." + spotId + "." + firstPart(parts));
            List<Message> replyParts =
                    owner.nextSpotRequestReplyParts == null
                            ? List.of(jsonStringMessage("reply"))
                            : owner.nextSpotRequestReplyParts.stream().map(Message::from).toList();
            return requestReply(
                    CompletableFuture.completedFuture(
                            new ZLinkBackendReceived(
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.empty(),
                                    replyParts)),
                    requestAdmission);
        }

        @Override
        public void onDispatchEvent(ZLinkBackendSpotDispatchHandler handler) {
            dispatchHandler = handler;
            record("onDispatchEvent");
        }

        @Override
        public ZLinkBackendActorJoinRequest recvActorJoin(ZLinkBackendRecvMode mode) {
            record("recvActorJoin." + mode);
            return actorJoins.pollFirst();
        }

        @Override
        public void replyActorJoin(
                ZLinkBackendActorJoinRequest request, int joinResultCode, List<Message> parts) {
            record("replyActorJoin." + request.targetActor().actorId() + "." + joinResultCode);
            record(
                    "replyActorJoinPayload."
                            + request.targetActor().actorId()
                            + "."
                            + joinResultCode
                            + "."
                            + firstPart(parts));
            CompletableFuture<FakeActorJoinReply> pending =
                    actorJoinReplies.remove(request.targetActor().actorId());
            if (pending != null) {
                List<Message> replyParts;
                if (owner.nextActorJoinReply != null) {
                    replyParts = List.of(Message.from(owner.nextActorJoinReply));
                    owner.nextActorJoinReply.close();
                    owner.nextActorJoinReply = null;
                } else if (parts.isEmpty()) {
                    replyParts = List.of(jsonStringMessage("joined"));
                } else {
                    replyParts = parts.stream().map(Message::from).toList();
                }
                pending.complete(new FakeActorJoinReply(joinResultCode, replyParts));
            }
        }
    }

    private static final class FakeStreamSocket extends FakeSocket
            implements ZLinkBackendStreamSocket {
        private final Queue<ZLinkBackendStreamReceived> received = new ConcurrentLinkedQueue<>();
        private final Semaphore readable = new Semaphore(0);
        private ZLinkBackendStreamErrorHandler errorHandler;
        private boolean ready;

        FakeStreamSocket(List<String> calls) {
            super(calls, "stream");
        }

        @Override
        public void setTlsServer(
                String certificatePath, String keyPath, boolean requireClientCertificate) {
            record(
                    "setTlsServer."
                            + certificatePath
                            + "."
                            + keyPath
                            + "."
                            + requireClientCertificate);
        }

        @Override
        public void setLinger(Duration linger) {
            record("setLinger." + linger);
        }

        @Override
        public void setMaxMessageSize(long value) {
            record("setMaxMessageSize." + value);
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            try {
                return readable.tryAcquire(timeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public ZLinkBackendStreamReceived recv() {
            record("recv");
            return received.poll();
        }

        @Override
        public void onTransportError(ZLinkBackendStreamErrorHandler handler) {
            errorHandler = handler;
            record("onTransportError");
        }

        @Override
        public void startSessionService() {
            record("startSessionService");
        }

        @Override
        public boolean send(RoutingId routingId, List<Message> parts, SendFlags flags) {
            record("send." + routingId + "." + firstPart(parts));
            return true;
        }

        @Override
        public boolean send(
                RoutingId routingId, String packetName, List<Message> parts, SendFlags flags) {
            record("send." + routingId + "." + packetName + "." + firstPart(parts));
            return true;
        }

        @Override
        public boolean send(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            record(
                    "send."
                            + routingId
                            + "."
                            + header.packetName()
                            + "."
                            + header.flags()
                            + "."
                            + header.metadata()
                            + "."
                            + firstPart(parts));
            return true;
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                long requestSeq,
                String packetName,
                List<Message> parts,
                SendFlags flags) {
            record(
                    "reply."
                            + routingId
                            + "."
                            + requestSeq
                            + "."
                            + packetName
                            + "."
                            + firstPart(parts));
            return true;
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            record(
                    "reply."
                            + routingId
                            + "."
                            + header.requestSequence().orElse(0L)
                            + "."
                            + header.packetName()
                            + "."
                            + header.flags()
                            + "."
                            + header.metadata()
                            + "."
                            + firstPart(parts));
            return true;
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                int actorSlot,
                int udpGeneration) {
            return bindActor(sessionRid, actor);
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid, ZLinkBackendActorRef actor) {
            record("bindActor." + actor.actorId());
            return timeout -> CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> releaseDisconnectedActor(
                RoutingId sessionRid, String actorId, long generation, Duration timeout) {
            return unbindActor(sessionRid, actorId).submit(timeout);
        }

        @Override
        public ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId) {
            record("unbindActor." + actorId);
            return timeout -> CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean sendBoundActor(
                RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags) {
            record("sendBoundActor." + actorId);
            return true;
        }

        @Override
        public boolean relayBoundActor(
                RoutingId sessionRid,
                String actorId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            record("relayBoundActor." + actorId + "." + header.codec() + "." + header.packetName());
            return true;
        }

        synchronized void dispatchPacket(RoutingId routingId, Message header, Message payload) {
            // All dispatch helpers use the same synthetic connection.
            if (!ready && errorHandler != null) {
                ready = true;
                errorHandler.handle(routingId, MonitorEventType.CONNECTION_READY, 0, "ready");
            }
            Message packetHeader = Message.from(header);
            Message packetBody = Message.from(payload);
            received.add(
                    new ZLinkBackendStreamReceived(
                            Optional.of(routingId),
                            packetHeader,
                            packetBody,
                            () -> {
                                packetHeader.close();
                                packetBody.close();
                            }));
            readable.release();
        }

        @Override
        public void close() {
            ZLinkBackendStreamReceived next;
            while ((next = received.poll()) != null) {
                next.close();
            }
            super.close();
            readable.release();
        }

        void dispatchTransportError(RoutingId routingId, int nativeCode, String message) {
            if (errorHandler == null) {
                throw new IllegalStateException("stream error handler is not registered");
            }
            errorHandler.handle(
                    routingId,
                    nativeCode == 0 && MonitorEventType.DISCONNECTED.name().equals(message)
                            ? MonitorEventType.DISCONNECTED
                            : null,
                    nativeCode,
                    message);
        }
    }

    private static final class FakeSocketMonitor extends FakeBackendObject
            implements ZLinkBackendSocketMonitor {
        private final Semaphore readable = new Semaphore(0);
        private volatile boolean closed;

        FakeSocketMonitor(List<String> calls) {
            super(calls, "socketMonitor");
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            try {
                // A negative timeout (WAIT_UNTIL_EVENT) waits until an event or close, as the
                // binding poller does.
                if (timeout.isNegative()) {
                    readable.acquire();
                    return !closed;
                }
                return readable.tryAcquire(timeout.toMillis(), TimeUnit.MILLISECONDS) && !closed;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public ZLinkBackendSocketMonitorEvent recvDontWait() {
            return null;
        }

        @Override
        public boolean isClosed() {
            return closed;
        }

        @Override
        public void close() {
            closed = true;
            // Record first: the released waiter may close its socket right away.
            super.close();
            readable.release();
        }
    }

    private static String firstPart(List<Message> parts) {
        return parts.isEmpty() ? "" : parts.get(0).toUtf8String();
    }

    private static List<Message> copyMessages(List<Message> parts) {
        return parts.stream().map(Message::from).toList();
    }

    private static <T> CompletionStage<T> requestReply(
            CompletionStage<T> reply, CompletableFuture<Void> admission) {
        if (admission != null)
            reply.whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) admission.complete(null);
                        else admission.completeExceptionally(failure);
                    });
        return reply;
    }
}
