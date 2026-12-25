/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateState;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Actor and User Spot creation requests and replies record the content type of the codec that wrote
 * their bytes, decode with it, and preserve it when forwarded.
 */
final class CreationContentTypeIntegrationTest {
    private static final String MESH = "game";
    private static final String PROTOBUF = "application/x-protobuf";
    private static final String APP_CODEC = "application/x-app";
    private static final RoutingId SERVER_RID = RoutingId.from("creation-server");
    private static final RoutingId CLIENT_RID = RoutingId.from("creation-client");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final StringValue PROTO_REQUEST = StringValue.of("proto-req-1");
    private static final StringValue PROTO_REPLY = StringValue.of("proto-reply-1");
    private static final AppTicket APP_REQUEST = new AppTicket("app-req-1");
    private static final AppTicket APP_REPLY = new AppTicket("app-reply-1");

    private static final AtomicInteger IDS = new AtomicInteger();
    private static volatile CompletableFuture<ZLinkMessage> receivedActorRequest;
    private static volatile CompletableFuture<ZLinkMessage> receivedSpotRequest;
    private static volatile ZLinkActorCreateResponse nextActorResponse;
    private static volatile ZLinkSpotCreateResponse nextSpotResponse;

    @Test
    void sameHostActorCreateRecordsRealContentTypeAndPreservesForwardedMessages() throws Exception {
        var store = new RecordingLocationStore(SERVER_RID);
        try (var server = startServer(store)) {
            verifyActorCreate(server, server, store, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, true);
            verifyActorCreate(server, server, store, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, false);
            verifyActorCreate(server, server, store, APP_CODEC, APP_REQUEST, APP_REPLY, true);
            verifyActorCreate(server, server, store, APP_CODEC, APP_REQUEST, APP_REPLY, false);
        }
    }

    @Test
    void crossHostActorCreateRecordsRealContentTypeAndPreservesForwardedMessages()
            throws Exception {
        var store = new RecordingLocationStore(SERVER_RID);
        try (var server = startServer(store);
                var client = startClient(store, endpoint(server), new AtomicReference<>())) {
            awaitPeer(client, SERVER_RID);
            awaitPeer(server, CLIENT_RID);
            verifyActorCreate(client, server, store, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, true);
            verifyActorCreate(client, server, store, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, false);
            verifyActorCreate(client, server, store, APP_CODEC, APP_REQUEST, APP_REPLY, true);
            verifyActorCreate(client, server, store, APP_CODEC, APP_REQUEST, APP_REPLY, false);
        }
    }

    @Test
    void sameHostUserSpotCreateRecordsRealContentTypeAndPreservesForwardedMessages()
            throws Exception {
        var store = new RecordingLocationStore(SERVER_RID);
        try (var server = startServer(store)) {
            verifySpotCreate(server, store, null, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, true);
            verifySpotCreate(server, store, null, PROTOBUF, PROTO_REQUEST, PROTO_REPLY, false);
            verifySpotCreate(server, store, null, APP_CODEC, APP_REQUEST, APP_REPLY, true);
            verifySpotCreate(server, store, null, APP_CODEC, APP_REQUEST, APP_REPLY, false);
        }
    }

    @Test
    void crossHostUserSpotCreateRecordsRealContentTypeAndPreservesForwardedMessages()
            throws Exception {
        var store = new RecordingLocationStore(SERVER_RID);
        var wireReplyContentType = new AtomicReference<String>();
        try (var server = startServerWithSpotSpy(store, wireReplyContentType);
                var client = startClient(store, endpoint(server), new AtomicReference<>())) {
            awaitPeer(client, SERVER_RID);
            awaitPeer(server, CLIENT_RID);
            verifySpotCreate(
                    client,
                    store,
                    wireReplyContentType,
                    PROTOBUF,
                    PROTO_REQUEST,
                    PROTO_REPLY,
                    true);
            verifySpotCreate(
                    client,
                    store,
                    wireReplyContentType,
                    PROTOBUF,
                    PROTO_REQUEST,
                    PROTO_REPLY,
                    false);
            verifySpotCreate(
                    client, store, wireReplyContentType, APP_CODEC, APP_REQUEST, APP_REPLY, true);
            verifySpotCreate(
                    client, store, wireReplyContentType, APP_CODEC, APP_REQUEST, APP_REPLY, false);
        }
    }

    private static <Req, Rep> void verifyActorCreate(
            ZLinkFrameworkRuntime caller,
            ZLinkFrameworkRuntime target,
            RecordingLocationStore store,
            String contentType,
            Req request,
            Rep replyValue,
            boolean accept)
            throws Exception {
        store.reset();
        receivedActorRequest = new CompletableFuture<>();
        nextActorResponse =
                accept
                        ? ZLinkActorCreateResponse.accept(replyValue)
                        : ZLinkActorCreateResponse.reject(replyValue);
        var result =
                await(
                        caller.actorManager()
                                .create(nextId("actor"), "player")
                                .request(request)
                                .timeout(TIMEOUT)
                                .submit());
        ZLinkMessage handlerMessage = await(receivedActorRequest);
        assertEquals(request, handlerMessage.decode(request.getClass()));
        assertEquals(contentType, store.requestContentType.get());
        assertEquals(contentType, store.terminalContentType.get());

        ZLinkMessage callerReply =
                accept
                        ? assertInstanceOf(ZLinkActorCreateResult.Created.class, result).reply()
                        : assertInstanceOf(ZLinkActorCreateResult.Rejected.class, result).reply();
        assertNotNull(callerReply);
        assertEquals(replyValue, callerReply.decode(replyValue.getClass()));

        assertForwardedEncoding(contentType, request, handlerMessage);
        assertForwardedEncoding(contentType, replyValue, callerReply);

        // Forward the received reply as the next creation request without re-wrapping its type.
        store.reset();
        receivedActorRequest = new CompletableFuture<>();
        nextActorResponse = ZLinkActorCreateResponse.reject();
        await(
                caller.actorManager()
                        .create(nextId("actor-fwd"), "player")
                        .request(callerReply)
                        .timeout(TIMEOUT)
                        .submit());
        assertEquals(contentType, store.requestContentType.get());
        assertEquals(replyValue, await(receivedActorRequest).decode(replyValue.getClass()));
    }

    private static <Req, Rep> void verifySpotCreate(
            ZLinkFrameworkRuntime caller,
            RecordingLocationStore store,
            AtomicReference<String> wireReplyContentType,
            String contentType,
            Req request,
            Rep replyValue,
            boolean accept)
            throws Exception {
        store.reset();
        if (wireReplyContentType != null) {
            wireReplyContentType.set(null);
        }
        receivedSpotRequest = new CompletableFuture<>();
        nextSpotResponse =
                accept
                        ? ZLinkSpotCreateResponse.accept(replyValue)
                        : ZLinkSpotCreateResponse.reject(replyValue);
        var result =
                await(
                        caller.spotManager()
                                .getOrCreate(nextId("spot"), "room")
                                .request(request)
                                .timeout(TIMEOUT)
                                .submit());
        ZLinkMessage handlerMessage = await(receivedSpotRequest);
        assertEquals(request, handlerMessage.decode(request.getClass()));
        assertEquals(contentType, store.requestContentType.get());
        if (!accept) {
            assertEquals(contentType, store.terminalContentType.get());
        }
        if (wireReplyContentType != null) {
            assertEquals(contentType, wireReplyContentType.get());
        }
        assertEquals(
                accept ? ZLinkSpotCreateState.CREATED : ZLinkSpotCreateState.REJECTED,
                result.state());
        ZLinkMessage callerReply = result.reply();
        assertNotNull(callerReply);
        assertEquals(replyValue, callerReply.decode(replyValue.getClass()));

        assertForwardedEncoding(contentType, request, handlerMessage);
        assertForwardedEncoding(contentType, replyValue, callerReply);

        // Forward the received reply as the next creation request without re-wrapping its type.
        store.reset();
        receivedSpotRequest = new CompletableFuture<>();
        nextSpotResponse = ZLinkSpotCreateResponse.reject();
        await(
                caller.spotManager()
                        .getOrCreate(nextId("spot-fwd"), "room")
                        .request(callerReply)
                        .timeout(TIMEOUT)
                        .submit());
        assertEquals(contentType, store.requestContentType.get());
        assertEquals(replyValue, await(receivedSpotRequest).decode(replyValue.getClass()));
    }

    private static void assertForwardedEncoding(
            String expectedContentType, Object originalValue, ZLinkMessage received) {
        var serializer = serializer();
        var originalEncoded = ZLinkPayloadEncoding.encode(serializer, originalValue);
        var forwardedEncoded = ZLinkPayloadEncoding.encode(serializer, received);
        try (var originalPayload = originalEncoded.payload();
                var forwardedPayload = forwardedEncoded.payload()) {
            assertEquals(expectedContentType, originalEncoded.contentType());
            assertEquals(expectedContentType, forwardedEncoded.contentType());
            assertArrayEquals(bytes(originalPayload), bytes(forwardedPayload));
        }
    }

    private static byte[] bytes(ZLinkFrameworkMultipartView view) {
        ByteBuffer buffer = ZLinkFrameworkMultipartView.buffer(view, 0);
        byte[] result = new byte[buffer.remaining()];
        buffer.get(result);
        return result;
    }

    private static ZLinkMessageSerializer serializer() {
        var codecs = new ZLinkCodecRegistration();
        codecs.addSerializer(
                APP_CODEC, AppTicketSerializer.INSTANCE, type -> type == AppTicket.class);
        return codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
    }

    private static void registerAppCodec(DefaultZLinkFrameworkOptions options) {
        options.codecs()
                .use(
                        codecs ->
                                codecs.addSerializer(
                                        APP_CODEC,
                                        AppTicketSerializer.INSTANCE,
                                        type -> type == AppTicket.class));
    }

    private static ZLinkFrameworkRuntime startServer(ZLinkLocationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        registerAppCodec(options);
        options.addLocationStore(store);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(SERVER_RID);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Lobby.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime startServerWithSpotSpy(
            ZLinkLocationStore store, AtomicReference<String> wireReplyContentType) {
        var options = new DefaultZLinkFrameworkOptions();
        registerAppCodec(options);
        options.addLocationStore(store);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(SERVER_RID);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Lobby.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        var backend =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node ->
                                (ZLinkInternalMeshNode)
                                        Proxy.newProxyInstance(
                                                ZLinkInternalMeshNode.class.getClassLoader(),
                                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                                (proxy, method, args) -> {
                                                    if (method.getName()
                                                            .equals(
                                                                    "setUserSpotOperationHandler")) {
                                                        var delegate =
                                                                (ZLinkInternalMeshNode
                                                                                .UserSpotOperationHandler)
                                                                        args[0];
                                                        var spy =
                                                                new ZLinkInternalMeshNode
                                                                        .UserSpotOperationHandler() {
                                                                    @Override
                                                                    public CompletionStage<
                                                                                    ZLinkInternalMeshNode
                                                                                            .UserSpotCreateResponse>
                                                                            create(
                                                                                    ZLinkInternalMeshNode
                                                                                                    .UserSpotCreateRequest
                                                                                            request) {
                                                                        return delegate.create(
                                                                                        request)
                                                                                .thenApply(
                                                                                        response -> {
                                                                                            wireReplyContentType
                                                                                                    .set(
                                                                                                            response
                                                                                                                    .applicationReplyContentType());
                                                                                            return response;
                                                                                        });
                                                                    }

                                                                    @Override
                                                                    public CompletionStage<
                                                                                    ZLinkInternalMeshNode
                                                                                            .UserSpotCloseResponse>
                                                                            close(
                                                                                    ZLinkInternalMeshNode
                                                                                                    .UserSpotCloseRequest
                                                                                            request) {
                                                                        return delegate.close(
                                                                                request);
                                                                    }
                                                                };
                                                        return method.invoke(node, spy);
                                                    }
                                                    return method.invoke(node, args);
                                                }));
        return RuntimeTestSupport.startFixedRidFramework(options, backend);
    }

    private static ZLinkFrameworkRuntime startClient(
            ZLinkLocationStore store, String serverEndpoint, AtomicReference<String> ignored) {
        var options = new DefaultZLinkFrameworkOptions();
        registerAppCodec(options);
        options.addLocationStore(store);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(CLIENT_RID);
        mesh.objects().client();
        mesh.peerConnections().connect(serverEndpoint);
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static String endpoint(ZLinkFrameworkRuntime runtime) {
        return runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
    }

    private static void awaitPeer(ZLinkFrameworkRuntime runtime, RoutingId rid) throws Exception {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (runtime.routeMeshRuntime().snapshot(MESH).peers().stream()
                .noneMatch(
                        peer ->
                                peer.nodeRid().equals(rid)
                                        && peer.state() == ZLinkPeerState.READY)) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("RouteMesh peer not ready: " + rid);
            }
            Thread.sleep(2);
        }
    }

    private static String nextId(String prefix) {
        return prefix + "-" + IDS.incrementAndGet();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    public record AppTicket(String id) {}

    private enum AppTicketSerializer implements ZLinkMessageSerializer {
        INSTANCE;

        private static final String PREFIX = "APP:";

        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            AppTicket ticket = (AppTicket) value;
            return ZLinkEncodedPayload.from(
                    (PREFIX + ticket.id()).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            String text = new String(payload.bytes(), StandardCharsets.UTF_8);
            if (!text.startsWith(PREFIX)) {
                throw new IllegalArgumentException("Expected APP: prefix, got " + text);
            }
            return type.cast(new AppTicket(text.substring(PREFIX.length())));
        }
    }

    private static final class RecordingLocationStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationStore();
        private final ZLinkServiceM6BWireCodec wire = new ZLinkServiceM6BWireCodec();
        private final RoutingId targetNodeRid;
        private final AtomicReference<String> requestContentType = new AtomicReference<>();
        private final AtomicReference<String> terminalContentType = new AtomicReference<>();

        private RecordingLocationStore(RoutingId targetNodeRid) {
            this.targetNodeRid = targetNodeRid;
        }

        void reset() {
            requestContentType.set(null);
            terminalContentType.set(null);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            for (ZLinkStoreMutation mutation : request.mutations()) {
                if (mutation instanceof ZLinkStorePut put) {
                    String key = put.key().value();
                    if (key.startsWith("creation-request\0")) {
                        requestContentType.set(
                                ZLinkServiceM6AWireCodec.decodeApplicationPayload(put.bytes())
                                        .contentType());
                    } else if (key.startsWith("creation-terminal\0")) {
                        var terminal =
                                wire.decodeCreationOperationTerminal(
                                        put.bytes(), MESH, targetNodeRid);
                        if (terminal.applicationPayload() != null) {
                            terminalContentType.set(terminal.applicationPayload().contentType());
                        }
                    }
                }
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage createRequest) {
            receivedActorRequest.complete(createRequest);
            return CompletableFuture.completedFuture(nextActorResponse);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            receivedSpotRequest.complete(request);
            return CompletableFuture.completedFuture(nextSpotResponse);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
