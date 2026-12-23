package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.reflect.Proxy;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

final class ConnectTokenFixture {
    static final long PROTOCOL = 0xf012_3456_789a_bcdeL;
    static final long CLIENT = 0xef01_2345_6789_abcdL;
    static final String SPOT = "127.0.0.1:40001";
    static final ActorRef ACTOR = new ActorRef("actor", 1, "mesh", RoutingId.from("node"));
    static final ZLinkStreamHeader LOGIN =
            new ZLinkStreamHeader("Login", Map.of(), Optional.of(1L));

    private ConnectTokenFixture() {}

    static byte[] key(byte first) {
        byte[] key = new byte[32];
        key[0] = first;
        return key;
    }

    static ZLinkConnectTokenVerificationOptions options(
            byte[] key, byte[] previous, String address) {
        return new ZLinkConnectTokenVerificationOptions(
                true, key, previous, OptionalLong.of(PROTOCOL), address);
    }

    static ZLinkMessageFlowTracer flow() {
        return new ZLinkMessageFlowTracer(
                new ZLinkDispatchOptionsRegistration(),
                ZLinkHandlerActivator.reflection(),
                Runnable::run);
    }

    static byte[] issue(byte[] key, long clientId, String address, Instant issuedAt)
            throws Throwable {
        String directory = System.getenv("ZLINK_UDP_NATIVE_DIR");
        assumeTrue(
                directory != null && !directory.isBlank(),
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        return issue(
                Path.of(directory, System.mapLibraryName("zlink_udp_issuer")).toAbsolutePath(),
                key,
                clientId,
                address,
                issuedAt);
    }

    static byte[] issue(Path library, byte[] key, long clientId, String address, Instant issuedAt)
            throws Throwable {
        assertTrue(Files.isRegularFile(library), "Core UDP issuer missing at " + library);
        try (Arena arena = Arena.ofConfined()) {
            var lookup = SymbolLookup.libraryLookup(library, arena);
            var linker = Linker.nativeLinker();
            var size = linker.canonicalLayouts().get("size_t");
            var issue =
                    linker.downcallHandle(
                            lookup.findOrThrow("zlink_udp_issue_connect_token"),
                            FunctionDescriptor.of(
                                    JAVA_INT, JAVA_LONG, JAVA_LONG, ADDRESS, size, ADDRESS, size,
                                    JAVA_INT, ADDRESS, size, ADDRESS, size, ADDRESS));

            MemorySegment addresses = arena.allocate(ADDRESS);
            addresses.set(ADDRESS, 0, arena.allocateFrom(address));
            MemorySegment data = arena.allocate(256, Long.BYTES);
            data.set(JAVA_LONG.withOrder(ByteOrder.LITTLE_ENDIAN), 0, issuedAt.getEpochSecond());
            data.set(JAVA_SHORT.withOrder(ByteOrder.LITTLE_ENDIAN), 8, (short) 2);
            data.set(JAVA_BYTE, 10, (byte) 7);
            data.set(JAVA_BYTE, 11, (byte) 8);
            MemorySegment nativeKey = arena.allocateFrom(JAVA_BYTE, key);
            MemorySegment token = arena.allocate(2048);
            MemorySegment length = arena.allocate(size);
            boolean wideSize = size.byteSize() == Long.BYTES;
            try {
                var result =
                        issue.invokeWithArguments(
                                PROTOCOL,
                                clientId,
                                addresses,
                                sizeValue(1, wideSize),
                                data,
                                sizeValue(256, wideSize),
                                30,
                                nativeKey,
                                sizeValue(32, wideSize),
                                token,
                                sizeValue(2048, wideSize),
                                length);
                assertEquals(0, result, "Core issuer result");
                return token.toArray(JAVA_BYTE);
            } finally {
                nativeKey.fill((byte) 0);
            }
        }
    }

    private static Number sizeValue(int value, boolean wide) {
        if (wide) return Long.valueOf(value);
        return Integer.valueOf(value);
    }

    static ZLinkStreamConnectTokenVerification verification(
            byte[] current, byte[] previous, Clock clock, ZLinkMessageFlowTracer flow) {
        return new ZLinkStreamConnectTokenVerification(
                options(current, previous, SPOT), "test-stream", clock, flow, List.of());
    }

    static ZLinkStreamSessionContextState context(
            ZLinkStreamConnectTokenVerification verification,
            String peer,
            CompletionStage<Void> bind,
            ZLinkMessageFlowTracer flow) {
        return context(verification, peer, bind, flow, new ArrayList<>());
    }

    /** Records the channel of every unreliable send that reaches the socket. */
    static ZLinkStreamSessionContextState context(
            ZLinkStreamConnectTokenVerification verification,
            String peer,
            CompletionStage<Void> bind,
            ZLinkMessageFlowTracer flow,
            List<Integer> unreliableChannels) {
        RoutingId routingId = RoutingId.from(peer);
        var serializer = new ZLinkJsonMessageSerializer();
        var stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "bindActor" ->
                                                    (ZLinkBackendActorBindOperation)
                                                            timeout -> bind;
                                            case "unbindActor" ->
                                                    (ZLinkBackendActorUnbindOperation)
                                                            timeout ->
                                                                    CompletableFuture
                                                                            .completedFuture(null);
                                            case "admitActorBound" ->
                                                    java.lang.reflect.InvocationHandler
                                                            .invokeDefault(proxy, method, args);
                                            case "sendAsync", "replyAsync" ->
                                                    CompletableFuture.completedFuture(null);
                                            case "sendUnreliableAsync" -> {
                                                unreliableChannels.add((Integer) args[3]);
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            case "publishBoundActor" -> null;
                                            case "boundActorBindingGeneration" -> 1L;
                                            case "requestBoundActor" ->
                                                    CompletableFuture.completedFuture(List.of());
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var actors = new ZLinkSessionActorsRuntime(stream, routingId, null, serializer);
        return new ZLinkStreamSessionContextState(
                "test-stream",
                stream,
                routingId,
                actors,
                serializer,
                ZLinkStreamCodec.JSON,
                null,
                flow,
                () -> CompletableFuture.completedFuture(null),
                () -> false,
                null,
                verification);
    }

    static CompletionStage<Void> dispatch(
            ZLinkStreamSessionContextState context,
            boolean authentication,
            Supplier<CompletionStage<Void>> handler) {
        return context.dispatchStage(
                LOGIN, ZLinkMessage.empty(), new Session(context, handler), authentication);
    }

    /** Delivers an unreliable packet as both the Core prefix and a kind 6 header do. */
    static CompletionStage<Void> receiveUnreliable(
            ZLinkStreamSessionContextState context, Supplier<CompletionStage<Void>> handler) {
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "State",
                        Map.of());
        return context.dispatchStage(
                header, ZLinkMessage::empty, new Session(context, handler), false, 0);
    }

    record Session(ZLinkSessionContext context, Supplier<CompletionStage<Void>> handler)
            implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            return handler.get();
        }
    }
}
