/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.internal.ContractAccess;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** A reply queue over a router whose send space, connections and clocks the test controls. */
final class ZLinkClientServerReplyQueueFixture implements AutoCloseable {
    static final long MEMORY_LIMIT = 1024L * 1024L;

    /** One connection of a Client. A reconnect with the same routing id is another object. */
    static final class Client {
        final RoutingId routingId;
        final long generation;
        volatile boolean blocked;
        volatile boolean disconnected;
        volatile long maxMessageSize = Long.MAX_VALUE;
        // Core refuses one submit with each of these before it looks at the send space.
        final Queue<SubmitResult> refusals = new ConcurrentLinkedQueue<>();
        final List<String> delivered = new CopyOnWriteArrayList<>();
        private final AtomicBoolean submitting = new AtomicBoolean();
        private ZLinkClientServerReplyQueue.Connection connection;

        private Client(String name, long generation) {
            routingId = RoutingId.from(name);
            this.generation = generation;
        }
    }

    final class Router {
        volatile Runnable duringSubmit = () -> {};
        volatile boolean sendReadyEnabled = true;
        volatile RuntimeException disconnectFailure;
        final AtomicInteger submits = new AtomicInteger();
        final List<RoutingId> disconnects = new CopyOnWriteArrayList<>();
        // The connection that Core selects now for each routing id.
        final Map<RoutingId, Client> selected = new ConcurrentHashMap<>();

        final ZLinkBackendRouterSocket socket =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendRouterSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (proxy, method, arguments) -> {
                                    switch (method.getName()) {
                                        case "reply" ->
                                                submit(
                                                        clientOf((ReplyToken) arguments[1]),
                                                        (Message) arguments[2]);
                                        case "routes" -> {
                                            return selected.values().stream()
                                                    .map(
                                                            client ->
                                                                    new RouterRoute(
                                                                            client.routingId,
                                                                            client.generation))
                                                    .toList();
                                        }
                                        case "disconnectPeer" ->
                                                disconnect((RoutingId) arguments[0]);
                                        case "setSendReadyEnabled" ->
                                                sendReadyEnabled = (boolean) arguments[0];
                                        default -> throw new AssertionError("unexpected " + method);
                                    }
                                    return null;
                                });

        private void disconnect(RoutingId routingId) {
            if (disconnectFailure != null) throw disconnectFailure;
            disconnects.add(routingId);
            Client client = selected.remove(routingId);
            if (client != null) client.disconnected = true;
        }

        private void submit(Client client, Message reply) {
            submits.incrementAndGet();
            if (!client.submitting.compareAndSet(false, true)) {
                throw new AssertionError("two submits of one connection overlap");
            }
            try {
                Runnable interleaved = duringSubmit;
                duringSubmit = () -> {};
                interleaved.run();
                if (client.disconnected) throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                SubmitResult refusal = client.refusals.poll();
                if (refusal != null) throw new ZlinkSubmitException(refusal);
                if (reply.size() > client.maxMessageSize) {
                    throw new ZlinkSubmitException(
                            SubmitResult.INVALID_ARGUMENT,
                            systems.zlink.internal.NativeErrorCodes.EMSGSIZE);
                }
                if (client.blocked) throw new ZlinkSubmitException(SubmitResult.BACKPRESSURED);
                client.delivered.add(label(reply));
                reply.close();
            } finally {
                client.submitting.set(false);
            }
        }
    }

    final Router router = new Router();
    final ZLinkApplicationJobQueue jobs =
            ZLinkApplicationJobQueueTesting.withMemoryLimit(
                    ZLinkApplicationJobQueueProfile.BALANCED,
                    OptionalLong.empty(),
                    new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                    80,
                    60,
                    MEMORY_LIMIT);
    // The two clocks of the Server. Neither moves by itself.
    final AtomicLong nanos = new AtomicLong(Long.MAX_VALUE - 1_000_000_000L);
    final AtomicLong wallMillis =
            new AtomicLong(Instant.parse("2030-01-01T00:00:00Z").toEpochMilli());
    private final Object tokenOwner = new Object();
    private final List<String> outcomes = new CopyOnWriteArrayList<>();
    private final Map<Long, Client> clientsByToken = new ConcurrentHashMap<>();
    private final List<Message> messages = new CopyOnWriteArrayList<>();
    private final AtomicLong nextToken = new AtomicLong();
    private final AtomicLong nextGeneration = new AtomicLong();
    final AtomicInteger sentAtOnce = new AtomicInteger();
    volatile RuntimeException outcomeFailure;
    volatile Runnable onFailed = () -> {};

    final ZLinkClientServerReplyQueue queue =
            new ZLinkClientServerReplyQueue(
                    "orders",
                    router.socket,
                    jobs,
                    new ZLinkClientServerReplyQueue.Outcomes() {
                        @Override
                        public void sent(ZLinkClientServerReplyQueue.WaitingReply reply) {
                            if (outcomeFailure != null) throw outcomeFailure;
                            outcomes.add(
                                    reply.request.messageName()
                                            + (reply.replaced() ? ":replacement-sent" : ":sent"));
                        }

                        @Override
                        public void failed(
                                ZLinkClientServerReplyQueue.WaitingReply reply,
                                ZLinkDispatchErrorReason reason,
                                ZLinkDispatchErrorAction action,
                                Throwable cause) {
                            outcomes.add(
                                    reply.request.messageName()
                                            + ":"
                                            + reason.traceName()
                                            + ":"
                                            + (action == ZLinkDispatchErrorAction.DROP
                                                    ? "drop"
                                                    : "reply_error"));
                            onFailed.run();
                        }
                    },
                    nanos::get,
                    wallMillis::get);

    /** A new connection of a Client, which Core selects for its routing id from now on. */
    Client client(String name) {
        Client client = new Client(name, nextGeneration.incrementAndGet());
        router.selected.put(client.routingId, client);
        try (Received received = request(client)) {
            client.connection = queue.connection(received);
        }
        return client;
    }

    /** Whether the next request of this connection finds the state of the earlier ones. */
    boolean isKnown(Client client) {
        try (Received received = request(client)) {
            return queue.connection(received) == client.connection;
        }
    }

    void elapse(Duration time) {
        nanos.addAndGet(time.toNanos());
        wallMillis.addAndGet(time.toMillis());
    }

    /** One pass of the receive owner after its interval. */
    void pass() {
        elapse(ZLinkClientServerReplyQueue.RETRY_INTERVAL);
        queue.retry(false);
    }

    /** The arrival of a request that is received now. */
    ZLinkClientServerReplyQueue.Arrival receivedNow() {
        return new ZLinkClientServerReplyQueue.Arrival(wallMillis.get(), nanos.get());
    }

    String deadlineIn(Duration time) {
        return Instant.ofEpochMilli(wallMillis.get()).plus(time).toString();
    }

    /** Submits a small reply to a request without a deadline. */
    boolean submit(Client client, String label) {
        return submit(client, label, null, 0);
    }

    /** Submits the reply to a request that was received now. */
    boolean submit(Client client, String label, String deadline, int payloadBytes) {
        return submit(client, label, deadline, payloadBytes, receivedNow());
    }

    /** Returns whether the reply went out at once. */
    boolean submit(
            Client client,
            String label,
            String deadline,
            int payloadBytes,
            ZLinkClientServerReplyQueue.Arrival arrival) {
        ZLinkChannelEnvelope.Header request =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders",
                        label,
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        "correlation-" + label,
                        deadline,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        return submitWithHeaders(client, request, request, payloadBytes, arrival);
    }

    /** Submits a valid wire reply whose stored request header cannot encode an error reply. */
    boolean submitWithUnreplaceableHeader(
            Client client, String label, String deadline, int payloadBytes) {
        ZLinkChannelEnvelope.Header wireHeader =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders",
                        label,
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        "correlation-" + label,
                        deadline,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        ZLinkChannelEnvelope.Header badRequest =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders",
                        label,
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        "correlation-" + label,
                        deadline,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        "flow-without-origin",
                        null);
        return submitWithHeaders(client, wireHeader, badRequest, payloadBytes, receivedNow());
    }

    private boolean submitWithHeaders(
            Client client,
            ZLinkChannelEnvelope.Header wireHeader,
            ZLinkChannelEnvelope.Header storedRequest,
            int payloadBytes,
            ZLinkClientServerReplyQueue.Arrival arrival) {
        Message reply =
                ZLinkRecordCodec.channelRecordMessage(
                        ZLinkChannelEnvelope.encode(
                                ZLinkChannelEnvelope.reply(wireHeader),
                                Message.from(new byte[payloadBytes])));
        messages.add(reply);
        try (Received received = request(client)) {
            return client.connection.submit(arrival, received, reply, storedRequest, null);
        }
    }

    private Received request(Client client) {
        long token = nextToken.incrementAndGet();
        clientsByToken.put(token, client);
        Received received = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                received,
                client.routingId.toBytes(),
                Message.from("request"),
                token,
                true,
                (parts, flags) -> router.submit(client, parts.getFirst()),
                null);
        ContractAccess.receivedSetReplyTokenOwner(received, tokenOwner);
        ContractAccess.receivedSetRouteGeneration(received, client.generation);
        return received;
    }

    private Client clientOf(ReplyToken token) {
        return clientsByToken.get(ContractAccess.replyTokenValue(token));
    }

    List<String> outcomes() {
        return List.copyOf(outcomes);
    }

    /** How many of the submitted replies still hold their native buffer. */
    int openMessages() {
        int open = 0;
        for (Message message : messages) {
            if (!message.empty()) open++;
        }
        return open;
    }

    /** The request name of a reply, or its error code and request name. */
    static String label(Message reply) {
        var record =
                ZLinkChannelEnvelope.decodeRecord(
                        ZLinkRecordCodec.decode(reply.dataBuffer())
                                .requireKind(ZLinkRecordCodec.CHANNEL),
                        false);
        var header = record.header();
        return header.isError()
                ? header.errorCode() + ":" + header.messageName()
                : header.messageName();
    }

    @Override
    public void close() {
        queue.abandon();
        jobs.close();
    }
}
