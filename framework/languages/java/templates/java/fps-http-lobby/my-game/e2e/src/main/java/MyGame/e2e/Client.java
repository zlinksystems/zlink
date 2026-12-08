package MyGame.e2e;

import MyGame.*;

import systems.zlink.stream.connector.*;

import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

public final class Client implements AutoCloseable {
    static final long MESSAGE_SECONDS = 5;
    final String endpoint;
    final String playerId;
    final String roomId;
    final ZLinkStreamConnector connector;
    private final LinkedBlockingQueue<Object> queue = new LinkedBlockingQueue<>();
    private final List<Object> pending = new ArrayList<>();
    final List<Object> history = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger disconnects = new AtomicInteger();
    private boolean closed;
    private final List<AutoCloseable> registrations = new ArrayList<>();

    public Client(String endpoint, String playerId, String roomId) {
        this.endpoint = endpoint;
        this.playerId = playerId;
        this.roomId = roomId;
        var uri = URI.create(endpoint);
        var defaults = ZLinkStreamConnectorOptions.createDefault(uri);
        connector =
                ZLinkStreamConnectorFactory.create(
                        new ZLinkStreamConnectorOptions(
                                uri,
                                ZLinkStreamDispatchMode.IMMEDIATE,
                                Duration.ofSeconds(MESSAGE_SECONDS),
                                defaults.maxReconnectAttempts(),
                                defaults.connectTimeout(),
                                defaults.heartbeatEnabled(),
                                defaults.heartbeatInterval(),
                                defaults.heartbeatTimeout(),
                                false,
                                defaults.reconnectInitialDelay(),
                                defaults.reconnectMaxDelay(),
                                defaults.reconnectBackoffFactor()));
        register(RoomView.class);
        register(MatchFound.class);
        register(MoveResult.class);
        register(ShotResult.class);
        register(ShotRejected.class);
        register(MatchEnded.class);
        register(ActionRejected.class);
        registrations.add(
                connector.onDisconnected(
                        event -> {
                            disconnects.incrementAndGet();
                            queue.add(new IllegalStateException("Disconnected: " + event));
                            return CompletableFuture.completedFuture(null);
                        }));
        registrations.add(
                connector.onErrorReceived(
                        event -> {
                            queue.add(new IllegalStateException("Connector error: " + event));
                            return CompletableFuture.completedFuture(null);
                        }));
    }

    private <T> void register(Class<T> type) {
        registrations.add(
                connector.on(
                        type,
                        message -> {
                            history.add(message.payload());
                            queue.add(message.payload());
                            return CompletableFuture.completedFuture(null);
                        }));
    }

    void connect() {
        connector.connect().submit().toCompletableFuture().join();
    }

    void join() {
        send(new JoinRoomRequest(playerId, roomId));
    }

    SessionInfo sessionInfo() {
        return connector
                .request(new SessionInfoRequest())
                .submit(SessionInfo.class)
                .toCompletableFuture()
                .join();
    }

    void send(Object message) {
        connector.send(message).submit().toCompletableFuture().join();
    }

    RoomView view() throws Exception {
        return view(room -> true);
    }

    RoomView view(Predicate<RoomView> predicate) throws Exception {
        clear();
        send(new RoomViewRequest());
        return next(RoomView.class, predicate);
    }

    Object sendAndAwait(Object message, Predicate<Object> predicate) throws Exception {
        if (message != null) send(message);
        return next(Object.class, predicate);
    }

    <T> T next(Class<T> type) throws Exception {
        return next(type, value -> true);
    }

    <T> T next(Class<T> type, Predicate<T> predicate) throws Exception {
        long expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(MESSAGE_SECONDS);
        while (true) {
            for (int i = 0; i < pending.size(); i++)
                if (type.isInstance(pending.get(i)) && predicate.test(type.cast(pending.get(i))))
                    return type.cast(pending.remove(i));
            Object event =
                    queue.poll(Math.max(0, expires - System.nanoTime()), TimeUnit.NANOSECONDS);
            if (event == null)
                throw new IllegalStateException(
                        "Timed out waiting for " + type.getSimpleName() + ", received=" + history);
            if (event instanceof Exception error) throw error;
            pending.add(event);
        }
    }

    void clear() throws Exception {
        pending.removeIf(event -> !(event instanceof MatchEnded));
        for (Object event; (event = queue.poll()) != null; )
            if (event instanceof Exception error) throw error;
            else if (event instanceof MatchEnded) pending.add(event);
    }

    public void close() throws Exception {
        if (closed) return;
        closed = true;
        Exception failure = null;
        try {
            connector.close().submit().toCompletableFuture().join();
        } catch (Exception error) {
            failure = error;
        }
        for (var registration : registrations)
            try {
                registration.close();
            } catch (Exception error) {
                if (failure == null) failure = error;
                else failure.addSuppressed(error);
            }
        if (failure != null) throw failure;
    }
}
