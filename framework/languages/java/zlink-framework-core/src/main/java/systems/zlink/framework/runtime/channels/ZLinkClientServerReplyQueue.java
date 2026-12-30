package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkRequestDeadline;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Owns the replies of one ClientServer Server socket from their first submit to their end.
 *
 * <p>Each connection of a Client submits one reply at a time. The thread that finds no submit in
 * progress takes the turn of its connection. A reply that comes during a turn is left to that
 * thread, so no handler waits for the submit of another. A reply without send space waits in its
 * connection, and the receive owner of the socket submits it again.
 *
 * <p>A reply in the list of its connection belongs to the monitor of the connection. The thread
 * that took it out of the list owns it alone: it puts it back or ends it, so each reply ends once.
 * No monitor is held during a submit.
 *
 * <p>Lock order: a connection, then {@link #lock}.
 */
final class ZLinkClientServerReplyQueue {
    /** One Core signal serves the whole socket and another submit can clear it. */
    static final Duration RETRY_INTERVAL = Duration.ofMillis(5);

    /** Allows for the clock difference of the two hosts. */
    static final Duration DEADLINE_GRACE = Duration.ofSeconds(2);

    /** A connection whose Client takes no reply for this long is disconnected. */
    static final Duration STALL_LIMIT = Duration.ofSeconds(60);

    private static final Logger LOGGER =
            Logger.getLogger(ZLinkClientServerReplyQueue.class.getName());
    private static final long RETRY_INTERVAL_NANOS = RETRY_INTERVAL.toNanos();
    private static final long STALL_LIMIT_NANOS = STALL_LIMIT.toNanos();
    private static final long DISCONNECT_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long ARRIVAL_PRECISION_NANOS = TimeUnit.MILLISECONDS.toNanos(5);
    private static final int FIRST_CONNECTION_SWEEP = 64;
    // A handler that submits the replies of others leaves the rest to the receive owner after this.
    private static final int REPLIES_FOR_OTHERS = 64;

    /** Receives what happened to a reply after its first submit, on the thread that did it. */
    interface Outcomes {
        void sent(WaitingReply reply);

        /** The reply was dropped, or an error reply took its place. */
        void failed(
                WaitingReply reply,
                ZLinkDispatchErrorReason reason,
                ZLinkDispatchErrorAction action,
                Throwable cause);
    }

    /** The connection that a request came from and the time it was received. */
    interface Origin {
        /** Null for a record that no Server socket received. */
        Connection connection();

        Arrival arrival();
    }

    /** Why a reply is an error reply. */
    record Failure(ZLinkDispatchErrorReason reason, Throwable cause) {}

    /** When a request was received, on both clocks. */
    record Arrival(long wallMillis, long nanos) {
        /** On the monotonic clock. Null when the request has no usable deadline. */
        private Long expiry(ZLinkChannelEnvelope.Header request) {
            Instant deadline = ZLinkRequestDeadline.parse(request.deadline());
            if (deadline == null) return null;
            long remaining;
            try {
                remaining = Duration.between(Instant.ofEpochMilli(wallMillis), deadline).toNanos();
            } catch (ArithmeticException beyondTheMonotonicClock) {
                return null;
            }
            if (remaining <= 0L || remaining > Long.MAX_VALUE / 4) return null;
            return nanos + remaining + DEADLINE_GRACE.toNanos();
        }
    }

    private record ReceivedOrigin(Connection connection, Arrival arrival) implements Origin {}

    /** A reply that its first submit did not end, or that came while another was submitted. */
    static final class WaitingReply {
        final RoutingId client;
        final ZLinkChannelEnvelope.Header request;
        // Null for the reply of a handler.
        final Failure failure;
        final ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        private final ReplyToken token;
        private final Arrival arrival;
        // Read from the request when the reply begins to wait for send space.
        private Long expiry;
        private boolean expiryKnown;
        private Message message;
        private long chargedBytes;
        private boolean charged;
        // An error reply took the place of the original one.
        private boolean replaced;

        private WaitingReply(
                RoutingId client,
                Arrival arrival,
                Received received,
                Message message,
                ZLinkChannelEnvelope.Header request,
                Failure failure) {
            this.client = client;
            this.token = received.replyToken().orElseThrow();
            this.request = request;
            this.failure = failure;
            this.arrival = arrival;
            this.message = message;
        }

        /** The record of a replaced reply is written when it is replaced. */
        boolean replaced() {
            return replaced;
        }

        private boolean expires() {
            if (!expiryKnown) {
                expiry = arrival.expiry(request);
                expiryKnown = true;
            }
            return expiry != null && !replaced;
        }

        private boolean expired(long now) {
            return expires() && now - expiry >= 0L;
        }
    }

    /** How a reply ended. A null reason means that Core took it. */
    private record End(ZLinkDispatchErrorReason reason, Throwable cause) {
        private static final End SENT = new End(null, null);
        private static final End STOPPED = new End(ZLinkDispatchErrorReason.SHUTDOWN, null);
        private static final End DISCONNECTED =
                new End(ZLinkDispatchErrorReason.STALE_TARGET, null);
    }

    /** Null while running; otherwise the monotonic stop deadline, or {@link #FORCED}. */
    private record Stop(long deadlineNanos) {}

    private static final Stop FORCED = new Stop(0L);

    private final String channelName;
    private final ZLinkBackendRouterSocket router;
    private final ZLinkApplicationJobQueue jobs;
    private final Outcomes outcomes;
    private final LongSupplier nanoTime;
    private final LongSupplier wallMillis;
    private final Object lock = new Object();
    // Connections with a listed reply. Guarded by lock, like waiting, finishing and drained.
    private final LinkedHashSet<Connection> listedConnections = new LinkedHashSet<>();
    // The connections whose replies need the receive owner.
    private volatile int waiting;
    // Replies removed by takeAll whose release and outcome have not returned yet.
    private int finishing;
    private CompletableFuture<Void> drained;
    // One volatile read on the fast path.
    private volatile Stop stop;
    private volatile Runnable wakeOwner = () -> {};

    // Receive owner only.
    private final Map<RoutingId, Connection> connections = new HashMap<>();
    private int nextConnectionSweep = FIRST_CONNECTION_SWEEP;
    private Connection lastConnection;
    private Arrival arrival;
    private long nextPass;
    private boolean lastPassSent;
    private boolean watchesSendSpace = true;

    ZLinkClientServerReplyQueue(
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkApplicationJobQueue jobs,
            Outcomes outcomes,
            LongSupplier nanoTime,
            LongSupplier wallMillis) {
        this.channelName = channelName;
        this.router = Objects.requireNonNull(router, "router");
        this.jobs = Objects.requireNonNull(jobs, "jobs");
        this.outcomes = Objects.requireNonNull(outcomes, "outcomes");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.wallMillis = Objects.requireNonNull(wallMillis, "wallMillis");
        nextPass = nanoTime.getAsLong();
        refreshArrival();
    }

    /** The receive owner is called when the first reply begins to wait. */
    void onFirstWaiting(Runnable wake) {
        wakeOwner = Objects.requireNonNull(wake, "wake");
    }

    /** Receive owner only: called once for each receive batch. */
    void refreshArrival() {
        long now = nanoTime.getAsLong();
        if (arrival == null || now - arrival.nanos() >= ARRIVAL_PRECISION_NANOS) {
            arrival = new Arrival(wallMillis.getAsLong(), now);
        }
    }

    /** Receive owner only: the arrival of the record it is receiving. */
    Arrival arrival() {
        return arrival;
    }

    /** Receive owner only: where the reply to the record it is receiving goes. */
    Origin origin(Received received) {
        return new ReceivedOrigin(connection(received), arrival);
    }

    /** Receive owner only: the connection that carried this record. */
    Connection connection(Received received) {
        RoutingId client = received.getRoutingId().orElseThrow();
        long generation = received.routeGeneration();
        Connection last = lastConnection;
        if (last != null && last.generation == generation && last.client.equals(client)) {
            return last;
        }
        Connection connection = connections.get(client);
        if (connection == null || connection.generation != generation) {
            connection = new Connection(client, generation);
            connections.put(client, connection);
            if (connections.size() > nextConnectionSweep) {
                forgetEndedConnections();
                connections.put(client, connection);
            }
        }
        lastConnection = connection;
        return connection;
    }

    /** Runs again only after the connections doubled, so each new one pays a constant share. */
    private void forgetEndedConnections() {
        Map<RoutingId, Long> selected = new HashMap<>();
        for (RouterRoute route : router.routes()) {
            selected.put(route.routingId(), route.routeGeneration());
        }
        connections
                .values()
                .removeIf(
                        connection ->
                                !Objects.equals(
                                        selected.get(connection.client), connection.generation));
        nextConnectionSweep = Math.max(FIRST_CONNECTION_SWEEP, connections.size() * 2);
    }

    boolean hasWaiting() {
        return waiting != 0;
    }

    /** One connection of a Client. The same Client has another one after it connected again. */
    final class Connection {
        private final RoutingId client;
        private final long generation;
        // The replies that no thread submits now. Null until the first one.
        private ArrayDeque<WaitingReply> replies;
        // A thread has the turn. It looks at the list again before it gives the turn up.
        private boolean submitting;
        private boolean listed;
        // The listed replies wait for send space, so the receive owner submits them.
        private boolean waits;
        // When this connection last made progress. Used only while a reply is listed.
        private long lastProgress;
        private Long nextExpiry;
        // Receive owner only: the replies that waited when its pass began.
        private int passReplies;

        private Connection(RoutingId client, long generation) {
            this.client = client;
            this.generation = generation;
        }

        /**
         * Takes ownership of the reply. Returns whether Core took it now. Otherwise the outcome is
         * reported when it is known, which may be before this method returns.
         */
        boolean submit(
                Arrival requestArrival,
                Received received,
                Message message,
                ZLinkChannelEnvelope.Header request,
                Failure failure) {
            WaitingReply reply = null;
            synchronized (this) {
                boolean ending = isStopped();
                // A running handler still owns one immediate submit. Once the deadline
                // expires a refusal cannot leave a reply queued for the peer.
                if (submitting || hasReplies()) {
                    reply =
                            new WaitingReply(
                                    client, requestArrival, received, message, request, failure);
                    if (!ending) {
                        add(reply);
                        return false;
                    }
                } else {
                    submitting = true;
                }
            }
            if (reply != null) {
                finish(reply, End.STOPPED);
                return false;
            }
            Throwable refusal = null;
            try {
                received.reply().message(message).submit();
                message.close();
            } catch (RuntimeException | Error refused) {
                refusal = refused;
                reply =
                        new WaitingReply(
                                client, requestArrival, received, message, request, failure);
            }
            finishTurn(refusal == null, reply, refusal, REPLIES_FOR_OTHERS);
            return refusal == null;
        }

        private boolean hasReplies() {
            return replies != null && !replies.isEmpty();
        }

        /** Adds a reply that came during a turn or behind waiting replies. */
        private void add(WaitingReply reply) {
            // The job memory limit does not refuse a reply.
            charge(reply);
            list();
            replies.addLast(reply);
            beginToWait(reply);
        }

        private void list() {
            if (listed) return;
            listed = true;
            if (replies == null) replies = new ArrayDeque<>();
            lastProgress = nanoTime.getAsLong();
            synchronized (lock) {
                listedConnections.add(this);
            }
        }

        private void beginToWait(WaitingReply reply) {
            tryReplaceIfExpired(reply);
            includeExpiry(reply);
        }

        /**
         * Called with the turn of this connection. Applies the result of the reply that Core
         * refused, if there is one, then submits up to {@code limit} listed replies and gives the
         * turn up. Returns whether more send space can let further replies out: Core took one of
         * those that this method submitted, and the turn did not end at a reply that cannot be
         * submitted.
         */
        private boolean finishTurn(
                boolean firstSent, WaitingReply refusedReply, Throwable refusal, int limit) {
            boolean sent = false;
            boolean progress = firstSent;
            WaitingReply current = refusedReply;
            Throwable result = refusal;
            boolean keep = false;
            int left = limit;
            while (true) {
                if (current != null && !keep) {
                    End end = result == null ? End.SENT : settle(current, result);
                    if (end != null) {
                        finish(current, end);
                        current = null;
                        progress = end == End.SENT;
                        sent |= progress;
                    }
                }
                List<WaitingReply> dropped = null;
                boolean wake = false;
                synchronized (this) {
                    if (progress && listed) lastProgress = nanoTime.getAsLong();
                    progress = false;
                    boolean refused = current != null;
                    if (refused) {
                        if (!current.charged) charge(current);
                        list();
                        replies.addFirst(current);
                        if (keep) includeExpiry(current);
                        current = null;
                    }
                    keep = false;
                    boolean ending = isStopped();
                    if (!ending && !refused && left > 0 && hasReplies()) {
                        current = replies.removeFirst();
                    } else {
                        submitting = false;
                        if (ending) dropped = takeAll();
                        wake = leaveOrWait(dropped == null ? 0 : dropped.size());
                    }
                }
                if (current == null) {
                    if (dropped != null) finishDropped(dropped, End.STOPPED);
                    if (wake) wakeOwner.run();
                    return sent;
                }
                left--;
                if (!tryReplaceIfExpired(current) || isStopped()) {
                    // A stopped queue drops it. Otherwise it waits for the next interval, because
                    // send space does not help a reply that could not be made.
                    keep = true;
                    sent = false;
                    continue;
                }
                result = submitAgain(current);
            }
        }

        private List<WaitingReply> takeAll() {
            if (!hasReplies()) return List.of();
            List<WaitingReply> all = new ArrayList<>(replies);
            replies.clear();
            return all;
        }

        /**
         * Leaves the listed connections when no reply is left. Otherwise the replies wait for the
         * receive owner. Returns whether it must be woken, because no other connection had one.
         */
        private boolean leaveOrWait(int finishingCount) {
            if (!listed) return false;
            CompletableFuture<Void> empty = null;
            boolean first = false;
            if (!hasReplies()) {
                nextExpiry = null;
                listed = false;
                synchronized (lock) {
                    finishing += finishingCount;
                    listedConnections.remove(this);
                    if (waits) waiting--;
                    empty = takeDrainedIfEmpty();
                }
                waits = false;
            } else if (!waits) {
                waits = true;
                synchronized (lock) {
                    first = waiting == 0;
                    waiting++;
                }
                replies.forEach(this::beginToWait);
            }
            completeDrained(empty);
            return first;
        }

        private void includeExpiry(WaitingReply reply) {
            if (reply.expires() && (nextExpiry == null || reply.expiry - nextExpiry < 0L)) {
                nextExpiry = reply.expiry;
            }
        }

        /**
         * Applies the result of a refused submit. Returns how the reply ended, or null when it
         * stays in its place.
         */
        private End settle(WaitingReply reply, Throwable refusal) {
            try {
                return resolve(reply, refusal);
            } catch (RuntimeException | Error failure) {
                // The error reply could not be made. The reply still holds its token.
                LOGGER.log(Level.WARNING, "a ClientServer reply stays queued", failure);
                return null;
            }
        }

        private End resolve(WaitingReply reply, Throwable refusal) {
            while (true) {
                ZlinkSubmitException refused =
                        refusal instanceof ZlinkSubmitException submit ? submit : null;
                SubmitResult result = refused == null ? null : refused.getResult();
                if (result == SubmitResult.NOT_FOUND || result == SubmitResult.NOT_CONNECTED) {
                    return new End(ZLinkDispatchErrorReason.STALE_TARGET, refusal);
                }
                if (result == SubmitResult.TERMINATED) {
                    return new End(ZLinkDispatchErrorReason.SHUTDOWN, refusal);
                }
                if (isStopped()) return End.STOPPED;
                if (result == SubmitResult.BACKPRESSURED) return replaceIfExpired(reply);
                // A live connection holds the reply token until Core takes an answer.
                if (reply.replaced) return null;
                boolean tooLarge = refused != null && refused.isMessageTooLarge();
                replace(
                        reply,
                        tooLarge
                                ? ZLinkFrameworkErrorKind.REJECTED
                                : ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                        tooLarge
                                ? "server reply exceeded maximum message size"
                                : "server reply could not be sent",
                        ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                        refusal);
                // The queue can have stopped while the error reply was made.
                if (isStopped()) return End.STOPPED;
                refusal = submitAgain(reply);
                if (refusal == null) return End.SENT;
            }
        }

        private Throwable submitAgain(WaitingReply reply) {
            try {
                router.reply(reply.client, reply.token, reply.message);
                return null;
            } catch (RuntimeException | Error refused) {
                return refused;
            }
        }

        /** Returns whether the reply is ready to be submitted. */
        private boolean tryReplaceIfExpired(WaitingReply reply) {
            try {
                replaceIfExpired(reply);
                return true;
            } catch (RuntimeException | Error failure) {
                // The error reply could not be made. The reply still holds its token.
                LOGGER.log(Level.WARNING, "a ClientServer reply stays queued", failure);
                return false;
            }
        }

        /** The reply stays in its place either way, so this returns null as its end. */
        private End replaceIfExpired(WaitingReply reply) {
            if (reply.expired(nanoTime.getAsLong())) {
                replace(
                        reply,
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "server reply had no send space before the request deadline",
                        ZLinkDispatchErrorReason.BACKPRESSURE,
                        null);
            }
            return null;
        }

        /** Puts a small error reply in the place of the reply and returns the payload at once. */
        private void replace(
                WaitingReply reply,
                ZLinkFrameworkErrorKind kind,
                String text,
                ZLinkDispatchErrorReason reason,
                Throwable cause) {
            Message error =
                    ZLinkRecordCodec.channelRecordMessage(
                            ZLinkFrameworkErrorReply.create(reply.request, kind, text, Map.of()));
            boolean charged = reply.charged;
            release(reply);
            reply.message = error;
            reply.replaced = true;
            if (charged) charge(reply);
            outcomes.failed(reply, reason, ZLinkDispatchErrorAction.REPLY_ERROR, cause);
        }

        private synchronized void beginPass() {
            passReplies = waits ? replies.size() : 0;
        }

        /** Receive owner only. Returns whether Core took a reply. */
        private boolean pass() {
            boolean sent = false;
            boolean submit;
            synchronized (this) {
                // Another turn, or a stop, already takes care of the replies.
                if (passReplies == 0 || submitting || !hasReplies()) return false;
                submit = isStopped() || replaceExpired();
                if (submit) submitting = true;
            }
            if (submit) sent = finishTurn(false, null, null, passReplies);
            if (stalled()) endStalled();
            return sent;
        }

        private boolean replaceExpired() {
            if (nextExpiry == null || nanoTime.getAsLong() - nextExpiry < 0L) return true;
            nextExpiry = null;
            boolean headReady = true;
            WaitingReply head = replies.peekFirst();
            for (WaitingReply reply : replies) {
                boolean ok = tryReplaceIfExpired(reply);
                includeExpiry(reply);
                if (!ok && reply == head) headReady = false;
            }
            return headReady;
        }

        private synchronized boolean stalled() {
            return waits && nanoTime.getAsLong() - lastProgress >= STALL_LIMIT_NANOS;
        }

        /** Core ends the reply tokens of this connection when it disconnects it. */
        private void endStalled() {
            try {
                // Core disconnects by routing id. A new connection of the same Client means that
                // Core already ends this one.
                if (selected()) {
                    router.disconnectPeer(client);
                    ZLinkRuntimeEventDispatcher.publishClientServerReplyWaitStalled(
                            channelName, client.toString(), STALL_LIMIT.toSeconds());
                }
            } catch (RuntimeException failure) {
                LOGGER.log(
                        Level.WARNING,
                        "ClientServer channel '"
                                + channelName
                                + "' could not disconnect client "
                                + client
                                + " that takes no reply",
                        failure);
                synchronized (this) {
                    lastProgress =
                            nanoTime.getAsLong() - STALL_LIMIT_NANOS + DISCONNECT_RETRY_NANOS;
                }
                return;
            }
            dropAll(End.DISCONNECTED);
        }

        private boolean selected() {
            for (RouterRoute route : router.routes()) {
                if (route.routingId().equals(client)) {
                    return route.routeGeneration() == generation;
                }
            }
            return false;
        }

        private void dropAll(End end) {
            List<WaitingReply> dropped;
            synchronized (this) {
                // The result of a submit in progress comes first. Its thread then drops the rest.
                if (submitting) return;
                dropped = takeAll();
                leaveOrWait(dropped.size());
            }
            finishDropped(dropped, end);
        }
    }

    private void charge(WaitingReply reply) {
        reply.chargedBytes = reply.message.size();
        reply.charged = true;
        jobs.chargeWaitingReply(reply.chargedBytes);
    }

    private void release(WaitingReply reply) {
        reply.message.close();
        if (reply.charged) {
            reply.charged = false;
            jobs.releaseWaitingReply(reply.chargedBytes);
        }
    }

    /** Called once for each reply, by the thread that owns it. */
    private void finish(WaitingReply reply, End end) {
        release(reply);
        try {
            if (end.reason() == null) {
                outcomes.sent(reply);
            } else {
                outcomes.failed(reply, end.reason(), ZLinkDispatchErrorAction.DROP, end.cause());
            }
        } catch (RuntimeException failure) {
            // The turn of the connection must go on.
            LOGGER.log(Level.WARNING, "the end of a ClientServer reply was not recorded", failure);
        }
    }

    /** Receive owner only: how long it may poll before the next pass. */
    Duration pollTimeout(Duration idle) {
        if (waiting == 0) return idle;
        long remaining = nextPass - nanoTime.getAsLong();
        if (remaining <= 0L) return Duration.ZERO;
        return Duration.ofMillis((remaining + 999_999L) / 1_000_000L);
    }

    private void finishDropped(List<WaitingReply> dropped, End end) {
        if (dropped.isEmpty()) return;
        try {
            dropped.forEach(reply -> finish(reply, end));
        } finally {
            CompletableFuture<Void> empty;
            synchronized (lock) {
                finishing -= dropped.size();
                empty = takeDrainedIfEmpty();
            }
            completeDrained(empty);
        }
    }

    private CompletableFuture<Void> takeDrainedIfEmpty() {
        if (!listedConnections.isEmpty() || finishing != 0) return null;
        CompletableFuture<Void> empty = drained;
        drained = null;
        return empty;
    }

    private boolean isStopped() {
        Stop current = stop;
        // The stop deadline is a value of System.nanoTime.
        return current != null
                && (current == FORCED || System.nanoTime() - current.deadlineNanos >= 0L);
    }

    /**
     * Receive owner only: submits the waiting replies again when the interval passed, or when the
     * socket reported send space after a pass that made progress. One pass submits only what waited
     * when it began, so receive and stop get their turn between two passes.
     */
    void retry(boolean sendReady) {
        if (waiting == 0) {
            // Send space matters only while a reply waits.
            if (sendReady) watchSendSpace(false);
            return;
        }
        if (isStopped()) {
            abandon();
            return;
        }
        if (!(sendReady && lastPassSent) && nextPass - nanoTime.getAsLong() > 0L) {
            watchSendSpace(lastPassSent);
            return;
        }
        List<Connection> pass = listedConnections();
        pass.forEach(Connection::beginPass);
        boolean sent = false;
        for (Connection connection : pass) {
            sent |= connection.pass();
        }
        lastPassSent = sent;
        nextPass = nanoTime.getAsLong() + RETRY_INTERVAL_NANOS;
        // A signal that stays set would end every poll until the next pass.
        watchSendSpace(sent);
    }

    private void watchSendSpace(boolean watch) {
        if (watchesSendSpace == watch) return;
        watchesSendSpace = watch;
        router.setSendReadyEnabled(watch);
    }

    private List<Connection> listedConnections() {
        synchronized (lock) {
            return new ArrayList<>(listedConnections);
        }
    }

    /** Records when to stop waiting for send space. */
    void stopBy(long deadlineNanos) {
        synchronized (lock) {
            recordStopDeadline(deadlineNanos);
        }
    }

    /**
     * Completes when no reply is left. The receive owner drops what still waits at the deadline.
     */
    CompletionStage<Void> finishBy(long deadlineNanos) {
        synchronized (lock) {
            recordStopDeadline(deadlineNanos);
            if (listedConnections.isEmpty() && finishing == 0) {
                return CompletableFuture.completedFuture(null);
            }
            if (drained == null) drained = new CompletableFuture<>();
            return drained;
        }
    }

    private void recordStopDeadline(long deadlineNanos) {
        Stop current = stop;
        if (current == null || (current != FORCED && deadlineNanos - current.deadlineNanos < 0L)) {
            stop = new Stop(deadlineNanos);
        }
    }

    /**
     * Drops queued replies and disables waiting for later submissions. A thread that submits now
     * applies its result first and then drops the rest of its connection.
     */
    void abandon() {
        List<Connection> listed;
        synchronized (lock) {
            stop = FORCED;
            listed = new ArrayList<>(listedConnections);
        }
        for (Connection connection : listed) {
            connection.dropAll(End.STOPPED);
        }
    }

    /** A dependent stage may wait for the receive owner, so it does not run on that thread. */
    private static void completeDrained(CompletableFuture<Void> empty) {
        if (empty != null) ZLinkTeardownExecutor.execute(() -> empty.complete(null));
    }
}
