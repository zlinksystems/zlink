package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Tracks classic fanout receive activity and the publisher beacon schedule.
 *
 * <p>Each subscriber connection is isolated by publisher and connection ID. A malformed record on
 * the reserved topic removes only that connection.
 */
public final class ZLinkClassicFanoutLiveness {
    public static final Duration DEFAULT_BEACON_INTERVAL = Duration.ofSeconds(5);
    public static final Duration DEFAULT_PUBLISHER_TIMEOUT = Duration.ofSeconds(15);

    private static final byte[] RESERVED_TOPIC = new byte[] {0x01, 0x5a, 0x4c, 0x46, 0x31};
    private static final byte[] BEACON_PAYLOAD = new byte[] {0x5a, 0x46, 0x01, 0x01};

    private final long beaconIntervalNanos;
    private final long publisherTimeoutNanos;
    // Publisher records and the beacon deadline are one C2 state group.
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<RoutingId, PublisherState> publishers = new HashMap<>();
    private volatile boolean anyPaused;
    private long nextBeaconNanos;

    public ZLinkClassicFanoutLiveness() {
        this(System.nanoTime());
    }

    public ZLinkClassicFanoutLiveness(long nowNanos) {
        this(DEFAULT_BEACON_INTERVAL, DEFAULT_PUBLISHER_TIMEOUT, nowNanos);
    }

    public static ZLinkClassicFanoutLiveness withIntervals(
            Duration beaconInterval, Duration publisherTimeout, long nowNanos) {
        return new ZLinkClassicFanoutLiveness(beaconInterval, publisherTimeout, nowNanos);
    }

    ZLinkClassicFanoutLiveness(Duration beaconInterval, Duration publisherTimeout, long nowNanos) {
        Objects.requireNonNull(beaconInterval, "beaconInterval");
        Objects.requireNonNull(publisherTimeout, "publisherTimeout");
        if (beaconInterval.isZero()
                || beaconInterval.isNegative()
                || publisherTimeout.compareTo(beaconInterval) <= 0) {
            throw new IllegalArgumentException(
                    "publisher timeout must be larger than a positive beacon interval");
        }
        beaconIntervalNanos = beaconInterval.toNanos();
        publisherTimeoutNanos = publisherTimeout.toNanos();
        nextBeaconNanos = addExact(nowNanos, beaconIntervalNanos);
    }

    public static byte[] reservedTopic() {
        return RESERVED_TOPIC.clone();
    }

    public static List<byte[]> beaconRecord() {
        return List.of(RESERVED_TOPIC.clone(), BEACON_PAYLOAD.clone());
    }

    public static boolean isReservedTopic(byte[] topic) {
        return Arrays.equals(RESERVED_TOPIC, topic);
    }

    public static boolean startsWithReservedTopic(byte[] topic) {
        Objects.requireNonNull(topic, "topic");
        if (topic.length < RESERVED_TOPIC.length) {
            return false;
        }
        for (int index = 0; index < RESERVED_TOPIC.length; index++) {
            if (topic[index] != RESERVED_TOPIC[index]) {
                return false;
            }
        }
        return true;
    }

    public static List<String> subscriberTopics(Collection<String> applicationTopics) {
        Objects.requireNonNull(applicationTopics, "applicationTopics");
        LinkedHashSet<String> topics = new LinkedHashSet<>(applicationTopics);
        if (topics.isEmpty()) {
            topics.add("");
        }
        topics.add(new String(RESERVED_TOPIC, StandardCharsets.UTF_8));
        return List.copyOf(topics);
    }

    public void connect(RoutingId publisherRoutingId, String connectionId, long nowNanos) {
        inStateLane(
                () -> {
                    requireConnection(publisherRoutingId, connectionId);
                    publishers.put(
                            publisherRoutingId,
                            new PublisherState(
                                    connectionId,
                                    false,
                                    addExact(nowNanos, publisherTimeoutNanos)));
                    return null;
                });
    }

    public ReceiveKind receive(
            RoutingId publisherRoutingId, String connectionId, List<byte[]> frames, long nowNanos) {
        return inStateLane(() -> receiveCore(publisherRoutingId, connectionId, frames, nowNanos));
    }

    public boolean disconnect(RoutingId publisherRoutingId, String connectionId) {
        return inStateLane(() -> disconnectCore(publisherRoutingId, connectionId));
    }

    public boolean isReady(RoutingId publisherRoutingId) {
        return inStateLane(
                () -> {
                    PublisherState current = publishers.get(publisherRoutingId);
                    return current != null && current.ready;
                });
    }

    public boolean beaconDue(long nowNanos) {
        return inStateLane(
                () -> {
                    if (nowNanos < nextBeaconNanos) {
                        return false;
                    }
                    nextBeaconNanos = addExact(nowNanos, beaconIntervalNanos);
                    return true;
                });
    }

    public boolean pause(RoutingId publisherRoutingId, String connectionId, long nowNanos) {
        return inStateLane(() -> pauseCore(publisherRoutingId, connectionId, nowNanos));
    }

    public boolean resumeEmpty(RoutingId publisherRoutingId, String connectionId, long nowNanos) {
        if (!anyPaused) {
            return false;
        }
        return inStateLane(() -> resumeEmptyCore(publisherRoutingId, connectionId, nowNanos));
    }

    /**
     * Ends a publisher's receive-wait pause on an empty first poll after regaining a permit. Checks
     * {@code anyPaused} before reading the clock or entering the lane so unpaused polls stay free.
     */
    public void resumeIfPaused(
            RoutingId publisherRoutingId, String connectionId, LongSupplier nowNanos) {
        if (!anyPaused) {
            return;
        }
        resumeEmpty(publisherRoutingId, connectionId, nowNanos.getAsLong());
    }

    public boolean isPaused(RoutingId publisherRoutingId) {
        return inStateLane(
                () -> {
                    PublisherState current = publishers.get(publisherRoutingId);
                    return current != null && current.receivePaused;
                });
    }

    public boolean isAnyPaused() {
        return anyPaused;
    }

    public List<RoutingId> expire(long nowNanos) {
        return inStateLane(
                () -> {
                    List<RoutingId> expired = new ArrayList<>();
                    for (Map.Entry<RoutingId, PublisherState> entry : publishers.entrySet()) {
                        PublisherState state = entry.getValue();
                        if (!state.receivePaused && nowNanos >= state.deadlineNanos) {
                            expired.add(entry.getKey());
                        }
                    }
                    expired.forEach(publishers::remove);
                    return List.copyOf(expired);
                });
    }

    public int size() {
        return inStateLane(publishers::size);
    }

    private ReceiveKind receiveCore(
            RoutingId publisherRoutingId, String connectionId, List<byte[]> frames, long nowNanos) {
        Objects.requireNonNull(frames, "frames");
        PublisherState current = publishers.get(publisherRoutingId);
        if (current == null || !current.connectionId.equals(connectionId)) {
            return ReceiveKind.STALE_CONNECTION;
        }
        if (frames.isEmpty() || frames.getFirst() == null) {
            throw new IllegalArgumentException("a fanout record requires a topic frame");
        }

        boolean reserved = isReservedTopic(frames.getFirst());
        if (reserved
                && (frames.size() != 2
                        || frames.get(1) == null
                        || !Arrays.equals(BEACON_PAYLOAD, frames.get(1)))) {
            publishers.remove(publisherRoutingId);
            throw new ZLinkServiceWireException("malformed classic fanout liveness beacon");
        }

        current.ready = true;
        if (current.receivePaused) {
            current.receivePaused = false;
            current.remainingNanos = 0;
            recomputeAnyPaused();
        }
        current.deadlineNanos = addExact(nowNanos, publisherTimeoutNanos);
        return reserved ? ReceiveKind.BEACON : ReceiveKind.APPLICATION;
    }

    private boolean pauseCore(RoutingId publisherRoutingId, String connectionId, long nowNanos) {
        PublisherState current = publishers.get(publisherRoutingId);
        if (current == null || !current.connectionId.equals(connectionId)) {
            return false;
        }
        if (current.receivePaused) {
            return false;
        }
        long remaining = current.deadlineNanos - nowNanos;
        if (remaining <= 0) {
            return false;
        }
        current.remainingNanos = remaining;
        current.receivePaused = true;
        anyPaused = true;
        return true;
    }

    private boolean resumeEmptyCore(
            RoutingId publisherRoutingId, String connectionId, long nowNanos) {
        PublisherState current = publishers.get(publisherRoutingId);
        if (current == null
                || !current.connectionId.equals(connectionId)
                || !current.receivePaused) {
            return false;
        }
        current.deadlineNanos = addExact(nowNanos, current.remainingNanos);
        current.remainingNanos = 0;
        current.receivePaused = false;
        recomputeAnyPaused();
        return true;
    }

    private boolean disconnectCore(RoutingId publisherRoutingId, String connectionId) {
        PublisherState current = publishers.get(publisherRoutingId);
        if (current == null || !current.connectionId.equals(connectionId)) {
            return false;
        }
        publishers.remove(publisherRoutingId);
        if (current.receivePaused) {
            recomputeAnyPaused();
        }
        return true;
    }

    private void recomputeAnyPaused() {
        boolean paused = false;
        for (PublisherState state : publishers.values()) {
            if (state.receivePaused) {
                paused = true;
                break;
            }
        }
        anyPaused = paused;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    private static void requireConnection(RoutingId publisherRoutingId, String connectionId) {
        Objects.requireNonNull(publisherRoutingId, "publisherRoutingId");
        if (connectionId == null || connectionId.isBlank()) {
            throw new IllegalArgumentException("connectionId is required");
        }
    }

    private static long addExact(long left, long right) {
        return Math.addExact(left, right);
    }

    public enum ReceiveKind {
        APPLICATION,
        BEACON,
        STALE_CONNECTION
    }

    private static final class PublisherState {
        private final String connectionId;
        private boolean ready;
        private long deadlineNanos;
        private boolean receivePaused;
        private long remainingNanos;

        private PublisherState(String connectionId, boolean ready, long deadlineNanos) {
            this.connectionId = connectionId;
            this.ready = ready;
            this.deadlineNanos = deadlineNanos;
        }
    }
}
