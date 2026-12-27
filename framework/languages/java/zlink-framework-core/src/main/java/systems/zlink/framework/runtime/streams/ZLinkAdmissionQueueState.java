package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermit;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Connection;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ConnectionRef;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Delivery;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.EnqueueReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReport;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReportReply;

import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Memory of one queue Instance Spot incarnation (Authentication Admission §3.5.1-§3.5.3): epoch,
 * waiters, node budgets and global-limit permits. The Instance Spot execution gate owns state
 * access, including the continuations of asynchronous lease checks.
 */
final class ZLinkAdmissionQueueState {
    static final long TICKET_LIFETIME_MS = 30_000;
    static final long REPORT_VALIDITY_MS = 3_000;
    static final long POSITION_PUSH_MS = 5_000;
    private static final long ESTIMATE_WINDOW_MS = 30_000;
    private static final long MAX_ESTIMATE_MS = Integer.MAX_VALUE;
    private static final Base64.Decoder DECODER = Base64.getUrlDecoder();
    private static final SecureRandom RANDOM = new SecureRandom();

    /** AdmitPermit outcome; a refusal reaches the node as the unavailable result. */
    record PermitResult(boolean granted, long permitId) {}

    private record NodeKey(String nodeRid, long generation) {}

    /**
     * Immutable position key in the mesh-wide queue. A waiter returned in front of another waiter
     * of the same node takes that waiter's arrival and a lower returned value.
     */
    private record Order(long arrival, long returned) implements Comparable<Order> {
        @Override
        public int compareTo(Order other) {
            int byArrival = Long.compare(this.arrival, other.arrival);
            return byArrival != 0 ? byArrival : Long.compare(this.returned, other.returned);
        }
    }

    /** Immutable expiration index key ordered by ticket expiry time, then queue order. */
    private record ExpiryKey(long expiresAtMs, Order order) implements Comparable<ExpiryKey> {
        @Override
        public int compareTo(ExpiryKey other) {
            int byExpiry = Long.compare(this.expiresAtMs, other.expiresAtMs);
            return byExpiry != 0 ? byExpiry : this.order.compareTo(other.order);
        }
    }

    private static final class Node {
        int limit;
        int inFlight;
        long reportedAtMs = Long.MIN_VALUE;
        int issuedSinceReport;
    }

    private static final class NodeQueue {
        final TreeSet<Order> present = new TreeSet<>();
        final TreeSet<Order> withoutTicket = new TreeSet<>();
    }

    private enum TicketDelivery {
        PENDING,
        PUSHED,
        USED
    }

    private static final class Entry {
        final Connection waiter;
        final NodeKey node;
        Order order;
        String ticket;
        long ticketExpiresAtMs;
        TicketDelivery ticketDelivery = TicketDelivery.PENDING;
        long lastPushedPosition = -1;
        long lastPushedEstimate = -1;
        long lastPushedAtMs = Long.MIN_VALUE;

        Entry(Connection waiter, Order order) {
            this.waiter = waiter;
            this.node = new NodeKey(waiter.nodeRid(), waiter.nodeLifecycleGeneration());
            this.order = order;
        }
    }

    private record Permit(NodeKey node, String ownerId, long leaseGeneration, long requestSeq) {}

    private final ZLinkAdmissionTickets tickets;
    private final Integer globalLimit;
    private final LongSupplier wallClockMs;
    private final long epoch;
    // link() and unlink() are the only writers of waiters and every secondary index below.
    private final TreeMap<Order, Entry> waiters = new TreeMap<>();
    private final Map<Connection, Entry> byConnection = new HashMap<>();
    private final Map<NodeKey, NodeQueue> nodeQueues = new HashMap<>();
    private final TreeSet<ExpiryKey> expirations = new TreeSet<>();
    private long lastOrder;
    private long ticketlessCount;
    private long ticketedQueuedCount;
    private final Map<NodeKey, Node> nodes = new HashMap<>();
    private final ArrayDeque<Long> issuedAtMs = new ArrayDeque<>();
    private final Map<Long, Permit> permits = new HashMap<>();

    ZLinkAdmissionQueueState(
            ZLinkAdmissionTickets tickets,
            Integer globalLimit,
            LongSupplier wallClockMs,
            long epoch) {
        this.tickets = tickets;
        this.globalLimit = globalLimit;
        this.wallClockMs = wallClockMs;
        this.epoch = epoch;
    }

    /** A non-zero 64-bit epoch from the CSPRNG (§3.5.1). */
    static long newEpoch() {
        long value;
        do {
            value = RANDOM.nextLong();
        } while (value == 0);
        return value;
    }

    long epoch() {
        return epoch;
    }

    /** {@code ceil(position * 1000 / r)} with r = tickets issued in the last 30 s / 30 (§3.5.3). */
    static long estimatedWaitMs(long position, long ticketsLast30Seconds) {
        long estimate =
                ticketsLast30Seconds <= 0
                        ? position * 1000
                        : Math.ceilDiv(position * 1000 * 30, ticketsLast30Seconds);
        return Math.min(estimate, MAX_ESTIMATE_MS);
    }

    CompletionStage<NodeReportReply> report(
            NodeReport report,
            Function<Set<Map.Entry<String, Long>>, CompletionStage<Void>> reclaimEndedLeases) {
        long now = wallClockMs.getAsLong();
        sweepExpired(now);
        NodeKey key = new NodeKey(report.nodeRid(), report.nodeLifecycleGeneration());
        Node node = nodes.computeIfAbsent(key, ignored -> new Node());
        node.limit = report.limit();
        node.inFlight = report.inFlight();
        node.reportedAtMs = now;
        node.issuedSinceReport = 0;
        for (ConnectionRef used : report.usedTickets()) {
            Connection connection = waiter(key, used);
            Entry entry = byConnection.get(connection);
            if (entry == null) {
                continue;
            }
            if (entry.ticket == null) {
                remove(entry);
            } else {
                markUsed(entry);
            }
        }
        for (ConnectionRef ended : report.endedSessions()) {
            Entry entry = byConnection.get(waiter(key, ended));
            if (entry != null) {
                remove(entry);
            }
        }
        reclaimMissingPermits(key, report);

        if (!permits.isEmpty() && reportBlockedByGlobalCap(key, node, now)) {
            return reclaimEndedLeases.apply(permitOwners()).thenApply(ignored -> finishReport(key));
        }
        return CompletableFuture.completedFuture(finishReport(key, node, now));
    }

    private NodeReportReply finishReport(NodeKey key) {
        long now = wallClockMs.getAsLong();
        sweepExpired(now);
        return finishReport(key, nodes.get(key), now);
    }

    private NodeReportReply finishReport(NodeKey key, Node node, long now) {
        issue(key, node, now);
        List<Delivery> pushes = new ArrayList<>();
        int position = 0;
        for (Entry entry : waiters.values()) {
            // position counts the ticketless waiters ahead plus one (§3.5.3).
            if (entry.ticket == null) {
                position++;
            }
            if (!entry.node.equals(key)) {
                continue;
            }
            Delivery push = pushFor(entry, position, now);
            if (push != null) {
                pushes.add(push);
            }
        }
        return new NodeReportReply(epoch, pushes);
    }

    /** Enqueue is idempotent per connection identity (§3.5.3). */
    EnqueueReply enqueue(Connection waiter) {
        long now = wallClockMs.getAsLong();
        sweepExpired(now);
        Entry entry = byConnection.get(waiter);
        if (entry == null) {
            entry = add(waiter);
        }
        NodeKey key = entry.node;
        Node node = nodes.get(key);
        if (node != null) {
            issue(key, node, now);
        }
        if (entry.ticket != null) {
            if (entry.ticketDelivery == TicketDelivery.PENDING) {
                entry.ticketDelivery = TicketDelivery.PUSHED;
            }
            return new EnqueueReply(
                    epoch,
                    new Delivery(
                            waiter.streamName(),
                            waiter.sessionRid(),
                            Delivery.TICKET,
                            null,
                            null,
                            entry.ticket,
                            (int) (entry.ticketExpiresAtMs - now)));
        }
        long position = positionOf(waiter);
        long estimate = estimate(position, now);
        entry.lastPushedPosition = position;
        entry.lastPushedEstimate = estimate;
        entry.lastPushedAtMs = now;
        return new EnqueueReply(
                epoch,
                new Delivery(
                        waiter.streamName(),
                        waiter.sessionRid(),
                        Delivery.POSITION,
                        (int) position,
                        (int) estimate,
                        null,
                        null));
    }

    PermitResult admitPermit(AdmitPermit request) {
        long now = wallClockMs.getAsLong();
        Connection key =
                new Connection(
                        request.nodeRid(),
                        request.nodeLifecycleGeneration(),
                        request.streamName(),
                        request.sessionRid());
        Entry holder = byConnection.get(key);
        // Only a connection that holds a valid ticket (issued, unexpired, not invalidated) is
        // considered for a permit (§3.5.3).
        if (holder == null || holder.ticket == null || now > holder.ticketExpiresAtMs) {
            return new PermitResult(false, 0);
        }
        if (request.epoch() != epoch || permitLimitReached()) {
            returnWaiterToNodeFront(holder);
            return new PermitResult(false, 0);
        }
        long id;
        do {
            id = RANDOM.nextLong();
        } while (id == 0 || permits.containsKey(id));
        permits.put(
                id,
                new Permit(
                        new NodeKey(request.nodeRid(), request.nodeLifecycleGeneration()),
                        request.ownerId(),
                        request.leaseGeneration(),
                        request.requestSeq()));
        return new PermitResult(true, id);
    }

    /** A denied connection loses its ticket and goes back to the front of its node FIFO. */
    private void returnWaiterToNodeFront(Entry denied) {
        unlink(denied);
        denied.ticket = null;
        denied.ticketDelivery = TicketDelivery.PENDING;
        denied.lastPushedAtMs = Long.MIN_VALUE;
        NodeQueue queue = nodeQueues.get(denied.node);
        if (queue != null) {
            Order firstOther = queue.present.first();
            denied.order = new Order(firstOther.arrival(), - ++lastOrder);
        } else {
            denied.order = new Order(++lastOrder, 0);
        }
        link(denied);
    }

    void releasePermit(long permitId) {
        permits.remove(permitId);
    }

    /** The node owner lease ended: every permit it held is reclaimed (§3.5.3). */
    void ownerLeaseEnded(String ownerId, long leaseGeneration) {
        permits.values()
                .removeIf(
                        permit ->
                                permit.ownerId().equals(ownerId)
                                        && permit.leaseGeneration() == leaseGeneration);
    }

    private boolean reportBlockedByGlobalCap(NodeKey key, Node node, long now) {
        NodeQueue queue = nodeQueues.get(key);
        long ticketless = queue == null ? 0 : queue.withoutTicket.size();
        return globalCap() < Math.min(budget(node, now), ticketless);
    }

    Set<Map.Entry<String, Long>> ownersToCheckForAdmit() {
        return permitLimitReached() ? permitOwners() : Set.of();
    }

    private boolean permitLimitReached() {
        return globalLimit != null && permits.size() >= globalLimit;
    }

    /** Owner leases that currently hold at least one permit, for the liveness sweep. */
    private Set<Map.Entry<String, Long>> permitOwners() {
        Set<Map.Entry<String, Long>> owners = new HashSet<>();
        permits.values()
                .forEach(
                        permit ->
                                owners.add(Map.entry(permit.ownerId(), permit.leaseGeneration())));
        return owners;
    }

    int runningPermits() {
        return permits.size();
    }

    List<Connection> waitersInOrder() {
        return waiters.values().stream()
                .filter(entry -> entry.ticketDelivery != TicketDelivery.USED)
                .map(entry -> entry.waiter)
                .toList();
    }

    long positionOf(Connection waiter) {
        Entry target = byConnection.get(waiter);
        if (target == null) {
            return -1;
        }
        long behind = 0;
        for (Entry candidate : waiters.tailMap(target.order, false).descendingMap().values()) {
            if (candidate.ticket == null) {
                behind++;
            }
        }
        return ticketlessCount - behind;
    }

    int budget(String nodeRid, long generation) {
        Node node = nodes.get(new NodeKey(nodeRid, generation));
        return node == null ? 0 : Math.min(budget(node, wallClockMs.getAsLong()), globalCap());
    }

    String ticketOf(Connection waiter) {
        Entry entry = byConnection.get(waiter);
        return entry == null ? null : entry.ticket;
    }

    /** Sets a node's last report as if it arrived now; conformance setup only. */
    void seedNode(String nodeRid, long generation, int limit, int inFlight, int issuedSinceReport) {
        Node node = nodes.computeIfAbsent(new NodeKey(nodeRid, generation), ignored -> new Node());
        node.limit = limit;
        node.inFlight = inFlight;
        node.reportedAtMs = wallClockMs.getAsLong();
        node.issuedSinceReport = issuedSinceReport;
    }

    /** Seeds a permit that a node already holds; conformance setup only. */
    void seedPermit(
            long id,
            String nodeRid,
            long generation,
            String ownerId,
            long leaseGeneration,
            long requestSeq) {
        permits.put(
                id,
                new Permit(new NodeKey(nodeRid, generation), ownerId, leaseGeneration, requestSeq));
    }

    /** Issues tickets to a node's waiters now, in enqueue order within the node's budget. */
    List<Connection> issueNow(String nodeRid, long generation) {
        long now = wallClockMs.getAsLong();
        NodeKey key = new NodeKey(nodeRid, generation);
        Node node = nodes.get(key);
        return node == null ? List.of() : issue(key, node, now);
    }

    /** Gives a waiting connection a ticket as if issued earlier; conformance setup only. */
    String seedTicket(Connection waiter) {
        Entry entry = byConnection.get(waiter);
        if (entry == null) {
            entry = add(waiter);
        }
        unlink(entry);
        entry.ticketExpiresAtMs = wallClockMs.getAsLong() + TICKET_LIFETIME_MS;
        entry.ticket = tickets.issue(connection(waiter), entry.ticketExpiresAtMs, epoch);
        link(entry);
        return entry.ticket;
    }

    void sweep() {
        sweepExpired(wallClockMs.getAsLong());
    }

    /** Global-limit part of the ticket budget (§3.5.3): limit - permits - unused tickets. */
    private int globalCap() {
        if (globalLimit == null) {
            return Integer.MAX_VALUE;
        }
        return (int) Math.max(0, globalLimit - permits.size() - ticketedQueuedCount);
    }

    private int budget(Node node, long now) {
        if (now - node.reportedAtMs > REPORT_VALIDITY_MS) {
            return 0;
        }
        return Math.max(0, node.limit - node.inFlight - node.issuedSinceReport);
    }

    private List<Connection> issue(NodeKey key, Node node, long now) {
        List<Connection> issued = new ArrayList<>();
        int budget = Math.min(budget(node, now), globalCap());
        while (budget > 0) {
            NodeQueue queue = nodeQueues.get(key);
            if (queue == null || queue.withoutTicket.isEmpty()) {
                break;
            }
            Entry entry = waiters.get(queue.withoutTicket.first());
            long expiresAtMs = now + TICKET_LIFETIME_MS;
            String ticket = tickets.issue(connection(entry.waiter), expiresAtMs, epoch);
            setTicket(entry, ticket, expiresAtMs);
            node.issuedSinceReport++;
            issuedAtMs.addLast(now);
            budget--;
            issued.add(entry.waiter);
        }
        return issued;
    }

    private Delivery pushFor(Entry entry, long position, long now) {
        Connection waiter = entry.waiter;
        if (entry.ticket != null) {
            if (entry.ticketDelivery != TicketDelivery.PENDING) {
                return null;
            }
            entry.ticketDelivery = TicketDelivery.PUSHED;
            return new Delivery(
                    waiter.streamName(),
                    waiter.sessionRid(),
                    Delivery.TICKET,
                    null,
                    null,
                    entry.ticket,
                    (int) (entry.ticketExpiresAtMs - now));
        }
        long estimate = estimate(position, now);
        if (position == entry.lastPushedPosition
                && estimate == entry.lastPushedEstimate
                && now - entry.lastPushedAtMs < POSITION_PUSH_MS) {
            return null;
        }
        entry.lastPushedPosition = position;
        entry.lastPushedEstimate = estimate;
        entry.lastPushedAtMs = now;
        return new Delivery(
                waiter.streamName(),
                waiter.sessionRid(),
                Delivery.POSITION,
                (int) position,
                (int) estimate,
                null,
                null);
    }

    private long estimate(long position, long now) {
        while (!issuedAtMs.isEmpty() && now - issuedAtMs.peekFirst() > ESTIMATE_WINDOW_MS) {
            issuedAtMs.removeFirst();
        }
        return estimatedWaitMs(position, issuedAtMs.size());
    }

    private void sweepExpired(long now) {
        while (!expirations.isEmpty()) {
            ExpiryKey first = expirations.first();
            if (now <= first.expiresAtMs()) {
                break;
            }
            remove(waiters.get(first.order()));
        }
    }

    private Entry add(Connection waiter) {
        Entry entry = new Entry(waiter, new Order(++lastOrder, 0));
        link(entry);
        return entry;
    }

    private void remove(Entry entry) {
        unlink(entry);
    }

    private void setTicket(Entry entry, String ticket, long expiresAtMs) {
        unlink(entry);
        entry.ticketExpiresAtMs = expiresAtMs;
        entry.ticket = ticket;
        entry.ticketDelivery = TicketDelivery.PENDING;
        link(entry);
    }

    private void markUsed(Entry entry) {
        unlink(entry);
        entry.ticketDelivery = TicketDelivery.USED;
        link(entry);
    }

    private void link(Entry entry) {
        waiters.put(entry.order, entry);
        byConnection.put(entry.waiter, entry);
        NodeQueue queue = nodeQueues.computeIfAbsent(entry.node, ignored -> new NodeQueue());
        queue.present.add(entry.order);
        if (entry.ticket == null) {
            queue.withoutTicket.add(entry.order);
            ticketlessCount++;
        } else {
            expirations.add(new ExpiryKey(entry.ticketExpiresAtMs, entry.order));
            if (entry.ticketDelivery != TicketDelivery.USED) {
                ticketedQueuedCount++;
            }
        }
    }

    private void unlink(Entry entry) {
        waiters.remove(entry.order);
        byConnection.remove(entry.waiter);
        NodeQueue queue = nodeQueues.get(entry.node);
        if (queue != null) {
            queue.present.remove(entry.order);
            if (entry.ticket == null) {
                queue.withoutTicket.remove(entry.order);
                ticketlessCount--;
            } else {
                expirations.remove(new ExpiryKey(entry.ticketExpiresAtMs, entry.order));
                if (entry.ticketDelivery != TicketDelivery.USED) {
                    ticketedQueuedCount--;
                }
            }
            if (queue.present.isEmpty()) {
                nodeQueues.remove(entry.node);
            }
        }
    }

    private void reclaimMissingPermits(NodeKey key, NodeReport report) {
        Set<Long> held = new HashSet<>(report.heldPermits());
        permits.entrySet()
                .removeIf(
                        entry ->
                                entry.getValue().node().equals(key)
                                        && entry.getValue().requestSeq()
                                                <= report.resolvedRequestSeq()
                                        && !held.contains(entry.getKey()));
    }

    private static Connection waiter(NodeKey node, ConnectionRef ref) {
        return new Connection(
                node.nodeRid(), node.generation(), ref.streamName(), ref.sessionRid());
    }

    static ZLinkAdmissionTickets.TicketConnection connection(Connection waiter) {
        return new ZLinkAdmissionTickets.TicketConnection(
                DECODER.decode(waiter.nodeRid()),
                waiter.nodeLifecycleGeneration(),
                waiter.streamName(),
                DECODER.decode(waiter.sessionRid()));
    }
}
