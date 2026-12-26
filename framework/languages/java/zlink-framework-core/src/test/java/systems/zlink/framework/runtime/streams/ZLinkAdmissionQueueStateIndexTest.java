package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermit;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Connection;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ConnectionRef;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Delivery;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReport;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkAdmissionQueueStateIndexTest {
    private static final long EPOCH = 42L;
    private static final String NODE_A = AdmissionQueueFixture.id("node-a");
    private static final String NODE_B = AdmissionQueueFixture.id("node-b");
    private static final String NODE_C = AdmissionQueueFixture.id("node-c");

    @Test
    void multiNodeGlobalFifoOrdersPositionsAndRespectsNodeBudgets() {
        var clock = new AtomicLong(10_000);
        var state = newState(10, clock);

        var a1 = connection(NODE_A, "a1");
        var b1 = connection(NODE_B, "b1");
        var a2 = connection(NODE_A, "a2");
        var c1 = connection(NODE_C, "c1");
        var b2 = connection(NODE_B, "b2");

        assertEquals(1, state.enqueue(a1).delivery().position());
        assertEquals(2, state.enqueue(b1).delivery().position());
        assertEquals(3, state.enqueue(a2).delivery().position());
        assertEquals(4, state.enqueue(c1).delivery().position());
        assertEquals(5, state.enqueue(b2).delivery().position());

        var reportA = report(state, NODE_A, 1, 0, List.of(), List.of());
        assertEquals(Delivery.TICKET, reportA.deliveries().getFirst().kind());
        assertEquals(a1.sessionRid(), reportA.deliveries().getFirst().sessionRid());
        assertEquals(a2.sessionRid(), reportA.deliveries().get(1).sessionRid());
        assertEquals(2, reportA.deliveries().get(1).position());

        assertEquals(1, state.positionOf(b1));
        assertEquals(2, state.positionOf(a2));
        assertEquals(3, state.positionOf(c1));
        assertEquals(4, state.positionOf(b2));
        assertEquals(List.of(a1, b1, a2, c1, b2), state.waitersInOrder());
    }

    @Test
    void wallClockMovingBackwardsExpiresEachTicketAtItsOwnDeadline() {
        var clock = new AtomicLong(100_000);
        var state = newState(10, clock);
        state.seedNode(NODE_A, 1, 10, 0, 0);

        var first = connection(NODE_A, "first");
        assertEquals(Delivery.TICKET, state.enqueue(first).delivery().kind());
        long firstDeadline = 100_000 + ZLinkAdmissionQueueState.TICKET_LIFETIME_MS;

        // Move wall clock backward before issuing a second ticket.
        clock.set(90_000);
        var second = connection(NODE_A, "second");
        assertEquals(Delivery.TICKET, state.enqueue(second).delivery().kind());
        long secondDeadline = 90_000 + ZLinkAdmissionQueueState.TICKET_LIFETIME_MS;

        // Just at the earlier deadline, both remain valid.
        clock.set(secondDeadline);
        state.sweep();
        assertEquals(List.of(first, second), state.waitersInOrder());

        // Past the earlier deadline, only the second ticket expires.
        clock.set(secondDeadline + 1);
        state.sweep();
        assertEquals(List.of(first), state.waitersInOrder());
        assertNotNull(state.ticketOf(first));
        assertNull(state.ticketOf(second));

        // Past the later deadline, the first ticket expires as well.
        clock.set(firstDeadline + 1);
        state.sweep();
        assertTrue(state.waitersInOrder().isEmpty());
    }

    @Test
    void usedTicketLeavesBudgetAndExpiresAtDeadline() {
        var clock = new AtomicLong(50_000);
        var state = newState(1, clock);
        state.seedNode(NODE_A, 1, 2, 0, 0);

        var first = connection(NODE_A, "first");
        var second = connection(NODE_A, "second");
        assertEquals(Delivery.TICKET, state.enqueue(first).delivery().kind());
        assertEquals(1, state.enqueue(second).delivery().position());

        var permit = state.admitPermit(permit(first, 1));
        assertTrue(permit.granted());
        state.releasePermit(permit.permitId());

        report(
                state,
                NODE_A,
                2,
                0,
                List.of(new ConnectionRef(first.streamName(), first.sessionRid())),
                List.of());
        assertEquals(List.of(second), state.waitersInOrder());
        assertNotNull(state.ticketOf(first));
        assertNotNull(state.ticketOf(second));

        long deadline = 50_000 + ZLinkAdmissionQueueState.TICKET_LIFETIME_MS;
        clock.set(deadline);
        state.sweep();
        assertNotNull(state.ticketOf(first));

        clock.set(deadline + 1);
        state.sweep();
        assertNull(state.ticketOf(first));
        assertNull(state.ticketOf(second));
        assertFalse(state.admitPermit(permit(first, 2)).granted());
    }

    @Test
    void deniedWaiterMovesInFrontOfSameNodeWaiterWithTicket() {
        var clock = new AtomicLong(10_000);
        var state = newState(1, clock);

        var b1 = connection(NODE_B, "b1");
        var a1 = connection(NODE_A, "a1");
        var a2 = connection(NODE_A, "a2");
        state.enqueue(b1);
        state.enqueue(a1);
        state.enqueue(a2);
        state.seedTicket(a1);
        state.seedTicket(a2);
        state.seedPermit(9001, NODE_B, 1, "owner", 1, 0);

        assertFalse(state.admitPermit(permit(a2, 1)).granted());
        assertEquals(List.of(b1, a2, a1), state.waitersInOrder());
        assertNull(state.ticketOf(a2));
        assertEquals(2, state.enqueue(a2).delivery().position());
    }

    @Test
    void deniedWaiterWithNoOtherSameNodeWaiterMovesToBack() {
        var clock = new AtomicLong(10_000);
        var state = newState(1, clock);

        var a1 = connection(NODE_A, "a1");
        var b1 = connection(NODE_B, "b1");
        var b2 = connection(NODE_B, "b2");
        state.enqueue(a1);
        state.enqueue(b1);
        state.enqueue(b2);
        state.seedTicket(a1);
        state.seedPermit(9002, NODE_B, 1, "owner", 1, 0);

        assertFalse(state.admitPermit(permit(a1, 1)).granted());
        assertEquals(List.of(b1, b2, a1), state.waitersInOrder());
        assertEquals(3, state.enqueue(a1).delivery().position());
    }

    @Test
    void deniedWaiterAheadOfSameNodePeerReturnsBeforePeer() {
        var clock = new AtomicLong(10_000);
        var state = newState(1, clock);

        var a1 = connection(NODE_A, "a1");
        var b1 = connection(NODE_B, "b1");
        var a2 = connection(NODE_A, "a2");
        state.enqueue(a1);
        state.enqueue(b1);
        state.enqueue(a2);
        state.seedTicket(a1);
        state.seedPermit(9003, NODE_B, 1, "owner", 1, 0);

        assertFalse(state.admitPermit(permit(a1, 1)).granted());
        assertEquals(List.of(b1, a1, a2), state.waitersInOrder());
        assertEquals(2, state.enqueue(a1).delivery().position());

        // Consecutive denial on the same connection keeps it before its peer.
        state.seedTicket(a1);
        assertFalse(state.admitPermit(permit(a1, 2)).granted());
        assertEquals(List.of(b1, a1, a2), state.waitersInOrder());
        assertEquals(2, state.enqueue(a1).delivery().position());
    }

    @Test
    void repeatedEnqueueIsIdempotentForHeadMiddleTailAndTicketHolders() {
        var clock = new AtomicLong(10_000);
        var state = newState(1, clock);

        var first = connection(NODE_A, "first");
        var second = connection(NODE_B, "second");
        var third = connection(NODE_C, "third");

        assertEquals(1, state.enqueue(first).delivery().position());
        assertEquals(2, state.enqueue(second).delivery().position());
        assertEquals(3, state.enqueue(third).delivery().position());

        assertEquals(1, state.enqueue(first).delivery().position());
        assertEquals(2, state.enqueue(second).delivery().position());
        assertEquals(3, state.enqueue(third).delivery().position());
        assertEquals(List.of(first, second, third), state.waitersInOrder());

        String ticket = state.seedTicket(first);
        var reply = state.enqueue(first);
        assertEquals(Delivery.TICKET, reply.delivery().kind());
        assertEquals(ticket, reply.delivery().ticket());
        assertEquals(1, state.enqueue(second).delivery().position());
        assertEquals(2, state.enqueue(third).delivery().position());
    }

    @Test
    void largeQueuePreservesFifoPositionsAndDeletionConsistency() {
        int count = 40_000;
        String[] nodes = {NODE_A, NODE_B, NODE_C};
        var clock = new AtomicLong(1_000_000);
        var state = newState(100, clock);

        var created = new ArrayList<Connection>(count);
        for (int i = 0; i < count; i++) {
            var connection = connection(nodes[i % nodes.length], "s-" + i);
            created.add(connection);
            var reply = state.enqueue(connection);
            assertEquals(i + 1, reply.delivery().position());
        }
        assertEquals(count, state.waitersInOrder().size());

        // Remove every other waiter via endedSessions across the three nodes.
        for (int nodeIndex = 0; nodeIndex < nodes.length; nodeIndex++) {
            var ended = new ArrayList<ConnectionRef>();
            for (int i = nodeIndex; i < count; i += nodes.length) {
                if (i % 2 == 0) {
                    var c = created.get(i);
                    ended.add(new ConnectionRef(c.streamName(), c.sessionRid()));
                }
            }
            report(state, nodes[nodeIndex], 0, 0, List.of(), ended);
        }

        int remaining = count / 2;
        assertEquals(remaining, state.waitersInOrder().size());
        assertEquals(1, state.positionOf(created.get(1)));
        assertEquals(remaining, state.positionOf(created.get(count - 1)));
        assertEquals(-1, state.positionOf(created.get(0)));

        // Re-enqueueing an existing middle waiter reports its updated FIFO position.
        int middleOdd = (count / 2) | 1;
        assertEquals(
                (middleOdd / 2) + 1, state.enqueue(created.get(middleOdd)).delivery().position());
    }

    private static ZLinkAdmissionQueueState newState(int globalLimit, AtomicLong clock) {
        return new ZLinkAdmissionQueueState(
                new ZLinkAdmissionTickets(AdmissionQueueFixture.KEY, null),
                globalLimit,
                clock::get,
                EPOCH);
    }

    private static Connection connection(String node, String session) {
        return new Connection(node, 1L, "login", AdmissionQueueFixture.id(session));
    }

    private static AdmitPermit permit(Connection connection, long seq) {
        return new AdmitPermit(
                connection.nodeRid(),
                connection.nodeLifecycleGeneration(),
                "owner",
                1L,
                connection.streamName(),
                connection.sessionRid(),
                EPOCH,
                seq);
    }

    private static ZLinkAdmissionQueueMessages.NodeReportReply report(
            ZLinkAdmissionQueueState state,
            String node,
            int limit,
            int inFlight,
            List<ConnectionRef> used,
            List<ConnectionRef> ended) {
        return state.report(
                        new NodeReport(node, 1L, limit, inFlight, used, ended, List.of(), 0L),
                        owners -> CompletableFuture.completedFuture(null))
                .toCompletableFuture()
                .join();
    }
}
