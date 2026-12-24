/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkManualElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry.Probe;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The liveness probes of one MeshNode as contacts of the execution right (§5.1). */
final class ZLinkMeshStoreContactsTest {
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration INTERVAL = Duration.ofSeconds(5);
    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private static final Duration ISOLATION = Duration.ofSeconds(60);
    private static final Instant STORE_NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final RoutingId PEER = RoutingId.from("peer");
    private static final String CONNECTION = "7";

    private final ZLinkManualElapsedTime time = new ZLinkManualElapsedTime();
    private final ZLinkStoreId store = ZLinkStoreId.random();
    private final ZLinkLocationOwnerToken token = new ZLinkLocationOwnerToken("owner", 1);
    private final ZLinkServiceLivenessRegistry liveness = new ZLinkServiceLivenessRegistry();
    private final ZLinkMeshStoreContacts contacts = new ZLinkMeshStoreContacts("mesh");
    private final ZLinkExecutionRight right =
            new ZLinkExecutionRight(time, INTERVAL, TIMEOUT, ISOLATION, true, () -> {});

    ZLinkMeshStoreContactsTest() {
        right.storeIdentified(store);
        right.leaseClaimed(right.startAttempt(), token, STORE_NOW.plus(TTL), STORE_NOW);
        right.descriptorPublished(token);
        liveness.admit(PEER, CONNECTION, 0);
    }

    /** An ACK of the probe that was sent before the stall says nothing about the time after it. */
    @Test
    void onlyTheProbeSentAfterTheStallConfirmsIt() {
        joinWithReadyPeer();
        acknowledge(liveness.tick(0).probes().getFirst().probeId(), news());
        long now = INTERVAL.toNanos();
        long beforeStall = liveness.tick(now).probes().getFirst().probeId();

        time.suspend(INTERVAL.plus(TIMEOUT).plusMillis(1));
        assertEquals(State.CLOSED, right.decision().state());
        right.leaseRenewed(right.startAttempt(), token, STORE_NOW.plus(TTL), STORE_NOW);
        List<Probe> renewed = contacts.renewProbes(liveness, now);
        assertEquals(1, renewed.size());
        long afterStall = renewed.getFirst().probeId();
        assertNotEquals(beforeStall, afterStall);

        acknowledge(beforeStall, news());
        assertEquals(State.CLOSED, right.decision().state());
        // A lost probe is repeated with the same ID, so its ACK still confirms.
        assertEquals(
                afterStall,
                liveness.tick(now + INTERVAL.toNanos()).probes().getFirst().probeId());
        acknowledge(afterStall, null);
        assertEquals(State.OPEN, right.decision().state());
        assertEquals(List.of(), contacts.renewProbes(liveness, now));
    }

    @Test
    void aConnectionThatClosedIsNoLongerWaitedFor() {
        joinWithReadyPeer();
        acknowledge(liveness.tick(0).probes().getFirst().probeId(), news());
        time.suspend(INTERVAL.plus(TIMEOUT).plusMillis(1));
        right.leaseRenewed(right.startAttempt(), token, STORE_NOW.plus(TTL), STORE_NOW);
        assertEquals(State.CLOSED, right.decision().state());
        contacts.readyPeers(Map.of());
        assertEquals(State.OPEN, right.decision().state());
    }

    /** Rule 3: a Ready peer counts only once its ACK names the same Store. */
    @Test
    void onlyAPeerOfTheSameStoreKeepsAnIsolatedHostOpen() {
        joinWithReadyPeer();
        acknowledge(1, storeTime(ZLinkStoreId.random().bytes(), STORE_NOW));
        failRenewalsFor(ISOLATION);
        assertEquals(State.CLOSED, right.decision().state());
        acknowledge(1, news());
        assertEquals(State.OPEN, right.decision().state());
    }

    @Test
    void anIncompleteStoreTimeIsNoNews() {
        joinWithReadyPeer();
        acknowledge(1, storeTime(new byte[] {1, 2, 3}, STORE_NOW));
        acknowledge(1, storeTime(store.bytes(), Instant.EPOCH));
        failRenewalsFor(ISOLATION);
        assertEquals(State.CLOSED, right.decision().state());
    }

    /** Rule 2: the time that another host had from the Store ends the lease as well. */
    @Test
    void theStoreTimeOfAnAckEndsAnExpiredLease() {
        joinWithReadyPeer();
        acknowledge(1, storeTime(store.bytes(), STORE_NOW.plus(TTL).minusMillis(1)));
        assertTrue(right.holdsLease(token));
        acknowledge(1, storeTime(store.bytes(), STORE_NOW.plus(TTL)));
        assertFalse(right.holdsLease(token));
    }

    /** A host passes on only what the Store told it, so an old time cannot circulate. */
    @Test
    void theOwnAckCarriesOnlyTheTimeOfTheStoreItself() {
        assertEquals(Optional.empty(), contacts.directNews());
        joinWithReadyPeer();
        acknowledge(1, storeTime(store.bytes(), STORE_NOW.plusSeconds(9)));
        assertEquals(Optional.of(news()), contacts.directNews());
        right.storeAnswered(new StoreNews(store, STORE_NOW.plusSeconds(1)));
        assertEquals(
                Optional.of(storeTime(store.bytes(), STORE_NOW.plusSeconds(1))),
                contacts.directNews());
    }

    /** The node connects its peers before the location runtime joins. */
    private void joinWithReadyPeer() {
        contacts.readyPeers(Map.of(PEER, CONNECTION));
        contacts.join(right);
    }

    /** As the MeshNode does it: the registry knows which confirmation the probe answers. */
    private void acknowledge(long probeId, ServiceWireV1.StoreTime time) {
        long confirmation = liveness.confirmationOf(PEER, CONNECTION, probeId);
        liveness.acknowledge(PEER, CONNECTION, probeId, 0);
        var ack = ServiceWireV1.LivenessAck.newBuilder();
        if (time != null) ack.setStoreTime(time);
        contacts.acknowledged(PEER, CONNECTION, confirmation, ack.build());
    }

    private void failRenewalsFor(Duration elapsed) {
        for (long step = 0; step < elapsed.dividedBy(INTERVAL); step++) {
            time.advance(INTERVAL);
            right.attemptUnresolved(right.startAttempt());
        }
    }

    private ServiceWireV1.StoreTime news() {
        return storeTime(store.bytes(), STORE_NOW);
    }

    private static ServiceWireV1.StoreTime storeTime(byte[] storeId, Instant storeNow) {
        return ServiceWireV1.StoreTime.newBuilder()
                .setStoreId(ByteString.copyFrom(storeId))
                .setStoreTimeMs(storeNow.toEpochMilli())
                .build();
    }
}
