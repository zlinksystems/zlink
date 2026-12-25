/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.Admission;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.Attempt;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.PeerConnection;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Location runtime §5.1 with the default times of §5 and a clock the test moves. */
final class ZLinkExecutionRightTest {
    private static final Duration INTERVAL = Duration.ofSeconds(5);
    private static final Duration RENEW_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration ISOLATION = Duration.ofSeconds(60);
    // The unit of a Store time, and that of the clock of this host.
    private static final Duration MILLI = Duration.ofMillis(1);
    private static final Duration NANO = Duration.ofNanos(1);
    private static final Instant STORE_START = Instant.parse("2026-12-25T00:00:00Z");
    private static final ZLinkStoreId STORE = new ZLinkStoreId(1, 2);
    private static final ZLinkStoreId OTHER_STORE = new ZLinkStoreId(1, 3);
    private static final ZLinkLocationOwnerToken TOKEN = new ZLinkLocationOwnerToken("owner", 7);
    private static final ZLinkLocationOwnerToken NEXT_TOKEN =
            new ZLinkLocationOwnerToken("owner", 8);
    private static final PeerConnection PEER = connection("peer", "1");

    private final ZLinkManualElapsedTime clock = new ZLinkManualElapsedTime();
    private ZLinkExecutionRight right = create(true, () -> {});
    private Duration sinceStart = Duration.ZERO;

    // Opening and claiming

    @Test
    void theFirstClaimStaysClosedUntilItsDescriptorIsPublished() {
        assertEquals(Admission.PAUSED, right.check(0));
        right.storeIdentified(STORE);
        claim(TOKEN);
        assertEquals(Admission.PAUSED, right.check(0));

        right.descriptorPublished(NEXT_TOKEN);
        assertEquals(Admission.PAUSED, right.check(0), "another lease was published");

        right.descriptorPublished(TOKEN);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    /** A closed host still holds its lease; only an ended lease is not held. */
    @Test
    void theLeaseIsHeldUntilTheStoreShowsItsEnd() {
        right.storeIdentified(STORE);
        claim(TOKEN);
        assertTrue(right.holdsLease(TOKEN));
        assertFalse(right.isDescriptorPublished(TOKEN));
        assertFalse(right.holdsLease(NEXT_TOKEN));
        right.descriptorPublished(TOKEN);
        assertTrue(right.isDescriptorPublished(TOKEN));

        stall();
        assertEquals(State.CLOSED, right.decision().state());
        assertTrue(right.holdsLease(TOKEN));
        right.renewalRefused(right.startAttempt(), TOKEN);
        assertFalse(right.holdsLease(TOKEN));
        assertFalse(right.isDescriptorPublished(TOKEN));
    }

    /** The relocation source waits for a receipt no longer than this (§9). */
    @Test
    void theTimeLeftOfALeaseCountsFromItsLastRenewal() {
        open();
        advance(INTERVAL);
        assertEquals(Optional.of(TTL.minus(INTERVAL)), right.leaseTimeLeft(TOKEN));
        assertEquals(Optional.empty(), right.leaseTimeLeft(NEXT_TOKEN));
        renew(TOKEN, STORE_START.plus(INTERVAL));
        assertEquals(Optional.of(TTL), right.leaseTimeLeft(TOKEN));
        clock.suspend(TTL.plusSeconds(1));
        assertEquals(Optional.of(Duration.ZERO), right.leaseTimeLeft(TOKEN));
        right.leaseLost(TOKEN);
        assertEquals(Optional.empty(), right.leaseTimeLeft(TOKEN));
    }

    @Test
    void aWaitEndsWithWhicheverClockIsFirst() {
        var point = clock.now().plus(INTERVAL);
        assertEquals(INTERVAL, clock.timeUntil(point));
        clock.suspend(Duration.ofSeconds(2));
        assertEquals(INTERVAL.minusSeconds(2), clock.timeUntil(point));
        clock.moveWallClock(Duration.ofHours(-1));
        assertEquals(INTERVAL, clock.timeUntil(point));
        clock.advance(INTERVAL);
        assertEquals(Duration.ZERO, clock.timeUntil(point));
        assertTrue(clock.hasReached(point));
    }

    // Store outage

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aStoppedStoreNeverClosesAHostWithACompanion(boolean answered) {
        openWithCompanion();
        for (int attempts = 0; attempts < 120; attempts++) {
            advance(INTERVAL);
            var attempt = right.startAttempt();
            // A refused connection ends at once. A silent Store is still pending here.
            if (answered) right.attemptUnresolved(attempt);
            news(PEER, STORE, STORE_START);
            assertEquals(Admission.ALLOWED, right.check(0), () -> "after " + sinceStart);
        }
        // Store time stood still, so the same lease is renewed.
        renew(TOKEN, STORE_START.plusSeconds(1));
        assertEquals(Admission.ALLOWED, right.check(0));
        assertEquals(0, right.decision().term());
    }

    @Test
    void aHostThatCreatesNoObjectsNeverClosesAlone() {
        right = create(false, () -> {});
        open();
        loseStoreFor(Duration.ofMinutes(10));
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    // Rule 1

    @Test
    void aRefusedRenewalDiscardsAndANewClaimOpensOnlyNewObjects() {
        openWithCompanion();
        advance(INTERVAL);
        right.renewalRefused(right.startAttempt(), TOKEN);
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(State.CLOSED, right.decision().state());

        claim(NEXT_TOKEN);
        long current = right.decision().term();
        assertEquals(1, current);
        assertEquals(Admission.PAUSED, right.check(current));
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.PAUSED, right.check(current), "a late publication of the old lease");
        right.descriptorPublished(NEXT_TOKEN);
        assertEquals(Admission.ALLOWED, right.check(current));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void anExactReadOfAnotherTokenDiscardsOnlyTheLeaseItNames() {
        openWithCompanion();
        right.leaseLost(NEXT_TOKEN);
        assertEquals(Admission.ALLOWED, right.check(0));
        right.leaseLost(TOKEN);
        assertEquals(Admission.DISCARDED, right.check(0));
        right.leaseLost(TOKEN);
        assertEquals(1, right.decision().term());
    }

    @Test
    void aClaimOfAnotherTokenDiscardsObjectsOfTheOldLease() {
        openWithCompanion();
        claim(NEXT_TOKEN);
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(1, right.decision().term());
    }

    @Test
    void aLateAnswerToAnOlderClaimDoesNotReplaceTheNewerLease() {
        openWithCompanion();
        var older = right.startAttempt();
        claim(NEXT_TOKEN);
        right.descriptorPublished(NEXT_TOKEN);
        right.leaseClaimed(older, TOKEN, STORE_START.plus(TTL), STORE_START);
        assertEquals(Admission.ALLOWED, right.check(1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aLateAnswerToAnOlderClaimDoesNotReviveALeaseThatWasLostSince(boolean refused) {
        right.storeIdentified(STORE);
        var older = right.startAttempt();
        claim(NEXT_TOKEN);
        right.descriptorPublished(NEXT_TOKEN);
        if (refused) right.renewalRefused(right.startAttempt(), NEXT_TOKEN);
        else right.leaseLost(NEXT_TOKEN);

        right.leaseClaimed(older, TOKEN, STORE_START.plus(TTL), STORE_START);
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.PAUSED, right.check(1), "the older claim must not open the host");

        claim(TOKEN);
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.ALLOWED, right.check(1), "a claim started later opens it");
    }

    // Rule 2

    @Test
    void newsOfTheExpiryDiscards() {
        openWithCompanion();
        news(PEER, STORE, STORE_START.plus(TTL).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        news(PEER, STORE, STORE_START.plus(TTL));
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(State.CLOSED, right.decision().state());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anUnresolvedRenewalPostponesTheExpiryToItsOwn(boolean ended) {
        openWithCompanion();
        advance(INTERVAL);
        unresolved(ended);
        advance(INTERVAL);
        // Exactly ten seconds after the start of the last successful renewal.
        unresolved(ended);

        news(PEER, STORE, STORE_START.plusSeconds(43).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        news(PEER, STORE, STORE_START.plusSeconds(43));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void aRenewalStartedAfterTenSecondsDoesNotPostponeTheExpiry() {
        openWithCompanion();
        advance(INTERVAL);
        unresolved(true);
        advance(INTERVAL.plus(NANO));
        unresolved(true);

        // The renewal at five seconds still counts: 30 + 5 + 3.
        news(PEER, STORE, STORE_START.plusSeconds(38).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        news(PEER, STORE, STORE_START.plusSeconds(38));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void aSuccessfulRenewalForgetsTheUnresolvedOnes() {
        openWithCompanion();
        advance(INTERVAL);
        unresolved(true);
        advance(INTERVAL);
        renew(TOKEN, STORE_START.plusSeconds(10));

        news(PEER, STORE, STORE_START.plusSeconds(40).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        news(PEER, STORE, STORE_START.plusSeconds(40));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void anOlderAnswerDoesNotReplaceANewerRenewal() {
        openWithCompanion();
        advance(INTERVAL);
        var first = right.startAttempt();
        advance(INTERVAL);
        renew(TOKEN, STORE_START.plusSeconds(10));
        right.leaseRenewed(
                first, TOKEN, STORE_START.plusSeconds(5).plus(TTL), STORE_START.plusSeconds(5));

        news(PEER, STORE, STORE_START.plusSeconds(39));
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void theAnswerOfAnOlderAttemptLeavesTheNewerOneUnresolved() {
        openWithCompanion();
        advance(INTERVAL);
        var first = right.startAttempt();
        advance(INTERVAL);
        right.startAttempt();
        right.leaseRenewed(
                first, TOKEN, STORE_START.plusSeconds(5).plus(TTL), STORE_START.plusSeconds(5));

        // 35 + 5 + 3.
        news(PEER, STORE, STORE_START.plusSeconds(43).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        news(PEER, STORE, STORE_START.plusSeconds(43));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void newsOfAnotherStoreNeitherExpiresTheLeaseNorMakesACompanion() {
        open();
        right.peerReady(PEER);
        news(PEER, OTHER_STORE, STORE_START.plus(Duration.ofDays(1)));
        assertEquals(Admission.ALLOWED, right.check(0));
        assertFalse(right.hasStoreTimeReached(STORE_START.plusSeconds(1)));

        loseStoreUntil(ISOLATION);
        assertEquals(Admission.PAUSED, right.check(0));
    }

    @Test
    void lateNewsOfAClosedConnectionStillCountsAsStoreTimeButNotAsACompanion() {
        openWithCompanion();
        right.peerClosed(PEER);
        news(PEER, STORE, STORE_START.plusSeconds(20));
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(20)));
        news(PEER, STORE, STORE_START.plusSeconds(20));
        news(PEER, STORE, STORE_START.plusSeconds(10));
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(20)));

        loseStoreUntil(ISOLATION);
        assertEquals(Admission.PAUSED, right.check(0));
        news(PEER, STORE, STORE_START.plus(TTL).plusSeconds(13));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    // Rule 3

    /** §5.1: a companion has given news of this Store once on its current connection. */
    @Test
    void aCompanionThatMovesToAnotherStoreStaysACompanionUntilItDisconnects() {
        openWithCompanion();
        news(PEER, OTHER_STORE, STORE_START);
        loseStoreUntil(ISOLATION);
        assertEquals(Admission.ALLOWED, right.check(0));

        var confirming = stall();
        assertTrue(right.confirmation().orElseThrow().unanswered().contains(PEER));
        right.attemptUnresolved(confirming);
        assertEquals(Admission.PAUSED, right.check(0), "its answer is awaited like before");
        right.peerClosed(PEER);
        assertEquals(Admission.PAUSED, right.check(0), "nobody is left");
    }

    @Test
    void newsOfTheNextStoreMakesACompanionBeforeThisHostUsesThatStore() {
        openWithCompanion();
        news(PEER, OTHER_STORE, STORE_START.plusSeconds(3));
        assertFalse(right.hasStoreTimeReached(STORE_START.plusSeconds(3)));

        right.storeIdentified(OTHER_STORE);
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(3)));
        claim(NEXT_TOKEN);
        right.descriptorPublished(NEXT_TOKEN);
        loseStoreFor(ISOLATION);
        assertEquals(Admission.ALLOWED, right.check(1));
    }

    @Test
    void aLoneHostClosesAtTheIsolationTimeoutAndDiscardsFifteenSecondsLater() {
        open();
        loseStoreUntil(ISOLATION.minus(NANO));
        assertEquals(Admission.ALLOWED, right.check(0));
        loseStoreUntil(ISOLATION);
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreUntil(ISOLATION.plusSeconds(15).minus(NANO));
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreUntil(ISOLATION.plusSeconds(15));
        assertEquals(Admission.DISCARDED, right.check(0));

        loseStoreFor(Duration.ofMinutes(2));
        assertEquals(1, right.decision().term(), "one loss discards once");
        assertEquals(State.CLOSED, right.decision().state());
    }

    /** An exact read can find the lease of an earlier claim; rule 3 counts from its write. */
    @Test
    void aLeaseThatWasWrittenEarlierCountsTheIsolationTimeoutFromItsWrite() {
        Duration age = Duration.ofSeconds(20);
        right.storeIdentified(STORE);
        right.leaseClaimed(
                right.startAttempt(), TOKEN, STORE_START.plus(TTL.minus(age)), STORE_START, age);
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.ALLOWED, right.check(right.decision().term()));
        assertEquals(TTL.minus(age), right.leaseTimeLeft(TOKEN).orElseThrow());

        loseStoreUntil(ISOLATION.minus(age).minus(NANO));
        assertEquals(Admission.ALLOWED, right.check(0));
        loseStoreUntil(ISOLATION.minus(age));
        assertEquals(Admission.PAUSED, right.check(0));
    }

    @Test
    void aCompanionLostAfterTheIsolationTimeoutClosesAtOnceAndGetsTheFullFifteenSeconds() {
        openWithCompanion();
        loseStoreUntil(Duration.ofMinutes(5));
        assertEquals(Admission.ALLOWED, right.check(0));
        right.peerClosed(PEER);
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreFor(Duration.ofSeconds(15).minus(NANO));
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreFor(NANO);
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void newsJustBeforeFifteenSecondsReopensTheSameObjects() {
        openWithCompanion();
        loseStoreUntil(Duration.ofMinutes(5));
        right.peerClosed(PEER);
        loseStoreFor(Duration.ofSeconds(15).minus(NANO));

        var reconnected = connection("peer", "2");
        right.peerReady(reconnected);
        assertEquals(Admission.PAUSED, right.check(0), "the connection alone is no companion");
        news(reconnected, STORE, STORE_START);
        assertEquals(Admission.ALLOWED, right.check(0));
        assertEquals(0, right.decision().term());
    }

    @Test
    void newsAtFifteenSecondsComesTooLate() {
        openWithCompanion();
        loseStoreUntil(Duration.ofMinutes(5));
        right.peerClosed(PEER);
        var reconnected = connection("peer", "2");
        right.peerReady(reconnected);
        // No turn asked in between: the news itself must notice that the time has passed.
        advance(Duration.ofSeconds(4));
        unresolved(true);
        advance(Duration.ofSeconds(5));
        unresolved(true);
        advance(Duration.ofSeconds(6));
        news(reconnected, STORE, STORE_START);
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(Admission.ALLOWED, right.check(1), "new objects may use the lease");
    }

    @Test
    void aPeerThatOnlyReconnectsOrSendsNoNewsIsNoCompanion() {
        openWithCompanion();
        loseStoreUntil(Duration.ofMinutes(5));
        right.peerClosed(PEER);
        var reconnected = connection("peer", "2");
        right.peerReady(reconnected);
        right.probeAcknowledged(reconnected, ZLinkExecutionRight.NO_CONFIRMATION, null);
        loseStoreFor(Duration.ofSeconds(15));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void aSuccessfulRenewalReopensAHostThatClosedAlone() {
        open();
        loseStoreUntil(ISOLATION.plusSeconds(10));
        assertEquals(Admission.PAUSED, right.check(0));
        renew(TOKEN, STORE_START.plusSeconds(1));
        assertEquals(Admission.ALLOWED, right.check(0));

        // The next loss is measured from this renewal.
        var renewedAt = sinceStart;
        loseStoreUntil(renewedAt.plus(ISOLATION).minus(MILLI));
        assertEquals(Admission.ALLOWED, right.check(0));
        loseStoreUntil(renewedAt.plus(ISOLATION));
        assertEquals(Admission.PAUSED, right.check(0));
    }

    @Test
    void aHostWithoutAnotherObjectHostNeverClosesAlone() {
        open();
        right.otherObjectHostsListed(false);
        loseStoreFor(Duration.ofMinutes(10));
        assertEquals(Admission.ALLOWED, right.check(0));

        right.otherObjectHostsListed(true);
        assertEquals(Admission.PAUSED, right.check(0), "another MeshName can take the objects");
        right.otherObjectHostsListed(false);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    // Rule 4

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aStallIsNoticedWhetherTheTurnOrTheRenewalRunsFirst(boolean renewalFirst) {
        openWithCompanion();
        advance(Duration.ofSeconds(8));
        assertEquals(Admission.ALLOWED, right.check(0), "exactly the limit is no stall");
        advance(MILLI);
        Attempt attempt;
        if (renewalFirst) {
            attempt = right.startAttempt();
            assertEquals(Admission.PAUSED, right.check(0));
        } else {
            assertEquals(Admission.PAUSED, right.check(0));
            assertTrue(right.confirmation().orElseThrow().renewalNeeded());
            attempt = right.startAttempt();
        }
        var confirmation = right.confirmation().orElseThrow();
        assertFalse(confirmation.renewalNeeded());
        assertEquals(List.of(PEER), confirmation.unanswered());

        right.leaseRenewed(attempt, TOKEN, STORE_START.plusSeconds(38), STORE_START.plusSeconds(8));
        assertEquals(Admission.PAUSED, right.check(0), "the peer has not answered");
        right.probeAcknowledged(PEER, confirmation.number(), at(STORE_START.plusSeconds(8)));
        assertEquals(Admission.ALLOWED, right.check(0));
        assertTrue(right.confirmation().isEmpty());
        assertEquals(0, right.decision().term());
    }

    @Test
    void aStallIsCountedFromTheStartOfTheLastRenewalNotItsEnd() {
        open();
        advance(INTERVAL);
        var attempt = right.startAttempt();
        advance(Duration.ofSeconds(3));
        right.leaseRenewed(attempt, TOKEN, STORE_START.plusSeconds(35), STORE_START.plusSeconds(5));
        advance(Duration.ofSeconds(5));
        assertEquals(Admission.ALLOWED, right.check(0), "8 s from the start is no stall");
        advance(Duration.ofNanos(1));
        assertEquals(Admission.PAUSED, right.check(0), "8 s and 1 ns from the start is a stall");
    }

    @Test
    void anAnswerBeforeTheRenewalEndsDoesNotOpen() {
        openWithCompanion();
        var attempt = stall();
        var number = right.confirmation().orElseThrow().number();
        right.probeAcknowledged(PEER, number, at(STORE_START));
        assertEquals(Admission.PAUSED, right.check(0));
        // The Store is unreachable, but the renewal has ended.
        right.attemptUnresolved(attempt);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void aRenewalStartedBeforeTheStallDoesNotConfirmIt() {
        open();
        advance(INTERVAL);
        var before = right.startAttempt();
        advance(Duration.ofSeconds(20));
        right.attemptUnresolved(before);
        assertEquals(Admission.PAUSED, right.check(0));
        right.attemptUnresolved(right.startAttempt());
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void aPeerThatDisconnectsIsNotAwaited() {
        openWithCompanion();
        right.attemptUnresolved(stall());
        assertEquals(Admission.PAUSED, right.check(0));
        right.peerClosed(PEER);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void aLateAnswerToAProbeSentBeforeTheStallDoesNotCount() {
        openWithCompanion();
        advance(Duration.ofSeconds(20));
        // The late ACK is the first thing that runs after the stall.
        right.probeAcknowledged(PEER, ZLinkExecutionRight.NO_CONFIRMATION, at(STORE_START));
        assertEquals(Admission.PAUSED, right.check(0));
        right.attemptUnresolved(right.startAttempt());
        right.probeAcknowledged(PEER, ZLinkExecutionRight.NO_CONFIRMATION, at(STORE_START));
        assertEquals(Admission.PAUSED, right.check(0));
        assertEquals(List.of(PEER), right.confirmation().orElseThrow().unanswered());
    }

    @Test
    void newsOfTheExpiryThatArrivesWithTheLastAnswerDiscardsInsteadOfOpening() {
        openWithCompanion();
        right.attemptUnresolved(stall());
        right.probeAcknowledged(
                PEER, right.confirmation().orElseThrow().number(), at(STORE_START.plusSeconds(60)));
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(State.CLOSED, right.decision().state());
    }

    @Test
    void theConfirmationEndsAfterFifteenSeconds() {
        openWithCompanion();
        stall();
        loseStoreFor(Duration.ofSeconds(15).minus(NANO));
        assertEquals(Admission.PAUSED, right.check(0));
        advance(NANO);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void aSecondStallAsksAgainButKeepsTheFirstFifteenSeconds() {
        openWithCompanion();
        stall();
        var first = right.confirmation().orElseThrow().number();
        advance(Duration.ofSeconds(9));
        assertEquals(Admission.PAUSED, right.check(0));
        var second = right.confirmation().orElseThrow();
        assertNotEquals(first, second.number());
        assertTrue(second.renewalNeeded());

        right.attemptUnresolved(right.startAttempt());
        right.probeAcknowledged(PEER, first, at(STORE_START));
        assertEquals(Admission.PAUSED, right.check(0), "the answer to the first number is old");
        advance(Duration.ofSeconds(6).minus(NANO));
        assertEquals(Admission.PAUSED, right.check(0));
        advance(NANO);
        assertEquals(Admission.ALLOWED, right.check(0), "fifteen seconds after the first close");
    }

    @Test
    void aStallBeforeTheConfirmingRenewalStartsAlsoNeedsNewAnswers() {
        openWithCompanion();
        advance(Duration.ofSeconds(9));
        assertEquals(Admission.PAUSED, right.check(0));
        var first = right.confirmation().orElseThrow().number();
        advance(Duration.ofSeconds(9));
        right.probeAcknowledged(PEER, first, at(STORE_START));
        assertEquals(List.of(PEER), right.confirmation().orElseThrow().unanswered());
    }

    @Test
    void aStallThatOutlastsTheConfirmationIsJudgedAgain() {
        openWithCompanion();
        stall();
        advance(Duration.ofMinutes(1));
        assertEquals(Admission.PAUSED, right.check(0), "nothing was confirmed since this stall");
        var confirmation = right.confirmation().orElseThrow();
        right.attemptUnresolved(right.startAttempt());
        right.probeAcknowledged(PEER, confirmation.number(), at(STORE_START));
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void twoReasonsToCloseMustBothEnd() {
        open();
        loseStoreUntil(ISOLATION);
        assertEquals(Admission.PAUSED, right.check(0));
        advance(Duration.ofSeconds(9));
        assertTrue(right.confirmation().isPresent());

        // The stall is confirmed, but the host is still alone.
        right.attemptUnresolved(right.startAttempt());
        assertTrue(right.confirmation().isEmpty());
        assertEquals(Admission.PAUSED, right.check(0));
        right.peerReady(PEER);
        news(PEER, STORE, STORE_START);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void aCompanionThatReturnsDoesNotEndAStall() {
        open();
        loseStoreUntil(ISOLATION);
        advance(Duration.ofSeconds(9));
        right.peerReady(PEER);
        news(PEER, STORE, STORE_START);
        assertEquals(Admission.PAUSED, right.check(0), "no renewal has ended since the stall");
        right.attemptUnresolved(right.startAttempt());
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    @Test
    void anUnpublishedDescriptorKeepsAConfirmedHostClosed() {
        right.storeIdentified(STORE);
        claim(TOKEN);
        right.attemptUnresolved(stall());
        assertTrue(right.confirmation().isEmpty());
        assertEquals(Admission.PAUSED, right.check(0));
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.ALLOWED, right.check(0));
    }

    // Clocks

    @Test
    void aSuspendThatStopsTheMonotonicClockIsAStall() {
        openWithCompanion();
        clock.suspend(Duration.ofMinutes(1));
        assertEquals(Admission.PAUSED, right.check(0));
        assertTrue(right.confirmation().isPresent());
    }

    @Test
    void aSuspendCountsAsTimeAlone() {
        open();
        clock.suspend(ISOLATION);
        assertEquals(Admission.PAUSED, right.check(0));
        clock.suspend(Duration.ofSeconds(15));
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void aWallClockThatJumpsForwardClosesButDiscardsNothing() {
        open();
        clock.moveWallClock(Duration.ofDays(1));
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreFor(Duration.ofSeconds(14));
        renew(TOKEN, STORE_START.plusSeconds(14));
        assertEquals(Admission.ALLOWED, right.check(0));
        assertEquals(0, right.decision().term());
    }

    /** The fifteen seconds of rule 3 count from the close, not from the time the jump showed. */
    @Test
    void aHostThatStaysAloneAfterAWallClockJumpDiscardsFifteenSecondsAfterItClosed() {
        open();
        clock.moveWallClock(Duration.ofDays(1));
        assertEquals(Admission.PAUSED, right.check(0));
        loseStoreFor(Duration.ofSeconds(15).minus(NANO));
        assertEquals(Admission.PAUSED, right.check(0));
        assertEquals(0, right.decision().term());
        loseStoreFor(NANO);
        assertEquals(Admission.DISCARDED, right.check(0));
        assertEquals(1, right.decision().term());
    }

    @Test
    void aWallClockThatJumpsBackChangesNothing() {
        open();
        clock.moveWallClock(Duration.ofDays(-1));
        assertEquals(Admission.ALLOWED, right.check(0));
        advance(Duration.ofSeconds(8));
        assertEquals(Admission.ALLOWED, right.check(0));
        advance(Duration.ofNanos(1));
        assertEquals(Admission.PAUSED, right.check(0), "the monotonic clock still notices a stall");
        assertEquals(0, right.decision().term());
    }

    // Store change

    @Test
    void aReplacedStoreDropsEverythingReadFromTheOldOne() {
        openWithCompanion();
        advance(INTERVAL);
        var late = right.startAttempt();
        right.storeReplaced();
        assertEquals(Admission.DISCARDED, right.check(0));
        assertTrue(right.directNews().isEmpty());
        assertFalse(right.hasStoreTimeReached(Instant.MIN));

        right.leaseRenewed(late, TOKEN, STORE_START.plusSeconds(35), STORE_START.plusSeconds(5));
        right.leaseClaimed(late, TOKEN, STORE_START.plusSeconds(35), STORE_START.plusSeconds(5));
        right.descriptorPublished(TOKEN);
        assertEquals(State.CLOSED, right.decision().state(), "an answer of the old Store");
        assertTrue(right.directNews().isEmpty());

        right.storeIdentified(OTHER_STORE);
        claim(new ZLinkLocationOwnerToken("new-owner", 1));
        right.descriptorPublished(new ZLinkLocationOwnerToken("new-owner", 1));
        assertEquals(Admission.ALLOWED, right.check(1));
        assertEquals(OTHER_STORE, right.directNews().orElseThrow().storeId());
        news(PEER, STORE, STORE_START.plus(Duration.ofDays(1)));
        assertEquals(Admission.ALLOWED, right.check(1), "news of the old Store");
    }

    /** A Store that went back keeps its ID, but the times it gave before are void. */
    @Test
    void theSameStoreStartsWithoutTheTimesFromBeforeItsRollback() {
        openWithCompanion();
        news(PEER, STORE, STORE_START.plusSeconds(20));
        right.storeReplaced();
        right.storeIdentified(STORE);
        assertFalse(right.hasStoreTimeReached(STORE_START));
        news(PEER, STORE, STORE_START.plusSeconds(1));
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(1)));
        assertFalse(right.hasStoreTimeReached(STORE_START.plusSeconds(2)));
    }

    @Test
    void aReplacedStoreForgetsThatNoOtherObjectHostExisted() {
        open();
        right.otherObjectHostsListed(false);
        right.storeReplaced();
        right.storeIdentified(OTHER_STORE);
        var token = new ZLinkLocationOwnerToken("new-owner", 1);
        claim(token);
        right.descriptorPublished(token);
        assertEquals(State.OPEN, right.decision().state());
        loseStoreUntil(ISOLATION);
        assertEquals(State.CLOSED, right.decision().state());
    }

    @Test
    void anotherIdentityIsAReplacedStore() {
        openWithCompanion();
        right.storeIdentified(STORE);
        assertEquals(Admission.ALLOWED, right.check(0));
        right.storeIdentified(OTHER_STORE);
        assertEquals(Admission.DISCARDED, right.check(0));
    }

    @Test
    void newsHeardBeforeTheStoreWasIdentifiedCountsAfterwards() {
        right.peerReady(PEER);
        news(PEER, STORE, STORE_START.plusSeconds(3));
        assertFalse(right.hasStoreTimeReached(STORE_START));
        right.storeIdentified(STORE);
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(3)));
    }

    @Test
    void acknowledgmentsCarryOnlyWhatTheStoreItselfAnswered() {
        openWithCompanion();
        news(PEER, STORE, STORE_START.plusSeconds(20));
        assertEquals(at(STORE_START), right.directNews().orElseThrow());
        right.storeAnswered(at(STORE_START.plusSeconds(4)));
        right.storeAnswered(at(STORE_START.plusSeconds(3)));
        right.storeAnswered(new StoreNews(OTHER_STORE, STORE_START.plusSeconds(9)));
        assertEquals(at(STORE_START.plusSeconds(4)), right.directNews().orElseThrow());
        assertTrue(right.hasStoreTimeReached(STORE_START.plusSeconds(20)));
    }

    // Decisions as values, notifications and threads

    @Test
    void validUntilIsTheNextTimeTheClockAloneCanDecide() {
        assertEquals(null, right.decision().validUntil());
        open();
        assertEquals(
                clock.now().plus(Duration.ofSeconds(8).plusNanos(1)),
                right.decision().validUntil());
        loseStoreUntil(Duration.ofSeconds(55));
        assertEquals(clock.now().plus(Duration.ofSeconds(5)), right.decision().validUntil());
        loseStoreUntil(ISOLATION);
        right.startAttempt();
        advance(Duration.ofSeconds(8));
        right.startAttempt();
        assertEquals(clock.now().plus(Duration.ofSeconds(7)), right.decision().validUntil());
    }

    @Test
    void theListenerHearsChangesAndCanReadThemFromAnotherThread() {
        var seen = new ArrayList<State>();
        var created = new AtomicReference<ZLinkExecutionRight>();
        // A lock held around the call would leave the other thread waiting.
        right =
                create(
                        true,
                        () ->
                                seen.add(
                                        CompletableFuture.supplyAsync(
                                                        () -> {
                                                            created.get().confirmation();
                                                            return created.get().decision().state();
                                                        })
                                                .orTimeout(10, TimeUnit.SECONDS)
                                                .join()));
        created.set(right);
        open();
        seen.clear();
        news(PEER, STORE, STORE_START);
        renew(TOKEN, STORE_START);
        assertEquals(List.of(), seen, "nothing changed");
        advance(Duration.ofSeconds(9));
        assertEquals(Admission.PAUSED, right.check(0));
        assertEquals(List.of(State.CLOSED), seen);
        right.attemptUnresolved(right.startAttempt());
        assertEquals(List.of(State.CLOSED, State.OPEN), seen);
    }

    @Test
    void aCheckThatStartsAfterADiscardIsRecordedNeverAllowsTheOldTerm() throws Exception {
        int threads = 8;
        var recorded = new CountDownLatch(1);
        var answered = new CountDownLatch(threads);
        // The listener runs after the write and before the event returns.
        right =
                create(
                        true,
                        () -> {
                            if (right.decision().term() == 0) return;
                            recorded.countDown();
                            await(answered);
                        });
        openWithCompanion();
        var answers = new ArrayList<CompletableFuture<Admission>>();
        for (int index = 0; index < threads; index++) {
            var answer = new CompletableFuture<Admission>();
            answers.add(answer);
            Thread.ofPlatform()
                    .start(
                            () -> {
                                await(recorded);
                                answer.complete(right.check(0));
                                answered.countDown();
                            });
        }
        right.leaseLost(TOKEN);
        for (var answer : answers)
            assertEquals(Admission.DISCARDED, answer.get(10, TimeUnit.SECONDS));
    }

    @Test
    void checksThatMeetTheDeadlineTogetherDiscardOnce() throws Exception {
        int threads = 8;
        open();
        loseStoreUntil(ISOLATION);
        advance(Duration.ofSeconds(8));
        right.startAttempt();
        advance(Duration.ofSeconds(7));
        var start = new CyclicBarrier(threads);
        var answers = new ArrayList<CompletableFuture<Admission>>();
        for (int index = 0; index < threads; index++) {
            var answer = new CompletableFuture<Admission>();
            answers.add(answer);
            Thread.ofPlatform()
                    .start(
                            () -> {
                                try {
                                    start.await(10, TimeUnit.SECONDS);
                                    answer.complete(right.check(0));
                                } catch (Exception failure) {
                                    answer.completeExceptionally(failure);
                                }
                            });
        }
        for (var answer : answers)
            assertEquals(Admission.DISCARDED, answer.get(10, TimeUnit.SECONDS));
        assertEquals(1, right.decision().term());
    }

    private ZLinkExecutionRight create(boolean hostsObjects, Runnable listener) {
        return new ZLinkExecutionRight(
                clock, INTERVAL, RENEW_TIMEOUT, ISOLATION, hostsObjects, listener);
    }

    private void open() {
        right.storeIdentified(STORE);
        claim(TOKEN);
        right.descriptorPublished(TOKEN);
        assertEquals(Admission.ALLOWED, right.check(right.decision().term()));
    }

    private void openWithCompanion() {
        open();
        right.peerReady(PEER);
        news(PEER, STORE, STORE_START);
    }

    private void claim(ZLinkLocationOwnerToken token) {
        right.leaseClaimed(right.startAttempt(), token, STORE_START.plus(TTL), STORE_START);
    }

    private void renew(ZLinkLocationOwnerToken token, Instant storeNow) {
        right.leaseRenewed(right.startAttempt(), token, storeNow.plus(TTL), storeNow);
    }

    private void unresolved(boolean ended) {
        var attempt = right.startAttempt();
        if (ended) right.attemptUnresolved(attempt);
    }

    private void news(PeerConnection connection, ZLinkStoreId store, Instant storeNow) {
        right.probeAcknowledged(
                connection, ZLinkExecutionRight.NO_CONFIRMATION, new StoreNews(store, storeNow));
    }

    private static StoreNews at(Instant storeNow) {
        return new StoreNews(STORE, storeNow);
    }

    /** Stops the process for nine seconds. Returns the renewal that runs first afterwards. */
    private Attempt stall() {
        advance(Duration.ofSeconds(9));
        return right.startAttempt();
    }

    private void loseStoreUntil(Duration end) {
        loseStoreFor(end.minus(sinceStart));
    }

    /** The clock advances and every renewal at its interval stays unanswered. */
    private void loseStoreFor(Duration elapsed) {
        var remaining = elapsed;
        while (remaining.compareTo(INTERVAL) > 0) {
            advance(INTERVAL);
            unresolved(true);
            remaining = remaining.minus(INTERVAL);
        }
        advance(remaining);
        unresolved(true);
    }

    private void advance(Duration elapsed) {
        clock.advance(elapsed);
        sinceStart = sinceStart.plus(elapsed);
    }

    private static PeerConnection connection(String node, String id) {
        return new PeerConnection(RoutingId.from(node), id);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }
}
