/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreValue;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** What the answers of a Store say about the Store itself (Location Store §1). */
final class ZLinkStoreObservationTest {
    private static final ZLinkStoreKey COUNTER = ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER;
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private final ZLinkStoreId id = ZLinkStoreId.random();
    private final ZLinkWriterLease writer = new ZLinkWriterLease();
    private final ZLinkStoreObservation observation = new ZLinkStoreObservation(writer);
    private final List<String> heard = new ArrayList<>();

    ZLinkStoreObservationTest() {
        observation.observer(
                new ZLinkStoreObserver() {
                    @Override
                    public void storeAnswered(ZLinkStoreId store, Instant storeNow) {
                        heard.add(store + "@" + storeNow);
                    }

                    @Override
                    public void ownerLeaseEnded(ZLinkLocationOwnerToken token) {
                        heard.add("ended " + token.leaseGeneration());
                    }

                    @Override
                    public void storeWentBack(ZLinkStoreId storeId) {
                        heard.add("back");
                    }
                });
        observation.identified(id);
    }

    @Test
    void aSmallerCounterMeansThatTheStoreWentBackOnce() {
        observation.read(COUNTER).accept(counter(7));
        observation.read(COUNTER).accept(counter(7));
        assertEquals(0, rollbacks());
        observation.read(COUNTER).accept(counter(6));
        assertEquals(1, rollbacks());
        observation.read(COUNTER).accept(counter(5));
        assertEquals(1, rollbacks(), "the host left this Store, so it compares nothing");
    }

    @Test
    void aMissingCounterThatOnceHadAValueWentBack() {
        observation.read(COUNTER).accept(new ZLinkStoreReadMissing(NOW));
        assertEquals(0, rollbacks());
        observation
                .write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStorePut(COUNTER, bytes(2), null))))
                .accept(new ZLinkStoreWriteApplied(Map.of(), NOW));
        observation.read(COUNTER).accept(new ZLinkStoreReadMissing(NOW));
        assertEquals(1, rollbacks());
    }

    /** Two requests run at once; the answer of the first one arrives last. */
    @Test
    void anAnswerThatArrivesLateIsNoRollback() {
        observation.read(COUNTER).accept(counter(3));
        var first = observation.read(COUNTER);
        var second = observation.read(COUNTER);
        second.accept(counter(5));
        first.accept(counter(4));
        assertEquals(0, rollbacks());
        observation.read(COUNTER).accept(counter(4));
        assertEquals(1, rollbacks(), "the late answer did not lower the known value");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anAnswerOfAnotherStoreIsNoNews(boolean joinedAnother) {
        observation.read(COUNTER).accept(counter(9));
        var late = observation.read(COUNTER);
        heard.clear();
        observation.forget();
        if (joinedAnother) observation.identified(ZLinkStoreId.random());
        late.accept(counter(1));
        assertEquals(List.of(), heard);
        // The next Store has its own counters.
        observation.read(COUNTER).accept(counter(1));
        assertEquals(0, rollbacks());
    }

    @Test
    void everyAnswerBringsTheStoreTime() {
        observation.read(new ZLinkStoreKey("any")).accept(new ZLinkStoreReadMissing(NOW));
        observation.read(new ZLinkStoreKey("any")).accept(found(bytes(1)));
        assertEquals(List.of(id + "@" + NOW, id + "@" + NOW), heard);
    }

    /** The reader of the counter reports the damage. */
    @Test
    void anUnreadableCounterIsNoRollback() {
        observation.read(COUNTER).accept(counter(9));
        observation.read(COUNTER).accept(found("damaged".getBytes(StandardCharsets.UTF_8)));
        assertEquals(0, rollbacks());
        observation.read(COUNTER).accept(counter(8));
        assertEquals(1, rollbacks());
    }

    /** The largest counter is a value like any other, not a mark for an unreadable one. */
    @Test
    void aCounterThatFallsFromItsLargestValueWentBack() {
        observation.read(COUNTER).accept(counter(Long.MAX_VALUE));
        observation.read(COUNTER).accept(counter(Long.MAX_VALUE));
        assertEquals(0, rollbacks());
        observation.read(COUNTER).accept(counter(Long.MAX_VALUE - 1));
        assertEquals(1, rollbacks());
    }

    /** §5.1 rule 1: {@code Missing} and another token are definite answers. */
    @Test
    void anyReadThatDoesNotFindTheOwnLeaseReportsItsEnd() {
        var own = ZLinkOwnerLeaseRecordCodec.key("owner");
        observation.read(own).accept(new ZLinkStoreReadMissing(NOW));
        assertEquals(0, ends(), "this host holds no lease yet");
        writer.hold(new ZLinkLocationOwnerToken("owner", 7));
        observation.read(own).accept(lease("owner", 7));
        observation
                .read(ZLinkOwnerLeaseRecordCodec.key("somebody"))
                .accept(new ZLinkStoreReadMissing(NOW));
        observation.read(own).accept(found("damaged".getBytes(StandardCharsets.UTF_8)));
        assertEquals(0, ends());

        observation.read(own).accept(lease("owner", 8));
        assertEquals(1, ends());
        observation.read(own).accept(new ZLinkStoreReadMissing(NOW));
        assertEquals(2, ends());
    }

    /** The read names the lease that was held when it started. */
    @Test
    void aReadThatStartedUnderAnEarlierLeaseDoesNotEndTheNextOne() {
        writer.hold(new ZLinkLocationOwnerToken("owner", 7));
        var late = observation.read(ZLinkOwnerLeaseRecordCodec.key("owner"));
        writer.hold(new ZLinkLocationOwnerToken("owner", 8));
        late.accept(new ZLinkStoreReadMissing(NOW));
        assertEquals("ended 7", heard.getLast());
    }

    private long ends() {
        return heard.stream().filter(event -> event.startsWith("ended ")).count();
    }

    private static ZLinkStoreReadResult lease(String ownerId, long generation) {
        return found(ZLinkOwnerLeaseRecordCodec.encode(ownerId, generation));
    }

    private long rollbacks() {
        return heard.stream().filter("back"::equals).count();
    }

    private static ZLinkStoreReadResult counter(long value) {
        return found(bytes(value));
    }

    private static ZLinkStoreReadResult found(byte[] bytes) {
        return new ZLinkStoreReadFound(
                new ZLinkStoreValue(bytes, new ZLinkStoreVersion("1"), null, NOW));
    }

    private static byte[] bytes(long counter) {
        return ZLinkLocationStoreFormat.encodeCounter(counter);
    }
}
