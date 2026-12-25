/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Reads the Store time and the issuing counters out of the provider's answers (Location Store §1).
 *
 * <p>An answer counts only for the Store that was known when its request started. A counter shows a
 * rollback only against a value that had arrived before the read started: answers of concurrent
 * requests can arrive in any order.
 */
final class ZLinkStoreObservation {
    /** Counters of single IDs are permanent, so the oldest ones are forgotten beyond this many. */
    static final int REMEMBERED_ID_COUNTERS = 10_000;

    private static final long NOT_STORED = 0L;
    private static final long UNREADABLE = -1L;

    private final ZLinkWriterLease writer;
    private volatile ZLinkStoreObserver observer;
    private volatile Namespace current;

    /**
     * @param writer the lease of this host, whose record any request may read
     */
    ZLinkStoreObservation(ZLinkWriterLease writer) {
        this.writer = writer;
    }

    void observer(ZLinkStoreObserver value) {
        observer = value;
    }

    boolean isObserved() {
        return observer != null;
    }

    void identified(ZLinkStoreId id) {
        Namespace known = current;
        if (known == null || !known.id.equals(id)) current = new Namespace(id);
    }

    void forget() {
        current = null;
    }

    /** The Store as this host knows it now, or {@code null} before it is identified. */
    Object known() {
        return current;
    }

    /** True if the Store that {@code known} stands for went back or was replaced since. */
    boolean left(Object known) {
        return known != null && known != current;
    }

    /** Called before the read starts. */
    Consumer<ZLinkStoreReadResult> read(ZLinkStoreKey key) {
        Namespace asked = current;
        if (asked == null) return answer -> {};
        long before = isIssuingCounter(key) ? asked.lastValue(key) : NOT_STORED;
        ZLinkLocationOwnerToken held = heldUnder(key);
        return answer -> {
            long value = NOT_STORED;
            if (answer instanceof ZLinkStoreReadFound found) {
                answered(asked, found.value().storeNow());
                if (isIssuingCounter(key)) value = counterValue(found.value().bytes());
            } else if (answer instanceof ZLinkStoreReadMissing missing) {
                answered(asked, missing.storeNow());
            }
            if (held != null && showsEnd(answer, held)) ended(asked, held);
            if (value == UNREADABLE) return;
            if (value < before) wentBack(asked);
            else asked.remember(key, value);
        };
    }

    /** Called before the write starts. */
    Consumer<ZLinkStoreWriteResult> write(ZLinkStoreWriteRequest request) {
        Namespace asked = current;
        if (asked == null) return answer -> {};
        return answer -> {
            if (answer instanceof ZLinkStoreWriteConflict conflict)
                answered(asked, conflict.storeNow());
            if (!(answer instanceof ZLinkStoreWriteApplied applied)) return;
            answered(asked, applied.storeNow());
            for (var mutation : request.mutations())
                if (mutation instanceof ZLinkStorePut put && isIssuingCounter(put.key()))
                    asked.remember(put.key(), counterValue(put.bytes()));
        };
    }

    /** Called before the scan starts. */
    Consumer<ZLinkStoreScanResult> scan() {
        Namespace asked = current;
        if (asked == null) return answer -> {};
        return answer -> {
            if (answer instanceof ZLinkStoreScanPageResult page)
                answered(asked, page.value().storeNow());
        };
    }

    private void answered(Namespace asked, Instant storeNow) {
        ZLinkStoreObserver listener = observer;
        if (listener != null && asked == current) listener.storeAnswered(asked.id, storeNow);
    }

    private void ended(Namespace asked, ZLinkLocationOwnerToken lease) {
        ZLinkStoreObserver listener = observer;
        if (listener != null && asked == current) listener.ownerLeaseEnded(lease);
    }

    private void wentBack(Namespace asked) {
        synchronized (this) {
            if (asked != current) return;
            current = null;
        }
        ZLinkStoreObserver listener = observer;
        if (listener != null) listener.storeWentBack();
    }

    /** The lease of this host if {@code key} is its record. */
    private ZLinkLocationOwnerToken heldUnder(ZLinkStoreKey key) {
        if (!key.value().startsWith(ZLinkOwnerLeaseRecordCodec.PREFIX)) return null;
        return writer.token()
                .filter(token -> key.equals(ZLinkOwnerLeaseRecordCodec.key(token.ownerId())))
                .orElse(null);
    }

    /** An unreadable record shows nothing; its reader reports the damage. */
    private static boolean showsEnd(ZLinkStoreReadResult answer, ZLinkLocationOwnerToken lease) {
        if (answer instanceof ZLinkStoreReadMissing) return true;
        if (!(answer instanceof ZLinkStoreReadFound found)) return false;
        try {
            return ZLinkOwnerLeaseRecordCodec.decode(found.value().bytes()).leaseGeneration()
                    != lease.leaseGeneration();
        } catch (IllegalStateException unreadable) {
            return false;
        }
    }

    private static boolean isIssuingCounter(ZLinkStoreKey key) {
        return key.equals(ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER)
                || ZLinkProviderAuthorityRepository.isGenerationKey(key);
    }

    /** An unreadable counter shows no rollback; its reader reports the damage. */
    private static long counterValue(byte[] bytes) {
        try {
            return ZLinkLocationStoreFormat.decodeCounter(bytes);
        } catch (NumberFormatException unreadable) {
            return UNREADABLE;
        }
    }

    private static final class Namespace {
        private final ZLinkStoreId id;
        private long ownerCounter = NOT_STORED;
        private final Map<ZLinkStoreKey, Long> idCounters =
                new LinkedHashMap<>(16, 0.75f, true) {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<ZLinkStoreKey, Long> eldest) {
                        return size() > REMEMBERED_ID_COUNTERS;
                    }
                };

        private Namespace(ZLinkStoreId id) {
            this.id = id;
        }

        private synchronized long lastValue(ZLinkStoreKey key) {
            return key.equals(ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER)
                    ? ownerCounter
                    : idCounters.getOrDefault(key, NOT_STORED);
        }

        private synchronized void remember(ZLinkStoreKey key, long value) {
            if (value == NOT_STORED || value == UNREADABLE) return;
            if (key.equals(ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER))
                ownerCounter = Math.max(ownerCounter, value);
            else idCounters.merge(key, value, Math::max);
        }
    }
}
