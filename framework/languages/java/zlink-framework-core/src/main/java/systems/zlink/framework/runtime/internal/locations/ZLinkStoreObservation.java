/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanCursor;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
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

    /** Maximum number of MeshNode scan continuation cursors remembered for ordering. */
    static final int REMEMBERED_SCAN_CURSORS = 10_000;

    private static final long NOT_STORED = 0L;
    private static final long UNREADABLE = -1L;

    private record ScanCursorKey(String prefix, ZLinkStoreScanCursor cursor) {}

    private final ZLinkWriterLease writer;
    private volatile ZLinkStoreObserver observer;
    private volatile ZLinkLocationRepository.PeerOwnerReadObserver peerOwnerObserver;
    private volatile Namespace current;
    private final Map<ScanCursorKey, ZLinkOwnerLeaseReadOrder.ReadIdentity> meshScanCursors =
            new LinkedHashMap<>(16, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(
                        Map.Entry<ScanCursorKey, ZLinkOwnerLeaseReadOrder.ReadIdentity> eldest) {
                    return size() > REMEMBERED_SCAN_CURSORS;
                }
            };

    /**
     * @param writer the lease of this host, whose record any request may read
     */
    ZLinkStoreObservation(ZLinkWriterLease writer) {
        this.writer = writer;
    }

    void observer(ZLinkStoreObserver value) {
        observer = value;
    }

    void peerOwnerObserver(ZLinkLocationRepository.PeerOwnerReadObserver value) {
        peerOwnerObserver = value;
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
        clearMeshScanCursors();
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
        ZLinkLocationRepository.PeerOwnerReadObserver peerListener = peerOwnerObserver;
        boolean watchLease =
                peerListener != null && key.value().startsWith(ZLinkOwnerLeaseRecordCodec.PREFIX);
        boolean watchMeshNode =
                !watchLease
                        && peerListener != null
                        && key.value()
                                .startsWith(ZLinkProviderDescriptorRepository.MESH_NODE_PREFIX);
        ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity =
                watchLease || watchMeshNode
                        ? ZLinkOwnerLeaseReadOrder.begin(peerListener.storeEpoch())
                        : null;
        if (asked == null && readIdentity == null) return answer -> {};
        long before = asked != null && isIssuingCounter(key) ? asked.lastValue(key) : NOT_STORED;
        ZLinkLocationOwnerToken held = asked != null ? heldUnder(key) : null;
        return answer -> {
            if (asked != null) {
                long value = NOT_STORED;
                if (answer instanceof ZLinkStoreReadFound found) {
                    answered(asked, found.value().storeNow());
                    if (isIssuingCounter(key)) value = counterValue(found.value().bytes());
                } else if (answer instanceof ZLinkStoreReadMissing missing) {
                    answered(asked, missing.storeNow());
                }
                if (held != null && showsEnd(answer, held)) ended(asked, held);
                if (value != UNREADABLE) {
                    if (value < before) wentBack(asked);
                    else asked.remember(key, value);
                }
            }
            if (watchLease) notifyOwnerLease(peerListener, key, readIdentity, answer);
            else if (watchMeshNode) notifyMeshNode(peerListener, readIdentity, answer);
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
    Consumer<ZLinkStoreScanResult> scan(ZLinkStoreScanRequest request) {
        Namespace asked = current;
        ZLinkLocationRepository.PeerOwnerReadObserver peerListener = peerOwnerObserver;
        boolean watchMeshNodes =
                peerListener != null
                        && request.prefix()
                                .startsWith(ZLinkProviderDescriptorRepository.MESH_NODE_PREFIX);
        boolean watchLeases =
                !watchMeshNodes
                        && peerListener != null
                        && request.prefix().startsWith(ZLinkOwnerLeaseRecordCodec.PREFIX);
        ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity;
        if (watchMeshNodes) {
            readIdentity =
                    request.cursor() == null
                            ? ZLinkOwnerLeaseReadOrder.begin(peerListener.storeEpoch())
                            : takeMeshScanCursor(
                                    new ScanCursorKey(request.prefix(), request.cursor()));
        } else if (watchLeases) {
            readIdentity = ZLinkOwnerLeaseReadOrder.begin(peerListener.storeEpoch());
        } else {
            readIdentity = null;
        }
        if (asked == null && readIdentity == null) return answer -> {};
        return answer -> {
            if (answer instanceof ZLinkStoreScanPageResult page) {
                if (asked != null) answered(asked, page.value().storeNow());
                if (watchMeshNodes && readIdentity != null) {
                    if (page.value().nextCursor() != null
                            && readIdentity.storeEpoch() == peerListener.storeEpoch()) {
                        rememberMeshScanCursor(
                                new ScanCursorKey(request.prefix(), page.value().nextCursor()),
                                readIdentity);
                    }
                    notifyMeshNodePage(peerListener, readIdentity, page);
                } else if (watchLeases && readIdentity != null) {
                    notifyLeasePage(peerListener, readIdentity, page);
                }
            }
        };
    }

    private ZLinkOwnerLeaseReadOrder.ReadIdentity takeMeshScanCursor(ScanCursorKey key) {
        synchronized (meshScanCursors) {
            return meshScanCursors.remove(key);
        }
    }

    private void rememberMeshScanCursor(
            ScanCursorKey key, ZLinkOwnerLeaseReadOrder.ReadIdentity identity) {
        synchronized (meshScanCursors) {
            meshScanCursors.putIfAbsent(key, identity);
        }
    }

    private void clearMeshScanCursors() {
        synchronized (meshScanCursors) {
            meshScanCursors.clear();
        }
    }

    private static void notifyOwnerLease(
            ZLinkLocationRepository.PeerOwnerReadObserver listener,
            ZLinkStoreKey key,
            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
            ZLinkStoreReadResult answer) {
        try {
            String ownerId = key.value().substring(ZLinkOwnerLeaseRecordCodec.PREFIX.length());
            if (answer instanceof ZLinkStoreReadMissing) {
                listener.onOwnerLeaseRead(ownerId, readIdentity, new ZLinkOwnerLeaseMissing());
            } else if (answer instanceof ZLinkStoreReadFound found
                    && found.value().expiresAt() != null) {
                var record = ZLinkOwnerLeaseRecordCodec.decode(found.value().bytes());
                if (record.ownerId().equals(ownerId)) {
                    listener.onOwnerLeaseRead(
                            ownerId,
                            readIdentity,
                            new ZLinkOwnerLeaseFound(
                                    new ZLinkLocationOwnerToken(
                                            record.ownerId(), record.leaseGeneration()),
                                    found.value().expiresAt(),
                                    found.value().storeNow()));
                }
            }
        } catch (RuntimeException ignored) {
            // Observation must not delay or fail callers; readers report corrupt records.
        }
    }

    private static void notifyMeshNode(
            ZLinkLocationRepository.PeerOwnerReadObserver listener,
            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
            ZLinkStoreReadResult answer) {
        if (!(answer instanceof ZLinkStoreReadFound found)) return;
        try {
            listener.onMeshNodesRead(
                    readIdentity,
                    List.of(
                            ZLinkProviderDescriptorRepository.decodeMeshNodeRecord(
                                    found.value().bytes())));
        } catch (RuntimeException ignored) {
            // Observation must not delay or fail callers; readers report corrupt records.
        }
    }

    private static void notifyMeshNodePage(
            ZLinkLocationRepository.PeerOwnerReadObserver listener,
            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
            ZLinkStoreScanPageResult page) {
        var items = page.value().items();
        if (items.isEmpty()) return;
        List<ZLinkMeshNodeDescriptor> descriptors = new ArrayList<>(items.size());
        for (var item : items) {
            try {
                descriptors.add(
                        ZLinkProviderDescriptorRepository.decodeMeshNodeRecord(
                                item.value().bytes()));
            } catch (RuntimeException ignored) {
                // Readers report corrupt records.
            }
        }
        if (descriptors.isEmpty()) return;
        try {
            listener.onMeshNodesRead(readIdentity, descriptors);
        } catch (RuntimeException ignored) {
            // Observation must not delay or fail callers.
        }
    }

    private static void notifyLeasePage(
            ZLinkLocationRepository.PeerOwnerReadObserver listener,
            ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
            ZLinkStoreScanPageResult page) {
        for (var item : page.value().items()) {
            if (!item.key().value().startsWith(ZLinkOwnerLeaseRecordCodec.PREFIX)
                    || item.value().expiresAt() == null) {
                continue;
            }
            try {
                var record = ZLinkOwnerLeaseRecordCodec.decode(item.value().bytes());
                if (ZLinkOwnerLeaseRecordCodec.key(record.ownerId()).equals(item.key())) {
                    listener.onOwnerLeaseRead(
                            record.ownerId(),
                            readIdentity,
                            new ZLinkOwnerLeaseFound(
                                    new ZLinkLocationOwnerToken(
                                            record.ownerId(), record.leaseGeneration()),
                                    item.value().expiresAt(),
                                    page.value().storeNow()));
                }
            } catch (RuntimeException ignored) {
                // Readers report corrupt records.
            }
        }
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
