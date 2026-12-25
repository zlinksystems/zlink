package systems.zlink.framework.runtime.locations;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;

/** Atomic opaque Store used by the built-in in-memory configuration. */
public final class ZLinkInMemoryProviderLocationStore implements ZLinkLocationStore {
    private static final int MAXIMUM_KEY_BYTES = 1024;
    private static final int MAXIMUM_ACTIVE_SCANS = 4096;
    private static final long MAXIMUM_ENCODED_PAGE_BYTES = 4L * 1024 * 1024;
    private static final Duration SCAN_RETENTION = Duration.ofMinutes(1);
    private final Clock clock;
    // Rows, scan snapshots, and the version counter form one C2 state group.
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<String, Entry> rows = new HashMap<>();
    private final Map<String, ScanSnapshot> snapshots = new HashMap<>();
    private long version;

    public ZLinkInMemoryProviderLocationStore() {
        this(Clock.systemUTC());
    }

    public ZLinkInMemoryProviderLocationStore(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        requireActive(cancellation);
        String value = requireKey(key);
        return stateLane.runNowOrQueue(
                () -> {
                    Instant now = clock.instant();
                    Entry entry = live(value, now);
                    return entry == null
                            ? new ZLinkStoreReadMissing(now)
                            : new ZLinkStoreReadFound(entry.value(now));
                });
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        requireActive(cancellation);
        Objects.requireNonNull(request, "request");
        List<ZLinkStoreCondition> conditions = request.conditions();
        List<ZLinkStoreMutation> mutations = request.mutations();
        validateUniqueKeys(conditions, mutations);
        switch (ZLinkLocationStoreLimits.batchLimit(request)) {
            case TOO_MANY_KEYS ->
                    throw new IllegalArgumentException(
                            "write exceeds " + MAXIMUM_BATCH_KEYS + " keys");
            case TOO_MANY_BYTES ->
                    throw new IllegalArgumentException(
                            "write exceeds "
                                    + (MAXIMUM_ENCODED_BATCH_BYTES / (1024L * 1024L))
                                    + " MiB");
            case WITHIN_LIMITS -> {}
        }
        return stateLane.runNowOrQueue(
                () -> {
                    Instant now = clock.instant();
                    var resolved = new ArrayList<ZLinkStoreMutation>(mutations.size());
                    try {
                        for (var condition : conditions) {
                            if (!matches(condition, now)) {
                                return new ZLinkStoreWriteConflict(now);
                            }
                        }
                        for (var mutation : mutations) {
                            resolved.add(
                                    mutation instanceof ZLinkStoreAdd add
                                            ? add.resolve(counterBytes(add.key(), now))
                                            : mutation);
                        }
                    } catch (ArithmeticException corrupt) {
                        return new ZLinkStoreWriteCorrupt(now);
                    }
                    Map<ZLinkStoreKey, ZLinkStoreVersion> putVersions = new LinkedHashMap<>();
                    for (ZLinkStoreMutation mutation : resolved) {
                        if (mutation instanceof ZLinkStoreDelete delete) {
                            rows.remove(requireKey(delete.key()));
                        } else if (mutation instanceof ZLinkStorePut put) {
                            String key = requireKey(put.key());
                            byte[] bytes = put.bytes();
                            Instant expiresAt =
                                    put.retention() == null
                                            ? null
                                            : now.plusMillis(
                                                    ZLinkLocationStoreLimits.retentionMillis(
                                                            put.retention()));
                            var next = new ZLinkStoreVersion(Long.toUnsignedString(++version));
                            rows.put(key, new Entry(bytes, next, expiresAt));
                            putVersions.put(put.key(), next);
                        }
                    }
                    return new ZLinkStoreWriteApplied(Map.copyOf(putVersions), now);
                });
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        requireActive(cancellation);
        Objects.requireNonNull(request, "request");
        if (request.limit() < 1 || request.limit() > MAXIMUM_SCAN_ITEMS) {
            throw new IllegalArgumentException("scan limit must be 1.." + MAXIMUM_SCAN_ITEMS);
        }
        String prefix = Objects.requireNonNull(request.prefix(), "prefix");
        if (prefix.getBytes(StandardCharsets.UTF_8).length > MAXIMUM_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "scan prefix exceeds " + MAXIMUM_KEY_BYTES + " UTF-8 bytes");
        }
        if (request.cursor() != null)
            ZLinkLocationStoreLimits.validateCursor(request.cursor().value());
        return stateLane.runNowOrQueue(
                () -> {
                    Instant now = clock.instant();
                    removeExpiredSnapshots(now);
                    String snapshotId;
                    int offset;
                    List<ZLinkStoreScanItem> items;
                    Instant storeNow;
                    if (request.cursor() == null) {
                        if (snapshots.size() >= MAXIMUM_ACTIVE_SCANS) {
                            throw new IllegalStateException("Location Store scan capacity is full");
                        }
                        snapshotId = UUID.randomUUID().toString();
                        offset = 0;
                        storeNow = now;
                        rows.entrySet()
                                .removeIf(
                                        entry ->
                                                entry.getValue().expiresAt() != null
                                                        && !entry.getValue()
                                                                .expiresAt()
                                                                .isAfter(now));
                        items =
                                rows.entrySet().stream()
                                        .filter(entry -> entry.getKey().startsWith(prefix))
                                        .sorted(
                                                Map.Entry.comparingByKey(
                                                        ZLinkInMemoryProviderLocationStore
                                                                ::compareUtf8))
                                        .map(
                                                entry ->
                                                        new ZLinkStoreScanItem(
                                                                new ZLinkStoreKey(entry.getKey()),
                                                                entry.getValue().value(now)))
                                        .toList();
                        snapshots.put(
                                snapshotId,
                                new ScanSnapshot(
                                        prefix, items, storeNow, now.plus(SCAN_RETENTION)));
                    } else {
                        String[] cursor = request.cursor().value().split(":", 2);
                        snapshotId = cursor[0];
                        offset = -1;
                        if (cursor.length == 2) {
                            try {
                                offset = Integer.parseInt(cursor[1]);
                            } catch (NumberFormatException invalidOffset) {
                                // Invalid offsets retain the initial value for the expiry check.
                            }
                        }
                        ScanSnapshot snapshot = snapshots.get(snapshotId);
                        items =
                                snapshot == null || !snapshot.prefix().equals(prefix)
                                        ? null
                                        : snapshot.items();
                        storeNow = snapshot == null ? now : snapshot.storeNow();
                    }
                    if (items == null || offset < 0 || offset > items.size()) {
                        snapshots.remove(snapshotId);
                        return new ZLinkStoreScanExpired();
                    }
                    int end = offset;
                    long encodedBytes = 0;
                    while (end < items.size() && end - offset < request.limit()) {
                        ZLinkStoreScanItem item = items.get(end);
                        long itemBytes =
                                item.key().value().getBytes(StandardCharsets.UTF_8).length
                                        + item.value()
                                                .version()
                                                .value()
                                                .getBytes(StandardCharsets.UTF_8)
                                                .length
                                        + item.value().bytes().length;
                        if (end != offset
                                && encodedBytes + itemBytes > MAXIMUM_ENCODED_PAGE_BYTES) {
                            break;
                        }
                        encodedBytes += itemBytes;
                        end++;
                    }
                    List<ZLinkStoreScanItem> page = List.copyOf(items.subList(offset, end));
                    ZLinkStoreScanCursor next =
                            end < items.size()
                                    ? new ZLinkStoreScanCursor(snapshotId + ":" + end)
                                    : null;
                    if (next == null) {
                        snapshots.remove(snapshotId);
                    }
                    return new ZLinkStoreScanPageResult(
                            new ZLinkStoreScanPage(page, next, storeNow));
                });
    }

    private void removeExpiredSnapshots(Instant now) {
        snapshots.entrySet().removeIf(entry -> !entry.getValue().expiresAt().isAfter(now));
    }

    private byte[] counterBytes(ZLinkStoreKey key, Instant now) {
        Entry entry = live(requireKey(key), now);
        return entry == null ? null : entry.bytes();
    }

    private boolean matches(ZLinkStoreCondition condition, Instant now) {
        if (condition instanceof ZLinkStoreSumAtMostCondition sum) {
            return sum.matches(key -> counterBytes(key, now));
        }
        if (condition instanceof ZLinkStoreMissingCondition missing) {
            return live(requireKey(missing.key()), now) == null;
        }
        if (condition instanceof ZLinkStoreValueCondition expected) {
            Entry current = live(requireKey(expected.key()), now);
            return current != null
                    && Arrays.equals(current.bytes(), requireBytes(expected.expected()));
        }
        var expected = (ZLinkStoreVersionCondition) condition;
        Entry current = live(requireKey(expected.key()), now);
        return current != null && current.version().equals(expected.expected());
    }

    private Entry live(String key, Instant now) {
        Entry entry = rows.get(key);
        if (entry != null && entry.expiresAt() != null && !entry.expiresAt().isAfter(now)) {
            rows.remove(key);
            return null;
        }
        return entry;
    }

    private static void validateUniqueKeys(
            List<ZLinkStoreCondition> conditions, List<ZLinkStoreMutation> mutations) {
        var conditionKeys = new HashSet<String>();
        var mutationKeys = new HashSet<String>();
        for (var condition : conditions) {
            for (var conditionKey : condition.keys()) {
                String key = requireKey(conditionKey);
                if (!conditionKeys.add(key)) {
                    throw new IllegalArgumentException("duplicate condition key");
                }
            }
            if (condition instanceof ZLinkStoreValueCondition value) {
                requireValueSize(value.expected());
            }
        }
        for (var mutation : mutations) {
            String key = requireKey(mutation.key());
            if (!mutationKeys.add(key)) {
                throw new IllegalArgumentException("duplicate mutation key");
            }
            if (mutation instanceof ZLinkStorePut put) {
                byte[] bytes = put.bytes();
                requireValueSize(bytes);
                if (put.retention() != null
                        && (put.retention().isZero() || put.retention().isNegative())) {
                    throw new IllegalArgumentException("retention must be positive");
                }
            }
        }
    }

    private static String requireKey(ZLinkStoreKey key) {
        String value =
                Objects.requireNonNull(Objects.requireNonNull(key, "key").value(), "key.value");
        int size = value.getBytes(StandardCharsets.UTF_8).length;
        if (size < 1 || size > MAXIMUM_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "key must be 1.." + MAXIMUM_KEY_BYTES + " UTF-8 bytes");
        }
        return value;
    }

    private static int compareUtf8(String left, String right) {
        byte[] leftBytes = left.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = right.getBytes(StandardCharsets.UTF_8);
        int commonLength = Math.min(leftBytes.length, rightBytes.length);
        for (int i = 0; i < commonLength; i++) {
            int comparison =
                    Integer.compare(
                            Byte.toUnsignedInt(leftBytes[i]), Byte.toUnsignedInt(rightBytes[i]));
            if (comparison != 0) return comparison;
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }

    private static byte[] requireBytes(byte[] bytes) {
        requireValueSize(bytes);
        return bytes.clone();
    }

    private static void requireValueSize(byte[] bytes) {
        if (Objects.requireNonNull(bytes, "bytes").length
                > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    "value exceeds "
                            + (ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES / (1024 * 1024))
                            + " MiB");
        }
    }

    private static void requireActive(ZLinkStoreCancellation cancellation) {
        if (Objects.requireNonNull(cancellation, "cancellation").isCancellationRequested()) {
            throw new CancellationException();
        }
    }

    private record Entry(byte[] bytes, ZLinkStoreVersion version, Instant expiresAt) {
        private ZLinkStoreValue value(Instant now) {
            return new ZLinkStoreValue(bytes, version, expiresAt, now);
        }
    }

    private record ScanSnapshot(
            String prefix, List<ZLinkStoreScanItem> items, Instant storeNow, Instant expiresAt) {}
}
