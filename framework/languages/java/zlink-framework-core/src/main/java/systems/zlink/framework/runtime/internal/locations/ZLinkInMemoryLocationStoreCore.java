package systems.zlink.framework.runtime.internal.locations;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Internal implementation backing the official in-memory Location Store and internal test fakes.
 */
public final class ZLinkInMemoryLocationStoreCore implements ZLinkLocationStore {
    private static final int MAXIMUM_KEY_BYTES = 1024;
    private static final long MAXIMUM_ENCODED_PAGE_BYTES = 4L * 1024 * 1024;
    private static final Duration SCAN_RETENTION = Duration.ofMinutes(1);
    private static final String GENERATION_FLOOR_KEY = "zlink:v12:generation-floor";
    private static final String OWNER_COUNTER_KEY = "zlink:v11:owner-counter";
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    private final Instant originWall;
    private final long originNanos;
    private final LongSupplier monotonicNanos;
    private final String versionPrefix;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<String, Entry> rows = new HashMap<>();
    private final TreeSet<ExpiryEntry> expiryIndex = new TreeSet<>();
    private final LinkedHashMap<String, ScanSnapshot> snapshots = new LinkedHashMap<>();
    private long version;

    public ZLinkInMemoryLocationStoreCore(Clock clock, boolean seedInitialCounters) {
        this(Objects.requireNonNull(clock, "clock").instant(), clock, seedInitialCounters);
    }

    private ZLinkInMemoryLocationStoreCore(Instant base, Clock clock, boolean seedInitialCounters) {
        this(
                () -> base,
                () -> Duration.between(base, clock.instant()).toNanos(),
                seedInitialCounters);
    }

    public ZLinkInMemoryLocationStoreCore(
            Supplier<Instant> wallClock, LongSupplier monotonicNanos, boolean seedInitialCounters) {
        Objects.requireNonNull(wallClock, "wallClock");
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonicNanos");
        this.originWall = Objects.requireNonNull(wallClock.get(), "originWall");
        this.originNanos = this.monotonicNanos.getAsLong();
        this.versionPrefix = generateVersionPrefix();

        if (seedInitialCounters) {
            long initialValue = Math.max(1L, originWall.toEpochMilli());
            byte[] initialBytes = Long.toString(initialValue).getBytes(StandardCharsets.UTF_8);
            rows.put(GENERATION_FLOOR_KEY, new Entry(initialBytes, nextVersion(), null));
            rows.put(OWNER_COUNTER_KEY, new Entry(initialBytes, nextVersion(), null));
        }
    }

    public CompletionStage<Integer> expiryIndexSizeForTesting() {
        return stateLane.runNowOrQueue(expiryIndex::size);
    }

    public CompletionStage<Integer> entryCountForTesting() {
        return stateLane.runNowOrQueue(rows::size);
    }

    public CompletionStage<Integer> activeSnapshotCountForTesting() {
        return stateLane.runNowOrQueue(snapshots::size);
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        requireActive(cancellation);
        String value = requireKey(key);
        return stateLane.runNowOrQueue(
                () -> {
                    Instant now = now();
                    removeExpired(now);
                    removeExpiredSnapshots(now);
                    Entry entry = rows.get(value);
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
                    Instant now = now();
                    removeExpired(now);
                    removeExpiredSnapshots(now);
                    var resolved = new ArrayList<ZLinkStoreMutation>(mutations.size());
                    try {
                        for (var condition : conditions) {
                            if (!matches(condition)) {
                                return new ZLinkStoreWriteConflict(now);
                            }
                        }
                        for (var mutation : mutations) {
                            resolved.add(
                                    mutation instanceof ZLinkStoreAdd add
                                            ? add.resolve(counterBytes(add.key()))
                                            : mutation);
                        }
                    } catch (ArithmeticException corrupt) {
                        return new ZLinkStoreWriteCorrupt(now);
                    }
                    Instant[] preparedExpiries = new Instant[resolved.size()];
                    for (int i = 0; i < resolved.size(); i++) {
                        if (resolved.get(i) instanceof ZLinkStorePut put
                                && put.retention() != null) {
                            preparedExpiries[i] =
                                    now.plusMillis(
                                            ZLinkLocationStoreLimits.retentionMillis(
                                                    put.retention()));
                        }
                    }
                    Map<ZLinkStoreKey, ZLinkStoreVersion> putVersions = new LinkedHashMap<>();
                    for (int i = 0; i < resolved.size(); i++) {
                        ZLinkStoreMutation mutation = resolved.get(i);
                        if (mutation instanceof ZLinkStoreDelete delete) {
                            deleteRow(requireKey(delete.key()));
                        } else if (mutation instanceof ZLinkStorePut put) {
                            String key = requireKey(put.key());
                            byte[] bytes = put.bytes().clone();
                            ZLinkStoreVersion next = nextVersion();
                            putRow(key, bytes, next, preparedExpiries[i]);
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
                    Instant now = now();
                    removeExpired(now);
                    removeExpiredSnapshots(now);

                    if (request.cursor() != null) {
                        String[] cursor = request.cursor().value().split(":", 2);
                        String snapshotId = cursor[0];
                        int offset = -1;
                        if (cursor.length == 2) {
                            try {
                                offset = Integer.parseInt(cursor[1]);
                            } catch (NumberFormatException invalidOffset) {
                                // Invalid offsets retain -1 for the expiry check.
                            }
                        }
                        ScanSnapshot snapshot = snapshots.get(snapshotId);
                        if (snapshot == null
                                || !snapshot.prefix().equals(prefix)
                                || offset <= 0
                                || offset >= snapshot.items().size()) {
                            return new ZLinkStoreScanExpired();
                        }
                        int end = sliceEnd(snapshot.items(), offset, request.limit());
                        List<ZLinkStoreScanItem> page =
                                List.copyOf(snapshot.items().subList(offset, end));
                        ZLinkStoreScanCursor next =
                                end < snapshot.items().size()
                                        ? new ZLinkStoreScanCursor(snapshotId + ":" + end)
                                        : null;
                        if (next == null) {
                            snapshots.remove(snapshotId);
                        }
                        return new ZLinkStoreScanPageResult(
                                new ZLinkStoreScanPage(page, next, snapshot.storeNow()));
                    }

                    List<ZLinkStoreScanItem> items =
                            rows.entrySet().stream()
                                    .filter(entry -> entry.getKey().startsWith(prefix))
                                    .sorted(
                                            Map.Entry.comparingByKey(
                                                    ZLinkInMemoryLocationStoreCore::compareUtf8))
                                    .map(
                                            entry ->
                                                    new ZLinkStoreScanItem(
                                                            new ZLinkStoreKey(entry.getKey()),
                                                            entry.getValue().value(now)))
                                    .toList();
                    int end = sliceEnd(items, 0, request.limit());
                    List<ZLinkStoreScanItem> page = List.copyOf(items.subList(0, end));
                    ZLinkStoreScanCursor next = null;
                    if (end < items.size()) {
                        String snapshotId = UUID.randomUUID().toString();
                        snapshots.put(
                                snapshotId,
                                new ScanSnapshot(prefix, items, now, now().plus(SCAN_RETENTION)));
                        next = new ZLinkStoreScanCursor(snapshotId + ":" + end);
                    }
                    return new ZLinkStoreScanPageResult(new ZLinkStoreScanPage(page, next, now));
                });
    }

    private Instant now() {
        return originWall.plusNanos(monotonicNanos.getAsLong() - originNanos);
    }

    private ZLinkStoreVersion nextVersion() {
        return new ZLinkStoreVersion(versionPrefix + ":" + Long.toUnsignedString(++version));
    }

    private static String generateVersionPrefix() {
        byte[] bytes = new byte[16];
        RANDOM.nextBytes(bytes);
        return HEX.formatHex(bytes);
    }

    private void putRow(String key, byte[] bytes, ZLinkStoreVersion next, Instant expiresAt) {
        Entry previous = rows.get(key);
        if (previous != null && previous.expiresAt() != null) {
            expiryIndex.remove(new ExpiryEntry(previous.expiresAt(), key));
        }
        if (expiresAt != null) {
            expiryIndex.add(new ExpiryEntry(expiresAt, key));
        }
        rows.put(key, new Entry(bytes, next, expiresAt));
    }

    private void deleteRow(String key) {
        Entry removed = rows.remove(key);
        if (removed != null && removed.expiresAt() != null) {
            expiryIndex.remove(new ExpiryEntry(removed.expiresAt(), key));
        }
    }

    private void removeExpired(Instant now) {
        while (!expiryIndex.isEmpty() && !expiryIndex.first().expiresAt().isAfter(now)) {
            ExpiryEntry earliest = expiryIndex.pollFirst();
            rows.remove(earliest.key());
        }
    }

    private void removeExpiredSnapshots(Instant now) {
        var iterator = snapshots.entrySet().iterator();
        while (iterator.hasNext()) {
            if (!iterator.next().getValue().expiresAt().isBefore(now)) {
                break;
            }
            iterator.remove();
        }
    }

    private static int sliceEnd(List<ZLinkStoreScanItem> items, int offset, int limit) {
        int end = offset;
        long encodedBytes = 0;
        while (end < items.size() && end - offset < limit) {
            ZLinkStoreScanItem item = items.get(end);
            long itemBytes =
                    item.key().value().getBytes(StandardCharsets.UTF_8).length
                            + item.value().version().value().getBytes(StandardCharsets.UTF_8).length
                            + item.value().bytes().length;
            if (end != offset && encodedBytes + itemBytes > MAXIMUM_ENCODED_PAGE_BYTES) {
                break;
            }
            encodedBytes += itemBytes;
            end++;
        }
        return end;
    }

    private byte[] counterBytes(ZLinkStoreKey key) {
        Entry entry = rows.get(requireKey(key));
        return entry == null ? null : entry.bytes();
    }

    private boolean matches(ZLinkStoreCondition condition) {
        if (condition instanceof ZLinkStoreSumAtMostCondition sum) {
            return sum.matches(this::counterBytes);
        }
        if (condition instanceof ZLinkStoreMissingCondition missing) {
            return !rows.containsKey(requireKey(missing.key()));
        }
        if (condition instanceof ZLinkStoreValueCondition expected) {
            Entry current = rows.get(requireKey(expected.key()));
            return current != null
                    && Arrays.equals(current.bytes(), requireBytes(expected.expected()));
        }
        var expected = (ZLinkStoreVersionCondition) condition;
        Entry current = rows.get(requireKey(expected.key()));
        return current != null && current.version().equals(expected.expected());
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
        return bytes;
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

    private record ExpiryEntry(Instant expiresAt, String key) implements Comparable<ExpiryEntry> {
        @Override
        public int compareTo(ExpiryEntry other) {
            int cmp = expiresAt.compareTo(other.expiresAt);
            return cmp != 0 ? cmp : key.compareTo(other.key);
        }
    }

    private record ScanSnapshot(
            String prefix, List<ZLinkStoreScanItem> items, Instant storeNow, Instant expiresAt) {}
}
