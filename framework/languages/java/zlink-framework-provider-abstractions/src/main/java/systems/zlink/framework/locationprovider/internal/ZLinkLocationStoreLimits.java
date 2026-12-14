package systems.zlink.framework.locationprovider.internal;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkStoreAdd;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreSumAtMostCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;

import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Limits shared by Framework Location Store repositories and providers. */
public final class ZLinkLocationStoreLimits {
    /** Maximum bytes in one Location Store value. */
    public static final int MAXIMUM_VALUE_BYTES = 1024 * 1024;

    /** Maximum unique keys referenced by one conditional Location Store batch. */
    public static final int MAXIMUM_BATCH_KEYS = 2048;

    public static final int MAXIMUM_KEY_BYTES = 1024;
    public static final int MAXIMUM_VERSION_BYTES = 4096;
    public static final int MAXIMUM_CURSOR_BYTES = 4096;
    public static final int MAXIMUM_NAMESPACE_BYTES = 64;
    public static final int MAXIMUM_REFERENCE_BYTES = 4096;
    public static final int MAX_ENCODED_BLOB_BYTES = 64 * 1024 * 1024 + 23;
    public static final int ENCODED_ITEM_OVERHEAD_BYTES = 128;
    public static final int MAXIMUM_ENCODED_PAGE_BYTES = 4 * 1024 * 1024;
    public static final int MAXIMUM_SCAN_ITEMS = 1000;
    public static final long MAXIMUM_ENCODED_BATCH_BYTES = 4L * 1024 * 1024;

    public static final long MAX_STORE_TIME_MILLIS = 9_223_372_036_854L;

    private ZLinkLocationStoreLimits() {}

    public enum BatchLimit {
        WITHIN_LIMITS,
        TOO_MANY_KEYS,
        TOO_MANY_BYTES
    }

    public static int encodedItemBytes(int keyBytes, int valueBytes) {
        return keyBytes + valueBytes + ENCODED_ITEM_OVERHEAD_BYTES;
    }

    public static BatchLimit batchLimit(ZLinkStoreWriteRequest request) {
        var keys = new HashSet<ZLinkStoreKey>();
        long bytes = 0;
        for (var condition : request.conditions()) {
            keys.addAll(condition.keys());
            bytes += encodedBytes(condition);
        }
        for (var mutation : request.mutations()) {
            keys.add(mutation.key());
            bytes += encodedBytes(mutation);
        }
        return batchLimit(keys, bytes);
    }

    /** Validates the provider request and returns its keys in first-use order. */
    public static Set<ZLinkStoreKey> validateWrite(ZLinkStoreWriteRequest request) {
        if (request == null) throw new IllegalArgumentException("A Store batch is required.");
        var keys = new LinkedHashSet<ZLinkStoreKey>();
        long bytes = measure(request, keys);
        switch (batchLimit(keys, bytes)) {
            case TOO_MANY_KEYS ->
                    throw new IllegalArgumentException(
                            "A conditional batch can reference at most "
                                    + MAXIMUM_BATCH_KEYS
                                    + " keys.");
            case TOO_MANY_BYTES ->
                    throw new IllegalArgumentException(
                            "The encoded Store batch exceeds "
                                    + (MAXIMUM_ENCODED_BATCH_BYTES / (1024 * 1024))
                                    + " MiB.");
            case WITHIN_LIMITS -> {
                return keys;
            }
        }
        throw new AssertionError();
    }

    private static long measure(ZLinkStoreWriteRequest request, Set<ZLinkStoreKey> keys) {
        long bytes = 0;
        for (var condition : request.conditions()) {
            for (var key : condition.keys()) {
                bytes += validateKey(key).length;
                if (!keys.add(key))
                    throw new IllegalArgumentException("A key cannot occur twice in conditions.");
            }
            if (condition instanceof ZLinkStoreVersionCondition version) {
                bytes +=
                        validateUtf8(
                                        version.expected() == null
                                                ? null
                                                : version.expected().value(),
                                        MAXIMUM_VERSION_BYTES,
                                        false)
                                .length;
            } else if (condition instanceof ZLinkStoreValueCondition value) {
                bytes += valueBytes(value.expected());
            } else if (condition instanceof ZLinkStoreSumAtMostCondition sum) {
                bytes += Long.toString(sum.delta()).length() + Long.toString(sum.limit()).length();
            }
        }
        var mutationKeys = new HashSet<ZLinkStoreKey>();
        for (var mutation : request.mutations()) {
            var key = mutation.key();
            bytes += validateKey(key).length;
            if (!mutationKeys.add(key))
                throw new IllegalArgumentException("A key cannot occur twice in mutations.");
            keys.add(key);
            if (mutation instanceof ZLinkStorePut put) {
                bytes += valueBytes(put.bytes());
            } else if (mutation instanceof ZLinkStoreAdd add) {
                bytes += Long.toString(add.delta()).length();
            }
        }
        return bytes;
    }

    private static BatchLimit batchLimit(Set<ZLinkStoreKey> keys, long bytes) {
        if (keys.size() > MAXIMUM_BATCH_KEYS) return BatchLimit.TOO_MANY_KEYS;
        return bytes > MAXIMUM_ENCODED_BATCH_BYTES
                ? BatchLimit.TOO_MANY_BYTES
                : BatchLimit.WITHIN_LIMITS;
    }

    public static byte[] validateKey(ZLinkStoreKey key) {
        return validateKey(key == null ? null : key.value(), false);
    }

    public static byte[] validateKey(String value, boolean prefix) {
        return validateUtf8(value, MAXIMUM_KEY_BYTES, prefix);
    }

    public static void validateCursor(String value) {
        validateUtf8(value, MAXIMUM_CURSOR_BYTES, false);
    }

    public static byte[] relocationReferenceBytes(ZLinkBlobReference reference) {
        return validateUtf8(
                reference == null ? null : reference.value(), MAXIMUM_REFERENCE_BYTES, false);
    }

    /** Validates a Store namespace (1..64 UTF-8 bytes, no NUL) and returns its UTF-8 bytes. */
    public static byte[] validateNamespace(String namespace) {
        var bytes = validateUtf8(namespace, MAXIMUM_NAMESPACE_BYTES, false);
        if (namespace.indexOf(0) >= 0)
            throw new IllegalArgumentException("Invalid Store namespace.");
        return bytes;
    }

    public static byte[] validateUtf8(String value, int maximum, boolean allowEmpty) {
        if (value != null && (allowEmpty || !value.isEmpty())) {
            try {
                var encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(value));
                if (encoded.remaining() <= maximum) {
                    var bytes = new byte[encoded.remaining()];
                    encoded.get(bytes);
                    return bytes;
                }
            } catch (CharacterCodingException invalid) {
                throw new IllegalArgumentException("Invalid Store UTF-8 encoding.", invalid);
            }
        }
        throw new IllegalArgumentException(
                "Store text must contain "
                        + (allowEmpty ? 0 : 1)
                        + ".."
                        + maximum
                        + " UTF-8 bytes.");
    }

    public static long retentionMillis(Duration retention) {
        if (retention == null || retention.isZero() || retention.isNegative()) {
            throw new IllegalArgumentException("Store retention must be positive.");
        }
        try {
            return Math.addExact(
                    Math.multiplyExact(retention.getSeconds(), 1000L),
                    (retention.getNano() + 999_999L) / 1_000_000L);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Store retention is too large.", overflow);
        }
    }

    public static long retentionExpiry(long storeNow, long retentionMillis) {
        if (retentionMillis > MAX_STORE_TIME_MILLIS - storeNow) {
            throw new IllegalArgumentException("Store expiry exceeds its bound.");
        }
        return storeNow + retentionMillis;
    }

    /** Normalized retention aligned with the original batch mutation order. */
    public static final class BatchRetention {
        private static final BatchRetention DURABLE = new BatchRetention(null, 0);

        private final long[] millis;
        private final long maximum;

        private BatchRetention(long[] millis, long maximum) {
            this.millis = millis;
            this.maximum = maximum;
        }

        public static BatchRetention normalize(List<ZLinkStoreMutation> mutations) {
            long[] millis = null;
            long maximum = 0;
            for (int index = 0; index < mutations.size(); index++) {
                if (mutations.get(index) instanceof ZLinkStorePut put && put.retention() != null) {
                    long normalized = retentionMillis(put.retention());
                    if (millis == null) millis = new long[mutations.size()];
                    millis[index] = normalized;
                    maximum = Math.max(maximum, normalized);
                }
            }
            return millis == null ? DURABLE : new BatchRetention(millis, maximum);
        }

        /** Normalized retention of the Put at this mutation index, or 0 when it is durable. */
        public long millisAt(int index) {
            return millis == null ? 0 : millis[index];
        }

        /** Largest retention in the batch, or 0 when no Put has a retention. */
        public long maximum() {
            return maximum;
        }

        public void validateAt(long storeNow) {
            if (maximum != 0) retentionExpiry(storeNow, maximum);
        }

        // The largest retention was checked at this attempt's StoreNow before applying.
        public long expiryAt(int index, long storeNow, long durable) {
            long retention = millis == null ? 0 : millis[index];
            return retention == 0 ? durable : storeNow + retention;
        }
    }

    private static int valueBytes(byte[] value) {
        if (value == null || value.length > MAXIMUM_VALUE_BYTES)
            throw new IllegalArgumentException("A Location Store value can contain at most 1 MiB.");
        return value.length;
    }

    public static long encodedBytes(ZLinkStoreCondition condition) {
        long bytes = 0;
        for (var key : condition.keys()) bytes += utf8Length(key.value());
        if (condition instanceof ZLinkStoreVersionCondition version)
            return bytes + utf8Length(version.expected().value());
        if (condition instanceof ZLinkStoreValueCondition value)
            return bytes + value.expected().length;
        if (condition instanceof ZLinkStoreSumAtMostCondition sum)
            return bytes
                    + Long.toString(sum.delta()).length()
                    + Long.toString(sum.limit()).length();
        return bytes;
    }

    public static long encodedBytes(ZLinkStoreMutation mutation) {
        long bytes = utf8Length(mutation.key().value());
        if (mutation instanceof ZLinkStorePut put) return bytes + put.bytes().length;
        if (mutation instanceof ZLinkStoreAdd add)
            return bytes + Long.toString(add.delta()).length();
        return bytes;
    }

    private static int utf8Length(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }
}
