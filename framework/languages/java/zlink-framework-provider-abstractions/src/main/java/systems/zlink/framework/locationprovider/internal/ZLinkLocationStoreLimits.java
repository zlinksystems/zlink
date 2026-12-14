package systems.zlink.framework.locationprovider.internal;

import systems.zlink.framework.locationprovider.ZLinkStoreAdd;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreSumAtMostCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;

/** Limits shared by Framework Location Store repositories and providers. */
public final class ZLinkLocationStoreLimits {
    /** Maximum bytes in one Location Store value. */
    public static final int MAXIMUM_VALUE_BYTES = 1024 * 1024;

    /** Maximum unique keys referenced by one conditional Location Store batch. */
    public static final int MAXIMUM_BATCH_KEYS = 2048;

    public static final int MAXIMUM_SCAN_ITEMS = 1000;
    public static final long MAXIMUM_ENCODED_BATCH_BYTES = 4L * 1024 * 1024;

    private ZLinkLocationStoreLimits() {}

    public enum BatchLimit {
        WITHIN_LIMITS,
        TOO_MANY_KEYS,
        TOO_MANY_BYTES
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
        if (keys.size() > MAXIMUM_BATCH_KEYS) {
            return BatchLimit.TOO_MANY_KEYS;
        }
        return bytes > MAXIMUM_ENCODED_BATCH_BYTES
                ? BatchLimit.TOO_MANY_BYTES
                : BatchLimit.WITHIN_LIMITS;
    }

    public static long encodedBytes(ZLinkStoreCondition condition) {
        long bytes = 0;
        for (var key : condition.keys()) bytes += utf8Length(key.value());
        if (condition instanceof ZLinkStoreVersionCondition version) {
            return bytes + utf8Length(version.expected().value());
        }
        if (condition instanceof ZLinkStoreValueCondition value) {
            return bytes + value.expected().length;
        }
        if (condition instanceof ZLinkStoreSumAtMostCondition sum) {
            return bytes
                    + Long.toString(sum.delta()).length()
                    + Long.toString(sum.limit()).length();
        }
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
