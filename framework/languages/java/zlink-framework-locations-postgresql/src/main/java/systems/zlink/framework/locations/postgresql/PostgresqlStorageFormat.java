package systems.zlink.framework.locations.postgresql;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_STORE_TIME_MILLIS;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;

final class PostgresqlStorageFormat {
    static final String ACQUIRE_LOCKS =
            "SELECT pg_advisory_xact_lock(number) FROM unnest(?::bigint[]) AS locks(number) ORDER"
                    + " BY number";
    static final int MAX_SNAPSHOTS = 4;
    static final Duration SNAPSHOT_LIFETIME = Duration.ofMinutes(5);

    private PostgresqlStorageFormat() {}

    static String decodeKey(byte[] value) throws IOException {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException invalid) {
            throw PostgresqlStore.failure();
        }
    }

    static long lockNumber(byte[] namespace, byte[] key) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(namespace);
            digest.update((byte) 0);
            return ByteBuffer.wrap(digest.digest(key)).getLong();
        } catch (NoSuchAlgorithmException unavailable) {
            throw new AssertionError(unavailable);
        }
    }

    static String version(long value) throws IOException {
        if (value < 1) throw PostgresqlStore.failure();
        return "p1:" + value;
    }

    static Instant time(long value) throws IOException {
        if (value < 0 || value > MAX_STORE_TIME_MILLIS) throw PostgresqlStore.failure();
        return Instant.ofEpochMilli(value);
    }
}
