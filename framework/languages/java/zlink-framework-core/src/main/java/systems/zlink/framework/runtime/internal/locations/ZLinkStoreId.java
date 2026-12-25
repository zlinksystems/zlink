/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.HexFormat;

/** The random 16 bytes that name one Location Store namespace (Location Store §8.1). */
public record ZLinkStoreId(long high, long low) {
    public static final int BYTES = 16;
    private static final SecureRandom RANDOM = new SecureRandom();

    public static ZLinkStoreId random() {
        var bytes = new byte[BYTES];
        RANDOM.nextBytes(bytes);
        return of(bytes);
    }

    public static ZLinkStoreId of(byte[] bytes) {
        if (bytes.length != BYTES)
            throw new IllegalArgumentException(
                    "A Store ID has " + BYTES + " bytes, not " + bytes.length);
        var buffer = ByteBuffer.wrap(bytes);
        return new ZLinkStoreId(buffer.getLong(), buffer.getLong());
    }

    public byte[] bytes() {
        return ByteBuffer.allocate(BYTES).putLong(high).putLong(low).array();
    }

    @Override
    public String toString() {
        return HexFormat.of().formatHex(bytes());
    }
}
