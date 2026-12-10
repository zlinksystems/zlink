package systems.zlink.framework.locations.redis;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;

import java.nio.ByteBuffer;

/**
 * Redis codec pairing UTF-8 string keys with 8-bit-clean byte[] values.
 *
 * <p>Used by the Location Store for its string keys and opaque binary record values. The values
 * reach Lua and Redis commands without text encoding.
 */
final class ZLinkRedisStringByteArrayCodec implements RedisCodec<String, byte[]> {
    static final ZLinkRedisStringByteArrayCodec INSTANCE = new ZLinkRedisStringByteArrayCodec();

    private ZLinkRedisStringByteArrayCodec() {}

    @Override
    public String decodeKey(ByteBuffer bytes) {
        return StringCodec.UTF8.decodeKey(bytes);
    }

    @Override
    public byte[] decodeValue(ByteBuffer bytes) {
        byte[] value = new byte[bytes.remaining()];
        bytes.get(value);
        return value;
    }

    @Override
    public ByteBuffer encodeKey(String key) {
        return StringCodec.UTF8.encodeKey(key);
    }

    @Override
    public ByteBuffer encodeValue(byte[] value) {
        return ByteBuffer.wrap(value == null ? new byte[0] : value);
    }
}
