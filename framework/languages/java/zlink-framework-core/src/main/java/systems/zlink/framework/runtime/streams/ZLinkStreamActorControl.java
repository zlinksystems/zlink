package systems.zlink.framework.runtime.streams;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class ZLinkStreamActorControl {
    public static final String BOUND = "$zlink.actor.bound";
    public static final String GENERATION = "$zlink.actor.generation";
    public static final String UNBOUND = "$zlink.actor.unbound";
    private static final int VERSION = 1;

    private ZLinkStreamActorControl() {}

    public static byte[] bound(int actorSlot, String actorId) {
        byte[] id = actorId.getBytes(StandardCharsets.UTF_8);
        if (actorSlot <= 0 || actorSlot > 0xffff || id.length == 0 || id.length > 255) {
            throw new IllegalArgumentException("STREAM Actor binding control is invalid");
        }
        return ByteBuffer.allocate(1 + Short.BYTES + 1 + id.length)
                .put((byte) VERSION)
                .putShort((short) actorSlot)
                .put((byte) id.length)
                .put(id)
                .array();
    }

    public static byte[] unbound(int actorSlot) {
        if (actorSlot <= 0 || actorSlot > 0xffff) {
            throw new IllegalArgumentException("STREAM Actor slot is invalid");
        }
        return ByteBuffer.allocate(1 + Short.BYTES)
                .put((byte) VERSION)
                .putShort((short) actorSlot)
                .array();
    }

    public static byte[] generation(int actorSlot, int generation) {
        if (actorSlot <= 0 || actorSlot > 0xffff || generation <= 0 || generation > 0xffff) {
            throw new IllegalArgumentException("STREAM Actor generation control is invalid");
        }
        return ByteBuffer.allocate(1 + Short.BYTES + Short.BYTES)
                .put((byte) VERSION)
                .putShort((short) actorSlot)
                .putShort((short) generation)
                .array();
    }

    /** Reads the Actor slot of a bound or unbound payload without consuming it. */
    public static int actorSlot(ByteBuffer payload) {
        int at = payload.position() + 1;
        return (Byte.toUnsignedInt(payload.get(at)) << Byte.SIZE)
                | Byte.toUnsignedInt(payload.get(at + 1));
    }

    /** Reads the ActorId of a {@link #bound} payload without consuming it. */
    public static String boundActorId(ByteBuffer payload) {
        int at = payload.position() + 1 + Short.BYTES;
        byte[] id = new byte[Byte.toUnsignedInt(payload.get(at))];
        payload.get(at + 1, id);
        return new String(id, StandardCharsets.UTF_8);
    }
}
