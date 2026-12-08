/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.framework;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.StreamSocket;

/** Qualified internal bridge for Framework-owned raw STREAM framing. */
public final class FrameworkStreamOperations {
    private static volatile NativeAccess access;

    private FrameworkStreamOperations() {
    }

    public interface Access {
        CompletionStage<Void> send(
            StreamSocket socket,
            RoutingId routingId,
            List<Message> parts,
            Duration timeout);
        default boolean sendUnreliable(
            StreamSocket socket, RoutingId routingId, int channel, int generation,
            int headerLength, ByteBuffer body) {
            return nativeAccess().unreliable().send(
                socket, routingId, channel, generation, headerLength, body);
        }
    }

    public interface UnreliableAccess {
        boolean send(StreamSocket socket, RoutingId routingId, int channel, int generation,
                     int headerLength, ByteBuffer body);
    }

    private record NativeAccess(Access reliable, UnreliableAccess unreliable) {}

    public static void register(Access reliable, UnreliableAccess unreliable) {
        access = new NativeAccess(
            Objects.requireNonNull(reliable, "reliable"),
            Objects.requireNonNull(unreliable, "unreliable"));
    }

    public static CompletionStage<Void> send(
        StreamSocket socket,
        RoutingId routingId,
        List<Message> parts,
        Duration timeout) {
        return nativeAccess().reliable().send(socket, routingId, parts, timeout);
    }

    private static NativeAccess nativeAccess() {
        NativeAccess current = access;
        if (current == null) {
            throw new IllegalStateException(
                "native STREAM runtime access is unavailable");
        }
        return current;
    }
}
