/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contracts.messaging;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.internal.ContractAccess;

/** Caller-owned reusable output for one framed STREAM packet. */
public final class StreamPacket implements AutoCloseable {
    private record Contents(RoutingId routingId, Message header, Message body) {}
    private static final Contents EMPTY = new Contents(null, null, null);
    private static final Contents RECEIVING = new Contents(null, null, null);
    private final AtomicReference<Contents> contents = new AtomicReference<>(EMPTY);

    static {
        ContractAccess.register(new ContractAccess.StreamPacketAccess() {
            @Override
            public void begin(StreamPacket packet) {
                packet.beginReceive();
            }

            @Override
            public void complete(StreamPacket packet, RoutingId routingId,
                                 Message header, Message body) {
                packet.completeReceive(routingId, header, body);
            }

            @Override
            public void fail(StreamPacket packet) {
                packet.failReceive();
            }
        });
    }

    public StreamPacket() {
    }

    public boolean isEmpty() {
        Contents current = contents.get();
        return current == EMPTY || current == RECEIVING;
    }

    public Optional<RoutingId> routingId() {
        return Optional.ofNullable(contents.get().routingId);
    }

    public Message header() {
        Message header = contents.get().header;
        if (header == null)
            throw new IllegalStateException("stream packet is empty");
        return header;
    }

    public Message body() {
        Message body = contents.get().body;
        if (body == null)
            throw new IllegalStateException("stream packet is empty");
        return body;
    }

    @Override
    public void close() {
        reset(EMPTY);
    }

    private void beginReceive() {
        reset(RECEIVING);
    }

    private void completeReceive(RoutingId routingId, Message header, Message body) {
        if (!contents.compareAndSet(RECEIVING, new Contents(routingId, header, body)))
            throw new IllegalStateException("stream packet receive is not active");
    }

    private void failReceive() {
        contents.compareAndSet(RECEIVING, EMPTY);
    }

    private void reset(Contents next) {
        Contents previous;
        do {
            previous = contents.get();
            if (previous == RECEIVING)
                throw new IllegalStateException("stream packet receive is active");
        } while (!contents.compareAndSet(previous, next));
        closeQuietly(previous.header);
        closeQuietly(previous.body);
    }

    private static void closeQuietly(Message message) {
        if (message == null)
            return;
        try {
            message.close();
        } catch (RuntimeException ignored) {
        }
    }
}
