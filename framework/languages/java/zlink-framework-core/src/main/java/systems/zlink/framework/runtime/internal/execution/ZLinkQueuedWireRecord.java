package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.util.List;
import java.util.Objects;

/** An accepted queue record and its original frozen wire data. */
public record ZLinkQueuedWireRecord(long sequence, WireRecord payload) {
    public ZLinkQueuedWireRecord {
        if (sequence <= 0) {
            throw new IllegalArgumentException("queue record sequence must be positive");
        }
        Objects.requireNonNull(payload, "payload");
    }

    public record Seal(long serial, List<ZLinkQueuedWireRecord> captured) {
        public Seal {
            captured = List.copyOf(captured);
        }
    }
}
