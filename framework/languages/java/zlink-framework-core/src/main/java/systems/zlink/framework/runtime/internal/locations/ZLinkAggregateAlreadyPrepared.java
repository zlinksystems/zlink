package systems.zlink.framework.runtime.internal.locations;

import java.util.Map;
import java.util.Objects;

public record ZLinkAggregateAlreadyPrepared(
        ZLinkAggregateFence fence, Map<String, Long> targetOwnerGenerations)
        implements ZLinkAggregatePrepareResult {
    public ZLinkAggregateAlreadyPrepared {
        Objects.requireNonNull(fence, "fence");
        targetOwnerGenerations =
                targetOwnerGenerations == null ? Map.of() : Map.copyOf(targetOwnerGenerations);
    }

    public ZLinkAggregateAlreadyPrepared(ZLinkAggregateFence fence) {
        this(fence, Map.of());
    }
}
