package systems.zlink.framework.runtime.internal.locations;

import java.util.Map;
import java.util.Objects;

public record ZLinkAggregatePrepared(
        ZLinkAggregateFence fence, Map<String, Long> targetOwnerGenerations)
        implements ZLinkAggregatePrepareResult {
    public ZLinkAggregatePrepared {
        Objects.requireNonNull(fence, "fence");
        targetOwnerGenerations =
                targetOwnerGenerations == null ? Map.of() : Map.copyOf(targetOwnerGenerations);
    }

    public ZLinkAggregatePrepared(ZLinkAggregateFence fence) {
        this(fence, Map.of());
    }
}
