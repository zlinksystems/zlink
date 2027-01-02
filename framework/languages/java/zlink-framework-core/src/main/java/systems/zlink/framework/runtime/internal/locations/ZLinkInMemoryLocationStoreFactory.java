package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;

import java.time.Clock;
import java.util.Objects;
import java.util.function.Function;

/**
 * Internal factory for creating empty, clock-bound {@link ZLinkInMemoryLocationStore} instances.
 */
public final class ZLinkInMemoryLocationStoreFactory {
    private static volatile Function<Clock, ZLinkInMemoryLocationStore> emptyFactory;

    private ZLinkInMemoryLocationStoreFactory() {}

    public static void registerEmptyFactory(Function<Clock, ZLinkInMemoryLocationStore> factory) {
        emptyFactory = Objects.requireNonNull(factory, "factory");
    }

    public static ZLinkInMemoryLocationStore createEmpty(Clock clock) {
        Objects.requireNonNull(clock, "clock");
        Function<Clock, ZLinkInMemoryLocationStore> factory = emptyFactory;
        if (factory == null) {
            new ZLinkInMemoryLocationStore();
            factory = emptyFactory;
        }
        return Objects.requireNonNull(factory, "emptyFactory").apply(clock);
    }
}
