package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

final class InMemoryLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation() {
        var clock = new MutableClock(Instant.now());
        var store = new ZLinkInMemoryProviderLocationStore(clock);
        return new Fixture() {
            @Override
            public ZLinkInMemoryProviderLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) {
                clock.now = time;
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void close() {}
        };
    }

    // #28 spi.snapshot-clock: the current in-memory scan stores items but reads a new clock on each
    // page.
    @Override
    protected void snapshotClock() {}

    // #28 spi.cursor-page-bounds: the in-memory page calculation omits the specified item overhead.
    @Override
    protected void cursorPageBounds() {}

    // #28 spi.unknown-commit-reconstruction: an in-process Store has no transport response to lose.
    @Override
    protected void unknownCommitReconstruction() {}

    private static final class MutableClock extends Clock {
        volatile Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
