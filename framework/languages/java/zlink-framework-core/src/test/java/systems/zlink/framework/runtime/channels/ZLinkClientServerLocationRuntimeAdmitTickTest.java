package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLiveLocationRows;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

final class ZLinkClientServerLocationRuntimeAdmitTickTest {
    @Test
    void duplicateAdmitTickReturnsExistingSettlementWithoutSubmittingSecondRun() {
        ZLinkInMemoryLocationStore store = new ZLinkInMemoryLocationStore();
        ZLinkProviderLocationRepository repo = new ZLinkProviderLocationRepository(store);
        ZLinkLocationOptions options = new ZLinkLocationOptions();
        options.setPollingInterval(Duration.ofSeconds(60));
        ZLinkLiveLocationRows liveRows =
                ZLinkLiveLocationRows.create(
                        ZLinkRegisteredLocationStores.fromUnified(repo), options);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        List<Runnable> queued = new CopyOnWriteArrayList<>();

        try (ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        repo,
                        liveRows,
                        () -> new ZLinkLocationOwnerToken("test-owner", 1L),
                        sockets,
                        scheduler,
                        queued::add,
                        Duration.ofSeconds(60),
                        16)) {
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces = List.of();
            CompletionStage<Void> first = runtime.start(surfaces);
            assertEquals(1, queued.size(), "initial start must submit exactly one tick");

            CompletionStage<Void> second = runtime.admitTick(surfaces, 1L, true);
            assertSame(
                    first,
                    second,
                    "duplicate admitTick while a tick is in flight must return the same settlement");
            assertEquals(
                    1,
                    queued.size(),
                    "duplicate admitTick while a tick is in flight must not execute a second tick");
        } finally {
            scheduler.shutdownNow();
        }
    }
}
