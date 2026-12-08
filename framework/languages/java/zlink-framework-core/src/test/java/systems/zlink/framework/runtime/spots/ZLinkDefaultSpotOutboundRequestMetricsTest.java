package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

final class ZLinkDefaultSpotOutboundRequestMetricsTest {
    @Test
    void cancellationRecordsSourceMeshSpotRequestOnce() throws Exception {
        CompletableFuture<Optional<SpotTransportAddress>> resolution = new CompletableFuture<>();
        SpotTransportAddressResolver resolver = ignored -> resolution;
        try (var operations = new ZLinkServiceOperationRegistry();
                ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            DefaultSpotOutbound outbound =
                    new DefaultSpotOutbound(
                            null,
                            "source-mesh",
                            null,
                            new ZLinkJsonMessageSerializer(),
                            ignored -> ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            null,
                            null,
                            null,
                            null,
                            operations,
                            false,
                            Duration.ofSeconds(1),
                            () -> resolver,
                            null);

            var result =
                    outbound.requestToSpot("missing", new Request("hello"))
                            .submit(Reply.class)
                            .toCompletableFuture();
            assertEquals(1L, metrics.inflight("source-mesh", "spot"));
            assertTrue(result.cancel(false));
            assertEquals(0L, metrics.inflight("source-mesh", "spot"));
            assertEquals(1L, metrics.durationCount("source-mesh", "spot", "cancelled"));

            resolution.complete(Optional.empty());

            assertEquals(0L, metrics.inflight("source-mesh", "spot"));
            assertEquals(1L, metrics.durationCount("source-mesh", "spot", "cancelled"));
        }
    }

    private record Request(String value) {}

    private record Reply(String value) {}
}
