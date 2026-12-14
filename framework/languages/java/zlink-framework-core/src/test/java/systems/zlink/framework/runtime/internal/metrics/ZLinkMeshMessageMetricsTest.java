package systems.zlink.framework.runtime.internal.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

final class ZLinkMeshMessageMetricsTest {
    @ParameterizedTest
    @MethodSource("productionDropLabels")
    void productionDropLabelsReachTheMetricSink(DropLabels labels) {
        var recorded = new AtomicReference<Map<String, String>>();
        String mesh = "drop-label-contract";
        try (var ignored =
                ZLinkRuntimeMetrics.install(
                        new ZLinkRuntimeMetrics.Sink() {
                            @Override
                            public void increment(String name, Map<String, String> tags) {
                                if (name.equals(
                                        ZLinkRuntimeMetrics.Metric.MESSAGES_DROPPED.metricName())) {
                                    recorded.set(Map.copyOf(tags));
                                }
                            }
                        })) {
            ZLinkMeshMessageMetrics.forMesh(mesh).dropped(labels.surface(), labels.reason());
            assertEquals(
                    Map.of(
                            "mesh_name",
                            mesh,
                            "surface",
                            labels.surface(),
                            "message_kind",
                            "send",
                            "reason",
                            labels.reason()),
                    recorded.get());
        }
    }

    @Test
    void unregisteredReasonFailsWithMetricsEnabled() {
        try (var ignored = ZLinkRuntimeMetrics.install(new ZLinkRuntimeMetrics.Sink() {})) {
            var metrics = ZLinkMeshMessageMetrics.forMesh("drop-label-contract");
            assertThrows(
                    NullPointerException.class,
                    () -> metrics.dropped("actor", "activation_rejected"));
        }
    }

    private static Stream<DropLabels> productionDropLabels() {
        // Mesh application dispatch, malformed service records, and command 36.
        var application = labels("node channel", "no_handler decode_error shutdown");
        var stream = labels("stream", "decode_error");
        // Mesh one-way terminal mapping and the Spot and Actor delivery paths.
        var routed =
                labels(
                        "spot instance_spot actor",
                        "no_handler decode_error backpressure stale_target shutdown");
        return Stream.of(application, stream, routed).flatMap(pairs -> pairs);
    }

    private static Stream<DropLabels> labels(String surfaces, String reasons) {
        return Stream.of(surfaces.split(" "))
                .flatMap(
                        surface ->
                                Stream.of(reasons.split(" "))
                                        .map(reason -> new DropLabels(surface, reason)));
    }

    private record DropLabels(String surface, String reason) {}
}
