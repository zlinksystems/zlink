package systems.zlink.framework.perf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// The harness contract of the perf README §4, §13, §15: what the .NET HarnessContractTests check,
// for the Java harness.
class HarnessContractTest {
    private record OriginalEchoRequest(
            String runId,
            String cellId,
            String resetSeq,
            String phase,
            int clientId,
            String sequence,
            String correlationId,
            String sentTicks,
            String clockDomainId,
            @Nullable String returnSpotId,
            @Nullable String returnChannel,
            String payload) {}

    @Test
    void comparisonRequestRetainsOriginalRecordJsonAcrossPhases() {
        var serializer = new systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer();
        String payload = Base64.getEncoder().encodeToString(new byte[1024]);
        var reused =
                new PerfEchoRequest(
                        "run",
                        "cell",
                        "0",
                        "warmup",
                        3,
                        "0",
                        "cell/warmup/3/0",
                        "0",
                        "clock",
                        null,
                        null,
                        payload);
        for (String phase : List.of("warmup", "measured")) {
            boolean warmup = phase.equals("warmup");
            String reset = warmup ? "0" : "1";
            String sequence = warmup ? "7" : "8";
            long ticks = warmup ? 101 : 202;
            String correlation = "cell/" + phase + "/3/" + sequence;
            var fresh =
                    new OriginalEchoRequest(
                            "run",
                            "cell",
                            reset,
                            phase,
                            3,
                            sequence,
                            correlation,
                            Long.toString(ticks),
                            "clock",
                            null,
                            null,
                            payload);
            reused.updatePhase(phase, reset);
            reused.updateOperation(Long.parseLong(sequence), ticks);
            var expected = serializer.serialize(fresh);
            var actual = serializer.serialize(reused);
            assertArrayEquals(expected.bytes(), actual.bytes());
            assertArrayEquals(
                    actual.bytes(),
                    serializer
                            .serialize(serializer.deserialize(actual, PerfEchoRequest.class))
                            .bytes());
        }
    }

    @Test
    void comparisonRequestMatchesFixedJsonLiteral() {
        var serializer = new systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer();
        String[] expected = {
            "{\"runId\":\"run\",\"cellId\":\"cell\",\"resetSeq\":\"0\",\"phase\":\"warmup\",\"clientId\":3,\"sequence\":\"7\",\"correlationId\":\"cell/warmup/3/7\",\"sentTicks\":\"101\",\"clockDomainId\":\"clock\",\"returnSpotId\":null,\"returnChannel\":null,\"payload\":\"AQID\"}",
            "{\"runId\":\"run\",\"cellId\":\"cell\",\"resetSeq\":\"1\",\"phase\":\"measured\",\"clientId\":3,\"sequence\":\"8\",\"correlationId\":\"cell/measured/3/8\",\"sentTicks\":\"202\",\"clockDomainId\":\"clock\",\"returnSpotId\":null,\"returnChannel\":null,\"payload\":\"AQID\"}"
        };
        var reused =
                new PerfEchoRequest(
                        "run",
                        "cell",
                        "0",
                        "warmup",
                        3,
                        "0",
                        "cell/warmup/3/0",
                        "0",
                        "clock",
                        null,
                        null,
                        "AQID");
        String[] phases = {"warmup", "measured"};
        for (int i = 0; i < phases.length; i++) {
            reused.updatePhase(phases[i], Integer.toString(i));
            reused.updateOperation(7L + i, 101L * (i + 1));
            var actual = serializer.serialize(reused).bytes();
            assertEquals(expected[i], new String(actual, java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    @Test
    void comparisonSendSubmitsEveryStreamWhileAdmissionsArePending() throws Exception {
        var issued = new java.util.concurrent.CountDownLatch(2);
        var admission = new CompletableFuture<Void>();
        var done = new CompletableFuture<Void>();
        var streams = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
        CompletionLoop.runComparison(
                done,
                2,
                Long.MAX_VALUE,
                PerfClock::now,
                (slot, issuedTicks, sink) -> {
                    if (!streams.add(slot)) return false;
                    issued.countDown();
                    admission.whenComplete(
                            (value, error) -> sink.enqueueAndRelease(slot, () -> {}));
                    return true;
                });
        try {
            assertTrue(issued.await(2, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            admission.complete(null);
        }
        done.get(2, java.util.concurrent.TimeUnit.SECONDS);
    }

    private static RoleConfig config(double seconds) {
        return config("java", 0, 1, 1, seconds);
    }

    private static RoleConfig config(
            String language,
            int roleInstance,
            Integer connections,
            int clientCount,
            double seconds) {
        return config(
                language, roleInstance, connections, clientCount, seconds, "session-echo-only");
    }

    private static RoleConfig config(
            String language,
            int roleInstance,
            Integer connections,
            int clientCount,
            double seconds,
            String scenario) {
        return config(
                language, roleInstance, connections, clientCount, seconds, scenario, "request");
    }

    private static RoleConfig config(
            String language,
            int roleInstance,
            Integer connections,
            int clientCount,
            double seconds,
            String scenario,
            String mode) {
        return new RoleConfig(
                "test",
                "session-echo-only/1024/test",
                "a".repeat(64),
                language,
                "client",
                roleInstance,
                scenario,
                mode,
                "ordinary",
                null,
                null,
                null,
                Map.of(),
                null,
                "",
                "",
                false,
                "None",
                true,
                null,
                List.of(),
                List.of(),
                null,
                null,
                null,
                "Immediate",
                new RoleConfig.Workload(
                        1024,
                        seconds,
                        seconds,
                        connections,
                        null,
                        clientCount,
                        1,
                        30000,
                        30000,
                        5000,
                        1000),
                null,
                Map.of());
    }

    private static PerfTriggerRequest trigger(Measurement measurement, String phase, String seq) {
        return new PerfTriggerRequest(
                measurement.config().runId(), measurement.config().cellId(), seq, phase);
    }

    private static ResetRequest reset(Measurement measurement, String seq) {
        return new ResetRequest(measurement.config().runId(), measurement.config().cellId(), seq);
    }

    @Test
    void payloadValidatesEveryByteAndCanonicalPaddedBase64() {
        for (int size : new int[] {1024, 4096}) {
            PayloadPattern pattern = new PayloadPattern(size);
            pattern.validate(pattern.base64());
            byte[] bytes = Base64.getDecoder().decode(pattern.base64());
            assertEquals(size, bytes.length);
            assertEquals(29, bytes[0]);
            bytes[size - 1] ^= 1;
            String tampered = Base64.getEncoder().encodeToString(bytes);
            assertThrows(PerfValidationException.class, () -> pattern.validate(tampered));
            assertThrows(
                    PerfValidationException.class, () -> pattern.validate(pattern.base64() + "\n"));
        }
    }

    @Test
    void histogramKeepsExactSumOverflowAndInclusiveBounds() {
        Histogram histogram = new Histogram();
        histogram.record(100_000);
        histogram.record(100_001);
        histogram.record(100_024_000_001L);
        Map<String, Object> metrics = new LinkedHashMap<>();
        Map<String, Object> histograms = new LinkedHashMap<>();
        Map<String, NullReason> reasons = new LinkedHashMap<>();
        histogram.export("latencyMs", "latency", metrics, histograms, reasons);
        Map<String, Object> snapshot = histogram.snapshot();
        @SuppressWarnings("unchecked")
        List<String> counts = (List<String>) snapshot.get("counts");
        assertEquals("1", counts.get(10));
        assertEquals("1", counts.get(11));
        assertEquals("1", snapshot.get("overflow"));
        assertEquals("3", snapshot.get("count"));
        assertEquals("100024200002", snapshot.get("sumNs"));
        assertEquals(0.125, metrics.get("latency.p50Ms"));
        assertNull(metrics.get("latency.p95Ms"));
        assertEquals("HISTOGRAM_OVERFLOW", reasons.get("/metrics/latency.p95Ms").code());
        assertEquals(100000.0, reasons.get("/metrics/latency.p95Ms").lowerBoundMs());
        assertEquals(100024.000001, (Double) metrics.get("latency.maxMs"), 1e-9);
        assertEquals(
                "nearest-rank-bucket-upper-bound-capped-by-max", snapshot.get("percentileMethod"));
    }

    @Test
    void percentilesDoNotExceedTheLargestObservedLatency() {
        Histogram histogram = new Histogram();
        histogram.record(1_001_000);
        Map<String, Object> metrics = new LinkedHashMap<>();
        histogram.export(
                "latencyMs", "latency", metrics, new LinkedHashMap<>(), new LinkedHashMap<>());

        assertEquals(1.001, metrics.get("latency.p50Ms"));
        assertEquals(1.001, metrics.get("latency.p95Ms"));
        assertEquals(1.001, metrics.get("latency.p99Ms"));
    }

    @Test
    void emptyHistogramHasReasonsForEveryLatencyAndMax() {
        Map<String, Object> metrics = new LinkedHashMap<>();
        Map<String, NullReason> reasons = new LinkedHashMap<>();
        new Histogram().export("latencyMs", "latency", metrics, new LinkedHashMap<>(), reasons);
        metrics.values().forEach(value -> assertNull(value));
        assertEquals(6, reasons.size());
        reasons.values().forEach(value -> assertEquals("NO_SAMPLES", value.code()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"01", "+1", "-0", "18446744073709551616"})
    void decimalU64RejectsNoncanonicalOrOutOfRange(String value) {
        PerfValidationException error =
                assertThrows(PerfValidationException.class, () -> DecimalText.u64(value));
        assertEquals("SchemaMismatch", error.kind());
    }

    @ParameterizedTest
    @ValueSource(strings = {"01", "+1", "-0", "9223372036854775808"})
    void decimalI64RejectsNoncanonicalOrOutOfRange(String value) {
        PerfValidationException error =
                assertThrows(PerfValidationException.class, () -> DecimalText.i64(value));
        assertEquals("SchemaMismatch", error.kind());
    }

    @Test
    void jsonRejectsMissingFieldsAndWrongTypes() {
        assertThrows(
                PerfJson.PerfJsonException.class,
                () ->
                        PerfJson.read(
                                "{\"runId\":\"a\",\"cellId\":\"b\",\"resetSeq\":1}",
                                ResetRequest.class));
        assertThrows(
                PerfJson.PerfJsonException.class,
                () -> PerfJson.read("{\"runId\":\"a\",\"unknown\":\"b\"}", ResetRequest.class));
        assertEquals(
                "1",
                PerfJson.read(
                                "{\"runId\":\"a\",\"cellId\":\"b\",\"resetSeq\":\"1\"}",
                                ResetRequest.class)
                        .resetSeq());
    }

    @Test
    void roleConfigReadsTheCurrentRunnerShape() {
        String json =
                """
                {
                  "runId": "run",
                  "cellId": "spot-worker-offload-echo/1024/test",
                  "configHash": "%s",
                  "language": "java",
                  "role": "spot",
                  "roleInstance": 0,
                  "scenario": "spot-worker-offload-echo",
                  "mode": "request",
                  "terminal": "yield",
                  "topology": "routemesh",
                  "channelName": null,
                  "meshName": "perf-mesh",
                  "transportEndpoints": {"mesh": "tcp://127.0.0.1:30001"},
                  "peerEndpoint": null,
                  "metricsUrl": "http://127.0.0.1:30002",
                  "applicationTriggerUrl": "http://127.0.0.1:30003/app/perf/start",
                  "source": true,
                  "objectRole": "ObjectServer",
                  "awaitRemoteTargets": true,
                  "store": null,
                  "spotIds": ["spot-0"],
                  "actorIds": [],
                  "spotCount": 1,
                  "subscriberCount": null,
                  "worker": {
                    "algorithm": "xorshift32-v1",
                    "taskMillis": 3,
                    "minThreads": 1,
                    "maxThreads": 2,
                    "idleTimeoutMs": 60000
                  },
                  "executionMode": "Immediate",
                  "workload": {
                    "payloadSize": 1024,
                    "durationSeconds": 2,
                    "warmupSeconds": 1,
                    "connections": null,
                    "logicalStreams": 100,
                    "clientCount": 1,
                    "connectConcurrency": null,
                    "drainTimeoutMs": 30000,
                    "setupTimeoutMs": 30000,
                    "adminTimeoutMs": 5000,
                    "socketSendTimeoutMs": 33000
                  },
                  "diagnostics": null,
                  "provenance": {}
                }
                """
                        .formatted("a".repeat(64));

        RoleConfig config = PerfJson.read(json, RoleConfig.class);
        assertEquals("java", config.language());
        assertEquals(30000, config.workload().drainTimeoutMs());
        assertEquals(3, config.worker().taskMillis());
    }

    @ParameterizedTest
    @CsvSource({"false,true", "true,true", "true,false"})
    void warmupWaitsForOperationsAndHandlersBeforeCompleting(
            boolean pendingOperation, boolean handlerLast) throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        CompletableFuture<Void> entered = new CompletableFuture<>();
        long[] started = {-1};
        boolean[] active = {false, false};
        assertTrue(
                measurement
                        .start(
                                trigger(measurement, "warmup", "0"),
                                () -> {
                                    measurement.handlerEnter();
                                    active[0] = true;
                                    if (pendingOperation) {
                                        started[0] = measurement.beginOperation();
                                        assertTrue(started[0] >= 0);
                                        active[1] = true;
                                    }
                                    entered.complete(null);
                                    return CompletableFuture.completedFuture(null);
                                })
                        .accepted());
        entered.get(5, TimeUnit.SECONDS);
        try {
            Thread.sleep(80);
            if (pendingOperation) {
                if (handlerLast) {
                    measurement.completeOperation(started[0]);
                    active[1] = false;
                } else {
                    measurement.handlerExit();
                    active[0] = false;
                }
            }
            ResetReply reset = measurement.reset(reset(measurement, "1"), null);
            assertFalse(
                    measurement.phaseTask().isDone(),
                    "Warmup completed with unfinished work; reset ok=" + reset.ok());
            assertFalse(measurement.operationsDrained().isDone());
            assertFalse(reset.ok());
        } finally {
            if (active[1]) measurement.completeOperation(started[0]);
            if (active[0]) measurement.handlerExit();
            measurement.phaseTask().get(5, TimeUnit.SECONDS);
        }
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
    }

    @Test
    void resetRejectsAnOutstandingWarmupAndMeasuredCannotStartBeforeReset() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        CompletableFuture<Void> outstanding = new CompletableFuture<>();
        assertTrue(
                measurement
                        .start(
                                trigger(measurement, "warmup", "0"),
                                () -> {
                                    long started = measurement.beginOperation();
                                    assertTrue(started >= 0);
                                    return outstanding.thenRun(
                                            () -> measurement.completeOperation(started));
                                })
                        .accepted());
        Thread.sleep(80); // The test controls a pending operation beyond the warmup window.
        assertFalse(measurement.reset(reset(measurement, "1"), null).ok());
        assertFalse(measurement.start(trigger(measurement, "measured", "1"), null).accepted());
        outstanding.complete(null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        ResetReply ack = measurement.reset(reset(measurement, "1"), null);
        assertTrue(ack.ok());
        assertSame(ack, measurement.reset(reset(measurement, "1"), null));
        assertFalse(measurement.reset(reset(measurement, "0"), null).ok());
        assertTrue(measurement.start(trigger(measurement, "measured", "1"), null).accepted());
        assertFalse(measurement.reset(reset(measurement, "1"), null).ok());
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertSame(ack, measurement.reset(reset(measurement, "1"), null));
    }

    @Test
    void publicStatusSamplingDoesNotHoldTheApplicationCounterLock() throws Exception {
        Measurement measurement = new Measurement(config(.12), true);
        measurement.samplePublicState(
                () -> {
                    CompletableFuture<String> read =
                            CompletableFuture.supplyAsync(measurement::phase);
                    try {
                        return Map.of("phase", read.get(1, TimeUnit.SECONDS));
                    } catch (Exception error) {
                        throw new AssertionError(
                                "Public status observation held the application counter lock.",
                                error);
                    }
                });
        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), null).accepted());
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertFalse(measurement.hasErrors());
    }

    @Test
    void measuredPhaseEndsWithoutWaitingForOutstandingOperations() throws Exception {
        Measurement measurement = new Measurement(config(.08), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
        CompletableFuture<Void> pending = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        int[] calls = {0};
        java.util.function.Supplier<CompletionStage<Void>> workload =
                () -> {
                    calls[0]++;
                    long started = measurement.beginOperation();
                    assertTrue(started >= 0);
                    entered.complete(null);
                    return pending.thenRun(() -> measurement.completeOperation(started));
                };
        PerfTriggerRequest trigger = trigger(measurement, "measured", "1");
        assertTrue(measurement.start(trigger, workload).accepted());
        assertEquals("alreadyStarted", measurement.start(trigger, workload).state());
        entered.get(5, TimeUnit.SECONDS);
        Thread.sleep(100);
        assertEquals(-1, measurement.beginOperation());
        boolean phaseCompletedAtWindowEnd = measurement.phaseTask().isDone();
        pending.complete(null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        PerfSnapshot snapshot = measurement.snapshot(null);
        assertEquals(1, calls[0]);
        assertTrue(phaseCompletedAtWindowEnd);
        assertEquals("1", snapshot.metrics.get("messages.sent"));
        assertEquals("0", snapshot.metrics.get("messages.completed"));
        assertEquals("1", snapshot.metrics.get("messages.inflightAtEnd"));
        assertFalse(snapshot.metrics.containsKey("messages.settleCompleted"));
        assertFalse(snapshot.metrics.containsKey("messages.unresolved"));
        assertEquals(0.0, snapshot.metrics.get("throughput.kops"));
        assertEquals("0", ((Map<?, ?>) snapshot.histograms.get("latencyMs")).get("count"));
        assertFalse(snapshot.histograms.containsKey("settleLatencyMs"));
        assertFalse(snapshot.window.containsKey("settleSeconds"));
        assertEquals("complete", snapshot.phase);
        assertEquals("1", snapshot.metrics.get("messages.sent"));
        assertEquals("0", snapshot.metrics.get("messages.failed"));
        assertEquals("0", snapshot.metrics.get("messages.timeout"));
        assertEquals("0", snapshot.metrics.get("messages.cancelled"));
    }

    @Test
    void terminalAtTheWindowEndCountsAsInflightAtEnd() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
        boolean[] success = {true};

        measurement.start(
                trigger(measurement, "measured", "1"),
                () -> {
                    long started = measurement.beginOperation();
                    success[0] =
                            measurement.completeOperation(started, null, measurement.endTicks());
                    return CompletableFuture.completedFuture(null);
                });
        measurement.phaseTask().get(5, TimeUnit.SECONDS);

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertEquals("0", snapshot.metrics.get("messages.completed"));
        assertEquals("1", snapshot.metrics.get("messages.inflightAtEnd"));
        assertEquals("0", ((Map<?, ?>) snapshot.histograms.get("latencyMs")).get("count"));
        assertFalse(success[0]);
    }

    @Test
    void terminalObservedBeforeWindowEndButCommittedAfterSealRemainsInflight() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
        assertTrue(
                measurement
                        .start(
                                trigger(measurement, "measured", "1"),
                                () -> CompletableFuture.completedFuture(null))
                        .accepted());
        long started = measurement.beginOperation();
        assertTrue(started >= 0);
        long terminalTicks = PerfClock.now();
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertFalse(measurement.completeOperation(started, null, terminalTicks));
        PerfSnapshot snapshot = measurement.snapshot(null);
        assertEquals("0", snapshot.metrics.get("messages.completed"));
        assertEquals("1", snapshot.metrics.get("messages.inflightAtEnd"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"stream-clientserver-comparison", "channel-echo-only"})
    void aLateTerminalLeavesTheSealedResultUnchanged(String scenario) throws Exception {
        Measurement measurement = new Measurement(config("java", 0, 1, 1, .05, scenario), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
        assertTrue(
                measurement
                        .start(
                                trigger(measurement, "measured", "1"),
                                () -> CompletableFuture.completedFuture(null))
                        .accepted());
        long started = measurement.beginOperation();
        assertTrue(started >= 0);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        PerfSnapshot sealed = measurement.snapshot(null);
        measurement.completeOperation(started);
        PerfSnapshot after = measurement.snapshot(null);
        assertEquals(
                sealed.metrics.get("messages.completed"), after.metrics.get("messages.completed"));
        assertEquals(
                sealed.metrics.get("messages.inflightAtEnd"),
                after.metrics.get("messages.inflightAtEnd"));
        assertEquals("1", sealed.metrics.get("load.inflight.max"));
        double mean = (Double) sealed.metrics.get("load.inflight.mean");
        assertTrue(mean > 0 && mean <= 1);
        assertEquals(mean, after.metrics.get("load.inflight.mean"));
        assertEquals(sealed.histograms.get("latencyMs"), after.histograms.get("latencyMs"));
        assertTrue(measurement.reset(reset(measurement, "2"), null).ok());
    }

    @Test
    void publicCancellationExceptionIsCountedAsCancelled() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());

        measurement.start(
                trigger(measurement, "measured", "1"),
                () -> {
                    long started = measurement.beginOperation();
                    measurement.completeOperation(started, new CancellationException("cancelled"));
                    return CompletableFuture.completedFuture(null);
                });
        measurement.phaseTask().get(5, TimeUnit.SECONDS);

        PerfSnapshot snapshot = measurement.snapshot(null);
        assertEquals("1", snapshot.metrics.get("messages.cancelled"));
        assertEquals("0", snapshot.metrics.get("messages.failed"));
        assertEquals("0", snapshot.metrics.get("messages.inflightAtEnd"));
    }

    @Test
    void completeOperationReturnsWhetherAWindowSuccessWasCounted() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(measurement.reset(reset(measurement, "1"), null).ok());
        boolean[] counted = {false};
        measurement.start(
                trigger(measurement, "measured", "1"),
                () -> {
                    long started = measurement.beginOperation();
                    counted[0] = measurement.completeOperation(started, null, PerfClock.now());
                    return CompletableFuture.completedFuture(null);
                });
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(counted[0]);
        assertEquals("1", measurement.snapshot(null).metrics.get("messages.completed"));
    }

    @Test
    void inflightAtEndIsNumericBeforeTheWindowStarts() {
        Measurement measurement = new Measurement(config(.05), true);
        assertEquals("0", measurement.snapshot(null).metrics.get("messages.inflightAtEnd"));
    }

    @Test
    void warmupSuccessReturnsCountedIndependentlyOfPhase() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        boolean[] counted = {false};
        measurement.start(
                trigger(measurement, "warmup", "0"),
                () -> {
                    long started = measurement.beginOperation();
                    counted[0] = measurement.completeOperation(started);
                    return CompletableFuture.completedFuture(null);
                });
        measurement.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(counted[0]);
    }

    @Test
    void snapshotCarriesTheSameTopLevelKeysAsTheDotnetOriginal() {
        Measurement measurement = new Measurement(config("kotlin", 0, 1, 1, .05), true);
        Map<String, Object> document = measurement.snapshot(null).toMap();
        assertEquals(
                List.of(
                        "schemaVersion",
                        "runId",
                        "cellId",
                        "resetSeq",
                        "language",
                        "role",
                        "roleInstance",
                        "configHash",
                        "phase",
                        "window",
                        "clock",
                        "serializedMessageBytes",
                        "metrics",
                        "histograms",
                        "nullReasons",
                        "publicStatus",
                        "publicMetrics",
                        "runtimeMetrics",
                        "provenance"),
                List.copyOf(document.keySet()));
        assertEquals("kotlin", document.get("language"));
        assertNotEquals(0, document.size());
    }

    @Test
    void connectorRangeIsSharedByTheScenarioAndRequestedMetric() {
        Measurement first = new Measurement(config("java", 0, 10, 3, .05), false);
        Measurement second = new Measurement(config("java", 1, 10, 3, .05), false);
        Measurement third = new Measurement(config("java", 2, 10, 3, .05), false);

        assertEquals(new Measurement.ConnectionRange(0, 4), first.connectionRange());
        assertEquals(new Measurement.ConnectionRange(4, 3), second.connectionRange());
        assertEquals(new Measurement.ConnectionRange(7, 3), third.connectionRange());
        assertEquals("3", second.snapshot(null).metrics.get("connections.requested"));
    }

    @Test
    void windowPredicateUsesTheSameHalfOpenIntervalAtBothBoundaries() throws Exception {
        Measurement measurement = new Measurement(config(.05), true);
        measurement.start(trigger(measurement, "warmup", "0"), null);
        Map<String, Object> window = measurement.snapshot(null).window;
        long start = Long.parseLong((String) window.get("startTicks"));
        long end = measurement.endTicks();

        assertFalse(measurement.windowContainsTicks(start - 1));
        assertTrue(measurement.windowContainsTicks(start));
        assertTrue(measurement.windowContainsTicks(end - 1));
        assertFalse(measurement.windowContainsTicks(end));

        measurement.phaseTask().get(5, TimeUnit.SECONDS);
    }

    @Test
    void histogramFirstBucketFastPathMatchesBounds() {
        long[] boundsNs = Histogram.boundsNsCopy();
        assertTrue(boundsNs.length > 1);
        long b0 = boundsNs[0];
        long[] samples = {0L, b0 - 1, b0, b0 + 1};
        Histogram histogram = new Histogram();
        long[] expected = new long[boundsNs.length];
        for (long sample : samples) {
            histogram.record(sample);
            int bucket = sample <= b0 ? 0 : 1;
            expected[bucket]++;
        }
        Map<String, Object> snap = histogram.snapshot();
        @SuppressWarnings("unchecked")
        List<String> counts = (List<String>) snap.get("counts");
        assertEquals(Long.toString(samples.length), snap.get("count"));
        assertEquals(Long.toString(expected[0]), counts.get(0));
        assertEquals(Long.toString(expected[1]), counts.get(1));
    }

    @Test
    void histogramBinarySearchMatchesLinearScanAtBoundaries() {
        long[] boundsNs = Histogram.boundsNsCopy();
        assertTrue(boundsNs.length > 0);
        List<Long> samples = new ArrayList<>();
        samples.add(0L);
        samples.add(1L);
        for (long bound : boundsNs) {
            if (bound > 0) {
                samples.add(bound - 1);
            }
            samples.add(bound);
            samples.add(bound + 1);
        }
        samples.add(boundsNs[boundsNs.length - 1] + 1000L);

        long[] expectedCounts = new long[boundsNs.length];
        long expectedOverflow = 0;
        long expectedCount = 0;
        long expectedMax = 0;
        java.math.BigInteger expectedSum = java.math.BigInteger.ZERO;
        Histogram actual = new Histogram();
        Histogram partA = new Histogram();
        Histogram partB = new Histogram();
        for (int i = 0; i < samples.size(); i++) {
            long s = samples.get(i);
            actual.record(s);
            (i % 2 == 0 ? partA : partB).record(s);
            expectedCount++;
            int bucket = 0;
            while (bucket < boundsNs.length && s > boundsNs[bucket]) {
                bucket++;
            }
            if (bucket == boundsNs.length) {
                expectedOverflow++;
            } else {
                expectedCounts[bucket]++;
            }
            expectedSum = expectedSum.add(java.math.BigInteger.valueOf(s));
            expectedMax = Math.max(expectedMax, s);
        }
        partA.merge(partB);
        for (Map<String, Object> snap : List.of(actual.snapshot(), partA.snapshot())) {
            assertEquals(Long.toString(expectedCount), snap.get("count"));
            assertEquals(Long.toString(expectedOverflow), snap.get("overflow"));
            assertEquals(expectedSum.toString(), snap.get("sumNs"));
            assertEquals(Long.toString(expectedMax), snap.get("maxNs"));
            @SuppressWarnings("unchecked")
            List<String> counts = (List<String>) snap.get("counts");
            assertEquals(expectedCounts.length, counts.size());
            for (int i = 0; i < expectedCounts.length; i++) {
                assertEquals(Long.toString(expectedCounts[i]), counts.get(i));
            }
        }
        partA.clear();
        assertEquals("0", partA.snapshot().get("count"));
        assertNull(partA.snapshot().get("maxNs"));
    }

    @Test
    void multithreadedAccountingProducesExactTotals() throws Exception {
        Measurement m =
                new Measurement(
                        new RoleConfig(
                                "test",
                                "session-echo-only/1024/test",
                                "a".repeat(64),
                                "java",
                                "client",
                                0,
                                "channel-echo-only",
                                "request",
                                "ordinary",
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                "",
                                "",
                                false,
                                "None",
                                true,
                                null,
                                List.of(),
                                List.of(),
                                null,
                                null,
                                null,
                                "Immediate",
                                new RoleConfig.Workload(
                                        1024, 5.0, 0.01, null, 8, 1, 1, 30000, 30000, 5000, 1000),
                                null,
                                Map.of()),
                        true);
        assertTrue(m.start(trigger(m, "warmup", "0"), null).accepted());
        m.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(m.reset(reset(m, "1"), null).ok());
        assertTrue(m.start(trigger(m, "measured", "1"), null).accepted());

        int threads = 8;
        int opsPerThread = 2000;
        AtomicLong accepted = new AtomicLong();
        AtomicLong counted = new AtomicLong();
        AtomicLong expectedSum = new AtomicLong();
        AtomicLong expectedMax = new AtomicLong();
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            Thread worker =
                    new Thread(
                            () -> {
                                PerfEchoRequest req = m.request(id, 1, false);
                                long localSum = 0;
                                long localMax = 0;
                                for (int i = 0; i < opsPerThread; i++) {
                                    String dir = (i % 2 == 0) ? "request" : "send";
                                    long started = m.beginOperation(dir);
                                    if (started < 0) {
                                        continue;
                                    }
                                    accepted.incrementAndGet();
                                    m.handlerEnter();
                                    m.recordReply(req);
                                    m.handlerExit();
                                    long elapsed = (id * 100L + (i % 1000)) * 100L + 1L;
                                    long terminal = Math.min(started + elapsed, m.endTicks() - 1);
                                    if (m.completeOperation(started, null, terminal)) {
                                        counted.incrementAndGet();
                                        long actual = terminal - started;
                                        localSum += actual;
                                        localMax = Math.max(localMax, actual);
                                    }
                                }
                                expectedSum.addAndGet(localSum);
                                expectedMax.accumulateAndGet(localMax, Math::max);
                            });
            workers.add(worker);
            worker.start();
        }
        for (Thread worker : workers) {
            worker.join(10_000);
            assertFalse(worker.isAlive());
        }

        long expected = (long) threads * opsPerThread;
        assertEquals(expected, accepted.get());
        assertEquals(expected, counted.get());
        PerfSnapshot snap = m.snapshot(null);
        assertEquals(Long.toString(expected), snap.metrics.get("messages.sent"));
        assertEquals(Long.toString(expected), snap.metrics.get("messages.completed"));
        assertEquals("0", snap.metrics.get("messages.inflightAtEnd"));
        assertEquals(Long.toString(expected / 2), snap.metrics.get("applicationMessages.request"));
        assertEquals(Long.toString(expected / 2), snap.metrics.get("applicationMessages.send"));
        assertEquals(Long.toString(expected), snap.metrics.get("applicationMessages.reply"));
        @SuppressWarnings("unchecked")
        Map<String, Object> hist = (Map<String, Object>) snap.histograms.get("latencyMs");
        assertEquals(Long.toString(expected), hist.get("count"));
        assertEquals(Long.toString(expectedSum.get()), hist.get("sumNs"));
        assertEquals(Long.toString(expectedMax.get()), hist.get("maxNs"));
        long peak = Long.parseLong((String) snap.metrics.get("load.inflight.max"));
        assertTrue(peak >= 1 && peak <= threads);
        double mean = (Double) snap.metrics.get("load.inflight.mean");
        assertTrue(mean > 0 && mean <= threads);
        @SuppressWarnings("unchecked")
        Map<String, Object> activeHandlers =
                (Map<String, Object>) snap.runtimeMetrics.get("activeHandlers");
        assertEquals("0", activeHandlers.get("value"));
    }

    @Test
    void boundaryCompletionsAreNotLostOrDoubleCounted() throws Exception {
        Measurement m =
                new Measurement(
                        new RoleConfig(
                                "test",
                                "session-echo-only/1024/test",
                                "a".repeat(64),
                                "java",
                                "client",
                                0,
                                "channel-echo-only",
                                "request",
                                "ordinary",
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                "",
                                "",
                                false,
                                "None",
                                true,
                                null,
                                List.of(),
                                List.of(),
                                null,
                                null,
                                null,
                                "Immediate",
                                new RoleConfig.Workload(
                                        1024, 0.08, 0.01, null, 6, 1, 1, 30000, 30000, 5000, 1000),
                                null,
                                Map.of()),
                        true);
        assertTrue(m.start(trigger(m, "warmup", "0"), null).accepted());
        m.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(m.reset(reset(m, "1"), null).ok());
        assertTrue(m.start(trigger(m, "measured", "1"), null).accepted());

        int threads = 6;
        AtomicLong returnedTrue = new AtomicLong();
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            Thread worker =
                    new Thread(
                            () -> {
                                while (true) {
                                    long started = m.beginOperation();
                                    if (started < 0) {
                                        break;
                                    }
                                    Thread.yield();
                                    if (m.completeOperation(started)) {
                                        returnedTrue.incrementAndGet();
                                    }
                                }
                            });
            workers.add(worker);
            worker.start();
        }
        m.phaseTask().get(5, TimeUnit.SECONDS);
        for (Thread worker : workers) {
            worker.join(5_000);
            assertFalse(worker.isAlive());
        }
        PerfSnapshot snap = m.snapshot(null);
        long sent = Long.parseLong((String) snap.metrics.get("messages.sent"));
        long completed = Long.parseLong((String) snap.metrics.get("messages.completed"));
        long failed = Long.parseLong((String) snap.metrics.get("messages.failed"));
        long timeout = Long.parseLong((String) snap.metrics.get("messages.timeout"));
        long cancelled = Long.parseLong((String) snap.metrics.get("messages.cancelled"));
        long inflightAtEnd = Long.parseLong((String) snap.metrics.get("messages.inflightAtEnd"));
        assertTrue(sent > 0);
        assertEquals(returnedTrue.get(), completed);
        assertEquals(sent, completed + failed + timeout + cancelled + inflightAtEnd);
        @SuppressWarnings("unchecked")
        Map<String, Object> hist = (Map<String, Object>) snap.histograms.get("latencyMs");
        assertEquals(Long.toString(completed), hist.get("count"));
        long bucketSum = Long.parseLong((String) hist.get("overflow"));
        @SuppressWarnings("unchecked")
        List<String> counts = (List<String>) hist.get("counts");
        for (String c : counts) {
            bucketSum += Long.parseLong(c);
        }
        assertEquals(completed, bucketSum);
    }

    @Test
    void drainWaiterAlwaysWakesAfterLastCompletion() throws Exception {
        for (int round = 0; round < 16; round++) {
            final int r = round;
            Measurement m = new Measurement(config(0.01), true);
            int threads = 4;
            long[] starts = new long[threads];
            CountDownLatch startedAll = new CountDownLatch(1);
            assertTrue(
                    m.start(
                                    trigger(m, "warmup", "0"),
                                    () -> {
                                        for (int t = 0; t < threads; t++) {
                                            m.handlerEnter();
                                            starts[t] = m.beginOperation();
                                            assertTrue(starts[t] >= 0);
                                        }
                                        startedAll.countDown();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .accepted());
            assertTrue(startedAll.await(5, TimeUnit.SECONDS));
            Thread.sleep(25);
            List<Thread> finishers = new ArrayList<>();
            AtomicLong finished = new AtomicLong();
            for (int t = 0; t < threads; t++) {
                final int id = t;
                Thread f =
                        new Thread(
                                () -> {
                                    if ((id + r) % 2 == 0) {
                                        m.completeOperation(starts[id]);
                                        Thread.yield();
                                        m.handlerExit();
                                    } else {
                                        m.handlerExit();
                                        Thread.yield();
                                        m.completeOperation(starts[id]);
                                    }
                                    finished.incrementAndGet();
                                });
                finishers.add(f);
                f.start();
            }
            m.phaseTask().get(5, TimeUnit.SECONDS);
            for (Thread f : finishers) {
                f.join(5_000);
                assertFalse(f.isAlive());
            }
            assertEquals(threads, finished.get());
            assertTrue(m.reset(reset(m, "1"), null).ok());
        }
    }

    @Test
    void virtualThreadTasksDoNotGrowShardCountAndKeepExactTotals() throws Exception {
        Measurement m =
                new Measurement(
                        new RoleConfig(
                                "test",
                                "session-echo-only/1024/test",
                                "a".repeat(64),
                                "java",
                                "client",
                                0,
                                "channel-echo-only",
                                "request",
                                "ordinary",
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                "",
                                "",
                                false,
                                "None",
                                true,
                                null,
                                List.of(),
                                List.of(),
                                null,
                                null,
                                null,
                                "Immediate",
                                new RoleConfig.Workload(
                                        1024, 30.0, 0.01, null, 1, 1, 1, 30000, 30000, 5000, 1000),
                                null,
                                Map.of()),
                        true);
        assertTrue(m.start(trigger(m, "warmup", "0"), null).accepted());
        m.phaseTask().get(5, TimeUnit.SECONDS);
        assertTrue(m.reset(reset(m, "1"), null).ok());
        assertTrue(m.start(trigger(m, "measured", "1"), null).accepted());

        int initialShards = m.shardCount();
        assertTrue(initialShards >= 4 * Runtime.getRuntime().availableProcessors());
        assertEquals(0, initialShards & (initialShards - 1));
        int totalOps = 100_000;
        PerfEchoRequest req = m.request(0, 1, false);
        long windowEnd = m.endTicks();
        AtomicLong accepted = new AtomicLong();
        AtomicLong counted = new AtomicLong();
        AtomicLong expectedSum = new AtomicLong();
        AtomicLong expectedMax = new AtomicLong();
        CountDownLatch done = new CountDownLatch(totalOps);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalOps; i++) {
                final long elapsed = (i % 1000) * 100L + 1L;
                executor.execute(
                        () -> {
                            try {
                                long started = m.beginOperation("request");
                                if (started >= 0) {
                                    accepted.incrementAndGet();
                                    m.handlerEnter();
                                    m.recordReply(req);
                                    m.handlerExit();
                                    long terminal = Math.min(started + elapsed, windowEnd - 1);
                                    if (m.completeOperation(started, null, terminal)) {
                                        counted.incrementAndGet();
                                        long actual = terminal - started;
                                        expectedSum.addAndGet(actual);
                                        expectedMax.accumulateAndGet(actual, Math::max);
                                    }
                                }
                            } finally {
                                done.countDown();
                            }
                        });
            }
            assertTrue(done.await(30, TimeUnit.SECONDS));
        }

        assertEquals(totalOps, accepted.get());
        assertEquals(totalOps, counted.get());
        PerfSnapshot snap = m.snapshot(null);
        assertEquals(Long.toString(totalOps), snap.metrics.get("messages.sent"));
        assertEquals(Long.toString(totalOps), snap.metrics.get("messages.completed"));
        assertEquals("0", snap.metrics.get("messages.inflightAtEnd"));
        assertEquals(Long.toString(totalOps), snap.metrics.get("applicationMessages.request"));
        assertEquals(Long.toString(totalOps), snap.metrics.get("applicationMessages.reply"));
        @SuppressWarnings("unchecked")
        Map<String, Object> hist = (Map<String, Object>) snap.histograms.get("latencyMs");
        assertEquals(Long.toString(totalOps), hist.get("count"));
        assertEquals(Long.toString(expectedSum.get()), hist.get("sumNs"));
        assertEquals(Long.toString(expectedMax.get()), hist.get("maxNs"));
        @SuppressWarnings("unchecked")
        Map<String, Object> activeHandlers =
                (Map<String, Object>) snap.runtimeMetrics.get("activeHandlers");
        assertEquals("0", activeHandlers.get("value"));
        assertEquals(
                initialShards,
                m.shardCount(),
                "virtual thread tasks must not grow the shard list");
    }

    @Test
    void driveReplyAllowsNullEcho() {
        var serializer = new systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer();
        for (boolean started : new boolean[] {true, false}) {
            var original = new PerfDriveReply(started, null);
            var encoded = serializer.serialize(original);
            var decoded = serializer.deserialize(encoded, PerfDriveReply.class);
            assertEquals(started, decoded.started());
            assertNull(decoded.echo());
        }
    }
}
