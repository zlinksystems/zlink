/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import jdk.jfr.consumer.RecordingFile;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import systems.zlink.contracts.sockets.PubSocket;

import systems.zlink.perf.PerfUtil;

class PerfMultiPubSubMeasurementTest {
    private static final long EPOCH = 1_000_000_000L;
    private static final long WINDOW = 500_000_000L;
    private static final PerfUtil.Config CONFIG =
            new PerfUtil.Config(
                    "multi", "PUBSUB", "tcp", 64, 1, "", 2, 1, 0, 0, 0, 0, 200, 200, 1_000, 1_000,
                    128, 0);

    @Test
    void aLaggingSubscriberContributesLatencyAfterTheSendWindow() {
        var metrics = new PerfUtil.Metrics(CONFIG);
        metrics.recordEvent();
        long sampleStart = EPOCH + WINDOW;
        long sampleEnd = sampleStart + 2 * WINDOW;
        assertFalse(record(metrics, sampleStart - 1, sampleStart, sampleStart, sampleEnd));
        assertFalse(record(metrics, sampleEnd, sampleEnd + 1, sampleStart, sampleEnd));

        // The slow subscriber missed almost all scheduled sends and delivers
        // its first sample after sending has finished.
        assertTrue(record(metrics, sampleStart, sampleEnd + 1, sampleStart, sampleEnd));
        assertTrue(record(metrics, sampleEnd - 1, sampleEnd + WINDOW, sampleStart, sampleEnd));
        assertEquals(2, metrics.latencySampleCount());
        assertTrue(metrics.finishMulti(CONFIG).toLine("current").contains(",latency,750.000001"));
    }

    @Test
    void invalidLatencyRetainsThroughputAndBandwidth() {
        var metrics = new PerfUtil.Metrics(CONFIG);
        for (int index = 0; index < 1_000; index++) {
            metrics.recordEvent();
        }
        String result =
                metrics.finishMulti(CONFIG)
                        .withInvalidLatency("paced_drain_timeout")
                        .toLine("current");
        assertTrue(result.contains(",throughput,1000.000"));
        assertTrue(result.contains(",bandwidth,0.064"));
        for (String metric : new String[] {"latency", "latency_p95", "latency_p99"}) {
            assertTrue(
                    result.contains("," + metric + ",invalid:paced_drain_timeout"));
        }
    }

    @Test
    @Timeout(15)
    void subscriberDrainsThroughMarkerOrIdle() throws Exception {
        runSubscriber(false, null);
        runSubscriber(true, null);
    }

    @Test
    @Timeout(20)
    void activeSubscriberDoesNotAllocateHeaders(@TempDir Path directory) throws Exception {
        Path recording = directory.resolve("active.jfr");
        runSubscriber(false, recording);
        long allocations = 0;
        boolean recordedStack = false;
        try (var events = new RecordingFile(recording)) {
            while (events.hasMoreEvents()) {
                var event = events.readEvent();
                if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB")
                        || event.getStackTrace() == null) {
                    continue;
                }
                recordedStack = true;
                if (event.getClass("objectClass").getName().equals(PerfUtil.Header.class.getName())
                        && event.getStackTrace().getFrames().stream()
                                .anyMatch(frame -> frame.getMethod().getName().equals("receivePhase"))) {
                    allocations++;
                }
            }
        }
        assertTrue(recordedStack, "no allocation stacks recorded");
        assertEquals(0, allocations, "headers allocated during the active phase");
    }

    private static void runSubscriber(boolean withSample, Path recording) throws Exception {
        try (var context = PerfUtil.newContext(CONFIG);
                var publisher = context.createPubSocket()) {
            publisher.bind("tcp://127.0.0.1:*");
            var command = new ArrayList<String>();
            command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            if (recording != null) {
                command.addAll(List.of("-XX:TieredStopAtLevel=1", "-XX:-UseTLAB",
                        "-XX:StartFlightRecording=settings=none,+jdk.ObjectAllocationOutsideTLAB#enabled=true,+jdk.ObjectAllocationOutsideTLAB#stackTrace=true,"
                                + "dumponexit=true,filename=" + recording));
            }
            command.addAll(List.of("--enable-native-access=ALL-UNNAMED",
                    "-cp", System.getProperty("java.class.path"), PerfMain.class.getName(),
                    "--multi-client", "PUBSUB", "tcp", "64", "--endpoint",
                    publisher.options().lastEndpoint(), "--clients", "1", "--duration", "1"));
            var builder = new ProcessBuilder(command);
            builder.environment().put("PERF_MULTI_LATENCY_DURATION_SECONDS", "1");
            builder.environment().put("PERF_PART_COUNT", "2");
            Process client = builder.redirectErrorStream(true).start();
            client.onExit().orTimeout(recording == null ? 6 : 15, TimeUnit.SECONDS)
                    .exceptionally(timeout -> client.destroyForcibly());
            try (var input = client.outputWriter(); var output = client.inputReader()) {
                var lines = new StringBuilder();
                String line;
                while ((line = output.readLine()) != null) {
                    lines.append(line).append('\n');
                    if (line.equals("CLIENT_READY,64")) {
                        input.write("START,64\n");
                        input.flush();
                        Thread.sleep(200);
                        for (int seq = 1; seq <= 32; seq++) {
                            publish(publisher, PerfUtil.PHASE_ACTIVE, seq, PerfUtil.nowNs());
                        }
                        input.write("PHASE_DONE,64,1\n");
                        input.flush();
                    } else if (line.startsWith("PHASE_DRAINED,64,")) {
                        if (recording == null) {
                            publish(publisher, PerfUtil.PHASE_WARMUP, 33, PerfUtil.nowNs());
                        }
                        if (withSample) {
                            Thread.sleep(600);
                            publish(publisher, PerfUtil.PHASE_LATENCY, 34, PerfUtil.nowNs() - 50_000_000);
                            publish(publisher, PerfUtil.PHASE_LATENCY, 0, 0);
                        }
                        input.write("PHASE_DONE,64,3\n");
                        input.flush();
                    }
                }
                assertTrue(client.waitFor(3, TimeUnit.SECONDS));
                String report = lines.toString();
                assertEquals(0, client.exitValue(), report);
                assertTrue(report.contains("PHASE_COMPLETE,64," + (withSample ? 1 : 0)), report);
                assertTrue(report.contains("RESULT,current,PUBSUB,tcp,64,throughput,"), report);
                if (recording != null) {
                    assertTrue(report.contains("PHASE_DRAINED,64,32\n"), report);
                }
                for (String metric : new String[] {"latency", "latency_p95", "latency_p99"}) {
                    String prefix = "RESULT,current,PUBSUB,tcp,64," + metric + ",";
                    String value = report.lines().filter(row -> row.startsWith(prefix))
                            .findFirst().orElseThrow().substring(prefix.length());
                    if (withSample) {
                        assertTrue(Double.parseDouble(value) >= 50, report);
                    } else {
                        assertEquals("invalid:no_latency_samples", value, report);
                    }
                }
            } finally {
                client.destroyForcibly().waitFor();
            }
        }
    }

    private static void publish(PubSocket publisher, int phase, int seq, long sentAt) {
        byte[] buffer = new byte[seq == 0 ? PerfUtil.HEADER_SIZE : 64];
        try (var payload = PerfUtil.payload(buffer, 64, (byte) phase, seq, sentAt);
                var tail = PerfUtil.measurementTail()) {
            publisher.publish("bench").message(payload).message(tail).submit();
        }
    }

    private static boolean record(PerfUtil.Metrics metrics, long sentAt, long receivedAt,
            long sampleStart, long sampleEnd) {
        int phase = PerfMultiPubSub.pacedPhase(sentAt, sampleStart, sampleEnd);
        var header = new PerfUtil.Header((byte) phase, receivedAt - sentAt, sentAt);
        return PerfMultiPacing.recordLatencySample(metrics, header, receivedAt);
    }
}
