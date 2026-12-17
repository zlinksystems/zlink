/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PerfMultiRoutedPacedTest {
    @TempDir
    Path logs;

    @Test
    void dealerRouterWritesPacedDiagnosticsAndPositiveP99() throws Exception {
        assertPacedResult("DEALER_ROUTER_SENDSEND");
    }

    @Test
    void routerRouterWritesPacedDiagnosticsAndPositiveP99() throws Exception {
        assertPacedResult("ROUTER_ROUTER_SENDSEND");
    }

    @Test
    void emptySampleWindowReportsInvalidLatency() throws Exception {
        String pattern = "DEALER_ROUTER_SENDSEND";
        String output = runCase(pattern, 0, 0);
        assertTrue(diagnostics(pattern).matcher(output).find(), output);
        assertTrue(output.contains(resultPrefix(pattern) + "throughput,"), output);
        for (String metric : List.of("latency", "latency_p95", "latency_p99")) {
            assertTrue(output.contains(resultPrefix(pattern) + metric + ",invalid:no_latency_samples"), output);
        }
        assertFalse(output.contains("CLIENT_DONE,"), output);
    }

    private void assertPacedResult(String pattern) throws Exception {
        String output = runCase(pattern, 1, 0);
        assertTrue(output.contains(resultPrefix(pattern) + "throughput,"), output);
        var diag = diagnostics(pattern).matcher(output);
        assertTrue(diag.find(), "missing BENCH_DIAG with latency_sends\n" + output);
        double targetRate = Double.parseDouble(diag.group(1));
        double activeReceiveRate = Double.parseDouble(diag.group(3));
        assertTrue(targetRate > 0, output);
        assertEquals(activeReceiveRate * 0.8, targetRate, activeReceiveRate * 1e-9);
        assertTrue(Long.parseLong(diag.group(2)) > 0, output);

        var p99 = Pattern.compile("(?m)^" + resultPrefix(pattern)
            + "latency_p99,([0-9.]+)$").matcher(output);
        assertTrue(p99.find(), output);
        assertTrue(Double.parseDouble(p99.group(1)) > 0, output);
    }

    private static String resultPrefix(String pattern) {
        return "RESULT,current," + pattern + ",tcp,64,";
    }

    private static Pattern diagnostics(String pattern) {
        return Pattern.compile("(?m)^BENCH_DIAG," + pattern + ",64,active_sender_rate,[^,]+,"
            + "target_sender_rate,([^,]+),latency_sends,([0-9]+),"
            + "late_sends_gt_1ms,[0-9]+,received_rate,([^,]+),");
    }

    private String runCase(String pattern, int latencySeconds, int exitCode) throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        String endpoint = "tcp://127.0.0.1:" + port;
        Path serverLog = logs.resolve("server.log");
        Path clientLog = logs.resolve("client.log");
        Process server = start("--multi-server", pattern, endpoint, latencySeconds, serverLog);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (server.isAlive() && System.nanoTime() < deadline
                    && !Files.readString(serverLog).contains("READY,")) {
                Thread.sleep(5);
            }
            String ready = Files.readString(serverLog);
            assertTrue(ready.contains("READY,"), ready);

            Process client = start("--multi-client", pattern, endpoint, latencySeconds, clientLog);
            try {
                assertTrue(client.waitFor(20, TimeUnit.SECONDS), () -> readLog(clientLog));
                String output = Files.readString(clientLog);
                assertEquals(exitCode, client.exitValue(), output);
                return output;
            } finally {
                if (client.isAlive()) {
                    client.destroyForcibly().waitFor();
                }
            }
        } finally {
            if (server.isAlive()) {
                try (var input = server.getOutputStream()) {
                    input.write("STOP\n".getBytes(StandardCharsets.UTF_8));
                } finally {
                    if (!server.waitFor(10, TimeUnit.SECONDS)) {
                        server.destroyForcibly().waitFor();
                    }
                }
            }
        }
    }

    private static String readLog(Path log) {
        try {
            return Files.readString(log);
        } catch (java.io.IOException error) {
            throw new java.io.UncheckedIOException(error);
        }
    }

    private static Process start(String role, String pattern, String endpoint,
                                 int latencySeconds, Path log) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder(List.of(java,
            "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
            "systems.zlink.perf.multi.PerfMain", role, pattern, "tcp", "64",
            "--endpoint", endpoint, "--clients", "1", "--io-threads", "1", "--duration", "1"));
        builder.environment().put("PERF_MULTI_LATENCY_DURATION_SECONDS",
            Integer.toString(latencySeconds));
        return builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }
}
