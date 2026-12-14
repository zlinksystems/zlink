/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PerfMultiSocketReqRepPacedTest {
    @TempDir
    Path logs;

    private static final String RESULT_PREFIX = "RESULT,current,DEALER_ROUTER_REQREP,tcp,64,";
    private static final Pattern BENCH_DIAG = Pattern.compile(
        "(?m)^BENCH_DIAG,DEALER_ROUTER_REQREP,64,active_sender_rate,[^,]+,"
            + "target_sender_rate,([^,]+),latency_sends,([0-9]+),");
    private static final Pattern P99 = Pattern.compile(
        "(?m)^" + RESULT_PREFIX + "latency_p99,([0-9.]+)$");

    @Test
    void reqrepRunsPacedPhaseAndWritesLatencyResults() throws Exception {
        String result = runReqrep(1, 1, List.of());
        assertTrue(result.contains(RESULT_PREFIX + "throughput,"), result);
        var diag = BENCH_DIAG.matcher(result);
        assertTrue(diag.find(), "missing BENCH_DIAG with target_sender_rate and latency_sends\n" + result);
        assertTrue(Double.parseDouble(diag.group(1)) > 0, result);
        assertTrue(Long.parseLong(diag.group(2)) > 0, result);
        var p99 = P99.matcher(result);
        assertTrue(p99.find(), result);
        assertTrue(Double.parseDouble(p99.group(1)) > 0, result);
    }

    @Test
    void reqrepWithAnEmptySampleWindowExitsWithFailureAfterDiagnostics() throws Exception {
        String output = runReqrep(0, 1, List.of());
        assertTrue(BENCH_DIAG.matcher(output).find(), output);
        assertFalse(output.contains(RESULT_PREFIX), output);
        assertFalse(output.contains("CLIENT_DONE,"), output);
    }

    @Test
    void manyRequestersFinishPacedMeasurementWithSmallClientHeap() throws Exception {
        String result = runReqrep(1, 100, List.of("-Xmx96m"));
        var p99 = P99.matcher(result);
        assertTrue(p99.find(), result);
        assertTrue(Double.parseDouble(p99.group(1)) > 0, result);
    }

    private String runReqrep(int latencySeconds, int clients, List<String> clientJvmOptions)
        throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        String endpoint = "tcp://127.0.0.1:" + port;
        Path serverLog = logs.resolve("reqrep-server.log");
        Path clientLog = logs.resolve("reqrep-client.log");
        Process server = start(List.of("--multi-server", "DEALER_ROUTER_REQREP",
            "tcp", "64", "--endpoint", endpoint, "--clients", Integer.toString(clients),
            "--duration", "1"), List.of(), latencySeconds, serverLog);
        try {
            readUntil(server, serverLog, "READY,", Duration.ofSeconds(10));
            Process client = start(List.of("--multi-client", "DEALER_ROUTER_REQREP",
                "tcp", "64", "--endpoint", endpoint, "--clients", Integer.toString(clients),
                "--duration", "1"), clientJvmOptions, latencySeconds, clientLog);
            try {
                if (latencySeconds == 0) {
                    assertTrue(client.waitFor(20, TimeUnit.SECONDS), "client did not exit");
                    String output = Files.readString(clientLog);
                    assertEquals(2, client.exitValue(), output);
                    return output;
                }
                String output = readUntil(client, clientLog, "CLIENT_DONE,64", Duration.ofSeconds(20));
                write(client, "STOP");
                assertTrue(client.waitFor(10, TimeUnit.SECONDS), output);
                assertEquals(0, client.exitValue(), output);
                return output;
            } catch (AssertionError error) {
                throw new AssertionError(error.getMessage() + "\nServer:\n"
                    + Files.readString(serverLog), error);
            } finally {
                client.getOutputStream().close();
                client.waitFor(10, TimeUnit.SECONDS);
                client.destroyForcibly();
            }
        } finally {
            try {
                if (server.isAlive()) {
                    write(server, "STOP");
                }
            } finally {
                server.getOutputStream().close();
                server.waitFor(10, TimeUnit.SECONDS);
                server.destroyForcibly();
            }
        }
    }

    private static Process start(List<String> args, List<String> jvmOptions,
                                 int latencySeconds, Path log)
        throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder();
        builder.command().add(java);
        builder.command().addAll(jvmOptions);
        builder.command().add("--enable-native-access=ALL-UNNAMED");
        builder.command().add("-cp");
        builder.command().add(System.getProperty("java.class.path"));
        builder.command().add("systems.zlink.perf.multi.PerfMain");
        builder.command().addAll(args);
        builder.environment().put("PERF_MULTI_LATENCY_DURATION_SECONDS",
            Integer.toString(latencySeconds));
        if (!jvmOptions.isEmpty()) {
            builder.environment().remove("PERF_MULTI_LATENCY_SAMPLE_CAP");
            builder.environment().remove("PERF_MULTI_REQREP_HEAVY_CONTINUATION_MS");
        }
        builder.redirectErrorStream(true);
        return builder.redirectOutput(log.toFile()).start();
    }

    private static String readUntil(Process process, Path log, String token, Duration timeout)
        throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (process.isAlive() && System.nanoTime() < deadline
               && !Files.readString(log).contains(token)) {
            Thread.sleep(5);
        }
        String output = Files.readString(log);
        if (!output.contains(token)) {
            throw new AssertionError("did not see " + token + ":\n" + output);
        }
        return output;
    }

    private static void write(Process process, String line) throws Exception {
        OutputStream output = process.getOutputStream();
        output.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        output.flush();
    }
}
