/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class PerfMultiSocketReqRepPacedTest {
    private static final String RESULT_PREFIX = "RESULT,current,DEALER_ROUTER_REQREP,tcp,64,";
    private static final Pattern BENCH_DIAG = Pattern.compile(
        "(?m)^BENCH_DIAG,DEALER_ROUTER_REQREP,64,active_sender_rate,[^,]+,"
            + "target_sender_rate,([^,]+),latency_sends,([0-9]+),");
    private static final Pattern P99 = Pattern.compile(
        "(?m)^" + RESULT_PREFIX + "latency_p99,([0-9.]+)$");

    @Test
    void reqrepRunsPacedPhaseAndWritesLatencyResults() throws Exception {
        String result = runReqrep(1);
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
        String output = runReqrep(0);
        assertTrue(BENCH_DIAG.matcher(output).find(), output);
        assertFalse(output.contains(RESULT_PREFIX), output);
        assertFalse(output.contains("CLIENT_DONE,"), output);
    }

    private static String runReqrep(int latencySeconds) throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        String endpoint = "tcp://127.0.0.1:" + port;
        Process server = start(List.of("--multi-server", "DEALER_ROUTER_REQREP",
            "tcp", "64", "--endpoint", endpoint, "--clients", "1",
            "--duration", "1"), latencySeconds);
        try {
            readUntil(server, "READY,", Duration.ofSeconds(10));
            Process client = start(List.of("--multi-client", "DEALER_ROUTER_REQREP",
                "tcp", "64", "--endpoint", endpoint, "--clients", "1",
                "--duration", "1"), latencySeconds);
            try {
                if (latencySeconds == 0) {
                    assertTrue(client.waitFor(20, TimeUnit.SECONDS), "client did not exit");
                    String output = new String(client.getInputStream().readAllBytes(),
                        StandardCharsets.UTF_8);
                    assertEquals(2, client.exitValue(), output);
                    return output;
                }
                String output = readUntil(client, "CLIENT_DONE,64", Duration.ofSeconds(20));
                write(client, "STOP");
                assertTrue(client.waitFor(10, TimeUnit.SECONDS), output);
                assertEquals(0, client.exitValue(), output);
                return output;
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

    private static Process start(List<String> args, int latencySeconds) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder();
        builder.command().add(java);
        builder.command().add("--enable-native-access=ALL-UNNAMED");
        builder.command().add("-cp");
        builder.command().add(System.getProperty("java.class.path"));
        builder.command().add("systems.zlink.perf.multi.PerfMain");
        builder.command().addAll(args);
        builder.environment().put("PERF_MULTI_LATENCY_DURATION_SECONDS",
            Integer.toString(latencySeconds));
        builder.redirectErrorStream(true);
        return builder.start();
    }

    private static String readUntil(Process process, String token, Duration timeout)
        throws Exception {
        process.getOutputStream().flush();
        var reader = new BufferedReader(new InputStreamReader(process.getInputStream(),
            StandardCharsets.UTF_8));
        StringBuilder output = new StringBuilder();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (reader.ready()) {
                String line = reader.readLine();
                if (line != null) output.append(line).append('\n');
                if (output.toString().contains(token)) return output.toString();
            } else if (!process.isAlive()) {
                break;
            } else {
                Thread.sleep(5);
            }
        }
        throw new AssertionError("did not see " + token + ":\n" + output);
    }

    private static void write(Process process, String line) throws Exception {
        OutputStream output = process.getOutputStream();
        output.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        output.flush();
    }
}
