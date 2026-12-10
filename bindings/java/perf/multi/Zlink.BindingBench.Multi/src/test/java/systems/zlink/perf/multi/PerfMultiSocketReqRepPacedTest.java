/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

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
import org.junit.jupiter.api.Test;

class PerfMultiSocketReqRepPacedTest {
    @Test
    void reqrepRunsPacedPhaseAndWritesLatencyResults() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        String endpoint = "tcp://127.0.0.1:" + port;
        Process server = start(List.of("--multi-server", "DEALER_ROUTER_REQREP",
            "tcp", "64", "--endpoint", endpoint, "--clients", "1",
            "--duration", "1"));
        try {
            readUntil(server, "READY,", Duration.ofSeconds(10));
            Process client = start(List.of("--multi-client", "DEALER_ROUTER_REQREP",
                "tcp", "64", "--endpoint", endpoint, "--clients", "1",
                "--duration", "1"));
            try {
                String result = readUntil(client, "CLIENT_DONE,64", Duration.ofSeconds(20));
                assertTrue(result.contains("RESULT,current,DEALER_ROUTER_REQREP,tcp,64,throughput,"), result);
                assertTrue(result.matches("(?s).*RESULT,current,DEALER_ROUTER_REQREP,tcp,64,latency_p99,[0-9.]+.*"), result);
                write(client, "STOP");
            } finally {
                client.getOutputStream().close();
                client.waitFor(10, TimeUnit.SECONDS);
                client.destroyForcibly();
            }
            write(server, "STOP");
        } finally {
            server.getOutputStream().close();
            server.waitFor(10, TimeUnit.SECONDS);
            server.destroyForcibly();
        }
    }

    private static Process start(List<String> args) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder();
        builder.command().add(java);
        builder.command().add("--enable-native-access=ALL-UNNAMED");
        builder.command().add("-cp");
        builder.command().add(System.getProperty("java.class.path"));
        builder.command().add("systems.zlink.perf.multi.PerfMain");
        builder.command().addAll(args);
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
