package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.RepeatedTest;

import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

class ZLinkServiceRequestProgressLeaseTest {
    private static final String MARKER = "[zlink.runtime.relocation] node_request_deadline";

    @RepeatedTest(30)
    void reportsOnlyWhileHostLeaseIsActive() throws Exception {
        var original = System.err;
        var output = new ByteArrayOutputStream();
        try (var host = ZLinkTelemetryOwner.openHost();
                var capture = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            ZLinkTelemetryTestFence.awaitIdle();
            System.setErr(capture);
            var progress = new ZLinkServiceRequestProgress.Recording();
            progress.bindTelemetryHost(host);
            progress.report(1, 0, 0, 0);
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, countReports(output));

            host.close();
            progress.report(2, 0, 0, 0);
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, countReports(output));
        } finally {
            System.setErr(original);
        }
    }

    private static long countReports(ByteArrayOutputStream output) {
        return output.toString(StandardCharsets.UTF_8)
                .lines()
                .filter(line -> line.equals(MARKER + " {"))
                .count();
    }
}
