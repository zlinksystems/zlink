package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ZLinkChannelRequestProgressLeaseTest {
    private static final String MARKER = "[zlink.runtime.relocation] node_request_deadline {";

    @Test
    void dropsReportsAfterTheChannelHostCloses(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("channel-lease.log");
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName())
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile());
        process.environment().put("ZLINK_DEBUG_FRAMEWORK_RELOCATION", "1");
        var child = process.start();
        try {
            assertTrue(child.waitFor(25, TimeUnit.SECONDS), "channel lease trial timed out");
            String result = Files.readString(output);
            assertEquals(0, child.exitValue(), result);
            assertEquals("Channel request progress lease: 30/30", result.strip());
            System.out.print(result);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        for (int trial = 0; trial < 30; trial++) {
            assertHostLease();
        }
        System.out.println("Channel request progress lease: 30/30");
    }

    private static void assertHostLease() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        var flow =
                new ZLinkMessageFlowTracer(
                        options.registration().dispatchOptions(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run);
        var calls = new ZLinkChannelCallRuntime(flow, null, null, null);
        var output = new ByteArrayOutputStream();
        PrintStream original = System.err;
        try (var host = flow.telemetryHost();
                var capture = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            ZLinkTelemetryTestFence.awaitIdle();
            System.setErr(capture);
            var active = startRequest(calls.operations);
            var late = startRequest(calls.operations);
            finishWithDeadline(active);
            assertEquals(1, countReports(output), "active host report");

            output.reset();
            host.close();
            finishWithDeadline(late);
            assertEquals(0, countReports(output), "report after host close");
        } finally {
            System.setErr(original);
            calls.beginClose();
        }
    }

    private record PendingRequest(
            CompletableFuture<Void> producer, CompletableFuture<Void> completion) {}

    private static PendingRequest startRequest(ZLinkServiceOperationRegistry operations)
            throws Exception {
        var operation =
                ZLinkServiceOperationRegistry.<Void>prepareRequestOperation(
                        ZLinkServiceOperationIds.next());
        var producer = new CompletableFuture<Void>();
        var accepted =
                operations.<Void>submitTerminal(
                        operation.id(),
                        Duration.ofSeconds(10),
                        terminal -> producer.whenComplete(terminal),
                        ignored -> {},
                        operation);
        assertTrue(accepted.toCompletableFuture().get(5, TimeUnit.SECONDS));
        return new PendingRequest(producer, operation);
    }

    private static void finishWithDeadline(PendingRequest request) {
        assertTrue(request.producer().completeExceptionally(new TimeoutException("request")));
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> request.completion().get(5, TimeUnit.SECONDS));
        assertInstanceOf(TimeoutException.class, failure.getCause());
        ZLinkTelemetryTestFence.awaitIdle();
    }

    private static long countReports(ByteArrayOutputStream output) {
        return output.toString(StandardCharsets.UTF_8).lines().filter(MARKER::equals).count();
    }
}
