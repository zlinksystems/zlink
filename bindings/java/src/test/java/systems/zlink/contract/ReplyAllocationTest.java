/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import systems.zlink.CompletionPollerDriver;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;

class ReplyAllocationTest {
    private static final int DELIVERIES = 32;
    private static final String BUILDER_PARTS_CLASS =
        "systems.zlink.contracts.messaging.Received$BuilderParts";
    private static final String ROUTING_ID_CLASS =
        "systems.zlink.contracts.core.RoutingId";
    private static final String SINGLE_LIST_CLASS =
        "java.util.ImmutableCollections$List12";
    private static final String REPLY_BUILDER_CLASS =
        "systems.zlink.contracts.messaging.Received$ReplyBuilder";

    @TempDir Path directory;

    @Test
    void singlePartReplyDoesNotAllocateBuilderPartsListOrRoutingId() throws Exception {
        TestSupport.assumeNative();
        Path recording = directory.resolve("reply-allocations.jfr");
        Path output = directory.resolve("child.log");
        // With TLABs and JIT disabled, every allocation generates an exact event.
        var child = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xint", "-XX:-UseTLAB", "--enable-native-access=ALL-UNNAMED",
                "-XX:StartFlightRecording=settings=none,+jdk.ObjectAllocationOutsideTLAB#enabled=true,+jdk.ObjectAllocationOutsideTLAB#stackTrace=true,"
                        + "dumponexit=true,filename=" + recording,
                "-cp", System.getProperty("java.class.path"),
                ReplyAllocationTest.class.getName())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(child.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, child.exitValue(), Files.readString(output));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor();
            }
        }
        long builderPartsAllocations = 0;
        long routingIdAllocations = 0;
        long list12Allocations = 0;
        long replyPathAllocations = 0;
        try (var events = new RecordingFile(recording)) {
            while (events.hasMoreEvents()) {
                var event = events.readEvent();
                if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB")
                        || event.getStackTrace() == null) {
                    continue;
                }
                String allocatedClass = event.getClass("objectClass").getName();
                var frames = event.getStackTrace().getFrames();
                boolean inReplyBuilder = frames.stream().anyMatch(frame ->
                    frame.getMethod().getType().getName().equals(REPLY_BUILDER_CLASS));
                if (!inReplyBuilder) {
                    continue;
                }
                replyPathAllocations++;
                if (BUILDER_PARTS_CLASS.equals(allocatedClass)) {
                    builderPartsAllocations++;
                } else if (ROUTING_ID_CLASS.equals(allocatedClass)) {
                    routingIdAllocations++;
                } else if (SINGLE_LIST_CLASS.equals(allocatedClass)) {
                    list12Allocations++;
                }
            }
        }
        // Staging the native part allocates, so the submit path itself was recorded.
        assertTrue(replyPathAllocations >= DELIVERIES,
            "reply path allocations recorded=" + replyPathAllocations);
        assertEquals(0, builderPartsAllocations,
            "BuilderParts allocations=" + builderPartsAllocations
                + ", RoutingId allocations=" + routingIdAllocations
                + ", List12 allocations=" + list12Allocations);
        assertEquals(0, routingIdAllocations,
            "RoutingId allocations=" + routingIdAllocations
                + ", List12 allocations=" + list12Allocations);
        assertEquals(0, list12Allocations,
            "List12 allocations=" + list12Allocations);
    }

    @Test
    void multipartReplyAndErrorBoundaries() {
        TestSupport.assumeNative();
        try (var ctx = Zlink.createContext();
                var router = ctx.createRouterSocket();
                var dealer = ctx.createDealerSocket();
                var completions = new CompletionPollerDriver(dealer);
                var target = new Received()) {
            String endpoint = TestSupport.inprocEndpoint("reply-multipart");
            router.bind(endpoint);
            dealer.connect(endpoint);

            try (var req = Message.from("req")) {
                var pending = dealer.request().message(req)
                    .timeout(Duration.ofSeconds(5)).submit();
                assertTrue(router.recv(target, RecvFlags.NONE));

                assertThrows(NullPointerException.class,
                    () -> target.reply().message(null));

                try (var p1 = Message.from("part-1");
                        var p2 = Message.from("part-2")) {
                    var op = target.reply().message(p1).message(p2);
                    op.submit();
                    assertEquals(0, p1.size(), "submit consumes the first part");
                    assertEquals(0, p2.size(), "submit consumes the second part");
                    assertThrows(IllegalStateException.class, op::submit);
                    assertThrows(IllegalStateException.class, () -> op.message(p1));
                }

                List<Message> replies = pending.reply().toCompletableFuture().join();
                try {
                    assertEquals(2, replies.size());
                    assertEquals("part-1", new String(replies.get(0).toByteArray(),
                        StandardCharsets.UTF_8));
                    assertEquals("part-2", new String(replies.get(1).toByteArray(),
                        StandardCharsets.UTF_8));
                } finally {
                    Message.closeAll(replies);
                }
            }
        }
    }

    public static void main(String[] args) {
        try (var ctx = Zlink.createContext();
                var router = ctx.createRouterSocket();
                var dealer = ctx.createDealerSocket();
                var completions = new CompletionPollerDriver(dealer);
                var target = new Received()) {
            String endpoint = TestSupport.inprocEndpoint("reply-allocation");
            router.bind(endpoint);
            dealer.connect(endpoint);

            for (int index = 0; index < DELIVERIES; index++) {
                try (var req = Message.from("req")) {
                    var pending = dealer.request().message(req)
                        .timeout(Duration.ofSeconds(5)).submit();
                    assertTrue(router.recv(target, RecvFlags.NONE));
                    try (var reply = Message.from("ok")) {
                        target.reply().message(reply).submit();
                        if (reply.size() != 0) {
                            throw new IllegalStateException("submit kept the reply");
                        }
                    }
                    List<Message> replies = pending.reply().toCompletableFuture().join();
                    try {
                        assertEquals(1, replies.size());
                        assertEquals("ok", new String(replies.get(0).toByteArray(),
                            StandardCharsets.UTF_8));
                    } finally {
                        Message.closeAll(replies);
                    }
                }
            }
        }
    }
}
