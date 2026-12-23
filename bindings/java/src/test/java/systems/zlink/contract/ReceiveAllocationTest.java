/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.TopicMessage;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.messaging.SubscriptionEvent;

class ReceiveAllocationTest {
    private static final int DELIVERIES = 32;

    @TempDir Path directory;

    @Test
    void multipartSubscriptionDoesNotAllocateAnIntermediateTopicMessage() throws Exception {
        assertNoAllocations("topic", TopicMessage.class.getName(), "subscribe");
    }

    @Test
    void multipartDealerReceiveDoesNotAllocateAnIntermediateMessageArray() throws Exception {
        assertNoAllocations("dealer", Message[].class.getName(), "recvInto");
    }

    private void assertNoAllocations(String scenario, String allocatedClass, String method)
            throws Exception {
        TestSupport.assumeNative();
        Path recording = directory.resolve("allocations.jfr");
        Path output = directory.resolve("child.log");
        // With TLABs and JIT disabled, every allocation generates an exact event.
        var child = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xint", "-XX:-UseTLAB", "--enable-native-access=ALL-UNNAMED",
                "-cp", System.getProperty("java.class.path"),
                ReceiveAllocationTest.class.getName(), scenario, recording.toString())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(child.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, child.exitValue(), Files.readString(output));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor();
            }
        }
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
                var frames = event.getStackTrace().getFrames();
                if (allocatedClass.equals(event.getClass("objectClass").getName())
                        && frames.stream().anyMatch(frame ->
                                frame.getMethod().getName().equals(method)
                                && frame.getMethod().getType().getName().startsWith(
                                        "systems.zlink.runtime.sockets."))
                        && (!scenario.equals("dealer") || frames.getFirst().getMethod()
                                .getName().equals("materializeVector"))) {
                    allocations++;
                }
            }
        }
        assertTrue(recordedStack, "no allocation stacks recorded");
        assertEquals(0, allocations, scenario + " allocations across " + DELIVERIES + " deliveries");
    }

    public static void main(String[] args) throws Exception {
        try (var recording = new Recording()) {
            recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
            if (args[0].equals("topic")) {
                receiveTopic(recording);
            } else {
                receiveDealer(recording);
            }
            recording.stop();
            recording.dump(Path.of(args[1]));
        }
    }

    // Each scenario starts the recording after one unmeasured delivery. Class loading and native
    // linking happen in that delivery; their stacks alone can exhaust the heap of the test JVM
    // when the recording is read back.
    private static void receiveTopic(Recording recording) {
        try (var ctx = Zlink.createContext();
                var pub = ctx.createXPubSocket();
                var sub = ctx.createSubSocket();
                var target = new TopicMessage();
                var detached = new Message()) {
            String endpoint = TestSupport.inprocEndpoint("topic-allocation");
            pub.bind(endpoint);
            sub.setSubscription("bench");
            sub.connect(endpoint);
            assertTrue(pub.receiveSubscriptionEvent(new SubscriptionEvent(), RecvFlags.NONE));

            for (int index = 0; index <= DELIVERIES; index++) {
                try (var first = Message.from("first"); var second = Message.from("second")) {
                    pub.publish("bench").message(first).message(second).submit();
                }
                assertTrue(sub.subscribe(target, RecvFlags.DONT_WAIT));
                assertEquals("bench", target.topic());
                assertEquals(2, target.parts().size());
                assertEquals("first", new String(target.firstPart().toByteArray(),
                        StandardCharsets.UTF_8));
                assertFalse(sub.subscribe(target, RecvFlags.DONT_WAIT));
                assertEquals(2, target.parts().size());
                if (index == 0) {
                    assertThrows(UnsupportedOperationException.class, target.parts()::clear);
                    target.firstPart().move(detached);
                    recording.start();
                }
            }
            assertEquals("first", new String(detached.toByteArray(), StandardCharsets.UTF_8));
        }
    }

    private static void receiveDealer(Recording recording) {
        try (var ctx = Zlink.createContext();
                var sender = ctx.createDealerSocket();
                var receiver = ctx.createDealerSocket();
                var target = new Received();
                var detached = new Message()) {
            String endpoint = TestSupport.inprocEndpoint("dealer-allocation");
            receiver.bind(endpoint);
            sender.connect(endpoint);

            for (int index = 0; index <= DELIVERIES; index++) {
                try (var first = Message.from("first"); var second = Message.from("second")) {
                    sender.send().message(first).message(second).submit()
                            .admitted().toCompletableFuture().join();
                }
                // The first message can still be on its way through the new connection.
                assertTrue(receiver.recv(target, index == 0 ? RecvFlags.NONE : RecvFlags.DONT_WAIT));
                assertEquals(2, target.parts().size());
                assertEquals("first", new String(target.firstPart().toByteArray(),
                        StandardCharsets.UTF_8));
                assertFalse(receiver.recv(target, RecvFlags.DONT_WAIT));
                assertEquals(2, target.parts().size());
                if (index == 0) {
                    assertThrows(UnsupportedOperationException.class, target.parts()::clear);
                    target.firstPart().move(detached);
                    recording.start();
                }
            }
            assertEquals("first", new String(detached.toByteArray(), StandardCharsets.UTF_8));
        }
    }
}
