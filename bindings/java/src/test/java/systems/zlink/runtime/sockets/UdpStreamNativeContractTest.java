/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.internal.NativeErrorCodes;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

class UdpStreamNativeContractTest {
    @Test
    void unreliableSendAndReceiveInfoUseTheCoreAbi() throws Exception {
        CompletionNativeFixture.runProbe(getClass());
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "ZLINK_VERIFY_NATIVE_UDP", matches = "1")
    void nativeCoreAcceptsConfiguredUdpListener() {
        try (var context = Zlink.createContext(); var socket = context.createStreamSocket()) {
            socket.options().recvMode(StreamRecvMode.PACKET);
            socket.configureUdp(new byte[32], null, 1, "127.0.0.1:40001");
            socket.bind("udp://127.0.0.1:0");
            assertTrue(socket.options().lastEndpoint().startsWith("udp://127.0.0.1:"));
        }
    }

    public static void main(String[] args) throws Throwable {
        CompletionNativeFixture core = new CompletionNativeFixture();
        try (var context = Zlink.createContext(); var socket = context.createStreamSocket();
             var receivedHeader = Message.from(new byte[] {1, 2})) {
            byte[] currentKey = new byte[32];
            byte[] previousKey = new byte[32];
            currentKey[0] = 1;
            previousKey[31] = 2;
            long protocolId = 0xfedcba9876543210L;
            String publicAddress = "127.0.0.1:40001";
            socket.configureUdp(currentKey, previousKey, protocolId, publicAddress);
            assertEquals(List.of(0x3503, 0x3504, 0x3505, 0x3507),
                List.copyOf(core.udpOptions.keySet()));
            assertArrayEquals(currentKey, core.udpOptions.get(0x3503));
            assertArrayEquals(previousKey, core.udpOptions.get(0x3504));
            assertArrayEquals(ByteBuffer.allocate(8).order(ByteOrder.nativeOrder())
                .putLong(protocolId).array(), core.udpOptions.get(0x3505));
            assertArrayEquals(publicAddress.getBytes(StandardCharsets.UTF_8),
                core.udpOptions.get(0x3507));
            socket.configureUdp(currentKey, null, protocolId, publicAddress);
            assertNull(core.udpOptions.get(0x3504));

            RoutingId rid = RoutingId.from("peer");
            byte[] header = {1, 2};
            byte[] payload = {3, 4, 5};
            assertTrue(socket.sendUnreliable(rid, 200, 40000, header, payload));
            assertEquals(200, core.unreliableSubmission.channel());
            assertEquals(40000, core.unreliableSubmission.generation());
            var firstSubmission = core.unreliableSubmission;
            assertTrue(socket.sendUnreliable(rid, 200, 1, header, new byte[600]));
            assertEquals(firstSubmission.targetAddress(), core.unreliableSubmission.targetAddress());
            assertEquals(firstSubmission.bodyAddress(), core.unreliableSubmission.bodyAddress());

            assertTrue(socket.sendUnreliable(rid, 255, 65535, header, payload));
            var submission = core.unreliableSubmission;
            assertArrayEquals(rid.toBytes(), submission.rid());
            assertEquals(255, submission.channel());
            assertEquals(65535, submission.generation());
            assertEquals(2, submission.headerLength());
            assertArrayEquals(new byte[] {1, 2, 3, 4, 5}, submission.body());

            try (Message frame = Message.from(new byte[] {0, 0, 1, 2, 3, 4, 5})) {
                ByteBuffer packetBody = frame.dataBuffer().slice(2, 5);
                FrameworkStreamOperations.Access access = FrameworkStreamOperations::send;
                assertTrue(access.sendUnreliable(socket, rid, 200, 1, header.length, packetBody));
                assertEquals(firstSubmission.targetAddress(), core.unreliableSubmission.targetAddress());
                assertArrayEquals(new byte[] {1, 2, 3, 4, 5}, core.unreliableSubmission.body());
            }

            core.unreliableAttempt = new CompletionNativeFixture.Attempt(
                SubmitResult.NOT_SUPPORTED, NativeErrorCodes.ENOTSUP, 0);
            assertFalse(socket.sendUnreliable(rid, 0, 0, header, payload));
            core.unreliableAttempt = new CompletionNativeFixture.Attempt(
                SubmitResult.INVALID_ARGUMENT, NativeErrorCodes.EMSGSIZE, 0);
            var limit = assertThrows(IllegalArgumentException.class,
                () -> socket.sendUnreliable(rid, 0, 0, header, new byte[889]));
            assertEquals("Unreliable STREAM body exceeds Core limit", limit.getMessage());
            assertEquals(NativeErrorCodes.EMSGSIZE,
                assertInstanceOf(ZlinkSubmitException.class, limit.getCause()).getNativeErrno());
            core.unreliableAttempt = new CompletionNativeFixture.Attempt(
                SubmitResult.INVALID_ARGUMENT, NativeErrorCodes.EINVAL, 0);
            assertThrows(ZlinkSubmitException.class,
                () -> socket.sendUnreliable(rid, 0, 0, header, payload));
            core.unreliableAttempt = new CompletionNativeFixture.Attempt(
                SubmitResult.NOT_CONNECTED, NativeErrorCodes.ENOTCONN, 0);
            var closed = assertThrows(ZlinkSubmitException.class,
                () -> socket.sendUnreliable(rid, 0, 0, header, payload));
            assertEquals(SubmitResult.NOT_CONNECTED, closed.getResult());

            assertEquals(new StreamSocket.UdpMessageInfo(0xffffffffL, 65535, 255, true),
                socket.udpMessageInfo(receivedHeader));
            byte[] initialized = ByteBuffer.allocate(12).order(ByteOrder.nativeOrder())
                .putInt(12).array();
            assertArrayEquals(initialized, core.udpInfoInput);
            core.unreliableReceive = false;
            assertEquals(new StreamSocket.UdpMessageInfo(0, 0, 0, false),
                socket.udpMessageInfo(receivedHeader));
            assertArrayEquals(initialized, core.udpInfoInput);
        }
    }
}
