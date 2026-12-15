/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.internal.NativeErrorCodes;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

class UdpStreamNativeContractTest {
    @Test
    void unreliableSendAndReceiveInfoUseTheCoreAbi() throws Exception {
        CompletionNativeFixture.runProbe(getClass());
    }

    public static void main(String[] args) throws Throwable {
        CompletionNativeFixture core = new CompletionNativeFixture();
        try (var context = Zlink.createContext(); var socket = context.createStreamSocket();
             var receivedHeader = Message.from(new byte[] {1, 2})) {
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
            var limit = assertThrows(ZlinkSubmitException.class,
                () -> socket.sendUnreliable(rid, 0, 0, header, new byte[889]));
            assertEquals(SubmitResult.INVALID_ARGUMENT, limit.getResult());
            assertEquals(NativeErrorCodes.EMSGSIZE, limit.getNativeErrno());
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
