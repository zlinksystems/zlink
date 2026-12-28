package systems.zlink.framework.testkit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.codecs.msgpack.ZLinkMessagePackCodec;
import systems.zlink.framework.codecs.protobuf.ZLinkProtobufCodec;
import systems.zlink.stream.connector.ZLinkStreamCodec;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamEncodedPayload;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;
import systems.zlink.stream.connector.ZLinkStreamJson;
import systems.zlink.stream.connector.ZLinkStreamTypedCodec;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

final class ConnectorCodecContractTest {
    private static final int WAIT_SECONDS = 5;

    @Test
    void jsonMsgpackProtobufTypedHelperRoundtrip() {
        assertCodecRoundtrip(
                "JsonPacket",
                ZLinkStreamCodec.JSON,
                ZLinkStreamJson.encode("JsonPacket", "json-body"),
                "json-body",
                payload -> ZLinkStreamJson.decode(payload, String.class));
        assertCodecRoundtrip(
                "MsgpackPacket",
                ZLinkStreamCodec.MESSAGE_PACK,
                ZLinkMessagePackCodec.defaultCodec().encode("MsgpackPacket", "msgpack-body"),
                "msgpack-body",
                payload -> ZLinkMessagePackCodec.defaultCodec().decode(payload, String.class));
    }

    @Test
    void protobufStreamCodecRejectsNonMessagesBeforeWritingAnyPacket() throws Exception {
        try (TcpServer server = new TcpServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(
                            options(server.endpoint(), ZLinkProtobufCodec.defaultCodec()));
            try {
                connector.connect().submit().toCompletableFuture().join();

                ZLinkStreamException sendFailure =
                        assertThrows(
                                ZLinkStreamException.class,
                                () -> connector.send("plain").submit());
                assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, sendFailure.errorCode());

                ZLinkStreamException requestFailure =
                        assertThrows(
                                ZLinkStreamException.class,
                                () -> connector.request("plain").submit(String.class));
                assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, requestFailure.errorCode());
                assertThrows(SocketTimeoutException.class, server::readFrame);
            } finally {
                connector.close().submit().toCompletableFuture().join();
            }
        }
    }

    @Test
    void protobufTypedHelperUsesMessageLiteBytes() throws Exception {
        StringValue original = StringValue.of("profile:42");
        ZLinkStreamEncodedPayload encoded =
                ZLinkProtobufCodec.defaultCodec().encode("StringValue", original);
        try {
            assertEquals("StringValue", encoded.packetName());
            assertEquals(ZLinkStreamCodec.PROTOBUF, encoded.codec());
            assertEquals(original, StringValue.parseFrom(encoded.payload().toByteArray()));
            assertEquals(
                    original, ZLinkProtobufCodec.defaultCodec().decode(encoded, StringValue.class));
        } finally {
            encoded.payload().close();
        }
    }

    @Test
    void jsonTypedHelperUsesConnectorSendRequestAndOnSurface() throws Exception {
        try (TcpServer server = new TcpServer()) {
            ZLinkStreamConnector connector =
                    ZLinkStreamConnectorFactory.create(options(server.endpoint()));
            try {
                List<String> handled = new ArrayList<>();
                ZLinkStreamJson.on(
                        connector,
                        "String",
                        String.class,
                        message -> {
                            handled.add(message.payload());
                            return CompletableFuture.completedFuture(null);
                        });

                connector.connect().submit().toCompletableFuture().join();
                ZLinkStreamJson.send(connector, "hello").compress().submit();
                Frame sent = server.readFrame();
                assertEquals(1, sent.kind());
                assertEquals(1, sent.codec());
                assertEquals("String", sent.name());

                server.sendFrame(
                        new Frame(
                                1,
                                1,
                                null,
                                "String",
                                "\"server\"".getBytes(StandardCharsets.UTF_8)));
                awaitPendingDispatch(connector);
                connector.dispatch().submit().toCompletableFuture().join();

                var replyFuture =
                        ZLinkStreamJson.request(connector, "reply")
                                .compress()
                                .submit()
                                .toCompletableFuture();
                Frame request = server.readFrame();
                assertEquals(2, request.kind());
                assertEquals(1, request.codec());
                assertEquals("String", request.name());
                server.sendFrame(
                        new Frame(
                                3,
                                1,
                                request.requestSeq(),
                                "",
                                "\"reply\"".getBytes(StandardCharsets.UTF_8)));

                ZLinkStreamEncodedPayload reply = replyFuture.join();
                try {
                    assertEquals("reply", ZLinkStreamJson.decode(reply, String.class));
                } finally {
                    reply.payload().close();
                }

                assertEquals(List.of("server"), handled);
            } finally {
                connector.close().submit().toCompletableFuture().join();
            }
        }
    }

    private static void assertCodecRoundtrip(
            String packetName,
            ZLinkStreamCodec codec,
            ZLinkStreamEncodedPayload encoded,
            String expected,
            Function<ZLinkStreamEncodedPayload, String> decode) {
        try {
            assertEquals(packetName, encoded.packetName());
            assertEquals(codec, encoded.codec());
            assertEquals(0, encoded.metadata().size());
            assertEquals(expected, decode.apply(encoded));
        } finally {
            encoded.payload().close();
        }
    }

    private static ZLinkStreamConnectorOptions options(URI endpoint) {
        return options(endpoint, null);
    }

    private static ZLinkStreamConnectorOptions options(
            URI endpoint, ZLinkStreamTypedCodec typedCodec) {
        //  `createDefault`에서 시작해 이 테스트가 다르게 쓰는 값만 바꾼다. 위치 인자를
        //  전부 나열하면 record 구성이 늘 때마다 이 자리가 깨진다.
        ZLinkStreamConnectorOptions defaults = ZLinkStreamConnectorOptions.createDefault(endpoint);
        return new ZLinkStreamConnectorOptions(
                defaults.endpoint(),
                defaults.dispatchMode(),
                Duration.ofSeconds(1),
                Duration.ofSeconds(1),
                1,
                Duration.ofSeconds(1),
                defaults.heartbeatEnabled(),
                defaults.heartbeatInterval(),
                defaults.heartbeatTimeout(),
                defaults.reconnectEnabled(),
                defaults.reconnectInitialDelay(),
                defaults.reconnectMaxDelay(),
                defaults.reconnectBackoffFactor(),
                defaults.skipServerCertificateValidation(),
                defaults.compression(),
                defaults.compressionCodec(),
                defaults.nameResolver(),
                typedCodec == null ? defaults.typedCodec() : typedCodec);
    }

    private static void awaitPendingDispatch(ZLinkStreamConnector connector) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            if (connector.pendingDispatchCount() > 0) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("connector did not queue inbound dispatch within 5s");
    }

    private record Frame(int kind, int codec, Long requestSeq, String name, byte[] payload) {}

    private static final class TcpServer implements AutoCloseable {
        private static final int CONTROL_KIND = 5;
        private static final String HEARTBEAT_PING = "$zlink.heartbeat.ping";
        private static final String HEARTBEAT_PONG = "$zlink.heartbeat.pong";

        private final ServerSocket server;
        private final BlockingQueue<Socket> sockets = new LinkedBlockingQueue<>();
        private final Thread acceptThread;
        private Socket current;

        TcpServer() throws IOException {
            server = new ServerSocket(0);
            acceptThread =
                    new Thread(
                            () -> {
                                while (!server.isClosed()) {
                                    try {
                                        sockets.add(server.accept());
                                    } catch (IOException ex) {
                                        if (!server.isClosed()) {
                                            throw new RuntimeException(ex);
                                        }
                                    }
                                }
                            },
                            "zlink-connector-codec-contract-server");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        URI endpoint() {
            return URI.create("tcp://127.0.0.1:" + server.getLocalPort());
        }

        Frame readFrame() throws Exception {
            Socket connected = socket();
            DataInputStream input = new DataInputStream(connected.getInputStream());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new SocketTimeoutException("connector did not send an application frame");
                }
                connected.setSoTimeout((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining)));
                int headerLength = input.readUnsignedShort();
                int payloadLength = input.readInt();
                Header decoded = decodeHeader(input.readNBytes(headerLength));
                byte[] payload = input.readNBytes(payloadLength);
                if (decoded.kind() == CONTROL_KIND && HEARTBEAT_PING.equals(decoded.name())) {
                    sendFrame(
                            new Frame(
                                    CONTROL_KIND,
                                    decoded.codec(),
                                    null,
                                    HEARTBEAT_PONG,
                                    new byte[0]));
                    continue;
                }
                return new Frame(
                        decoded.kind(),
                        decoded.codec(),
                        decoded.requestSeq(),
                        decoded.name(),
                        payload);
            }
        }

        void sendFrame(Frame frame) throws Exception {
            byte[] header = encodeHeader(frame);
            byte[] encoded =
                    ByteBuffer.allocate(6 + header.length + frame.payload().length)
                            .putShort((short) header.length)
                            .putInt(frame.payload().length)
                            .put(header)
                            .put(frame.payload())
                            .array();
            DataOutputStream output = new DataOutputStream(socket().getOutputStream());
            output.write(encoded);
            output.flush();
        }

        @Override
        public void close() throws Exception {
            if (current != null) {
                current.close();
            }
            server.close();
        }

        private Socket socket() throws InterruptedException {
            if (current != null && !current.isClosed()) {
                return current;
            }
            current = sockets.poll(WAIT_SECONDS, TimeUnit.SECONDS);
            if (current == null) {
                throw new AssertionError("client did not connect within 5s");
            }
            return current;
        }

        private static byte[] encodeHeader(Frame frame) {
            byte[] name = frame.name().getBytes(StandardCharsets.UTF_8);
            int flags = 0;
            if (frame.requestSeq() != null) {
                flags |= 0x01;
            }
            ByteBuffer buffer =
                    ByteBuffer.allocate(4 + (frame.requestSeq() == null ? 0 : 8) + 1 + name.length);
            buffer.put((byte) 0xF2);
            buffer.put((byte) frame.kind());
            buffer.put((byte) frame.codec());
            buffer.put((byte) flags);
            if (frame.requestSeq() != null) {
                buffer.putLong(frame.requestSeq());
            }
            buffer.put((byte) name.length);
            buffer.put(name);
            return buffer.array();
        }

        private static Header decodeHeader(byte[] header) {
            ByteBuffer buffer = ByteBuffer.wrap(header);
            assertEquals(0xF2, Byte.toUnsignedInt(buffer.get()));
            int kind = Byte.toUnsignedInt(buffer.get());
            int codec = Byte.toUnsignedInt(buffer.get());
            int flags = Byte.toUnsignedInt(buffer.get());
            Long requestSeq = (flags & 0x01) == 0 ? null : buffer.getLong();
            int nameLength = Byte.toUnsignedInt(buffer.get());
            byte[] name = new byte[nameLength];
            buffer.get(name);
            return new Header(kind, codec, requestSeq, new String(name, StandardCharsets.UTF_8));
        }

        private record Header(int kind, int codec, Long requestSeq, String name) {}
    }
}
