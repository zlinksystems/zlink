/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.Empty;
import com.google.protobuf.ListValue;
import com.google.protobuf.MessageLite;
import com.google.protobuf.StringValue;
import com.google.protobuf.Value;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/** The default JSON codec of the connector refuses a Protobuf message anywhere in a value. */
final class ZLinkStreamProtobufInJsonTest {
    static Stream<Object> refusedValues() {
        return Stream.<MessageLite>of(
                        StringValue.of("kept"),
                        ListValue.newBuilder()
                                .addValues(Value.newBuilder().setStringValue("kept"))
                                .build(),
                        Empty.getDefaultInstance())
                .flatMap(
                        message ->
                                Stream.of(
                                        message,
                                        new Field(message),
                                        List.of(message),
                                        Map.of("key", message),
                                        Map.of(message, "value"),
                                        new Field(List.of(new Field(message))),
                                        new MessageLite[] {message}));
    }

    @ParameterizedTest
    @MethodSource("refusedValues")
    void encodeFailsValidation(Object value) {
        var failure =
                assertThrows(
                        ZLinkStreamException.class, () -> ZLinkStreamJson.encode("packet", value));

        assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, failure.errorCode());
    }

    @Test
    void refusedSendAndRequestWriteNothing() throws Exception {
        try (var server = new TcpStreamConnectorTestServer()) {
            var connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(ZLinkStreamDispatchMode.IMMEDIATE));
            try {
                await(connector.connect().submit());
                var value = new Field(StringValue.of("kept"));

                assertRefused(
                        assertThrows(
                                ZLinkStreamException.class,
                                () -> await(connector.send("refused", value).submit())));
                assertRefused(
                        assertThrows(
                                ZLinkStreamException.class,
                                () ->
                                        await(
                                                connector
                                                        .request("refused", value)
                                                        .submit(Field.class))));

                await(connector.send("valid", new Field("text")).submit());
                assertEquals("valid", await(server.readApplicationFrameAsync()).header().name());
            } finally {
                await(connector.close().submit());
            }
        }
    }

    @Test
    void replyDecodedAsAMessageNamesTheFix() throws Exception {
        try (var server = new TcpStreamConnectorTestServer()) {
            var connector =
                    ZLinkStreamConnectorFactory.create(
                            server.options(ZLinkStreamDispatchMode.IMMEDIATE));
            try {
                await(connector.connect().submit());
                var reply = connector.request("ask", new Field("text")).submit(StringValue.class);
                var request = await(server.readApplicationFrameAsync());
                await(
                        server.sendAsync(
                                new ZLinkStreamWireProtocol.Header(
                                        ZLinkStreamWireProtocol.KIND_RESPONSE,
                                        ZLinkStreamWireProtocol.CODEC_JSON,
                                        ZLinkStreamWireProtocol.FLAG_HAS_REQUEST_SEQ,
                                        request.header().requestSeq(),
                                        "ask",
                                        Map.of(),
                                        null),
                                TcpStreamConnectorTestServer.bytes("{}")));

                var failure =
                        assertInstanceOf(
                                ZLinkStreamException.class,
                                assertThrows(ExecutionException.class, () -> await(reply))
                                        .getCause());
                assertEquals(ZLinkStreamErrorCode.FRAME_DECODE_FAILED, failure.errorCode());
                assertEquals(
                        "failed to decode stream reply request=ask reply=ask: Message"
                                + " 'com.google.protobuf.StringValue': Property '$':"
                                + " framework-json-v1 cannot decode Protobuf message"
                                + " 'com.google.protobuf.StringValue'. The payload or reply"
                                + " arrived as JSON; its sender must send the message itself with"
                                + " the Protobuf codec.",
                        failure.getMessage());
            } finally {
                await(connector.close().submit());
            }
        }
    }

    private static void assertRefused(ZLinkStreamException failure) {
        assertEquals(ZLinkStreamErrorCode.VALIDATION_FAILED, failure.errorCode());
        assertEquals(
                "Message '"
                        + Field.class.getName()
                        + "': Property 'body': framework-json-v1 does not accept Protobuf message"
                        + " 'com.google.protobuf.StringValue'. If it is inside another value, send"
                        + " it as the message itself. If it is the whole value, send it with the"
                        + " Protobuf codec.",
                failure.getMessage());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    public record Field(Object body) {}
}
