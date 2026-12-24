/* SPDX-License-Identifier: Apache-2.0 */
package systems.zlink.httpclient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.Empty;
import com.google.protobuf.ListValue;
import com.google.protobuf.MessageLite;
import com.google.protobuf.StringValue;
import com.google.protobuf.Value;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

/** A Protobuf message in an HTTP JSON body is refused before a request leaves the client. */
final class HttpProtobufInJsonTest {
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private volatile String response = "{}";
    private TestSupport.Server server;
    private ZLinkHttpClient client;

    @BeforeEach
    void start() {
        server =
                TestSupport.httpServer(
                        exchange -> {
                            requests.add(
                                    new String(
                                            exchange.getRequestBody().readAllBytes(),
                                            StandardCharsets.UTF_8));
                            TestSupport.respond(exchange, 200, response);
                        });
        client = ZLinkHttpClient.create(server.baseUrl()).build();
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        server.closeable().close();
    }

    static Stream<Object> refusedBodies() {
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
                                        new LiteField(message),
                                        new ObjectField(message),
                                        new OptionalField(Optional.of(message)),
                                        List.of(message),
                                        Map.of("key", message),
                                        Map.of(message, "value"),
                                        Arrays.asList(1, new ObjectField(List.of(message))),
                                        new MessageLite[] {message}));
    }

    @ParameterizedTest
    @MethodSource("refusedBodies")
    void requestBodyWithAMessageIsAProtocolErrorAndNothingIsSent(Object body) {
        var failure =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> client.post("/").body(body).submitRaw().toCompletableFuture().join());

        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, failure.kind());
        assertEquals(List.of(), requests);
    }

    @Test
    void refusalNamesTheTypeAndTheFix() {
        var failure =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> client.post("/").body(new ObjectField(StringValue.of("kept"))));

        assertEquals(
                "Message '"
                        + ObjectField.class.getName()
                        + "': Property 'body': framework-json-v1 does not accept Protobuf message"
                        + " 'com.google.protobuf.StringValue'. If it is inside another value, send"
                        + " it as the message itself. If it is the whole value, send it with the"
                        + " Protobuf codec.",
                failure.getMessage());
    }

    @ParameterizedTest
    @ValueSource(classes = {StringValue.class, ListValue.class, Empty.class, StringField.class})
    void responseDecodedAsAMessageIsAProtocolErrorThatNamesTheFix(Class<?> type) {
        response = type == StringField.class ? "{\"body\":{}}" : "{}";

        var completion =
                assertThrows(
                        CompletionException.class,
                        () -> client.get("/").submit(type).toCompletableFuture().join());

        var failure = assertInstanceOf(ZLinkFrameworkException.class, completion.getCause());
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, failure.kind());
        String message = (type == StringField.class ? StringValue.class : type).getName();
        assertEquals(
                "Message '"
                        + type.getName()
                        + "': Property '"
                        + (type == StringField.class ? "body" : "$")
                        + "': framework-json-v1 cannot decode Protobuf message '"
                        + message
                        + "'. The payload or reply arrived as JSON; its sender must send the"
                        + " message itself with the Protobuf codec.",
                failure.getMessage());
    }

    @Test
    void otherJsonFailuresKeepTheirMessage() {
        var encode =
                assertThrows(
                        ZLinkFrameworkException.class, () -> client.post("/").body(new Object()));
        assertEquals("HTTP request body could not be serialized", encode.getMessage());

        response = "not json";
        var decode =
                assertThrows(
                        CompletionException.class,
                        () -> client.get("/").submit(Plain.class).toCompletableFuture().join());
        assertEquals("HTTP response body decode failed", decode.getCause().getMessage());
    }

    @Test
    void ordinaryBodyKeepsItsJson() {
        client.post("/")
                .body(
                        new Plain(
                                Long.MAX_VALUE,
                                null,
                                Duration.ofMillis(1500),
                                List.of(1, "two"),
                                Map.of("key", true)))
                .submitRaw()
                .toCompletableFuture()
                .join();

        assertEquals(
                List.of(
                        "{\"number\":9223372036854775807,\"missing\":null,"
                                + "\"time\":1.500000000,\"items\":[1,\"two\"],"
                                + "\"values\":{\"key\":true}}"),
                requests);
    }

    public record LiteField(MessageLite body) {}

    public record StringField(StringValue body) {}

    public record ObjectField(Object body) {}

    public record OptionalField(Optional<MessageLite> body) {}

    public record Plain(
            long number,
            String missing,
            Duration time,
            List<Object> items,
            Map<String, Object> values) {}
}
