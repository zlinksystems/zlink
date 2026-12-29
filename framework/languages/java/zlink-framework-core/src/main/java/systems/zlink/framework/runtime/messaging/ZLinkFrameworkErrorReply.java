package systems.zlink.framework.runtime.messaging;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Framework-generated error replies on the shared cross-language envelope wire: a kind-5 envelope
 * whose header carries the snake_case {@code errorCode}, the {@code errorMessage} and the reply
 * metadata object (including the {@code zlink.origin=framework} marker for framework-origin
 * errors). The legacy raw-parts representation {@code ["ZLinkFrameworkError", message, KIND,
 * metadata?]} is gone; encode and decode operate on the envelope only.
 */
public final class ZLinkFrameworkErrorReply {
    private static final String GENERIC_REMOTE_ERROR = "The request failed.";
    private static final String PACKET_NAME = "ZLinkFrameworkError";
    private static final byte[] NULL_JSON_BODY = "null".getBytes(StandardCharsets.UTF_8);

    private ZLinkFrameworkErrorReply() {}

    /** Returns the message that may be included in a remote error response. */
    public static String remoteErrorMessage(Throwable failure) {
        Throwable error = unwrap(failure);
        if (!(error instanceof ZLinkFrameworkException frameworkError)) {
            if (error instanceof ZLinkJsonDiagnostic diagnostic) {
                return diagnostic.getMessage();
            }
            return GENERIC_REMOTE_ERROR;
        }
        int causeCode = ZLinkRequestFailureMapping.causeCode(frameworkError);
        if (frameworkError.getCause() != null
                && !(frameworkError.getCause() instanceof ZLinkFrameworkException)
                && (causeCode == FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE
                        || causeCode == FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE)) {
            return GENERIC_REMOTE_ERROR;
        }
        String message = frameworkError.getMessage();
        return message == null ? "" : message;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    public static List<Message> create(String message) {
        return create(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, message);
    }

    public static List<Message> create(ZLinkFrameworkErrorKind kind, String message) {
        return create(kind, message, Map.of());
    }

    /** Error envelope without a request context (no correlation echo). */
    public static List<Message> create(
            ZLinkFrameworkErrorKind kind, String message, Map<String, String> metadata) {
        return create(null, kind, message, metadata);
    }

    /**
     * Error envelope echoing the request header's channel/message names and correlation id, per the
     * C++ reply writer ({@code channel_reply_writer.cpp} {@code create_error_header}).
     */
    public static List<Message> create(
            ZLinkChannelEnvelope.Header request,
            ZLinkFrameworkErrorKind kind,
            String message,
            Map<String, String> metadata) {
        return ZLinkChannelEnvelope.encode(
                ZLinkChannelEnvelope.error(request, kind, message, metadata),
                Message.from(NULL_JSON_BODY));
    }

    /**
     * The failure an error reply carries, decoded from one header read; {@code null} when the parts
     * are not an error envelope.
     */
    public static ZLinkFrameworkException failure(List<Message> parts) {
        return failure(ZLinkChannelEnvelope.tryDecodeHeader(parts, false));
    }

    /** The failure an already decoded reply header carries; {@code null} unless it is an error. */
    public static ZLinkFrameworkException failure(ZLinkChannelEnvelope.Header header) {
        if (header == null || !header.isError()) {
            return null;
        }
        return new ZLinkFrameworkException(
                ZLinkChannelEnvelope.errorKindFromCode(header.errorCode()),
                header.errorMessage() == null ? "" : header.errorMessage(),
                null,
                header.metadata());
    }

    public static boolean isReply(List<Message> parts) {
        ZLinkChannelEnvelope.Header header = ZLinkChannelEnvelope.tryDecodeHeader(parts, false);
        return header != null && header.isError();
    }

    /**
     * Legacy stray-error marker name. Envelope error replies are detected via the header kind; this
     * remains only for callers that inspect a raw first-frame packet name.
     */
    public static boolean isPacketName(String packetName) {
        return PACKET_NAME.equals(packetName);
    }

    public static String message(List<Message> parts) {
        ZLinkChannelEnvelope.Header header = requireErrorHeader(parts);
        return header.errorMessage() == null ? "" : header.errorMessage();
    }

    public static ZLinkFrameworkErrorKind kind(List<Message> parts) {
        ZLinkChannelEnvelope.Header header = requireErrorHeader(parts);
        return ZLinkChannelEnvelope.errorKindFromCode(header.errorCode());
    }

    /**
     * Reply metadata from the envelope header. A reply without metadata — or parts that are not an
     * error envelope at all — yields an empty map, so a missing or malformed marker never turns
     * into a framework-origin claim.
     */
    public static Map<String, String> metadata(List<Message> parts) {
        ZLinkChannelEnvelope.Header header = ZLinkChannelEnvelope.tryDecodeHeader(parts, false);
        return header == null || !header.isError() ? Map.of() : header.metadata();
    }

    private static ZLinkChannelEnvelope.Header requireErrorHeader(List<Message> parts) {
        ZLinkChannelEnvelope.Header header = ZLinkChannelEnvelope.tryDecodeHeader(parts, false);
        if (header == null || !header.isError()) {
            throw new IllegalArgumentException("parts do not contain a framework error reply");
        }
        return header;
    }
}
