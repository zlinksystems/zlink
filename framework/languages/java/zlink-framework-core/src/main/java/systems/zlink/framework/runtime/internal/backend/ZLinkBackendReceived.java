package systems.zlink.framework.runtime.internal.backend;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class ZLinkBackendReceived implements AutoCloseable {
    private final Instant receivedAt;
    private final ZLinkBackendRequestResult result;
    private final int failureCode;
    private final Optional<RoutingId> routingId;
    private final Optional<String> spotId;
    private final Optional<Long> requestSeq;
    private final MetadataFrame applicationMetadata;
    private volatile Supplier<WireRecord> acceptedJournalRecordSupplier;
    private final int acceptedJournalRecordSizeHint;
    private volatile WireRecord acceptedJournalRecord;
    private final List<Message> parts;
    private final Consumer<List<Message>> reply;
    private final Runnable closeAction;
    private final String contentType;
    private systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                    .InstanceSpotMessage
            activationMessage;

    public void retainActivationMessage(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceSpotMessage
                    message) {
        if (activationMessage != null)
            throw new IllegalStateException("activation message is already retained");
        activationMessage = Objects.requireNonNull(message, "message");
    }

    public Optional<
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceSpotMessage>
            activationMessage() {
        return Optional.ofNullable(activationMessage);
    }

    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction,
            String contentType) {
        this(
                result,
                routingId,
                spotId,
                requestSeq,
                applicationMetadata,
                acceptedJournalRecord,
                parts,
                reply,
                closeAction,
                contentType,
                Clock.systemUTC());
    }

    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction,
            String contentType,
            Clock clock) {
        this(
                result,
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                routingId,
                spotId,
                requestSeq,
                applicationMetadata,
                null,
                acceptedJournalRecord == null ? 0 : acceptedJournalRecord.size(),
                parts,
                reply,
                closeAction,
                contentType,
                Objects.requireNonNull(clock, "clock").instant());
        this.acceptedJournalRecord = acceptedJournalRecord;
    }

    protected ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            int failureCode,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            Supplier<WireRecord> acceptedJournalRecordSupplier,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction,
            String contentType,
            Instant receivedAt) {
        this.receivedAt = Objects.requireNonNull(receivedAt, "receivedAt");
        this.result = result == null ? ZLinkBackendRequestResult.OK : result;
        this.failureCode = Math.max(FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, failureCode);
        this.routingId = routingId == null ? Optional.empty() : routingId;
        this.spotId = spotId == null ? Optional.empty() : spotId;
        this.requestSeq = requestSeq == null ? Optional.empty() : requestSeq;
        this.applicationMetadata =
                Objects.requireNonNull(applicationMetadata, "applicationMetadata");
        this.acceptedJournalRecordSupplier = acceptedJournalRecordSupplier;
        this.acceptedJournalRecordSizeHint = Math.max(0, acceptedJournalRecordSizeHint);
        this.parts = Objects.requireNonNull(parts, "parts");
        this.reply = reply;
        this.closeAction = closeAction == null ? () -> {} : closeAction;
        this.contentType = contentType;
    }

    public static ZLinkBackendReceived lazyJournal(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction,
            String contentType) {
        return new ZLinkBackendReceived(
                result,
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                routingId,
                spotId,
                requestSeq,
                applicationMetadata,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                parts,
                reply,
                closeAction,
                contentType,
                Clock.systemUTC().instant());
    }

    public ZLinkServiceRequestProgress requestProgress() {
        return ZLinkServiceRequestProgress.NONE;
    }

    public ZLinkBackendRequestResult result() {
        return result;
    }

    public Instant receivedAt() {
        return receivedAt;
    }

    /** The fine framework failure code from the reply header (0 if absent). */
    public int failureCode() {
        return failureCode;
    }

    public Optional<RoutingId> routingId() {
        return routingId;
    }

    public Optional<String> spotId() {
        return spotId;
    }

    public Optional<Long> requestSeq() {
        return requestSeq;
    }

    public boolean isRequest() {
        return requestSeq.isPresent() || reply != null;
    }

    public boolean hasDirectReplyPath() {
        return reply != null;
    }

    public List<Message> parts() {
        return parts;
    }

    public Consumer<List<Message>> reply() {
        return reply;
    }

    public Runnable closeAction() {
        return closeAction;
    }

    public String contentType() {
        return contentType;
    }

    public int applicationMetadataSize() {
        return applicationMetadata.getSerializedSize();
    }

    public int acceptedJournalRecordSize() {
        if (acceptedJournalRecordSupplier != null) return acceptedJournalRecordSizeHint;
        var materialized = acceptedJournalRecord;
        return materialized == null ? 0 : materialized.size();
    }

    /** Backward-compatible constructor without an inbound content type. */
    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction) {
        this(
                result,
                routingId,
                spotId,
                requestSeq,
                applicationMetadata,
                acceptedJournalRecord,
                parts,
                reply,
                closeAction,
                null);
    }

    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            MetadataFrame applicationMetadata,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction) {
        this(
                result,
                routingId,
                spotId,
                requestSeq,
                applicationMetadata,
                null,
                parts,
                reply,
                closeAction,
                null);
    }

    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction) {
        this(
                result,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                parts,
                reply,
                closeAction,
                null);
    }

    public ZLinkBackendReceived(
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts) {
        this(
                ZLinkBackendRequestResult.OK,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                parts,
                null,
                () -> {},
                null);
    }

    public ZLinkBackendReceived(
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        this(
                ZLinkBackendRequestResult.OK,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                parts,
                reply,
                () -> {},
                null);
    }

    public ZLinkBackendReceived(
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Runnable closeAction) {
        this(
                ZLinkBackendRequestResult.OK,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                parts,
                reply,
                closeAction,
                null);
    }

    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts) {
        this(
                result,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                parts,
                null,
                () -> {},
                null);
    }

    /** Completion-site constructor that carries the reply's fine failure code. */
    public ZLinkBackendReceived(
            ZLinkBackendRequestResult result,
            int failureCode,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSeq,
            List<Message> parts) {
        this(
                result,
                failureCode,
                routingId,
                spotId,
                requestSeq,
                MetadataFrame.getDefaultInstance(),
                null,
                0,
                parts,
                null,
                () -> {},
                null,
                Clock.systemUTC().instant());
    }

    public MetadataFrame applicationMetadata() {
        return applicationMetadata;
    }

    public WireRecord acceptedJournalRecord() {
        if (acceptedJournalRecordSupplier == null) return acceptedJournalRecord;
        synchronized (this) {
            var supplier = acceptedJournalRecordSupplier;
            if (supplier != null) {
                acceptedJournalRecord = supplier.get();
                acceptedJournalRecordSupplier = null;
            }
            return acceptedJournalRecord;
        }
    }

    /** Transfers ownership of the reply frames to the reply callback. */
    public void reply(List<Message> replyParts) {
        if (reply == null) {
            throw new IllegalStateException("received message has no reply path");
        }
        reply.accept(replyParts);
    }

    /** Releases the retained transport parts without releasing the dispatch lease. */
    public void closeParts() {
        systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView.closeAll(
                parts);
    }

    public static ZLinkBackendReceived fromReceived(Received received) {
        boolean hasReplyToken = received.replyToken().isPresent();
        return new ZLinkBackendReceived(
                received.getRoutingId(),
                Optional.empty(),
                Optional.empty(),
                systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView
                        .received(received),
                hasReplyToken ? replyParts -> submitReply(received, replyParts) : null,
                () -> {});
    }

    private static void submitReply(Received received, List<Message> parts) {
        var submit = received.reply().message(parts.get(0));
        for (int i = 1; i < parts.size(); i++) {
            submit.message(parts.get(i));
        }
        submit.submit();
    }

    @Override
    public void close() {
        try {
            closeParts();
        } finally {
            closeAction.run();
        }
    }
}
