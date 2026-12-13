package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkActorHandoffPacket implements AutoCloseable {
    private static final long RETAINED_PACKET_OVERHEAD_BYTES = 128L;
    private final long arrivalIndex;
    private final ZLinkStreamHeader header;
    private final Message payload;
    private final ZLinkActorReplyRoute replyRoute;
    private final WireRecord acceptedJournalRecord;
    private final CompletableFuture<Optional<Message>> reply = new CompletableFuture<>();

    ZLinkActorHandoffPacket(
            long arrivalIndex,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute,
            WireRecord acceptedJournalRecord) {
        this.arrivalIndex = arrivalIndex;
        this.header = header;
        this.acceptedJournalRecord =
                Objects.requireNonNull(acceptedJournalRecord, "acceptedJournalRecord");
        this.payload = Message.from(payload);
        this.replyRoute = replyRoute;
    }

    long arrivalIndex() {
        return arrivalIndex;
    }

    ZLinkStreamHeader header() {
        return header;
    }

    Message payload() {
        return payload;
    }

    ZLinkActorReplyRoute replyRoute() {
        return replyRoute;
    }

    WireRecord acceptedJournalRecord() {
        byte[] raw = acceptedJournalRecord.payload();
        return new WireRecord(
                acceptedJournalRecord.header(),
                raw == null ? null : raw.clone(),
                acceptedJournalRecord.receivedHeader());
    }

    long retainedBytes() {
        return payload.size() + acceptedJournalRecord.size() + RETAINED_PACKET_OVERHEAD_BYTES;
    }

    CompletionStage<Optional<Message>> reply() {
        return reply;
    }

    void complete(Optional<Message> response) {
        reply.complete(response);
    }

    boolean fail(Throwable error) {
        return reply.completeExceptionally(error);
    }

    @Override
    public void close() {
        payload.close();
    }
}
