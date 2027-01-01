package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

public final class ZLinkBackendActorReceived implements AutoCloseable {
    private final Instant receivedAt;
    private long receivedNanos;
    private Long wireDeadlineUnixMs;
    private Instant localRequestDeadline;

    /**
     * Re-routes one arrival that reached the owner Spot after its relocation cut finished. The mesh
     * node owns the relocation forward table, so the Spot runtime hands the surviving
     * header/payload copies back through this hook instead of dropping the turn (spec
     * server/03-spot-actor/08-routing.ko.md:222,240).
     */
    @FunctionalInterface
    public interface RelocationRedirect {
        /** Returns whether the arrival was accepted by the forward route. */
        boolean redirect(Message headerFrame, Message payloadFrame);
    }

    private final ZLinkBackendActorRef actor;
    private final RoutingId sourceNodeRid;
    private final RoutingId sourceSessionRid;
    private final Optional<Long> requestSeq;
    private final long requestId;
    private final int flags;
    private final Message message;
    private final boolean hasMore;
    private volatile Supplier<WireRecord> acceptedJournalRecordSupplier;
    private final boolean acceptedJournalRecordAvailable;
    private volatile WireRecord acceptedJournalRecord;
    private final String contentType;
    private final Runnable terminalRelease;
    private final RelocationRedirect relocationRedirect;
    private ZLinkBackendActorReceived redirectOwner = this;
    private boolean redirectAttempted;
    private final AtomicBoolean closed = new AtomicBoolean();

    public ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            WireRecord acceptedJournalRecord,
            String contentType) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecord,
                contentType,
                Clock.systemUTC());
    }

    public ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            WireRecord acceptedJournalRecord,
            String contentType,
            Clock clock) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                null,
                acceptedJournalRecord != null,
                contentType,
                () -> {},
                null,
                Objects.requireNonNull(clock, "clock").instant());
        this.acceptedJournalRecord = acceptedJournalRecord;
    }

    private ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            Supplier<WireRecord> acceptedJournalRecordSupplier,
            boolean acceptedJournalRecordAvailable,
            String contentType,
            Runnable terminalRelease) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecordSupplier,
                acceptedJournalRecordAvailable,
                contentType,
                terminalRelease,
                null,
                Clock.systemUTC().instant());
    }

    private ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            Supplier<WireRecord> acceptedJournalRecordSupplier,
            boolean acceptedJournalRecordAvailable,
            String contentType,
            Runnable terminalRelease,
            RelocationRedirect relocationRedirect,
            Instant receivedAt) {
        this.receivedAt = Objects.requireNonNull(receivedAt, "receivedAt");
        this.actor = Objects.requireNonNull(actor, "actor");
        this.sourceNodeRid = Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
        this.sourceSessionRid = sourceSessionRid;
        this.requestSeq = requestSeq == null ? Optional.empty() : requestSeq;
        this.requestId = requestId;
        this.flags = flags;
        this.message = Objects.requireNonNull(message, "message");
        this.hasMore = hasMore;
        this.acceptedJournalRecordSupplier = acceptedJournalRecordSupplier;
        this.acceptedJournalRecordAvailable = acceptedJournalRecordAvailable;
        this.contentType = contentType;
        this.terminalRelease = Objects.requireNonNull(terminalRelease, "terminal release");
        this.relocationRedirect = relocationRedirect;
    }

    public static ZLinkBackendActorReceived lazyJournal(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            Supplier<WireRecord> acceptedJournalRecord,
            String contentType) {
        return new ZLinkBackendActorReceived(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecord,
                true,
                contentType,
                () -> {});
    }

    public static ZLinkBackendActorReceived lazyJournal(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            Supplier<WireRecord> acceptedJournalRecord,
            String contentType,
            Runnable terminalRelease) {
        return new ZLinkBackendActorReceived(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecord,
                true,
                contentType,
                terminalRelease);
    }

    public static ZLinkBackendActorReceived lazyJournal(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            Supplier<WireRecord> acceptedJournalRecord,
            String contentType,
            Runnable terminalRelease,
            RelocationRedirect relocationRedirect) {
        return new ZLinkBackendActorReceived(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecord,
                true,
                contentType,
                terminalRelease,
                relocationRedirect,
                Clock.systemUTC().instant());
    }

    public ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            WireRecord acceptedJournalRecord,
            String contentType,
            Runnable terminalRelease) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                null,
                acceptedJournalRecord != null,
                contentType,
                terminalRelease);
        this.acceptedJournalRecord = acceptedJournalRecord;
    }

    public ZLinkBackendActorRef actor() {
        return actor;
    }

    public RoutingId sourceNodeRid() {
        return sourceNodeRid;
    }

    public RoutingId sourceSessionRid() {
        return sourceSessionRid;
    }

    public Optional<Long> requestSeq() {
        return requestSeq;
    }

    public long requestId() {
        return requestId;
    }

    public int flags() {
        return flags;
    }

    public Message message() {
        return message;
    }

    public boolean hasMore() {
        return hasMore;
    }

    public boolean hasAcceptedJournalRecord() {
        return acceptedJournalRecordAvailable;
    }

    public String contentType() {
        return contentType;
    }

    public void attachWireRequestDeadline(long unixMs) {
        receivedNanos = System.nanoTime();
        wireDeadlineUnixMs = unixMs;
    }

    public long receivedNanos() {
        return receivedNanos;
    }

    public Long wireDeadlineUnixMs() {
        return wireDeadlineUnixMs;
    }

    public void attachLocalRequestDeadline(Instant deadline) {
        localRequestDeadline = deadline;
    }

    public Instant localRequestDeadline() {
        return localRequestDeadline;
    }

    public Instant receivedAt() {
        return receivedAt;
    }

    public ZLinkBackendActorReceived copy() {
        var copy =
                new ZLinkBackendActorReceived(
                        actor,
                        sourceNodeRid,
                        sourceSessionRid,
                        requestSeq,
                        requestId,
                        flags,
                        Message.from(message),
                        hasMore,
                        acceptedJournalRecordAvailable ? this::acceptedJournalRecord : null,
                        acceptedJournalRecordAvailable,
                        contentType,
                        () -> {},
                        relocationRedirect,
                        receivedAt);
        copy.receivedNanos = receivedNanos;
        copy.wireDeadlineUnixMs = wireDeadlineUnixMs;
        copy.localRequestDeadline = localRequestDeadline;
        if (relocationRedirect != null) copy.redirectOwner = redirectOwner;
        return copy;
    }

    /** All copies share one attempt, including a refusal. Never call the relay under the lock. */
    public boolean tryRedirect(Message payload) {
        if (relocationRedirect == null) return false;
        synchronized (redirectOwner) {
            if (redirectOwner.redirectAttempted) return false;
            redirectOwner.redirectAttempted = true;
        }
        return relocationRedirect.redirect(message, payload);
    }

    /** Post-cut re-route hook installed by the mesh ingress, or {@code null}. */
    public RelocationRedirect relocationRedirect() {
        return relocationRedirect;
    }

    /** Backward-compatible constructor without an inbound content type. */
    public ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore,
            WireRecord acceptedJournalRecord) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                acceptedJournalRecord,
                null);
    }

    public ZLinkBackendActorReceived(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Optional<Long> requestSeq,
            long requestId,
            int flags,
            Message message,
            boolean hasMore) {
        this(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                requestSeq,
                requestId,
                flags,
                message,
                hasMore,
                null,
                null);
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

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            message.close();
        } finally {
            terminalRelease.run();
        }
    }
}
