package systems.zlink.framework.runtime.internal.service;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

/** Maps the generated relocation logical stream to the runtime relocation model. */
public final class ZLinkServiceRelocationEnvelopeCodec {
    private static final ServiceWireValidator.ValidatorContext CONTEXT =
            ServiceWireValidator.ValidatorContext.EMPTY;

    private ZLinkServiceRelocationEnvelopeCodec() {}

    /** Canonical wire bytes and the typed root from the writer or stream reader. */
    public static final class StreamPayload {
        private final List<ByteString> chunks;
        private final int size;
        private final ServiceWireV1.RelocationStreamRoot root;
        private final Envelope received;

        private StreamPayload(
                List<ByteString> chunks, int size, ServiceWireV1.RelocationStreamRoot root, Envelope received) {
            this.chunks = chunks;
            this.size = size;
            this.root = root;
            this.received = received;
        }

        public long applicationVersion() {
            return root.getApplicationVersion();
        }

        public ObjectIdentity object() {
            return projectObject(root.getObject());
        }

        public int size() {
            return size;
        }

        public byte[] bytes() {
            return ByteString.copyFrom(chunks).toByteArray();
        }

        public Envelope envelope() {
            if (received == null) throw new IllegalStateException("Relocation stream has not been received");
            return received;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof StreamPayload that
                    && size == that.size
                    && (chunks.equals(that.chunks)
                            || ByteString.copyFrom(chunks).equals(ByteString.copyFrom(that.chunks)));
        }

        @Override
        public int hashCode() {
            return ByteString.copyFrom(chunks).hashCode();
        }
    }

    /** Projects each record as the generated stream validator finishes it. */
    public static final class StreamReader {
        private final StreamRecords records = new StreamRecords();
        private final List<ByteString> chunks = new ArrayList<>();
        private final long declaredBytes;
        private final RelocationStreamValidator validator;

        public StreamReader(long declaredBytes, long expectedCrc32c) {
            this.declaredBytes = declaredBytes;
            validator = new RelocationStreamValidator(
                    declaredBytes, expectedCrc32c, CONTEXT, records::accept);
        }

        public int chunkCount() {
            return chunks.size();
        }

        public boolean matchesChunk(int ordinal, byte[] chunk) {
            return chunks.get(ordinal).asReadOnlyByteBuffer().equals(ByteBuffer.wrap(chunk));
        }

        public void push(byte[] chunk) {
            check(validator.push(chunk, 0, chunk.length));
            chunks.add(ByteString.copyFrom(chunk));
        }

        public StreamPayload finish() {
            check(validator.finish());
            var verifiedChunks = List.copyOf(chunks);
            return new StreamPayload(
                    verifiedChunks, (int) declaredBytes, records.root, records.envelope(verifiedChunks));
        }
    }

    /** Writes each generated record in the source's relocation stream order. */
    public static final class Writer {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final ServiceWireV1.RelocationStreamRoot root;
        private final CodedOutputStream output = CodedOutputStream.newInstance(bytes);

        public Writer(ServiceWireV1.RelocationId relocation,
                ServiceWireV1.RelocationObjectIdentity object, long applicationVersion) throws IOException {
            root = ServiceWireV1.RelocationStreamRoot.newBuilder()
                    .setRelocation(relocation).setObject(object)
                    .setApplicationVersion(applicationVersion).build();
            write(ServiceWireV1.RelocationRecordHeader.newBuilder().setRoot(root), null);
        }

        public void writeApplicationState(long participant, boolean hasState, byte[] payload)
                throws IOException {
            var header = ServiceWireV1.RelocationParticipantApplicationState.newBuilder()
                    .setParticipantId(participant);
            if (hasState) {
                header.setApplicationState(ServiceWireV1.RelocationApplicationState.getDefaultInstance());
            }
            write(ServiceWireV1.RelocationRecordHeader.newBuilder().setApplicationState(header),
                    hasState ? payload : null);
        }

        public void writeJournal(long participant, long order, WireRecord frozenRecord) throws IOException {
            if (ZLinkServiceFrozenRecordCodec.isCanonical(frozenRecord)) {
                writeSavedWork(participant, order, frozenRecord);
            }
        }

        public void writeSavedWork(long participant, long order, ZLinkServiceFrozenRecordCodec.WireRecord record)
                throws IOException {
            write(ServiceWireV1.RelocationRecordHeader.newBuilder()
                    .setSavedWork(ServiceWireV1.SavedWorkEntry.newBuilder()
                            .setParticipantId(participant).setOrder(order).setRecord(record.header())), record.payload());
        }

        public void writeSessionBinding(ServiceWireV1.RelocationSessionBinding binding) throws IOException {
            write(ServiceWireV1.RelocationRecordHeader.newBuilder().setSessionBinding(binding), null);
        }

        public void write(ServiceWireV1.RelocationRecordHeader.Builder builder, byte[] payload) throws IOException {
            int payloadLength = payload == null ? 0 : payload.length;
            var header = builder.setPayloadLength(payloadLength).build();
            check(ServiceWireValidator.validate(header, CONTEXT));
            if ((long) output.getTotalBytesWritten()
                    + CodedOutputStream.computeUInt32SizeNoTag(header.getSerializedSize())
                    + header.getSerializedSize() + payloadLength > ServiceWireValidator.BOUNDS.relocationEnvelopeBytes
                    || header.getSerializedSize() > ServiceWireValidator.BOUNDS.relocationRecordHeaderBytes) {
                throw invalid("stream bounds");
            }
            output.writeMessageNoTag(header);
            if (payloadLength != 0) output.writeRawBytes(payload);
        }

        public StreamPayload finishPayload() throws IOException {
            byte[] encoded = finish();
            return new StreamPayload(List.of(ByteString.copyFrom(encoded)), encoded.length, root, null);
        }

        public byte[] finish() throws IOException {
            output.flush();
            return bytes.toByteArray();
        }
    }

    private static void check(ServiceWireValidator.ValidationError error) {
        if (error != null) throw invalid(error.rule() + " " + error.field());
    }

    private static ObjectIdentity projectObject(ServiceWireV1.RelocationObjectIdentity value) {
        var selected = value.getSelectedCaseCase();
        return switch (selected) {
            case CASE_1 -> new ObjectIdentity(selected.getNumber(), value.getCase1().getActorId(),
                    value.getCase1().getActorObjectGeneration(), value.getCase1().getExpectedAuthorityOwnerGeneration());
            case CASE_2 -> new ObjectIdentity(selected.getNumber(), value.getCase2().getSpotId(),
                    value.getCase2().getSpotObjectGeneration(), value.getCase2().getExpectedAuthorityOwnerGeneration());
            case CASE_3 -> new ObjectIdentity(selected.getNumber(), value.getCase3().getSpotId(),
                    value.getCase3().getObjectGeneration(), 0, value.getCase3().getInstanceType());
            default -> throw invalid("object identity");
        };
    }

    private record TimerKey(long participantId, String name) {}

    private static final class StreamRecords {
        private ServiceWireV1.RelocationStreamRoot root;
        private final List<ApplicationState> states = new ArrayList<>();
        private final List<SavedWorkEntry> work = new ArrayList<>();
        private final List<TimerRegistration> timers = new ArrayList<>();
        private final List<PendingTimerTick> pending = new ArrayList<>();
        private final List<ServiceWireV1.RelocationSessionBinding> sessions = new ArrayList<>();
        private final HashSet<Long> participants = new HashSet<>();
        private final HashSet<TimerKey> registered = new HashSet<>();

        void accept(ServiceWireV1.RelocationRecordHeader header, byte[] bytes, int offset, int length,
                ServiceWireV1.JoinRelocationSavedWorkPayload attachment) {
            switch (header.getRecordCase()) {
                case ROOT -> root = header.getRoot();
                case APPLICATION_STATE -> {
                    var state = header.getApplicationState();
                    states.add(new ApplicationState(state.getParticipantId(), state.hasApplicationState(),
                            ByteString.copyFrom(bytes, offset, length)));
                    participants.add(state.getParticipantId());
                }
                case SAVED_WORK -> {
                    var entry = header.getSavedWork();
                    if (!participants.contains(entry.getParticipantId())) throw invalid("saved work participant");
                    if (attachment == null) {
                        var payload = Arrays.copyOfRange(bytes, offset, offset + length);
                        work.add(new SavedWorkEntry(entry.getParticipantId(), entry.getOrder(),
                                new WireRecord(entry.getRecord(), payload), null));
                    } else {
                        if (!root.getObject().hasCase1()) {
                            throw invalid("Actor Join saved work requires an Actor relocation");
                        }
                        var recovery = ZLinkActorJoinRecoveryCodec.projectSavedWork(entry.getRecord(), attachment);
                        work.add(new SavedWorkEntry(entry.getParticipantId(), entry.getOrder(), null, recovery));
                    }
                }
                case TIMER_REGISTRATION -> {
                    var timer = header.getTimerRegistration();
                    if (!participants.contains(timer.getParticipantId())) throw invalid("timer participant");
                    timers.add(new TimerRegistration(timer.getParticipantId(), timer.getName(), timer.getHandlerType(),
                            timer.getPeriodMilliseconds(), timer.getOverrunPolicy(), timer.getMaxCatchUpTicks(),
                            timer.getStopOnUnhandledException(), timer.getLastCompletedDeliveryIndex(),
                            timer.getLastCompletedScheduledIndex(), timer.getNextScheduledAtUnixMilliseconds()));
                    registered.add(new TimerKey(timer.getParticipantId(), timer.getName()));
                }
                case PENDING_TIMER_TICK -> {
                    var tick = header.getPendingTimerTick();
                    if (!registered.contains(new TimerKey(tick.getParticipantId(), tick.getTimerName()))) {
                        throw invalid("pending timer registration");
                    }
                    pending.add(new PendingTimerTick(tick.getParticipantId(), tick.getOrder(), tick.getTimerName(),
                            tick.getDeliveryIndex(), tick.getScheduledIndex(),
                            tick.getScheduledAtUnixMilliseconds(), tick.getSkippedTicks()));
                }
                case SESSION_BINDING -> sessions.add(header.getSessionBinding());
                case RECORD_NOT_SET -> throw invalid("record is missing");
            }
        }

        Envelope envelope(List<ByteString> encoded) {
            return new Envelope(root.getRelocation().getHigh(), root.getRelocation().getLow(),
                    projectObject(root.getObject()), root.getApplicationVersion(), states, work, timers, pending,
                    sessions, encoded);
        }
    }

    public record Envelope(
            long relocationHigh,
            long relocationLow,
            ObjectIdentity object,
            long applicationVersion,
            List<ApplicationState> applicationStates,
            List<SavedWorkEntry> savedWork,
            List<TimerRegistration> timerRegistrations,
            List<PendingTimerTick> pendingTimerTicks,
            List<ServiceWireV1.RelocationSessionBinding> sessionBindings,
            List<ByteString> canonicalChunks) {
        public Envelope {
            applicationStates = List.copyOf(applicationStates);
            savedWork = List.copyOf(savedWork);
            timerRegistrations = List.copyOf(timerRegistrations);
            pendingTimerTicks = List.copyOf(pendingTimerTicks);
            sessionBindings = List.copyOf(sessionBindings);
            canonicalChunks = List.copyOf(canonicalChunks);
        }

        public java.util.stream.Stream<SavedWorkEntry> journal() {
            return savedWork.stream().filter(entry -> entry.joinRecovery() == null);
        }

        public byte[] canonicalBytes() {
            return ByteString.copyFrom(canonicalChunks).toByteArray();
        }
    }

    public record SavedWorkEntry(long participantId, long sequence, WireRecord frozenRecord,
            ZLinkActorJoinRecoveryCodec.Recovery joinRecovery) {}

    public record ObjectIdentity(
            int kind,
            String objectId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            String stableType) {
        public ObjectIdentity(
                int kind,
                String objectId,
                long objectGeneration,
                long expectedAuthorityOwnerGeneration) {
            this(kind, objectId, objectGeneration, expectedAuthorityOwnerGeneration, "");
        }
    }

    public record ApplicationState(long participantId, boolean hasState, ByteString state) {
        public byte[] payload() {
            return state.toByteArray();
        }
    }

    public record TimerRegistration(
            long participantId,
            String name,
            String handlerType,
            long periodMilliseconds,
            ServiceWireV1.TimerOverrunPolicyKind overrunPolicy,
            long maxCatchUpTicks,
            boolean stopOnUnhandledException,
            long lastCompletedDeliveryIndex,
            long lastCompletedScheduledIndex,
            long nextScheduledAtUnixMilliseconds) {}

    public record PendingTimerTick(
            long participantId,
            long sequence,
            String timerName,
            long deliveryIndex,
            long scheduledIndex,
            long scheduledAtUnixMilliseconds,
            long skippedTicks) {}

    private static IllegalArgumentException invalid(String label) {
        return new IllegalArgumentException("Invalid canonical relocation " + label);
    }
}
