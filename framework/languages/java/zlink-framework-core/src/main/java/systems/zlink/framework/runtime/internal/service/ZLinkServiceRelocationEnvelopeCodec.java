package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.UnsafeByteOperations;

import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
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
        private final ByteString bytes;
        private final ServiceWireV1.RelocationStreamRoot root;
        private final Envelope received;

        private StreamPayload(
                ByteString bytes, ServiceWireV1.RelocationStreamRoot root, Envelope received) {
            this.bytes = bytes;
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
            return bytes.size();
        }

        public byte[] bytes() {
            return bytes.toByteArray();
        }

        public Envelope envelope() {
            if (received == null)
                throw new IllegalStateException("Relocation stream has not been received");
            return received;
        }

        @Override
        public boolean equals(Object other) {
            return this == other || other instanceof StreamPayload that && bytes.equals(that.bytes);
        }

        @Override
        public int hashCode() {
            return bytes.hashCode();
        }
    }

    /** Projects each record as the generated stream validator finishes it. */
    public static final class StreamReader {
        private final StreamRecords records = new StreamRecords();
        private final List<Integer> chunkEnds = new ArrayList<>();
        private final RelocationStreamValidator validator;
        private ByteString completeRecords = ByteString.EMPTY;
        private ByteString incompleteRecord = ByteString.EMPTY;

        public StreamReader(long declaredBytes, long expectedCrc32c) {
            validator =
                    new RelocationStreamValidator(
                            declaredBytes, expectedCrc32c, CONTEXT, this::acceptRecord);
        }

        public int chunkCount() {
            return chunkEnds.size();
        }

        public boolean matchesChunk(int ordinal, byte[] chunk) {
            int start = ordinal == 0 ? 0 : chunkEnds.get(ordinal - 1);
            int end = chunkEnds.get(ordinal);
            return completeRecords
                    .concat(incompleteRecord)
                    .substring(start, end)
                    .equals(UnsafeByteOperations.unsafeWrap(chunk));
        }

        public void push(byte[] chunk) {
            incompleteRecord = incompleteRecord.concat(UnsafeByteOperations.unsafeWrap(chunk));
            check(validator.push(chunk, 0, chunk.length));
            int retainedBytes = Math.min(chunk.length, incompleteRecord.size());
            if (retainedBytes != 0) {
                incompleteRecord =
                        incompleteRecord
                                .substring(0, incompleteRecord.size() - retainedBytes)
                                .concat(
                                        ByteString.copyFrom(
                                                chunk,
                                                chunk.length - retainedBytes,
                                                retainedBytes));
            }
            chunkEnds.add(completeRecords.size() + incompleteRecord.size());
        }

        private void acceptRecord(
                ServiceWireV1.RelocationRecordHeader header,
                byte[] bytes,
                int offset,
                int length,
                ServiceWireV1.JoinRelocationSavedWorkPayload attachment) {
            // The validator already parsed the header. Read its wire length only to retain the
            // original framing and share each projected payload with the exact received stream.
            int headerEnd;
            var input = incompleteRecord.newCodedInput();
            try {
                int headerLength = input.readUInt32();
                headerEnd = input.getTotalBytesRead() + headerLength;
            } catch (IOException invalid) {
                throw new IllegalStateException(
                        "Validated relocation record framing is unreadable", invalid);
            }
            ByteString framing =
                    UnsafeByteOperations.unsafeWrap(
                            incompleteRecord.substring(0, headerEnd).toByteArray());
            ByteString payload = records.accept(header, bytes, offset, length, attachment);
            completeRecords = completeRecords.concat(framing).concat(payload);
            incompleteRecord = incompleteRecord.substring(headerEnd + length);
        }

        public StreamPayload finish() {
            check(validator.finish());
            return new StreamPayload(completeRecords, records.root, records.envelope());
        }
    }

    /** Writes each generated record in the source's relocation stream order. */
    public static final class Writer {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final ServiceWireV1.RelocationStreamRoot root;
        private final CodedOutputStream output = CodedOutputStream.newInstance(bytes);

        public Writer(
                ServiceWireV1.RelocationId relocation,
                ServiceWireV1.RelocationObjectIdentity object,
                long applicationVersion)
                throws IOException {
            root =
                    ServiceWireV1.RelocationStreamRoot.newBuilder()
                            .setRelocation(relocation)
                            .setObject(object)
                            .setApplicationVersion(applicationVersion)
                            .build();
            write(ServiceWireV1.RelocationRecordHeader.newBuilder().setRoot(root), null);
        }

        public void writeApplicationState(long participant, boolean hasState, byte[] payload)
                throws IOException {
            var header =
                    ServiceWireV1.RelocationParticipantApplicationState.newBuilder()
                            .setParticipantId(participant);
            if (hasState) {
                header.setApplicationState(
                        ServiceWireV1.RelocationApplicationState.getDefaultInstance());
            }
            write(
                    ServiceWireV1.RelocationRecordHeader.newBuilder().setApplicationState(header),
                    hasState ? payload : null);
        }

        public void writeJournal(long participant, long order, WireRecord frozenRecord)
                throws IOException {
            if (ZLinkServiceFrozenRecordCodec.isCanonical(frozenRecord)) {
                writeSavedWork(participant, order, frozenRecord);
            }
        }

        public void writeSavedWork(
                long participant, long order, ZLinkServiceFrozenRecordCodec.WireRecord record)
                throws IOException {
            write(
                    ServiceWireV1.RelocationRecordHeader.newBuilder()
                            .setSavedWork(
                                    ServiceWireV1.SavedWorkEntry.newBuilder()
                                            .setParticipantId(participant)
                                            .setOrder(order)
                                            .setRecord(record.header())),
                    record.payload());
        }

        public void writeSessionBinding(ServiceWireV1.RelocationSessionBinding binding)
                throws IOException {
            write(
                    ServiceWireV1.RelocationRecordHeader.newBuilder().setSessionBinding(binding),
                    null);
        }

        public void write(ServiceWireV1.RelocationRecordHeader.Builder builder, byte[] payload)
                throws IOException {
            int payloadLength = payload == null ? 0 : payload.length;
            var header = builder.setPayloadLength(payloadLength).build();
            check(ServiceWireValidator.validate(header, CONTEXT));
            if ((long) output.getTotalBytesWritten()
                                    + CodedOutputStream.computeMessageSizeNoTag(header)
                                    + payloadLength
                            > ServiceWireValidator.BOUNDS.relocationEnvelopeBytes
                    || header.getSerializedSize()
                            > ServiceWireValidator.BOUNDS.relocationRecordHeaderBytes) {
                throw invalid("stream bounds");
            }
            output.writeMessageNoTag(header);
            if (payloadLength != 0) output.writeRawBytes(payload);
        }

        public StreamPayload finishPayload() throws IOException {
            return new StreamPayload(UnsafeByteOperations.unsafeWrap(finish()), root, null);
        }

        public byte[] finish() throws IOException {
            output.flush();
            return bytes.toByteArray();
        }
    }

    private static void check(ServiceWireValidator.ValidationError error) {
        if (error != null) throw invalid(error.rule() + " " + error.field());
    }

    public static ObjectIdentity projectObject(ServiceWireV1.RelocationObjectIdentity value) {
        return switch (value.getSelectedCaseCase()) {
            case CASE_1 ->
                    new ObjectIdentity(
                            ZLinkPlacementObjectKind.ACTOR,
                            value.getCase1().getActorId(),
                            value.getCase1().getActorObjectGeneration(),
                            value.getCase1().getExpectedAuthorityOwnerGeneration(),
                            "");
            case CASE_2 ->
                    new ObjectIdentity(
                            ZLinkPlacementObjectKind.USER_SPOT,
                            value.getCase2().getSpotId(),
                            value.getCase2().getSpotObjectGeneration(),
                            value.getCase2().getExpectedAuthorityOwnerGeneration(),
                            "");
            case CASE_3 ->
                    new ObjectIdentity(
                            ZLinkPlacementObjectKind.INSTANCE_SPOT,
                            value.getCase3().getSpotId(),
                            value.getCase3().getObjectGeneration(),
                            0,
                            value.getCase3().getInstanceType());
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

        ByteString accept(
                ServiceWireV1.RelocationRecordHeader header,
                byte[] bytes,
                int offset,
                int length,
                ServiceWireV1.JoinRelocationSavedWorkPayload attachment) {
            switch (header.getRecordCase()) {
                case ROOT -> root = header.getRoot();
                case APPLICATION_STATE -> {
                    var state = header.getApplicationState();
                    var payload = ByteString.copyFrom(bytes, offset, length);
                    states.add(
                            new ApplicationState(
                                    state.getParticipantId(),
                                    state.hasApplicationState(),
                                    payload));
                    participants.add(state.getParticipantId());
                    return payload;
                }
                case SAVED_WORK -> {
                    var entry = header.getSavedWork();
                    if (!participants.contains(entry.getParticipantId()))
                        throw invalid("saved work participant");
                    if (attachment == null) {
                        var payload = Arrays.copyOfRange(bytes, offset, offset + length);
                        work.add(
                                new SavedWorkEntry(
                                        entry.getParticipantId(),
                                        entry.getOrder(),
                                        new WireRecord(entry.getRecord(), payload),
                                        null));
                        return UnsafeByteOperations.unsafeWrap(payload);
                    } else {
                        if (!root.getObject().hasCase1()) {
                            throw invalid("Actor Join saved work requires an Actor relocation");
                        }
                        var recovery =
                                ZLinkActorJoinRecoveryCodec.projectSavedWork(
                                        entry.getRecord(), attachment);
                        work.add(
                                new SavedWorkEntry(
                                        entry.getParticipantId(),
                                        entry.getOrder(),
                                        null,
                                        recovery));
                        return ByteString.copyFrom(bytes, offset, length);
                    }
                }
                case TIMER_REGISTRATION -> {
                    var timer = header.getTimerRegistration();
                    if (!participants.contains(timer.getParticipantId()))
                        throw invalid("timer participant");
                    timers.add(
                            new TimerRegistration(
                                    timer.getParticipantId(),
                                    timer.getName(),
                                    timer.getHandlerType(),
                                    timer.getPeriodMilliseconds(),
                                    timer.getOverrunPolicy(),
                                    timer.getMaxCatchUpTicks(),
                                    timer.getStopOnUnhandledException(),
                                    timer.getLastCompletedDeliveryIndex(),
                                    timer.getLastCompletedScheduledIndex(),
                                    timer.getNextScheduledAtUnixMilliseconds()));
                    registered.add(new TimerKey(timer.getParticipantId(), timer.getName()));
                }
                case PENDING_TIMER_TICK -> {
                    var tick = header.getPendingTimerTick();
                    if (!registered.contains(
                            new TimerKey(tick.getParticipantId(), tick.getTimerName()))) {
                        throw invalid("pending timer registration");
                    }
                    pending.add(
                            new PendingTimerTick(
                                    tick.getParticipantId(),
                                    tick.getOrder(),
                                    tick.getTimerName(),
                                    tick.getDeliveryIndex(),
                                    tick.getScheduledIndex(),
                                    tick.getScheduledAtUnixMilliseconds(),
                                    tick.getSkippedTicks()));
                }
                case SESSION_BINDING -> sessions.add(header.getSessionBinding());
                case RECORD_NOT_SET -> throw invalid("record is missing");
            }
            return ByteString.EMPTY;
        }

        Envelope envelope() {
            return new Envelope(
                    root.getRelocation().getHigh(),
                    root.getRelocation().getLow(),
                    projectObject(root.getObject()),
                    root.getApplicationVersion(),
                    states,
                    work,
                    timers,
                    pending,
                    sessions);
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
            List<ServiceWireV1.RelocationSessionBinding> sessionBindings) {
        public Envelope {
            applicationStates = List.copyOf(applicationStates);
            savedWork = List.copyOf(savedWork);
            timerRegistrations = List.copyOf(timerRegistrations);
            pendingTimerTicks = List.copyOf(pendingTimerTicks);
            sessionBindings = List.copyOf(sessionBindings);
        }

        public java.util.stream.Stream<SavedWorkEntry> journal() {
            return savedWork.stream().filter(entry -> entry.joinRecovery() == null);
        }
    }

    public record SavedWorkEntry(
            long participantId,
            long sequence,
            WireRecord frozenRecord,
            ZLinkActorJoinRecoveryCodec.Recovery joinRecovery) {}

    public record ObjectIdentity(
            ZLinkPlacementObjectKind objectKind,
            String objectId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            String stableType) {}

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
