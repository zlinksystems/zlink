package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;

/** Maps the generated relocation logical stream to the runtime relocation model. */
public final class ZLinkServiceRelocationEnvelopeCodec {
    private static final ServiceWireValidator.ValidatorContext CONTEXT =
            ServiceWireValidator.ValidatorContext.EMPTY;

    private ZLinkServiceRelocationEnvelopeCodec() {}

    public static Envelope decode(byte[] encoded) {
        Objects.requireNonNull(encoded, "encoded");
        var records = new StreamRecords();
        var checksum = new CRC32C();
        checksum.update(encoded);
        var decoder = new RelocationStreamValidator(encoded.length, checksum.getValue(), CONTEXT, records::accept);
        check(decoder.push(encoded, 0, encoded.length));
        check(decoder.finish());
        return records.envelope(encoded);
    }

    public static byte[] encode(ServiceWirePilotCodec.RelocationEnvelopeV1 envelope) throws IOException {
        return encode(envelope, 0, 0, null);
    }

    public static byte[] encode(ServiceWirePilotCodec.RelocationEnvelopeV1 envelope,
            long joinParticipant, long joinOrder, ZLinkServiceFrozenRecordCodec.WireRecord join) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(bytes);
        write(output, ServiceWireV1.RelocationRecordHeader.newBuilder()
                .setRoot(ServiceWireV1.RelocationStreamRoot.newBuilder()
                        .setRelocation(ServiceWireV1.RelocationId.newBuilder()
                                .setHigh(envelope.relocationHigh()).setLow(envelope.relocationLow()))
                        .setObject(generatedObject(envelope.object()))
                        .setApplicationVersion(envelope.applicationVersion())), null);
        for (var state : envelope.applicationStates()) {
            var header = ServiceWireV1.RelocationParticipantApplicationState.newBuilder()
                    .setParticipantId(state.participantId());
            if (state.hasState()) {
                header.setApplicationState(ServiceWireV1.RelocationApplicationState.getDefaultInstance());
            }
            write(output, ServiceWireV1.RelocationRecordHeader.newBuilder().setApplicationState(header),
                    state.hasState() ? state.payload() : null);
        }
        for (var entry : envelope.savedWork()) {
            writeSavedWork(output, entry.participantId(), entry.order(),
                    ZLinkServiceFrozenRecordCodec.toWire(entry.frozenRecord()));
        }
        if (join != null) writeSavedWork(output, joinParticipant, joinOrder, join);
        for (var timer : envelope.timerRegistrations()) {
            write(output, ServiceWireV1.RelocationRecordHeader.newBuilder()
                    .setTimerRegistration(ServiceWireV1.RelocationTimerRegistration.newBuilder()
                            .setParticipantId(timer.participantId()).setName(timer.name())
                            .setHandlerType(timer.handlerType()).setPeriodMilliseconds(timer.periodMilliseconds())
                            .setOverrunPolicyValue(timer.overrunPolicy() + 1).setMaxCatchUpTicks(timer.maxCatchUpTicks())
                            .setStopOnUnhandledException(timer.stopOnUnhandledException())
                            .setLastCompletedDeliveryIndex(timer.lastCompletedDeliveryIndex())
                            .setLastCompletedScheduledIndex(timer.lastCompletedScheduledIndex())
                            .setNextScheduledAtUnixMilliseconds(timer.nextScheduledAtUnixMilliseconds())), null);
        }
        for (var tick : envelope.pendingTimerTicks()) {
            write(output, ServiceWireV1.RelocationRecordHeader.newBuilder()
                    .setPendingTimerTick(ServiceWireV1.RelocationPendingTimerTick.newBuilder()
                            .setParticipantId(tick.participantId()).setOrder(tick.order()).setTimerName(tick.timerName())
                            .setDeliveryIndex(tick.deliveryIndex()).setScheduledIndex(tick.scheduledIndex())
                            .setScheduledAtUnixMilliseconds(tick.scheduledAtUnixMilliseconds())
                            .setSkippedTicks(tick.skippedTicks())), null);
        }
        for (var binding : envelope.sessionBindings()) {
            write(output, ServiceWireV1.RelocationRecordHeader.newBuilder()
                    .setSessionBinding(ServiceWireV1.RelocationSessionBinding.newBuilder()
                            .setParticipantId(binding.participantId())
                            .setSessionOwnerNodeRid(ByteString.copyFrom(binding.sessionOwnerNodeRid()))
                            .setSessionOwnerNodeGeneration(binding.sessionOwnerNodeGeneration())
                            .setSessionOwnerId(binding.sessionOwnerId())
                            .setSessionOwnerLeaseGeneration(binding.sessionOwnerLeaseGeneration())
                            .setSessionRid(ByteString.copyFrom(binding.sessionRid()))
                            .setBindingGeneration(binding.bindingGeneration())), null);
        }
        output.flush();
        return bytes.toByteArray();
    }

    private static void writeSavedWork(CodedOutputStream output, long participant, long order,
            ZLinkServiceFrozenRecordCodec.WireRecord record) throws IOException {
        write(output, ServiceWireV1.RelocationRecordHeader.newBuilder()
                .setSavedWork(ServiceWireV1.SavedWorkEntry.newBuilder()
                        .setParticipantId(participant).setOrder(order).setRecord(record.header())), record.payload());
    }

    private static void write(CodedOutputStream output, ServiceWireV1.RelocationRecordHeader.Builder builder,
            byte[] payload) throws IOException {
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

    private static void check(ServiceWireValidator.ValidationError error) {
        if (error != null) throw invalid(error.rule() + " " + error.field());
    }

    private static ServiceWireV1.RelocationObjectIdentity generatedObject(
            ServiceWirePilotCodec.RelocationObjectIdentity identity) {
        var value = ServiceWireV1.RelocationObjectIdentity.newBuilder();
        switch (identity) {
            case ServiceWirePilotCodec.RelocationActorIdentity actor ->
                    value.setCase1(ServiceWireV1.RelocationObjectIdentity.Case1.newBuilder()
                            .setActorId(actor.actorId()).setActorObjectGeneration(actor.objectGeneration())
                            .setExpectedAuthorityOwnerGeneration(actor.expectedAuthorityOwnerGeneration()));
            case ServiceWirePilotCodec.RelocationUserSpotIdentity spot ->
                    value.setCase2(ServiceWireV1.RelocationObjectIdentity.Case2.newBuilder()
                            .setSpotId(spot.spotId()).setSpotObjectGeneration(spot.objectGeneration())
                            .setExpectedAuthorityOwnerGeneration(spot.expectedAuthorityOwnerGeneration()));
            case ServiceWirePilotCodec.RelocationInstanceSpotIdentity instance ->
                    value.setCase3(ServiceWireV1.RelocationObjectIdentity.Case3.newBuilder()
                            .setInstanceType(instance.instanceType()).setSpotId(instance.spotId())
                            .setObjectGeneration(instance.objectGeneration()));
        }
        return value.build();
    }

    private static ObjectIdentity projectObject(ServiceWireV1.RelocationObjectIdentity value) {
        return switch (value.getSelectedCaseCase()) {
            case CASE_1 -> new ObjectIdentity(1, value.getCase1().getActorId(),
                    value.getCase1().getActorObjectGeneration(), value.getCase1().getExpectedAuthorityOwnerGeneration());
            case CASE_2 -> new ObjectIdentity(2, value.getCase2().getSpotId(),
                    value.getCase2().getSpotObjectGeneration(), value.getCase2().getExpectedAuthorityOwnerGeneration());
            case CASE_3 -> new ObjectIdentity(3, value.getCase3().getSpotId(),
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
        private final List<ServiceWirePilotCodec.RelocationSessionBinding> sessions = new ArrayList<>();
        private final HashSet<Long> participants = new HashSet<>();
        private final HashSet<TimerKey> registered = new HashSet<>();

        void accept(ServiceWireV1.RelocationRecordHeader header, byte[] bytes, int offset, int length,
                ServiceWireV1.JoinRelocationSavedWorkPayload attachment) {
            switch (header.getRecordCase()) {
                case ROOT -> root = header.getRoot();
                case APPLICATION_STATE -> {
                    var state = header.getApplicationState();
                    states.add(new ApplicationState(state.getParticipantId(), state.hasApplicationState(),
                            Arrays.copyOfRange(bytes, offset, offset + length)));
                    participants.add(state.getParticipantId());
                }
                case SAVED_WORK -> {
                    var entry = header.getSavedWork();
                    if (!participants.contains(entry.getParticipantId())) throw invalid("saved work participant");
                    if (attachment == null) {
                        var payload = Arrays.copyOfRange(bytes, offset, offset + length);
                        work.add(new SavedWorkEntry(entry.getParticipantId(), entry.getOrder(),
                                ZLinkServiceFrozenRecordCodec.fromWire(entry.getRecord(), payload), null));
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
                            timer.getPeriodMilliseconds(), timer.getOverrunPolicyValue() - 1, timer.getMaxCatchUpTicks(),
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
                case SESSION_BINDING -> {
                    var binding = header.getSessionBinding();
                    sessions.add(new ServiceWirePilotCodec.RelocationSessionBinding(binding.getParticipantId(),
                            binding.getSessionOwnerNodeRid().toByteArray(), binding.getSessionOwnerNodeGeneration(),
                            binding.getSessionOwnerId(), binding.getSessionOwnerLeaseGeneration(),
                            binding.getSessionRid().toByteArray(), binding.getBindingGeneration()));
                }
                case RECORD_NOT_SET -> throw invalid("record is missing");
            }
        }

        Envelope envelope(byte[] encoded) {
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
            List<ServiceWirePilotCodec.RelocationSessionBinding> sessionBindings,
            byte[] canonicalBytes) {
        public Envelope {
            applicationStates = List.copyOf(applicationStates);
            savedWork = List.copyOf(savedWork);
            timerRegistrations = List.copyOf(timerRegistrations);
            pendingTimerTicks = List.copyOf(pendingTimerTicks);
            sessionBindings = List.copyOf(sessionBindings);
            canonicalBytes = canonicalBytes.clone();
        }

        public java.util.stream.Stream<SavedWorkEntry> journal() {
            return savedWork.stream().filter(entry -> entry.joinRecovery() == null);
        }

        @Override
        public byte[] canonicalBytes() {
            return canonicalBytes.clone();
        }
    }

    public record SavedWorkEntry(long participantId, long sequence, byte[] frozenRecord,
            ZLinkActorJoinRecoveryCodec.Recovery joinRecovery) {
        public SavedWorkEntry {
            frozenRecord = frozenRecord == null ? null : frozenRecord.clone();
        }

        @Override
        public byte[] frozenRecord() {
            return frozenRecord == null ? null : frozenRecord.clone();
        }

        public byte[] rawEntry() {
            return ByteBuffer.allocate(2 * Long.BYTES + frozenRecord.length)
                    .putLong(participantId).putLong(sequence).put(frozenRecord).array();
        }
    }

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

    public record ApplicationState(long participantId, boolean hasState, byte[] payload) {
        public ApplicationState {
            payload = payload.clone();
        }

        @Override
        public byte[] payload() {
            return payload.clone();
        }
    }

    public record TimerRegistration(
            long participantId,
            String name,
            String handlerType,
            long periodMilliseconds,
            int overrunPolicy,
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

    private static IllegalArgumentException invalid(String label, Throwable failure) {
        return new IllegalArgumentException("Invalid canonical relocation " + label, failure);
    }
}
