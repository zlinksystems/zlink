package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Projects one independent Actor onto relocation-envelope-v2. */
public final class ZLinkCanonicalActorRelocationEnvelope {
    static final long PARTICIPANT_ID = 1;

    private ZLinkCanonicalActorRelocationEnvelope() {}

    public static byte[] encode(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            boolean restoreSnapshot,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal) {
        return encode(
                relocationId,
                actorId,
                objectGeneration,
                expectedAuthorityOwnerGeneration,
                restoreSnapshot,
                state,
                journal,
                ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of()),
                null);
    }

    static byte[] encode(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            boolean restoreSnapshot,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal,
            byte[] timerEnvelope) {
        return encode(
                relocationId,
                actorId,
                objectGeneration,
                expectedAuthorityOwnerGeneration,
                restoreSnapshot,
                state,
                journal,
                timerEnvelope,
                null);
    }

    static byte[] encode(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            boolean restoreSnapshot,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal,
            byte[] timerEnvelope,
            ZLinkServiceFrozenRecordCodec.WireRecord actorJoinRecovery) {
        return encode(
                relocationId,
                actorId,
                objectGeneration,
                expectedAuthorityOwnerGeneration,
                1,
                restoreSnapshot,
                state,
                journal,
                timerEnvelope,
                actorJoinRecovery);
    }

    static byte[] encode(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            long applicationVersion,
            boolean restoreSnapshot,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal,
            byte[] timerEnvelope,
            ZLinkServiceFrozenRecordCodec.WireRecord actorJoinRecovery) {
        return encodePayload(
                        relocationId,
                        actorId,
                        objectGeneration,
                        expectedAuthorityOwnerGeneration,
                        applicationVersion,
                        restoreSnapshot,
                        state,
                        journal,
                        timerEnvelope,
                        actorJoinRecovery,
                        List.of())
                .bytes();
    }

    static ZLinkServiceRelocationEnvelopeCodec.StreamPayload encodePayload(
            UUID relocationId,
            String actorId,
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            long applicationVersion,
            boolean restoreSnapshot,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal,
            byte[] timerEnvelope,
            ZLinkServiceFrozenRecordCodec.WireRecord actorJoinRecovery,
            List<ServiceWireV1.RelocationSessionBinding> bindings) {
        Objects.requireNonNull(relocationId, "relocationId");
        Objects.requireNonNull(actorId, "actorId");
        byte[] applicationState = Objects.requireNonNull(state, "state").clone();
        List<ZLinkSerialExecutionQueue.QueuedRecord> records =
                new ArrayList<>(Objects.requireNonNull(journal, "journal"));
        records.sort(Comparator.comparingLong(ZLinkSerialExecutionQueue.QueuedRecord::sequence));
        long previous = 0;
        for (var record : records) {
            if (Long.compareUnsigned(record.sequence(), previous) <= 0) {
                throw new IllegalArgumentException("Actor journal sequence is not canonical");
            }
            previous = record.sequence();
        }
        List<ZLinkSpotTimerRelocationEnvelope.CanonicalTimer> timers =
                new ArrayList<>(ZLinkSpotTimerRelocationEnvelope.canonicalize(timerEnvelope));
        timers.sort(Comparator.comparing(ZLinkSpotTimerRelocationEnvelope.CanonicalTimer::name));
        boolean hasActorJoinRecovery = actorJoinRecovery != null;
        long acceptedBoundary = records.isEmpty() ? 0 : records.getLast().sequence();
        long actorJoinRecoverySequence = 0;
        if (hasActorJoinRecovery) {
            actorJoinRecoverySequence = Math.incrementExact(acceptedBoundary);
            acceptedBoundary = actorJoinRecoverySequence;
        }
        List<PendingTimer> pendingTimers = new ArrayList<>();
        for (var timer : timers) {
            if (timer.pending() != null) {
                acceptedBoundary = Math.incrementExact(acceptedBoundary);
                pendingTimers.add(new PendingTimer(acceptedBoundary, timer));
            }
        }

        try {
            var object =
                    new ZLinkCanonicalRelocationProtocol.ObjectFence(
                            ZLinkPlacementObjectKind.ACTOR,
                            actorId,
                            "",
                            objectGeneration,
                            expectedAuthorityOwnerGeneration);
            var writer =
                    new ZLinkServiceRelocationEnvelopeCodec.Writer(
                            ZLinkCanonicalRelocationProtocol.generatedId(relocationId),
                            ZLinkCanonicalRelocationProtocol.generatedObject(object),
                            applicationVersion);
            writer.writeApplicationState(PARTICIPANT_ID, restoreSnapshot, applicationState);
            for (var record : records) {
                writer.writeJournal(PARTICIPANT_ID, record.sequence(), record.payload());
            }
            if (hasActorJoinRecovery) {
                writer.writeSavedWork(PARTICIPANT_ID, actorJoinRecoverySequence, actorJoinRecovery);
            }
            for (var timer : timers) {
                ZLinkSpotTimerRelocationEnvelope.writeRegistration(writer, PARTICIPANT_ID, timer);
            }
            for (var pending : pendingTimers) {
                ZLinkSpotTimerRelocationEnvelope.writePendingTick(
                        writer, PARTICIPANT_ID, pending.sequence(), pending.timer());
            }
            for (var binding : bindings) {
                writer.writeSessionBinding(binding);
            }
            return writer.finishPayload();
        } catch (IOException failure) {
            throw new IllegalArgumentException("canonical Actor relocation envelope", failure);
        }
    }

    static Decoded decode(
            ZLinkServiceRelocationEnvelopeCodec.Envelope root,
            UUID relocationId,
            String actorId,
            boolean restoreSnapshot) {
        if (root.relocationHigh() != relocationId.getMostSignificantBits()
                || root.relocationLow() != relocationId.getLeastSignificantBits()
                || root.object().objectKind() != ZLinkPlacementObjectKind.ACTOR
                || !root.object().objectId().equals(actorId)
                || root.applicationStates().size() != 1) {
            throw new IllegalArgumentException(
                    "canonical Actor relocation identity or inventory differs");
        }
        var state = root.applicationStates().getFirst();
        if (state.participantId() != PARTICIPANT_ID || state.hasState() != restoreSnapshot) {
            throw new IllegalArgumentException("canonical Actor relocation state policy differs");
        }
        List<ZLinkSerialExecutionQueue.QueuedRecord> journal =
                root.journal()
                        .map(
                                value -> {
                                    if (value.participantId() != PARTICIPANT_ID) {
                                        throw new IllegalArgumentException(
                                                "Actor journal references another participant");
                                    }
                                    return new ZLinkSerialExecutionQueue.QueuedRecord(
                                            value.sequence(), value.frozenRecord());
                                })
                        .toList();
        return new Decoded(
                root.object().objectGeneration(),
                root.object().expectedAuthorityOwnerGeneration(),
                state.payload(),
                journal,
                ZLinkSpotTimerRelocationEnvelope.encodeCanonical(
                        root.timerRegistrations().stream()
                                .map(
                                        registration -> {
                                            var pending =
                                                    root.pendingTimerTicks().stream()
                                                            .filter(
                                                                    value ->
                                                                            value.participantId()
                                                                                            == 1
                                                                                    && value.timerName()
                                                                                            .equals(
                                                                                                    registration
                                                                                                            .name()))
                                                            .findFirst()
                                                            .map(
                                                                    value ->
                                                                            new ZLinkSpotTimerRelocationEnvelope
                                                                                    .CanonicalPending(
                                                                                    value
                                                                                            .deliveryIndex(),
                                                                                    value
                                                                                            .scheduledIndex(),
                                                                                    value
                                                                                            .scheduledAtUnixMilliseconds(),
                                                                                    value
                                                                                            .skippedTicks()))
                                                            .orElse(null);
                                            return new ZLinkSpotTimerRelocationEnvelope
                                                    .CanonicalTimer(
                                                    registration.name(),
                                                    registration.handlerType(),
                                                    registration.periodMilliseconds(),
                                                    registration.overrunPolicy(),
                                                    registration.maxCatchUpTicks(),
                                                    registration.stopOnUnhandledException(),
                                                    registration.lastCompletedDeliveryIndex(),
                                                    registration.lastCompletedScheduledIndex(),
                                                    registration.nextScheduledAtUnixMilliseconds(),
                                                    pending);
                                        })
                                .toList()));
    }

    record Decoded(
            long objectGeneration,
            long expectedAuthorityOwnerGeneration,
            byte[] state,
            List<ZLinkSerialExecutionQueue.QueuedRecord> journal,
            byte[] timerEnvelope) {
        Decoded {
            state = state.clone();
            journal = List.copyOf(journal);
            timerEnvelope = timerEnvelope.clone();
        }

        @Override
        public byte[] state() {
            return state.clone();
        }

        @Override
        public byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }
    }

    private record PendingTimer(
            long sequence, ZLinkSpotTimerRelocationEnvelope.CanonicalTimer timer) {}
}
