package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/**
 * Owns the production ingress boundary for canonical relocation controls.
 *
 * <p>The raw backend validates the complete service-wire record before this owner receives it.
 * Validation alone never makes a relocation transition effective; the coordinator must also own its
 * semantic state.
 */
final class ZLinkCanonicalRelocationTransitionOwner
        implements ZLinkInternalMeshNode.CanonicalRelocationControlHandler {
    private final StateMachine stateMachine;

    ZLinkCanonicalRelocationTransitionOwner(StateMachine stateMachine) {
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    }

    void install(ZLinkInternalMeshNode node) {
        Objects.requireNonNull(node, "node").setCanonicalRelocationControlHandler(this);
    }

    @Override
    public <T> T receiveCanonicalRecord(Supplier<T> receive) {
        return stateMachine.receiveCanonicalRecord(receive);
    }

    @Override
    public Instant prepareArrivalTime() {
        return stateMachine.prepareArrivalTime();
    }

    @Override
    public CompletionStage<byte[]> claimPrepare(
            RoutingId source, Long requestSequence, ServiceWireV1.RelocationPrepare prepare, Instant arrivedAt) {
        return stateMachine.claimPrepare(source, requestSequence, prepare, arrivedAt);
    }

    @Override
    public CompletionStage<byte[]> handleRecord(
            RoutingId source, ServiceWireV1.ServiceRecord record, byte[] payload) {
        return stateMachine.applyRecord(source, record, payload);
    }

    @Override
    public CompletionStage<byte[]> handle(
            RoutingId transportSource, Long requestSequence, byte[] encoded) {
        Objects.requireNonNull(transportSource, "transportSource");
        byte[] record = Objects.requireNonNull(encoded, "encoded").clone();
        int command = command(record);
        if (command != ServiceWireConstants.COMMAND_RELOCATION_PREPARE
                && command != ServiceWireConstants.COMMAND_RELOCATION_READY
                && command != ServiceWireConstants.COMMAND_RELOCATION_FAILED
                && command != ServiceWireConstants.COMMAND_RELOCATION_DATA
                && command != ServiceWireConstants.COMMAND_RELOCATION_CUTOVER
                && command != ServiceWireConstants.COMMAND_RELOCATION_STATE) {
            throw new IllegalArgumentException("canonical relocation command is invalid");
        }
        try {
            return Objects.requireNonNull(
                    stateMachine.apply(transportSource, requestSequence, command, record),
                    "canonical relocation state machine returned null");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<byte[]> handle(RoutingId transportSource, byte[] encoded) {
        return handle(transportSource, null, encoded);
    }

    /**
     * Rejects every transition until a production coordinator owns the corresponding decoded state.
     */
    static StateMachine unavailable() {
        return (source, requestSequence, command, encoded) ->
                CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "canonical relocation command "
                                        + command
                                        + " has no production state owner"));
    }

    static int command(byte[] record) {
        return systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                .parseRecord(java.nio.ByteBuffer.wrap(record)).getCommandCase().getNumber();
    }

    @FunctionalInterface
    interface StateMachine {
        CompletionStage<byte[]> apply(
                RoutingId transportSource, Long requestSequence, int command, byte[] encoded);

        default <T> T receiveCanonicalRecord(Supplier<T> receive) {
            return receive.get();
        }

        default Instant prepareArrivalTime() {
            return null;
        }

        default CompletionStage<byte[]> applyRecord(
                RoutingId source, ServiceWireV1.ServiceRecord record, byte[] payload) {
            return apply(source, null, record.getCommandCase().getNumber(), record.toByteArray());
        }

        default CompletionStage<byte[]> claimPrepare(
                RoutingId source, Long requestSequence, ServiceWireV1.RelocationPrepare prepare, Instant arrivedAt) {
            return apply(
                    source,
                    requestSequence,
                    ServiceWireConstants.COMMAND_RELOCATION_PREPARE,
                    ServiceWireV1.ServiceRecord.newBuilder().setRelocationPrepare(prepare).build().toByteArray());
        }
    }
}
