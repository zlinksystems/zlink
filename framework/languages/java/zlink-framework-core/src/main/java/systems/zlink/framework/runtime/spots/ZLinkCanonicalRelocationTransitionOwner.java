package systems.zlink.framework.runtime.spots;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.Objects;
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
    public CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
            RoutingId source,
            Long requestSequence,
            ServiceWireV1.RelocationPrepare prepare,
            Instant arrivedAt) {
        return stateMachine.claimPrepare(source, requestSequence, prepare, arrivedAt);
    }

    @Override
    public CompletionStage<Void> handleRecord(
            RoutingId source,
            ServiceWireV1.ServiceRecord record,
            byte[] payload,
            ByteString frozenFieldBytes) {
        return stateMachine.applyRecord(source, record, payload, frozenFieldBytes);
    }

    interface StateMachine {
        default <T> T receiveCanonicalRecord(Supplier<T> receive) {
            return receive.get();
        }

        default Instant prepareArrivalTime() {
            return null;
        }

        CompletionStage<Void> applyRecord(
                RoutingId source,
                ServiceWireV1.ServiceRecord record,
                byte[] payload,
                ByteString frozenFieldBytes);

        CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
                RoutingId source,
                Long requestSequence,
                ServiceWireV1.RelocationPrepare prepare,
                Instant arrivedAt);
    }
}
