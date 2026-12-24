/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import com.google.protobuf.ByteString;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.PeerConnection;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight.StoreNews;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry.Probe;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Connects the liveness probes of one MeshNode to the execution right (Location runtime §5.1). It
 * reports which peers are Ready, what their ACKs say about the Store, and which probe answers which
 * confirmation. It decides nothing.
 */
final class ZLinkMeshStoreContacts {
    private final String connectionPrefix;
    private volatile ZLinkExecutionRight right;
    private Set<PeerConnection> ready = Set.of();

    ZLinkMeshStoreContacts(String meshName) {
        // Two meshes can connect the same node, and each numbers its own connections.
        this.connectionPrefix = meshName + "/";
    }

    synchronized void join(ZLinkExecutionRight executionRight) {
        right = executionRight;
        ready.forEach(executionRight::peerReady);
    }

    /** Takes the complete set of Ready peers and their connection IDs. */
    synchronized void readyPeers(Map<RoutingId, String> connections) {
        var next = new HashSet<PeerConnection>();
        connections.forEach((node, connectionId) -> next.add(connection(node, connectionId)));
        var previous = ready;
        ready = next;
        if (right == null) return;
        for (var ended : previous) if (!next.contains(ended)) right.peerClosed(ended);
        for (var started : next) if (!previous.contains(started)) right.peerReady(started);
    }

    /** What the ACK of this host carries: the latest time it had from the Store itself. */
    Optional<ServiceWireV1.StoreTime> directNews() {
        ZLinkExecutionRight current = right;
        return current == null
                ? Optional.empty()
                : current.directNews().map(ZLinkMeshStoreContacts::encode);
    }

    /** Every ACK counts as Store news, even one that answers no current probe. */
    void acknowledged(
            RoutingId node, String connectionId, long confirmation, ServiceWireV1.LivenessAck ack) {
        ZLinkExecutionRight current = right;
        if (current != null)
            current.probeAcknowledged(
                    connection(node, connectionId), confirmation, decode(ack).orElse(null));
    }

    /** Replaces the probe of each contact the current confirmation still waits for. */
    synchronized List<Probe> renewProbes(ZLinkServiceLivenessRegistry liveness, long nowNanos) {
        var confirmation = right == null ? null : right.confirmation().orElse(null);
        if (confirmation == null) return List.of();
        return confirmation.unanswered().stream()
                .filter(ready::contains)
                .map(
                        contact ->
                                liveness.renewProbe(
                                        contact.node(),
                                        contact.connectionId()
                                                .substring(connectionPrefix.length()),
                                        confirmation.number(),
                                        nowNanos))
                .flatMap(Optional::stream)
                .toList();
    }

    private PeerConnection connection(RoutingId node, String connectionId) {
        return new PeerConnection(node, connectionPrefix + connectionId);
    }

    private static ServiceWireV1.StoreTime encode(StoreNews news) {
        return ServiceWireV1.StoreTime.newBuilder()
                .setStoreId(ByteString.copyFrom(news.storeId().bytes()))
                .setStoreTimeMs(news.storeNow().toEpochMilli())
                .build();
    }

    private static Optional<StoreNews> decode(ServiceWireV1.LivenessAck ack) {
        if (!ack.hasStoreTime()) return Optional.empty();
        var time = ack.getStoreTime();
        // An incomplete StoreTime names no Store, so it is no news. The ACK itself still counts.
        if (time.getStoreId().size() != ZLinkStoreId.BYTES || time.getStoreTimeMs() <= 0)
            return Optional.empty();
        return Optional.of(
                new StoreNews(
                        ZLinkStoreId.of(time.getStoreId().toByteArray()),
                        Instant.ofEpochMilli(time.getStoreTimeMs())));
    }
}
