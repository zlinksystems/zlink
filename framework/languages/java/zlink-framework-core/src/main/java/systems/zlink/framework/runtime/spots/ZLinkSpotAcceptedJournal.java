package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.Publication;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

final class ZLinkSpotAcceptedJournal {
    private ZLinkSpotAcceptedJournal() {}

    static WireRecord encode(ZLinkBackendReceived received) {
        WireRecord canonical = received.acceptedJournalRecord();
        if (canonical == null) {
            throw new IllegalStateException(
                    "canonical accepted Spot journal record is unavailable");
        }
        return canonical;
    }

    static Record decode(WireRecord encoded) {
        if (ZLinkServiceFrozenRecordCodec.isSpotRecord(encoded)) {
            var decoded = ZLinkServiceFrozenRecordCodec.decodeSpot(encoded);
            return new Record(
                    ZLinkBackendRequestResult.OK,
                    Optional.of(decoded.sourceNodeRid()),
                    decoded.sourceSpotId(),
                    decoded.replyRouteId(),
                    decoded.metadataFrame(),
                    decodeApplicationParts(
                            decoded.packetName(), decoded.contentType(), decoded.payload()),
                    decoded.operationHigh(),
                    decoded.operationLow(),
                    decoded.sourceOwnerId(),
                    decoded.sourceOwnerLeaseGeneration(),
                    decoded.sourceNodeGeneration(),
                    decoded.objectGeneration(),
                    decoded.publication());
        }
        throw new IllegalArgumentException(
                "accepted Spot journal record is not canonical relocation wire");
    }

    private static List<byte[]> decodeApplicationParts(
            String packetName, String contentType, byte[] payload) {
        if (!ZLinkServiceM6AWireCodec.multipartDescriptor().getPacketName().equals(packetName)) {
            return List.of(packetName.getBytes(StandardCharsets.UTF_8), payload);
        }
        List<Message> parts =
                ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                packetName, contentType, payload));
        try {
            return parts.stream().map(Message::toByteArray).toList();
        } finally {
            parts.forEach(Message::close);
        }
    }

    /** {@code publication} is set only for a publish, which has no target generation or reply. */
    record Record(
            ZLinkBackendRequestResult result,
            Optional<RoutingId> routingId,
            Optional<String> spotId,
            Optional<Long> requestSequence,
            MetadataFrame applicationMetadata,
            List<byte[]> parts,
            long operationHigh,
            long operationLow,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            long sourceNodeGeneration,
            long objectGeneration,
            Publication publication) {
        Record {
            // sourceNodeGeneration is a node lifecycle-generation opaque
            // equality token (.NET ulong, spec 01-glossary "Lifecycle
            // generation"): full range, only zero is unassigned. A signed
            // `<= 0` sentinel wrongly rejects a legitimate negative-as-long
            // value. sourceOwnerLeaseGeneration/objectGeneration are
            // spec-bounded to `1..long.MaxValue`, so `<= 0` is correct there.
            if (sourceOwnerId == null
                    || sourceOwnerId.isBlank()
                    || sourceOwnerLeaseGeneration <= 0
                    || sourceNodeGeneration == 0
                    || (publication == null && objectGeneration <= 0)) {
                throw new IllegalArgumentException("accepted Spot source fence is invalid");
            }
            applicationMetadata =
                    Objects.requireNonNull(applicationMetadata, "applicationMetadata");
            parts = parts.stream().map(byte[]::clone).toList();
        }

        /** The same publish as {@code node} sent it. */
        Record publishedBy(RoutingId node) {
            return new Record(
                    result,
                    Optional.of(node),
                    spotId,
                    requestSequence,
                    applicationMetadata,
                    parts,
                    operationHigh,
                    operationLow,
                    sourceOwnerId,
                    sourceOwnerLeaseGeneration,
                    sourceNodeGeneration,
                    objectGeneration,
                    publication);
        }

        @Override
        public List<byte[]> parts() {
            return parts.stream().map(byte[]::clone).toList();
        }
    }
}
