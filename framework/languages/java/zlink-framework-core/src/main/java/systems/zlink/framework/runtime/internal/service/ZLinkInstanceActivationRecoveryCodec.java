package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.Optional;


/** Durable ZLIA v2 framing and projection for Instance activation recovery. */
public final class ZLinkInstanceActivationRecoveryCodec {
    private static final ServiceWireValidator.DurableFormat FORMAT =
            ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2;

    public byte[] encode(RecoveryEnvelope envelope) {
        var value = ServiceWireV1.InstanceActivationRecoveryV2.newBuilder()
                .setTargetSpotId(envelope.targetSpotId())
                .setStableType(envelope.stableType())
                .setTargetMeshName(envelope.targetMeshName())
                .setTargetNodeRid(ByteString.copyFrom(envelope.targetNodeRid().toBytes()))
                .setTargetNodeGeneration(envelope.targetNodeGeneration())
                .setTargetDescriptorVersion(envelope.descriptorVersion())
                .setSourceNodeRid(ByteString.copyFrom(envelope.sourceNodeRid().toBytes()))
                .setSourceNodeGeneration(envelope.sourceNodeGeneration())
                .setOperationKind(envelope.request()
                        ? ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
                        : ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND)
                .setOperation(ServiceWireV1.OperationId.newBuilder()
                        .setHigh(envelope.operationHigh()).setLow(envelope.operationLow()))
                .setDeadlineUnixMs(envelope.deadlineUnixMs());
        envelope.sourceSpotId().ifPresent(value::setSourceSpotId);
        if (envelope.replyRouteId() != null) {
            value.setReplyRoute(ServiceWireV1.InstanceReplyRoute.newBuilder()
                    .setReplyRouteId(envelope.replyRouteId()));
        }
        var metadata = ServiceWireV1.MetadataFrame.newBuilder();
        ZLinkApplicationMetadata.decode(envelope.metadataFrame).forEach((key, entry) ->
                metadata.addItems(ServiceWireV1.MetadataEntry.newBuilder().setKey(key).setValue(entry)));
        if (metadata.getItemsCount() != 0) {
            value.setMetadata(metadata);
        }
        if (envelope.applicationPayloadFrame.length != 0) {
            var payload = new ZLinkServiceM6AWireCodec().decodeApplicationPayload(
                    ByteBuffer.wrap(envelope.applicationPayloadFrame));
            value.setPayloadDescriptor(ServiceWireV1.PayloadDescriptor.newBuilder()
                    .setPacketName(payload.packetName()).setContentType(payload.contentType()));
            value.setPayload(ByteString.copyFrom(payload.payloadForCodec()));
        }
        var body = value.build();
        validate(body);
        int bodySize = body.getSerializedSize();
        byte[] encoded = new byte[ServiceWireValidator.DURABLE_OVERHEAD + bodySize];
        try {
            var output = CodedOutputStream.newInstance(
                    encoded, ServiceWireValidator.DURABLE_BODY_OFFSET, bodySize);
            body.writeTo(output);
            output.checkNoSpaceLeft();
        } catch (java.io.IOException impossible) {
            throw new IllegalStateException("Cannot write Instance activation recovery body", impossible);
        }
        requireValid(ServiceWireValidator.sealDurable(
                FORMAT, encoded, ServiceWireValidator.DURABLE_BODY_OFFSET, bodySize, encoded, 0));
        return encoded;
    }

    public RecoveryEnvelope decode(byte[] encoded) {
        requireValid(ServiceWireValidator.openDurable(FORMAT, encoded, 0, encoded.length));
        final ServiceWireV1.InstanceActivationRecoveryV2 value;
        try {
            value = ServiceWireV1.InstanceActivationRecoveryV2.parser().parseFrom(
                    encoded, ServiceWireValidator.DURABLE_BODY_OFFSET,
                    encoded.length - ServiceWireValidator.DURABLE_OVERHEAD);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid Instance activation recovery body", failure);
        }
        validate(value);
        var metadata = new LinkedHashMap<String, String>();
        for (var entry : value.getMetadata().getItemsList()) {
            metadata.put(entry.getKey(), entry.getValue());
        }
        byte[] payload = new byte[0];
        if (value.hasPayload()) {
            var descriptor = value.getPayloadDescriptor();
            payload = new ZLinkServiceM6AWireCodec().encodeApplicationPayload(
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            descriptor.getPacketName(), descriptor.getContentType(),
                            value.getPayload().asReadOnlyByteBuffer()));
        }
        return new RecoveryEnvelope(
                value.getTargetSpotId(), value.getStableType(), value.getTargetMeshName(),
                RoutingId.from(value.getTargetNodeRid().toByteArray()), value.getTargetNodeGeneration(),
                value.getTargetDescriptorVersion(), RoutingId.from(value.getSourceNodeRid().toByteArray()),
                value.getSourceNodeGeneration(),
                value.hasSourceSpotId() ? Optional.of(value.getSourceSpotId()) : Optional.empty(),
                value.getOperationKind() == ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST,
                value.getOperation().getHigh(), value.getOperation().getLow(),
                value.hasReplyRoute() ? value.getReplyRoute().getReplyRouteId() : null,
                value.getDeadlineUnixMs(), ZLinkApplicationMetadata.copyOf(metadata).encode(), payload);
    }

    private static void validate(ServiceWireV1.InstanceActivationRecoveryV2 body) {
        requireValid(ServiceWireValidator.validate(body));
    }

    private static void requireValid(ServiceWireValidator.ValidationError error) {
        if (error != null) {
            throw new IllegalArgumentException("Invalid Instance activation recovery: "
                    + error.rule() + " " + error.field());
        }
    }

    public record RecoveryEnvelope(
            String targetSpotId,
            String stableType,
            String targetMeshName,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            String descriptorVersion,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            Optional<String> sourceSpotId,
            boolean request,
            long operationHigh,
            long operationLow,
            Long replyRouteId,
            long deadlineUnixMs,
            byte[] metadataFrame,
            byte[] applicationPayloadFrame) {
        public RecoveryEnvelope {
            sourceSpotId = Objects.requireNonNull(sourceSpotId, "sourceSpotId");
            metadataFrame = Objects.requireNonNull(metadataFrame, "metadataFrame").clone();
            applicationPayloadFrame =
                    Objects.requireNonNull(applicationPayloadFrame, "applicationPayloadFrame")
                            .clone();
        }

        @Override
        public byte[] metadataFrame() {
            return metadataFrame.clone();
        }

        @Override
        public byte[] applicationPayloadFrame() {
            return applicationPayloadFrame.clone();
        }
    }
}
