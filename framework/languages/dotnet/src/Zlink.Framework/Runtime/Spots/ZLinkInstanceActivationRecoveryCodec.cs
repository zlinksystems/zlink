using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkInstanceActivationRecoveryCodec
{
    internal static byte[] Encode(
        InstanceSpotActivationOperation operation,
        ReadOnlyMemory<byte>? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> parts
    )
    {
        var target = operation.Target;
        var record = new Pb.InstanceActivationRecoveryV2
        {
            TargetSpotId = target.TargetSpotId,
            StableType = target.StableType,
            TargetMeshName = target.MeshName,
            TargetNodeRid = ByteString.CopyFrom(target.TargetNodeRid.ToBytes()),
            TargetNodeGeneration = target.TargetNodeGeneration,
            TargetDescriptorVersion = target.DescriptorVersion,
            SourceNodeRid = ByteString.CopyFrom(operation.SourceNodeRid.ToBytes()),
            SourceNodeGeneration = operation.SourceNodeGeneration,
            OperationKind = operation.IsRequest
                ? Pb.InstanceOperationKind.Request
                : Pb.InstanceOperationKind.Send,
            Operation = new() { High = operation.OperationId.High, Low = operation.OperationId.Low },
            ReplyRoute = operation.IsRequest ? new() { ReplyRouteId = operation.ReplyRouteId } : null,
            DeadlineUnixMs = operation.DeadlineUnixMs,
            Metadata = ToWireMetadata(metadata),
            PayloadDescriptor = new()
            {
                PacketName = ServiceWireConstants.FrameworkMultipartPacketName,
                ContentType = ServiceWireConstants.FrameworkMultipartContentType,
            },
            Payload = UnsafeByteOperations.UnsafeWrap(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts)
            ),
        };
        if (!string.IsNullOrEmpty(operation.SourceSpotId))
            record.SourceSpotId = operation.SourceSpotId;
        return Encode(record);
    }

    internal static byte[] Encode(Pb.InstanceActivationRecoveryV2 record)
    {
        var format = ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2;
        if (ServiceWireValidator.Validate(record) is { } error)
            throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        return ZLinkServiceDurableEnvelope.Encode(format, record);
    }

    internal static Pb.InstanceActivationRecoveryV2 Decode(ReadOnlySpan<byte> encoded)
    {
        var format = ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2;
        var record = ZLinkServiceDurableEnvelope.Decode(format, encoded, Pb.InstanceActivationRecoveryV2.Parser);
        if (ServiceWireValidator.Validate(record) is { } error)
            throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        return record;
    }

    internal static Pb.MetadataFrame? ToWireMetadata(ReadOnlyMemory<byte>? metadata)
    {
        if (!ZLinkMeshMetadataCodec.TryDecode(metadata.GetValueOrDefault().Span, out var decoded))
            throw new InvalidDataException("Invalid Instance activation metadata.");
        if (decoded.Values.Count == 0)
            return null;
        var frame = new Pb.MetadataFrame();
        frame.Items.AddRange(
            decoded.Values.OrderBy(static pair => pair.Key, ZLinkMeshMetadataCodec.Utf8ByteComparer)
                .Select(static pair => new Pb.MetadataEntry { Key = pair.Key, Value = pair.Value })
        );
        return frame;
    }

    internal static ReadOnlyMemory<byte>? FromWireMetadata(Pb.MetadataFrame? metadata) =>
        metadata is not { Items.Count: > 0 }
            ? (ReadOnlyMemory<byte>?)null
            : ZLinkMeshMetadataCodec.Encode(
                new ZLinkMessageMetadata(metadata.Items.ToDictionary(
                    static entry => entry.Key, static entry => entry.Value, StringComparer.Ordinal
                ))
            );
}
