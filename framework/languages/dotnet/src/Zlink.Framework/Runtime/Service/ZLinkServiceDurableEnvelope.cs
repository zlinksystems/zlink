using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Runtime.Service;

internal static class ZLinkServiceDurableEnvelope
{
    internal static byte[] Encode(DurableFormat format, IMessage record)
    {
        var length = record.CalculateSize();
        if (length > format.MaxEnvelopeBytes - ServiceWireValidator.DURABLE_OVERHEAD)
            throw new InvalidDataException($"Invalid {format.Name} length.");
        var encoded = new byte[length + ServiceWireValidator.DURABLE_OVERHEAD];
        var body = encoded.AsSpan(ServiceWireValidator.DURABLE_OVERHEAD - sizeof(uint), length);
        record.WriteTo(body);
        if (ServiceWireValidator.SealDurable(format, body, encoded, out _) is { } error)
            throw InvalidRecord(format, error);
        return encoded;
    }

    internal static T Decode<T>(
        DurableFormat format,
        ReadOnlySpan<byte> encoded,
        MessageParser<T> parser
    )
        where T : IMessage<T>
    {
        if (ServiceWireValidator.OpenDurable(format, encoded, out var body) is { } error)
            throw InvalidRecord(format, error);
        return parser.ParseFrom(body);
    }

    internal static InvalidDataException InvalidRecord(
        DurableFormat format,
        ValidationError error
    ) => new($"Invalid {format.Name} record at {error.Field} ({error.Rule}).");
}
