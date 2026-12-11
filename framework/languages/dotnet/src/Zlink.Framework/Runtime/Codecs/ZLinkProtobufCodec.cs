using System.Collections.Concurrent;
using System.Linq.Expressions;
using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Codecs;

internal sealed class ZLinkProtobufCodec
    : IZlinkStreamPayloadCodec,
        IZlinkStreamCodecRegistration
{
    private static readonly ConcurrentDictionary<Type, Func<IMessage>> Factories = new();

    internal const string CodecContentType = "application/x-protobuf";

    private ZLinkProtobufCodec() { }

    internal static IZLinkMessageSerializer FrameworkSerializer => ProtobufSerializer.Instance;

    internal static bool CanSerialize(Type declaredType) =>
        typeof(IMessage).IsAssignableFrom(declaredType);

    internal static ZLinkProtobufCodec Default { get; } = new();

    string IZlinkStreamCodecRegistration.ContentType => CodecContentType;

    ZlinkStreamCodec IZlinkStreamCodecRegistration.Codec => ZlinkStreamCodec.Protobuf;

    public ZlinkStreamEncodedPayload Encode<TPayload>(TPayload payload)
    {
        if (payload is not IMessage protobuf)
            throw new InvalidOperationException(
                $"Protobuf codec cannot encode payload type '{typeof(TPayload)}'."
            );

        return new ZlinkStreamEncodedPayload(
            ZlinkStreamCodec.Protobuf,
            protobuf.ToByteArray(),
            typeof(TPayload)
        );
    }

    public TPayload Decode<TPayload>(ZlinkStreamEncodedPayload payload)
    {
        if (payload.Codec != ZlinkStreamCodec.Protobuf)
            throw new InvalidOperationException(
                $"Stream payload codec is {payload.Codec}, not Protobuf."
            );

        if (!typeof(IMessage).IsAssignableFrom(typeof(TPayload)))
            throw new InvalidOperationException(
                $"Protobuf codec cannot decode payload type '{typeof(TPayload)}'."
            );

        var protobuf = CreateMessage(typeof(TPayload));
        protobuf.MergeFrom(payload.Payload.Span);
        return (TPayload)protobuf;
    }

    private static IMessage CreateMessage(Type type)
    {
        return Factories.GetOrAdd(type, CreateFactory)();
    }

    private static Func<IMessage> CreateFactory(Type type)
    {
        var constructor =
            type.GetConstructor(Type.EmptyTypes)
            ?? throw new InvalidOperationException(
                $"{type.FullName} must have a public parameterless constructor."
            );
        var create = Expression.New(constructor);
        var convert = Expression.Convert(create, typeof(IMessage));
        return Expression.Lambda<Func<IMessage>>(convert).Compile();
    }

    private sealed class ProtobufSerializer
        : IZLinkMessageSerializer,
            IZLinkMessagePartSerializer,
            IZLinkMessageSpanDeserializer
    {
        public static ProtobufSerializer Instance { get; } = new();

        public unsafe Systems.Zlink.Message SerializePart(object value, Type type)
        {
            var protobuf = RequireMessage(value, type);
            var part = Systems.Zlink.Message.Allocate(protobuf.CalculateSize());
            try
            {
                if (protobuf is IBufferMessage)
                {
                    protobuf.WriteTo(part.AsSpan());
                    return part;
                }

                // Legacy IMessage implementations require CodedOutputStream.
                // Keep its stream adapter confined to that compatibility path.
                byte empty = 0;
                fixed (byte* storage = part.AsSpan())
                {
                    using var destination = new UnmanagedMemoryStream(
                        storage == null ? &empty : storage,
                        part.Size,
                        part.Size,
                        FileAccess.Write
                    );
                    protobuf.WriteTo(destination);
                    if (destination.Position != part.Size)
                        throw new InvalidOperationException(
                            "Protobuf serialized size differs from CalculateSize."
                        );
                }
                return part;
            }
            catch
            {
                part.Dispose();
                throw;
            }
        }

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            return ZLinkEncodedPayload.FromOwned(RequireMessage(value, type).ToByteArray());
        }

        private static IMessage RequireMessage(object value, Type type)
        {
            if (value is not IMessage protobuf || !typeof(IMessage).IsAssignableFrom(type))
                throw new InvalidOperationException(
                    $"Protobuf codec cannot serialize payload type '{type}'."
                );
            return protobuf;
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type)
        {
            return Deserialize(payload.Bytes.Span, type);
        }

        public object? Deserialize(ReadOnlySpan<byte> payload, Type type)
        {
            if (!typeof(IMessage).IsAssignableFrom(type))
                throw new InvalidOperationException(
                    $"Protobuf codec cannot deserialize payload type '{type}'."
                );

            // Hot path: compiled factories avoid Activator reflection in every
            // response decode while still honoring protobuf's parameterless ctor
            // contract.
            var protobuf = CreateMessage(type);
            protobuf.MergeFrom(payload);
            return protobuf;
        }
    }
}
