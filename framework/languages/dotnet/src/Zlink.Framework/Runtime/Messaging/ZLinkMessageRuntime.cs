using System.Runtime.ExceptionServices;
using System.Text;
using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Contracts.Messaging;

public sealed partial class ZLinkMessage
{
    private readonly IZLinkMessageCodecResolver? _codecs;
    private readonly Type? _declaredType;
    private readonly ReadOnlyMemory<byte> _payload;
    private readonly object? _value;
    private readonly bool _resolveSerializerByDeclaredType;
    private object? _decodedValue;
    private ExceptionDispatchInfo? _decodeFailure;
    private int _decodeState;

    private ZLinkMessage(object? value, Type? declaredType)
    {
        _value = value;
        _declaredType = declaredType;
    }

    private ZLinkMessage(
        ReadOnlyMemory<byte> payload,
        string? contentType,
        ZlinkStreamCodec? streamCodec,
        IZLinkMessageCodecResolver? codecs,
        bool resolveSerializerByDeclaredType = false
    )
    {
        _payload = payload;
        ContentType = contentType;
        StreamCodec = streamCodec;
        _codecs = codecs;
        _resolveSerializerByDeclaredType = resolveSerializerByDeclaredType;
    }

    // Null once the message holds encoded bytes; encoding it again cannot fail.
    internal Type? DeclaredType => _declaredType;

    // The same encoding for a message the application sends: a failure is recorded.
    internal EncodedZLinkMessage EncodeOutbound(
        ZLinkMessageFlowTracer flow,
        in ZLinkOutboundMessage outbound,
        IZLinkMessageCodecRegistry codecs
    ) =>
        ZLinkOutboundEncoding.Encode(
            flow,
            outbound,
            (message: this, codecs),
            static state => state.message.Encode(state.codecs)
        );

    internal EncodedZLinkMessage Encode(IZLinkMessageCodecRegistry codecs)
    {
        if (_declaredType is not null)
        {
            var serializer = ZLinkEnvelopeCodec.ResolveBodySerializer(
                _value,
                _declaredType,
                codecs,
                out var contentType
            );
            return new EncodedZLinkMessage(
                contentType,
                EncodeValue(_value, _declaredType, serializer)
            );
        }

        return new EncodedZLinkMessage(
            ContentType ?? DefaultContentType,
            ZLinkEncodedPayload.FromOwned(_payload)
        );
    }

    internal ZLinkMessage Snapshot(IZLinkMessageCodecRegistry codecs)
    {
        var encoded = Encode(codecs);
        return new ZLinkMessage(
            encoded.Payload.Bytes,
            encoded.ContentType,
            null,
            codecs.Snapshot()
        );
    }

    internal static ZLinkMessage FromEncoded(
        string contentType,
        ReadOnlyMemory<byte> payload,
        IZLinkMessageCodecRegistry? codecs
    )
    {
        return new ZLinkMessage(
            payload,
            contentType,
            null,
            codecs?.Snapshot() ?? ZLinkCodecRegistrySnapshot.Empty
        );
    }

    internal static ZLinkMessage? FromCanonicalActorJoinReply(
        string? contentType,
        ReadOnlyMemory<byte> payload,
        IZLinkMessageCodecRegistry codecs
    )
    {
        return contentType is null
            ? null
            : new ZLinkMessage(
                payload,
                contentType,
                null,
                codecs.Snapshot(),
                resolveSerializerByDeclaredType: true
            );
    }

    internal Message ToRawMessage(IZLinkMessageCodecRegistry? codecs) =>
        ToRawMessage(codecs, out _);

    internal Message ToRawMessage(IZLinkMessageCodecRegistry? codecs, out string contentType)
    {
        if (_declaredType is not null)
        {
            var serializer = ZLinkEnvelopeCodec.ResolveBodySerializer(
                _value,
                _declaredType,
                (IZLinkMessageCodecResolver?)codecs ?? ZLinkCodecRegistrySnapshot.Empty,
                out contentType
            );
            return ZLinkEnvelopeCodec.EncodeSerializedPart(_value, _declaredType, serializer);
        }
        contentType = ContentType ?? DefaultContentType;
        return Message.From(_payload.Span);
    }

    internal static ZLinkMessage FromStreamPayload(
        ZlinkStreamCodec codec,
        ReadOnlyMemory<byte> payload,
        IZLinkMessageCodecRegistry codecs
    )
    {
        var snapshot = codecs.Snapshot();
        var contentType =
            snapshot.TryResolveStreamContentType(codec, out var resolved) ? resolved
            : codec == ZlinkStreamCodec.Json ? DefaultContentType
            : null;
        return new ZLinkMessage(payload, contentType, codec, snapshot);
    }

    internal static ZLinkMessage FromEnvelopePayload(
        string contentType,
        Message payload,
        IZLinkMessageCodecRegistry? codecs
    ) =>
        // AsReadOnlyMemory transfers the binding boundary snapshot; the same
        // factory owns codec snapshots for borrowed and native envelope bodies.
        FromEncoded(contentType, payload.AsReadOnlyMemory(), codecs);

    private object? Decode(Type targetType)
    {
        if (targetType == typeof(ReadOnlyMemory<byte>))
            return _payload;

        if (targetType == typeof(byte[]))
            return _payload.ToArray();

        return DecodeTyped(targetType);
    }

    private object? DecodeTyped(Type targetType)
    {
        var wait = new SpinWait();
        while (true)
        {
            var state = Volatile.Read(ref _decodeState);
            if (state == 2)
                return CoerceDecodedValue(Volatile.Read(ref _decodedValue), targetType);

            if (state == 3)
            {
                Volatile.Read(ref _decodeFailure)!.Throw();
                return null;
            }

            if (state == 0 && Interlocked.CompareExchange(ref _decodeState, 1, 0) == 0)
            {
                try
                {
                    var decoded = DecodeTypedCore(targetType);
                    // Validate the cache owner's requested type before any
                    // waiter can observe a successful state. A serializer
                    // that returns the wrong runtime type is one retained
                    // failure, never a transient success for a wider type.
                    var ownerValue = CoerceDecodedValue(decoded, targetType);
                    Volatile.Write(ref _decodedValue, decoded);
                    Volatile.Write(ref _decodeState, 2);
                    return ownerValue;
                }
                catch (Exception exception)
                {
                    Volatile.Write(ref _decodeFailure, ExceptionDispatchInfo.Capture(exception));
                    Volatile.Write(ref _decodeState, 3);
                    throw;
                }
            }

            // The current cache owner publishes either a value or a failure.
            // Waiters cannot deserialize the same accepted payload again.
            wait.SpinOnce();
        }
    }

    private object? DecodeTypedCore(Type targetType)
    {
        if (StreamCodec == ZlinkStreamCodec.Raw && targetType == typeof(string))
            return Encoding.UTF8.GetString(_payload.Span);

        // Canonical Actor Join recovery retains the fixed multipart profile
        // while the saved sole reply part remains raw. For that profile, its
        // declared type selects a serializer; an exact application/json registry
        // lookup handles the payload when no type serializer matches.
        if (_resolveSerializerByDeclaredType && _codecs is not null)
        {
            if (
                ContentType is not null
                && _codecs.TryGetSerializer(ContentType, out var exactSerializer)
            )
                return exactSerializer.Deserialize(
                    ZLinkEncodedPayload.FromOwned(_payload),
                    targetType
                );

            if (ContentType == ServiceWireValidator.CONSTANTS.frameworkMultipartContentType)
            {
                if (_codecs.TryResolveSerializer(targetType, out _, out var declaredSerializer))
                    return declaredSerializer.Deserialize(
                        ZLinkEncodedPayload.FromOwned(_payload),
                        targetType
                    );

                return ZLinkEnvelopeCodec
                    .ResolveReceivedSerializer(DefaultContentType, _codecs)
                    .Deserialize(ZLinkEncodedPayload.FromOwned(_payload), targetType);
            }
        }

        var serializer = ZLinkEnvelopeCodec.ResolveReceivedSerializer(ContentType, _codecs);

        if (
            ReferenceEquals(serializer, ZLinkFrameworkJsonPayloadCodec.ReceiveSerializer)
            && StreamCodec is { } codec
            && codec != ZlinkStreamCodec.Json
        )
            throw new InvalidOperationException(
                $"Stream payload uses codec '{codec}', but no matching codec extension is registered."
            );

        return serializer.Deserialize(ZLinkEncodedPayload.FromOwned(_payload), targetType);
    }

    private static object? CoerceDecodedValue(object? decoded, Type targetType)
    {
        if (decoded is null)
        {
            if (!targetType.IsValueType || Nullable.GetUnderlyingType(targetType) is not null)
                return null;
        }
        else if (targetType.IsInstanceOfType(decoded))
        {
            return decoded;
        }

        throw new InvalidCastException(
            $"The retained message value cannot be decoded as '{targetType}'."
        );
    }

    private static ZLinkEncodedPayload EncodeValue(
        object? value,
        Type declaredType,
        IZLinkMessageSerializer? serializer
    )
    {
        if (value is null)
            return ZLinkEncodedPayload.FromOwned(ReadOnlyMemory<byte>.Empty);

        if (serializer is not null)
            return serializer.Serialize(value, declaredType);

        return ZLinkEncodedPayload.FromOwned(
            ZLinkFrameworkJsonPayloadCodec.Serialize(value, declaredType)
        );
    }
}

internal readonly record struct EncodedZLinkMessage(
    string ContentType,
    ZLinkEncodedPayload Payload
);
