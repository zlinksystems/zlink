using Systems.Zlink.Stream.Connector.Runtime;

namespace Zlink.Framework.Runtime.Messaging;

internal static class ZLinkClientCallCodec
{
    public static ZLinkEnvelopeHeader CreateEnvelope(
        TimeProvider timeProvider,
        ZLinkMessageKind kind,
        string channelName,
        string messageName,
        TimeSpan? timeout = null,
        string? topic = null,
        string? source = null,
        bool includeDeadline = true,
        IReadOnlyDictionary<string, string>? metadata = null,
        ZLinkEnvelopeCodec.PreparedEncoding? encoding = null,
        string? correlationId = null
    )
    {
        if (kind is ZLinkMessageKind.Response or ZLinkMessageKind.Error)
            throw new ArgumentOutOfRangeException(
                nameof(kind),
                kind,
                "Client call envelopes can only initiate commands, requests, or publishes."
            );

        var flow = ZLinkFlowContext.Current;
        var correlationRequired = kind == ZLinkMessageKind.Request;
        return new ZLinkEnvelopeHeader(
            kind,
            channelName,
            messageName,
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationRequired ? correlationId ?? ZlinkStreamCorrelation.Next() : null,
            includeDeadline && timeout is { } value ? timeProvider.GetUtcNow().Add(value) : null,
            topic,
            null,
            null,
            source
        )
        {
            Metadata = metadata,
            Encoding = encoding,
            FlowId = flow?.FlowId,
            FlowOrigin = flow?.Origin,
        };
    }

    public static IReadOnlyList<Message> EncodeEnvelopeParts<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        return ZLinkEnvelopeCodec.EncodeParts(
            header,
            message,
            ZLinkClientCallTypeCache<TMessage>.Resolve(message),
            codecs
        );
    }

    // The same encoding for a message the application sends: a failure is recorded.
    internal static IReadOnlyList<Message> EncodeOutboundParts<TMessage>(
        ZLinkMessageFlowTracer flow,
        in ZLinkOutboundMessage outbound,
        ZLinkEnvelopeHeader header,
        TMessage message,
        ZLinkCodecRegistryBuilder codecs
    ) =>
        ZLinkOutboundEncoding.Encode(
            flow,
            outbound,
            (header, message, codecs),
            static state => EncodeEnvelopeParts(state.header, state.message, state.codecs)
        );

    internal static IReadOnlyList<Message> EncodeClientServerRecord<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        ZLinkCodecRegistryBuilder? codecs
    ) =>
        ZLinkEnvelopeCodec.EncodeChannelRecord(
            header,
            message,
            ZLinkClientCallTypeCache<TMessage>.Resolve(message),
            codecs
        );

    internal static Message EncodeClientServerRecordMessage<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        ZLinkCodecRegistryBuilder? codecs
    ) =>
        ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            header,
            message,
            ZLinkClientCallTypeCache<TMessage>.Resolve(message),
            codecs
        );

    internal static TReply DecodeChannelRecordReplyAndDispose<TReply>(
        IReadOnlyList<Message> reply,
        string emptyMessage,
        string errorMessage,
        ZLinkCodecRegistryBuilder? codecs,
        bool validateFlow = true,
        string? errorMessageArgument = null
    )
    {
        try
        {
            ZLinkMultipartPayloadView payload;
            try
            {
                payload = ZLinkEnvelopeCodec.DecodeChannelRecord(reply);
            }
            catch (ZLinkEnvelopeProtocolException error)
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    error.Message,
                    innerException: error
                );
            }

            return ZLinkEnvelopeReplyDecoder.Decode<TReply>(
                reply,
                emptyMessage,
                errorMessage,
                codecs,
                validateFlow,
                payload,
                errorMessageArgument
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(reply);
        }
    }

    public static TReply DecodeEnvelopeReplyAndDispose<TReply>(
        IReadOnlyList<Message> reply,
        string emptyMessage,
        string errorMessage,
        ZLinkCodecRegistryBuilder? codecs,
        bool validateFlow = true,
        string? errorMessageArgument = null
    ) =>
        DecodeEnvelopeReplyAndDispose<TReply>(
            new ZLinkBackendRouteReceived(reply, null, null, null, null),
            emptyMessage,
            errorMessage,
            codecs,
            validateFlow,
            errorMessageArgument
        );

    public static TReply DecodeEnvelopeReplyAndDispose<TReply>(
        ZLinkBackendRouteReceived reply,
        string emptyMessage,
        string errorMessage,
        ZLinkCodecRegistryBuilder? codecs,
        bool validateFlow = true,
        string? errorMessageArgument = null
    )
    {
        try
        {
            return ZLinkEnvelopeReplyDecoder.Decode<TReply>(
                reply.Parts,
                emptyMessage,
                errorMessage,
                codecs,
                validateFlow,
                reply.ApplicationPayloadView,
                errorMessageArgument
            );
        }
        finally
        {
            reply.Dispose();
        }
    }
}

internal static class ZLinkEnvelopeReplyDecoder
{
    public static TReply Decode<TReply>(
        IReadOnlyList<Message> reply,
        string emptyMessage,
        string errorMessage,
        ZLinkCodecRegistryBuilder? codecs,
        bool validateFlow = true,
        ZLinkMultipartPayloadView? applicationPayloadView = null,
        string? errorMessageArgument = null
    )
    {
        var partCount = applicationPayloadView?.Count ?? reply.Count;
        if (partCount == 0)
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ProtocolError, emptyMessage);

        ZLinkEnvelopeHeader replyHeader;
        try
        {
            replyHeader = applicationPayloadView is { } view
                ? ZLinkEnvelopeCodec.DecodeHeader(view, validateFlow)
                : ZLinkEnvelopeCodec.DecodeHeader(reply, validateFlow);
        }
        catch (ZLinkFrameworkException)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Reply envelope is malformed.",
                innerException: exception
            );
        }
        if (replyHeader.Kind == ZLinkMessageKind.Error)
            throw ZLinkEnvelopeErrorMapper.CreateException(
                replyHeader,
                errorMessage,
                errorMessageArgument
            );
        if (replyHeader.Kind != ZLinkMessageKind.Response)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Reply envelope kind '{replyHeader.Kind}' is not a response."
            );
        if (partCount < 2)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Reply envelope body is missing."
            );

        try
        {
            var body = applicationPayloadView is { } view
                ? ZLinkEnvelopeCodec.DecodeBody(
                    view,
                    typeof(TReply),
                    replyHeader.ContentType,
                    codecs
                )
                : ZLinkEnvelopeCodec.DecodeBody(
                    reply,
                    typeof(TReply),
                    replyHeader.ContentType,
                    codecs
                );
            return (TReply?)body
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Reply body is null."
                );
        }
        catch (ZLinkFrameworkException)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Reply body could not be decoded.",
                innerException: exception
            );
        }
    }
}

internal static class ZLinkEnvelopeErrorMapper
{
    public static ZLinkFrameworkException CreateException(
        ZLinkEnvelopeHeader header,
        string fallbackMessage,
        string? errorMessageArgument = null
    )
    {
        var message =
            header.ErrorMessage
            ?? (
                errorMessageArgument is null
                    ? fallbackMessage
                    : string.Format(
                        System.Globalization.CultureInfo.InvariantCulture,
                        fallbackMessage,
                        errorMessageArgument
                    )
            );
        // Stale-route contract (C++ channel_runtime route reply mapping): only
        // framework-generated remote errors carry the zlink.origin=framework
        // marker. Unmarked remote errors came from the application handler and
        // are classified so the caller skips route-cache invalidation.
        var origin = ZLinkErrorOriginWire.RemoteReplyOrigin(header.Metadata);
        // Cross-language errorCode wire names are snake_case only; an unknown
        // name stays a protocol error.
        if (!ZLinkErrorWireNames.TryParse(header.ErrorCode, out var kind))
            kind = ZLinkFrameworkErrorKind.ProtocolError;
        return new ZLinkFrameworkException(kind, message) { Origin = origin };
    }
}

internal static class ZLinkClientCallTypeCache<TMessage>
{
    private static readonly Type StaticType = typeof(TMessage);

    public static Type Resolve(TMessage message)
    {
        if (message is null)
            return StaticType;
        return StaticType.IsSealed ? StaticType : message.GetType();
    }
}
