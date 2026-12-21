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
        ZLinkEnvelopeCodec.PreparedEncoding? encoding = null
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
            correlationRequired ? ZlinkStreamCorrelation.Next() : null,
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
        _ = emptyMessage;
        try
        {
            if (
                !ZLinkRecordCodec.TryRead(
                    reply,
                    ZLinkRecordKind.Channel,
                    out _,
                    out var head,
                    out var payload
                )
            )
            {
                var error = ZLinkEnvelopeCodec.MissingHeader();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    error.Message,
                    innerException: error
                );
            }

            return ZLinkEnvelopeReplyDecoder.DecodeFromSpans<TReply>(
                head,
                payload,
                errorMessage,
                codecs,
                validateFlow,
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
    internal static TReply DecodeFromSpans<TReply>(
        ReadOnlySpan<byte> head,
        ReadOnlySpan<byte> body,
        string errorMessage,
        ZLinkCodecRegistryBuilder? codecs,
        bool validateFlow = true,
        string? errorMessageArgument = null
    )
    {
        ZLinkEnvelopeHeader replyHeader;
        try
        {
            replyHeader = ZLinkEnvelopeCodec.DecodeHeader(head, validateFlow);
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
        ValidateReplyHeader(replyHeader, errorMessage, errorMessageArgument);

        try
        {
            var decoded = ZLinkEnvelopeCodec.DecodeBody(
                body,
                typeof(TReply),
                replyHeader.ContentType,
                codecs
            );
            return (TReply?)decoded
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
        ValidateReplyHeader(replyHeader, errorMessage, errorMessageArgument);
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

    private static void ValidateReplyHeader(
        ZLinkEnvelopeHeader replyHeader,
        string errorMessage,
        string? errorMessageArgument
    )
    {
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
    }
}

internal static class ZLinkEnvelopeErrorMapper
{
    public static Exception CreateException(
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
        if (ZLinkErrorWireNames.TryParse(header.ErrorCode, out var frameworkErrorKind))
            return new ZLinkFrameworkException(frameworkErrorKind, message) { Origin = origin };

        return header.ErrorCode switch
        {
            nameof(TaskCanceledException) => new TaskCanceledException(message),
            nameof(OperationCanceledException) => new OperationCanceledException(message),
            nameof(ZLinkActorHandoffRejectedException) => new ZLinkActorHandoffRejectedException(
                message
            ),
            _ => new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ProtocolError, message)
            {
                Origin = origin,
            },
        };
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
