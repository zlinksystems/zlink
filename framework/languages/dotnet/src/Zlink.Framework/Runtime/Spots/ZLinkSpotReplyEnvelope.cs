namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkSpotReplyEnvelope
{
    public static IReadOnlyList<Message> EncodeActorJoinReplyParts(
        string channelName,
        string messageName,
        object? reply,
        Type? replyType,
        ZLinkCodecRegistryBuilder? codecs = null
    )
    {
        var replyHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            channelName,
            string.Empty,
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
        return ZLinkEnvelopeCodec.EncodeParts(replyHeader, reply, replyType, codecs);
    }

    public static IReadOnlyList<Message> EncodeResponseParts(
        string channelName,
        string messageName,
        string? correlationId,
        object? reply,
        Type? replyType,
        ZLinkCodecRegistryBuilder? codecs = null
    )
    {
        var replyHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            channelName,
            reply is AdmissionEnqueued or AdmissionReported or AdmissionPermitResult
                ? messageName + ".reply"
                : messageName,
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationId,
            null,
            null,
            null,
            null
        );
        return ZLinkEnvelopeCodec.EncodeParts(replyHeader, reply, replyType, codecs);
    }

    public static IReadOnlyList<Message> EncodeErrorParts(
        string channelName,
        ZLinkEnvelopeHeader request,
        Exception exception,
        bool forceFrameworkOrigin = false
    ) =>
        ZLinkEnvelopeCodec.EncodeParts(
            ZLinkChannelReplyWriter.CreateErrorHeader(
                channelName,
                request,
                exception,
                forceFrameworkOrigin
            ),
            null,
            null,
            null
        );

    public static IReadOnlyList<Message> EncodeProtocolErrorParts(
        string channelName,
        ZLinkEnvelopeHeader request,
        string message
    ) =>
        ZLinkEnvelopeCodec.EncodeParts(
            ZLinkChannelReplyWriter.CreateProtocolErrorHeader(channelName, request, message),
            null,
            null,
            null
        );
}
