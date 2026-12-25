using Systems.Zlink.Stream.Connector.Runtime;

namespace Zlink.Framework.Runtime.Streams;

internal abstract class ZLinkSessionStreamCallBase<TMessage>(
    ZLinkSessionContext context,
    TMessage message
)
{
    private ZLinkCallSubmissionGate _submission = new("Session operation");

    private readonly ZLinkStreamSendBuilder<TMessage> _builder = new(
        message,
        context.Codecs,
        context.CompressionCodec
    );

    public ZLinkSessionStreamCallBase<TMessage> Metadata(string key, string value)
    {
        _builder.AddMetadata(key, value);
        return this;
    }

    public ZLinkSessionStreamCallBase<TMessage> Metadata(ZLinkMessageMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        foreach (var (key, value) in metadata.Values)
            _builder.AddMetadata(key, value);
        return this;
    }

    public ZLinkSessionStreamCallBase<TMessage> Compress()
    {
        _builder.EnableCompression();
        return this;
    }

    protected void ClaimSubmission() => _submission.Claim();

    protected async ValueTask<ZLinkOneWaySubmitResult> ExecuteAsync(byte? unreliableChannel = null)
    {
        if (unreliableChannel is not null && _builder.CompressionEnabled)
            throw new ArgumentException(
                "A session unreliable send cannot be compressed.",
                nameof(unreliableChannel)
            );

        // An unreliable send on a Core-backed stream builds its header for that connection's
        // route here, once: Send on UDP, Unreliable (kind 6) on TCP, TLS, WS, WSS and IPC.
        var route = unreliableChannel is not null ? context.ManagedStream : null;
        Message frame;
        ZlinkStreamHeader header;
        try
        {
            frame = _builder.Build(
                (codec, flags, messageName, metadata) =>
                {
                    var created = CreateHeader(
                        codec,
                        flags,
                        messageName,
                        metadata,
                        context.CurrentDispatchContext
                    );
                    return route is null
                        ? created
                        : route.UnreliableHeader(created, unreliableChannel!.Value, 0);
                },
                context.Runtime.Flow,
                new ZLinkOutboundMessage(
                    ZLinkDispatchErrorSurface.StreamSession,
                    MessageKind,
                    _builder.MessageName,
                    SessionRid: context.RoutingId ?? default,
                    CorrelationId: CorrelationId(context.CurrentDispatchContext)
                ),
                out header
            );
        }
        catch (ZlinkStreamException error)
            when (route is not null && error.Error.Code == ZlinkStreamErrorCode.ValidationFailed)
        {
            throw ZLinkManagedStream.InvalidUnreliable(error);
        }
        var result = await context
            .SubmitAsync(frame, header, unreliableChannel, bindingGeneration: 0)
            .ConfigureAwait(false);
        if (result.Status == ZLinkOneWaySubmitStatus.Submitted)
            context.TraceWritten(header);
        return result;
    }

    protected abstract ZLinkDispatchMessageKind MessageKind { get; }

    // A push gets its own id with its header, after the payload is encoded.
    protected virtual string? CorrelationId(ZLinkSessionDispatchContext? currentDispatch) => null;

    protected abstract ZlinkStreamHeader CreateHeader(
        ZlinkStreamCodec codec,
        ZlinkStreamHeaderFlags flags,
        string messageName,
        ZlinkStreamMetadata metadata,
        ZLinkSessionDispatchContext? currentDispatch
    );
}

internal sealed class ZLinkSessionSendCall<TMessage>(ZLinkSessionContext context, TMessage message)
    : ZLinkSessionStreamCallBase<TMessage>(context, message),
        IZLinkSessionSendCall
{
    private byte? _unreliableChannel;

    public IZLinkSessionSendCall Unreliable(byte channel)
    {
        _unreliableChannel = channel;
        return this;
    }

    IZLinkSessionSendCall IZLinkMetadataCall<IZLinkSessionSendCall>.Metadata(
        string key,
        string value
    )
    {
        return (IZLinkSessionSendCall)Metadata(key, value);
    }

    IZLinkSessionSendCall IZLinkMetadataCall<IZLinkSessionSendCall>.Metadata(
        ZLinkMessageMetadata metadata
    )
    {
        return (IZLinkSessionSendCall)Metadata(metadata);
    }

    IZLinkSessionSendCall IZLinkSessionSendCall.Compress()
    {
        return (IZLinkSessionSendCall)Compress();
    }

    public ValueTask Async()
    {
        ClaimSubmission();
        return ExecuteAsync(_unreliableChannel).EnsureAcceptedAsync("Session send");
    }

    protected override ZLinkDispatchMessageKind MessageKind => ZLinkDispatchMessageKind.Send;

    protected override ZlinkStreamHeader CreateHeader(
        ZlinkStreamCodec codec,
        ZlinkStreamHeaderFlags flags,
        string messageName,
        ZlinkStreamMetadata metadata,
        ZLinkSessionDispatchContext? currentDispatch
    )
    {
        _ = currentDispatch;
        return new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            codec,
            flags,
            null,
            messageName,
            metadata,
            ZlinkStreamCorrelation.Next()
        );
    }
}

internal sealed class ZLinkSessionReplyCall<TMessage>(ZLinkSessionContext context, TMessage message)
    : ZLinkSessionStreamCallBase<TMessage>(context, message),
        IZLinkSessionReplyCall
{
    IZLinkSessionReplyCall IZLinkSessionReplyCall.Compress()
    {
        return (IZLinkSessionReplyCall)Compress();
    }

    public ValueTask Async()
    {
        ClaimSubmission();
        return ExecuteAsync().EnsureAcceptedAsync("Session reply");
    }

    protected override ZLinkDispatchMessageKind MessageKind => ZLinkDispatchMessageKind.Response;

    protected override string? CorrelationId(ZLinkSessionDispatchContext? currentDispatch) =>
        (currentDispatch?.RuntimeState as ZlinkStreamHeader)?.CorrelationId;

    protected override ZlinkStreamHeader CreateHeader(
        ZlinkStreamCodec codec,
        ZlinkStreamHeaderFlags flags,
        string messageName,
        ZlinkStreamMetadata metadata,
        ZLinkSessionDispatchContext? currentDispatch
    )
    {
        if (
            currentDispatch?.RuntimeState is not ZlinkStreamHeader header
            || header.RequestSeq is not { } requestSeq
        )
            throw new InvalidOperationException(
                "Reply is only available while handling a request packet."
            );
        if (!currentDispatch.TryClaimReply())
            throw new InvalidOperationException("The reply token has already been used.");

        return ZLinkStreamReplyHeaders.CreateForRequest(
            header,
            ZlinkStreamMessageKind.Response,
            codec,
            flags,
            requestSeq,
            metadata
        );
    }
}
