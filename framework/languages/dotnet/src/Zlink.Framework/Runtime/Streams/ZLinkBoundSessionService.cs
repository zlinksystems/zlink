using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkBoundSessionService(ZLinkFrameworkRuntime runtime)
    : IZLinkBoundSessionService
{
    public IZLinkBoundSession Create(ZLinkActorRuntimeState state) =>
        new ZLinkBoundSession(this, state.ActorId, state);

    internal IZLinkBoundSession Create(string actorId)
    {
        runtime.TryGetActorState(actorId, out var state);
        return new ZLinkBoundSession(this, actorId, state);
    }

    public async ValueTask DisconnectAsync(
        string actorId,
        ZLinkActorRuntimeState? retainedState,
        CancellationToken cancellationToken = default
    )
    {
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        cancellationToken.ThrowIfCancellationRequested();
        var route = ResolveSessionRoute(actorId, retainedState, close: true);
        await runtime
            .CloseActorBoundSessionAsync(actorId, route, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SubmitBoundSessionAsync<TMessage>(
        string actorId,
        ZLinkActorRuntimeState? retainedState,
        string? packetName,
        IReadOnlyDictionary<string, string> metadata,
        TMessage message,
        byte? unreliableChannel,
        CancellationToken cancellationToken
    )
    {
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        cancellationToken.ThrowIfCancellationRequested();
        var route = ResolveSessionRoute(actorId, retainedState, close: false);
        if (route.SessionRid.IsEmpty || route.BindingGeneration == 0)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"No Session route is ready for actor '{actorId}'.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        // A native binding can outlive its Framework delivery path. Remember a
        // selected local entry before invoking application serialization.
        var selectedLocalBinding =
            unreliableChannel.HasValue
            && ZLinkActorBoundSessionBindingToken.IsNative(route.BindingToken)
            && await runtime
                .GetSessionActorBindingAsync(actorId, route.BindingToken)
                .ConfigureAwait(false)
                is { } entry
            && entry.BindingGeneration == route.BindingGeneration
            && entry.ObjectGeneration == route.ObjectGeneration;
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        var frame = CreateBoundSessionFrame(
            packetName,
            metadata,
            message,
            runtime.Registration.Codecs
        );
        var result = await SubmitFrameAsync(
                actorId,
                route,
                frame,
                unreliableChannel,
                selectedLocalBinding,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result.Status == ZLinkOneWaySubmitStatus.Submitted)
            TraceSent(actorId, packetName, frame, route.SessionRid);
        return result;
    }

    private void TraceSent(string actorId, string? packetName, byte[] frame, RoutingId sessionRid)
    {
        if (!runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Sent))
            return;
        if (!ZLinkStreamFrameCodec.TryDecode(frame, out var headerBytes, out _))
            throw new InvalidOperationException("Actor bound session frame is invalid.");

        var header = ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray());
        runtime.Flow.Trace(
            new ZLinkMessageFlowEvent(
                ZLinkMessageFlowOutcome.Sent,
                ZLinkDispatchErrorSurface.StreamSession,
                ZLinkDispatchMessageKind.Send,
                packetName,
                CorrelationId: header.CorrelationId,
                ActorId: actorId
            )
            {
                StreamSessionId = sessionRid.ToHex(),
            }
        );
    }

    private async ValueTask<ZLinkOneWaySubmitResult> SubmitFrameAsync(
        string actorId,
        ZLinkActorBoundSession route,
        byte[] frame,
        byte? unreliableChannel,
        bool selectedLocalBinding,
        CancellationToken cancellationToken
    )
    {
        using var message = Message.From(frame);
        var shutdown = runtime.BoundSessionShutdownToken;
        using var terminal = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            shutdown
        );
        try
        {
            return await runtime
                .SendActorBoundSessionIfCurrentAsync(
                    actorId,
                    route.BindingToken,
                    [message],
                    terminal.Token,
                    unreliableChannel,
                    selectedLocalBinding
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
    }

    public ValueTask ResetAsync() => ValueTask.CompletedTask;

    private ZLinkActorBoundSession ResolveSessionRoute(
        string actorId,
        ZLinkActorRuntimeState? retainedState,
        bool close
    )
    {
        // Teardown removes the registry entry. A retained handle can still
        // read the completed lifecycle from the Actor state it came from.
        var state = runtime.TryGetActorState(actorId, out var current) ? current : retainedState;
        var (route, failure) =
            state?.ResolveBoundSessionPush(close) ?? (null, ZLinkFrameworkErrorKind.NotFound);
        if (route is { } binding)
            return binding;
        throw failure switch
        {
            ZLinkFrameworkErrorKind.NotFound => new ZLinkFrameworkException(
                failure,
                $"Actor '{actorId}' was not found.",
                ZLinkRetryAdvice.DoNotRetry
            ),
            ZLinkFrameworkErrorKind.Unavailable => new ZLinkFrameworkException(
                failure,
                $"Actor '{actorId}' no longer owns its execution.",
                ZLinkRetryAdvice.RetryAfterBackoff
            ),
            _ => new ZLinkFrameworkException(
                failure,
                $"Actor '{actorId}' has no current bound session.",
                close ? ZLinkRetryAdvice.DoNotRetry : ZLinkRetryAdvice.RetryAfterBackoff
            ),
        };
    }

    private static byte[] CreateBoundSessionFrame<TPayload>(
        string? packetName,
        IReadOnlyDictionary<string, string> metadata,
        TPayload payload,
        ZLinkCodecRegistryBuilder codecs
    )
    {
        var encoded = ZLinkStreamPacketPayloadCodec.Encode(
            payload,
            payload?.GetType() ?? typeof(TPayload),
            codecs
        );
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            encoded.Codec,
            MetadataFlags(metadata),
            null,
            packetName ?? throw new InvalidOperationException("Packet name is required."),
            ToStreamMetadata(metadata),
            ZlinkStreamCorrelation.Next()
        );
        return ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            encoded.Payload.Span
        );
    }

    private static ZlinkStreamHeaderFlags MetadataFlags(
        IReadOnlyDictionary<string, string> metadata
    )
    {
        return metadata.Count == 0
            ? ZlinkStreamHeaderFlags.None
            : ZlinkStreamHeaderFlags.HasMetadata;
    }

    private static ZlinkStreamMetadata ToStreamMetadata(
        IReadOnlyDictionary<string, string> metadata
    )
    {
        var values = ZlinkStreamMetadata.Empty;
        foreach (var (key, value) in metadata)
            values = values.With(key, value);

        return values;
    }
}

internal sealed class ZLinkBoundSession(
    ZLinkBoundSessionService service,
    string actorId,
    ZLinkActorRuntimeState? retainedState
) : IZLinkBoundSession
{
    public IZLinkBoundSessionSendCall Send<TMessage>(TMessage message)
    {
        return new ZLinkBoundSessionSendCall<TMessage>(service, actorId, retainedState, message);
    }

    public ValueTask DisconnectAsync(CancellationToken cancellationToken = default)
    {
        return service.DisconnectAsync(actorId, retainedState, cancellationToken);
    }
}

internal sealed class ZLinkBoundSessionSendCall<TMessage>(
    ZLinkBoundSessionService service,
    string actorId,
    ZLinkActorRuntimeState? retainedState,
    TMessage message
) : IZLinkBoundSessionSendCall
{
    private readonly Dictionary<string, string> _metadata = new(StringComparer.Ordinal);
    private ZLinkOneWayCallGate _submission = new("Bound session send");
    private byte? _unreliableChannel;

    public IZLinkBoundSessionSendCall Unreliable(byte channel)
    {
        _unreliableChannel = channel;
        return this;
    }

    public IZLinkBoundSessionSendCall Metadata(string key, string value)
    {
        _metadata[key] = value;
        return this;
    }

    public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        foreach (var (key, value) in metadata.Values)
            _metadata[key] = value;
        return this;
    }

    public ValueTask Async()
    {
        var cancellationToken = CancellationToken.None;
        _submission.Claim();
        return service
            .SubmitBoundSessionAsync(
                actorId,
                retainedState,
                ZLinkMessageNameResolver.ResolveFromMessage(message),
                _metadata,
                message,
                _unreliableChannel,
                cancellationToken
            )
            .EnsureAcceptedAsync("Bound session send");
    }
}
