using System.Buffers.Binary;
using System.Text;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal sealed class ZlinkStreamActors(
    IZlinkStreamConnectorInternal connector,
    ZlinkStreamConnectorCallbacks callbacks
)
{
    internal const string BoundControlName = ZlinkStreamControlProtocol.BoundControlName;
    internal const string UnboundControlName = ZlinkStreamControlProtocol.UnboundControlName;
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private readonly object _gate = new();
    private readonly LinkedList<ZlinkStreamActor> _actors = new();
    private readonly Dictionary<ushort, LinkedListNode<ZlinkStreamActor>> _bySlot = [];
    private readonly Dictionary<string, ZlinkStreamActor> _byId = new(StringComparer.Ordinal);
    private readonly ZlinkStreamHandlerList<
        Func<IZlinkStreamActor, CancellationToken, ValueTask>
    > _boundHandlers = new();
    private readonly ZlinkStreamHandlerList<
        Func<IZlinkStreamActor, CancellationToken, ValueTask>
    > _unboundHandlers = new();

    internal IReadOnlyList<IZlinkStreamActor> Snapshot()
    {
        lock (_gate)
            return _actors.Cast<IZlinkStreamActor>().ToArray();
    }

    internal IZlinkStreamActor? Find(string actorId)
    {
        if (string.IsNullOrWhiteSpace(actorId))
            throw new ArgumentException("Actor ID is required.", nameof(actorId));
        lock (_gate)
            return _byId.GetValueOrDefault(actorId);
    }

    internal IDisposable OnBound(Func<IZlinkStreamActor, CancellationToken, ValueTask> handler) =>
        _boundHandlers.Add(handler);

    internal IDisposable OnUnbound(Func<IZlinkStreamActor, CancellationToken, ValueTask> handler) =>
        _unboundHandlers.Add(handler);

    internal async ValueTask DispatchControlAsync(
        string name,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        if (name == BoundControlName)
        {
            var actor = Bind(payload.Span);
            await DispatchLifecycleAsync(_boundHandlers, actor, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (name == UnboundControlName)
        {
            var actor = Unbind(payload.Span);
            await DispatchLifecycleAsync(_unboundHandlers, actor, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        throw ZlinkStreamConnector.Error(
            ZlinkStreamErrorCode.FrameDecodeFailed,
            "Unknown Actor control packet."
        );
    }

    internal ZlinkStreamActor? FindSlot(ushort slot)
    {
        lock (_gate)
            return _bySlot.TryGetValue(slot, out var node) ? node.Value : null;
    }

    internal ZlinkStreamActor Resolve(ushort slot) =>
        FindSlot(slot)
        ?? throw ZlinkStreamConnector.Error(
            ZlinkStreamErrorCode.FrameDecodeFailed,
            $"Actor slot '{slot}' is not bound."
        );

    internal void SetBindingGeneration(ReadOnlySpan<byte> payload)
    {
        // Stream Connector §4.6: an unknown version, slot 0, generation 0, a slot missing from the
        // table, or a length mismatch is a decode error.
        if (
            payload.Length != ZlinkStreamControlProtocol.ActorGenerationPayloadSize
            || payload[0] != ZlinkStreamControlProtocol.ActorControlVersion
        )
            throw DecodeError("Actor generation control payload is invalid.");

        var slot = BinaryPrimitives.ReadUInt16BigEndian(
            payload[ZlinkStreamControlProtocol.ActorSlotOffset..]
        );
        var generation = BinaryPrimitives.ReadUInt16BigEndian(
            payload[ZlinkStreamControlProtocol.ActorGenerationOffset..]
        );
        if (slot == 0 || generation == 0)
            throw DecodeError("Actor generation control payload is invalid.");
        lock (_gate)
        {
            if (!_bySlot.TryGetValue(slot, out var node))
                throw DecodeError($"Actor slot '{slot}' is not bound.");
            node.Value.SetBindingGeneration(generation);
        }
    }

    internal async ValueTask ConnectionEndedAsync()
    {
        ZlinkStreamActor[] actors;
        lock (_gate)
        {
            actors = _actors.ToArray();
            _actors.Clear();
            _bySlot.Clear();
            _byId.Clear();
            foreach (var actor in actors)
                actor.Close();
        }

        foreach (var actor in actors)
            await DispatchLifecycleAsync(_unboundHandlers, actor, CancellationToken.None)
                .ConfigureAwait(false);
    }

    private ZlinkStreamActor Bind(ReadOnlySpan<byte> payload)
    {
        if (
            payload.Length < ZlinkStreamControlProtocol.ActorBoundMinimumSize
            || payload[0] != ZlinkStreamControlProtocol.ActorControlVersion
        )
            throw DecodeError("Actor bound control payload is invalid.");
        var slot = BinaryPrimitives.ReadUInt16BigEndian(
            payload.Slice(
                ZlinkStreamControlProtocol.ActorSlotOffset,
                ZlinkStreamControlProtocol.ActorSlotSize
            )
        );
        var idLength = payload[ZlinkStreamControlProtocol.ActorIdLengthOffset];
        if (
            slot == 0
            || idLength == 0
            || payload.Length != ZlinkStreamControlProtocol.ActorBoundPrefixSize + idLength
        )
            throw DecodeError("Actor bound control payload is invalid.");

        string actorId;
        try
        {
            actorId = StrictUtf8.GetString(
                payload.Slice(ZlinkStreamControlProtocol.ActorBoundPrefixSize, idLength)
            );
        }
        catch (DecoderFallbackException error)
        {
            throw DecodeError("Actor id is not valid UTF-8.", error);
        }

        lock (_gate)
        {
            if (_bySlot.ContainsKey(slot) || _byId.ContainsKey(actorId))
                throw DecodeError("Actor bound control duplicates an open binding.");
            var actor = new ZlinkStreamActor(connector, actorId, slot, callbacks.HandlerRegistered);
            _bySlot.Add(slot, _actors.AddLast(actor));
            _byId.Add(actorId, actor);
            return actor;
        }
    }

    private ZlinkStreamActor Unbind(ReadOnlySpan<byte> payload)
    {
        if (
            payload.Length != ZlinkStreamControlProtocol.ActorUnboundPayloadSize
            || payload[0] != ZlinkStreamControlProtocol.ActorControlVersion
        )
            throw DecodeError("Actor unbound control payload is invalid.");
        var slot = BinaryPrimitives.ReadUInt16BigEndian(
            payload.Slice(
                ZlinkStreamControlProtocol.ActorSlotOffset,
                ZlinkStreamControlProtocol.ActorSlotSize
            )
        );
        if (slot == 0)
            throw DecodeError("Actor unbound control payload is invalid.");

        lock (_gate)
        {
            if (!_bySlot.Remove(slot, out var node))
                throw DecodeError("Actor unbound control names an unknown slot.");
            var actor = node.Value;
            _actors.Remove(node);
            _byId.Remove(actor.ActorId);
            actor.Close();
            return actor;
        }
    }

    private async ValueTask DispatchLifecycleAsync(
        ZlinkStreamHandlerList<Func<IZlinkStreamActor, CancellationToken, ValueTask>> handlers,
        IZlinkStreamActor actor,
        CancellationToken cancellationToken
    )
    {
        foreach (var registration in handlers.Snapshot())
        {
            if (registration.IsRemoved)
                continue;
            await callbacks
                .DispatchUserCallbackAsync(
                    token => registration.Handler(actor, token),
                    cancellationToken,
                    isLive: () => !registration.IsRemoved
                )
                .ConfigureAwait(false);
        }
    }

    private static ZlinkStreamException DecodeError(string message, Exception? error = null) =>
        ZlinkStreamConnector.Error(ZlinkStreamErrorCode.FrameDecodeFailed, message, error);
}

internal interface IZlinkStreamActorRuntime : IZlinkStreamActor
{
    ZlinkStreamConnectorOptions Options { get; }
}

internal sealed class ZlinkStreamActor(
    IZlinkStreamConnectorInternal connector,
    string actorId,
    ushort slot,
    Action? handlerRegistered = null
) : IZlinkStreamActorRuntime
{
    private readonly ZlinkStreamTypedHandlerRegistry _handlers = new();
    private int _bound = 1;
    private int _bindingGeneration = -1;

    public string ActorId { get; } = actorId;

    public bool IsBound => Volatile.Read(ref _bound) != 0;

    public ZlinkStreamConnectorOptions Options => connector.Options;

    internal ushort Slot => slot;

    internal ushort? BindingGeneration
    {
        get
        {
            var generation = Volatile.Read(ref _bindingGeneration);
            return generation == -1 ? null : (ushort)generation;
        }
    }

    internal void SetBindingGeneration(ushort generation) =>
        Volatile.Write(ref _bindingGeneration, generation);

    internal ushort GetUnreliableBindingGeneration() =>
        IsBound && BindingGeneration is { } generation
            ? generation
            : throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                $"Actor '{ActorId}' has no current UDP binding generation."
            );

    public IZlinkStreamSendCall Send(ZlinkStreamEncodedPayload payload) =>
        new ZlinkStreamSendBuilder(connector, ResolveName(payload), payload, this);

    public IZlinkStreamRequestCall Request(ZlinkStreamEncodedPayload payload) =>
        new ZlinkStreamRequestBuilder(
            connector,
            ResolveName(payload),
            payload,
            CurrentSlot,
            ActorId
        );

    public IDisposable On(
        string name,
        Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask> handler
    )
    {
        if (handler is null)
            throw new ArgumentNullException(nameof(handler));
        ZlinkStreamConnector.ValidateName(name);
        var registration = _handlers.Add(name, handler);
        // Packets of this Actor already queued may now have a handler (spec §5.6, §10).
        handlerRegistered?.Invoke();
        return registration;
    }

    internal IReadOnlyList<ZlinkStreamTypedHandlerRegistry.TypedHandler> Handlers(string name) =>
        IsBound
            ? _handlers.Snapshot(name)
            : Array.Empty<ZlinkStreamTypedHandlerRegistry.TypedHandler>();

    internal void Close() => Volatile.Write(ref _bound, 0);

    internal ushort? CurrentSlot()
    {
        if (!IsBound)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                $"Actor '{ActorId}' is no longer bound."
            );
        return slot;
    }

    private string? ResolveName(ZlinkStreamEncodedPayload payload) =>
        payload.MessageType is { } type ? connector.Options.NameResolver.Resolve(type) : null;
}
