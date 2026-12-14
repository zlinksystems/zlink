using System.Globalization;
using System.Text.Json;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal readonly record struct ZlinkStreamUnreliableDrops(
    ulong StaleSequence,
    ulong InvalidFrame,
    ulong OversizedFrame,
    ulong DiscardedByLegacyPoll,
    ulong ReceiveQueueFull,
    long InvalidKind,
    long AdmissionPush,
    long UnknownActorSlot,
    long ActorGenerationUnavailable,
    long BindingGenerationMismatch
);

internal sealed class ZlinkStreamReceiveDispatcher(
    ZlinkStreamHeaderCodec headerCodec,
    ZlinkStreamPendingRequests pending,
    ZlinkStreamTypedHandlerRegistry typedHandlers,
    ZlinkStreamReceivedMessages receivedMessages,
    ZlinkStreamFrameSender frameSender,
    ZlinkStreamConnectorCallbacks callbacks,
    ZlinkStreamActors actors,
    Func<ZlinkStreamCloseReason, string?, CancellationToken, ValueTask> closeFromServer,
    ZlinkStreamRequestClock? requestClock = null,
    ZlinkStreamAdmissionQueue? admissionQueue = null
)
{
    internal const string RetryAfterMetadataKey = "$zlink.admission.retryAfterMs";

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private long _invalidKind;
    private long _admissionPush;
    private long _unknownActorSlot;
    private long _actorGenerationUnavailable;
    private long _bindingGenerationMismatch;

    internal ZlinkStreamUnreliableDrops GetUnreliableDropCounts(ZlinkUdpReceiveDrops native) =>
        new(
            native.StaleSequence,
            native.InvalidFrame,
            native.OversizedFrame,
            native.DiscardedByLegacyPoll,
            native.ReceiveQueueFull,
            Interlocked.Read(ref _invalidKind),
            Interlocked.Read(ref _admissionPush),
            Interlocked.Read(ref _unknownActorSlot),
            Interlocked.Read(ref _actorGenerationUnavailable),
            Interlocked.Read(ref _bindingGenerationMismatch)
        );

    public async ValueTask DispatchPacketAsync(
        ZlinkStreamFrame frame,
        CancellationToken cancellationToken
    )
    {
        var header = headerCodec.Decode(frame.Header, captureFlow: false);
        if (header.Kind == ZlinkStreamMessageKind.Unreliable)
        {
            // An Unreliable (kind 6) packet goes to the Send handlers with the same unreliable
            // metadata a UDP packet carries in its Core prefix; there is no sequence to compare
            // (stream-connector spec §5.1, §5.6).
            frame = frame with
            {
                UdpInfo = new ZlinkUdpPacketInfo(header.Channel, 0, header.BindingGeneration),
            };
            header = header with
            {
                Kind = ZlinkStreamMessageKind.Send,
                Channel = 0,
                BindingGeneration = 0,
            };
        }
        ZlinkStreamActor? actor = null;
        if (frame.UdpInfo is { } info && !AcceptUnreliable(header, info, out actor))
            return;

        if (header.Kind == ZlinkStreamMessageKind.Control)
        {
            await DispatchControlAsync(header, frame.Payload, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (
            header.Kind == ZlinkStreamMessageKind.Send
            && ZlinkStreamAdmissionQueue.IsPush(header.Name)
        )
        {
            if (admissionQueue is { HasWaiters: true })
            {
                var inbound = (requestClock ?? ZlinkStreamRequestClock.System).Now;
                ReadOnlyMemory<byte> queuePayload;
                try
                {
                    queuePayload = frameSender.DecompressIfNeeded(header, frame.Payload);
                }
                catch (ZlinkStreamException failure)
                    when (failure.Error.Code == ZlinkStreamErrorCode.DecompressionFailed)
                {
                    queuePayload = default;
                }
                await admissionQueue
                    .OnSendAsync(header, queuePayload, inbound)
                    .ConfigureAwait(false);
            }
            return;
        }

        if (frame.UdpInfo is null && header.ActorSlot is { } actorSlot)
            actor = actors.Resolve(actorSlot);

        var receivedAt = header.Kind
            is ZlinkStreamMessageKind.Response
                or ZlinkStreamMessageKind.Error
            ? (requestClock ?? ZlinkStreamRequestClock.System).Now
            : default;

        if (header.Kind == ZlinkStreamMessageKind.Response)
        {
            var request = pending.TakeReply(header);
            if (request is null)
                return;

            ReadOnlyMemory<byte> decoded;
            try
            {
                decoded = frameSender.DecompressIfNeeded(header, frame.Payload);
            }
            catch (ZlinkStreamException failure)
            {
                await request
                    .DispatchReplyAsync(
                        new ZlinkStreamPendingCompletion(
                            header,
                            frame,
                            failure.Error.Code == ZlinkStreamErrorCode.DecompressionFailed
                                ? failure.Error
                                : new ZlinkStreamError(
                                    ZlinkStreamErrorCode.Disconnected,
                                    "Connection ended before the reply completed."
                                ),
                            receivedAt
                        )
                    )
                    .ConfigureAwait(false);
                if (failure.Error.Code != ZlinkStreamErrorCode.DecompressionFailed)
                    throw;
                return;
            }

            await request
                .DispatchReplyAsync(
                    new ZlinkStreamPendingCompletion(
                        header,
                        frame with
                        {
                            Payload = decoded,
                        },
                        null,
                        receivedAt
                    )
                )
                .ConfigureAwait(false);
            return;
        }

        // The receive path decompresses every payload here, once. A payload that does not
        // decompress fails only its packet - the pending request it answers, or else the
        // error event - and the connection stays (stream-connector spec §9).
        ReadOnlyMemory<byte> payload;
        try
        {
            payload = frameSender.DecompressIfNeeded(header, frame.Payload);
        }
        catch (ZlinkStreamException failure)
            when (failure.Error.Code == ZlinkStreamErrorCode.DecompressionFailed)
        {
            var request = pending.TakeReply(header);
            if (request is not null)
                await request
                    .DispatchReplyAsync(
                        new ZlinkStreamPendingCompletion(header, frame, failure.Error, receivedAt)
                    )
                    .ConfigureAwait(false);
            else
                await callbacks
                    .PublishErrorAsync(failure.Error, cancellationToken)
                    .ConfigureAwait(false);
            return;
        }

        frame = frame with { Payload = payload };
        if (header.Kind == ZlinkStreamMessageKind.Error)
        {
            var error = ParseErrorPayload(frame.Payload, out var remoteCode);
            var request = pending.TakeReply(header);
            if (request is not null)
            {
                int? retryAfterMs = null;
                var queueRequired = false;
                if (remoteCode == "unavailable")
                {
                    var hasQueue = header.Metadata.TryGet(
                        ZlinkStreamAdmissionQueue.RequiredKey,
                        out var required
                    );
                    var hasRetry = header.Metadata.TryGet(
                        RetryAfterMetadataKey,
                        out var retryAfter
                    );
                    if (hasQueue)
                    {
                        if (required == "1" && !hasRetry)
                            queueRequired = true;
                        else
                            error = new ZlinkStreamError(
                                ZlinkStreamErrorCode.FrameDecodeFailed,
                                "Invalid authentication admission queue metadata."
                            );
                    }
                    else if (hasRetry)
                    {
                        if (
                            int.TryParse(
                                retryAfter,
                                NumberStyles.None,
                                CultureInfo.InvariantCulture,
                                out var delay
                            )
                            && retryAfter == delay.ToString(CultureInfo.InvariantCulture)
                        )
                            retryAfterMs = delay;
                        else
                            error = new ZlinkStreamError(
                                ZlinkStreamErrorCode.FrameDecodeFailed,
                                "Invalid authentication admission retry delay."
                            );
                    }
                }
                await request
                    .DispatchReplyAsync(
                        new ZlinkStreamPendingCompletion(
                            header,
                            frame,
                            error,
                            receivedAt,
                            retryAfterMs,
                            queueRequired
                        )
                    )
                    .ConfigureAwait(false);
            }
            else
                await callbacks.PublishErrorAsync(error, cancellationToken).ConfigureAwait(false);
            return;
        }

        await DispatchTypedHandlersAsync(header, frame.Payload, actor, cancellationToken)
            .ConfigureAwait(false);
    }

    private bool AcceptUnreliable(
        ZlinkStreamHeader header,
        ZlinkUdpPacketInfo info,
        out ZlinkStreamActor? actor
    )
    {
        actor = null;
        if (header.Kind != ZlinkStreamMessageKind.Send)
            return Drop(ref _invalidKind);
        if (ZlinkStreamAdmissionQueue.IsPush(header.Name))
            return Drop(ref _admissionPush);

        ushort generation = 0;
        if (header.ActorSlot is { } slot)
        {
            actor = actors.FindSlot(slot);
            if (actor is null)
                return Drop(ref _unknownActorSlot);
            if (actor.BindingGeneration is not { } bindingGeneration)
                return Drop(ref _actorGenerationUnavailable);
            generation = bindingGeneration;
        }

        return info.BindingGeneration == generation || Drop(ref _bindingGenerationMismatch);
    }

    private static bool Drop(ref long counter)
    {
        Interlocked.Increment(ref counter);
        return false;
    }

    private async ValueTask DispatchControlAsync(
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        if (header.Name == ZlinkStreamSessionClosingCodec.ControlName)
        {
            var closing = ZlinkStreamSessionClosingCodec.Decode(payload.Span);
            await closeFromServer(closing.Reason, closing.Diagnostic, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (
            header.Name
            is ZlinkStreamActors.BoundControlName
                or ZlinkStreamActors.UnboundControlName
        )
        {
            await actors
                .DispatchControlAsync(header.Name, payload, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (header.Name == ZlinkStreamControlProtocol.GenerationControlName)
        {
            actors.SetBindingGeneration(payload.Span);
            return;
        }

        if (header.Name == ZlinkStreamConnector.HeartbeatPingName)
        {
            await frameSender
                .SendHeartbeatAsync(pong: true, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (header.Name == ZlinkStreamConnector.HeartbeatPongName)
            return;

        if (header.Name.StartsWith("$zlink.", StringComparison.Ordinal))
            return;

        throw ZlinkStreamConnector.Error(
            ZlinkStreamErrorCode.FrameDecodeFailed,
            "Unknown control packet."
        );
    }

    private async ValueTask DispatchTypedHandlersAsync(
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        ZlinkStreamActor? actor,
        CancellationToken cancellationToken
    )
    {
        var payloadObject = new ZlinkStreamEncodedPayload(header.Codec, payload);
        var message = new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(
            header.Name,
            header.Metadata,
            payloadObject,
            actor?.ActorId
        );

        // The packet enters the receive queue and is counted in the same step that hands it
        // to the dispatch mode, so a counted message is already observable to Dispatch and
        // WaitFor (spec §10). Its handlers - the connector's and, for a packet of an Actor,
        // that Actor handle's - are decided when it is dispatched (spec §5.6, §7).
        var entry = new MessageEntry(message, typedHandlers, actor, receivedMessages, callbacks);
        await callbacks
            .DispatchEntriesAsync([entry], cancellationToken, () => receivedMessages.Record(entry))
            .ConfigureAwait(false);
    }

    /// <summary>
    ///     A received packet in the dispatch queue. It goes to the handlers registered when
    ///     it is dispatched; with none it stays queued, and a wait may take it meanwhile.
    /// </summary>
    private sealed class MessageEntry(
        ZlinkStreamMessage<ZlinkStreamEncodedPayload> message,
        ZlinkStreamTypedHandlerRegistry handlers,
        ZlinkStreamActor? actor,
        ZlinkStreamReceivedMessages receivedMessages,
        ZlinkStreamConnectorCallbacks callbacks
    ) : ZlinkStreamReceivedMessages.ReceiveEntry(message)
    {
        public override int PendingCallbacks =>
            Node is { } node && receivedMessages.IsUnread(node)
                ? Registered(node.Value.Message.Name).Count
                : 0;

        public override Func<CancellationToken, ValueTask>? Take(out bool keep)
        {
            var node = Node!;
            var registered = Registered(node.Value.Message.Name);
            if (registered.Count == 0)
            {
                keep = receivedMessages.IsUnread(node);
                return null;
            }

            keep = false;
            if (!receivedMessages.TryTake(node))
                return null;

            var message = node.Value.Message;
            return async token =>
            {
                foreach (var handler in registered)
                    await callbacks
                        .InvokeUserCallbackInlineAsync(t => handler.Invoke(message, t), token)
                        .ConfigureAwait(false);
            };
        }

        /// <summary>The connector handlers, then the Actor handle handlers, registered now.</summary>
        private IReadOnlyList<ZlinkStreamTypedHandlerRegistry.TypedHandler> Registered(string name)
        {
            var connectorHandlers = handlers.Snapshot(name);
            if (actor is null)
                return connectorHandlers;
            var actorHandlers = actor.Handlers(name);
            if (actorHandlers.Count == 0)
                return connectorHandlers;
            return [.. connectorHandlers, .. actorHandlers];
        }
    }

    private static ZlinkStreamError ParseErrorPayload(
        ReadOnlyMemory<byte> payload,
        out string? code
    )
    {
        code = null;
        try
        {
            var dto = JsonSerializer.Deserialize<WireError>(payload.Span, JsonOptions);
            if (dto is null || string.IsNullOrWhiteSpace(dto.Code) || dto.Message is null)
                throw new JsonException("Remote stream error code and message are required.");
            code = dto.Code;
            return new ZlinkStreamError(
                ZlinkStreamErrorCode.RemoteError,
                string.IsNullOrWhiteSpace(dto.Message) ? dto.Code : $"{dto.Code}: {dto.Message}"
            );
        }
        catch (Exception ex)
        {
            return new ZlinkStreamError(
                ZlinkStreamErrorCode.FrameDecodeFailed,
                "Remote stream error payload could not be decoded.",
                ex
            );
        }
    }

    private sealed record WireError(string? Code, string? Message);
}
