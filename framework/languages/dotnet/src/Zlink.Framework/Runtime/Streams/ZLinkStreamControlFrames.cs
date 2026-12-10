using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Diagnostics;

namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkStreamControlFrames
{
    public static void SendProtocolError(ZLinkManagedStream stream)
    {
        ZLinkStreamFrameWriter.Write(
            stream,
            ZlinkStreamSessionClosingCodec.CreateHeader(),
            ZlinkStreamSessionClosingCodec.EncodeProtocolError().AsMemory(),
            "Could not submit the protocol-error session-closing control packet."
        );
    }

    public static void SendHeartbeatPing(ZLinkManagedStream stream)
    {
        var ping = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            ZlinkStreamControlProtocol.HeartbeatPingName,
            ZlinkStreamMetadata.Empty
        );
        ZLinkStreamFrameWriter.Write(
            stream,
            ping,
            ReadOnlySpan<byte>.Empty,
            "Stream heartbeat ping send failed."
        );
    }

    public static async ValueTask SendActorBoundAsync(
        IZLinkStream stream,
        ushort slot,
        string actorId,
        ushort bindingGeneration
    )
    {
        var actorIdBytes = System.Text.Encoding.UTF8.GetBytes(actorId);
        if (slot == 0 || actorIdBytes.Length is 0 or > byte.MaxValue)
            throw new InvalidOperationException("Actor binding control values are invalid.");
        var payload = new byte[
            ZlinkStreamControlProtocol.ActorBoundPrefixSize + actorIdBytes.Length
        ];
        payload[0] = ZlinkStreamControlProtocol.ActorControlVersion;
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(
            payload.AsSpan(
                ZlinkStreamControlProtocol.ActorSlotOffset,
                ZlinkStreamControlProtocol.ActorSlotSize
            ),
            slot
        );
        payload[ZlinkStreamControlProtocol.ActorIdLengthOffset] = checked(
            (byte)actorIdBytes.Length
        );
        actorIdBytes.CopyTo(payload.AsSpan(ZlinkStreamControlProtocol.ActorBoundPrefixSize));
        var generation = new byte[ZlinkStreamControlProtocol.ActorGenerationPayloadSize];
        generation[0] = ZlinkStreamControlProtocol.ActorControlVersion;
        payload
            .AsSpan(
                ZlinkStreamControlProtocol.ActorSlotOffset,
                ZlinkStreamControlProtocol.ActorSlotSize
            )
            .CopyTo(generation.AsSpan(ZlinkStreamControlProtocol.ActorSlotOffset));
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(
            generation.AsSpan(ZlinkStreamControlProtocol.ActorGenerationOffset),
            bindingGeneration
        );
        var boundSubmission = SendControlAsync(
                stream,
                ZlinkStreamControlProtocol.BoundControlName,
                payload,
                CancellationToken.None
            )
            .AsTask();
        var generationSubmission = SendControlAsync(
                stream,
                ZlinkStreamControlProtocol.GenerationControlName,
                generation,
                CancellationToken.None
            )
            .AsTask();
        await Task.WhenAll(boundSubmission, generationSubmission).ConfigureAwait(false);
    }

    public static async ValueTask SendActorUnboundAsync(
        IZLinkStream stream,
        ushort slot,
        CancellationToken cancellationToken
    )
    {
        if (slot == 0)
            throw new InvalidOperationException("Actor slot must not be zero.");
        var payload = new byte[ZlinkStreamControlProtocol.ActorUnboundPayloadSize];
        payload[0] = ZlinkStreamControlProtocol.ActorControlVersion;
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(
            payload.AsSpan(
                ZlinkStreamControlProtocol.ActorSlotOffset,
                ZlinkStreamControlProtocol.ActorSlotSize
            ),
            slot
        );
        await SendControlAsync(
                stream,
                ZlinkStreamControlProtocol.UnboundControlName,
                payload,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public static void Dispatch(
        ZLinkManagedStream stream,
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        ZLinkMessageFlowTracer flow
    )
    {
        if (header.Name == ZlinkStreamControlProtocol.HeartbeatPingName)
        {
            if (payload.Length != 0)
                LogIgnoredControl(stream, header.Name, payload.Length, flow);
            SendHeartbeatPong(stream);
            return;
        }

        if (header.Name == ZlinkStreamControlProtocol.HeartbeatPongName)
        {
            if (payload.Length != 0)
                LogIgnoredControl(stream, header.Name, payload.Length, flow);
            return;
        }

        if (
            header.Name == ZlinkStreamControlProtocol.BoundControlName
            || header.Name == ZlinkStreamControlProtocol.UnboundControlName
        )
            throw new InvalidOperationException("Unexpected stream actor control packet.");

        if (header.Name.StartsWith("$zlink.", StringComparison.Ordinal))
        {
            LogIgnoredControl(stream, header.Name, payload.Length, flow);
            return;
        }

        throw new InvalidOperationException("Unknown stream control packet.");
    }

    private static void LogIgnoredControl(
        ZLinkManagedStream stream,
        string name,
        int payloadLength,
        ZLinkMessageFlowTracer flow
    )
    {
        flow.LogDiagnostic(
            LogLevel.Debug,
            null,
            "Ignored STREAM control name={ControlName} payloadBytes={PayloadBytes} peerSessionRid={PeerSessionRid}",
            name,
            payloadLength,
            stream.RoutingId?.ToString()
        );
    }

    private static void SendHeartbeatPong(ZLinkManagedStream stream)
    {
        var pong = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            ZlinkStreamControlProtocol.HeartbeatPongName,
            ZlinkStreamMetadata.Empty
        );
        ZLinkStreamFrameWriter.Write(
            stream,
            pong,
            ReadOnlySpan<byte>.Empty,
            "Stream heartbeat pong send failed."
        );
    }

    private static ValueTask SendControlAsync(
        IZLinkStream stream,
        string name,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Control,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            name,
            ZlinkStreamMetadata.Empty
        );
        return ZLinkStreamFrameWriter.WriteAsync(stream, header, payload, cancellationToken);
    }
}

internal static class ZLinkStreamActorFrames
{
    /// <summary>
    ///     Re-encodes an actor's frame for one bound session: sets the session's actor slot and,
    ///     for an unreliable send, builds the header for that session's route in the same encode
    ///     (<see cref="ZLinkManagedStream.UnreliableHeader" />).
    /// </summary>
    internal static byte[] WithActorSlot(
        byte[] frame,
        ushort slot,
        (ZLinkManagedStream Stream, byte Channel, ushort BindingGeneration)? unreliable = null
    )
    {
        if (!ZLinkStreamFrameCodec.TryDecode(frame, out var headerBytes, out var payload))
            throw new InvalidOperationException("Actor STREAM frame is invalid.");
        var header = ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray()) with
        {
            ActorSlot = slot,
        };
        if (unreliable is { } route)
            header = route.Stream.UnreliableHeader(header, route.Channel, route.BindingGeneration);
        ReadOnlyMemory<byte> encoded;
        try
        {
            encoded = ZLinkStreamProtocolDefaults.EncodeHeader(header);
        }
        catch (ZlinkStreamException error)
            when (unreliable is not null
                && error.Error.Code == ZlinkStreamErrorCode.ValidationFailed
            )
        {
            throw ZLinkManagedStream.InvalidUnreliable(error);
        }
        return ZLinkStreamFrameCodec.Encode(encoded.Span, payload);
    }
}
