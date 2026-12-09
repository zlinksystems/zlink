// SPDX-License-Identifier: MPL-2.0

namespace Systems.Zlink;

/// <summary>
///     Contract for a STREAM socket: exchanges framed packets with raw TCP peers.
/// </summary>
public interface IStreamSocket : IReceivingMessageSocket
{
    /// <summary>
    ///     Begins an exact-target STREAM send. Its asynchronous terminal completes
    ///     immediately on admission; after backpressure it waits for the matching
    ///     WRITABLE token and retries the retained packet.
    /// </summary>
    SendOperation Send(RoutingId routingId);

    /// <summary>
    ///     Gets the STREAM-specific typed options facade.
    /// </summary>
    new StreamSocketOptions Options { get; }

    /// <summary>
    ///     Submits an unreliable message on a logical channel into Core's per-connection
    ///     latest-per-channel queue. Every STREAM route has one: UDP sends the body as a
    ///     datagram with the Core unreliable prefix, and TCP, TLS, WS, WSS and IPC send it in
    ///     the byte stream, where the encoded header must be an <c>Unreliable</c> (kind 6)
    ///     header. The body consists of the encoded STREAM header and payload; Core copies it
    ///     during submission. A body over <see cref="StreamSocketOptions.UdpMaxUnreliableBody" />
    ///     (890 bytes) fails with EMSGSIZE.
    /// </summary>
    /// <returns>
    ///     True when queued. False only when Core reports <c>NotSupported</c> because the route
    ///     has no unreliable queue, which Core doesn't produce for a STREAM route; treat it as
    ///     a failure. There is no reliable fallback.
    /// </returns>
    bool TrySendUnreliable(RoutingId routingId, byte channel, ushort bindingGeneration,
        ushort headerLength, ReadOnlySpan<byte> body);

    /// <summary>Receives one decoded packet into reusable output storage.</summary>
    bool RecvPacket(StreamPacket result,
        RecvFlags flags = RecvFlags.None);

    /// <summary>
    ///     Disconnects the peer identified by <paramref name="peerRid" />.
    /// </summary>
    void DisconnectRid(RoutingId peerRid);
}
