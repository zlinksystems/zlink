using System.Security.Cryptography;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;

namespace Zlink.Framework.Runtime.Streams;

// A STREAM node's token keys over the consumption record it shares with every node of the
// same server instance, Spot address, key and protocol (02-udp-transport.md: one record per
// server instance). ZLinkStreamRuntimeManager owns the shared records.
internal sealed class ZLinkConnectTokenVerificationRuntime
{
    internal ZLinkConnectTokenVerificationRuntime(
        ZLinkConnectTokenVerificationOptions options,
        ZLinkUdpConnectTokenRegistry registry
    )
    {
        Keys = new ZLinkUdpConnectTokenKeys(options.Key!, options.PreviousKey);
        ProtocolId = options.ProtocolId!.Value;
        Registry = registry;
    }

    internal ZLinkUdpConnectTokenKeys Keys { get; }
    internal ulong ProtocolId { get; }
    internal ZLinkUdpConnectTokenRegistry Registry { get; }
}

internal sealed class ZLinkSessionConnectTokens(
    ZLinkSessionContext context,
    ZLinkConnectTokenVerificationRuntime? verification
) : IZLinkConnectTokens
{
    // Spent key covers only the AEAD-authenticated nonce + sealed private block (netcode layout:
    // 37..1084 incl. MAC). The other public bytes (create_timestamp, timeout, addresses, keys, padding)
    // are not authenticated, so hashing the whole token let a one-byte edit evade replay detection.
    private const int SealedOffset = 13 + 8 + 8 + 8;
    private const int SealedLength = 24 + 1024;

    private ZLinkUdpConnectTokenRegistry.Reservation? _reservation;
    private int _closed;
    private int _bound;
    private int _errorReply;

    internal bool Enabled => verification is not null;
    internal bool CanBind =>
        Volatile.Read(ref _closed) == 0
        && (Volatile.Read(ref _reservation) is not null || Volatile.Read(ref _bound) != 0);

    /// <summary>
    ///     True until the verified token binds an Actor. Unreliable messages are dropped in both
    ///     directions until then. A later unbind does not undo it: the token belongs to the
    ///     connection, and only a failed authentication takes it back.
    /// </summary>
    internal bool AwaitingBind => verification is not null && Volatile.Read(ref _bound) == 0;

    public bool TryVerify(
        ReadOnlySpan<byte> token,
        ulong clientId,
        out ZLinkConnectTokenClaims claims
    )
    {
        claims = default;
        if (
            verification is null
            || !context.IsAuthenticationDispatch
            || Volatile.Read(ref _closed) != 0
        )
            return false;

        var result = ZLinkUdpTokenValidation.InvalidOrExpired;
        if (Volatile.Read(ref _reservation) is not null || Volatile.Read(ref _bound) != 0)
            result = ZLinkUdpTokenValidation.Spent;
        else if (
            ZLinkUdpConnectTokenOpener.TryOpen(
                verification.Keys,
                verification.ProtocolId,
                token,
                out var tokenClientId,
                out var spotAddress,
                out var issuedAt,
                out var expiresAt,
                out var application
            )
        )
        {
            var digest = SHA256.HashData(token.Slice(SealedOffset, SealedLength));
            result = verification.Registry.TryReserve(
                digest,
                tokenClientId,
                spotAddress,
                issuedAt,
                expiresAt,
                clientId,
                out var reservation
            );
            if (result == ZLinkUdpTokenValidation.Accepted)
            {
                if (
                    Interlocked.CompareExchange(ref _reservation, reservation, null) is not null
                    || Volatile.Read(ref _closed) != 0
                )
                {
                    Interlocked.CompareExchange(ref _reservation, null, reservation);
                    verification.Registry.Release(reservation!);
                    result = ZLinkUdpTokenValidation.Spent;
                }
                else
                {
                    claims = new ZLinkConnectTokenClaims(
                        tokenClientId,
                        spotAddress,
                        issuedAt,
                        application
                    );
                }
            }
        }

        var label = result switch
        {
            ZLinkUdpTokenValidation.Accepted => "accepted",
            ZLinkUdpTokenValidation.WrongClient => "wrong_client",
            ZLinkUdpTokenValidation.WrongServer => "wrong_server",
            ZLinkUdpTokenValidation.Spent => "spent",
            _ => "invalid_or_expired",
        };
        ZLinkRuntimeMetrics.RecordConnectTokenValidation(label);
        context.Runtime.Flow.LogDiagnostic(
            result == ZLinkUdpTokenValidation.Accepted ? LogLevel.Information : LogLevel.Warning,
            null,
            "STREAM connect token validation result {Result} for node {NodeName}.",
            label,
            context.StreamNodeName
        );
        return result == ZLinkUdpTokenValidation.Accepted;
    }

    internal void Bound()
    {
        if (Volatile.Read(ref _reservation) is null || Volatile.Read(ref _closed) != 0)
            return;
        Volatile.Write(ref _bound, 1);
    }

    internal void ErrorReplied() => Volatile.Write(ref _errorReply, 1);

    internal void FinishAuthentication(bool handlerSucceeded)
    {
        var reservation = Interlocked.Exchange(ref _reservation, null);
        if (reservation is null)
            return;
        if (
            handlerSucceeded
            && Volatile.Read(ref _bound) != 0
            && Volatile.Read(ref _errorReply) == 0
            && Volatile.Read(ref _closed) == 0
        )
            verification!.Registry.Commit(reservation);
        else
        {
            verification!.Registry.Release(reservation);
            Volatile.Write(ref _bound, 0);
        }
        Volatile.Write(ref _errorReply, 0);
    }

    internal void Close()
    {
        Volatile.Write(ref _closed, 1);
        var reservation = Interlocked.Exchange(ref _reservation, null);
        if (reservation is not null)
            verification!.Registry.Release(reservation);
    }
}
