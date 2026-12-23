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

    // One value, replaced by compare-and-swap, so a bind that finishes while its authentication
    // ends cannot leave a failed session bound.
    private AuthenticationState _state = AuthenticationState.Unverified;
    private int _closed;
    private int _errorReply;

    internal bool Enabled => verification is not null;

    /// <summary>
    ///     True until the verified token binds an Actor. Unreliable messages are dropped in both
    ///     directions until then. A later unbind does not undo it: the token belongs to the
    ///     connection, and only a failed authentication takes it back.
    /// </summary>
    internal bool AwaitingBind => verification is not null && !Volatile.Read(ref _state).Bound;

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
        if (Volatile.Read(ref _state) != AuthenticationState.Unverified)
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
                var reserved = new AuthenticationState(reservation, bound: false);
                if (
                    !TryReplace(AuthenticationState.Unverified, reserved)
                    || Volatile.Read(ref _closed) != 0
                )
                {
                    TryReplace(reserved, AuthenticationState.Unverified);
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

    /// <summary>
    ///     Authorizes a bind and returns the reservation it runs under, for <see cref="Bound" />.
    ///     The reservation is null when an earlier authentication already consumed its token. A node
    ///     that does not verify tokens authorizes every bind.
    /// </summary>
    internal bool TryAuthorizeBind(out ZLinkUdpConnectTokenRegistry.Reservation? reservation)
    {
        var state = Volatile.Read(ref _state);
        reservation = state.Reservation;
        return verification is null
            || (Volatile.Read(ref _closed) == 0 && state != AuthenticationState.Unverified);
    }

    /// <summary>Records a finished bind if the authentication that started it is still open.</summary>
    internal void Bound(ZLinkUdpConnectTokenRegistry.Reservation? reservation)
    {
        var state = Volatile.Read(ref _state);
        if (reservation is not null && state.Reservation == reservation && !state.Bound)
            TryReplace(state, new AuthenticationState(reservation, bound: true));
    }

    internal void ErrorReplied() => Volatile.Write(ref _errorReply, 1);

    internal void FinishAuthentication(bool handlerSucceeded)
    {
        // An error reply belongs to this authentication even when it reserved no token.
        var rejected = Interlocked.Exchange(ref _errorReply, 0) != 0;
        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state.Reservation is not { } reservation)
                return;
            var commit =
                handlerSucceeded && state.Bound && !rejected && Volatile.Read(ref _closed) == 0;
            if (!TryReplace(state, AuthenticationState.Settled(commit)))
                continue;
            if (commit)
                verification!.Registry.Commit(reservation);
            else
                verification!.Registry.Release(reservation);
            return;
        }
    }

    internal void Close()
    {
        Volatile.Write(ref _closed, 1);
        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state.Reservation is not { } reservation)
                return;
            if (!TryReplace(state, AuthenticationState.Settled(state.Bound)))
                continue;
            verification!.Registry.Release(reservation);
            return;
        }
    }

    private bool TryReplace(AuthenticationState current, AuthenticationState next) =>
        Interlocked.CompareExchange(ref _state, next, current) == current;

    // The reservation is set from a successful verification until its authentication ends.
    private sealed class AuthenticationState(
        ZLinkUdpConnectTokenRegistry.Reservation? reservation,
        bool bound
    )
    {
        internal static readonly AuthenticationState Unverified = new(null, bound: false);
        private static readonly AuthenticationState Authenticated = new(null, bound: true);

        internal ZLinkUdpConnectTokenRegistry.Reservation? Reservation { get; } = reservation;
        internal bool Bound { get; } = bound;

        internal static AuthenticationState Settled(bool bound) =>
            bound ? Authenticated : Unverified;
    }
}
