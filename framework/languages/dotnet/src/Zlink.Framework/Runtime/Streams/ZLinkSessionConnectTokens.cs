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
    internal bool AwaitingBind =>
        verification is not null
        && Volatile.Read(ref _state).Phase
            is AuthenticationPhase.Unverified
                or AuthenticationPhase.Reserved;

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
                var reserved = new AuthenticationState(reservation, AuthenticationPhase.Reserved);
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
    ///     Authorizes a bind and returns the reservation it runs under, for <see cref="TryBound" />.
    ///     A node that does not verify tokens authorizes every bind and has no reservation.
    /// </summary>
    internal bool TryAuthorizeBind(out ZLinkUdpConnectTokenRegistry.Reservation? reservation)
    {
        var state = Volatile.Read(ref _state);
        reservation = state.Reservation;
        return verification is null
            || (
                Volatile.Read(ref _closed) == 0 && state.Phase != AuthenticationPhase.Unverified
            );
    }

    /// <summary>
    ///     Records a finished bind. False when the authentication that started it has failed: the
    ///     caller must undo the bind.
    /// </summary>
    internal bool TryBound(ZLinkUdpConnectTokenRegistry.Reservation? reservation)
    {
        while (verification is not null)
        {
            var state = Volatile.Read(ref _state);
            if (state.Phase == AuthenticationPhase.Unverified || state.Reservation != reservation)
                return false;
            if (
                state.Phase != AuthenticationPhase.Reserved
                || TryReplace(state, new(reservation, AuthenticationPhase.Bound))
            )
                return true;
        }
        return true;
    }

    internal void ErrorReplied() => Volatile.Write(ref _errorReply, 1);

    /// <summary>
    ///     Ends the authentication. A successful one consumes its token. True after a failed one:
    ///     the caller undoes its binds and then calls <see cref="Release" />, so the token cannot
    ///     bind on another connection while this one still holds the Actor.
    /// </summary>
    internal bool FinishAuthentication(bool handlerSucceeded)
    {
        // An error reply belongs to this authentication even when it reserved no token.
        var rejected = Interlocked.Exchange(ref _errorReply, 0) != 0;
        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state.Phase == AuthenticationPhase.Authenticated || state.Reservation is null)
                return false;
            if (
                handlerSucceeded
                && !rejected
                && state.Phase == AuthenticationPhase.Bound
                && Volatile.Read(ref _closed) == 0
            )
            {
                if (!TryReplace(state, new(state.Reservation, AuthenticationPhase.Authenticated)))
                    continue;
                verification!.Registry.Commit(state.Reservation);
                return false;
            }
            if (
                state.Phase == AuthenticationPhase.Unverified
                || TryReplace(state, new(state.Reservation, AuthenticationPhase.Unverified))
            )
                return true;
        }
    }

    /// <summary>Stops new verifications and binds. The session's end settles the token.</summary>
    internal void MarkClosed() => Volatile.Write(ref _closed, 1);

    /// <summary>
    ///     Ends an authentication the connection did not outlive. A reservation without a bind is
    ///     released here; one with a bind is released after the connection's binds are undone.
    /// </summary>
    internal void Close()
    {
        MarkClosed();
        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state.Phase is not (AuthenticationPhase.Reserved or AuthenticationPhase.Bound))
                return;
            if (!TryReplace(state, new(state.Reservation, AuthenticationPhase.Unverified)))
                continue;
            if (state.Phase == AuthenticationPhase.Reserved)
                Release();
            return;
        }
    }

    /// <summary>Lets the token of a failed authentication be used again.</summary>
    internal void Release()
    {
        var state = Volatile.Read(ref _state);
        if (
            state is { Phase: AuthenticationPhase.Unverified, Reservation: { } reservation }
            && TryReplace(state, AuthenticationState.Unverified)
        )
            verification!.Registry.Release(reservation);
    }

    private bool TryReplace(AuthenticationState current, AuthenticationState next) =>
        Interlocked.CompareExchange(ref _state, next, current) == current;

    private enum AuthenticationPhase
    {
        Unverified,
        Reserved,
        Bound,
        Authenticated,
    }

    // The reservation is set from a successful verification on. Unverified keeps it only until the
    // binds of the failed authentication are undone.
    private sealed class AuthenticationState(
        ZLinkUdpConnectTokenRegistry.Reservation? reservation,
        AuthenticationPhase phase
    )
    {
        internal static readonly AuthenticationState Unverified = new(
            null,
            AuthenticationPhase.Unverified
        );

        internal ZLinkUdpConnectTokenRegistry.Reservation? Reservation { get; } = reservation;
        internal AuthenticationPhase Phase { get; } = phase;
    }
}
