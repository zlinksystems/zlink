using System.Runtime.ExceptionServices;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal static class ZlinkStreamUdpFallback
{
    public static async ValueTask<IZlinkStreamConnection> ConnectAsync(
        Func<IZlinkUdpClient> createClient,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> connectSecure,
        TimeSpan fallbackDelay,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        using var attempts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var udp = CaptureAsync(() =>
            UdpStreamConnection.ConnectAsync(createClient(), attempts.Token)
        );
        Task<Attempt>? secure = null;
        IZlinkStreamConnection? winner = null;
        try
        {
            await Task.WhenAny(udp, Task.Delay(fallbackDelay, attempts.Token))
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (udp.IsCompleted)
            {
                winner = GetUdpWinner(await udp.ConfigureAwait(false));
                if (winner is not null)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    return winner;
                }
            }

            secure = CaptureAsync(() => connectSecure(attempts.Token));
            var first = await Task.WhenAny(udp, secure).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();

            if (first == udp)
            {
                winner =
                    GetUdpWinner(await udp.ConfigureAwait(false))
                    ?? (await secure.ConfigureAwait(false)).GetConnection();
            }
            else
            {
                var result = await secure.ConfigureAwait(false);
                winner = result.Connection;
                if (winner is null)
                {
                    winner =
                        GetUdpWinner(await udp.ConfigureAwait(false)) ?? result.GetConnection();
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            return winner;
        }
        catch
        {
            winner = null;
            throw;
        }
        finally
        {
            attempts.Cancel();
            try
            {
                var closeUdp = CloseLosingConnectionAsync(udp, winner);
                if (secure is null)
                    await closeUdp.ConfigureAwait(false);
                else
                    await Task.WhenAll(closeUdp, CloseLosingConnectionAsync(secure, winner))
                        .ConfigureAwait(false);
            }
            catch when (winner is not null)
            {
                // Closing the losing attempt failed; the caller gets that error, so the winner is
                // closed too rather than handed out with a half-closed loser still pending.
                await winner.CloseAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }
    }

    private static IZlinkStreamConnection? GetUdpWinner(Attempt attempt)
    {
        var error = attempt.Error?.SourceException;
        if (error is DllNotFoundException or EntryPointNotFoundException or BadImageFormatException)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "The current environment does not support the UDP transport.",
                error
            );

        if (error is ZlinkQuicDisconnect failure)
        {
            // UDP transport spec §5.1 (6). This path sees disconnects before transport readiness.
            if (
                failure.Reason
                is not (
                    ZlinkQuicDisconnectReason.CertVerifyFailed
                    or ZlinkQuicDisconnectReason.AlpnMismatch
                    or ZlinkQuicDisconnectReason.NoDatagram
                    or ZlinkQuicDisconnectReason.Refused
                )
            )
                return null;

            throw failure.ToStreamException();
        }
        return attempt.GetConnection();
    }

    private static async Task<Attempt> CaptureAsync(Func<ValueTask<IZlinkStreamConnection>> connect)
    {
        try
        {
            return new Attempt(await connect().ConfigureAwait(false), null);
        }
        catch (Exception error)
        {
            return new Attempt(null, ExceptionDispatchInfo.Capture(error));
        }
    }

    private static async Task CloseLosingConnectionAsync(
        Task<Attempt> attempt,
        IZlinkStreamConnection? winner
    )
    {
        var result = await attempt.ConfigureAwait(false);
        if (result.Connection is { } connection && !ReferenceEquals(connection, winner))
            await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
    }

    private readonly record struct Attempt(
        IZlinkStreamConnection? Connection,
        ExceptionDispatchInfo? Error
    )
    {
        public IZlinkStreamConnection GetConnection()
        {
            Error?.Throw();
            return Connection!;
        }
    }
}
