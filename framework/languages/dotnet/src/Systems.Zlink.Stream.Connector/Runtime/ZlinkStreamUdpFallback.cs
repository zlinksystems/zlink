using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal static class ZlinkStreamUdpFallback
{
    private static readonly TimeSpan HeadStart = TimeSpan.FromMilliseconds(1500);
    internal static readonly TimeSpan InitialBackoff = TimeSpan.FromMinutes(5);
    internal static readonly TimeSpan MaximumBackoff = TimeSpan.FromHours(24);
    private const int BackoffFactor = 2;

    private static readonly Memory ProcessMemory = new(() => ZlinkStreamRequestClock.System.Now);
    private static readonly ConditionalWeakTable<
        IZlinkStreamConnection,
        Authentication
    > Authentications = new();

    internal readonly record struct Candidate(
        Uri Endpoint,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> Dial
    );

    internal readonly record struct Key(string Host, int Port, Uri Endpoint);

    internal static Authentication? AuthenticationFor(IZlinkStreamConnection connection) =>
        Authentications.TryGetValue(connection, out var authentication) ? authentication : null;

    // A connection can submit one authentication Request. The serialized writer claims it
    // at the write boundary, so an earlier cancelled queue entry cannot claim it.
    internal sealed class Authentication(Memory memory, Key key)
    {
        private bool _claimed;

        internal bool TryClaim()
        {
            if (_claimed)
                return false;
            _claimed = true;
            return true;
        }

        internal void RecordSuccess() => memory.Record(key);
    }

    internal sealed class Memory(Func<TimeSpan> now)
    {
        private readonly Dictionary<Key, (TimeSpan Until, TimeSpan Backoff)> _entries = new();

        internal bool ShouldSkip(Key key)
        {
            lock (_entries)
                return _entries.TryGetValue(key, out var entry) && now() < entry.Until;
        }

        internal void Record(Key key)
        {
            lock (_entries)
            {
                var backoff = _entries.TryGetValue(key, out var prior)
                    ? TimeSpan.FromTicks(
                        Math.Min(prior.Backoff.Ticks * BackoffFactor, MaximumBackoff.Ticks)
                    )
                    : InitialBackoff;
                _entries[key] = (now() + backoff, backoff);
            }
        }

        internal void Clear(Key key)
        {
            lock (_entries)
                _entries.Remove(key);
        }
    }

    internal static async ValueTask<IZlinkStreamConnection> ConnectAsync(
        Uri udpEndpoint,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> dialUdp,
        IReadOnlyList<Candidate> candidates,
        CancellationToken cancellationToken,
        TimeSpan? fallbackDelay = null,
        Memory? memory = null
    )
    {
        memory ??= ProcessMemory;
        Key KeyFor(Candidate candidate) =>
            new(udpEndpoint.IdnHost, udpEndpoint.Port, candidate.Endpoint);

        cancellationToken.ThrowIfCancellationRequested();
        var started = ZlinkStreamRequestClock.System.Now;
        var remembered = candidates
            .Where(candidate => memory.ShouldSkip(KeyFor(candidate)))
            .ToArray();
        var udpPending = remembered.Length == 0;
        string? reason = udpPending ? null : "remembered UDP failure";
        using var attempts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var completions = Channel.CreateUnbounded<Completion>(
            new UnboundedChannelOptions { SingleReader = true }
        );
        var dials = new List<Task<Attempt>>(candidates.Count + 1);
        var securePending = 0;
        var secureStarted = false;
        Attempt? secureFailure = null;
        IZlinkStreamConnection? winner = null;

        void StartSecure(IReadOnlyList<Candidate> secureCandidates)
        {
            secureStarted = true;
            securePending = secureCandidates.Count;
            foreach (var candidate in secureCandidates)
                dials.Add(
                    CaptureAsync(
                        () => candidate.Dial(attempts.Token),
                        completions.Writer,
                        candidate
                    )
                );
        }

        try
        {
            if (udpPending)
            {
                var timeout =
                    candidates.Count == 0
                        ? null
                        : Task.Delay(fallbackDelay ?? HeadStart, attempts.Token);
                dials.Add(CaptureAsync(() => dialUdp(attempts.Token), completions.Writer));
                if (timeout is not null)
                    _ = SignalHeadStartAsync(timeout, completions.Writer);
            }
            else
            {
                StartSecure(remembered);
            }

            while (true)
            {
                var completion = await completions
                    .Reader.ReadAsync(cancellationToken)
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                if (completion.Result is not { } result)
                {
                    if (!secureStarted)
                    {
                        reason = "UDP head start elapsed";
                        StartSecure(candidates);
                    }
                    continue;
                }

                if (completion.Candidate is { } candidate)
                {
                    if (result.Connection is { } selected)
                    {
                        if (remembered.Length == 0)
                            Authentications.Add(
                                selected,
                                new Authentication(memory, KeyFor(candidate))
                            );
                        TraceSelection(candidate, reason!, started);
                        return winner = selected;
                    }

                    --securePending;
                    secureFailure = result;
                }
                else
                {
                    udpPending = false;
                    var ready = GetUdpWinner(result, candidates.Count != 0, out reason);
                    if (ready is not null)
                    {
                        foreach (var configured in candidates)
                            memory.Clear(KeyFor(configured));
                        return winner = ready;
                    }

                    if (!secureStarted)
                        StartSecure(candidates);
                }

                if (!udpPending && securePending == 0 && secureFailure is { } failure)
                    return failure.GetConnection();
            }
        }
        finally
        {
            try
            {
                attempts.Cancel();
            }
            catch (AggregateException error)
            {
                Trace.TraceWarning("UDP fallback cancellation failed: {0}", error.Message);
            }
            // Cancellation asks pending dials to close. Observe late connections without
            // holding the selected connection or its caller behind an unfinished handshake.
            foreach (var dial in dials)
                _ = CloseLosingConnectionAsync(dial, winner);
        }
    }

    private static async Task SignalHeadStartAsync(
        Task timeout,
        ChannelWriter<Completion> completions
    )
    {
        try
        {
            await timeout.ConfigureAwait(false);
            completions.TryWrite(default);
        }
        catch (OperationCanceledException) { }
    }

    private static void TraceSelection(Candidate candidate, string reason, TimeSpan started) =>
        Trace.TraceInformation(
            "UDP fallback selected {0}: {1} ({2:F0} ms)",
            candidate.Endpoint.Scheme,
            reason,
            (ZlinkStreamRequestClock.System.Now - started).TotalMilliseconds
        );

    // Whether a UDP attempt that ended before CONNECTED leaves the connection to TLS or WSS.
    // Only the listed reasons end the whole attempt; a reason this version does not know does not.
    // ClosedByApp means that this connector cancelled the attempt.
    private static bool PermitsFallback(ZlinkQuicDisconnectReason reason) =>
        reason
            is not (
                ZlinkQuicDisconnectReason.CertVerifyFailed
                or ZlinkQuicDisconnectReason.AlpnMismatch
                or ZlinkQuicDisconnectReason.NoDatagram
                or ZlinkQuicDisconnectReason.Refused
                or ZlinkQuicDisconnectReason.ClosedByApp
            );

    private static IZlinkStreamConnection? GetUdpWinner(
        Attempt attempt,
        bool hasFallback,
        out string? reason
    )
    {
        reason = null;
        var error = attempt.Error?.SourceException;
        if (error is DllNotFoundException or EntryPointNotFoundException or BadImageFormatException)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "The current environment does not support the UDP transport.",
                error
            );

        if (error is ZlinkQuicDisconnect failure)
        {
            if (hasFallback && PermitsFallback(failure.Reason))
            {
                reason = failure.Reason.ToString();
                return null;
            }

            throw failure.ToStreamException();
        }
        return attempt.GetConnection();
    }

    private static async Task<Attempt> CaptureAsync(
        Func<ValueTask<IZlinkStreamConnection>> connect,
        ChannelWriter<Completion> completions,
        Candidate? candidate = null
    )
    {
        Attempt result;
        try
        {
            result = new Attempt(await connect().ConfigureAwait(false), null);
        }
        catch (Exception error)
        {
            result = new Attempt(null, ExceptionDispatchInfo.Capture(error));
        }

        completions.TryWrite(new Completion(candidate, result));
        return result;
    }

    private readonly record struct Completion(Candidate? Candidate, Attempt? Result);

    private static async Task CloseLosingConnectionAsync(
        Task<Attempt> attempt,
        IZlinkStreamConnection? winner
    )
    {
        var result = await attempt.ConfigureAwait(false);
        if (result.Connection is not { } connection || ReferenceEquals(connection, winner))
            return;
        try
        {
            await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            Trace.TraceWarning("UDP fallback loser close failed: {0}", error.Message);
        }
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
