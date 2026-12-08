using System.Globalization;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

internal readonly record struct InputSample(ulong TargetTick, ulong T1Us, long ReceivedAt, InputFeedback Result);

internal sealed class SnapshotRecipient<TState>(
    string actorId, IZLinkBoundSession initialSession, ILogger logger, RewindValidator rewind, ulong snapshotUs,
    ISnapshotDelta<TState>? delta, long retainTicks)
{
    internal const int MaximumRetainedTicks = 128;
    // Channel 0 carries held input client-to-server. Channel 1 replaces snapshots for this recipient.
    private const byte SnapshotChannel = 1;

    private IZLinkBoundSession _session = initialSession;
    private Task? _admission;
    private PendingSnapshot? _pending;
    // Snapshots already sent, kept for the delta baseline (12 spec section 2).
    private readonly List<(long Tick, TState State)> _sent = [];
    private readonly long _retainTicks = Math.Min(retainTicks, MaximumRetainedTicks);
    private long _sentEpoch = long.MinValue;
    private long? _ackedTick;
    private ulong? _lastAckInputTick;
    private bool _needsReliableFull = true;

    public ulong? LastAppliedInputTick { get; private set; }
    public bool UsedFallbackInput { get; private set; }
    public InputSample? Feedback { get; set; }
    public RewindValidator Rewind { get; } = rewind;

    public void RecordAppliedInput(long? tick, bool usedFallback)
    {
        LastAppliedInputTick = (ulong?)tick;
        UsedFallbackInput = usedFallback;
    }

    public void ResetEpoch(long epoch)
    {
        Rewind.ResetEpoch(epoch);
        RecordAppliedInput(null, false);
        Feedback = null;
        ClearBaseline();
    }

    /// <summary>
    /// The Actor reconnected (a new session, or a disconnect notice): the new client holds no snapshot, so the
    /// old baseline is dropped and the next snapshot is full (12 spec section 3, section 8).
    /// </summary>
    public void Rebind(IZLinkBoundSession session)
    {
        _session = session;
        ClearBaseline();
    }

    public void ClearBaseline()
    {
        _pending = null;
        _sent.Clear();
        _ackedTick = null;
        _lastAckInputTick = null;
        _needsReliableFull = true;
    }

    /// <summary>
    /// Records the client's <c>last_snapshot_tick</c> as the delta baseline (12 spec section 2). A baseline the
    /// server no longer holds, another epoch, or no snapshot at all means the next snapshot is full.
    /// </summary>
    public void Acknowledge(long epoch, ulong inputTick, ulong? lastSnapshotTick)
    {
        if (epoch != _sentEpoch || (_lastAckInputTick is { } previous && inputTick <= previous))
            return;

        _lastAckInputTick = inputTick;
        if (lastSnapshotTick is not { } tick)
        {
            if (_ackedTick is not null)
            {
                _ackedTick = null;
                _needsReliableFull = true;
            }
        }
        else if (tick <= long.MaxValue && (_ackedTick is null || tick > (ulong)_ackedTick)
            && Find((long)tick) is not null)
        {
            _ackedTick = (long)tick;
        }
    }

    public void Replace(TickContext tick, TState state, ulong? lastActionId) =>
        _pending = new(tick, state, lastActionId, LastAppliedInputTick, UsedFallbackInput);

    public void Flush(string matchId, ulong tickUs, TimeProvider clock)
    {
        if (!CompleteAdmission() || _pending is not { } snapshot)
            return;

        var now = clock.GetTimestamp();
        var tick = snapshot.Tick;
        var feedback = Feedback is { } sample ? ToWireFeedback(sample, now, clock) : (FeedbackV1?)null;
        var anchor = Anchor(matchId, tick, tickUs, snapshotUs, now, clock);

        if (_sentEpoch != tick.Epoch)
        {
            ClearBaseline();
            _sentEpoch = tick.Epoch;
        }

        // Diff is a game callback and may throw before the snapshot is recorded.
        var reliableFull = _needsReliableFull;
        ValueTask? submission = null;
        if (!reliableFull && delta is not null && _ackedTick is { } baseTick && Find(baseTick) is { } baseline)
            submission = delta.TrySend(_session, baseline.State, snapshot.State, (ulong)baseTick, anchor,
                snapshot.LastActionId, snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback);
        submission ??= SubmitSnapshot(_session,
            new NetworkSyncSnapshotV1<TState>(anchor, snapshot.State, snapshot.LastActionId,
                snapshot.LastAppliedInputTick, snapshot.UsedFallbackInput, feedback), reliableFull);

        _admission = submission.Value.AsTask();
        CompleteAdmission();

        _needsReliableFull = false;
        _pending = null;
        Rewind.RecordSent(tick.Epoch, tick.Tick, now);
        Feedback = null;
        if (delta is not null)
            Retain(tick.Tick, snapshot.State);
    }

    private (long Tick, TState State)? Find(long tick)
    {
        foreach (var entry in _sent)
            if (entry.Tick == tick)
                return entry;
        return null;
    }

    private void Retain(long tick, TState state)
    {
        _sent.RemoveAll(entry => entry.Tick <= tick - _retainTicks);
        if (_ackedTick is { } acked && acked <= tick - _retainTicks)
        {
            _ackedTick = null;
            _needsReliableFull = true;
        }
        _sent.Add((tick, state));
    }

    public void ReplyToPing(NetworkSyncPingV1 ping, TickContext tick, ulong tickUs,
        long receivedAt, TimeProvider clock)
    {
        if (_pending.HasValue || _admission is { IsCompletedSuccessfully: false })
            return;

        var now = clock.GetTimestamp();
        var call = _session.Send(new NetworkSyncPongV1(
            Anchor(ping.MatchId, tick, tickUs, snapshotUs, now, clock), ping.ProbeId, ping.T1Us,
            ElapsedUs(clock, receivedAt, now)));
        _admission = ObserveAsync(call.Async().AsTask());
    }

    public void Retire() => _ = ObserveAsync(_admission);

    private bool CompleteAdmission()
    {
        if (_admission is not { } admission)
            return true;
        if (!admission.IsCompleted)
            return false;

        _admission = null;
        try
        {
            // Observe completed faults inside the timer's close-and-rethrow guard.
            admission.GetAwaiter().GetResult();
        }
        catch (Exception error) when (error is ZLinkFrameworkException or ZlinkSubmitException or OperationCanceledException)
        {
            LogAdmissionFailure(error);
        }
        return true;
    }

    internal static ValueTask SubmitSnapshot<TSnapshot>(
        IZLinkBoundSession session, TSnapshot snapshot, bool reliable = false) =>
        reliable ? session.Send(snapshot).Async() : SubmitPeriodicSnapshotAsync(session, snapshot);

    private static async ValueTask SubmitPeriodicSnapshotAsync<TSnapshot>(
        IZLinkBoundSession session, TSnapshot snapshot)
    {
        try
        {
            await session.Send(snapshot).Unreliable(SnapshotChannel).Async().ConfigureAwait(false);
            return;
        }
        catch (ZLinkFrameworkException error) when (
            error.Kind == ZLinkFrameworkErrorKind.InvalidOperation && HasOversizeSubmitCause(error))
        {
            NetworkSyncMetrics.RecordOversizeSnapshot();
        }

        await session.Send(snapshot).Async().ConfigureAwait(false);
    }

    private static bool HasOversizeSubmitCause(ZLinkFrameworkException error)
    {
        for (var cause = error.InnerException; cause is not null; cause = cause.InnerException)
        {
            if (cause is ZlinkSubmitException { Result: ZlinkSubmitException.ErrorCode.InvalidArgument } failure
                && failure.NativeErrno == CoreErrno.MessageSize)
                return true;
        }
        return false;
    }

    private async Task ObserveAsync(Task? admission)
    {
        if (admission is null)
            return;

        try
        {
            await admission.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            LogAdmissionFailure(error);
        }
    }

    private void LogAdmissionFailure(Exception error) =>
        logger.LogWarning(error, "Network sync send admission failed for Actor {ActorId}.", actorId);

    private readonly record struct PendingSnapshot(
        TickContext Tick, TState State, ulong? LastActionId, ulong? LastAppliedInputTick, bool UsedFallbackInput);

    private static AnchorV1 Anchor(string matchId, TickContext tick, ulong tickUs, ulong snapshotUs, long now,
        TimeProvider clock) =>
        new(matchId, (ulong)tick.Epoch, (ulong)tick.Tick, tickUs, ElapsedUs(clock, tick.LogicalStartTimestamp, now),
            snapshotUs);

    private static ulong ElapsedUs(TimeProvider clock, long start, long end) =>
        (ulong)(clock.GetElapsedTime(start, end).Ticks / TimeSpan.TicksPerMicrosecond);

    private static FeedbackV1 ToWireFeedback(InputSample sample, long now, TimeProvider clock)
    {
        var marginTicks = sample.Result.ArrivalMargin?.Ticks ?? 0;
        var marginUs = Math.DivRem(marginTicks, TimeSpan.TicksPerMicrosecond, out var remainder)
            + Math.Sign(remainder);
        return new(sample.TargetTick, sample.T1Us, ElapsedUs(clock, sample.ReceivedAt, now), marginUs,
            sample.Result.Disposition.ToWire());
    }
}

file static class CoreErrno
{
    internal static readonly int MessageSize = ReadMessageSize();

    private static int ReadMessageSize()
    {
        // Use the platform errno table shipped by the binding.
        var platform = OperatingSystem.IsWindows() ? "windows"
            : OperatingSystem.IsMacOS() ? "darwin"
            : OperatingSystem.IsLinux() ? "linux"
            : throw new PlatformNotSupportedException();
        using var table = typeof(ZlinkSubmitException).Assembly.GetManifestResourceStream(
            $"Zlink.Errno.{platform}.properties")
            ?? throw new InvalidOperationException("Core errno resource is missing.");
        using var reader = new StreamReader(table);
        const string key = "EMSGSIZE=";
        while (reader.ReadLine() is { } line)
        {
            if (line.StartsWith(key, StringComparison.Ordinal))
                return int.Parse(line.AsSpan(key.Length), CultureInfo.InvariantCulture);
        }
        throw new InvalidOperationException("Core errno resource does not define EMSGSIZE.");
    }
}
