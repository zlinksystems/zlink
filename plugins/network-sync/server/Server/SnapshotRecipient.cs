using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;
using Zlink.NetworkSync.Wire;
using Candidate = Zlink.NetworkSync.Server.SnapshotObjectSelector.Candidate;
using Result = Zlink.NetworkSync.Server.SnapshotFragmenter.Result;

namespace Zlink.NetworkSync.Server;

internal sealed record InputSample(ulong TargetTick, ulong T1Us, long ReceivedAt, InputFeedback Result);

internal sealed class SnapshotRecipient(
    string actorId, IZLinkBoundSession initialSession, ILogger logger, RewindValidator rewind, ulong snapshotUs)
{
    private SnapshotFragmenter _fragmenter = new(initialSession, actorId, logger);
    private SnapshotObjectSelector _selector = new();
    private List<Candidate> _candidates = [];
    private readonly Dictionary<NetworkSyncObjectId, RemovalSend> _removals = [];
    private CancellationTokenSource _retired = new();
    private Task<Result>? _tail;
    private Task<Result>? _selection;
    private bool _needsFull = true;
    private PayloadRejectionWarnings _inputWarnings;

    public bool IsRetired { get; private set; }
    public ulong? LastAppliedInputTick { get; private set; }
    public bool UsedFallbackInput { get; private set; }
    public InputSample? Feedback { set => _fragmenter.Feedback = value; }
    public RewindValidator Rewind { get; } = rewind;

    public bool ShouldReportInputRejection(long timestamp, long frequency, out long rejected) =>
        _inputWarnings.TryReport(timestamp, frequency, out rejected);

    public void RecordAppliedInput(long? tick, bool usedFallback)
    {
        LastAppliedInputTick = (ulong?)tick;
        UsedFallbackInput = usedFallback;
    }

    public void ResetEpoch(long epoch)
    {
        Rewind.ResetEpoch(epoch);
        RecordAppliedInput(null, false);
        ResetSelection(_fragmenter.Session, null);
    }

    public void Rebind(IZLinkBoundSession? session)
    {
        AbandonWork();
        _retired = new();
        _inputWarnings = default;
        ResetSelection(session, _fragmenter.Feedback);
    }

    private void ResetSelection(IZLinkBoundSession? session, InputSample? feedback)
    {
        // Work from the previous epoch or binding can still own its packet buffers.
        _selection = null;
        _removals.Clear();
        _selector = new();
        _candidates = [];
        _fragmenter = new(session, actorId, logger, feedback);
        _needsFull = true;
    }

    public bool NeedsBinding => _fragmenter.Session is null;

    public void Retire()
    {
        IsRetired = true;
        AbandonWork();
    }

    private void AbandonWork()
    {
        _retired.Cancel();
        _retired.Dispose();
        if (_tail is { } tail)
            _ = ObserveAbandonedAsync(tail);
        _tail = null;
        _selection = null;
    }

    private async Task ObserveAbandonedAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            logger.LogWarning(error, "Abandoned network sync send failed for Actor {ActorId}.", actorId);
        }
    }

    public void RecordAcceptedSnapshots() => _fragmenter.RecordAccepted(Rewind);

    public void Observe()
    {
        if (_tail is { IsCompleted: true } tail)
        {
            _tail = null;
            tail.GetAwaiter().GetResult();
        }
        if (_selection is { IsCompleted: true } selection)
        {
            _selection = null;
            var result = selection.GetAwaiter().GetResult();
            _fragmenter.CompleteSelection();
            // MaxValueBytes (60 KiB) and ReliableEnvelopeBytes (4 KiB) prevent an oversized initial packet from triggering a retry.
            if (result.FirstAccepted)
                _needsFull = false;
        }
        RecordAcceptedSnapshots();
    }

    public void Send<TObject>(
        Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> captured,
        Dictionary<NetworkSyncObjectId, float>? interest, List<NetworkSyncObjectId> deleted,
        Dictionary<NetworkSyncObjectId, List<RemovalSend>> deletions,
        string matchId, TickContext tick, ulong tickUs, TimeProvider clock, ulong? lastActionId, int fragments,
        string codec)
    {
        var canSelect = !NeedsBinding && _tail is null;
        var exits = _selector.Update(captured, interest, _candidates, canSelect);
        if (NeedsBinding)
            return;

        var removals = CollectRemovals(captured, deleted, exits);
        if (!canSelect && removals.Length == 0)
            return;

        var opportunity = new SnapshotFragmenter.Opportunity(
            Anchor(matchId, tick, tickUs, snapshotUs, clock.GetTimestamp(), clock), codec, clock,
            lastActionId, LastAppliedInputTick, UsedFallbackInput, _retired.Token);
        if (canSelect)
        {
            if (_needsFull)
                _selection = _fragmenter.SendInitialAsync(opportunity, _candidates);
            else
            {
                var ranked = _selector.Rank(_candidates);
                _candidates.Clear();
                _selection = _fragmenter.SendPeriodicAsync(opportunity, ranked, fragments);
            }
            _tail = _selection;
        }

        var sameOpportunity = canSelect;
        for (var offset = 0; offset < removals.Length;)
        {
            var count = Math.Min(SnapshotFragmenter.RemovalPacketCapacity, removals.Length - offset);
            var pending = new RemovalSend(this);
            _tail = _fragmenter.SendRemovalsAsync(opportunity, _tail, sameOpportunity,
                new ArraySegment<uint>(removals, offset, count), pending);
            sameOpportunity = true;
            for (var i = offset; i < offset + count; i++)
            {
                var id = new NetworkSyncObjectId(removals[i]);
                _removals[id] = pending;
                if (!captured.ContainsKey(id))
                {
                    if (!deletions.TryGetValue(id, out var sends))
                        deletions.Add(id, sends = []);
                    sends.Add(pending);
                }
            }
            offset += count;
        }

        Observe();
    }

    private uint[] CollectRemovals<TObject>(
        Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> captured, List<NetworkSyncObjectId> deleted,
        IReadOnlyList<NetworkSyncObjectId> exits)
    {
        if (deleted.Count == 0 && exits.Count == 0 && _removals.Count == 0)
            return [];

        var removals = new List<uint>(deleted.Count + exits.Count);
        foreach (var id in deleted)
        {
            _removals.Remove(id);
            removals.Add(id.Value);
        }
        foreach (var id in exits)
            if (captured.ContainsKey(id))
                removals.Add(id.Value);

        foreach (var (id, attempt) in _removals)
        {
            var result = attempt.Result;
            if (_selector.IsVisible(id) || result == RemovalSend.Outcome.Accepted)
                _removals.Remove(id);
            else if (result == RemovalSend.Outcome.Rejected)
                removals.Add(id.Value);
        }
        return removals.ToArray();
    }

    public void ReplyToPing(NetworkSyncPingV1 ping, TickContext tick, ulong tickUs,
        long receivedAt, TimeProvider clock)
    {
        if (_fragmenter.Session is not { } session)
            return;
        var now = clock.GetTimestamp();
        _ = ReplyAsync(session, new NetworkSyncPongV1(
            Anchor(ping.MatchId, tick, tickUs, snapshotUs, now, clock), ping.ProbeId, ping.T1Us,
            ElapsedUs(clock, receivedAt, now)));
    }

    private async Task ReplyAsync(IZLinkBoundSession session, NetworkSyncPongV1 pong)
    {
        try
        {
            await session.Send(pong).Async().ConfigureAwait(false);
        }
        catch (Exception error) when (error is ZLinkFrameworkException or ZlinkSubmitException)
        {
            logger.LogWarning(error, "Network sync Pong send failed for Actor {ActorId}.", actorId);
        }
    }

    private static AnchorV1 Anchor(string matchId, TickContext tick, ulong tickUs, ulong snapshotUs, long now,
        TimeProvider clock) =>
        new(matchId, (ulong)tick.Epoch, (ulong)tick.Tick, tickUs, ElapsedUs(clock, tick.LogicalStartTimestamp, now),
            snapshotUs);

    private static ulong ElapsedUs(TimeProvider clock, long start, long end) =>
        (ulong)(clock.GetElapsedTime(start, end).Ticks / TimeSpan.TicksPerMicrosecond);
}

internal sealed class RemovalSend(SnapshotRecipient recipient)
{
    internal enum Outcome { Pending, Accepted, Rejected }

    private Task? _submission;
    private int _result;

    public Outcome Result => (Outcome)Volatile.Read(ref _result);
    public bool BlocksReuse => !recipient.IsRetired
        && Result == Outcome.Pending && Volatile.Read(ref _submission)?.IsCompleted != true;

    public void RecordSubmission(Task submission) => Volatile.Write(ref _submission, submission);

    public void RecordResult(bool accepted) => Volatile.Write(ref _result, (int)(accepted ? Outcome.Accepted : Outcome.Rejected));
}
