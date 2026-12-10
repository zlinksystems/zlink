using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;
using Zlink.NetworkSync.Wire;
using Candidate = Zlink.NetworkSync.Server.SnapshotObjectSelector.Candidate;
using Result = Zlink.NetworkSync.Server.SnapshotFragmenter.Result;

namespace Zlink.NetworkSync.Server;

internal readonly record struct InputSample(ulong TargetTick, ulong T1Us, long ReceivedAt, InputFeedback Result);

internal sealed class SnapshotRecipient(
    string actorId, IZLinkBoundSession initialSession, ILogger logger, RewindValidator rewind, ulong snapshotUs)
{
    private IZLinkBoundSession? _session = initialSession;
    private SnapshotObjectSelector _selector = new();
    private readonly List<Candidate> _candidates = [];
    private CancellationTokenSource _retired = new();
    private Task<Result>? _tail;
    private readonly Queue<PendingSelection> _selections = new();
    private bool _needsFull = true;
    private int _largestAcceptedBytes;
    private PayloadRejectionWarnings _inputWarnings;

    public bool IsRetired { get; private set; }
    public ulong? LastAppliedInputTick { get; private set; }
    public bool UsedFallbackInput { get; private set; }
    public InputSample? Feedback { get; set; }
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
        Feedback = null;
        ResetSelection();
    }

    public void Rebind(IZLinkBoundSession? session)
    {
        AbandonWork();
        _retired = new();
        _session = session;
        _inputWarnings = default;
        ResetSelection();
    }

    private void ResetSelection()
    {
        _selections.Clear();
        // Pending work can still be using the previous selector's queue.
        _selector = new();
        _needsFull = true;
        _largestAcceptedBytes = 0;
    }

    public bool NeedsBinding => _session is null;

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
        _selections.Clear();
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

    // Only the Spot turn updates recipient state. The pending send owns its ranked queue until completion.
    public void Observe()
    {
        while (_selections.TryPeek(out var selection) && selection.Work.IsCompleted)
        {
            _selections.Dequeue();
            var result = selection.Work.GetAwaiter().GetResult();
            if (selection.Submitted is { } submitted)
            {
                if (!selection.Full)
                    _largestAcceptedBytes = result.AcceptedBytes;
                foreach (var candidate in submitted)
                    candidate.Complete();
            }
            if (result.FirstAccepted)
                Rewind.RecordSent(selection.Tick.Epoch, selection.Tick.Tick, selection.Timestamp);
            else if (selection.Full)
                _session = null;
            // 05 §4: clear input feedback when fragment zero is accepted.
            if (!result.FirstAccepted && Feedback is null && _selections.Count == 0)
                Feedback = selection.Feedback;
        }
        if (_tail is { IsCompleted: true } tail)
        {
            tail.GetAwaiter().GetResult();
            _tail = null;
        }
    }

    public void Send<TObject>(
        Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> captured,
        Dictionary<NetworkSyncObjectId, float>? interest, NetworkSyncObjectId[] deleted,
        Dictionary<NetworkSyncObjectId, List<DeletionSend>> deletions,
        string matchId, TickContext tick, ulong tickUs, TimeProvider clock, ulong? lastActionId, int fragments,
        string codec)
    {
        _candidates.Clear();
        var canSelect = _session is not null && _tail is null;
        var exits = _selector.Update(captured, interest, _candidates, canSelect);
        if (_session is not { } session || !canSelect && exits.Count == 0 && deleted.Length == 0)
            return;

        var now = clock.GetTimestamp();
        var sample = Feedback;
        var wire = new ObjectFeedback
        {
            LastActionId = lastActionId,
            LastAppliedInputTick = LastAppliedInputTick,
            UsedFallbackInput = UsedFallbackInput,
            Input = sample is { } input ? ToWireFeedback(input, now, clock) : null,
        };
        var fragmenter = new SnapshotFragmenter(session, actorId, logger,
            Anchor(matchId, tick, tickUs, snapshotUs, now, clock), codec, wire);
        var stop = _retired.Token;

        var full = canSelect && _needsFull;
        List<Candidate>? submitted = null;
        if (canSelect)
        {
            submitted = new List<Candidate>();
            if (full)
            {
                var records = new SnapshotRecord[_candidates.Count];
                for (var i = 0; i < records.Length; i++)
                    records[i] = _candidates[i].Record;
                submitted.AddRange(_candidates);
                _tail = fragmenter.SendReliableAsync(0, records, stop);
                _needsFull = false;
            }
            else
            {
                _tail = fragmenter.SendPeriodicAsync(_selector.Rank(_candidates), fragments,
                    _largestAcceptedBytes, submitted, stop);
            }
            _candidates.Clear();
        }

        if (exits.Count != 0 || deleted.Length != 0)
        {
            var removed = new List<uint>(deleted.Length + exits.Count);
            foreach (var id in deleted)
                removed.Add(id.Value);
            foreach (var id in exits)
                if (captured.ContainsKey(id))
                    removed.Add(id.Value);

            var removals = removed.ToArray();
            var sameOpportunity = canSelect;
            for (var offset = 0; offset < removals.Length;)
            {
                var count = Math.Min(fragmenter.RemovalPacketCapacity, removals.Length - offset);
                var pending = new DeletionSend(this);
                _tail = fragmenter.SendRemovalsAsync(_tail, sameOpportunity,
                    new ArraySegment<uint>(removals, offset, count), stop, pending);
                pending.Completion = _tail;
                sameOpportunity = true;
                for (var i = offset; i < Math.Min(offset + count, deleted.Length); i++)
                    deletions[deleted[i]].Add(pending);
                offset += count;
            }
        }
        _selections.Enqueue(new(_tail!, submitted, full, tick, now, sample));
        Feedback = null;
        Observe();
    }

    public void ReplyToPing(NetworkSyncPingV1 ping, TickContext tick, ulong tickUs,
        long receivedAt, TimeProvider clock)
    {
        if (_session is not { } session)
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

    private readonly record struct PendingSelection(Task<Result> Work, List<Candidate>? Submitted, bool Full,
        TickContext Tick, long Timestamp, InputSample? Feedback);

    private static AnchorV1 Anchor(string matchId, TickContext tick, ulong tickUs, ulong snapshotUs, long now,
        TimeProvider clock) =>
        new(matchId, (ulong)tick.Epoch, (ulong)tick.Tick, tickUs, ElapsedUs(clock, tick.LogicalStartTimestamp, now),
            snapshotUs);

    private static ulong ElapsedUs(TimeProvider clock, long start, long end) =>
        (ulong)(clock.GetElapsedTime(start, end).Ticks / TimeSpan.TicksPerMicrosecond);

    private static InputTiming ToWireFeedback(InputSample sample, long now, TimeProvider clock)
    {
        var marginTicks = sample.Result.ArrivalMargin?.Ticks ?? 0;
        var marginUs = Math.DivRem(marginTicks, TimeSpan.TicksPerMicrosecond, out var remainder)
            + Math.Sign(remainder);
        return new InputTiming
        {
            TargetTick = sample.TargetTick,
            T1Us = sample.T1Us,
            HoldUs = ElapsedUs(clock, sample.ReceivedAt, now),
            ArrivalMarginUs = marginUs,
            Disposition = (byte)sample.Result.Disposition.ToWire(),
        };
    }
}

internal sealed class DeletionSend(SnapshotRecipient recipient)
{
    private Task? _submission;
    public Task Completion { private get; set; } = null!;
    public bool IsComplete => recipient.IsRetired || Volatile.Read(ref _submission)?.IsCompleted == true
        || Completion.IsCompleted;

    public void RecordSubmission(Task submission) => Volatile.Write(ref _submission, submission);
}
