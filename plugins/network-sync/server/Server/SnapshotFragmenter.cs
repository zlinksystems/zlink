using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;
using Zlink.NetworkSync.Wire;
using Candidate = Zlink.NetworkSync.Server.SnapshotObjectSelector.Candidate;

namespace Zlink.NetworkSync.Server;

/// <summary>Builds object-aligned packets and learns the next grouping size from Core admission.</summary>
internal sealed class SnapshotFragmenter(
    IZLinkBoundSession? session, string actorId, ILogger logger, InputSample? feedback = null)
{
    private const int ReliablePacketLimit = 64 * 1024;
    // Bound-session snapshots send no metadata. Reserve framing, the packet name, correlation and flow IDs.
    private const int StreamHeaderAllowance = 6 + 4 + 1 + 1 + byte.MaxValue + 16 + 1;
    private static readonly int ReliableBodyLimit = ReliablePacketLimit - StreamHeaderAllowance - ObjectWire.PacketName.Length;
    private static readonly InputTiming InputTimingPlaceholder = new();

    private readonly ConcurrentQueue<(ulong Epoch, ulong Tick, long SentAt)> _sent = new();
    private readonly List<Candidate> _staged = [];
    private readonly List<Candidate> _oversized = [];
    private readonly List<Candidate> _submitted = [];
    private SnapshotRecord[] _records = [];
    private int _recordCount;
    private InputSample? _feedback = feedback;
    private int _largestAcceptedBytes;

    public IZLinkBoundSession? Session { get; } = session;

    public InputSample? Feedback
    {
        get => Volatile.Read(ref _feedback);
        set => Volatile.Write(ref _feedback, value);
    }

    internal readonly record struct Result(ushort NextIndex, bool FirstAccepted);

    internal readonly record struct Opportunity(AnchorV1 Anchor, string Codec, TimeProvider Clock,
        ulong? LastActionId, ulong? LastAppliedInputTick, bool UsedFallbackInput, CancellationToken Stop)
    {
        public ObjectFeedback Feedback(InputTiming? input) => new()
        {
            LastActionId = LastActionId,
            LastAppliedInputTick = LastAppliedInputTick,
            UsedFallbackInput = UsedFallbackInput,
            Input = input,
        };

        public int HeaderBytes(ObjectFeedback? feedback) =>
            ObjectWire.HeaderBytes(Anchor.MatchId, Anchor.SnapshotUs.HasValue, feedback);
    }

    public void RecordAccepted(RewindValidator rewind)
    {
        // 07 §2: publish the send timestamp to the Spot turn only after admission.
        while (_sent.TryDequeue(out var sent))
            rewind.RecordSent((long)sent.Epoch, (long)sent.Tick, sent.SentAt);
    }

    public void CompleteSelection()
    {
        foreach (var candidate in _submitted)
            candidate.Complete();
        _submitted.Clear();
    }

    public async Task<Result> SendPeriodicAsync(Opportunity opportunity, PriorityQueue<Candidate, SnapshotRank> ordered, int limit)
    {
        var offset = 0;
        ushort index = 0;
        var admissionFailed = false;
        var headerBytes = opportunity.HeaderBytes(null);
        try
        {
            while (index < limit && (offset < _staged.Count || ordered.Count != 0)
                && !admissionFailed && !opportunity.Stop.IsCancellationRequested)
            {
                var sample = index == 0 ? Feedback : null;
                var firstFeedback = index == 0 ? MakeFeedback(opportunity, sample) : null;
                var header = firstFeedback is null ? headerBytes : opportunity.HeaderBytes(firstFeedback);
                var budget = _largestAcceptedBytes == 0 ? int.MaxValue : _largestAcceptedBytes - header;
                var count = Stage(ordered, offset, budget);
                EnsureRecordCapacity(count);
                for (var i = 0; i < count; i++)
                    _records[i] = _staged[offset + i].Record;

                while (!opportunity.Stop.IsCancellationRequested)
                {
                    try
                    {
                        if (!await SubmitAsync(opportunity, index, new(_records, 0, count), Array.Empty<uint>(),
                            (byte)(index + 1), firstFeedback, sample).ConfigureAwait(false))
                        {
                            admissionFailed = true;
                            break;
                        }

                        var acceptedBytes = header;
                        for (var i = 0; i < count; i++)
                        {
                            acceptedBytes += _records[i].WireBytes;
                            _submitted.Add(_staged[offset + i]);
                        }
                        _largestAcceptedBytes = Math.Max(_largestAcceptedBytes, acceptedBytes);
                        index++;
                        break;
                    }
                    catch (ZlinkSubmitException error) when (error.IsMessageTooLarge)
                    {
                        if (count > 1)
                        {
                            count /= 2;
                            // A new input can arrive during the rejected submission.
                            if (index == 0)
                            {
                                sample = Feedback;
                                firstFeedback = MakeFeedback(opportunity, sample);
                                header = opportunity.HeaderBytes(firstFeedback);
                            }
                            continue;
                        }

                        NetworkSyncMetrics.RecordOversizedObject();
                        _oversized.Add(_staged[offset]);
                        break;
                    }
                }
                offset += count;
                if (offset == _staged.Count)
                {
                    _staged.Clear();
                    offset = 0;
                }
            }

            if (index == 0 && !admissionFailed && !opportunity.Stop.IsCancellationRequested)
            {
                var sample = Feedback;
                if (await SubmitAsync(opportunity, 0, Array.Empty<SnapshotRecord>(), Array.Empty<uint>(),
                    1, MakeFeedback(opportunity, sample), sample).ConfigureAwait(false))
                    index++;
            }

            if (_oversized.Count != 0)
                return await SendReliableAsync(opportunity, index, _oversized).ConfigureAwait(false);
            return new(index, index != 0);
        }
        finally
        {
            ordered.Clear();
            _staged.Clear();
            _oversized.Clear();
            ClearRecords();
        }
    }

    public async Task<Result> SendInitialAsync(Opportunity opportunity, List<Candidate> candidates)
    {
        try
        {
            return await SendReliableAsync(opportunity, 0, candidates).ConfigureAwait(false);
        }
        finally
        {
            candidates.Clear();
            ClearRecords();
        }
    }

    private async Task<Result> SendReliableAsync(Opportunity opportunity, ushort index, List<Candidate> candidates)
    {
        EnsureRecordCapacity(candidates.Count);
        for (var i = 0; i < candidates.Count; i++)
            _records[i] = candidates[i].Record;

        var cursor = 0;
        do
        {
            if (opportunity.Stop.IsCancellationRequested)
                break;
            var sample = index == 0 ? Feedback : null;
            var firstFeedback = index == 0 ? MakeFeedback(opportunity, sample) : null;
            var remaining = ReliableBodyLimit - opportunity.HeaderBytes(firstFeedback);
            var end = cursor;
            while (end < candidates.Count && _records[end].WireBytes <= remaining)
                remaining -= _records[end++].WireBytes;
            if (end == cursor && cursor < candidates.Count)
            {
                logger.LogWarning("Network sync reliable packet exceeds the size limit for Actor {ActorId}.", actorId);
                break;
            }

            if (!await SubmitAsync(opportunity, index, new(_records, cursor, end - cursor), Array.Empty<uint>(),
                null, firstFeedback, sample).ConfigureAwait(false))
                break;

            for (var i = cursor; i < end; i++)
                _submitted.Add(candidates[i]);
            index++;
            cursor = end;
        } while (cursor < candidates.Count);

        return new(index, index != 0);
    }

    public int RemovalPacketCapacity(Opportunity opportunity) =>
        (ReliableBodyLimit - opportunity.HeaderBytes(opportunity.Feedback(InputTimingPlaceholder))) / sizeof(uint);

    public async Task<Result> SendRemovalsAsync(Opportunity opportunity, Task<Result>? previous, bool sameOpportunity,
        ArraySegment<uint> removed, DeletionSend deletion)
    {
        var preceding = previous is null ? default : await previous.ConfigureAwait(false);
        var index = sameOpportunity ? preceding.NextIndex : (ushort)0;
        if (opportunity.Stop.IsCancellationRequested)
            return new(index, false);

        var sample = index == 0 ? Feedback : null;
        var accepted = await SubmitAsync(opportunity, index, Array.Empty<SnapshotRecord>(), removed,
            null, index == 0 ? MakeFeedback(opportunity, sample) : null, sample, deletion).ConfigureAwait(false);
        return new((ushort)(index + 1), sameOpportunity && preceding.FirstAccepted || index == 0 && accepted);
    }

    // The unsent part of a split remains at the front of the heap's output.
    private int Stage(PriorityQueue<Candidate, SnapshotRank> ordered, int offset, int budget)
    {
        if (offset == _staged.Count)
            _staged.Add(ordered.Dequeue());
        var end = offset + 1;
        budget -= _staged[offset].Record.WireBytes;
        while (end < _staged.Count && _staged[end].Record.WireBytes <= budget)
            budget -= _staged[end++].Record.WireBytes;
        while (end == _staged.Count && ordered.TryPeek(out var candidate, out _)
            && candidate.Record.WireBytes <= budget)
        {
            _staged.Add(ordered.Dequeue());
            budget -= candidate.Record.WireBytes;
            end++;
        }
        return end - offset;
    }

    private void EnsureRecordCapacity(int count)
    {
        if (_records.Length < count)
            Array.Resize(ref _records, Math.Max(count, 2 * _records.Length));
        _recordCount = Math.Max(count, _recordCount);
    }

    private void ClearRecords()
    {
        Array.Clear(_records, 0, _recordCount);
        _recordCount = 0;
    }

    private static ObjectFeedback MakeFeedback(Opportunity opportunity, InputSample? sample)
    {
        if (sample is null)
            return opportunity.Feedback(null);

        var marginTicks = sample.Result.ArrivalMargin?.Ticks ?? 0;
        var marginUs = Math.DivRem(marginTicks, TimeSpan.TicksPerMicrosecond, out var remainder)
            + Math.Sign(remainder);
        return opportunity.Feedback(new InputTiming
        {
            TargetTick = sample.TargetTick,
            T1Us = sample.T1Us,
            HoldUs = (ulong)(opportunity.Clock.GetElapsedTime(sample.ReceivedAt).Ticks / TimeSpan.TicksPerMicrosecond),
            ArrivalMarginUs = marginUs,
            Disposition = (byte)sample.Result.Disposition.ToWire(),
        });
    }

    private async ValueTask<bool> SubmitAsync(Opportunity opportunity, ushort index,
        ArraySegment<SnapshotRecord> records, ArraySegment<uint> removed, byte? channel,
        ObjectFeedback? firstFeedback, InputSample? sample, DeletionSend? deletion = null)
    {
        var anchor = opportunity.Anchor;
        var message = new NetworkSyncObjectsV2(new ObjectPacket
        {
            MatchId = anchor.MatchId,
            Epoch = anchor.Epoch,
            Tick = anchor.Tick,
            TickUs = anchor.TickUs,
            SinceTickUs = anchor.SinceTickUs,
            SnapshotUs = anchor.SnapshotUs,
            Index = index,
            Reliable = !channel.HasValue,
            ContentType = opportunity.Codec,
            Feedback = firstFeedback,
            Records = records,
            Removed = removed,
        });

        try
        {
            var call = Session!.Send(message);
            if (channel is byte value)
                call = call.Unreliable(value);
            var sentAt = index == 0 ? opportunity.Clock.GetTimestamp() : 0;
            var operation = call.Async();
            if (deletion is null)
                await operation.ConfigureAwait(false);
            else
            {
                var submission = operation.AsTask();
                deletion.RecordSubmission(submission);
                await submission.ConfigureAwait(false);
            }

            if (index == 0)
            {
                // 05 §4: an accepted first fragment consumes only the input it carried.
                if (sample is not null)
                    Interlocked.CompareExchange(ref _feedback, null, sample);
                _sent.Enqueue((anchor.Epoch, anchor.Tick, sentAt));
            }
            return true;
        }
        catch (ZLinkFrameworkException error) when (channel.HasValue
            && error.InnerException is ZlinkSubmitException { IsMessageTooLarge: true } sizeError)
        {
            throw sizeError;
        }
        catch (Exception error) when (!MissingNetworkSyncWireCodec.IsRegistrationError(error)
            && (channel is null || error is not ZlinkSubmitException { IsMessageTooLarge: true }))
        {
            logger.LogWarning(error, "Network sync send admission failed for Actor {ActorId}.", actorId);
            return false;
        }
    }
}
