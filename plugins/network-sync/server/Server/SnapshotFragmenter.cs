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
    IZLinkBoundSession session, string actorId, ILogger logger, AnchorV1 anchor, string codec,
    ObjectFeedback feedback)
{
    // Leave room for the STREAM header in UDP's reliable message. A maximum-sized value occupies its own packet.
    private const int ReliableBodyTarget = NetworkSyncObjectWriter<byte>.MaxValueBytes;
    private readonly int _headerBytes = ObjectWire.HeaderBytes(anchor.MatchId, anchor.SnapshotUs.HasValue, null);

    internal readonly record struct Result(ushort NextIndex, int AcceptedBytes, bool FirstAccepted);

    public async Task<Result> SendPeriodicAsync(
        PriorityQueue<Candidate, (bool Existing, double NegativePoints, uint Id)> ordered,
        int limit, int largestAcceptedBytes, List<Candidate> submitted, CancellationToken stop)
    {
        var staged = new List<Candidate>();
        var oversized = new List<SnapshotRecord>();
        var offset = 0;
        ushort index = 0;
        var firstAccepted = false;
        var admissionFailed = false;
        while (index < limit && (offset < staged.Count || ordered.Count != 0)
            && !admissionFailed && !stop.IsCancellationRequested)
        {
            var header = index == 0
                ? ObjectWire.HeaderBytes(anchor.MatchId, anchor.SnapshotUs.HasValue, feedback)
                : _headerBytes;
            var budget = (largestAcceptedBytes > 0 ? largestAcceptedBytes : ReliableBodyTarget) - header;
            var count = Stage(ordered, staged, offset, budget);
            var records = new SnapshotRecord[count];
            for (var i = 0; i < records.Length; i++)
                records[i] = staged[offset + i].Record;

            while (!stop.IsCancellationRequested)
            {
                var range = new ArraySegment<SnapshotRecord>(records, 0, count);
                try
                {
                    if (!await SubmitAsync(index, range, Array.Empty<uint>(), (byte)(index + 1)).ConfigureAwait(false))
                    {
                        admissionFailed = true;
                        break;
                    }

                    if (index == 0)
                        firstAccepted = true;
                    var acceptedBytes = header;
                    for (var i = 0; i < count; i++)
                    {
                        acceptedBytes += records[i].WireBytes;
                        submitted.Add(staged[offset + i]);
                    }
                    largestAcceptedBytes = Math.Max(largestAcceptedBytes, acceptedBytes);
                    index++;
                    break;
                }
                catch (ZlinkSubmitException error) when (error.IsMessageTooLarge)
                {
                    if (count > 1)
                    {
                        count /= 2;
                        continue;
                    }
                    NetworkSyncMetrics.RecordOversizedObject();
                    oversized.Add(records[0]);
                    submitted.Add(staged[offset]);
                    break;
                }
            }
            offset += count;
            if (offset == staged.Count)
            {
                staged.Clear();
                offset = 0;
            }
        }

        if (index == 0 && !admissionFailed && !stop.IsCancellationRequested)
        {
            firstAccepted = await SubmitAsync(0, Array.Empty<SnapshotRecord>(), Array.Empty<uint>(), 1)
                .ConfigureAwait(false);
            if (firstAccepted)
                index++;
        }

        if (oversized.Count != 0)
        {
            var reliable = await SendReliableAsync(index, oversized.ToArray(), stop).ConfigureAwait(false);
            firstAccepted |= index == 0 && reliable.FirstAccepted;
            index = reliable.NextIndex;
        }
        return new(index, largestAcceptedBytes, firstAccepted);
    }

    public async Task<Result> SendReliableAsync(ushort index, SnapshotRecord[] records, CancellationToken stop)
    {
        var cursor = 0;
        var firstAccepted = false;
        do
        {
            if (stop.IsCancellationRequested)
                break;
            var header = index == 0
                ? ObjectWire.HeaderBytes(anchor.MatchId, anchor.SnapshotUs.HasValue, feedback)
                : _headerBytes;
            var count = PrefixLength(records, cursor, ReliableBodyTarget - header);
            var accepted = await SubmitAsync(index, new ArraySegment<SnapshotRecord>(records, cursor, count),
                Array.Empty<uint>(), null).ConfigureAwait(false);
            firstAccepted |= index == 0 && accepted;
            index++;
            cursor += count;
        } while (cursor < records.Length);

        return new(index, 0, firstAccepted);
    }

    public int RemovalPacketCapacity => (ReliableBodyTarget
        - ObjectWire.HeaderBytes(anchor.MatchId, anchor.SnapshotUs.HasValue, feedback)) / sizeof(uint);

    public async Task<Result> SendRemovalsAsync(Task<Result>? previous, bool sameOpportunity,
        ArraySegment<uint> removed, CancellationToken stop, DeletionSend deletion)
    {
        var preceding = previous is null ? default : await previous.ConfigureAwait(false);
        var index = sameOpportunity ? preceding.NextIndex : (ushort)0;
        if (stop.IsCancellationRequested)
            return new(index, 0, false);

        var accepted = await SubmitAsync(index, Array.Empty<SnapshotRecord>(), removed, null, deletion).ConfigureAwait(false);
        return new((ushort)(index + 1), sameOpportunity ? preceding.AcceptedBytes : 0,
            sameOpportunity && preceding.FirstAccepted || index == 0 && accepted);
    }

    // The unsent part of a split remains at the front of the heap's output.
    private static int Stage(PriorityQueue<Candidate, (bool Existing, double NegativePoints, uint Id)> ordered,
        List<Candidate> staged, int offset, int budget)
    {
        if (offset == staged.Count)
            staged.Add(ordered.Dequeue());
        var end = offset + 1;
        budget -= staged[offset].Record.WireBytes;
        while (end < staged.Count && staged[end].Record.WireBytes <= budget)
            budget -= staged[end++].Record.WireBytes;
        while (end == staged.Count && ordered.TryPeek(out var candidate, out _)
            && candidate.Record.WireBytes <= budget)
        {
            staged.Add(ordered.Dequeue());
            budget -= candidate.Record.WireBytes;
            end++;
        }
        return end - offset;
    }

    private static int PrefixLength(SnapshotRecord[] records, int cursor, int budget)
    {
        if (cursor == records.Length)
            return 0;

        // Even when the previous success was small, let Core decide whether the next object fits alone.
        var end = cursor + 1;
        budget -= records[cursor].WireBytes;
        while (end < records.Length && records[end].WireBytes <= budget)
            budget -= records[end++].WireBytes;
        return end - cursor;
    }

    private async ValueTask<bool> SubmitAsync(ushort index, ArraySegment<SnapshotRecord> records,
        ArraySegment<uint> removed, byte? channel, DeletionSend? deletion = null)
    {
        var message = new NetworkSyncObjectsV2(new ObjectPacket
        {
            MatchId = anchor.MatchId,
            Epoch = anchor.Epoch,
            Tick = anchor.Tick,
            TickUs = anchor.TickUs,
            SinceTickUs = anchor.SinceTickUs,
            SnapshotUs = anchor.SnapshotUs,
            Index = index,
            ContentType = codec,
            Feedback = index == 0 ? feedback : null,
            Records = records,
            Removed = removed,
        });

        try
        {
            var call = session.Send(message);
            if (channel is byte value)
                call = call.Unreliable(value);
            var operation = call.Async();
            if (deletion is null)
                await operation.ConfigureAwait(false);
            else
            {
                var submission = operation.AsTask();
                deletion.RecordSubmission(submission);
                await submission.ConfigureAwait(false);
            }
            return true;
        }
        catch (ZLinkFrameworkException error) when (channel.HasValue
            && error.InnerException is ZlinkSubmitException { IsMessageTooLarge: true } sizeError)
        {
            throw sizeError;
        }
        catch (ZlinkSubmitException error) when (channel is null || !error.IsMessageTooLarge)
        {
            LogFailure(error);
            return false;
        }
        catch (ZLinkFrameworkException error)
        {
            LogFailure(error);
            return false;
        }
    }

    private void LogFailure(Exception error) =>
        logger.LogWarning(error, "Network sync send admission failed for Actor {ActorId}.", actorId);
}
