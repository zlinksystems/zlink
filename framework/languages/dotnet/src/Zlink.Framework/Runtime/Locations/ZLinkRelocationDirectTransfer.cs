using System.Buffers;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Source-side relocation payload for the direct-transfer contract
/// (spec 28 §4.2). The captured relocation envelope is encoded once into
/// memory; the encoded logical stream is the single handoff origin, split
/// into relocationState (command 52) chunks. The manifest values
/// (total length, chunk count, CRC-32C) are carried by relocationPrepare
/// (command 40) and verified by the target after reassembly.
/// </summary>
internal sealed class ZLinkRelocationTransferPayload
{
    private readonly ReadOnlyMemory<byte> _encoded;

    private ZLinkRelocationTransferPayload(ReadOnlyMemory<byte> encoded, int chunkBytes)
    {
        _encoded = encoded;
        ChunkBytes = chunkBytes;
        ChunkCount = (int)(((long)encoded.Length + chunkBytes - 1) / chunkBytes);
        ChecksumCrc32c = ZLinkCrc32C.Compute(encoded.Span);
    }

    internal long TotalLength => _encoded.Length;

    internal uint ChecksumCrc32c { get; }

    internal int ChunkCount { get; }

    internal int ChunkBytes { get; }

    internal ReadOnlyMemory<byte> Encoded => _encoded;

    /// <summary>
    /// Encodes the envelope's logical stream into memory and fixes the chunk
    /// plan. The effective chunk size is the configured limit, grown only
    /// when the wire chunk-count bound (4096) would otherwise be exceeded,
    /// and never beyond the wire chunk-byte bound (64 MiB).
    /// </summary>
    internal static ZLinkRelocationTransferPayload Create(
        ZLinkRelocationEnvelope envelope,
        long effectiveChunkLimit
    )
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (effectiveChunkLimit <= 0)
            throw new ArgumentOutOfRangeException(nameof(effectiveChunkLimit));
        var logicalStream = envelope.CanonicalLogicalStream;
        var encoded =
            !logicalStream.IsEmpty && logicalStream.IsSingleSegment
                ? logicalStream.First
                : ZLinkRelocationEnvelopeCodec.Encode(envelope);
        if (encoded.IsEmpty)
            throw new InvalidOperationException("The relocation logical stream is empty.");
        var chunkBytes = Math.Min(
            effectiveChunkLimit,
            ZLinkServiceWireCodec.RelocationChunkBytesBound
        );
        var minimumChunkBytes =
            ((long)encoded.Length + ZLinkServiceWireCodec.RelocationChunkCountBound - 1)
            / ZLinkServiceWireCodec.RelocationChunkCountBound;
        chunkBytes = Math.Max(chunkBytes, minimumChunkBytes);
        if (chunkBytes > ZLinkServiceWireCodec.RelocationChunkBytesBound)
            throw new InvalidOperationException(
                "The relocation payload exceeds the wire chunk bounds."
            );
        return new ZLinkRelocationTransferPayload(encoded, checked((int)chunkBytes));
    }

    internal ReadOnlyMemory<byte> Chunk(int ordinal)
    {
        if (ordinal < 0 || ordinal >= ChunkCount)
            throw new ArgumentOutOfRangeException(nameof(ordinal));
        var offset = (long)ordinal * ChunkBytes;
        var length = (int)Math.Min(ChunkBytes, _encoded.Length - offset);
        return _encoded.Slice(checked((int)offset), length);
    }
}

/// <summary>
/// Stages complete relocation records from ordered command 52 chunks. The generated
/// validator owns stream framing, total length and CRC. The target receives a
/// projected envelope only after the final chunk completes those checks.
/// </summary>
internal sealed class ZLinkRelocationChunkAssembler : IDisposable
{
    private readonly ZLinkRelocationEnvelopeCodec.CanonicalStreamProjection _projection = new();
    private readonly ServiceWireValidator.RelocationStreamValidator _validator;
    private readonly ZLinkStateLane _lane = new();
    private readonly List<ReadOnlyMemory<byte>> _chunks = [];
    private readonly TaskCompletionSource<ZLinkRelocationEnvelope> _completed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal ZLinkRelocationChunkAssembler(ulong totalLength, uint chunkCount, uint checksumCrc32c)
    {
        if (
            totalLength == 0
            || totalLength > ServiceWireValidator.BOUNDS.relocationEnvelopeBytes
            || chunkCount is 0
            || chunkCount > ZLinkServiceWireCodec.RelocationChunkCountBound
        )
            throw new ZLinkRelocationDataLostException(
                "The relocation payload manifest bounds are invalid."
            );
        TotalLength = totalLength;
        ChunkCount = chunkCount;
        ChecksumCrc32c = checksumCrc32c;
        _validator = new(totalLength, checksumCrc32c, onRecord: _projection.Add);
    }

    internal ulong TotalLength { get; }

    internal uint ChunkCount { get; }

    internal uint ChecksumCrc32c { get; }

    internal int AppendedChunkCount => AwaitStateLane(_lane.RunAsync(() => _chunks.Count));

    internal Task<ZLinkRelocationEnvelope> Completed => _completed.Task;

    internal void Fail(Exception failure) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _validator.Dispose();
                _completed.TrySetException(failure);
            })
        );

    public void Dispose() => AwaitStateLane(_lane.RunAsync(_validator.Dispose));

    /// <summary>Feeds the next ordered chunk to the validator while its owner retains the bytes.</summary>
    internal void Append(uint ordinal, ReadOnlyMemory<byte> data) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (ordinal < _chunks.Count)
                {
                    if (data.Length != _chunks[checked((int)ordinal)].Length)
                        throw new ZLinkRelocationDataLostException(
                            "A duplicate relocation chunk changed its length."
                        );
                    return;
                }
                if (ordinal != _chunks.Count || ordinal >= ChunkCount || data.IsEmpty)
                    throw new ZLinkRelocationDataLostException(
                        "A relocation chunk violated its declared manifest."
                    );

                try
                {
                    var error = _validator.Push(data.Span);
                    if (error is null && ordinal + 1 == ChunkCount)
                        error = _validator.Finish();
                    if (error is { } failure)
                        throw new ZLinkRelocationDataLostException(
                            $"Invalid relocation logical stream at {failure.Field} ({failure.Rule})."
                        );
                    _chunks.Add(data);
                    if (ordinal + 1 == ChunkCount)
                        _completed.TrySetResult(
                            _projection.Complete(default) with
                            {
                                CanonicalLogicalStream = OwnedStream(),
                            }
                        );
                }
                catch (Exception error)
                    when (error is InvalidDataException or ArgumentException or OverflowException)
                {
                    throw new ZLinkRelocationDataLostException(
                        "The direct relocation logical stream is invalid.",
                        error
                    );
                }
            })
        );

    private ReadOnlySequence<byte> OwnedStream()
    {
        if (_chunks.Count == 1)
            return new(_chunks[0]);

        // The command's protobuf chunk already owns its bytes. Link those
        // chunks so publication keeps the Prepare stream and checksum exact.
        var first = new StreamChunk(_chunks[0], 0);
        var last = first;
        for (var index = 1; index < _chunks.Count; index++)
            last = last.Append(_chunks[index]);
        return new(first, 0, last, last.Memory.Length);
    }

    private sealed class StreamChunk : ReadOnlySequenceSegment<byte>
    {
        internal StreamChunk(ReadOnlyMemory<byte> bytes, long offset)
        {
            Memory = bytes;
            RunningIndex = offset;
        }

        internal StreamChunk Append(ReadOnlyMemory<byte> bytes)
        {
            var next = new StreamChunk(bytes, RunningIndex + Memory.Length);
            Next = next;
            return next;
        }
    }
}

/// <summary>
/// Computes the cutover boundary values (spec 28 §4.4): the count of
/// post-capture ingress-hold records relayed via relocationData (command 31)
/// before the cutover, and a CRC-32C over the concatenated encoded frozen
/// records in relay order. The captured saved-work prefix and timers never
/// count — they travel only in relocationState chunks.
/// </summary>
internal static class ZLinkRelocationBoundaryBatch
{
    internal static uint EncodeAndComputeChecksum(
        ZLinkServiceWireCodec.RelocationDataRecord[] records
    )
    {
        var crc = uint.MaxValue;
        for (var index = 0; index < records.Length; index++)
        {
            var record = records[index];
            var parts = ZLinkServiceWireCodec.EncodeRelocationData(record);
            ZLinkCrc32C.Append(ref crc, ZLinkServiceWireCodec.ReadFrozenRecordField(parts[0]).Span);
            records[index] = record with { EncodedParts = parts };
        }
        return ~crc;
    }

    internal static uint ComputeChecksum(IEnumerable<ReadOnlyMemory<byte>> frozenRecords)
    {
        ArgumentNullException.ThrowIfNull(frozenRecords);
        var crc = uint.MaxValue;
        foreach (var record in frozenRecords)
            ZLinkCrc32C.Append(ref crc, record.Span);
        return ~crc;
    }
}

/// <summary>
/// In-flight relocation chunk byte budget (spec 28 §5.3). One instance per
/// peer connection plus one node-wide instance. Phase 1 accounting is the
/// submit-to-terminal window of each chunk; the effective budget is
/// min(configured, conservative constant) until Core exposes a per-pipe
/// accounted-charge observation API. A budget of zero disables the gate.
/// Waiters are served in FIFO order and a single chunk larger than the
/// budget is still admitted when the gate is idle — no payload size is
/// unstartable.
/// </summary>
internal sealed class ZLinkRelocationTransferBudget
{
    //  Phase 1 conservative cap: derived from the smallest per-pipe-role
    //  receive floor the mesh transport guarantees (16 MiB default frame
    //  budget for mesh peer pipes). Replace with min(configured,
    //  applied HWM / 2) once the Core observation API exists.
    internal const long ConservativeBudgetBytes = 16L * 1024 * 1024;

    private readonly long _budget;
    private readonly ZLinkStateLane _lane = new();
    private readonly Queue<(long Bytes, TaskCompletionSource Waiter)> _waiters = new();
    private long _inFlight;

    internal ZLinkRelocationTransferBudget(long configuredBudget)
    {
        if (configuredBudget < 0)
            throw new ArgumentOutOfRangeException(nameof(configuredBudget));
        _budget = configuredBudget == 0 ? 0 : Math.Min(configuredBudget, ConservativeBudgetBytes);
    }

    internal long InFlightBytes
    {
        get => AwaitStateLane(_lane.RunAsync(() => _inFlight));
    }

    internal bool Enabled => _budget > 0;

    /// <summary>
    /// Waits for headroom, then charges the chunk. Returns immediately when
    /// the budget is disabled or the gate is idle.
    /// </summary>
    internal async ValueTask ChargeAsync(long bytes, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(bytes);
        if (_budget == 0)
            return;
        var waiter = await _lane.RunAsync(() => Charge(bytes)).ConfigureAwait(false);
        if (waiter is null)
            return;
        //  Release pre-charges the admitted waiter under the gate; the
        //  awaiter only observes the completion. On cancellation the
        //  reservation is returned if the waiter had already been admitted.
        try
        {
            await waiter.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            if (waiter.Task.IsCompletedSuccessfully)
                await ReleaseAsync(bytes).ConfigureAwait(false);
            throw;
        }
    }

    internal async ValueTask ReleaseAsync(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(bytes);
        if (_budget == 0)
            return;
        var admitted = await _lane.RunAsync(() => ReleaseCore(bytes)).ConfigureAwait(false);
        if (admitted is not null)
            foreach (var waiter in admitted)
                waiter.TrySetResult();
    }

    internal void Release(long bytes) => AwaitStateLane(ReleaseAsync(bytes));

    private TaskCompletionSource? Charge(long bytes)
    {
        if (_waiters.Count == 0 && (_inFlight == 0 || _inFlight + bytes <= _budget))
        {
            _inFlight += bytes;
            return null;
        }
        var waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _waiters.Enqueue((bytes, waiter));
        return waiter;
    }

    private List<TaskCompletionSource>? ReleaseCore(long bytes)
    {
        List<TaskCompletionSource>? admitted = null;
        _inFlight = Math.Max(0, _inFlight - bytes);
        while (_waiters.Count > 0)
        {
            var (nextBytes, waiter) = _waiters.Peek();
            if (_inFlight != 0 && _inFlight + nextBytes > _budget)
                break;
            _waiters.Dequeue();
            _inFlight += nextBytes;
            (admitted ??= []).Add(waiter);
        }
        return admitted;
    }
}
