using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkRelocationTreeStored(
    ZLinkRelocationStored Root,
    long LogicalLength,
    uint LogicalChecksumCrc32c,
    int ChunkCount
);

internal sealed record ZLinkRelocationTreeRead(
    ZLinkRelocationEnvelope Envelope,
    long LogicalLength,
    uint LogicalChecksumCrc32c,
    int ChunkCount
);

/// <summary>
/// Persists the logical relocation stream as canonical ZLTC chunks and a
/// canonical ZLTM manifest. Single-chunk canonical bytes stay in memory.
/// Larger streams use a temporary file to bound the working set.
/// </summary>
internal static partial class ZLinkRelocationTreeStore
{
    private const int StreamBufferBytes = 1024 * 1024;
    internal const int ChunkBytes = (int)ZLinkServiceWireCodec.RelocationChunkBytesBound;
    internal const int MaxChunks = (int)ZLinkServiceWireCodec.RelocationChunkCountBound;
    internal const ulong MaxLogicalBytes = (ulong)ChunkBytes * MaxChunks;

    // Component concurrency and its encoded byte budget stay private so
    // applications and providers do not need to coordinate I/O scheduling.
    internal const int MaxConcurrentComponentIo = 64;
    internal const long MaxComponentIoBytes = 256L * 1024 * 1024;
    internal const int MaxOrderedStripes = 64;

    private const int FrameHeaderBytes = 11;
    private const int FrameChecksumBytes = 4;
    private const int InventoryDigestBytes = 32;
    private const int MaxManifestBytes = 64 * 1024 * 1024;
    private const int MaxReferenceBytes = ServiceWireValidator.BOUNDS.relocationReferenceBytes;
    private static readonly TimeSpan RenewThreshold = TimeSpan.FromHours(12);

    internal static async ValueTask<ZLinkRelocationTreeStored> PutAsync(
        IZLinkRelocationRepository store,
        ZLinkRelocationEnvelope envelope,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(envelope);
        if (envelope.InventoryDigest.Length != InventoryDigestBytes)
            throw new InvalidOperationException("Relocation inventory digest must be SHA-256.");
        if (CanUseParticipantComponents(envelope))
            return await PutParticipantComponentsAsync(
                    store,
                    envelope,
                    retention,
                    cancellationToken
                )
                .ConfigureAwait(false);

        ArraySegment<byte> contiguous = default;
        var path =
            envelope.CanonicalLogicalStream.IsSingleSegment
            && envelope.CanonicalLogicalStream.Length is > 0 and <= ChunkBytes
            && MemoryMarshal.TryGetArray(envelope.CanonicalLogicalStream.First, out contiguous)
                ? null
                : Path.GetTempFileName();
        try
        {
            await using Stream input = path is null
                ? new MemoryStream(
                    contiguous.Array!,
                    contiguous.Offset,
                    contiguous.Count,
                    writable: false
                )
                : new FileStream(
                    path,
                    FileMode.Truncate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    StreamBufferBytes,
                    FileOptions.Asynchronous | FileOptions.SequentialScan
                );
            if (path is not null)
            {
                ZLinkRelocationEnvelopeCodec.EncodeTo(input, envelope);
                await input.FlushAsync(cancellationToken).ConfigureAwait(false);
                input.Position = 0;
            }

            return await PutStreamAsync(
                    store,
                    input,
                    envelope.InventoryDigest,
                    retention,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            if (path is not null)
                File.Delete(path);
        }
    }

    private static async ValueTask<ZLinkRelocationTreeStored> PutStreamAsync(
        IZLinkRelocationRepository store,
        Stream input,
        ReadOnlyMemory<byte> inventoryDigest,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        var logicalLength = input.Length;
        if (logicalLength <= 0 || (ulong)logicalLength > MaxLogicalBytes)
            throw new InvalidOperationException(
                $"Relocation logical stream exceeds its {MaxLogicalBytes} byte bound."
            );
        var chunkCount = CalculateChunkCount(checked((ulong)logicalLength));

        var chunks = new ChunkEntry[chunkCount];
        var logicalCrcState = uint.MaxValue;
        for (var firstOrder = 0; firstOrder < chunkCount; )
        {
            var batch = new List<EncodedChunk>(MaxConcurrentComponentIo);
            long batchBytes = 0;
            while (firstOrder + batch.Count < chunkCount && batch.Count < MaxConcurrentComponentIo)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var order = firstOrder + batch.Count;
                var dataLength = checked((int)Math.Min(ChunkBytes, logicalLength - input.Position));
                var encodedLength = MeasureChunkEncodedLength(checked((uint)order), dataLength);
                if (batch.Count != 0 && batchBytes > MaxComponentIoBytes - encodedLength)
                    break;
                var data = new byte[dataLength];
                await input.ReadExactlyAsync(data, cancellationToken).ConfigureAwait(false);
                var dataChecksum = ZLinkCrc32C.Compute(data);
                ZLinkCrc32C.Append(ref logicalCrcState, data);
                var encoded = EncodeChunk(checked((uint)order), data);
                batch.Add(new EncodedChunk(order, dataLength, dataChecksum, encoded));
                batchBytes = checked(batchBytes + encoded.LongLength);
            }

            var storedBatch = await Task.WhenAll(
                    batch.Select(chunk =>
                        PutVerifiedAsync(store, chunk.Encoded, retention, cancellationToken)
                            .AsTask()
                    )
                )
                .ConfigureAwait(false);
            for (var index = 0; index < batch.Count; index++)
            {
                var chunk = batch[index];
                var stored = storedBatch[index];
                chunks[chunk.Order] = new ChunkEntry(
                    checked((uint)chunk.Order),
                    stored.Reference,
                    checked((ulong)chunk.DataLength),
                    chunk.DataChecksumCrc32c
                );
            }
            firstOrder += batch.Count;
        }

        var logicalChecksum = ~logicalCrcState;
        var manifest = EncodeManifest(
            checked((ulong)logicalLength),
            logicalChecksum,
            inventoryDigest.Span,
            chunks
        );
        var root = await PutVerifiedAsync(store, manifest, retention, cancellationToken)
            .ConfigureAwait(false);
        return new ZLinkRelocationTreeStored(root, logicalLength, logicalChecksum, chunks.Length);
    }

    internal static int CalculateChunkCount(ulong logicalLength)
    {
        if (logicalLength is 0 or > MaxLogicalBytes)
            throw new InvalidOperationException(
                $"Relocation logical stream exceeds its {MaxLogicalBytes} byte bound."
            );
        var count = checked((int)((logicalLength + (ulong)ChunkBytes - 1) / (ulong)ChunkBytes));
        if (count > MaxChunks)
            throw new InvalidOperationException(
                $"Relocation logical stream exceeds {MaxChunks} chunks."
            );
        return count;
    }

    internal static async ValueTask<ZLinkRelocationEnvelope> GetAsync(
        IZLinkRelocationRepository store,
        string rootReference,
        uint? expectedRootChecksum,
        CancellationToken cancellationToken
    )
    {
        var read = await ReadAsync(store, rootReference, expectedRootChecksum, cancellationToken)
            .ConfigureAwait(false);
        return read.Envelope;
    }

    internal static async ValueTask<ZLinkRelocationTreeRead> ReadAsync(
        IZLinkRelocationRepository store,
        string rootReference,
        uint? expectedRootChecksum,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentException.ThrowIfNullOrWhiteSpace(rootReference);
        var root = await store
            .GetRelocationAsync(rootReference, cancellationToken)
            .ConfigureAwait(false);
        if (root is not ZLinkRelocationReadResult.Found found)
            throw DataLost($"Relocation manifest '{rootReference}' is unavailable.");
        if (
            expectedRootChecksum is { } checksum
            && ZLinkCrc32C.Compute(found.Payload.Span) != checksum
        )
            throw DataLost($"Relocation manifest '{rootReference}' checksum is invalid.");
        if (IsParticipantManifest(found.Payload.Span))
            return await ReadParticipantComponentsAsync(store, found.Payload, cancellationToken)
                .ConfigureAwait(false);
        var manifest = DecodeManifest(found.Payload.Span);
        if (manifest.Chunks.Count == 1)
        {
            var entry = manifest.Chunks[0];
            var chunk = await ReadChunkAsync(store, entry, cancellationToken).ConfigureAwait(false);
            if (
                ZLinkRelocationEnvelopeCodec.IsVersionedEnvelope(chunk.Data.Span)
                && entry.ChecksumCrc32c != manifest.LogicalChecksumCrc32c
            )
                throw DataLost("Relocation logical stream checksum is invalid.");
            try
            {
                return CreateReadResult(
                    manifest,
                    ZLinkRelocationEnvelopeCodec.DecodeOwned(
                        chunk.Data,
                        manifest.InventoryDigest,
                        (manifest.LogicalLength, manifest.LogicalChecksumCrc32c)
                    )
                );
            }
            catch (Exception error)
                when (error is InvalidDataException or EndOfStreamException or OverflowException)
            {
                throw DataLost("Relocation logical stream is malformed.", error);
            }
        }

        var path = Path.GetTempFileName();
        try
        {
            var crcState = uint.MaxValue;
            var versioned = false;
            ulong length = 0;
            await using (
                var output = new FileStream(
                    path,
                    FileMode.Truncate,
                    FileAccess.Write,
                    FileShare.None,
                    StreamBufferBytes,
                    FileOptions.Asynchronous | FileOptions.SequentialScan
                )
            )
            {
                for (var firstIndex = 0; firstIndex < manifest.Chunks.Count; )
                {
                    var count = SelectBatchCount(manifest.Chunks, firstIndex);
                    var batch = await Task.WhenAll(
                            manifest
                                .Chunks.Skip(firstIndex)
                                .Take(count)
                                .Select(entry =>
                                    ReadChunkAsync(store, entry, cancellationToken).AsTask()
                                )
                        )
                        .ConfigureAwait(false);
                    for (var index = 0; index < batch.Length; index++)
                    {
                        var chunk = batch[index];
                        if (chunk.Order != manifest.Chunks[firstIndex + index].Order)
                            throw DataLost("Relocation chunk completion order is invalid.");
                        if (firstIndex == 0 && index == 0)
                            versioned = ZLinkRelocationEnvelopeCodec.IsVersionedEnvelope(
                                chunk.Data.Span
                            );
                        if (versioned)
                            ZLinkCrc32C.Append(ref crcState, chunk.Data.Span);
                        length = checked(length + (uint)chunk.Data.Length);
                        await output
                            .WriteAsync(chunk.Data, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    firstIndex += count;
                }
                await output.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
            if (
                versioned
                && (length != manifest.LogicalLength || ~crcState != manifest.LogicalChecksumCrc32c)
            )
                throw DataLost("Relocation logical stream checksum is invalid.");

            ZLinkRelocationEnvelope envelope;
            await using (
                var input = new FileStream(
                    path,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read,
                    StreamBufferBytes,
                    FileOptions.SequentialScan
                )
            )
                envelope = ZLinkRelocationEnvelopeCodec.Decode(
                    input,
                    manifest.InventoryDigest,
                    (manifest.LogicalLength, manifest.LogicalChecksumCrc32c)
                );
            return CreateReadResult(manifest, envelope);
        }
        catch (Exception error)
            when (error is InvalidDataException or EndOfStreamException or OverflowException)
        {
            throw DataLost("Relocation logical stream is malformed.", error);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static ZLinkRelocationTreeRead CreateReadResult(
        Manifest manifest,
        ZLinkRelocationEnvelope envelope
    )
    {
        if (!envelope.InventoryDigest.Span.SequenceEqual(manifest.InventoryDigest.Span))
            throw DataLost("Relocation manifest inventory digest does not match the logical root.");
        return new ZLinkRelocationTreeRead(
            envelope,
            checked((long)manifest.LogicalLength),
            manifest.LogicalChecksumCrc32c,
            manifest.Chunks.Count
        );
    }

    internal static async ValueTask RenewTreeAsync(
        IZLinkRelocationRepository store,
        string rootReference,
        uint expectedRootChecksum,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        var root = await store
            .GetRelocationAsync(rootReference, cancellationToken)
            .ConfigureAwait(false);
        if (
            root is not ZLinkRelocationReadResult.Found found
            || ZLinkCrc32C.Compute(found.Payload.Span) != expectedRootChecksum
        )
            throw DataLost($"Relocation manifest '{rootReference}' cannot be renewed.");
        if (IsParticipantManifest(found.Payload.Span))
        {
            await RenewParticipantComponentsAsync(
                    store,
                    found.Payload,
                    retention,
                    cancellationToken
                )
                .ConfigureAwait(false);
            await RenewComponentAsync(store, rootReference, retention, cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        var manifest = DecodeManifest(found.Payload.Span);
        for (var firstIndex = 0; firstIndex < manifest.Chunks.Count; )
        {
            var count = SelectBatchCount(manifest.Chunks, firstIndex);
            await Task.WhenAll(
                    manifest
                        .Chunks.Skip(firstIndex)
                        .Take(count)
                        .Select(entry =>
                            VerifyAndRenewChunkAsync(store, entry, retention, cancellationToken)
                                .AsTask()
                        )
                )
                .ConfigureAwait(false);
            firstIndex += count;
        }
        await RenewComponentAsync(store, rootReference, retention, cancellationToken)
            .ConfigureAwait(false);
    }

    private static async ValueTask VerifyAndRenewChunkAsync(
        IZLinkRelocationRepository store,
        ChunkEntry entry,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        _ = await ReadChunkAsync(store, entry, cancellationToken).ConfigureAwait(false);
        await RenewComponentAsync(store, entry.Reference, retention, cancellationToken)
            .ConfigureAwait(false);
    }

    internal static async ValueTask DeleteTreeAsync(
        IZLinkRelocationRepository store,
        string rootReference,
        CancellationToken cancellationToken
    )
    {
        // Other trees may share chunks. Their retention removes orphaned data.
        _ = await store
            .DeleteRelocationAsync(rootReference, cancellationToken)
            .ConfigureAwait(false);
    }

    private static async ValueTask RenewComponentAsync(
        IZLinkRelocationRepository store,
        string reference,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        var result = await store
            .RenewRelocationAsync(reference, retention, cancellationToken)
            .ConfigureAwait(false);
        if (
            result is not ZLinkRelocationRenewResult.Renewed renewed
            || renewed.ExpiresAt - renewed.StoreNow <= RenewThreshold
        )
            throw DataLost($"Relocation tree component '{reference}' could not be renewed.");
    }

    private static async ValueTask<ZLinkRelocationStored> PutVerifiedAsync(
        IZLinkRelocationRepository store,
        ReadOnlyMemory<byte> encoded,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        var stored = await store
            .PutRelocationAsync(encoded, retention, cancellationToken)
            .ConfigureAwait(false);
        var checksum = ZLinkCrc32C.Compute(encoded.Span);
        if (
            string.IsNullOrWhiteSpace(stored.Reference)
            || stored.ChecksumCrc32c != checksum
            || stored.ExpiresAt - stored.StoreNow <= RenewThreshold
        )
            throw DataLost("Relocation Store returned an invalid immutable reference.");
        var read = await store
            .GetRelocationAsync(stored.Reference, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkRelocationReadResult.Found found
            || !found.Payload.Span.SequenceEqual(encoded.Span)
        )
            throw DataLost($"Relocation Store did not preserve '{stored.Reference}'.");
        return stored;
    }

    private static int SelectBatchCount(IReadOnlyList<ChunkEntry> chunks, int firstIndex) =>
        CalculateComponentBatchCountCore(chunks.Count, firstIndex, index => chunks[index].Length);

    internal static int CalculateComponentBatchCount(
        IReadOnlyList<ulong> dataLengths,
        int firstIndex
    ) =>
        CalculateComponentBatchCountCore(
            dataLengths?.Count ?? throw new ArgumentNullException(nameof(dataLengths)),
            firstIndex,
            index => dataLengths[index]
        );

    private static int CalculateComponentBatchCountCore(
        int componentCount,
        int firstIndex,
        Func<int, ulong> dataLengthAt
    )
    {
        if (firstIndex < 0 || firstIndex >= componentCount)
            throw new ArgumentOutOfRangeException(nameof(firstIndex));
        var count = 0;
        long bytes = 0;
        while (firstIndex + count < componentCount && count < MaxConcurrentComponentIo)
        {
            var index = firstIndex + count;
            var dataLength = checked((int)dataLengthAt(index));
            if (dataLength is < 1 or > ChunkBytes)
                throw new ArgumentOutOfRangeException(nameof(dataLengthAt));
            var encodedLength = MeasureChunkEncodedLength(checked((uint)index), dataLength);
            if (count != 0 && bytes > MaxComponentIoBytes - encodedLength)
                break;
            bytes = checked(bytes + encodedLength);
            count++;
        }
        return count;
    }

    private static int MeasureChunkEncodedLength(uint order, int dataLength) =>
        checked(
            ServiceWireValidator.DURABLE_OVERHEAD
            + CodedOutputStream.ComputeTagSize(Pb.RelocationDataChunkV2.OrderFieldNumber)
            + CodedOutputStream.ComputeUInt32Size(order)
            + CodedOutputStream.ComputeTagSize(Pb.RelocationDataChunkV2.DataFieldNumber)
            + CodedOutputStream.ComputeLengthSize(dataLength)
            + dataLength
        );

    private static async ValueTask<DecodedChunk> ReadChunkAsync(
        IZLinkRelocationRepository store,
        ChunkEntry entry,
        CancellationToken cancellationToken,
        TimeSpan? renewRetention = null
    )
    {
        var read = await store
            .GetRelocationAsync(entry.Reference, cancellationToken)
            .ConfigureAwait(false);
        if (read is not ZLinkRelocationReadResult.Found chunk)
            throw DataLost($"Relocation chunk '{entry.Reference}' is unavailable.");
        var decoded = DecodeChunk(chunk.Payload, entry);
        if (renewRetention is { } retention && chunk.ExpiresAt - chunk.StoreNow <= RenewThreshold)
            await RenewComponentAsync(store, entry.Reference, retention, cancellationToken)
                .ConfigureAwait(false);
        return decoded;
    }

    private static byte[] EncodeManifest(
        ulong logicalLength,
        uint logicalChecksum,
        ReadOnlySpan<byte> inventoryDigest,
        IReadOnlyList<ChunkEntry> chunks
    )
    {
        var format = ServiceWireValidator.DURABLE.RelocationManifestV2;
        var body = new Pb.RelocationManifestV2
        {
            TotalLength = logicalLength,
            TotalChecksumCrc32C = logicalChecksum,
            InventoryDigestSha256 = ByteString.CopyFrom(inventoryDigest),
            Chunks = new(),
        };
        body.Chunks.Items.AddRange(
            chunks.Select(static entry => new Pb.RelocationChunkEntryV1
            {
                Order = entry.Order,
                Reference = entry.Reference,
                Length = entry.Length,
                ChecksumCrc32C = entry.ChecksumCrc32c,
            })
        );
        if (ServiceWireValidator.Validate(body) is { } error)
            throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        return ZLinkServiceDurableEnvelope.Encode(format, body);
    }

    private static Manifest DecodeManifest(ReadOnlySpan<byte> encoded)
    {
        var format = ServiceWireValidator.DURABLE.RelocationManifestV2;
        Pb.RelocationManifestV2 body;
        try
        {
            body = ZLinkServiceDurableEnvelope.Decode(
                format,
                encoded,
                Pb.RelocationManifestV2.Parser
            );
            if (ServiceWireValidator.Validate(body) is { } error)
                throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        }
        catch (Exception error)
            when (error is InvalidDataException or InvalidProtocolBufferException)
        {
            throw DataLost("Relocation manifest frame is invalid.", error);
        }

        var entries = body.Chunks.Items;
        if (entries.Count == 0)
            throw DataLost("Relocation manifest has no chunks.");
        var chunks = new ChunkEntry[entries.Count];
        ulong total = 0;
        for (var index = 0; index < chunks.Length; index++)
        {
            var entry = entries[index];
            if (entry.Order != (uint)index)
                throw DataLost("Relocation manifest chunk order is invalid.");
            if (
                entry.Length > ChunkBytes
                || index < chunks.Length - 1 && entry.Length != ChunkBytes
            )
                throw DataLost("Relocation manifest chunk length is invalid.");
            total = checked(total + entry.Length);
            chunks[index] = new ChunkEntry(
                entry.Order,
                entry.Reference,
                entry.Length,
                entry.ChecksumCrc32C
            );
        }
        if (total != body.TotalLength)
            throw DataLost("Relocation manifest length is invalid.");
        return new Manifest(
            body.TotalLength,
            body.TotalChecksumCrc32C,
            body.InventoryDigestSha256.Memory,
            chunks
        );
    }

    private static byte[] EncodeChunk(uint order, ReadOnlyMemory<byte> data)
    {
        var format = ServiceWireValidator.DURABLE.RelocationDataChunkV2;
        var chunk = new Pb.RelocationDataChunkV2
        {
            Order = order,
            Data = ByteString.CopyFrom(data.Span),
        };
        if (ServiceWireValidator.Validate(chunk) is { } error)
            throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        return ZLinkServiceDurableEnvelope.Encode(format, chunk);
    }

    private static DecodedChunk DecodeChunk(ReadOnlyMemory<byte> encoded, ChunkEntry expected)
    {
        var format = ServiceWireValidator.DURABLE.RelocationDataChunkV2;
        Pb.RelocationDataChunkV2 body;
        try
        {
            body = ZLinkServiceDurableEnvelope.Decode(
                format,
                encoded.Span,
                Pb.RelocationDataChunkV2.Parser
            );
            if (ServiceWireValidator.Validate(body) is { } error)
                throw ZLinkServiceDurableEnvelope.InvalidRecord(format, error);
        }
        catch (Exception error)
            when (error is InvalidDataException or InvalidProtocolBufferException)
        {
            throw DataLost("Relocation chunk frame is invalid.", error);
        }
        if (body.Order != expected.Order || (ulong)body.Data.Length != expected.Length)
            throw DataLost("Relocation chunk envelope is invalid.");
        if (ZLinkCrc32C.Compute(body.Data.Span) != expected.ChecksumCrc32c)
            throw DataLost("Relocation chunk data checksum is invalid.");
        return new DecodedChunk(body.Order, body.Data.Memory);
    }

    private static void WriteFrameHeader(
        Span<byte> encoded,
        ReadOnlySpan<byte> magic,
        uint bodyLength
    )
    {
        magic.CopyTo(encoded);
        encoded[4] = 1;
        BinaryPrimitives.WriteUInt16BigEndian(encoded[5..7], 0);
        BinaryPrimitives.WriteUInt32BigEndian(encoded[7..11], bodyLength);
    }

    private static void WriteFrameChecksum(Span<byte> encoded) =>
        BinaryPrimitives.WriteUInt32BigEndian(
            encoded[^FrameChecksumBytes..],
            ZLinkCrc32C.Compute(encoded[..^FrameChecksumBytes])
        );

    private static ReadOnlySpan<byte> DecodeFrame(
        ReadOnlySpan<byte> encoded,
        ReadOnlySpan<byte> magic
    )
    {
        if (
            encoded.Length < FrameHeaderBytes + FrameChecksumBytes
            || !encoded[..4].SequenceEqual(magic)
            || encoded[4] != 1
            || BinaryPrimitives.ReadUInt16BigEndian(encoded[5..7]) != 0
        )
            throw DataLost("Relocation frame header is invalid.");
        var bodyLength = BinaryPrimitives.ReadUInt32BigEndian(encoded[7..11]);
        if (
            encoded.Length != FrameHeaderBytes + checked((int)bodyLength) + FrameChecksumBytes
            || ZLinkCrc32C.Compute(encoded[..^FrameChecksumBytes])
                != BinaryPrimitives.ReadUInt32BigEndian(encoded[^FrameChecksumBytes..])
        )
            throw DataLost("Relocation frame length or checksum is invalid.");
        return encoded.Slice(FrameHeaderBytes, checked((int)bodyLength));
    }

    private static byte ReadByte(ReadOnlySpan<byte> value, ref int offset)
    {
        if ((uint)offset >= (uint)value.Length)
            throw DataLost("Relocation manifest is truncated.");
        return value[offset++];
    }

    private static ushort ReadUInt16(ReadOnlySpan<byte> value, ref int offset)
    {
        var bytes = ReadBytes(value, ref offset, 2);
        return BinaryPrimitives.ReadUInt16BigEndian(bytes);
    }

    private static uint ReadUInt32(ReadOnlySpan<byte> value, ref int offset)
    {
        var bytes = ReadBytes(value, ref offset, 4);
        return BinaryPrimitives.ReadUInt32BigEndian(bytes);
    }

    private static ulong ReadUInt64(ReadOnlySpan<byte> value, ref int offset)
    {
        var bytes = ReadBytes(value, ref offset, 8);
        return BinaryPrimitives.ReadUInt64BigEndian(bytes);
    }

    private static ReadOnlySpan<byte> ReadBytes(
        ReadOnlySpan<byte> value,
        ref int offset,
        int length
    )
    {
        if (length < 0 || offset > value.Length - length)
            throw DataLost("Relocation manifest is truncated.");
        var result = value.Slice(offset, length);
        offset += length;
        return result;
    }

    private static ZLinkRelocationDataLostException DataLost(
        string message,
        Exception? error = null
    ) => new(message, error);

    private sealed record Manifest(
        ulong LogicalLength,
        uint LogicalChecksumCrc32c,
        ReadOnlyMemory<byte> InventoryDigest,
        IReadOnlyList<ChunkEntry> Chunks
    );

    private sealed record ChunkEntry(
        uint Order,
        string Reference,
        ulong Length,
        uint ChecksumCrc32c
    );

    private sealed record EncodedChunk(
        int Order,
        int DataLength,
        uint DataChecksumCrc32c,
        ReadOnlyMemory<byte> Encoded
    );

    private sealed record DecodedChunk(uint Order, ReadOnlyMemory<byte> Data);
}
