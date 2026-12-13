using System.Buffers.Binary;
using System.Text;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkRelocationPublicationRequest(
    ZLinkAuthorityKey AuthorityKey,
    string ExpectedStoreVersion,
    ReadOnlyMemory<byte> ApplicationAuthorityPayload,
    ZLinkRelocationEnvelope Envelope,
    ZLinkAuthorityRelocation.CoordinatorFence Source,
    ZLinkAuthorityRelocation.TargetFence Target
);

internal sealed record ZLinkPublishedRelocation(
    ZLinkAuthoritySnapshot Authority,
    ZLinkRelocationStored Relocation,
    ZLinkRelocationEnvelope Envelope
);

internal sealed record ZLinkPreparedRelocation(
    ZLinkRelocationStored Relocation,
    ZLinkRelocationEnvelope Envelope
)
{
    /// <summary>Total length of the encoded logical payload stream.</summary>
    internal long LogicalLength { get; init; }

    /// <summary>CRC-32C over the complete encoded logical payload.</summary>
    internal uint LogicalChecksumCrc32c { get; init; }

    /// <summary>Chunk count of the persisted logical payload stream.</summary>
    internal int ChunkCount { get; init; }

    internal ZLinkRelocationManifestReference Reference =>
        new(
            Relocation.Reference,
            Relocation.ChecksumCrc32c,
            Envelope.AggregateId,
            Envelope.AggregateGeneration,
            Envelope.InventoryDigest
        );
}

internal sealed record ZLinkRelocationManifestReference(
    string Reference,
    uint ChecksumCrc32c,
    Guid AggregateId,
    ulong AggregateGeneration,
    ReadOnlyMemory<byte> InventoryDigest
);

internal sealed class ZLinkRelocationDataLostException(
    string message,
    Exception? innerException = null
) : IOException(message, innerException)
{
    internal bool IsMissingInventoryRecord { get; init; }
}

internal sealed class ZLinkRelocationPublicationConflictException(ZLinkAuthorityReadResult current)
    : InvalidOperationException("The relocation authority publication conflicted.")
{
    internal ZLinkAuthorityReadResult Current { get; } = current;
}

internal sealed class ZLinkRelocationPublicationCoordinator(
    IZLinkRuntimeFailureReporter failureReporter,
    IZLinkLocationRepository authorityStore,
    IZLinkRelocationRepository relocationStore
)
{
    private static readonly TimeSpan Retention = TimeSpan.FromHours(24);

    internal async ValueTask<ZLinkPublishedRelocation> PublishAsync(
        ZLinkRelocationPublicationRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateRequest(request);
        cancellationToken.ThrowIfCancellationRequested();

        var prepared = await PrepareAsync(request.Envelope, cancellationToken)
            .ConfigureAwait(false);
        return await PublishPreparedAsync(request, prepared, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkPreparedRelocation> PrepareAsync(
        ZLinkRelocationEnvelope envelope,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();
        var tree = await ZLinkRelocationTreeStore
            .PutAsync(relocationStore, envelope, Retention, cancellationToken)
            .ConfigureAwait(false);
        var stored = tree.Root;
        try
        {
            return new ZLinkPreparedRelocation(stored, envelope)
            {
                LogicalLength = tree.LogicalLength,
                LogicalChecksumCrc32c = tree.LogicalChecksumCrc32c,
                ChunkCount = tree.ChunkCount,
            };
        }
        catch
        {
            await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
            throw;
        }
    }

    internal ValueTask DiscardPreparedAsync(
        ZLinkPreparedRelocation prepared,
        CancellationToken stopDeadline = default
    )
    {
        ArgumentNullException.ThrowIfNull(prepared);
        return DeleteOrphanAsync(prepared.Relocation.Reference, stopDeadline);
    }

    internal async ValueTask<ZLinkPublishedRelocation> PublishPreparedAsync(
        ZLinkRelocationPublicationRequest request,
        ZLinkPreparedRelocation prepared,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(prepared);
        ValidateRequest(request);
        ValidatePrepared(request.Envelope, prepared);
        if (cancellationToken.IsCancellationRequested)
        {
            await DeleteOrphanAsync(prepared.Relocation.Reference).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }

        var stored = prepared.Relocation;
        var payload = request.ApplicationAuthorityPayload;
        var relocation = new ZLinkAuthorityRelocation(
            request.Envelope.AggregateId,
            Pb.RelocationPhase.Committed,
            request.Source.Identity,
            request.Target,
            request.Source,
            Convert.ToHexString(request.Envelope.InventoryDigest.Span).ToLowerInvariant(),
            checked((ulong)request.Envelope.CanonicalApplicationVersion)
        );
        try
        {
            await ZLinkRelocationTreeStore
                .RenewTreeAsync(
                    relocationStore,
                    stored.Reference,
                    stored.ChecksumCrc32c,
                    Retention,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
            throw;
        }

        try
        {
            var result = await authorityStore
                .CompareExchangeAuthorityAsync(
                    request.AuthorityKey,
                    request.ExpectedStoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        TargetOwner: null,
                        TargetAllocation: null
                    )
                    {
                        Relocation = relocation,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            switch (result)
            {
                case ZLinkAuthorityCompareExchangeResult.Stored success:
                    if (!MatchesPublication(success.Snapshot, relocation, payload))
                        throw new InvalidDataException(
                            "Authority Store did not preserve the relocation publication."
                        );
                    return new ZLinkPublishedRelocation(success.Snapshot, stored, request.Envelope);

                case ZLinkAuthorityCompareExchangeResult.Conflict conflict:
                    if (
                        TryReconcilePublished(
                            conflict.Current,
                            relocation,
                            payload,
                            out var reconciled
                        )
                    )
                        return new ZLinkPublishedRelocation(reconciled, stored, request.Envelope);
                    await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
                    throw new ZLinkRelocationPublicationConflictException(conflict.Current);

                case ZLinkAuthorityCompareExchangeResult.GenerationExhausted:
                    await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
                    throw new ZLinkAuthorityGenerationExhaustedException(
                        "publishing relocation authority"
                    );

                default:
                    await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
                    throw new InvalidOperationException(
                        "The authority store returned an invalid relocation publication result."
                    );
            }
        }
        catch (ZLinkRelocationPublicationConflictException)
        {
            throw;
        }
        catch (Exception publicationFailure)
        {
            // A provider exception or waiter cancellation can happen after the
            // CAS committed. Reconcile against the authority before deleting the
            // immutable root, because deleting a published root is data loss.
            ZLinkAuthorityReadResult current;
            try
            {
                current = await authorityStore
                    .ReadAuthorityAsync(request.AuthorityKey, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception reconciliationFailure)
            {
                throw new AggregateException(publicationFailure, reconciliationFailure);
            }
            if (TryReconcilePublished(current, relocation, payload, out var reconciled))
            {
                return new ZLinkPublishedRelocation(reconciled, stored, request.Envelope);
            }

            await DeleteOrphanAsync(stored.Reference).ConfigureAwait(false);
            throw;
        }
    }

    internal async ValueTask<ZLinkRelocationEnvelope> ReadPreparedAsync(
        ZLinkRelocationManifestReference reference,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(reference);
        ValidateManifestReference(reference);
        var envelope = await ZLinkRelocationTreeStore
            .GetAsync(
                relocationStore,
                reference.Reference,
                reference.ChecksumCrc32c,
                cancellationToken
            )
            .ConfigureAwait(false);
        return ValidateRoot(envelope, reference);
    }

    internal async ValueTask<ZLinkAuthoritySnapshot?> ReleasePublishedAsync(
        ZLinkAuthorityKey key,
        string reference,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Value);
        ArgumentException.ThrowIfNullOrWhiteSpace(reference);
        var read = await authorityStore
            .ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || !ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var publication
            )
            || !string.Equals(publication.Reference, reference, StringComparison.Ordinal)
        )
            return null;
        var released = await authorityStore
            .CompareExchangeAuthorityAsync(
                key,
                found.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    publication.ApplicationPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (released is ZLinkAuthorityCompareExchangeResult.Stored stored)
        {
            await DeleteOrphanAsync(reference).ConfigureAwait(false);
            return stored.Snapshot;
        }
        return null;
    }

    private static ZLinkRelocationEnvelope ValidateRoot(
        ZLinkRelocationEnvelope envelope,
        ZLinkRelocationManifestReference reference
    )
    {
        if (
            !envelope.CanonicalLogicalStream.IsEmpty
            || (
                envelope.Participants.Count > 0
                && envelope.Participants.All(participant =>
                    ZLinkCanonicalParticipantRecoveryCodec.IsEncoded(
                        participant.RecoveryPayload.Span
                    )
                )
            )
        )
        {
            if (envelope.AggregateId != reference.AggregateId)
                throw new ZLinkRelocationDataLostException(
                    $"Relocation root '{reference.Reference}' does not match its manifest."
                );
            return envelope with { AggregateGeneration = reference.AggregateGeneration };
        }
        if (
            envelope.AggregateId != reference.AggregateId
            || envelope.AggregateGeneration != reference.AggregateGeneration
            || !envelope.InventoryDigest.Span.SequenceEqual(reference.InventoryDigest.Span)
        )
            throw new ZLinkRelocationDataLostException(
                $"Relocation root '{reference.Reference}' does not match its manifest."
            );
        return envelope;
    }

    private async ValueTask DeleteOrphanAsync(
        string reference,
        CancellationToken stopDeadline = default
    )
    {
        try
        {
            stopDeadline.ThrowIfCancellationRequested();
            await ZLinkRelocationTreeStore
                .DeleteTreeAsync(relocationStore, reference, stopDeadline)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopDeadline.IsCancellationRequested)
        {
            // Retention expires the unreferenced relocation data.
        }
        catch (Exception exception)
        {
            failureReporter.ReportRuntimeTaskException(nameof(DeleteOrphanAsync), exception);
        }
    }

    private static void ValidateRequest(ZLinkRelocationPublicationRequest request)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(request.AuthorityKey.Value);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.Target.OwnerId);
        if (
            request.Target.OwnerLeaseGeneration is 0 or > long.MaxValue
            || request.Target.NodeGeneration == 0
            || request.Target.AttemptGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(request), "The target fence is invalid.");
        if (
            request.ApplicationAuthorityPayload.Length
            > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes
        )
            throw new ArgumentOutOfRangeException(
                nameof(request),
                $"The application authority payload cannot exceed {ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes} bytes."
            );
    }

    private static void ValidatePrepared(
        ZLinkRelocationEnvelope requested,
        ZLinkPreparedRelocation prepared
    )
    {
        var reference = prepared.Reference;
        ValidateManifestReference(reference);
        if (
            requested.AggregateId != reference.AggregateId
            || requested.AggregateGeneration != reference.AggregateGeneration
            || !requested.InventoryDigest.Span.SequenceEqual(reference.InventoryDigest.Span)
        )
            throw new ArgumentException(
                "The prepared relocation does not match the publication request.",
                nameof(prepared)
            );
        if (
            !ZLinkRelocationEnvelopeCodec
                .ComputeEncodedSha256(requested)
                .AsSpan()
                .SequenceEqual(ZLinkRelocationEnvelopeCodec.ComputeEncodedSha256(prepared.Envelope))
        )
            throw new ArgumentException(
                "The prepared relocation root does not match the publication request.",
                nameof(prepared)
            );
    }

    private static void ValidateManifestReference(ZLinkRelocationManifestReference reference)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reference.Reference);
        if (
            reference.AggregateId == Guid.Empty
            || reference.AggregateGeneration is 0 or > long.MaxValue
            || reference.InventoryDigest.Length != 32
        )
            throw new ArgumentException(
                "The relocation manifest reference is invalid.",
                nameof(reference)
            );
    }

    private static bool TryReconcilePublished(
        ZLinkAuthorityReadResult current,
        ZLinkAuthorityRelocation relocation,
        ReadOnlyMemory<byte> payload,
        out ZLinkAuthoritySnapshot snapshot
    )
    {
        if (
            current is ZLinkAuthorityReadResult.Found found
            && MatchesPublication(found.Snapshot, relocation, payload)
        )
        {
            snapshot = found.Snapshot;
            return true;
        }
        snapshot = null!;
        return false;
    }

    private static bool MatchesPublication(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkAuthorityRelocation relocation,
        ReadOnlyMemory<byte> payload
    ) =>
        snapshot.ObjectGeneration is > 0 and <= long.MaxValue
        && snapshot.AuthorityOwnerGeneration is > 0 and <= long.MaxValue
        && snapshot.Relocation == relocation
        && ZLinkAuthorityRelocation.MatchesCommittedTarget(
            snapshot,
            relocation.RelocationId,
            relocation.Target!.AttemptGeneration
        )
        && snapshot.Payload.Span.SequenceEqual(payload.Span);
}

internal sealed record ZLinkRelocationAuthorityPayload(
    string Reference,
    uint ChecksumCrc32c,
    Guid AggregateId,
    ulong AggregateGeneration,
    ReadOnlyMemory<byte> InventoryDigest,
    string TargetOwnerId,
    long TargetOwnerLeaseGeneration,
    ReadOnlyMemory<byte> ApplicationPayload
)
{
    internal bool IsCanonical { get; init; }
    internal long ApplicationVersion { get; init; }
}

internal static class ZLinkRelocationAuthorityPayloadCodec
{
    // The compatibility wrapper uses the authority payload bound for existing Store records.
    private const uint Magic = 0x5a4c4152; // ZLAR
    private const ushort Version = 1;

    internal static byte[] Encode(ZLinkRelocationAuthorityPayload payload)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        writer.Write(Magic);
        writer.Write(Version);
        WriteString(writer, payload.Reference);
        writer.Write(payload.ChecksumCrc32c);
        writer.Write(payload.AggregateId.ToByteArray());
        writer.Write(payload.AggregateGeneration);
        WriteBytes(writer, payload.InventoryDigest.Span);
        WriteString(writer, payload.TargetOwnerId);
        writer.Write(payload.TargetOwnerLeaseGeneration);
        WriteBytes(writer, payload.ApplicationPayload.Span);
        writer.Flush();
        if (stream.Length > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new InvalidOperationException(
                $"The authority relocation payload cannot exceed {ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes} bytes."
            );
        return stream.ToArray();
    }

    internal static ReadOnlySpan<byte> ApplicationPayloadOrOriginal(ReadOnlySpan<byte> encoded)
    {
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(encoded, out var canonical))
            encoded = canonical.SteadyAuthorityPayload.Span;
        return TryDecode(encoded, out var publication)
            ? publication.ApplicationPayload.Span
            : encoded;
    }

    internal static bool TryDecode(
        ReadOnlySpan<byte> encoded,
        out ZLinkRelocationAuthorityPayload payload
    )
    {
        payload = null!;
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(encoded, out var canonical))
        {
            if (canonical.AggregateGeneration == 0)
                return false;
            Span<byte> id = stackalloc byte[16];
            BinaryPrimitives.WriteUInt64BigEndian(id, canonical.RelocationHigh);
            BinaryPrimitives.WriteUInt64BigEndian(id[8..], canonical.RelocationLow);
            payload = new ZLinkRelocationAuthorityPayload(
                canonical.RelocationReference,
                canonical.RelocationChecksumCrc32c,
                new Guid(id, bigEndian: true),
                canonical.AggregateGeneration,
                new byte[32],
                canonical.TargetOwnerId,
                checked((long)canonical.TargetOwnerLeaseGeneration),
                canonical.SteadyAuthorityPayload
            )
            {
                IsCanonical = true,
                ApplicationVersion = canonical.ApplicationVersion,
            };
            return true;
        }
        return TryDecodeLegacyPublication(encoded, out payload);
    }

    private static bool TryDecodeLegacyPublication(
        ReadOnlySpan<byte> encoded,
        out ZLinkRelocationAuthorityPayload payload
    )
    {
        payload = null!;
        if (
            encoded.Length < sizeof(uint)
            || BinaryPrimitives.ReadUInt32LittleEndian(encoded) != Magic
        )
            return false;
        try
        {
            using var stream = new MemoryStream(encoded.ToArray(), writable: false);
            using var reader = new BinaryReader(stream, Encoding.UTF8, leaveOpen: true);
            _ = reader.ReadUInt32();
            if (reader.ReadUInt16() != Version)
                return false;
            var reference = ReadString(reader);
            var checksum = reader.ReadUInt32();
            var aggregateId = new Guid(ReadExact(reader, 16));
            var aggregateGeneration = reader.ReadUInt64();
            var inventoryDigest = ReadBytes(reader);
            var targetOwnerId = ReadString(reader);
            var targetLeaseGeneration = reader.ReadInt64();
            var applicationPayload = ReadBytes(reader);
            if (
                aggregateId == Guid.Empty
                || aggregateGeneration is 0 or > long.MaxValue
                || inventoryDigest.Length != 32
                || targetLeaseGeneration <= 0
                || stream.Position != stream.Length
            )
                return false;
            payload = new ZLinkRelocationAuthorityPayload(
                reference,
                checksum,
                aggregateId,
                aggregateGeneration,
                inventoryDigest,
                targetOwnerId,
                targetLeaseGeneration,
                applicationPayload
            );
            return true;
        }
        catch (Exception error)
            when (error is IOException or ArgumentException or OverflowException)
        {
            return false;
        }
    }

    private static void WriteString(BinaryWriter writer, string value)
    {
        var encoded = Encoding.UTF8.GetBytes(value);
        if (encoded.Length is < 1 or > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        writer.Write((ushort)encoded.Length);
        writer.Write(encoded);
    }

    private static string ReadString(BinaryReader reader)
    {
        var size = reader.ReadUInt16();
        if (size == 0)
            throw new InvalidDataException();
        return Encoding.UTF8.GetString(ReadExact(reader, size));
    }

    private static void WriteBytes(BinaryWriter writer, ReadOnlySpan<byte> value)
    {
        writer.Write(value.Length);
        writer.Write(value);
    }

    private static byte[] ReadBytes(BinaryReader reader)
    {
        var size = reader.ReadInt32();
        if (size < 0 || size > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new InvalidDataException();
        return ReadExact(reader, size);
    }

    private static byte[] ReadExact(BinaryReader reader, int size)
    {
        var value = reader.ReadBytes(size);
        if (value.Length != size)
            throw new EndOfStreamException();
        return value;
    }
}
