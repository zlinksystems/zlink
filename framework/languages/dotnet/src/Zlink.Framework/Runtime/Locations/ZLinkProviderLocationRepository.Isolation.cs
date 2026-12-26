using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Internal;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private static readonly ZLinkStoreKey IsolationRevisionKey = Key(
        "authority-isolation-revision"
    );
    private const string IsolationPrefix = "authority-isolation\0";

    private sealed record IsolationRevision(int RecordVersion, string Revision);

    private sealed record IsolationMarker(
        int RecordVersion,
        string Kind,
        string Id,
        string IsolationGeneration,
        string BrokenRawVersion,
        [property: JsonRequired] JsonElement IsolatedAtStoreMs
    )
    {
        internal ZLinkStoreKey Key => OpaqueRecordKey("authority-isolation", Kind, Id);

        internal ZLinkAuthorityKey Authority =>
            DecodeAuthorityKey(OpaqueRecordKey("authority", Kind, Id));

        internal ZLinkStoreKey AckKey(ZLinkLocationOwnerToken owner) =>
            OpaqueRecordKey(
                "authority-isolation-ack",
                Kind,
                Id,
                IsolationGeneration,
                owner.OwnerId,
                owner.LeaseGeneration.ToString(CultureInfo.InvariantCulture)
            );
    }

    private sealed record IsolationAck(
        int RecordVersion,
        string IsolationGeneration,
        string BrokenRawVersion,
        string OwnerId,
        string LeaseGeneration
    );

    // Closes local admission for the scanned keys and returns the keys whose
    // cleanup has not ended. Their acknowledgments wait for a later heartbeat.
    internal Func<
        IsolationScan,
        CancellationToken,
        ValueTask<IReadOnlySet<ZLinkAuthorityKey>>
    >? CloseIsolatedExecutionsAsync { get; set; }

    internal sealed record IsolationScan(IReadOnlySet<ZLinkAuthorityKey> Keys);

    private async ValueTask<(
        ZLinkStoreCondition Revision,
        List<IsolationMarker> Markers
    )> ReadIsolationSetAsync(CancellationToken cancellationToken)
    {
        var (revision, _) = await ReadIsolationRevisionAsync(cancellationToken)
            .ConfigureAwait(false);
        var markers = new List<IsolationMarker>();
        await foreach (
            var (key, value) in ScanIsolationRowsAsync(IsolationPrefix, cancellationToken)
                .ConfigureAwait(false)
        )
            markers.Add(DecodeIsolation(key, value));
        return (revision, markers);
    }

    private async IAsyncEnumerable<
        KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>
    > ScanIsolationRowsAsync(
        string prefix,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var result = await _provider
                .ScanAsync(
                    new(prefix, cursor, ZLinkPageRequestPolicy.MaximumPageSize),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is not ZLinkStoreScanResult.Page page)
                throw new ZLinkLocationSnapshotExpiredException();
            foreach (var item in page.Value.Items)
                yield return item;
            cursor = page.Value.NextCursor;
        } while (cursor is not null);
    }

    private static IsolationAck Acknowledgment(
        IsolationMarker marker,
        ZLinkLocationOwnerToken owner
    ) =>
        new(
            1,
            marker.IsolationGeneration,
            marker.BrokenRawVersion,
            owner.OwnerId,
            owner.LeaseGeneration.ToString(CultureInfo.InvariantCulture)
        );

    // An aggregate can have more participants than a single provider request can name.
    // A revision condition covers exactly the marker set checked for this transition.
    private async ValueTask<ZLinkStoreCondition> AggregateIsolationConditionAsync(
        IEnumerable<ZLinkAuthorityKey> participants,
        CancellationToken cancellationToken
    )
    {
        var (revision, markers) = await ReadIsolationSetAsync(cancellationToken)
            .ConfigureAwait(false);
        if (markers.Count != 0)
        {
            var keys = markers.Select(marker => marker.Authority).ToHashSet();
            ZLinkAuthorityKey? firstIsolated = null;
            foreach (var participant in participants)
                if (keys.Remove(participant))
                {
                    await NotifyAuthorityInvalidatedAsync(participant).ConfigureAwait(false);
                    firstIsolated ??= participant;
                }
            if (firstIsolated is { } isolated)
                throw ZLinkLocationStoreFailure.IsolatedAuthority(isolated);
        }
        return revision;
    }

    // A lost claim reply cannot establish admission from the lease alone.
    internal async ValueTask<bool> ConfirmIsolationAsync(
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken
    )
    {
        var (revision, markers) = await ReadIsolationSetAsync(cancellationToken)
            .ConfigureAwait(false);
        foreach (var marker in markers)
        {
            var read = await _provider
                .ReadAsync(marker.AckKey(owner), cancellationToken)
                .ConfigureAwait(false);
            // A claim leaves out an acknowledgment whose cleanup had not ended.
            if (
                read is ZLinkStoreReadResult.Found found
                && Decode<IsolationAck>(found.Value.Bytes) != Acknowledgment(marker, owner)
            )
                return false;
        }
        var current = await ReadIsolationRevisionAsync(cancellationToken).ConfigureAwait(false);
        if (current.Condition != revision)
            return false;
        HoldWriterLease(owner);
        return true;
    }

    private async ValueTask<ZLinkStoreWriteResult> WriteOwnerLeaseAsync(
        ZLinkLocationOwnerToken owner,
        ZLinkStoreWriteRequest lease,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var (revision, markers) = await ReadIsolationSetAsync(cancellationToken)
                .ConfigureAwait(false);
            IReadOnlySet<ZLinkAuthorityKey>? unfinished = null;
            if (CloseIsolatedExecutionsAsync is { } close)
                unfinished = await close(
                        new IsolationScan(markers.Select(marker => marker.Authority).ToHashSet()),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            else if (markers.Count != 0)
                throw new InvalidOperationException("Cannot acknowledge isolation without a host.");

            // Existing acknowledgments are already proof for this marker and lease
            // generation. Stage only missing values when the combined renew would
            // exceed the provider limit; every stage and the final renew use the
            // same revision condition.
            var acknowledgments = new List<ZLinkStoreMutation.Put>();
            foreach (var marker in markers)
            {
                // Without its acknowledgment this live lease keeps the record from removal.
                if (unfinished?.Contains(marker.Authority) == true)
                    continue;
                var key = marker.AckKey(owner);
                var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
                var expected = Acknowledgment(marker, owner);
                if (read is ZLinkStoreReadResult.Found existing)
                {
                    if (Decode<IsolationAck>(existing.Value.Bytes) != expected)
                        throw new InvalidDataException(
                            "Invalid authority isolation acknowledgment."
                        );
                    continue;
                }
                acknowledgments.Add(new ZLinkStoreMutation.Put(key, Encode(expected), null));
            }

            var combined = new ZLinkStoreWriteRequest(
                [
                    .. lease.Conditions,
                    revision,
                    .. acknowledgments.Select(put =>
                        (ZLinkStoreCondition)new ZLinkStoreCondition.Missing(put.Key)
                    ),
                ],
                [.. lease.Mutations, .. acknowledgments]
            );
            ZLinkStoreWriteResult result;
            if (acknowledgments.Count == 0 || FitsProviderBatch(combined))
            {
                result = await _provider
                    .WriteAsync(combined, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                result = await WriteIsolationAcknowledgmentsAsync(
                        revision,
                        acknowledgments,
                        0,
                        acknowledgments.Count,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (result is ZLinkStoreWriteResult.Applied)
                {
                    result = await _provider
                        .WriteAsync(
                            new([.. lease.Conditions, revision], lease.Mutations),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
            }
            if (result is ZLinkStoreWriteResult.Applied)
                ForgetEndedIsolations(markers);
            if (result is not ZLinkStoreWriteResult.Conflict)
                return result;
            var current = await ReadIsolationRevisionAsync(cancellationToken).ConfigureAwait(false);
            if (current.Condition == revision)
            {
                if (acknowledgments.Count != 0)
                {
                    var allAcknowledged = true;
                    foreach (var acknowledgment in acknowledgments)
                    {
                        var read = await _provider
                            .ReadAsync(acknowledgment.Key, cancellationToken)
                            .ConfigureAwait(false);
                        allAcknowledged &=
                            read is ZLinkStoreReadResult.Found found
                            && found.Value.Bytes.Span.SequenceEqual(acknowledgment.Bytes.Span);
                    }
                    if (allAcknowledged)
                        continue;
                }
                return result;
            }
        }
    }

    private async ValueTask<ZLinkStoreWriteResult> WriteIsolationAcknowledgmentsAsync(
        ZLinkStoreCondition revision,
        IReadOnlyList<ZLinkStoreMutation.Put> acknowledgments,
        int offset,
        int count,
        CancellationToken cancellationToken
    )
    {
        var batch = acknowledgments.Skip(offset).Take(count).ToArray();
        var request = new ZLinkStoreWriteRequest(
            [
                revision,
                .. batch.Select(put =>
                    (ZLinkStoreCondition)new ZLinkStoreCondition.Missing(put.Key)
                ),
            ],
            batch
        );
        if (!FitsProviderBatch(request))
        {
            if (count == 1)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "An isolation acknowledgment exceeds the Location Store batch limit."
                );
            var firstCount = count / 2;
            var first = await WriteIsolationAcknowledgmentsAsync(
                    revision,
                    acknowledgments,
                    offset,
                    firstCount,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (first is not ZLinkStoreWriteResult.Applied)
                return first;
            return await WriteIsolationAcknowledgmentsAsync(
                    revision,
                    acknowledgments,
                    offset + firstCount,
                    count - firstCount,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        return await _provider.WriteAsync(request, cancellationToken).ConfigureAwait(false);
    }

    private static ZLinkStoreKey IsolationKey(ZLinkStoreKey authority) =>
        Key(IsolationPrefix + authority.Value[AuthorityCanonicalPreimagePrefix.Length..]);

    // A revision check already covers all participants of a bulk operation or release.
    // Otherwise test the isolation marker for every authority key referenced by
    // conditions or mutations in the same atomic batch without scanning the domain.
    internal static ZLinkStoreWriteRequest FenceAuthorityMutations(ZLinkStoreWriteRequest request)
    {
        if (request.Mutations.Count == 0)
            return request;
        HashSet<ZLinkStoreKey>? guarded = null;
        foreach (var condition in request.Conditions)
        {
            if (condition is ZLinkStoreCondition.SumAtMost)
                continue;
            var key = ZLinkStoreBatchKeys.ForCondition(condition)[0];
            if (key == IsolationRevisionKey)
                return request;
            if (key.Value.StartsWith(AuthorityCanonicalPreimagePrefix, StringComparison.Ordinal))
                (guarded ??= []).Add(IsolationKey(key));
        }
        foreach (var mutation in request.Mutations)
        {
            var key = ZLinkStoreBatchKeys.ForMutation(mutation);
            if (key.Value.StartsWith(AuthorityCanonicalPreimagePrefix, StringComparison.Ordinal))
                (guarded ??= []).Add(IsolationKey(key));
        }
        if (guarded is null)
            return request;
        foreach (var mutation in request.Mutations)
            guarded.Remove(ZLinkStoreBatchKeys.ForMutation(mutation));
        foreach (var condition in request.Conditions)
        {
            if (condition is ZLinkStoreCondition.Missing missing)
                guarded.Remove(missing.Key);
        }
        if (guarded.Count == 0)
            return request;
        var conditions = new List<ZLinkStoreCondition>(request.Conditions.Count + guarded.Count);
        conditions.AddRange(request.Conditions);
        foreach (var marker in guarded)
            conditions.Add(new ZLinkStoreCondition.Missing(marker));
        return request with { Conditions = conditions };
    }

    private static bool FitsProviderBatch(ZLinkStoreWriteRequest request)
    {
        var batch = FenceAuthorityMutations(request);
        var conditionKeys = batch.Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition).ToArray();
        var mutationKeys = batch.Mutations.Select(ZLinkStoreBatchKeys.ForMutation).ToArray();
        return conditionKeys.Union(mutationKeys).Count()
                <= ZLinkLocationStoreLimits.MaximumUniqueKeys
            && ZLinkStoreBatchKeys.EncodedBytes(batch, conditionKeys, mutationKeys)
                <= ZLinkLocationStoreLimits.MaximumEncodedBatchBytes;
    }

    private static IsolationMarker DecodeIsolation(ZLinkStoreKey key, ZLinkStoreValue value)
    {
        var marker = Decode<IsolationMarker>(value.Bytes);
        if (
            marker.RecordVersion != 1
            || marker.Kind is not ("actor" or "spot")
            || string.IsNullOrEmpty(marker.Id)
            || marker.Key != key
            || marker.IsolationGeneration is not { Length: 32 }
            || !marker.IsolationGeneration.All(char.IsAsciiHexDigitLower)
            || string.IsNullOrEmpty(marker.BrokenRawVersion)
        )
            throw new InvalidDataException("Invalid authority isolation marker.");
        return marker;
    }

    private static long IsolationTime(IsolationMarker marker)
    {
        if (
            marker.IsolatedAtStoreMs.ValueKind != JsonValueKind.Number
            || !marker.IsolatedAtStoreMs.TryGetInt64(out var q)
            || q < 0
        )
            throw new InvalidDataException("Invalid authority isolation timestamp.");
        return q;
    }

    private async ValueTask<(
        ZLinkStoreCondition Condition,
        ulong Revision
    )> ReadIsolationRevisionAsync(CancellationToken cancellationToken)
    {
        var read = await _provider
            .ReadAsync(IsolationRevisionKey, cancellationToken)
            .ConfigureAwait(false);
        if (read is ZLinkStoreReadResult.Missing)
            return (new ZLinkStoreCondition.Missing(IsolationRevisionKey), 0);
        var found = (ZLinkStoreReadResult.Found)read;
        var record = Decode<IsolationRevision>(found.Value.Bytes);
        if (
            record.RecordVersion != 1
            || !ulong.TryParse(
                record.Revision,
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out var revision
            )
            || revision.ToString(CultureInfo.InvariantCulture) != record.Revision
        )
            throw new InvalidDataException("Invalid authority isolation revision.");
        return (
            new ZLinkStoreCondition.Version(IsolationRevisionKey, found.Value.Version),
            revision
        );
    }

    private static ZLinkStoreMutation.Put AdvanceIsolationRevision(ulong revision) =>
        new(
            IsolationRevisionKey,
            Encode(
                new IsolationRevision(
                    1,
                    checked(revision + 1).ToString(CultureInfo.InvariantCulture)
                )
            ),
            null
        );

    // Pin q once. A competing reader can use its later Store timestamp, but cannot
    // overwrite a timestamp already committed for this generation.
    private async ValueTask RecordIsolationTimeAsync(
        IsolationMarker marker,
        ZLinkStoreVersion version,
        DateTimeOffset storeNow,
        CancellationToken cancellationToken
    )
    {
        if (marker.IsolatedAtStoreMs.ValueKind != JsonValueKind.Null)
        {
            _ = IsolationTime(marker);
            return;
        }
        var timed = marker with
        {
            IsolatedAtStoreMs = JsonSerializer.SerializeToElement<long?>(
                storeNow.ToUnixTimeMilliseconds()
            ),
        };
        try
        {
            await _provider
                .WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(marker.Key, version)],
                        [new ZLinkStoreMutation.Put(marker.Key, Encode(timed), null)]
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
        {
            // The exact read on the next heartbeat resolves a lost reply. A null q
            // still fences admission and permits acknowledgments, never release.
            System.Diagnostics.Trace.TraceWarning(
                "Could not record authority isolation timestamp at Store key '{0}': {1}",
                marker.Key.Value.Replace("\0", @"\0", StringComparison.Ordinal),
                error.Message
            );
        }
    }

    private async ValueTask NotifyAuthorityInvalidatedAsync(ZLinkAuthorityKey authority)
    {
        if (AuthorityInvalidatedAsync is { } invalidate)
            await invalidate(authority).ConfigureAwait(false);
    }

    private async ValueTask InvalidateIsolatedAuthorityAsync(
        IsolationMarker marker,
        ZLinkStoreVersion markerVersion,
        DateTimeOffset storeNow,
        CancellationToken cancellationToken
    )
    {
        await NotifyAuthorityInvalidatedAsync(marker.Authority).ConfigureAwait(false);
        await RecordIsolationTimeAsync(marker, markerVersion, storeNow, cancellationToken)
            .ConfigureAwait(false);
    }

    // A surviving marker closes lookup and recovery even if an external writer
    // replaced the bytes or deleted the authority without completing its release.
    private async ValueTask EnsureAuthorityNotIsolatedAsync(
        ZLinkStoreKey markerKey,
        CancellationToken cancellationToken
    )
    {
        var existing = await _provider
            .ReadAsync(markerKey, cancellationToken)
            .ConfigureAwait(false);
        if (existing is not ZLinkStoreReadResult.Found isolated)
            return;
        var retained = DecodeIsolation(markerKey, isolated.Value);
        await InvalidateIsolatedAuthorityAsync(
                retained,
                isolated.Value.Version,
                isolated.Value.StoreNow,
                cancellationToken
            )
            .ConfigureAwait(false);
        throw ZLinkLocationStoreFailure.IsolatedAuthority(retained.Authority);
    }

    // A scan may have supplied the bytes. Only an exact read at the same raw version
    // can qualify this failure for isolation. A concurrent replacement is read anew.
    private async ValueTask<AuthorityMeta?> ReadAuthorityMetaAsync(
        ZLinkStoreKey key,
        ZLinkStoreValue? value,
        CancellationToken cancellationToken,
        bool requireTypedPayload = false
    )
    {
        var markerKey = IsolationKey(key);
        await EnsureAuthorityNotIsolatedAsync(markerKey, cancellationToken).ConfigureAwait(false);
        if (value is null)
            return null;
        try
        {
            return ReadAuthorityMeta(key, value.Bytes, requireTypedPayload);
        }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
        {
            while (true)
            {
                var current = await _provider
                    .ReadAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    current is not ZLinkStoreReadResult.Found row
                    || row.Value.Version != value.Version
                )
                    return null;
                var (condition, revision) = await ReadIsolationRevisionAsync(cancellationToken)
                    .ConfigureAwait(false);
                var segments = key.Value.Split('\0', 3);
                var marker = new IsolationMarker(
                    1,
                    segments[1],
                    segments[2],
                    Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant(),
                    value.Version.Value,
                    JsonSerializer.SerializeToElement<long?>(null)
                );
                var batch = new ZLinkStoreWriteRequest(
                    [
                        new ZLinkStoreCondition.Version(key, value.Version),
                        new ZLinkStoreCondition.Missing(markerKey),
                        condition,
                    ],
                    [
                        new ZLinkStoreMutation.Put(markerKey, Encode(marker), null),
                        AdvanceIsolationRevision(revision),
                    ]
                );
                ZLinkStoreVersion markerVersion;
                DateTimeOffset commitTime;
                try
                {
                    var result = await _provider
                        .WriteAsync(batch, cancellationToken)
                        .ConfigureAwait(false);
                    if (result is ZLinkStoreWriteResult.Conflict)
                    {
                        await EnsureAuthorityNotIsolatedAsync(markerKey, cancellationToken)
                            .ConfigureAwait(false);
                        continue;
                    }
                    var applied = (ZLinkStoreWriteResult.Applied)result;
                    markerVersion = applied.PutVersions[markerKey];
                    commitTime = applied.StoreNow;
                }
                catch (Exception failure)
                    when (ZLinkLocationStoreFailure.IsIndeterminate(failure, cancellationToken))
                {
                    var observed = await _provider
                        .ReadAsync(markerKey, cancellationToken)
                        .ConfigureAwait(false);
                    if (observed is not ZLinkStoreReadResult.Found retained)
                        throw;
                    marker = DecodeIsolation(markerKey, retained.Value);
                    if (marker.BrokenRawVersion != value.Version.Value)
                        throw;
                    markerVersion = retained.Value.Version;
                    commitTime = retained.Value.StoreNow;
                }
                await InvalidateIsolatedAuthorityAsync(
                        marker,
                        markerVersion,
                        commitTime,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                throw;
            }
        }
    }
}
