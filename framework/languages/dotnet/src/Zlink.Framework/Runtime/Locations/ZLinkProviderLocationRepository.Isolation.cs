using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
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
        [property: JsonRequired] long? IsolatedAtStoreMs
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

    internal Func<
        IsolationScan,
        CancellationToken,
        ValueTask
    >? CloseIsolatedExecutionsAsync { get; set; }

    internal sealed record IsolationScan(
        IReadOnlySet<ZLinkAuthorityKey> Keys,
        DateTimeOffset StartedAt
    );

    private async ValueTask<(
        ZLinkStoreCondition Revision,
        List<IsolationMarker> Markers,
        DateTimeOffset StartedAt
    )> ReadIsolationSetAsync(CancellationToken cancellationToken)
    {
        var (revision, _, startedAt) = await ReadIsolationRevisionAsync(cancellationToken)
            .ConfigureAwait(false);
        var markers = new List<IsolationMarker>();
        await foreach (
            var (key, value) in ScanIsolationRowsAsync(IsolationPrefix, cancellationToken)
                .ConfigureAwait(false)
        )
            markers.Add(DecodeIsolation(key, value));
        return (revision, markers, startedAt);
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
        var (revision, markers, _) = await ReadIsolationSetAsync(cancellationToken)
            .ConfigureAwait(false);
        if (markers.Count != 0)
        {
            var keys = markers.Select(marker => marker.Authority).ToHashSet();
            foreach (var participant in participants)
                if (keys.Contains(participant))
                    throw ZLinkLocationStoreFailure.IsolatedAuthority(participant);
        }
        return revision;
    }

    // A lost claim reply cannot establish admission from the lease alone.
    internal async ValueTask<bool> ConfirmIsolationAsync(
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken
    )
    {
        var (revision, markers, _) = await ReadIsolationSetAsync(cancellationToken)
            .ConfigureAwait(false);
        foreach (var marker in markers)
        {
            var read = await _provider
                .ReadAsync(marker.AckKey(owner), cancellationToken)
                .ConfigureAwait(false);
            if (
                read is not ZLinkStoreReadResult.Found found
                || Decode<IsolationAck>(found.Value.Bytes) != Acknowledgment(marker, owner)
            )
                return false;
        }
        var current = await ReadIsolationRevisionAsync(cancellationToken).ConfigureAwait(false);
        return current.Condition == revision;
    }

    private async ValueTask<ZLinkStoreWriteResult> WriteOwnerLeaseAsync(
        ZLinkLocationOwnerToken owner,
        ZLinkStoreWriteRequest lease,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var (revision, markers, startedAt) = await ReadIsolationSetAsync(cancellationToken)
                .ConfigureAwait(false);
            if (CloseIsolatedExecutionsAsync is { } close)
                await close(
                        new IsolationScan(
                            markers.Select(marker => marker.Authority).ToHashSet(),
                            startedAt
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            else if (markers.Count != 0)
                throw new InvalidOperationException("Cannot acknowledge isolation without a host.");

            // The lease and all acknowledgments become visible in the same transaction.
            var mutations = new List<ZLinkStoreMutation>(lease.Mutations);
            foreach (var marker in markers)
                mutations.Add(
                    new ZLinkStoreMutation.Put(
                        marker.AckKey(owner),
                        Encode(Acknowledgment(marker, owner)),
                        null
                    )
                );
            var batch = new ZLinkStoreWriteRequest([.. lease.Conditions, revision], mutations);
            if (markers.Count != 0 && !FitsProviderBatch(batch))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Isolation acknowledgments exceed one Location Store batch."
                );
            var result = await _provider.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
                ForgetReleasedHolders(markers);
            if (result is not ZLinkStoreWriteResult.Conflict)
                return result;
            var current = await ReadIsolationRevisionAsync(cancellationToken).ConfigureAwait(false);
            if (current.Condition == revision)
                return result;
        }
    }

    private static ZLinkStoreKey IsolationKey(ZLinkStoreKey authority) =>
        Key(IsolationPrefix + authority.Value[AuthorityCanonicalPreimagePrefix.Length..]);

    // A revision check already covers all participants of a bulk operation or release.
    // For a single authority, test its marker directly without scanning the domain.
    private static ZLinkStoreWriteRequest FenceAuthorityMutations(ZLinkStoreWriteRequest request)
    {
        List<ZLinkStoreCondition>? conditions = null;
        foreach (var mutation in request.Mutations)
        {
            var key = ZLinkStoreBatchKeys.ForMutation(mutation);
            if (!key.Value.StartsWith(AuthorityCanonicalPreimagePrefix, StringComparison.Ordinal))
                continue;
            if (
                conditions is null
                && request.Conditions.Any(condition =>
                    condition is ZLinkStoreCondition.Version version
                        && version.Key == IsolationRevisionKey
                    || condition is ZLinkStoreCondition.Missing missing
                        && missing.Key == IsolationRevisionKey
                )
            )
                return request;
            conditions ??= [.. request.Conditions];
            conditions.Add(new ZLinkStoreCondition.Missing(IsolationKey(key)));
        }
        return conditions is null ? request : request with { Conditions = conditions };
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
            || marker.IsolatedAtStoreMs < 0
        )
            throw new InvalidDataException("Invalid authority isolation marker.");
        return marker;
    }

    private async ValueTask<(
        ZLinkStoreCondition Condition,
        ulong Revision,
        DateTimeOffset StoreNow
    )> ReadIsolationRevisionAsync(CancellationToken cancellationToken)
    {
        var read = await _provider
            .ReadAsync(IsolationRevisionKey, cancellationToken)
            .ConfigureAwait(false);
        if (read is ZLinkStoreReadResult.Missing missing)
            return (new ZLinkStoreCondition.Missing(IsolationRevisionKey), 0, missing.StoreNow);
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
            revision,
            found.Value.StoreNow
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
        if (marker.IsolatedAtStoreMs is not null)
            return;
        var timed = marker with { IsolatedAtStoreMs = storeNow.ToUnixTimeMilliseconds() };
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
            ZLinkLocationStoreFailure.ObserveDataLost(marker.Authority, error, marker.Key.Value);
        }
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
        await RecordIsolationTimeAsync(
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
                var (condition, revision, _) = await ReadIsolationRevisionAsync(cancellationToken)
                    .ConfigureAwait(false);
                var segments = key.Value.Split('\0', 3);
                var marker = new IsolationMarker(
                    1,
                    segments[1],
                    segments[2],
                    Convert.ToHexString(RandomNumberGenerator.GetBytes(16)).ToLowerInvariant(),
                    value.Version.Value,
                    null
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
                await RecordIsolationTimeAsync(marker, markerVersion, commitTime, cancellationToken)
                    .ConfigureAwait(false);
                if (AuthorityObservedAsync is { } observe)
                    await observe(marker.Authority, null).ConfigureAwait(false);
                throw;
            }
        }
    }
}
