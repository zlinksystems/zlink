using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Zlink.Framework.Internal;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private const string LegacyCapacityPrefix = Prefix + "capacity:";
    private static readonly ZLinkStoreKey FormatKey = Key("zlink:v12:format");
    private static readonly ZLinkStoreKey GenerationFloorKey = Key("zlink:v12:generation-floor");
    private static readonly byte[] SingleStoreFormat = "single-store"u8.ToArray();
    private static readonly byte[] EarlierVersionFormat = "converted"u8.ToArray();

    public async ValueTask<ZLinkStorePreparationResult> PrepareStoreAsync(
        CancellationToken cancellationToken
    )
    {
        try
        {
            var store = await PreparedStoreAsync(cancellationToken).ConfigureAwait(false);
            return new ZLinkStorePreparationResult.Ready(store.Id);
        }
        catch (StoreChangedException)
        {
            return new ZLinkStorePreparationResult.StoreChanged();
        }
    }

    internal async ValueTask EnsureStoreFormatAsync(CancellationToken cancellationToken) =>
        await RequirePreparedStoreAsync(cancellationToken).ConfigureAwait(false);

    private async ValueTask<JoinedStore> RequirePreparedStoreAsync(
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await PreparedStoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (StoreChangedException error)
        {
            _provider.NotifyStoreChanged();
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, error.Message);
        }
    }

    private async ValueTask<JoinedStore> PreparedStoreAsync(CancellationToken cancellationToken)
    {
        if (_joinedStore is { GenerationFloor: not 0 } ready)
            return ready;

        // Store §8.1 / §8.2: the marker decides before this host writes any key, including store-id.
        var format = await _provider.ReadAsync(FormatKey, cancellationToken).ConfigureAwait(false);
        if (format is ZLinkStoreReadResult.Found foundFormat)
            RequireSingleStoreFormat(foundFormat.Value.Bytes);
        var store = await JoinStoreAsync(cancellationToken).ConfigureAwait(false);
        if (store.GenerationFloor != 0)
            return store;

        ulong floor;
        if (format is ZLinkStoreReadResult.Found)
        {
            var storedFloor = await _provider
                .ReadAsync(GenerationFloorKey, cancellationToken)
                .ConfigureAwait(false);
            if (storedFloor is not ZLinkStoreReadResult.Found)
                throw new ZLinkConfigurationException(
                    "The Location Store has no generation floor."
                );
            floor = DecodeMigrationGeneration(storedFloor);
        }
        else
        {
            await SettleLegacyAggregatesAsync(cancellationToken).ConfigureAwait(false);
            floor = await EnsureGenerationFloorAsync(cancellationToken).ConfigureAwait(false);
            await MoveLegacyCapacityAsync(cancellationToken).ConfigureAwait(false);
            // The marker that is stored decides again, whoever wrote it.
            RequireSingleStoreFormat(
                await PutMissingMigrationKeyAsync(FormatKey, SingleStoreFormat, cancellationToken)
                    .ConfigureAwait(false)
            );
        }
        store.GenerationFloor = floor;
        return store;
    }

    private static void RequireSingleStoreFormat(ReadOnlyMemory<byte> marker)
    {
        if (marker.Span.SequenceEqual(SingleStoreFormat))
            return;
        throw new ZLinkConfigurationException(
            marker.Span.SequenceEqual(EarlierVersionFormat)
                ? "The Location Store was used by Framework 0.36 or earlier. Stop every server, empty the store, and start again."
                : "The Location Store format is unrecognized."
        );
    }

    private async ValueTask<ulong> EnsureGenerationFloorAsync(CancellationToken cancellationToken)
    {
        var current = await _provider
            .ReadAsync(GenerationFloorKey, cancellationToken)
            .ConfigureAwait(false);
        if (current is ZLinkStoreReadResult.Found)
            return DecodeMigrationGeneration(current);

        var legacyObject = await _provider
            .ReadAsync(Key(Prefix + "object-counter"), cancellationToken)
            .ConfigureAwait(false);
        var legacyOwner = await _provider
            .ReadAsync(Key(Prefix + "authority-owner-counter"), cancellationToken)
            .ConfigureAwait(false);
        var floor = Math.Max(
            DecodeMigrationGeneration(legacyObject),
            DecodeMigrationGeneration(legacyOwner)
        );
        var stored = await PutMissingMigrationKeyAsync(
                GenerationFloorKey,
                EncodeGenerationCounter(floor),
                cancellationToken
            )
            .ConfigureAwait(false);
        return DecodeMigrationGeneration(stored);
    }

    private async ValueTask<ReadOnlyMemory<byte>> PutMissingMigrationKeyAsync(
        ZLinkStoreKey key,
        ReadOnlyMemory<byte> value,
        CancellationToken cancellationToken
    )
    {
        var request = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Missing(key)],
            [new ZLinkStoreMutation.Put(key, value, null)]
        );
        ZLinkFrameworkException? failure = null;
        while (true)
        {
            var (applied, failed) = await TryWriteMigrationBatchAsync(request, cancellationToken)
                .ConfigureAwait(false);
            if (applied)
                return value;
            // After a Conflict or a write without an answer the Store ID and stored value decide.
            if (
                failed is not null
                && _joinedStore is { } joined
                && !await IsStillJoinedAsync(joined, cancellationToken).ConfigureAwait(false)
            )
                throw new StoreChangedException();
            var current = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            if (current is ZLinkStoreReadResult.Found found)
                return found.Value.Bytes;
            // The second write in a row without an answer ends this attempt.
            if (failed is not null && failure is not null)
                throw failed;
            failure = failed;
        }
    }

    private static ulong DecodeMigrationGeneration(ZLinkStoreReadResult result) =>
        result is ZLinkStoreReadResult.Found found
            ? DecodeMigrationGeneration(found.Value.Bytes)
            : 1;

    private static ulong DecodeMigrationGeneration(ReadOnlyMemory<byte> bytes)
    {
        try
        {
            return DecodeGenerationCounter(bytes);
        }
        catch (InvalidDataException error)
        {
            throw new ZLinkConfigurationException(error.Message);
        }
    }

    private async ValueTask MoveLegacyCapacityAsync(CancellationToken cancellationToken)
    {
        var descriptorRids = new Dictionary<string, HashSet<RoutingId>>(StringComparer.Ordinal);
        ZLinkStoreScanCursor? cursor = null;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var scan = await ScanMigrationPageAsync(LegacyCapacityPrefix, cursor, cancellationToken)
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                cursor = null;
                continue;
            }

            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            if (cursor is null && page.Items.Count == 0 && page.NextCursor is null)
                return;
            foreach (var row in page.Items)
            {
                var (mesh, legacyRid) = DecodeLegacyCapacityKey(row.Key);
                if (!descriptorRids.TryGetValue(mesh, out var rids))
                {
                    rids = await ScanDescriptorRidsAsync(mesh, cancellationToken)
                        .ConfigureAwait(false);
                    descriptorRids.Add(mesh, rids);
                }
                await MoveLegacyCapacityRowAsync(row.Key, mesh, legacyRid, rids, cancellationToken)
                    .ConfigureAwait(false);
            }
            // A fresh scan checks completion after the final page of the old snapshot.
            cursor = page.NextCursor;
        }
    }

    private async ValueTask<HashSet<RoutingId>> ScanDescriptorRidsAsync(
        string mesh,
        CancellationToken cancellationToken
    )
    {
        var rids = new HashSet<RoutingId>();
        ZLinkStoreScanCursor? cursor = null;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var scan = await ScanMigrationPageAsync(MeshPrefix(mesh), cursor, cancellationToken)
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                rids.Clear();
                cursor = null;
                continue;
            }

            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            foreach (var row in page.Items)
                rids.Add(DecodeDescriptor<ZLinkMeshNodeDescriptor>(row.Value.Bytes).Descriptor.Rid);
            cursor = page.NextCursor;
            if (cursor is null)
                return rids;
        }
    }

    private ValueTask<ZLinkStoreScanResult> ScanMigrationPageAsync(
        string prefix,
        ZLinkStoreScanCursor? cursor,
        CancellationToken cancellationToken
    ) =>
        _provider.ScanAsync(
            new ZLinkStoreScanRequest(prefix, cursor, ZLinkPageRequestPolicy.MaximumPageSize),
            cancellationToken
        );

    private async ValueTask MoveLegacyCapacityRowAsync(
        ZLinkStoreKey oldKey,
        string mesh,
        byte[] legacyRid,
        HashSet<RoutingId> descriptorRids,
        CancellationToken cancellationToken
    )
    {
        // A node can publish new descriptors after conversion. Check that the
        // old row still exists after scanning those descriptors.
        var old = await _provider.ReadAsync(oldKey, cancellationToken).ConfigureAwait(false);
        if (old is not ZLinkStoreReadResult.Found)
            return;

        var candidates = descriptorRids
            .Where(rid =>
                rid.ToBytes().SequenceEqual(legacyRid)
                || Encoding.UTF8.GetBytes(rid.ToString()).AsSpan().SequenceEqual(legacyRid)
            )
            .Take(2)
            .ToArray();
        if (candidates.Length > 1)
            throw new ZLinkConfigurationException(
                $"Ambiguous RoutingId in v11 capacity key {oldKey.Value}."
            );
        string ridHex;
        try
        {
            ridHex = (candidates.Length == 1 ? candidates[0] : RoutingId.From(legacyRid)).ToHex();
        }
        catch (ArgumentException error)
        {
            throw new ZLinkConfigurationException(
                $"Invalid RoutingId in v11 capacity key {oldKey.Value}. {error.Message}"
            );
        }
        while (old is ZLinkStoreReadResult.Found found)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Zero-valued counters are not target keys: only Put keys are conditioned and counted.
            var counters = DecodeLegacyCapacity(oldKey, found.Value.Bytes)
                .Counters.Where(counter => counter.Value.Count != 0)
                .Select(counter =>
                    (
                        Key: CapacityCounterKey(
                            mesh,
                            ridHex,
                            counter.Key.Dimension,
                            counter.Key.Pending
                        ),
                        Count: counter.Value.Count
                    )
                )
                .ToArray();
            if (counters.Length >= ZLinkLocationStoreLimits.MaximumUniqueKeys)
                throw new ZLinkConfigurationException(
                    $"Conversion of v11 capacity record {oldKey.Value} exceeds the Location Store batch key limit."
                );
            var conditions = new List<ZLinkStoreCondition>(counters.Length + 1)
            {
                new ZLinkStoreCondition.Value(oldKey, found.Value.Bytes),
            };
            var mutations = new List<ZLinkStoreMutation>(counters.Length + 1);
            foreach (var counter in counters)
            {
                conditions.Add(new ZLinkStoreCondition.Missing(counter.Key));
                mutations.Add(
                    new ZLinkStoreMutation.Put(
                        counter.Key,
                        EncodeGenerationCounter((ulong)counter.Count),
                        null
                    )
                );
            }
            mutations.Add(new ZLinkStoreMutation.Delete(oldKey));
            if (
                await WriteMigrationBatchAsync(new(conditions, mutations), cancellationToken)
                    .ConfigureAwait(false)
            )
                return;

            old = await _provider.ReadAsync(oldKey, cancellationToken).ConfigureAwait(false);
            if (
                old is ZLinkStoreReadResult.Found current
                && current.Value.Bytes.Span.SequenceEqual(found.Value.Bytes.Span)
            )
            {
                foreach (var counter in counters)
                    if (
                        await _provider
                            .ReadAsync(counter.Key, cancellationToken)
                            .ConfigureAwait(false) is ZLinkStoreReadResult.Found
                    )
                        throw new ZLinkConfigurationException(
                            $"The Location Store counter {counter.Key.Value} already exists during conversion."
                        );
            }
        }
    }

    private async ValueTask<bool> WriteMigrationBatchAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken
    ) =>
        (
            await TryWriteMigrationBatchAsync(request, cancellationToken).ConfigureAwait(false)
        ).Applied;

    // Failure is set when the Store gave no answer to the write.
    private async ValueTask<(
        bool Applied,
        ZLinkFrameworkException? Failure
    )> TryWriteMigrationBatchAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        // A Store that was emptied can accept every other condition of these batches.
        var store = _joinedStore ?? throw new StoreChangedException();
        try
        {
            var result = await _provider
                .WriteAsync(
                    new([.. request.Conditions, store.Condition], request.Mutations),
                    cancellationToken
                )
                .ConfigureAwait(false);
            return result switch
            {
                ZLinkStoreWriteResult.Applied => (true, null),
                ZLinkStoreWriteResult.Conflict => await IsStillJoinedAsync(store, cancellationToken)
                    .ConfigureAwait(false)
                    ? (false, null)
                    : throw new StoreChangedException(),
                _ => throw new ZLinkConfigurationException(
                    "The Location Store rejected a conversion batch."
                ),
            };
        }
        catch (ArgumentException error)
        {
            throw new ZLinkConfigurationException(
                $"Invalid Location Store conversion batch. {error.Message}"
            );
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            // A write may have committed before its response was lost. The caller reads its
            // conditions and mutations before deciding whether another write is needed.
            return (false, error);
        }
    }

    private static (string Mesh, byte[] Rid) DecodeLegacyCapacityKey(ZLinkStoreKey key)
    {
        var suffix = key.Value[LegacyCapacityPrefix.Length..];
        var separator = suffix.IndexOf(':');
        if (separator <= 0 || separator == suffix.Length - 1)
            throw new ZLinkConfigurationException($"Malformed v11 capacity key {key.Value}.");
        var rid = Encoding.UTF8.GetBytes(suffix[(separator + 1)..]);
        var length = 0;
        for (var index = 0; index < rid.Length; index++)
        {
            var next = rid[index];
            if (
                next == '%'
                && index + 2 < rid.Length
                && Uri.IsHexDigit((char)rid[index + 1])
                && Uri.IsHexDigit((char)rid[index + 2])
            )
            {
                next = (byte)(
                    (Uri.FromHex((char)rid[index + 1]) << 4) | Uri.FromHex((char)rid[index + 2])
                );
                index += 2;
            }
            rid[length++] = next;
        }
        return (Uri.UnescapeDataString(suffix[..separator]), rid[..length]);
    }

    private sealed record LegacyCapacityField(JsonObject Row, string Name, long Count);

    private static (
        JsonObject Record,
        Dictionary<(string Dimension, bool Pending), LegacyCapacityField> Counters
    ) DecodeLegacyCapacity(ZLinkStoreKey key, ReadOnlyMemory<byte> bytes)
    {
        var counters = new Dictionary<(string, bool), LegacyCapacityField>();
        try
        {
            var root = JsonNode.Parse(bytes.Span)?.AsObject() ?? throw new JsonException();
            if (root.ContainsKey("active") || root.ContainsKey("pending"))
            {
                ReadUsage(RequireObject(root, "active"), pending: false);
                ReadUsage(RequireObject(root, "pending"), pending: true);
            }
            else
            {
                ReadCounter(root, "actorsActive", "actors", pending: false);
                ReadCounter(root, "actorsPending", "actors", pending: true);
                ReadCounter(root, "spotsActive", "spots", pending: false);
                ReadCounter(root, "spotsPending", "spots", pending: true);
                foreach (var (name, value) in RequireObject(root, "spotTypes"))
                {
                    var dimension = DecodeType(name, ':');
                    var counts = value?.AsObject() ?? throw new JsonException();
                    ReadCounter(counts, "active", dimension, pending: false);
                    ReadCounter(counts, "pending", dimension, pending: true);
                }
            }
            return (root, counters);
        }
        catch (Exception error)
            when (error
                    is JsonException
                        or InvalidOperationException
                        or ArgumentException
                        or FormatException
            )
        {
            throw new ZLinkConfigurationException($"Invalid v11 capacity record {key.Value}.");
        }

        void ReadUsage(JsonObject usage, bool pending)
        {
            ReadCounter(usage, "actors", "actors", pending);
            ReadCounter(usage, "spots", "spots", pending);
            var types = RequireObject(usage, "spotTypes");
            foreach (var (name, _) in types)
                ReadCounter(types, name, DecodeType(name, '\0'), pending);
        }

        void ReadCounter(JsonObject row, string name, string dimension, bool pending)
        {
            if (
                row[name] is not JsonValue count
                || !count.TryGetValue<long>(out var value)
                || value < 0
            )
                throw new JsonException();
            counters.Add((dimension, pending), new(row, name, value));
        }

        static JsonObject RequireObject(JsonObject row, string name) =>
            row[name]?.AsObject() ?? throw new JsonException();

        static string DecodeType(string name, char delimiter)
        {
            var separator = name.IndexOf(delimiter);
            if (separator < 0)
                throw new JsonException();
            var kind = (delimiter, name[..separator]) switch
            {
                (':', "2") or ('\0', "user_spot") => ZLinkPlacementObjectKind.UserSpot,
                (':', "3") or ('\0', "instance_spot") => ZLinkPlacementObjectKind.InstanceSpot,
                _ => throw new JsonException(),
            };
            return SpotCapacityDimension(kind, name[(separator + 1)..]);
        }
    }
}
