using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Contracts.Locations;

/// <summary>
/// Official single-process in-memory Location Store provider (Location Store spec §7.1).
/// </summary>
public sealed class ZLinkInMemoryLocationStore : IZLinkLocationStore
{
    private static readonly TimeSpan ScanRetention = TimeSpan.FromMinutes(1);
    private static readonly ZLinkStoreKey GenerationFloorKey = new("zlink:v12:generation-floor");
    private static readonly ZLinkStoreKey OwnerCounterKey = new("zlink:v11:owner-counter");

    private readonly ZLinkStateLane _lane = new();
    private readonly TimeProvider _time;
    private readonly DateTimeOffset _originWall;
    private readonly long _originTimestamp;
    private readonly string _versionPrefix = Convert
        .ToHexString(RandomNumberGenerator.GetBytes(16))
        .ToLowerInvariant();
    private readonly Dictionary<ZLinkStoreKey, Entry> _entries = [];
    private readonly SortedSet<ExpiryEntry> _expiryIndex = [];
    private readonly Dictionary<string, LinkedListNode<Snapshot>> _snapshots = new(
        StringComparer.Ordinal
    );
    private readonly LinkedList<Snapshot> _snapshotList = new();
    private ulong _version;

    public ZLinkInMemoryLocationStore()
        : this(TimeProvider.System, seedInitialCounters: true) { }

    internal ZLinkInMemoryLocationStore(TimeProvider? timeProvider, bool seedInitialCounters = true)
    {
        _time = timeProvider ?? TimeProvider.System;
        _originWall = _time.GetUtcNow();
        _originTimestamp = _time.GetTimestamp();

        if (seedInitialCounters)
        {
            var initialValue = Math.Max(1L, _originWall.ToUnixTimeMilliseconds());
            var initialBytes = Encoding.UTF8.GetBytes(
                initialValue.ToString(CultureInfo.InvariantCulture)
            );
            _entries[GenerationFloorKey] = new Entry(initialBytes, NextVersion(), null);
            _entries[OwnerCounterKey] = new Entry(initialBytes, NextVersion(), null);
        }
    }

    internal static ZLinkInMemoryLocationStore CreateEmptyForTesting(
        TimeProvider? timeProvider = null
    ) => new(timeProvider, seedInitialCounters: false);

    internal ValueTask<int> GetExpiryIndexCountForTestingAsync() =>
        _lane.RunAsync(() => _expiryIndex.Count);

    internal ValueTask<int> GetEntryCountForTestingAsync() => _lane.RunAsync(() => _entries.Count);

    internal ValueTask<int> GetActiveSnapshotCountForTestingAsync() =>
        _lane.RunAsync(() => _snapshots.Count);

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreReadResult>(() =>
        {
            var now = Now();
            RemoveExpiredNoLock(now);
            RemoveExpiredSnapshotsNoLock(now);
            return _entries.TryGetValue(key, out var entry)
                ? new ZLinkStoreReadResult.Found(ToValue(entry, now))
                : new ZLinkStoreReadResult.Missing(now);
        });
    }

    public ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateRequest(request);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreWriteResult>(() =>
        {
            var now = Now();
            RemoveExpiredNoLock(now);
            RemoveExpiredSnapshotsNoLock(now);
            ReadOnlyMemory<byte>? ReadCounter(ZLinkStoreKey key) =>
                _entries.TryGetValue(key, out var entry)
                    ? entry.Bytes
                    : (ReadOnlyMemory<byte>?)null;

            foreach (var condition in request.Conditions)
            {
                if (condition is ZLinkStoreCondition.SumAtMost sum)
                {
                    if (!ZLinkStoreCounter.TrySumWithinLimit(sum, ReadCounter, out var withinLimit))
                        return new ZLinkStoreWriteResult.Corrupt(now);
                    if (!withinLimit)
                        return new ZLinkStoreWriteResult.Conflict(now);
                    continue;
                }

                var satisfied = condition switch
                {
                    ZLinkStoreCondition.Missing missing => !_entries.ContainsKey(missing.Key),
                    ZLinkStoreCondition.Version version => _entries.TryGetValue(
                        version.Key,
                        out var current
                    )
                        && current.Version == version.Expected,
                    ZLinkStoreCondition.Value value => _entries.TryGetValue(
                        value.Key,
                        out var current
                    ) && current.Bytes.Span.SequenceEqual(value.Expected.Span),
                    _ => false,
                };
                if (!satisfied)
                {
                    return new ZLinkStoreWriteResult.Conflict(now);
                }
            }

            Dictionary<ZLinkStoreKey, ZLinkStoreMutation.Put>? counterPuts = null;
            foreach (var mutation in request.Mutations)
            {
                if (mutation is not ZLinkStoreMutation.Add add)
                    continue;
                if (!ZLinkStoreCounter.TryAdd(add, ReadCounter(add.Key), out var put))
                    return new ZLinkStoreWriteResult.Corrupt(now);
                (counterPuts ??= []).Add(add.Key, put);
            }

            var preparedExpiries = new DateTimeOffset?[request.Mutations.Count];
            for (var i = 0; i < request.Mutations.Count; i++)
            {
                var resolved = request.Mutations[i] is ZLinkStoreMutation.Add add
                    ? counterPuts![add.Key]
                    : request.Mutations[i];
                if (resolved is ZLinkStoreMutation.Put { Retention: { } retention })
                {
                    preparedExpiries[i] =
                        now
                        + TimeSpan.FromMilliseconds(ZLinkStoreRetention.ToMilliseconds(retention));
                }
            }

            var versions = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
            for (var i = 0; i < request.Mutations.Count; i++)
            {
                var mutation = request.Mutations[i];
                switch (mutation is ZLinkStoreMutation.Add add ? counterPuts![add.Key] : mutation)
                {
                    case ZLinkStoreMutation.Put put:
                    {
                        var version = NextVersion();
                        PutEntryNoLock(put.Key, put.Bytes.ToArray(), version, preparedExpiries[i]);
                        versions.Add(put.Key, version);
                        break;
                    }
                    case ZLinkStoreMutation.Delete delete:
                        DeleteEntryNoLock(delete.Key);
                        break;
                }
            }
            return new ZLinkStoreWriteResult.Applied(versions, now);
        });
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Limit is < 1 or > ZLinkLocationStoreLimits.MaximumPageItems)
            throw new ArgumentOutOfRangeException(nameof(request));
        var prefix =
            request.Prefix
            ?? throw new ArgumentException("The scan prefix cannot be null.", nameof(request));
        if (Encoding.UTF8.GetByteCount(prefix) > ZLinkLocationStoreLimits.MaximumKeyBytes)
            throw new ArgumentException(
                $"The scan prefix exceeds {ZLinkLocationStoreLimits.MaximumKeyBytes} UTF-8 bytes.",
                nameof(request)
            );
        if (request.Cursor is { } requestedCursor)
        {
            var cursorBytes = Encoding.UTF8.GetByteCount(requestedCursor.Value ?? string.Empty);
            if (cursorBytes is < 1 or > ZLinkLocationStoreLimits.MaximumCursorBytes)
                throw new ArgumentException(
                    $"Store scan cursors must be non-empty UTF-8 values of at most {ZLinkLocationStoreLimits.MaximumCursorBytes} bytes.",
                    nameof(request)
                );
        }
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreScanResult>(() =>
        {
            var now = Now();
            RemoveExpiredNoLock(now);
            RemoveExpiredSnapshotsNoLock(now);

            if (request.Cursor is { } cursor)
            {
                var cursorValue = cursor.Value ?? string.Empty;
                var separator = cursorValue.LastIndexOf(':');
                if (
                    separator <= 0
                    || !int.TryParse(
                        cursorValue[(separator + 1)..],
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out var offset
                    )
                    || !_snapshots.TryGetValue(cursorValue[..separator], out var node)
                    || !string.Equals(node.Value.Prefix, prefix, StringComparison.Ordinal)
                    || offset <= 0
                    || offset >= node.Value.Items.Count
                )
                {
                    return new ZLinkStoreScanResult.Expired();
                }

                var snapshot = node.Value;
                var pageItems = SlicePage(
                    snapshot.Items,
                    offset,
                    request.Limit,
                    out var nextOffset
                );
                ZLinkStoreScanCursor? next = null;
                if (nextOffset < snapshot.Items.Count)
                {
                    next = new ZLinkStoreScanCursor(
                        $"{snapshot.Id}:{nextOffset.ToString(CultureInfo.InvariantCulture)}"
                    );
                }
                else
                {
                    _snapshotList.Remove(node);
                    _snapshots.Remove(snapshot.Id);
                }

                return new ZLinkStoreScanResult.Page(
                    new ZLinkStoreScanPage(pageItems, next, snapshot.StoreNow)
                );
            }

            var allItems = _entries
                .Where(pair => pair.Key.Value.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(static pair => pair.Key.Value, ZLinkUtf8ByteComparer.Instance)
                .Select(pair => new KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>(
                    pair.Key,
                    ToValue(pair.Value, now)
                ))
                .ToArray();

            var firstPageItems = SlicePage(allItems, 0, request.Limit, out var firstNextOffset);
            ZLinkStoreScanCursor? firstNext = null;
            if (firstNextOffset < allItems.Length)
            {
                var id = Guid.NewGuid().ToString("N");
                var snapshot = new Snapshot(id, prefix, allItems, now, Now() + ScanRetention);
                var node = _snapshotList.AddLast(snapshot);
                _snapshots[id] = node;
                firstNext = new ZLinkStoreScanCursor(
                    $"{id}:{firstNextOffset.ToString(CultureInfo.InvariantCulture)}"
                );
            }

            return new ZLinkStoreScanResult.Page(
                new ZLinkStoreScanPage(firstPageItems, firstNext, now)
            );
        });
    }

    private DateTimeOffset Now() => _originWall + _time.GetElapsedTime(_originTimestamp);

    private ZLinkStoreVersion NextVersion() =>
        new($"{_versionPrefix}:{checked(++_version).ToString(CultureInfo.InvariantCulture)}");

    private static ZLinkStoreValue ToValue(Entry entry, DateTimeOffset now) =>
        new(entry.Bytes, entry.Version, entry.ExpiresAt, now);

    private void PutEntryNoLock(
        ZLinkStoreKey key,
        ReadOnlyMemory<byte> bytes,
        ZLinkStoreVersion version,
        DateTimeOffset? expiresAt
    )
    {
        if (_entries.TryGetValue(key, out var existing) && existing.ExpiresAt is { } oldExpiry)
        {
            _expiryIndex.Remove(new ExpiryEntry(oldExpiry.UtcTicks, key.Value));
        }

        if (expiresAt is { } newExpiry)
        {
            _expiryIndex.Add(new ExpiryEntry(newExpiry.UtcTicks, key.Value));
        }

        _entries[key] = new Entry(bytes, version, expiresAt);
    }

    private void DeleteEntryNoLock(ZLinkStoreKey key)
    {
        if (_entries.Remove(key, out var existing) && existing.ExpiresAt is { } oldExpiry)
        {
            _expiryIndex.Remove(new ExpiryEntry(oldExpiry.UtcTicks, key.Value));
        }
    }

    private void RemoveExpiredNoLock(DateTimeOffset now)
    {
        var nowTicks = now.UtcTicks;
        while (_expiryIndex.Count > 0)
        {
            var earliest = _expiryIndex.Min;
            if (earliest.ExpiresAtUtcTicks > nowTicks)
                break;
            _expiryIndex.Remove(earliest);
            _entries.Remove(new ZLinkStoreKey(earliest.Key));
        }
    }

    private void RemoveExpiredSnapshotsNoLock(DateTimeOffset now)
    {
        while (_snapshotList.First is { } first && first.Value.ExpiresAt < now)
        {
            _snapshotList.RemoveFirst();
            _snapshots.Remove(first.Value.Id);
        }
    }

    private static KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>[] SlicePage(
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> items,
        int offset,
        int limit,
        out int nextOffset
    )
    {
        var page = new List<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>();
        var encodedBytes = 0;
        var index = offset;
        while (index < items.Count && page.Count < limit)
        {
            var item = items[index];
            var itemBytes =
                Encoding.UTF8.GetByteCount(item.Key.Value)
                + Encoding.UTF8.GetByteCount(item.Value.Version.Value)
                + item.Value.Bytes.Length;
            if (
                page.Count != 0
                && encodedBytes + itemBytes > ZLinkLocationStoreLimits.MaximumEncodedPageBytes
            )
            {
                break;
            }
            page.Add(item);
            encodedBytes += itemBytes;
            index++;
        }
        nextOffset = index;
        return [.. page];
    }

    private static void ValidateRequest(ZLinkStoreWriteRequest request)
    {
        var conditionKeys = request
            .Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition)
            .ToArray();
        var mutationKeys = request.Mutations.Select(ZLinkStoreBatchKeys.ForMutation).ToArray();
        if (
            conditionKeys.Distinct().Count() != conditionKeys.Length
            || mutationKeys.Distinct().Count() != mutationKeys.Length
            || conditionKeys.Concat(mutationKeys).Distinct().Count()
                > ZLinkLocationStoreLimits.MaximumUniqueKeys
        )
        {
            throw new ArgumentException(
                "The Store batch contains duplicate or too many keys.",
                nameof(request)
            );
        }
        foreach (var key in conditionKeys.Concat(mutationKeys))
        {
            ValidateKey(key);
        }
        foreach (var condition in request.Conditions.OfType<ZLinkStoreCondition.Version>())
        {
            var length = Encoding.UTF8.GetByteCount(condition.Expected.Value ?? string.Empty);
            if (length is < 1 or > ZLinkLocationStoreLimits.MaximumVersionBytes)
                throw new ArgumentException(
                    $"Store versions must be non-empty UTF-8 values of at most {ZLinkLocationStoreLimits.MaximumVersionBytes} bytes.",
                    nameof(request)
                );
        }
        foreach (var condition in request.Conditions.OfType<ZLinkStoreCondition.Value>())
        {
            if (condition.Expected.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
                throw new ArgumentException(
                    "The Store value condition exceeds its value bound.",
                    nameof(request)
                );
        }
        foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
        {
            if (
                put.Bytes.Length > ZLinkLocationStoreLimits.MaximumValueBytes
                || put.Retention is { } retention && retention <= TimeSpan.Zero
            )
            {
                throw new ArgumentException(
                    "The Store put exceeds its value or retention bound.",
                    nameof(request)
                );
            }
        }
        if (
            ZLinkStoreBatchKeys.EncodedBytes(request, conditionKeys, mutationKeys)
            > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes
        )
            throw new ArgumentException(
                $"The encoded Store batch exceeds {ZLinkLocationStoreLimits.MaximumEncodedBatchBytes} bytes.",
                nameof(request)
            );
    }

    private static void ValidateKey(ZLinkStoreKey key)
    {
        var length = Encoding.UTF8.GetByteCount(key.Value ?? string.Empty);
        if (length is < 1 or > ZLinkLocationStoreLimits.MaximumKeyBytes)
            throw new ArgumentException(
                $"Store keys must be non-empty UTF-8 values of at most {ZLinkLocationStoreLimits.MaximumKeyBytes} bytes.",
                nameof(key)
            );
    }

    private sealed record Entry(
        ReadOnlyMemory<byte> Bytes,
        ZLinkStoreVersion Version,
        DateTimeOffset? ExpiresAt
    );

    private readonly record struct ExpiryEntry(long ExpiresAtUtcTicks, string Key)
        : IComparable<ExpiryEntry>
    {
        public int CompareTo(ExpiryEntry other)
        {
            var ticksComparison = ExpiresAtUtcTicks.CompareTo(other.ExpiresAtUtcTicks);
            return ticksComparison != 0 ? ticksComparison : string.CompareOrdinal(Key, other.Key);
        }
    }

    private sealed record Snapshot(
        string Id,
        string Prefix,
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> Items,
        DateTimeOffset StoreNow,
        DateTimeOffset ExpiresAt
    );
}
