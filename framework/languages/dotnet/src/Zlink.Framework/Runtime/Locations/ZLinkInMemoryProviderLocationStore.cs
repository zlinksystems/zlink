using System.Globalization;
using System.Text;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Internal.ZLinkStoreRetention;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Deterministic single-process implementation of the opaque provider SPI.
/// It is used only by framework tests.
/// </summary>
internal sealed class ZLinkInMemoryProviderLocationStore(TimeProvider? timeProvider = null)
    : IZLinkLocationStore
{
    private static readonly TimeSpan ScanRetention = TimeSpan.FromMinutes(1);
    private readonly ZLinkStateLane _lane = new();
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly Dictionary<ZLinkStoreKey, Entry> _entries = [];
    private readonly Dictionary<string, Snapshot> _snapshots = new(StringComparer.Ordinal);
    private ulong _version;
    private DateTimeOffset? _nextEntryExpiry;

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        ValidateKey(key);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreReadResult>(() =>
        {
            var now = _time.GetUtcNow();
            RemoveExpiredNoLock(now);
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
        var longestRetention = ValidateRequest(request);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreWriteResult>(() =>
        {
            var nowMs = _time.GetUtcNow().ToUnixTimeMilliseconds();
            _ = Expiry(nowMs, longestRetention);
            var now = DateTimeOffset.FromUnixTimeMilliseconds(nowMs);
            RemoveExpiredNoLock(now);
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

            var versions = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
            foreach (var mutation in request.Mutations)
            {
                switch (mutation is ZLinkStoreMutation.Add add ? counterPuts![add.Key] : mutation)
                {
                    case ZLinkStoreMutation.Put put:
                    {
                        var expiresAt = put.Retention is { } retention
                            ? DateTimeOffset.FromUnixTimeMilliseconds(
                                nowMs + ToMilliseconds(retention)
                            )
                            : (DateTimeOffset?)null;
                        var version = new ZLinkStoreVersion(
                            checked(++_version).ToString(CultureInfo.InvariantCulture)
                        );
                        _entries[put.Key] = new Entry(put.Bytes.ToArray(), version, expiresAt);
                        if (expiresAt is { } putExpiry)
                        {
                            if (_nextEntryExpiry is null || putExpiry < _nextEntryExpiry.Value)
                                _nextEntryExpiry = putExpiry;
                        }
                        versions.Add(put.Key, version);
                        break;
                    }
                    case ZLinkStoreMutation.Delete delete:
                        _entries.Remove(delete.Key);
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
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkStoreScanResult>(() =>
        {
            var now = _time.GetUtcNow();
            RemoveExpiredNoLock(now);
            RemoveExpiredSnapshotsNoLock(now);

            Snapshot snapshot;
            var offset = 0;
            if (request.Cursor is { } cursor)
            {
                var cursorValue = cursor.Value ?? string.Empty;
                var cursorBytes = Encoding.UTF8.GetByteCount(cursorValue);
                if (cursorBytes is < 1 or > ZLinkLocationStoreLimits.MaximumCursorBytes)
                    throw new ArgumentException(
                        $"Store scan cursors must be non-empty UTF-8 values of at most {ZLinkLocationStoreLimits.MaximumCursorBytes} bytes.",
                        nameof(request)
                    );
                var separator = cursorValue.LastIndexOf(':');
                if (
                    separator <= 0
                    || !int.TryParse(
                        cursorValue[(separator + 1)..],
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out offset
                    )
                    || !_snapshots.TryGetValue(cursorValue[..separator], out snapshot!)
                )
                {
                    return new ZLinkStoreScanResult.Expired();
                }
            }
            else
            {
                var id = Guid.NewGuid().ToString("N");
                snapshot = new Snapshot(
                    _entries
                        .Where(pair => pair.Key.Value.StartsWith(prefix, StringComparison.Ordinal))
                        .OrderBy(static pair => pair.Key.Value, StringComparer.Ordinal)
                        .Select(pair => new KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>(
                            pair.Key,
                            ToValue(pair.Value, now)
                        ))
                        .ToArray(),
                    now + ScanRetention
                );
                _snapshots[id] = snapshot;
            }

            var items = new List<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>();
            var encodedBytes = 0;
            foreach (var item in snapshot.Items.Skip(offset))
            {
                if (items.Count == request.Limit)
                    break;
                var itemBytes = ZLinkLocationStoreLimits.PageItemSize(
                    Encoding.UTF8.GetByteCount(item.Key.Value),
                    item.Value.Bytes.Length
                );
                if (
                    items.Count != 0
                    && encodedBytes + itemBytes > ZLinkLocationStoreLimits.MaximumEncodedPageBytes
                )
                    break;
                items.Add(item);
                encodedBytes += itemBytes;
            }
            var nextOffset = offset + items.Count;
            ZLinkStoreScanCursor? next = null;
            if (nextOffset < snapshot.Items.Count)
            {
                var id = _snapshots.First(pair => ReferenceEquals(pair.Value, snapshot)).Key;
                next = new ZLinkStoreScanCursor(
                    $"{id}:{nextOffset.ToString(CultureInfo.InvariantCulture)}"
                );
            }
            return new ZLinkStoreScanResult.Page(
                new ZLinkStoreScanPage(items.ToArray(), next, now)
            );
        });
    }

    private static ZLinkStoreValue ToValue(Entry entry, DateTimeOffset now) =>
        new(entry.Bytes, entry.Version, entry.ExpiresAt, now);

    private void RemoveExpiredNoLock(DateTimeOffset now)
    {
        if (_nextEntryExpiry is null || now < _nextEntryExpiry)
            return;
        DateTimeOffset? nextExpiry = null;
        foreach (var pair in _entries.ToArray())
        {
            if (pair.Value.ExpiresAt <= now)
            {
                _entries.Remove(pair.Key);
                continue;
            }
            if (
                pair.Value.ExpiresAt is { } expiresAt
                && (nextExpiry is null || expiresAt < nextExpiry.Value)
            )
                nextExpiry = expiresAt;
        }
        _nextEntryExpiry = nextExpiry;
    }

    private void RemoveExpiredSnapshotsNoLock(DateTimeOffset now)
    {
        foreach (
            var id in _snapshots
                .Where(pair => pair.Value.ExpiresAt <= now)
                .Select(static pair => pair.Key)
                .ToArray()
        )
        {
            _snapshots.Remove(id);
        }
    }

    private static long ValidateRequest(ZLinkStoreWriteRequest request)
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
        var longestRetention = 0L;
        foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
        {
            // Mirrors ZLinkRedisLocationStore.Opaque.cs's MaximumValueBytes:
            // the collapsed authority row (checklist C-2b) embeds its
            // base64 payload inline, so the per-key bound must exceed the
            // old 1 MiB to still admit a maximum-size (1 MiB, spec §6)
            // creation/authority payload once base64-inflated.
            if (put.Bytes.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
            {
                throw new ArgumentException(
                    "The Store put exceeds its value bound.",
                    nameof(request)
                );
            }
            if (put.Retention is { } retention)
                longestRetention = Math.Max(longestRetention, ToMilliseconds(retention));
        }
        if (
            ZLinkStoreBatchKeys.EncodedBytes(request, conditionKeys, mutationKeys)
            > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes
        )
            throw new ArgumentException(
                $"The encoded Store batch exceeds {ZLinkLocationStoreLimits.MaximumEncodedBatchBytes} bytes.",
                nameof(request)
            );
        return Expiry(0, longestRetention);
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

    private sealed record Snapshot(
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> Items,
        DateTimeOffset ExpiresAt
    );
}
