using Etcdserverpb;
using Google.Protobuf;
using Mvccpb;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Locations.Etcd;

public sealed partial class ZLinkEtcdLocationStore
{
    private static long Validate(ZLinkStoreWriteRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Conditions is null || request.Mutations is null)
            throw new ArgumentException("Store batch lists are required.");
        var conditions = new HashSet<ZLinkStoreKey>();
        var mutations = new HashSet<ZLinkStoreKey>();
        foreach (var condition in request.Conditions)
        {
            foreach (var key in ZLinkStoreBatchKeys.ForCondition(condition))
            {
                EtcdEncoding.ValidateKey(key.Value);
                if (!conditions.Add(key))
                    throw new ArgumentException("Duplicate condition key.");
            }
            if (condition is ZLinkStoreCondition.Version version)
            {
                if (string.IsNullOrEmpty(version.Expected.Value))
                    throw new ArgumentException("A Store version is required.");
                var count = EtcdEncoding.Utf8.GetByteCount(version.Expected.Value);
                if (count > 4096)
                    throw new ArgumentException("A Store version exceeds its bound.");
            }
            if (condition is ZLinkStoreCondition.Value value)
            {
                if (value.Expected.Length > EtcdEncoding.MaxPayload)
                    throw new ArgumentException("A Store value exceeds its bound.");
            }
        }
        foreach (var mutation in request.Mutations)
        {
            var key = ZLinkStoreBatchKeys.ForMutation(mutation);
            EtcdEncoding.ValidateKey(key.Value);
            if (!mutations.Add(key))
                throw new ArgumentException("Duplicate mutation key.");
            if (mutation is ZLinkStoreMutation.Put put)
            {
                if (put.Bytes.Length > EtcdEncoding.MaxPayload)
                    throw new ArgumentException("A Store value exceeds its bound.");
                if (
                    put.Retention is { } retention
                    && (retention <= TimeSpan.Zero || Retention(retention) > EtcdEncoding.MaxTime)
                )
                    throw new ArgumentException("Invalid Store retention.");
            }
        }
        var bytes = ZLinkStoreBatchKeys.EncodedBytes(request, conditions, mutations);
        if (conditions.Union(mutations).Count() > 2048 || bytes > EtcdEncoding.MaxPageBytes)
            throw new ArgumentException("The Store batch exceeds its encoded size or key bound.");
        return bytes;
    }

    private static long Retention(TimeSpan value) =>
        value.Ticks / TimeSpan.TicksPerMillisecond
        + (value.Ticks % TimeSpan.TicksPerMillisecond == 0 ? 0 : 1);

    private static Compare Exists(ByteString key, bool exists) =>
        new()
        {
            Key = key,
            Target = Compare.Types.CompareTarget.Create,
            Result = exists
                ? Compare.Types.CompareResult.Greater
                : Compare.Types.CompareResult.Equal,
            CreateRevision = 0,
        };

    private sealed class Entry(ZLinkStoreWriteRequest request, EtcdOperation operation, long bytes)
    {
        internal readonly ZLinkStoreWriteRequest Request = request;
        internal readonly EtcdOperation Operation = operation;
        internal readonly long Bytes = bytes;
        internal readonly TaskCompletionSource<ZLinkStoreWriteResult> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal ZLinkStoreWriteResult? Pending;
        internal readonly HashSet<ZLinkStoreKey> Keys = request
            .Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition)
            .Union(request.Mutations.Select(ZLinkStoreBatchKeys.ForMutation))
            .ToHashSet();

        internal bool Stopped()
        {
            if (!Result.Task.IsCompleted)
                try
                {
                    Operation.Check();
                    return false;
                }
                catch (OperationCanceledException)
                {
                    Result.TrySetCanceled(Operation.CancellationToken);
                }
                catch (Exception error)
                {
                    Result.TrySetException(error);
                }
            return true;
        }
    }

    private readonly Queue<Entry> waiting = new();
    private bool writing;

    private async Task<ZLinkStoreWriteResult> Write(
        ZLinkStoreWriteRequest request,
        EtcdOperation operation
    )
    {
        var entry = new Entry(request, operation, Validate(request));
        var remaining = operation.Deadline - timeProvider.GetUtcNow().UtcDateTime;
        using var expiry = timeProvider.CreateTimer(
            _ =>
            {
                lock (lifetime)
                    entry.Result.TrySetException(EtcdEncoding.Failure());
            },
            null,
            remaining.TotalMilliseconds >= uint.MaxValue - 1 ? Timeout.InfiniteTimeSpan
                : remaining > TimeSpan.Zero ? remaining
                : TimeSpan.Zero,
            Timeout.InfiniteTimeSpan
        );
        using var stop = operation.CancellationToken.Register(() =>
        {
            lock (lifetime)
            {
                if (operation.Started)
                    entry.Result.TrySetException(EtcdEncoding.Failure());
                else
                    entry.Result.TrySetCanceled(operation.CancellationToken);
            }
        });
        if (request.Mutations.Any(static mutation => mutation is ZLinkStoreMutation.Add))
        {
            lock (lifetime)
            {
                waiting.Enqueue(entry);
                if (!writing)
                {
                    writing = true;
                    active++;
                    _ = DrainWrites();
                }
            }
        }
        else
        {
            lock (lifetime)
                active++;
            _ = DrainWrites([entry]);
        }
        return await entry.Result.Task.ConfigureAwait(false);
    }

    private List<Entry> NextBatch()
    {
        var batch = new List<Entry>();
        var keys = new HashSet<ZLinkStoreKey>();
        var replaced = new HashSet<ZLinkStoreKey>();
        var added = new HashSet<ZLinkStoreKey>();
        long bytes = 0;
        while (waiting.TryPeek(out var entry))
        {
            if (entry.Stopped())
            {
                waiting.Dequeue();
                continue;
            }
            var request = entry.Request;
            if (
                entry.Keys.Overlaps(replaced)
                || request.Conditions.Any(c =>
                    c is not ZLinkStoreCondition.SumAtMost
                    && added.Contains(ZLinkStoreBatchKeys.ForCondition(c)[0])
                )
                || request.Mutations.Any(m =>
                    m is not ZLinkStoreMutation.Add
                    && added.Contains(ZLinkStoreBatchKeys.ForMutation(m))
                )
                || bytes + entry.Bytes > EtcdEncoding.MaxPageBytes
                || keys.Count + entry.Keys.Count(k => !keys.Contains(k)) > 2048
            )
                break;
            batch.Add(waiting.Dequeue());
            bytes += entry.Bytes;
            keys.UnionWith(entry.Keys);
            foreach (var mutation in request.Mutations)
                (mutation is ZLinkStoreMutation.Add ? added : replaced).Add(
                    ZLinkStoreBatchKeys.ForMutation(mutation)
                );
        }
        return batch;
    }

    private async Task DrainWrites(List<Entry>? single = null)
    {
        await Task.Yield();
        while (true)
        {
            List<Entry> batch;
            lock (lifetime)
            {
                batch = single ?? NextBatch();
                if (batch.Count == 0)
                {
                    if (single is null)
                        writing = false;
                    if (--active == 0)
                        drained?.TrySetResult();
                    return;
                }
            }
            try
            {
                while (batch.Count != 0)
                {
                    await Attempt(batch).ConfigureAwait(false);
                    batch.RemoveAll(entry => entry.Stopped());
                }
            }
            catch (Exception error)
            {
                foreach (var entry in batch)
                    entry.Result.TrySetException(error);
                batch.Clear();
            }
        }
    }

    private async Task Attempt(List<Entry> batch)
    {
        HashSet<ZLinkStoreKey> counterKeys;
        ILookup<ZLinkStoreKey, ZLinkStoreCondition.Value> valueConditions;
        ZLinkStoreKey[] logicalKeys;
        Dictionary<ZLinkStoreKey, int> positions;
        ByteString[] keys;
        TxnRequest decision;
        EtcdOperation operation;
        Task<TxnResponse> observedTask;
        while (true)
        {
            lock (lifetime)
            {
                batch.RemoveAll(entry => entry.Stopped());
                if (batch.Count == 0)
                    return;
            }
            var conditions = batch.SelectMany(e => e.Request.Conditions);
            var mutations = batch.SelectMany(e => e.Request.Mutations);
            counterKeys = conditions
                .OfType<ZLinkStoreCondition.SumAtMost>()
                .SelectMany(sum => sum.Keys)
                .Concat(mutations.OfType<ZLinkStoreMutation.Add>().Select(add => add.Key))
                .ToHashSet();
            valueConditions = conditions
                .OfType<ZLinkStoreCondition.Value>()
                .ToLookup(value => value.Key);
            logicalKeys = conditions
                .SelectMany(ZLinkStoreBatchKeys.ForCondition)
                .Union(counterKeys)
                .ToArray();
            positions = logicalKeys
                .Select((key, index) => (key, index))
                .ToDictionary(pair => pair.key, pair => pair.index);
            keys = logicalKeys.Select(key => EtcdEncoding.ValidateKey(key.Value)).ToArray();

            decision = new TxnRequest();
            decision.Success.Add(Read(clock));
            decision.Success.Add(keys.Select(key => Read(MetadataKey(key))));
            lock (lifetime)
            {
                var before = batch.Count;
                batch.RemoveAll(entry => entry.Stopped());
                if (batch.Count == 0)
                    return;
                if (batch.Count != before)
                    continue;
                foreach (var entry in batch)
                    entry.Operation.Started = true;
                operation = new EtcdOperation(
                    batch.Max(e => e.Operation.Deadline),
                    CancellationToken.None,
                    timeProvider
                );
                observedTask = client.Txn(decision, operation);
            }
            break;
        }
        var observed = await observedTask.ConfigureAwait(false);
        var now = StoreNow(observed);
        var metadata = new KeyValue?[keys.Length];
        var info = new EtcdMetadata?[keys.Length];
        var invalid = new Dictionary<ZLinkStoreKey, IOException>();
        for (var i = 0; i < keys.Length; i++)
        {
            try
            {
                metadata[i] = One(observed.Responses[i + 1].ResponseRange);
                if (metadata[i] is { } value)
                    info[i] = EtcdEncoding.DecodeMetadata(value.Value);
            }
            catch (IOException error)
            {
                invalid.Add(logicalKeys[i], error);
            }
        }
        var payloadRequests = new TxnRequest();
        var payloadPositions = new List<int>();
        for (var i = 0; i < keys.Length; i++)
            if (
                info[i] is { } item
                && (
                    counterKeys.Contains(logicalKeys[i])
                        && !item.IsExpired(now)
                        && item.PayloadLength is >= 0 and <= ZLinkStoreCounter.MaximumDigits
                    || valueConditions[logicalKeys[i]]
                        .Any(value => item.PayloadLength == value.Expected.Length)
                )
            )
            {
                payloadRequests.Success.Add(Read(PayloadKey(keys[i]), observed.Header.Revision));
                payloadPositions.Add(i);
            }
        var payloads = new Dictionary<int, KeyValue>();
        if (payloadPositions.Count != 0)
        {
            TxnResponse payloadResponse;
            try
            {
                payloadResponse = await client
                    .Txn(payloadRequests, operation)
                    .ConfigureAwait(false);
            }
            catch (EtcdCallException error) when (error.Kind == EtcdErrorKind.Compaction)
            {
                return;
            }
            for (var j = 0; j < payloadPositions.Count; j++)
            {
                var i = payloadPositions[j];
                var payload = One(payloadResponse.Responses[j].ResponseRange);

                payloads.Add(i, payload!);
            }
        }
        var storeNow = DateTimeOffset.FromUnixTimeMilliseconds(now);
        // Only accepted additions are visible to later decisions.
        var counters = new Dictionary<ZLinkStoreKey, ZLinkStoreMutation.Put>();
        bool dependent = false;
        ReadOnlyMemory<byte>? ReadCounter(ZLinkStoreKey key)
        {
            if (counters.TryGetValue(key, out var pending))
            {
                dependent = true;
                return pending.Bytes;
            }
            var i = positions[key];
            if (info[i] is not { } item || item.IsExpired(now))
                return null;
            if (!payloads.TryGetValue(i, out var payload))
                return ReadOnlyMemory<byte>.Empty;
            Record(metadata[i], payload);
            return payload.Value.Memory;
        }

        var writes = new Dictionary<ZLinkStoreKey, ZLinkStoreMutation>();
        var compared = new HashSet<ZLinkStoreKey>();
        ZLinkStoreWriteResult? Evaluate(ZLinkStoreWriteRequest request)
        {
            foreach (var condition in request.Conditions)
            {
                if (condition is ZLinkStoreCondition.SumAtMost sum)
                {
                    if (!ZLinkStoreCounter.TrySumWithinLimit(sum, ReadCounter, out var withinLimit))
                        return new ZLinkStoreWriteResult.Corrupt(storeNow);
                    if (!withinLimit)
                        return new ZLinkStoreWriteResult.Conflict(storeNow);
                    continue;
                }

                var i = positions[ZLinkStoreBatchKeys.ForCondition(condition)[0]];
                var live = info[i] is { } record && !record.IsExpired(now);
                if (
                    condition is ZLinkStoreCondition.Value expected
                    && live
                    && info[i]!.Value.PayloadLength == expected.Expected.Length
                )
                    Record(metadata[i], payloads[i]);
                var matches = condition switch
                {
                    ZLinkStoreCondition.Missing => !live,
                    ZLinkStoreCondition.Version value => live
                        && EtcdEncoding.DecodeVersion(value.Expected.Value)
                            == (observed.Header.ClusterId, metadata[i]!.ModRevision),
                    ZLinkStoreCondition.Value value => live
                        && payloads.TryGetValue(i, out var payload)
                        && payload.Value.Span.SequenceEqual(value.Expected.Span),
                    _ => false,
                };
                if (!matches)
                    return new ZLinkStoreWriteResult.Conflict(storeNow);
            }

            var changes = new List<ZLinkStoreMutation>();
            foreach (var mutation in request.Mutations)
            {
                if (mutation is ZLinkStoreMutation.Add add)
                {
                    if (!ZLinkStoreCounter.TryAdd(add, ReadCounter(add.Key), out var put))
                        return new ZLinkStoreWriteResult.Corrupt(storeNow);
                    changes.Add(put!);
                }
                else
                {
                    if (
                        mutation is ZLinkStoreMutation.Put { Retention: { } retention }
                        && Retention(retention) > EtcdEncoding.MaxTime - now
                    )
                        throw new ArgumentException("The Store expiry exceeds its encoding range.");
                    changes.Add(mutation);
                }
            }
            foreach (var change in changes)
            {
                var key = ZLinkStoreBatchKeys.ForMutation(change);
                writes[key] = change;
                if (counterKeys.Contains(key) && change is ZLinkStoreMutation.Put put)
                    counters[key] = put;
            }
            return null;
        }

        // Independent failures settle here. Only participants depend on the compare.
        var participants = new List<Entry>();
        foreach (var entry in batch)
        {
            dependent = false;
            try
            {
                if (entry.Stopped())
                    return;
                foreach (var key in entry.Keys)
                    if (invalid.TryGetValue(key, out var failure))
                        throw failure;
                var entryCounterKeys = entry
                    .Request.Conditions.OfType<ZLinkStoreCondition.SumAtMost>()
                    .SelectMany(sum => sum.Keys)
                    .Concat(
                        entry
                            .Request.Mutations.OfType<ZLinkStoreMutation.Add>()
                            .Select(add => add.Key)
                    )
                    .ToHashSet();
                var entryValueConditions = entry
                    .Request.Conditions.OfType<ZLinkStoreCondition.Value>()
                    .ToLookup(value => value.Key);
                var required = new HashSet<ZLinkStoreKey>(entryCounterKeys);
                required.UnionWith(entryValueConditions.Select(group => group.Key));
                foreach (var key in required)
                {
                    var i = positions[key];
                    if (info[i] is not { } record || record.IsExpired(now))
                        continue;
                    var needsCounter =
                        entryCounterKeys.Contains(key)
                        && record.PayloadLength is >= 0 and <= ZLinkStoreCounter.MaximumDigits;
                    var needsValue = entryValueConditions[key]
                        .Any(value => record.PayloadLength == value.Expected.Length);
                    if (needsCounter || needsValue)
                        Record(metadata[i], payloads.GetValueOrDefault(i));
                }
                entry.Pending = Evaluate(entry.Request);
                if (entry.Pending is { } result && !dependent)
                    entry.Result.TrySetResult(result);
                else
                {
                    participants.Add(entry);
                    compared.UnionWith(entry.Keys);
                }
            }
            catch (Exception error) when (error is IOException or ArgumentException)
            {
                entry.Result.TrySetException(error);
            }
        }
        if (participants.Count == 0)
            return;
        long? minimumExpiry = null;
        foreach (var record in logicalKeys.Where(compared.Contains).Select(k => info[positions[k]]))
            if (record is { HasExpiry: true } live && !live.IsExpired(now))
                minimumExpiry = Math.Min(minimumExpiry ?? long.MaxValue, live.ExpiresAt);

        var apply = new TxnRequest();
        apply.Compare.Add(Exists(clock, true));
        if (minimumExpiry is { } expiry)
            apply.Compare.Add(
                new Compare
                {
                    Key = clock,
                    Target = Compare.Types.CompareTarget.Value,
                    Result = Compare.Types.CompareResult.Less,
                    Value = EtcdEncoding.Clock(expiry),
                }
            );
        for (var i = 0; i < keys.Length; i++)
            if (compared.Contains(logicalKeys[i]))
                apply.Compare.Add(
                    metadata[i] is null
                        ? Exists(MetadataKey(keys[i]), false)
                        : new Compare
                        {
                            Key = MetadataKey(keys[i]),
                            Target = Compare.Types.CompareTarget.Mod,
                            Result = Compare.Types.CompareResult.Equal,
                            ModRevision = metadata[i]!.ModRevision,
                        }
                );

        foreach (var mutation in writes.Values)
        {
            var key = EtcdEncoding.ValidateKey(ZLinkStoreBatchKeys.ForMutation(mutation).Value);
            if (mutation is ZLinkStoreMutation.Put put)
            {
                var expires = put.Retention is { } retention
                    ? checked(now + Retention(retention))
                    : 0;
                apply.Success.Add(
                    new RequestOp
                    {
                        RequestPut = new PutRequest
                        {
                            Key = MetadataKey(key),
                            Value = EtcdEncoding.Metadata(
                                put.Retention is not null,
                                expires,
                                put.Bytes.Length
                            ),
                        },
                    }
                );
                apply.Success.Add(
                    new RequestOp
                    {
                        RequestPut = new PutRequest
                        {
                            Key = PayloadKey(key),
                            Value = ByteString.CopyFrom(put.Bytes.Span),
                        },
                    }
                );
            }
            else
            {
                apply.Success.Add(
                    new RequestOp
                    {
                        RequestDeleteRange = new DeleteRangeRequest { Key = MetadataKey(key) },
                    }
                );
                apply.Success.Add(
                    new RequestOp
                    {
                        RequestDeleteRange = new DeleteRangeRequest { Key = PayloadKey(key) },
                    }
                );
            }
        }

        foreach (var entry in participants)
        {
            if (entry.Stopped())
                return;
        }
        var applied = await client.Txn(apply, operation).ConfigureAwait(false);
        if (!applied.Succeeded)
            return;
        var version = new ZLinkStoreVersion(
            EtcdEncoding.Version(applied.Header.ClusterId, applied.Header.Revision)
        );
        foreach (var entry in participants)
        {
            var request = entry.Request;
            entry.Result.TrySetResult(
                entry.Pending
                    ?? new ZLinkStoreWriteResult.Applied(
                        request
                            .Mutations.Where(mutation => mutation is not ZLinkStoreMutation.Delete)
                            .ToDictionary(ZLinkStoreBatchKeys.ForMutation, _ => version),
                        storeNow
                    )
            );
        }
    }
}
