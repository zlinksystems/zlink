using Systems.Zlink;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

internal sealed class ActorDestroyStore(
    IZLinkLocationStore inner,
    ActorDestroyEvents events,
    string actorId,
    string meshName
) : IZLinkLocationStore, IAsyncDisposable
{
    private readonly ZLinkStoreKey _actorKey = OutageCanonicalStoreReader.ActorKey(actorId);
    private readonly Hold _delete = new();
    private readonly Hold _closingCas = new();
    private readonly SemaphoreSlim _leaseWrites = new(1);
    private OutageCanonicalStoreReader.Authority? _original;
    private ZLinkStoreKey? _endedLease;
    private long _validUntilTicks;
    private volatile bool _createInProgress;
    private int _createObservedClosing;
    private int _observedValidLease;
    private int _observedInvalidLease;
    private int _releaseWatch;

    // Called before the Destroy whose release start scenario f observes.
    public void ExpectRelease() => Volatile.Write(ref _releaseWatch, ReleaseArmed);

    public void HoldDelete() => _delete.Arm();

    public void ResumeDelete() => _delete.Release(() => events.Write("ownerDeleteResumed"));

    public void HoldCas() => _closingCas.Arm();

    public void FailCas() => _closingCas.Release(() => events.Write("closingCasFailed"));

    public void StopHolding()
    {
        _delete.Cancel();
        _closingCas.Cancel();
    }

    public void BeginCreate() => _createInProgress = true;

    public void EndCreate() => _createInProgress = false;

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        var actorRead = !events.Owner && key == _actorKey;
        if (actorRead)
            ObserveReleaseStart();
        var result = await inner.ReadAsync(key, cancellationToken);
        if (!actorRead || result is not ZLinkStoreReadResult.Found found)
            return result;

        var authority = OutageCanonicalStoreReader.ReadAuthority(found.Value.Bytes);
        var payload = OutageCanonicalStoreReader.ReadActorPayload(authority.Payload);
        if (
            payload is { State: 2, OperationKind: 3 }
            && authority.ObjectGeneration == Volatile.Read(ref _original)?.ObjectGeneration
        )
        {
            Interlocked.CompareExchange(ref _releaseWatch, ReleaseClosingRead, ReleaseArmed);
            if (_createInProgress && Interlocked.Exchange(ref _createObservedClosing, 1) == 0)
                events.Write("createObservedClosing");

            if (
                events.Scenario == "f"
                && Volatile.Read(ref _observedValidLease) == 0
                && await ReadLeaseAsync(cancellationToken) == "valid"
                && Interlocked.Exchange(ref _observedValidLease, 1) == 0
            )
                events.Write("callerObservedClosingWithValidLease");
        }
        return result;
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (
            events.Owner
            && events.Scenario == "f"
            && Volatile.Read(ref _original) is { } leaseAuthority
            && request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(put => put.Key == OutageCanonicalStoreReader.OwnerKey(leaseAuthority.OwnerId))
        )
        {
            await _leaseWrites.WaitAsync(cancellationToken);
            try
            {
                if (
                    _endedLease is { } ended
                    && request
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put => put.Key == ended)
                )
                    throw new InvalidOperationException(
                        "Injected owner lease termination blocks renewal and reclaim."
                    );
                return await inner.WriteAsync(request, cancellationToken);
            }
            finally
            {
                _leaseWrites.Release();
            }
        }

        var original = Volatile.Read(ref _original);
        var put = request
            .Mutations.OfType<ZLinkStoreMutation.Put>()
            .SingleOrDefault(mutation => mutation.Key == _actorKey);
        var deleting = request
            .Mutations.OfType<ZLinkStoreMutation.Delete>()
            .Any(mutation => mutation.Key == _actorKey);
        if (put is null && !deleting)
            return await inner.WriteAsync(request, cancellationToken);

        var written = put is null ? null : OutageCanonicalStoreReader.ReadAuthority(put.Bytes);
        var payload = written is null
            ? null
            : OutageCanonicalStoreReader.ReadActorPayload(written.Payload);
        var closing =
            original is not null
            && written?.ObjectGeneration == original.ObjectGeneration
            && payload is { State: 2, OperationKind: 3 };
        if (
            events.Owner
            && closing
            && _closingCas.Pending(() => events.Write("closingCasHeld"), out var cas)
        )
        {
            await cas.WaitAsync(cancellationToken);
            throw new ActorDestroyClosingCasFailure();
        }
        if (
            events.Owner
            && deleting
            && original is not null
            && _delete.Pending(() => events.Write("ownerDeleteHeld"), out var delete)
        )
        {
            await delete.WaitAsync(cancellationToken);
        }
        if (!events.Owner && deleting)
            ObserveReleaseStart();
        // The caller's release decision is this write, so observe the authority and lease
        // here, before submission, as the other hosts do. An authority read can precede the
        // Framework's own lease read and miss the expiry.
        var release =
            !events.Owner && deleting && original is not null
                ? await ReadReleaseAsync(request, original, cancellationToken)
                : null;
        if (
            events.Scenario == "f"
            && release is { InvalidLease: true }
            && Interlocked.Exchange(ref _observedInvalidLease, 1) == 0
        )
            events.Write("callerObservedClosingForRelease");

        var result = await inner.WriteAsync(request, cancellationToken);
        if (result is ZLinkStoreWriteResult.Applied committed)
        {
            if (events.Owner && closing)
                events.WriteAt(committed.StoreNow, "closingCommitted");
            if (events.Owner && deleting && original is not null)
                events.WriteAt(committed.StoreNow, "ownerDeleteCommitted");
            if (release is not null)
                RecordRelease(request, committed, release);
            if (
                !events.Owner
                && original is not null
                && written is not null
                && written.ObjectGeneration > original.ObjectGeneration
                && payload!.SteadyReady
            )
                events.Write("newReadyCommitted");
            events.Write("authorityWritten");
        }
        return result;
    }

    public async Task CaptureOriginalAsync(ActorRef actor, CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _original) is not null)
            return;
        var row = await inner.ReadAsync(_actorKey, cancellationToken);
        if (row is not ZLinkStoreReadResult.Found found)
            throw new InvalidOperationException("Initial authority row is missing.");
        var authority = OutageCanonicalStoreReader.ReadAuthority(found.Value.Bytes);
        if (authority.ObjectGeneration != actor.ObjectGeneration)
            throw new InvalidOperationException(
                "Initial authority generation differs from the public ActorRef."
            );
        Volatile.Write(ref _original, authority);
        await ReadLeaseAsync(cancellationToken);
    }

    public async Task AuthorityAsync(string label, CancellationToken cancellationToken)
    {
        var row = await inner.ReadAsync(_actorKey, cancellationToken);
        if (row is not ZLinkStoreReadResult.Found found)
        {
            events.Write("authority", ("label", label), ("read", "Missing"));
            return;
        }
        var authority = OutageCanonicalStoreReader.ReadAuthority(found.Value.Bytes);
        var payload = OutageCanonicalStoreReader.ReadActorPayload(authority.Payload);
        events.Write(
            "authority",
            ("label", label),
            ("read", "Found"),
            ("version", found.Value.Version.Value),
            ("generation", authority.ObjectGeneration),
            ("state", payload.State),
            ("operationKind", payload.OperationKind),
            ("owner", payload.OwnerRid),
            ("ownerId", authority.OwnerId),
            ("ownerGeneration", authority.AuthorityOwnerGeneration),
            ("leaseGeneration", authority.OwnerLeaseGeneration),
            ("nodeGeneration", payload.NodeGeneration),
            ("actorId", payload.ActorId),
            ("actorType", payload.ActorType),
            ("spot", payload.Spot),
            (
                "spotKind",
                payload.SpotKind switch
                {
                    1 => "entry",
                    2 => "user",
                    _ => payload.SpotKind.ToString(
                        System.Globalization.CultureInfo.InvariantCulture
                    ),
                }
            )
        );
    }

    public async Task WaitForPlacementAsync(
        RoutingId nodeRid,
        int weight,
        CancellationToken cancellationToken
    )
    {
        var key = OutageCanonicalStoreReader.MeshKey(meshName, nodeRid);
        while (true)
        {
            var row = await inner.ReadAsync(key, cancellationToken);
            if (
                row is ZLinkStoreReadResult.Found found
                && OutageCanonicalStoreReader.ReadPlacementWeight(found.Value.Bytes) == weight
            )
                return;
            await Task.Delay(10, cancellationToken);
        }
    }

    public async Task<string> ReadLeaseAsync(CancellationToken cancellationToken)
    {
        var original =
            Volatile.Read(ref _original)
            ?? throw new InvalidOperationException("Original authority has not been observed.");
        return LeaseKind(
            original,
            await inner.ReadAsync(
                OutageCanonicalStoreReader.OwnerKey(original.OwnerId),
                cancellationToken
            )
        );
    }

    private string LeaseKind(
        OutageCanonicalStoreReader.Authority original,
        ZLinkStoreReadResult row
    )
    {
        if (row is ZLinkStoreReadResult.Missing missing)
        {
            var deadline = Interlocked.Read(ref _validUntilTicks);
            return deadline > 0 && missing.StoreNow.UtcTicks >= deadline ? "expired" : "missing";
        }
        var value = ((ZLinkStoreReadResult.Found)row).Value;
        if (OutageCanonicalStoreReader.ReadOwnerLease(value.Bytes) != original.OwnerLeaseGeneration)
            return "replaced";
        var expires =
            value.ExpiresAt ?? throw new InvalidDataException("Owner lease has no expiry.");
        Interlocked.Exchange(ref _validUntilTicks, expires.UtcTicks);
        return value.StoreNow < expires ? "valid" : "expired";
    }

    public async Task EndLeaseAsync(CancellationToken cancellationToken)
    {
        var original =
            Volatile.Read(ref _original)
            ?? throw new InvalidOperationException("Original authority has not been observed.");
        var key = OutageCanonicalStoreReader.OwnerKey(original.OwnerId);
        await _leaseWrites.WaitAsync(cancellationToken);
        try
        {
            var row = await inner.ReadAsync(key, cancellationToken);
            if (
                row is not ZLinkStoreReadResult.Found found
                || OutageCanonicalStoreReader.ReadOwnerLease(found.Value.Bytes)
                    != original.OwnerLeaseGeneration
            )
                throw new InvalidOperationException("Original owner lease is no longer present.");
            _endedLease = key;
            var result = await inner.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(key, found.Value.Version)],
                    [new ZLinkStoreMutation.Delete(key)]
                ),
                cancellationToken
            );
            if (result is not ZLinkStoreWriteResult.Applied committed)
                throw new InvalidOperationException(
                    $"Owner lease termination returned {result.GetType().Name}."
                );
            // etcd clock.mjs ticks every 50 ms so storeNow can lag behind wall clock;
            // match destroyReturned, callerObservedClosingForRelease, and releaseCommitted.
            events.Write("ownerLeaseEnded");
        }
        finally
        {
            _leaseWrites.Release();
        }
    }

    private const int ReleaseArmed = 1;
    private const int ReleaseClosingRead = 2;

    // A release first reads the authority again or submits the batch that deletes it. After
    // Destroy has read the original Closing, its next request for that key starts the release.
    private void ObserveReleaseStart()
    {
        if (
            Interlocked.CompareExchange(ref _releaseWatch, 0, ReleaseClosingRead)
            == ReleaseClosingRead
        )
            events.Write("releaseStarted");
    }

    // The condition that holds exactly while the key keeps the state in read.
    private static ZLinkStoreCondition RequireState(ZLinkStoreKey key, ZLinkStoreReadResult read) =>
        read is ZLinkStoreReadResult.Found found
            ? new ZLinkStoreCondition.Version(key, found.Value.Version)
            : new ZLinkStoreCondition.Missing(key);

    private sealed record ReleaseRead(
        ZLinkStoreCondition Authority,
        ZLinkStoreCondition Lease,
        ZLinkStoreCondition Descriptor,
        string Version,
        bool InvalidLease,
        bool MembershipRemoved,
        ZLinkStoreKey CapacityKey
    );

    // Only a Delete submitted while the row is still the original Closing is a release.
    private async Task<ReleaseRead?> ReadReleaseAsync(
        ZLinkStoreWriteRequest request,
        OutageCanonicalStoreReader.Authority original,
        CancellationToken cancellationToken
    )
    {
        var row = await inner.ReadAsync(_actorKey, cancellationToken);
        if (row is not ZLinkStoreReadResult.Found found)
            return null;
        var authority = OutageCanonicalStoreReader.ReadAuthority(found.Value.Bytes);
        var payload = OutageCanonicalStoreReader.ReadActorPayload(authority.Payload);
        if (
            authority.ObjectGeneration != original.ObjectGeneration
            || payload is not { State: 2, OperationKind: 3 }
        )
            return null;
        var authorityCondition = RequireState(_actorKey, row);
        var required = request.Conditions.Contains(authorityCondition);
        var leaseKey = OutageCanonicalStoreReader.OwnerKey(original.OwnerId);
        var leaseRow = await inner.ReadAsync(leaseKey, cancellationToken);
        var leaseCondition = RequireState(leaseKey, leaseRow);
        var descriptorKey = OutageCanonicalStoreReader.MeshKey(meshName, payload.OwnerRid);
        return new(
            authorityCondition,
            leaseCondition,
            RequireState(descriptorKey, await inner.ReadAsync(descriptorKey, cancellationToken)),
            required ? found.Value.Version.Value : "missing",
            request.Conditions.Contains(leaseCondition) && LeaseKind(original, leaseRow) != "valid",
            // An Entry Spot Actor's membership is carried by its authority row.
            required && payload.SpotKind == 1,
            ZLinkProviderLocationRepository.CapacityCounterKey(
                meshName,
                payload.OwnerRid.ToHex(),
                "actors",
                pending: false
            )
        );
    }

    private void RecordRelease(
        ZLinkStoreWriteRequest request,
        ZLinkStoreWriteResult.Applied committed,
        ReleaseRead release
    )
    {
        var isolation = new ZLinkStoreCondition.Missing(
            OutageCanonicalStoreReader.IsolationKey(_actorKey)
        );
        // A StoreVersion is never reused, so an applied batch required the state read before it.
        var others = request
            .Conditions.Where(condition =>
                condition != release.Authority
                && condition != release.Lease
                && condition != release.Descriptor
                && condition != isolation
            )
            .SelectMany(ZLinkStoreBatchKeys.ForCondition)
            .Select(key => key.Value.Replace("\0", "\\0", StringComparison.Ordinal));
        // Location Store §4.1: Add itself checks the counter, and no condition gates it.
        var capacity = request
            .Mutations.Where(mutation =>
                ZLinkStoreBatchKeys.ForMutation(mutation) == release.CapacityKey
            )
            .ToArray();
        var delta = capacity.OfType<ZLinkStoreMutation.Add>().Sum(add => add.Delta);
        events.Write(
            "releaseCommitted",
            ("version", release.Version),
            ("invalidLease", Flag(release.InvalidLease)),
            ("descriptorCondition", Flag(request.Conditions.Contains(release.Descriptor))),
            (
                "capacityCondition",
                Flag(
                    capacity.Length == 1
                        && delta < 0
                        && committed.PutVersions.ContainsKey(release.CapacityKey)
                )
            ),
            ("membershipRemoved", Flag(release.MembershipRemoved)),
            ("capacityDelta", delta),
            ("isolationCondition", Flag(request.Conditions.Contains(isolation))),
            ("otherConditions", string.Join(',', others))
        );
    }

    private static string Flag(bool value) => value ? "true" : "false";

    public ValueTask DisposeAsync() =>
        inner is IAsyncDisposable disposable ? disposable.DisposeAsync() : ValueTask.CompletedTask;

    private sealed class Hold
    {
        private TaskCompletionSource? _signal;
        private int _observed;

        public void Arm()
        {
            var signal = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Volatile.Write(ref _observed, 0);
            if (Interlocked.CompareExchange(ref _signal, signal, null) is not null)
                throw new InvalidOperationException("A provider hold is already armed.");
        }

        public bool Pending(Action mark, out Task task)
        {
            var signal = Volatile.Read(ref _signal);
            task = signal?.Task ?? Task.CompletedTask;
            if (signal is null)
                return false;
            if (Interlocked.Exchange(ref _observed, 1) == 0)
                mark();
            return true;
        }

        public void Release(Action mark)
        {
            var signal =
                Interlocked.Exchange(ref _signal, null)
                ?? throw new InvalidOperationException("No provider hold is armed.");
            mark();
            signal.SetResult();
        }

        public void Cancel() => Volatile.Read(ref _signal)?.TrySetCanceled();
    }
}

internal sealed class ActorDestroyClosingCasFailure() : IOException("injectedClosingCasFailure");
