using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Remembers verified owner values (<c>OwnerId</c>, <c>LeaseGeneration</c>, <c>ExpiresAt</c>) for
/// connected peers (Location runtime §4.1, §9.3; Session·Actor binding §4).
///
/// Every Store descriptor and owner-lease read reports into this single state owner with a
/// monotonic <see cref="ReadIdentity"/> captured before the Store call began. Local elapsed time
/// and Store communication failures never evict a remembered value; only confirmed Store time
/// reaching <c>ExpiresAt</c>, a descriptor owner token change, a confirmed <c>Missing</c> or
/// mismatched lease answer, or a Store replacement removes it.
/// </summary>
internal sealed class ZLinkPeerOwnerValues
{
    internal readonly record struct ReadIdentity(long StoreEpoch, long Sequence);

    private readonly record struct Key(string MeshName, RoutingId NodeRid, ulong NodeGeneration);

    private sealed record VerifiedOwner(
        ZLinkLocationOwnerToken Token,
        DateTimeOffset ExpiresAt,
        bool GracefulRelease = false
    )
    {
        internal ZLinkServiceWireCodec.RequestSourceFence ToFence(Key key) =>
            new(
                Token.OwnerId,
                checked((ulong)Token.LeaseGeneration),
                key.NodeRid,
                key.NodeGeneration
            );
    }

    private sealed class PeerEntry
    {
        internal volatile ZLinkMeshNodeDescriptor? Descriptor;
        internal long AppliedDescriptorSequence;
        internal long TokenSinceSequence;
        internal bool MissingFromScan;
        internal volatile VerifiedOwner? Verified;
        internal long AppliedLeaseSequence;
        internal TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>? InFlight;
        internal volatile bool Removed;
    }

    private sealed class StoreState(long epoch)
    {
        internal long Epoch { get; } = epoch;
        internal ConcurrentDictionary<Key, PeerEntry> Peers { get; } = new();
        internal ConcurrentDictionary<string, HashSet<Key>> PeersByOwner { get; } =
            new(StringComparer.Ordinal);
        internal object OwnerIndexGate { get; } = new();
    }

    private readonly object _epochGate = new();
    private long _sequence;
    private volatile StoreState _state = new(0);
    private volatile Func<DateTimeOffset, bool>? _hasStoreTimeReached;
    private readonly ConcurrentDictionary<
        string,
        Func<RoutingId, ulong, bool>
    > _routeRetentionByMesh = new(StringComparer.Ordinal);
    internal event Action? TargetEligibilityChanged;

    internal void BindStoreTimeObserver(Func<DateTimeOffset, bool> hasStoreTimeReached) =>
        _hasStoreTimeReached = hasStoreTimeReached;

    internal void BindRouteRetention(string meshName, Func<RoutingId, ulong, bool> retainsRoute) =>
        _routeRetentionByMesh[meshName] = retainsRoute;

    internal void UnbindRouteRetention(string meshName) =>
        _routeRetentionByMesh.TryRemove(meshName, out _);

    internal ReadIdentity BeginRead() => new(_state.Epoch, Interlocked.Increment(ref _sequence));

    internal void ForgetStore() => FinishForgetStore(BeginForgetStore(out _));

    internal List<
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>
    >? BeginForgetStore(out long newEpoch)
    {
        StoreState replaced;
        lock (_epochGate)
        {
            replaced = _state;
            newEpoch = replaced.Epoch + 1;
            _state = new StoreState(newEpoch);
        }

        List<TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>>? waiters = null;
        foreach (var entry in replaced.Peers.Values)
        {
            lock (entry)
            {
                entry.Removed = true;
                entry.Verified = null;
                if (entry.InFlight is { } pending)
                {
                    (waiters ??= []).Add(pending);
                    entry.InFlight = null;
                }
            }
        }

        return waiters;
    }

    internal void FinishForgetStore(
        List<TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>>? waiters
    )
    {
        if (waiters is not null)
            foreach (var waiter in waiters)
                waiter.TrySetResult(null);
        // An excluded peer can be selectable again in the new Store epoch.
        TargetEligibilityChanged?.Invoke();
    }

    internal void ObserveDescriptors(
        string meshName,
        ReadIdentity readIdentity,
        IReadOnlyList<ZLinkMeshNodeDescriptor> descriptors,
        bool trackNew = true,
        bool deferMissingUntilRecoveryGrace = false
    )
    {
        var currentState = _state;
        if (string.IsNullOrWhiteSpace(meshName) || readIdentity.StoreEpoch != currentState.Epoch)
            return;

        var changed = false;
        foreach (var descriptor in descriptors)
        {
            if (descriptor.Rid.IsEmpty || descriptor.LifecycleGeneration == 0)
                continue;
            var key = new Key(
                descriptor.MeshName.Length == 0 ? meshName : descriptor.MeshName,
                descriptor.Rid,
                descriptor.LifecycleGeneration
            );
            var entry = trackNew
                ? currentState.Peers.GetOrAdd(key, static _ => new PeerEntry())
                : currentState.Peers.GetValueOrDefault(key);
            if (entry is null)
                continue;
            lock (entry)
            {
                if (IsCurrentEntry(currentState, entry))
                    changed |= ApplyDescriptor(
                        currentState,
                        key,
                        entry,
                        readIdentity.Sequence,
                        descriptor
                    );
            }
        }

        foreach (var (key, entry) in currentState.Peers)
        {
            if (deferMissingUntilRecoveryGrace || key.MeshName != meshName)
                continue;
            lock (entry)
            {
                if (
                    IsCurrentEntry(currentState, entry)
                    && entry.AppliedDescriptorSequence < readIdentity.Sequence
                )
                {
                    // Absence affects new selections only. Location runtime §4.1 still
                    // permits existing traffic to use the remembered owner.
                    entry.AppliedDescriptorSequence = readIdentity.Sequence;
                    changed |= !IsInvalid(entry);
                    entry.MissingFromScan = true;
                }
            }
        }
        if (changed)
            TargetEligibilityChanged?.Invoke();
    }

    internal void ObserveOwnerLease(
        string ownerId,
        ReadIdentity readIdentity,
        ZLinkOwnerLeaseReadResult result
    )
    {
        var currentState = _state;
        if (string.IsNullOrWhiteSpace(ownerId) || readIdentity.StoreEpoch != currentState.Epoch)
            return;

        Key[]? keys;
        lock (currentState.OwnerIndexGate)
        {
            keys =
                currentState.PeersByOwner.TryGetValue(ownerId, out var set) && set.Count != 0
                    ? [.. set]
                    : null;
        }
        if (keys is null)
            return;

        List<(
            PeerEntry Entry,
            Key Key,
            TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> Waiter,
            VerifiedOwner Verified
        )>? completions = null;

        var changed = false;
        foreach (var key in keys)
        {
            if (!currentState.Peers.TryGetValue(key, out var entry))
                continue;
            lock (entry)
            {
                if (
                    !IsCurrentEntry(currentState, entry)
                    || entry.Descriptor is not { } descriptor
                    || !string.Equals(descriptor.OwnerId, ownerId, StringComparison.Ordinal)
                )
                    continue;
                var wasInvalid = IsInvalid(entry);
                var updated = ApplyLease(
                    key,
                    entry,
                    readIdentity.Sequence,
                    TokenOf(descriptor),
                    result
                );
                changed |= wasInvalid != IsInvalid(entry);
                if (updated is { } verified && entry.InFlight is { } waiter)
                    (completions ??= []).Add((entry, key, waiter, verified));
            }
        }

        if (completions is not null)
        {
            foreach (var (entry, key, waiter, verified) in completions)
                CompleteIfStillCurrent(currentState, key, entry, waiter, verified);
        }
        if (changed)
            TargetEligibilityChanged?.Invoke();
    }

    internal ZLinkServiceWireCodec.RequestSourceFence? TryGetRemembered(
        string meshName,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    )
    {
        if (sourceNodeRid.IsEmpty || sourceNodeGeneration == 0)
            return null;

        var currentState = _state;
        var key = new Key(meshName, sourceNodeRid, sourceNodeGeneration);
        if (!currentState.Peers.TryGetValue(key, out var entry) || entry.Removed)
            return null;

        var fast = entry.Verified;
        if (
            fast is { } verified
            && !HasStoreTimeReached(verified.ExpiresAt)
            && (!verified.GracefulRelease || RetainsRoute(key))
        )
            return verified.ToFence(key);

        if (fast is not null)
        {
            lock (entry)
            {
                if (IsCurrentEntry(currentState, entry))
                    _ = UsableVerifiedForInboundSource(key, entry);
            }
        }
        return null;
    }

    internal bool IsTargetOwnerKnownInvalid(
        string meshName,
        RoutingId nodeRid,
        ulong nodeGeneration,
        bool checkMissingFromScan = true
    )
    {
        if (nodeRid.IsEmpty || nodeGeneration == 0)
            return false;

        var currentState = _state;
        var key = new Key(meshName, nodeRid, nodeGeneration);
        if (!currentState.Peers.TryGetValue(key, out var entry) || entry.Removed)
            return false;

        VerifiedOwner? verified;
        lock (entry)
        {
            if (!IsCurrentEntry(currentState, entry))
                return false;
            if (checkMissingFromScan && entry.MissingFromScan)
                return true;
            verified = entry.Verified;
            if (verified is null)
                return entry.AppliedLeaseSequence != 0;
            if (verified.GracefulRelease)
                return true;
        }
        return HasStoreTimeReached(verified.ExpiresAt);
    }

    internal bool IsDescriptorMissingFromScan(
        string meshName,
        RoutingId nodeRid,
        ulong nodeGeneration
    )
    {
        if (nodeRid.IsEmpty || nodeGeneration == 0)
            return false;

        var currentState = _state;
        var key = new Key(meshName, nodeRid, nodeGeneration);
        if (!currentState.Peers.TryGetValue(key, out var entry) || entry.Removed)
            return false;

        lock (entry)
        {
            return IsCurrentEntry(currentState, entry) && entry.MissingFromScan;
        }
    }

    private bool IsInvalid(PeerEntry entry) =>
        entry.MissingFromScan
        || (UsableVerifiedForTarget(entry) is null && entry.AppliedLeaseSequence != 0);

    internal void PruneMissingDescriptors(string meshName, Func<RoutingId, ulong, bool> admitted)
    {
        foreach (var (key, entry) in _state.Peers)
        {
            if (key.MeshName == meshName && !admitted(key.NodeRid, key.NodeGeneration))
                PruneMissingDescriptorEntry(meshName, key.NodeRid, key.NodeGeneration);
        }
    }

    internal void PruneMissingDescriptorEntry(
        string meshName,
        RoutingId nodeRid,
        ulong nodeGeneration,
        bool retainsAdmission = false
    )
    {
        var currentState = _state;
        var key = new Key(meshName, nodeRid, nodeGeneration);
        if (!currentState.Peers.TryGetValue(key, out var entry))
            return;

        lock (entry)
        {
            if (!IsCurrentEntry(currentState, entry))
                return;
            if (entry.Verified is { GracefulRelease: true })
                entry.Verified = null;
            if (
                retainsAdmission
                || !entry.MissingFromScan
                || entry.InFlight is not null
                || !((ICollection<KeyValuePair<Key, PeerEntry>>)currentState.Peers).Remove(
                    new KeyValuePair<Key, PeerEntry>(key, entry)
                )
            )
                return;
            if (entry.Descriptor is { } descriptor)
                lock (currentState.OwnerIndexGate)
                    UnindexOwnerLocked(currentState, descriptor.OwnerId, key);
            entry.Removed = true;
            entry.Verified = null;
        }
    }

    internal async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> ResolveAsync(
        string meshName,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        Func<
            string,
            CancellationToken,
            ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>
        > readDescriptors,
        Func<string, CancellationToken, ValueTask<ZLinkOwnerLeaseReadResult>> readLease,
        CancellationToken cancellationToken
    )
    {
        if (sourceNodeRid.IsEmpty || sourceNodeGeneration == 0)
            return null;

        var key = new Key(meshName, sourceNodeRid, sourceNodeGeneration);
        while (true)
        {
            var currentState = _state;
            var entry = currentState.Peers.GetOrAdd(key, static _ => new PeerEntry());
            var fast = entry.Verified;
            if (
                fast is { } fastVerified
                && !entry.Removed
                && ReferenceEquals(_state, currentState)
                && !HasStoreTimeReached(fastVerified.ExpiresAt)
                && (!fastVerified.GracefulRelease || RetainsRoute(key))
            )
                return fastVerified.ToFence(key);

            TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>? created = null;
            TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> existing;
            ZLinkMeshNodeDescriptor? descriptor;
            lock (entry)
            {
                if (!IsCurrentEntry(currentState, entry))
                    continue;
                if (UsableVerifiedForInboundSource(key, entry) is { } current)
                    return current.ToFence(key);
                if (entry.InFlight is { } pending)
                {
                    existing = pending;
                    descriptor = null;
                }
                else
                {
                    created = new TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    // Observe shared fault so cancelling every waiter cannot raise
                    // UnobservedTaskException on GC; active waiters still receive it.
                    _ = created.Task.ContinueWith(
                        static task => _ = task.Exception,
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted
                            | TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default
                    );
                    entry.InFlight = created;
                    existing = created;
                    descriptor = entry.Descriptor;
                }
            }

            if (created is not null)
            {
                _ = descriptor is not null
                    ? VerifyLeaseAsync(
                        currentState,
                        key,
                        entry,
                        descriptor,
                        created,
                        allowRereadOnMismatch: true,
                        readDescriptors,
                        readLease
                    )
                    : FindAndVerifyAsync(
                        currentState,
                        key,
                        entry,
                        created,
                        allowRereadOnMismatch: true,
                        readDescriptors,
                        readLease
                    );
            }

            return await existing.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task FindAndVerifyAsync(
        StoreState currentState,
        Key key,
        PeerEntry entry,
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> target,
        bool allowRereadOnMismatch,
        Func<
            string,
            CancellationToken,
            ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>
        > readDescriptors,
        Func<string, CancellationToken, ValueTask<ZLinkOwnerLeaseReadResult>> readLease
    )
    {
        var descRead = new ReadIdentity(currentState.Epoch, Interlocked.Increment(ref _sequence));
        IReadOnlyList<ZLinkMeshNodeDescriptor> descriptors;
        try
        {
            descriptors = await readDescriptors(key.MeshName, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            FinishValidation(currentState, key, entry, target, failure);
            return;
        }

        ZLinkMeshNodeDescriptor? match = null;
        foreach (var candidate in descriptors)
        {
            if (
                candidate.Rid == key.NodeRid
                && candidate.LifecycleGeneration == key.NodeGeneration
                && !string.IsNullOrWhiteSpace(candidate.OwnerId)
                && candidate.LeaseGeneration > 0
            )
            {
                match = candidate;
                break;
            }
        }

        if (match is null)
        {
            FinishValidation(currentState, key, entry, target, failure: null);
            return;
        }

        ZLinkMeshNodeDescriptor? nextDescriptor = null;
        bool current;
        var changed = false;
        lock (entry)
        {
            current = IsCurrentEntry(currentState, entry);
            if (current)
            {
                changed = ApplyDescriptor(currentState, key, entry, descRead.Sequence, match);
                if (UsableVerifiedForInboundSource(key, entry) is null)
                    nextDescriptor = entry.Descriptor;
            }
        }

        if (changed && !NotifyDuringValidation(currentState, key, entry, target))
            return;
        if (!current || nextDescriptor is null)
        {
            FinishValidation(currentState, key, entry, target, failure: null);
            return;
        }

        await VerifyLeaseAsync(
                currentState,
                key,
                entry,
                nextDescriptor,
                target,
                allowRereadOnMismatch,
                readDescriptors,
                readLease
            )
            .ConfigureAwait(false);
    }

    private async Task VerifyLeaseAsync(
        StoreState currentState,
        Key key,
        PeerEntry entry,
        ZLinkMeshNodeDescriptor descriptor,
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> target,
        bool allowRereadOnMismatch,
        Func<
            string,
            CancellationToken,
            ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>>
        > readDescriptors,
        Func<string, CancellationToken, ValueTask<ZLinkOwnerLeaseReadResult>> readLease
    )
    {
        var expectedToken = TokenOf(descriptor);
        var leaseRead = new ReadIdentity(currentState.Epoch, Interlocked.Increment(ref _sequence));
        ZLinkOwnerLeaseReadResult result;
        try
        {
            result = await readLease(descriptor.OwnerId, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            FinishValidation(currentState, key, entry, target, failure);
            return;
        }

        var changed = false;
        var rereadDescriptor = false;
        ZLinkMeshNodeDescriptor? updatedDescriptor = null;
        lock (entry)
        {
            if (IsCurrentEntry(currentState, entry))
            {
                var wasInvalid = IsInvalid(entry);
                _ = ApplyLease(key, entry, leaseRead.Sequence, expectedToken, result);
                changed = wasInvalid != IsInvalid(entry);
                if (UsableVerifiedForInboundSource(key, entry) is null && allowRereadOnMismatch)
                {
                    var descriptorTokenChanged =
                        entry.Descriptor is { } latest && TokenOf(latest) != expectedToken;
                    var leaseTokenMismatch =
                        result is ZLinkOwnerLeaseReadResult.Found found
                        && found.Token != expectedToken;
                    if (descriptorTokenChanged)
                        updatedDescriptor = entry.Descriptor;
                    else if (leaseTokenMismatch)
                        rereadDescriptor = true;
                }
            }
        }

        if (changed && !NotifyDuringValidation(currentState, key, entry, target))
            return;
        if (updatedDescriptor is not null)
        {
            await VerifyLeaseAsync(
                    currentState,
                    key,
                    entry,
                    updatedDescriptor,
                    target,
                    allowRereadOnMismatch: false,
                    readDescriptors,
                    readLease
                )
                .ConfigureAwait(false);
        }
        else if (rereadDescriptor)
        {
            await FindAndVerifyAsync(
                    currentState,
                    key,
                    entry,
                    target,
                    allowRereadOnMismatch: false,
                    readDescriptors,
                    readLease
                )
                .ConfigureAwait(false);
        }
        else
        {
            FinishValidation(currentState, key, entry, target, failure: null);
        }
    }

    private void CompleteIfStillCurrent(
        StoreState expectedState,
        Key key,
        PeerEntry entry,
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> expectedWaiter,
        VerifiedOwner expectedVerified
    )
    {
        ZLinkServiceWireCodec.RequestSourceFence? value = null;
        var shouldComplete = false;
        lock (entry)
        {
            if (
                IsCurrentEntry(expectedState, entry)
                && ReferenceEquals(entry.InFlight, expectedWaiter)
                && entry.Descriptor is { } descriptor
                && TokenOf(descriptor) == expectedVerified.Token
                && UsableVerifiedForInboundSource(key, entry) is { } current
                && current.Token == expectedVerified.Token
            )
            {
                entry.InFlight = null;
                value = current.ToFence(key);
                shouldComplete = true;
            }
        }

        if (shouldComplete)
            expectedWaiter.TrySetResult(value);
    }

    // Validation runs independently of its callers. A closing subscriber must
    // not leave callers waiting on an unfinished validation.
    private bool NotifyDuringValidation(
        StoreState currentState,
        Key key,
        PeerEntry entry,
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> target
    )
    {
        try
        {
            TargetEligibilityChanged?.Invoke();
            return true;
        }
        catch (Exception failure)
        {
            FinishValidation(currentState, key, entry, target, failure);
            return false;
        }
    }

    private void FinishValidation(
        StoreState currentState,
        Key key,
        PeerEntry entry,
        TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?> target,
        Exception? failure
    )
    {
        ZLinkServiceWireCodec.RequestSourceFence? value = null;
        Exception? toFail = null;
        lock (entry)
        {
            if (ReferenceEquals(entry.InFlight, target))
                entry.InFlight = null;
            if (IsCurrentEntry(currentState, entry))
            {
                if (UsableVerifiedForInboundSource(key, entry) is { } current)
                    value = current.ToFence(key);
                else if (failure is not null)
                    toFail = failure;
            }
        }

        if (toFail is not null)
            target.TrySetException(toFail);
        else
            target.TrySetResult(value);
    }

    private bool ApplyDescriptor(
        StoreState currentState,
        Key key,
        PeerEntry entry,
        long sequence,
        ZLinkMeshNodeDescriptor descriptor
    )
    {
        if (!ShouldApply(entry.AppliedDescriptorSequence, sequence))
            return false;
        var previous = entry.Descriptor;
        var tokenChanged = previous is null || TokenOf(previous) != TokenOf(descriptor);
        var canChange = tokenChanged || entry.MissingFromScan;
        var wasInvalid = canChange && IsInvalid(entry);
        entry.AppliedDescriptorSequence = sequence;
        entry.Descriptor = descriptor;
        entry.MissingFromScan = false;
        if (
            previous is null
            || !string.Equals(previous.OwnerId, descriptor.OwnerId, StringComparison.Ordinal)
        )
        {
            lock (currentState.OwnerIndexGate)
            {
                if (previous is not null)
                    UnindexOwnerLocked(currentState, previous.OwnerId, key);
                IndexOwnerLocked(currentState, descriptor.OwnerId, key);
            }
        }
        // Location runtime §4.1: a descriptor owner token change drops the remembered value
        // immediately, even before the new token's lease is verified.
        if (tokenChanged)
        {
            entry.TokenSinceSequence = sequence;
            entry.AppliedLeaseSequence = 0;
            entry.Verified = null;
        }
        return canChange && wasInvalid != IsInvalid(entry);
    }

    private VerifiedOwner? ApplyLease(
        Key key,
        PeerEntry entry,
        long sequence,
        ZLinkLocationOwnerToken expectedToken,
        ZLinkOwnerLeaseReadResult result
    )
    {
        if (
            entry.Descriptor is not { } descriptor
            || TokenOf(descriptor) != expectedToken
            || !ShouldApply(entry.AppliedLeaseSequence, sequence)
            || sequence < entry.TokenSinceSequence
        )
            return null;
        entry.AppliedLeaseSequence = sequence;
        if (
            result is ZLinkOwnerLeaseReadResult.Found found
            && found.Token == expectedToken
            && found.LeaseExpiresAt > found.StoreNow
            && !HasStoreTimeReached(found.LeaseExpiresAt)
        )
        {
            var next = new VerifiedOwner(expectedToken, found.LeaseExpiresAt);
            entry.Verified = next;
            return next;
        }
        if (
            result is ZLinkOwnerLeaseReadResult.Missing missing
            && missing.StoreNow != DateTimeOffset.MinValue
            && entry.Verified is { } existing
            && existing.Token == expectedToken
            && missing.StoreNow < existing.ExpiresAt
            && !HasStoreTimeReached(existing.ExpiresAt)
            && HasRetainedRouteForGracefulRelease(key)
        )
        {
            entry.Verified = existing.GracefulRelease
                ? existing
                : existing with
                {
                    GracefulRelease = true,
                };
            return null;
        }
        entry.Verified = null;
        return null;
    }

    private VerifiedOwner? UsableVerifiedForTarget(PeerEntry entry)
    {
        var current = entry.Verified;
        if (current is null)
            return null;
        if (HasStoreTimeReached(current.ExpiresAt))
        {
            entry.Verified = null;
            return null;
        }
        return current.GracefulRelease ? null : current;
    }

    private VerifiedOwner? UsableVerifiedForInboundSource(Key key, PeerEntry entry)
    {
        var current = entry.Verified;
        if (current is null)
            return null;
        if (HasStoreTimeReached(current.ExpiresAt))
        {
            entry.Verified = null;
            return null;
        }
        if (current.GracefulRelease && !RetainsRoute(key))
        {
            entry.Verified = null;
            return null;
        }
        return current;
    }

    private bool RetainsRoute(Key key) =>
        !_routeRetentionByMesh.TryGetValue(key.MeshName, out var retains)
        || retains(key.NodeRid, key.NodeGeneration);

    private bool HasRetainedRouteForGracefulRelease(Key key) =>
        _routeRetentionByMesh.TryGetValue(key.MeshName, out var retains)
        && retains(key.NodeRid, key.NodeGeneration);

    private bool HasStoreTimeReached(DateTimeOffset storeTime) =>
        _hasStoreTimeReached?.Invoke(storeTime) == true;

    private bool IsCurrentEntry(StoreState expectedState, PeerEntry entry) =>
        ReferenceEquals(_state, expectedState) && !entry.Removed;

    private static bool ShouldApply(long appliedSequence, long candidateSequence) =>
        candidateSequence > appliedSequence;

    private static ZLinkLocationOwnerToken TokenOf(ZLinkMeshNodeDescriptor descriptor) =>
        new(descriptor.OwnerId, descriptor.LeaseGeneration);

    private static void IndexOwnerLocked(StoreState currentState, string ownerId, Key key)
    {
        if (!currentState.PeersByOwner.TryGetValue(ownerId, out var keys))
        {
            keys = [];
            currentState.PeersByOwner[ownerId] = keys;
        }
        keys.Add(key);
    }

    private static void UnindexOwnerLocked(StoreState currentState, string ownerId, Key key)
    {
        if (
            currentState.PeersByOwner.TryGetValue(ownerId, out var keys)
            && keys.Remove(key)
            && keys.Count == 0
        )
            currentState.PeersByOwner.TryRemove(ownerId, out _);
    }
}
