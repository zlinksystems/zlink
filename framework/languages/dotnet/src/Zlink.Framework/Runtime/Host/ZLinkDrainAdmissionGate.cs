using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal enum ZLinkDrainOwner
{
    None = 0,
    Relocation = 1,
    Shutdown = 2,
    RelocationRollback = 3,
    Relocated = 4,
}

internal readonly record struct ZLinkActorAdmissionSnapshot(long Epoch, int ActiveCount);

internal readonly record struct ZLinkRelocationRollbackLeaseAcquisition(
    bool Acquired,
    ZLinkRelocationRollbackLease? Lease
);

internal readonly record struct ZLinkActorAdmissionResult(
    bool Accepted,
    ZLinkDrainAdmissionGate.ActorAdmissionLease Lease,
    ZLinkDrainOwner RejectedBy = ZLinkDrainOwner.None
);

internal sealed class ZLinkRelocationRollbackLease : IDisposable
{
    private readonly CancellationTokenSource _cancellation = new();
    private int _valid = 1;

    internal CancellationToken CancellationToken => _cancellation.Token;

    internal bool IsCurrent => Volatile.Read(ref _valid) != 0;

    internal void Invalidate()
    {
        if (Interlocked.Exchange(ref _valid, 0) != 0)
        {
            try
            {
                _cancellation.Cancel();
            }
            catch
            {
                //  Ownership is already invalidated. A cancellation callback
                // failure must not re-enter the admission transition.
            }
        }
    }

    public void Dispose() => Invalidate();
}

internal sealed class ZLinkDrainAdmissionGate
{
    private const int SealedBit = 8;
    private readonly ZLinkStateLane _lane = new();
    private int _acceptedActorAdmissions;
    private long _actorAdmissionEpoch;
    private TaskCompletionSource? _actorAdmissionsDrained;
    private int _draining;
    private CancellationTokenSource _shutdownRequested = new();
    private CancellationTokenSource _shutdownStarted = new();
    private CancellationTokenSource _outboundDraining = new();

    // Owner and seal share one atomic publication; readers never combine different turns.
    private int _admissionState;

    // Every admission-state writer runs in a turn of _lane (including Seal, reset
    // and ClaimShutdown). No writer can intervene between this read and exchange;
    // concurrent readers use the single atomic publication without entering the lane.
    private ZLinkDrainOwner Owner
    {
        get => (ZLinkDrainOwner)(Volatile.Read(ref _admissionState) & ~SealedBit);
        set =>
            Interlocked.Exchange(
                ref _admissionState,
                (Volatile.Read(ref _admissionState) & SealedBit) | (int)value
            );
    }
    private ZLinkRelocationRollbackLease? _rollbackLease;

    public bool IsDraining => RunState(() => _draining != 0);

    internal ZLinkDrainOwner DrainOwner => RunState(() => Owner);

    internal CancellationToken ShutdownToken => RunState(() => _shutdownRequested.Token);

    internal event Action? ShutdownDraining;

    public bool BeginDrain() => BeginDrain(ZLinkDrainOwner.Relocation);

    internal bool BeginDrain(ZLinkDrainOwner owner)
    {
        if (owner == ZLinkDrainOwner.None)
            throw new ArgumentOutOfRangeException(nameof(owner));
        var result = RunState(() =>
        {
            if (_draining != 0)
            {
                if (
                    owner == ZLinkDrainOwner.Shutdown
                    && (
                        Owner
                        is ZLinkDrainOwner.Relocation
                            or ZLinkDrainOwner.RelocationRollback
                            or ZLinkDrainOwner.Relocated
                    )
                )
                {
                    var rollbackLease = _rollbackLease;
                    _rollbackLease = null;
                    Owner = ZLinkDrainOwner.Shutdown;
                    return (
                        Started: true,
                        RollbackLease: rollbackLease,
                        CancelShutdown: _shutdownRequested
                    );
                }
                else
                    return (
                        Started: false,
                        RollbackLease: (ZLinkRelocationRollbackLease?)null,
                        CancelShutdown: (CancellationTokenSource?)null
                    );
            }
            else
            {
                _draining = 1;
                Owner = owner;
                return (
                    Started: true,
                    RollbackLease: (ZLinkRelocationRollbackLease?)null,
                    CancelShutdown: owner == ZLinkDrainOwner.Shutdown ? _shutdownRequested : null
                );
            }
        });
        result.RollbackLease?.Invalidate();
        CancelShutdown(result.CancelShutdown);
        if (result.Started && owner == ZLinkDrainOwner.Shutdown)
            ShutdownDraining?.Invoke();
        return result.Started;
    }

    internal void ClaimShutdown() => ClaimTerminal(ZLinkDrainOwner.Shutdown);

    internal void ClaimRelocated() => ClaimTerminal(ZLinkDrainOwner.Relocated);

    private void ClaimTerminal(ZLinkDrainOwner owner)
    {
        var result = RunState(() =>
        {
            _draining = 1;
            var current = _rollbackLease;
            _rollbackLease = null;
            // Shutdown may already own the gate when relocation finishes.
            var terminalOwner =
                Owner == ZLinkDrainOwner.Shutdown ? ZLinkDrainOwner.Shutdown : owner;
            Interlocked.Exchange(ref _admissionState, (int)terminalOwner | SealedBit);
            return (
                RollbackLease: current,
                CancelShutdown: terminalOwner == ZLinkDrainOwner.Shutdown
                    ? _shutdownRequested
                    : null,
                ShutdownStarted: terminalOwner == ZLinkDrainOwner.Shutdown
                    ? Volatile.Read(ref _shutdownStarted)
                    : null
            );
        });
        result.RollbackLease?.Invalidate();
        CancelShutdown(result.CancelShutdown);
        CancelShutdown(result.ShutdownStarted);
    }

    private static void CancelShutdown(CancellationTokenSource? shutdown)
    {
        if (shutdown is null)
            return;
        try
        {
            shutdown.Cancel();
        }
        catch
        {
            // Shutdown state is already published; cancellation callbacks must not interrupt it.
        }
    }

    internal CancellationToken ShutdownStartedToken => Volatile.Read(ref _shutdownStarted).Token;

    internal CancellationToken OutboundDrainingToken => Volatile.Read(ref _outboundDraining).Token;

    internal void SignalOutboundDraining()
    {
        try
        {
            Volatile.Read(ref _outboundDraining).Cancel();
        }
        catch (AggregateException)
        {
            // Outbound admission is already draining; observer failures do not change it.
        }
    }

    internal void ResetOutboundDrainingSignal()
    {
        while (true)
        {
            var current = Volatile.Read(ref _outboundDraining);
            if (!current.IsCancellationRequested)
                return;
            var replacement = new CancellationTokenSource();
            if (
                ReferenceEquals(
                    Interlocked.CompareExchange(ref _outboundDraining, replacement, current),
                    current
                )
            )
            {
                current.Dispose();
                return;
            }
            replacement.Dispose();
        }
    }

    public bool IsSealed => (Volatile.Read(ref _admissionState) & SealedBit) != 0;

    internal bool IsSealedOrShuttingDown
    {
        get
        {
            var state = Volatile.Read(ref _admissionState);
            return (state & SealedBit) != 0
                || (ZLinkDrainOwner)(state & ~SealedBit) == ZLinkDrainOwner.Shutdown;
        }
    }

    //  Shutdown requested (draining or sealed). Unlike IsSealedOrShuttingDown,
    //  a relocation fence alone is not a shutdown.
    internal bool IsShuttingDown =>
        (ZLinkDrainOwner)(Volatile.Read(ref _admissionState) & ~SealedBit)
        == ZLinkDrainOwner.Shutdown;

    //  Spec 30 §14 step 1: the mesh node follows the host's *shutdown* seal
    //  (no new peer admission). A relocation fence also seals application
    //  admission but is not a shutdown, so the owner decides.
    internal bool IsSealedForShutdown =>
        Volatile.Read(ref _admissionState) == ((int)ZLinkDrainOwner.Shutdown | SealedBit);

    internal bool IsTerminallySealed
    {
        get
        {
            var state = Volatile.Read(ref _admissionState);
            return state == ((int)ZLinkDrainOwner.Shutdown | SealedBit)
                || state == ((int)ZLinkDrainOwner.Relocated | SealedBit);
        }
    }

    internal bool TryRunIfNotTerminallySealed(Func<bool> canRun, Action action)
    {
        ArgumentNullException.ThrowIfNull(canRun);
        ArgumentNullException.ThrowIfNull(action);
        return RunState(() =>
        {
            if (IsTerminallySealed || !canRun())
                return false;
            action();
            return true;
        });
    }

    public void Seal() => RunState(() => Interlocked.Or(ref _admissionState, SealedBit));

    internal bool TrySealRelocationFence() =>
        RunState(() =>
        {
            if (_draining == 0 || Owner != ZLinkDrainOwner.Relocation)
                return false;
            Interlocked.Or(ref _admissionState, SealedBit);
            return true;
        });

    public void Reset()
    {
        RunState(() =>
        {
            if (_acceptedActorAdmissions != 0)
                throw new InvalidOperationException(
                    "The drain admission gate cannot reset while actor admissions are active."
                );
            _actorAdmissionsDrained = null;
            Interlocked.Exchange(ref _admissionState, 0);
            _draining = 0;
            _rollbackLease = null;
            if (_shutdownRequested.IsCancellationRequested)
                _shutdownRequested = new CancellationTokenSource();
            Volatile.Write(ref _shutdownStarted, new CancellationTokenSource());
        });
    }

    internal bool TryBeginRelocationAdmission(out ZLinkDrainOwner existingOwner)
    {
        var result = RunState(() =>
        {
            if (_draining != 0)
                return (Started: false, ExistingOwner: Owner);
            _draining = 1;
            Owner = ZLinkDrainOwner.Relocation;
            return (Started: true, ExistingOwner: ZLinkDrainOwner.None);
        });
        existingOwner = result.ExistingOwner;
        return result.Started;
    }

    internal bool TryCommitRelocationAdmission(Func<ZLinkActorAdmissionSnapshot, bool> commit)
    {
        ArgumentNullException.ThrowIfNull(commit);
        var prepared = RunState(() =>
        {
            if (_draining == 0 || Owner != ZLinkDrainOwner.Relocation)
                return (Ready: false, Snapshot: default(ZLinkActorAdmissionSnapshot));
            return (
                Ready: true,
                Snapshot: new ZLinkActorAdmissionSnapshot(
                    _actorAdmissionEpoch,
                    _acceptedActorAdmissions
                )
            );
        });
        return prepared.Ready && commit(prepared.Snapshot);
    }

    internal bool TryReopenRelocationAdmission() =>
        RunState(() =>
        {
            if (Owner != ZLinkDrainOwner.Relocation)
                return false;
            if (_acceptedActorAdmissions == 0)
                _actorAdmissionsDrained = null;
            Interlocked.Exchange(ref _admissionState, 0);
            _draining = 0;
            return true;
        });

    internal bool TryReopenRelocationFence(Func<bool> reopen)
    {
        ArgumentNullException.ThrowIfNull(reopen);
        if (!RunState(() => Owner == ZLinkDrainOwner.Relocation && _acceptedActorAdmissions == 0))
            return false;
        if (!reopen())
            return false;
        return RunState(() =>
        {
            if (Owner != ZLinkDrainOwner.Relocation || _acceptedActorAdmissions != 0)
                return false;

            _actorAdmissionsDrained = null;
            Interlocked.Exchange(ref _admissionState, 0);
            _draining = 0;
            return true;
        });
    }

    internal ZLinkRelocationRollbackLeaseAcquisition TryAcquireRelocationRollbackLease(
        Func<bool> acquire
    )
    {
        ArgumentNullException.ThrowIfNull(acquire);
        if (!RunState(() => Owner == ZLinkDrainOwner.Relocation && _acceptedActorAdmissions == 0))
            return new ZLinkRelocationRollbackLeaseAcquisition(false, null);
        if (!acquire())
            return new ZLinkRelocationRollbackLeaseAcquisition(false, null);
        return RunState(() =>
        {
            if (Owner != ZLinkDrainOwner.Relocation || _acceptedActorAdmissions != 0)
                return new ZLinkRelocationRollbackLeaseAcquisition(false, null);

            var lease = new ZLinkRelocationRollbackLease();
            _rollbackLease = lease;
            Owner = ZLinkDrainOwner.RelocationRollback;
            return new ZLinkRelocationRollbackLeaseAcquisition(true, lease);
        });
    }

    internal bool TryAcquireRelocationRollbackLease(
        Func<bool> acquire,
        out ZLinkRelocationRollbackLease? lease
    )
    {
        var result = TryAcquireRelocationRollbackLease(acquire);
        lease = result.Lease;
        return result.Acquired;
    }

    internal bool TryCompleteRelocationRollbackLease(
        ZLinkRelocationRollbackLease lease,
        Func<bool> complete
    )
    {
        ArgumentNullException.ThrowIfNull(lease);
        ArgumentNullException.ThrowIfNull(complete);
        if (
            !RunState(() =>
                Owner == ZLinkDrainOwner.RelocationRollback
                && ReferenceEquals(_rollbackLease, lease)
                && lease.IsCurrent
                && _acceptedActorAdmissions == 0
            )
        )
            return false;
        if (!complete())
            return false;
        var completed = RunState(() =>
        {
            if (
                Owner != ZLinkDrainOwner.RelocationRollback
                || !ReferenceEquals(_rollbackLease, lease)
                || !lease.IsCurrent
                || _acceptedActorAdmissions != 0
            )
                return false;

            _rollbackLease = null;
            _actorAdmissionsDrained = null;
            Interlocked.Exchange(ref _admissionState, 0);
            _draining = 0;
            return true;
        });
        if (completed)
            lease.Dispose();
        return completed;
    }

    internal ZLinkActorAdmissionResult TryEnterActorAdmission()
    {
        return RunState(() =>
        {
            if (_draining != 0)
                return new ZLinkActorAdmissionResult(false, new ActorAdmissionLease(null), Owner);
            _acceptedActorAdmissions++;
            _actorAdmissionEpoch++;
            return new ZLinkActorAdmissionResult(true, new ActorAdmissionLease(this));
        });
    }

    public bool TryEnterActorAdmission(out ActorAdmissionLease lease)
    {
        var result = TryEnterActorAdmission();
        lease = result.Lease;
        return result.Accepted;
    }

    internal bool TryEnterActorAdmission(
        out ActorAdmissionLease lease,
        out ZLinkDrainOwner rejectedBy
    )
    {
        var result = TryEnterActorAdmission();
        lease = result.Lease;
        rejectedBy = result.RejectedBy;
        return result.Accepted;
    }

    internal ActorAdmissionLease EnterSpotAdmission()
    {
        var result = TryEnterActorAdmission();
        if (result.Accepted)
            return result.Lease;
        throw CreateRejectionException(result.RejectedBy, "SPOT");
    }

    internal ActorAdmissionLease EnterActorAdmission()
    {
        var result = TryEnterActorAdmission();
        if (result.Accepted)
            return result.Lease;
        throw CreateRejectionException(result.RejectedBy, "actor");
    }

    internal ZLinkActorAdmissionSnapshot SnapshotActorAdmissions() =>
        RunState(SnapshotActorAdmissionsOnLane);

    public Task WaitForAcceptedActorAdmissionsAsync(CancellationToken cancellationToken) =>
        RunState(() =>
        {
            if (_acceptedActorAdmissions == 0)
                return Task.CompletedTask;
            var pending = (
                _actorAdmissionsDrained ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                )
            ).Task;
            return pending.WaitAsync(cancellationToken);
        });

    public void RequireSpotAdmission()
    {
        var (draining, owner) = RunState(() => (_draining != 0, Owner));
        if (draining)
            throw CreateRejectionException(owner, "SPOT");
    }

    public void RequireActorAdmission()
    {
        var (draining, owner) = RunState(() => (_draining != 0, Owner));
        if (draining)
            throw CreateRejectionException(owner, "actor");
    }

    internal static ZLinkFrameworkException CreateRejectionException(
        ZLinkDrainOwner owner,
        string objectKind
    )
    {
        var kind = owner
            is ZLinkDrainOwner.Relocation
                or ZLinkDrainOwner.RelocationRollback
                or ZLinkDrainOwner.Relocated
            ? ZLinkFrameworkErrorKind.Unavailable
            : ZLinkFrameworkErrorKind.ShuttingDown;
        var message =
            kind == ZLinkFrameworkErrorKind.Unavailable
                ? $"The framework runtime is relocating and does not accept new {objectKind} assignments."
                : $"The framework runtime is draining and does not accept new {objectKind} assignments.";
        var advice =
            kind == ZLinkFrameworkErrorKind.Unavailable
                ? ZLinkRetryAdvice.RetryAfterBackoff
                : ZLinkRetryAdvice.DoNotRetry;
        return new ZLinkFrameworkException(kind, message, advice);
    }

    private void ExitActorAdmission()
    {
        var drained = RunState(() =>
        {
            if (--_acceptedActorAdmissions < 0)
                throw new InvalidOperationException("Actor admission lease count became negative.");
            _actorAdmissionEpoch++;
            if (_acceptedActorAdmissions == 0)
            {
                var current = _actorAdmissionsDrained;
                _actorAdmissionsDrained = null;
                return current;
            }
            return null;
        });
        drained?.TrySetResult();
    }

    private ZLinkActorAdmissionSnapshot SnapshotActorAdmissionsOnLane() =>
        new(_actorAdmissionEpoch, _acceptedActorAdmissions);

    private T RunState<T>(Func<T> operation) => AwaitStateLane(_lane.RunAsync(operation));

    private void RunState(Action operation) => AwaitStateLane(_lane.RunAsync(operation));

    public sealed class ActorAdmissionLease : IDisposable
    {
        private readonly SharedAdmission _shared;
        private int _disposed;

        internal ActorAdmissionLease(ZLinkDrainAdmissionGate? owner) =>
            _shared = new SharedAdmission(owner);

        private ActorAdmissionLease(SharedAdmission shared) => _shared = shared;

        internal ActorAdmissionLease Retain()
        {
            if (Volatile.Read(ref _disposed) != 0)
                throw new ObjectDisposedException(nameof(ActorAdmissionLease));
            _shared.Retain();
            return new ActorAdmissionLease(_shared);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
                _shared.Release();
        }

        private sealed class SharedAdmission(ZLinkDrainAdmissionGate? owner)
        {
            private readonly object _gate = new();
            private ZLinkDrainAdmissionGate? _owner = owner;
            private int _references = 1;

            internal void Retain()
            {
                lock (_gate)
                {
                    if (_owner is null || _references == 0)
                        throw new ObjectDisposedException(nameof(ActorAdmissionLease));
                    _references++;
                }
            }

            internal void Release()
            {
                ZLinkDrainAdmissionGate? releaseOwner = null;
                lock (_gate)
                {
                    if (_references == 0)
                        return;
                    _references--;
                    if (_references == 0)
                    {
                        releaseOwner = _owner;
                        _owner = null;
                    }
                }
                releaseOwner?.ExitActorAdmission();
            }
        }
    }
}
