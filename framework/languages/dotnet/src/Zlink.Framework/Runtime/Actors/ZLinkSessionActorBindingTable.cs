using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed record ZLinkSessionBindingEntry(
    ZLinkSessionContext Context,
    string BindingToken,
    ZLinkSessionActor ActorRef,
    ulong BindingGeneration,
    ZLinkSessionBindingRoute Route,
    ulong SessionOwnerNodeGeneration,
    ulong AcceptedHighWater,
    RoutingId SessionOwnerNodeRid = default,
    string SessionOwnerId = "",
    ulong SessionOwnerLeaseGeneration = 0,
    string? RelocationHandoffId = null,
    string? CompletedRelocationHandoffId = null,
    int ActiveFrames = 0,
    TaskCompletionSource? DrainSignal = null,
    TaskCompletionSource? RouteAvailableSignal = null,
    ZLinkServiceWireCodec.SessionRelocationSealRecord? CanonicalRelocationSeal = null,
    ZLinkServiceWireCodec.SessionRelocationRouteRecord? AppliedCanonicalRelocationRoute = null
)
{
    internal ZLinkStateLane EgressLane { get; } = new();
    internal required ushort WireBindingGeneration { get; init; }
    internal bool ClosingAfterSealTimeout { get; init; }

    internal ulong ObjectGeneration => Route.Ref.ObjectGeneration;
    internal ulong AuthorityOwnerGeneration => Route.AuthorityOwnerGeneration;
    internal string MeshName => Route.MeshName.Value;
    internal ulong TargetNodeGeneration => Route.TargetNodeGeneration;
    internal ulong OwnerLeaseGeneration => Route.OwnerLeaseGeneration;
}

internal readonly record struct ZLinkSessionBindingRoute
{
    private ZLinkSessionBindingRoute(
        ActorRef actor,
        ZLinkMeshName meshName,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        Ref = actor;
        MeshName = meshName;
        TargetNodeGeneration = targetNodeGeneration;
        AuthorityOwnerGeneration = authorityOwnerGeneration;
        OwnerLeaseGeneration = ownerLeaseGeneration;
    }

    internal ActorRef Ref { get; }
    internal ZLinkMeshName MeshName { get; }
    internal ulong TargetNodeGeneration { get; }
    internal ulong AuthorityOwnerGeneration { get; }
    internal ulong OwnerLeaseGeneration { get; }

    internal static ZLinkSessionBindingRoute Create(
        ActorRef actor,
        string meshName,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        if (
            !TryCreate(
                actor,
                meshName,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                out var route
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' binding requires an exact Mesh, node lifecycle, and owner lease."
            );
        return route;
    }

    internal static bool TryCreate(
        ActorRef actor,
        string meshName,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        out ZLinkSessionBindingRoute route
    ) =>
        TryCreateCore(
            actor,
            meshName,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            requireOwnerLease: true,
            out route
        );

    internal static bool TryCreateRelocated(
        ActorRef actor,
        string meshName,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        out ZLinkSessionBindingRoute route
    ) =>
        TryCreateCore(
            actor,
            meshName,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            requireOwnerLease: false,
            out route
        );

    private static bool TryCreateCore(
        ActorRef actor,
        string meshName,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        bool requireOwnerLease,
        out ZLinkSessionBindingRoute route
    )
    {
        if (
            string.IsNullOrWhiteSpace(actor.ActorId)
            || actor.ObjectGeneration == 0
            || actor.NodeRid.IsEmpty
            || string.IsNullOrWhiteSpace(meshName)
            || targetNodeGeneration == 0
            || authorityOwnerGeneration == 0
            || requireOwnerLease && ownerLeaseGeneration == 0
        )
        {
            route = default;
            return false;
        }
        var runtimeMeshName = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        if (!string.Equals(actor.MeshName, runtimeMeshName.Value, StringComparison.Ordinal))
        {
            route = default;
            return false;
        }
        route = new ZLinkSessionBindingRoute(
            actor,
            runtimeMeshName,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        return true;
    }

    internal bool MatchesFence(
        string actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkMeshName meshName,
        ulong targetNodeGeneration,
        ulong ownerLeaseGeneration
    ) =>
        string.Equals(Ref.ActorId, actorId, StringComparison.Ordinal)
        && Ref.ObjectGeneration == objectGeneration
        && AuthorityOwnerGeneration == authorityOwnerGeneration
        && MeshName == meshName
        && TargetNodeGeneration == targetNodeGeneration
        && OwnerLeaseGeneration == ownerLeaseGeneration;
}

internal readonly record struct ZLinkSessionRouteSeal(
    string ActorId,
    string BindingToken,
    ulong BindingGeneration,
    ulong ObjectGeneration,
    ulong AuthorityOwnerGeneration,
    string MeshName,
    ulong TargetNodeGeneration,
    ulong OwnerLeaseGeneration,
    ulong SessionOwnerNodeGeneration,
    string HandoffId
);

internal readonly record struct ZLinkSessionRouteSealResult(
    bool Acknowledged,
    ulong AcceptedHighWater
);

internal readonly record struct ZLinkSessionFrameAcceptance(bool Accepted, ulong AcceptedHighWater);

internal readonly record struct ZLinkSessionOneWayAcceptance(
    bool Accepted,
    bool Held,
    ulong AcceptedHighWater
);

internal sealed record ZLinkHeldSessionRelay(
    ulong Sequence,
    Func<ulong, ValueTask> Deliver,
    Action<ZLinkMessageFlowReason> Drop,
    Action<Exception> Error
);

internal readonly record struct ZLinkSessionRouteCommit(
    string ActorId,
    string BindingToken,
    ulong BindingGeneration,
    ulong ObjectGeneration,
    ulong PreviousAuthorityOwnerGeneration,
    ulong TargetAuthorityOwnerGeneration,
    string PreviousMeshName,
    string TargetMeshName,
    ulong PreviousTargetNodeGeneration,
    ulong TargetNodeGeneration,
    ulong PreviousOwnerLeaseGeneration,
    ulong TargetOwnerLeaseGeneration,
    ulong SessionOwnerNodeGeneration,
    ulong AcceptedHighWater,
    string HandoffId,
    ActorRef TargetActor
);

internal readonly record struct ZLinkSessionRouteCommitResult(
    bool Acknowledged,
    ulong AcceptedHighWater
);

internal readonly record struct ZLinkSessionBindingKey(ZLinkActorId ActorId, string BindingToken)
{
    internal static ZLinkSessionBindingKey FromBoundary(string actorId, string bindingToken) =>
        new(ZLinkActorId.FromBoundary(actorId, nameof(actorId)), bindingToken);
}

internal readonly record struct ZLinkSessionOutboundTenure(
    string ActorId,
    ulong ObjectGeneration,
    ulong BindingGeneration,
    ulong SessionOwnerNodeGeneration,
    RoutingId? SessionRid
);

internal readonly record struct ZLinkSessionPushIdentity(
    string ActorId,
    ulong ObjectGeneration,
    ulong ExpectedBindingGeneration
);

internal enum ZLinkSessionOutboundAdmissionKind
{
    Immediate,
    NoBinding,
    WrongSession,
}

internal enum ZLinkSessionOutboundDelivery
{
    Delivered,
    Backpressured,
}

// SessionRid is the session of the entry the push matched, so it is only set when the
// binding identity matched (spec 06-observability/03-message-flow-tracing.en.md:198:
// the session the push went to); a push that matched nothing has none. Failure is set
// only for a push that asked for failures as data (record 36), never for a local push.
internal readonly record struct ZLinkSessionOutboundAdmission(
    ZLinkSessionOutboundAdmissionKind Kind,
    ZLinkSessionOutboundDelivery? Delivery = null,
    RoutingId? SessionRid = null,
    Exception? Failure = null
);

internal static class ZLinkSessionOutboundSubmission
{
    internal static async ValueTask<ZLinkSessionOutboundDelivery> SubmitAsync(
        ZLinkSessionContext context,
        byte[] frame,
        byte? unreliableChannel,
        ushort bindingGeneration
    ) =>
        await context
            .SubmitOutboundAsync(Message.From(frame), unreliableChannel, bindingGeneration)
            .ConfigureAwait(false)
            ? ZLinkSessionOutboundDelivery.Delivered
            : ZLinkSessionOutboundDelivery.Backpressured;
}

internal readonly record struct ZLinkSessionBindingTombstone(
    RoutingId SessionRid,
    ulong BindingGeneration,
    ulong SessionOwnerNodeGeneration,
    ZLinkSessionBindingRoute ActorRoute,
    TimeSpan ExpiresAt
);

internal sealed class ZLinkSessionActorBindingTable
{
    // docs#92 fixes the wire binding generation at 1 because slots are never reused within a session.
    internal const ushort FixedWireBindingGeneration = 1;

    private static readonly (EventId Id, string Message) LateSessionRouteUpdate = (
        new EventId(28002, "late_session_route_update"),
        "late_session_route_update actor={ActorId} relocation={RelocationId}"
    );
    private static readonly (EventId Id, string Message) LateSessionRelocationSeal = (
        new EventId(28003, "late_session_relocation_seal"),
        "late_session_relocation_seal actor={ActorId} relocation={RelocationId}"
    );
    internal readonly ZLinkStateLane _lane = new();

    // Each binding record lives once: current, or retained for exact retirement cleanup.
    private sealed class ActorBindings
    {
        internal ZLinkSessionBindingEntry? Current;
        internal readonly List<ZLinkSessionBindingEntry> Retired = [];
        internal IEnumerable<ZLinkSessionBindingEntry> Entries =>
            Current is { } current ? Retired.Append(current) : Retired;
    }

    private readonly Dictionary<ZLinkActorId, ActorBindings> _entries = new();
    private IEnumerable<ZLinkSessionBindingEntry> Entries =>
        _entries.Values.SelectMany(static bindings => bindings.Entries);

    private readonly Dictionary<ZLinkSessionBindingKey, ZLinkSessionBindingTombstone> _tombstones =
        new();
    private readonly Dictionary<ZLinkSessionBindingKey, Queue<ZLinkHeldSessionRelay>> _heldRelays =
        new();
    private readonly Dictionary<
        ZLinkSessionBindingKey,
        CanonicalSealTimeoutState
    > _canonicalSealTimeouts = new();
    private readonly Dictionary<CanonicalSealResultKey, CanonicalSealResult> _canonicalSealResults =
        new();

    private readonly record struct CanonicalSealResultKey(
        ZLinkServiceWireCodec.RelocationWireId RelocationId,
        string ActorId
    );

    private sealed record CanonicalSealResult(
        ZLinkServiceWireCodec.SessionRelocationSealRecord Request,
        Pb.SessionSealResult Result,
        TimeSpan? ExpiresAt = null,
        bool Closed = false
    )
    {
        internal ZLinkServiceWireCodec.SessionRelocationSealedRecord Reply =>
            new(Request.RelocationId, Request.Coordinator, Request.Actor, Request.Session, Result);
    }

    private readonly TimeSpan _tombstoneRetention;
    private readonly TimeSpan _canonicalRelocationSealTimeout;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxTombstones;
    private readonly ILogger? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;

    private sealed class CanonicalSealTimeoutState(
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    )
    {
        internal ZLinkServiceWireCodec.SessionRelocationSealRecord Seal { get; } = seal;
        internal CancellationTokenSource Cancellation { get; } = new();
        internal Task? Operation { get; set; }
    }

    private readonly record struct CanonicalRelocationKey(
        ZLinkServiceWireCodec.RelocationWireId RelocationId,
        ZLinkServiceWireCodec.SessionActorIdentityRecord Actor,
        ZLinkServiceWireCodec.SessionOwnerFenceRecord Session
    )
    {
        internal static CanonicalRelocationKey From(
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route
        ) => new(route.RelocationId, route.Actor, route.Session);
    }

    public ZLinkSessionActorBindingTable(
        TimeSpan tombstoneRetention,
        TimeSpan canonicalRelocationSealTimeout,
        TimeProvider? timeProvider = null,
        int maxTombstones = 4_096,
        ILogger? logger = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null
    )
    {
        _tombstoneRetention =
            tombstoneRetention > TimeSpan.Zero ? tombstoneRetention : TimeSpan.FromSeconds(30);
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxTombstones = maxTombstones > 0 ? maxTombstones : 4_096;
        _logger = logger;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _canonicalRelocationSealTimeout = canonicalRelocationSealTimeout;
        if (
            _canonicalRelocationSealTimeout <= TimeSpan.Zero
            || _canonicalRelocationSealTimeout == Timeout.InfiniteTimeSpan
            || _canonicalRelocationSealTimeout.Ticks % TimeSpan.TicksPerMillisecond != 0
        )
            throw new ArgumentOutOfRangeException(
                nameof(canonicalRelocationSealTimeout),
                "Session relocation seal timeout must be a positive duration "
                    + "representable as exact whole milliseconds."
            );
    }

    private void ArmCanonicalSealTimeout(
        ZLinkSessionBindingKey key,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    )
    {
        if (_canonicalSealTimeouts.ContainsKey(key))
            return;
        var timeout = new CanonicalSealTimeoutState(seal);
        _canonicalSealTimeouts.Add(key, timeout);
        using (ExecutionContext.SuppressFlow())
            timeout.Operation = RunCanonicalSealTimeoutAsync(key, timeout);
    }

    private void CancelCanonicalSealTimeout(ZLinkSessionBindingKey key)
    {
        if (!_canonicalSealTimeouts.Remove(key, out var timeout))
            return;
        timeout.Cancellation.Cancel();
    }

    private static CanonicalSealResultKey SealResultKey(
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    ) => new(seal.RelocationId, seal.Actor.Actor.ActorId);

    private void RemoveCanonicalSealResult(ZLinkSessionBindingEntry entry)
    {
        if (entry.CanonicalRelocationSeal is { } seal)
            _canonicalSealResults.Remove(SealResultKey(seal));
        if (entry.AppliedCanonicalRelocationRoute is { } route)
            _canonicalSealResults.Remove(new(route.RelocationId, route.Actor.ActorId));
    }

    private void LogLateSessionControl(
        (EventId Id, string Message) diagnostic,
        string actorId,
        ZLinkServiceWireCodec.RelocationWireId relocationId
    )
    {
        if (_logger is not null)
            _telemetrySubmission.LogDiagnostic(
                _logger,
                LogLevel.Warning,
                diagnostic.Id,
                null,
                diagnostic.Message,
                actorId,
                relocationId.ToString()
            );
    }

    private async Task RunCanonicalSealTimeoutAsync(
        ZLinkSessionBindingKey key,
        CanonicalSealTimeoutState timeout
    )
    {
        try
        {
            await Task.Delay(
                    _canonicalRelocationSealTimeout,
                    _timeProvider,
                    timeout.Cancellation.Token
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout.Cancellation.IsCancellationRequested)
        {
            timeout.Cancellation.Dispose();
            return;
        }

        List<ZLinkSessionBindingEntry> timedOut = [];
        var ownsTimeout = false;
        await _lane
            .RunAsync(() =>
            {
                ownsTimeout =
                    _canonicalSealTimeouts.TryGetValue(key, out var current)
                    && ReferenceEquals(current, timeout);
                if (ownsTimeout)
                {
                    _canonicalSealTimeouts.Remove(key);
                    if (
                        TryGetEntry(key, out var entry)
                        && entry.CanonicalRelocationSeal == timeout.Seal
                    )
                    {
                        entry.Context.TokenLifecycle.MarkClosing();
                        var sessionEntries = Entries
                            .Where(candidate => ReferenceEquals(candidate.Context, entry.Context))
                            .ToArray();
                        foreach (var sessionEntry in sessionEntries)
                        {
                            var sessionKey = ZLinkSessionBindingKey.FromBoundary(
                                sessionEntry.ActorRef.ActorId,
                                sessionEntry.BindingToken
                            );
                            CancelCanonicalSealTimeout(sessionKey);
                            // Keep the exact route for physical disconnect, but fence late controls.
                            StoreEntry(
                                sessionKey,
                                sessionEntry with
                                {
                                    ClosingAfterSealTimeout = true,
                                }
                            );
                            DropHeldRelays(sessionKey, ZLinkMessageFlowReason.TargetClosed);
                            timedOut.Add(sessionEntry);
                        }
                    }
                }
            })
            .ConfigureAwait(false);

        timeout.Cancellation.Dispose();
        if (!ownsTimeout || timedOut.Count == 0)
            return;
        foreach (var entry in timedOut)
        {
            entry.DrainSignal?.TrySetResult();
            entry.RouteAvailableSignal?.TrySetResult();
        }
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"session_relocation_seal_timeout actor={key.ActorId.Value} relocation={timeout.Seal.RelocationId}"
        );
        try
        {
            await timedOut[0].Context.CloseAsync().ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            timedOut[0]
                .Context.Runtime.ErrorSink.ReportRuntimeTaskException(
                    $"session-relocation-seal-timeout:" + timedOut[0].Context.SessionId,
                    failure
                );
        }
    }

    private bool TryGetCurrentEntry(ZLinkActorId actorId, out ZLinkSessionBindingEntry entry)
    {
        entry = _entries.TryGetValue(actorId, out var bindings) ? bindings.Current! : null!;
        return entry is not null;
    }

    private bool TryGetEntry(ZLinkSessionBindingKey key, out ZLinkSessionBindingEntry entry) =>
        TryGetCurrentEntry(key.ActorId, out entry)
        && StringComparer.Ordinal.Equals(entry.BindingToken, key.BindingToken);

    private bool TryGetOpenCurrentEntry(ZLinkActorId actorId, out ZLinkSessionBindingEntry entry)
    {
        if (TryGetCurrentEntry(actorId, out var current) && !current.ClosingAfterSealTimeout)
        {
            entry = current;
            return true;
        }
        entry = null!;
        return false;
    }

    private bool TryGetOpenEntry(ZLinkSessionBindingKey key, out ZLinkSessionBindingEntry entry) =>
        TryGetOpenCurrentEntry(key.ActorId, out entry)
        && StringComparer.Ordinal.Equals(entry.BindingToken, key.BindingToken);

    private void StoreEntry(ZLinkSessionBindingKey key, ZLinkSessionBindingEntry entry)
    {
        var bindings = _entries[key.ActorId];
        if (bindings.Current is { } current && SamePhysicalBinding(current, entry))
            bindings.Current = entry;
        else
        {
            var index = bindings.Retired.FindIndex(candidate =>
                SamePhysicalBinding(candidate, entry)
            );
            if (index >= 0)
                bindings.Retired[index] = entry;
        }
    }

    private static bool SamePhysicalBinding(
        ZLinkSessionBindingEntry left,
        ZLinkSessionBindingEntry right
    ) =>
        left.ActorRef.SessionRid == right.ActorRef.SessionRid
        && left.SessionOwnerNodeGeneration == right.SessionOwnerNodeGeneration;

    private readonly Dictionary<
        string,
        Dictionary<ZLinkSessionPushIdentity, PendingBinding>
    > _pending = new(StringComparer.Ordinal);

    private sealed record RetiredAttempt(
        ZLinkSessionPushIdentity Key,
        ZLinkServiceWireCodec.RequestSourceFence Owner,
        ZLinkSessionContext Context
    );

    private readonly Dictionary<ZLinkSessionPushIdentity, RetiredAttempt> _retiredAttempts = [];
    private readonly Dictionary<RoutingId, HashSet<ZLinkSessionPushIdentity>> _retiredByRid = [];

    private void AddRetiredAttempt(PendingBinding attempt)
    {
        var key = attempt.Key;
        var rid = attempt.Context.RoutingId.GetValueOrDefault();
        _retiredAttempts.Add(key, new(key, attempt.Owner, attempt.Context));
        if (!_retiredByRid.TryGetValue(rid, out var keys))
        {
            keys = [];
            _retiredByRid.Add(rid, keys);
        }
        keys.Add(key);
    }

    private void RemoveRetiredAttempt(ZLinkSessionPushIdentity key)
    {
        var rid = _retiredAttempts[key].Context.RoutingId.GetValueOrDefault();
        _retiredAttempts.Remove(key);
        var keys = _retiredByRid[rid];
        keys.Remove(key);
        if (keys.Count == 0)
            _retiredByRid.Remove(rid);
    }

    private void RemoveRetiredAttempts(RoutingId rid, Func<RetiredAttempt, bool> matches)
    {
        if (!_retiredByRid.TryGetValue(rid, out var keys))
            return;
        foreach (var key in keys.ToArray())
            if (matches(_retiredAttempts[key]))
                RemoveRetiredAttempt(key);
    }

    private PendingBinding? FindPending(ZLinkSessionPushIdentity key) =>
        _pending.GetValueOrDefault(key.ActorId)?.GetValueOrDefault(key);

    internal sealed class PendingBinding(
        ZLinkSessionContext context,
        ZLinkSessionPushIdentity key,
        CancellationToken cancellationToken
    )
    {
        private readonly ZLinkSessionActorBindingTable _table = context
            .Runtime
            ._actorBoundSessionCoordinator
            ._sessionBindings;
        private readonly List<Held> _items = [];
        private CancellationTokenRegistration _registration;
        private ZLinkServiceWireCodec.RequestSourceFence _owner;
        internal ZLinkSessionContext Context => context;
        internal ZLinkSessionPushIdentity Key => key;
        internal ZLinkServiceWireCodec.RequestSourceFence Owner => _owner;
        internal int Count => _items.Count;

        private sealed record Held(
            Func<ZLinkSessionBindingEntry, Task> Submit,
            RoutingId? Source,
            TaskCompletionSource? Completion,
            ZLinkServiceWireCodec.SessionRelocationSealRecord? Seal
        );

        internal ValueTask BeginAsync(RoutingId rid, ulong generation, string owner, ulong lease) =>
            _table._lane.RunAsync(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                CheckLive();
                var actorId = ZLinkActorId.FromBoundary(key.ActorId, nameof(key));
                if (
                    _table.TryGetCurrentEntry(actorId, out var current)
                    && current.BindingGeneration >= key.ExpectedBindingGeneration
                )
                    throw BindingEgressFailure(ZLinkMessageFlowReason.StaleTarget);
                _owner = new(owner, lease, rid, generation);
                if (!_table._pending.TryGetValue(key.ActorId, out var attempts))
                {
                    attempts = [];
                    _table._pending.Add(key.ActorId, attempts);
                }
                attempts.Add(key, this);
                _registration = cancellationToken.Register(() => _table._lane.TryPost(Abort));
            });

        private void CheckLive()
        {
            if (context.Runtime.IsBoundSessionShutdownRequested)
                throw BindingEgressFailure(ZLinkMessageFlowReason.Shutdown);
            if (context.SessionRuntime?.EgressStopReason is { } reason)
                throw BindingEgressFailure(reason);
        }

        internal void Validate(
            ulong generation,
            ZLinkServiceWireCodec.RequestSourceFence owner,
            RoutingId sessionRid
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            CheckLive();
            if (
                generation != key.ExpectedBindingGeneration
                || !Matches(owner, sessionRid)
                || !ReferenceEquals(_table.FindPending(key), this)
            )
                throw BindingEgressFailure(ZLinkMessageFlowReason.StaleTarget);
        }

        internal bool Matches(
            ZLinkServiceWireCodec.RequestSourceFence owner,
            RoutingId sessionRid
        ) => owner == _owner && context.RoutingId == sessionRid;

        internal bool MatchesToken(string token)
        {
            if (context.RoutingId is not { } sessionRid)
                return false;
            var expected = ZLinkActorBoundSessionBindingToken.Canonical(
                _owner.NodeRid,
                _owner.NodeGeneration,
                _owner.OwnerId,
                _owner.LeaseGeneration,
                sessionRid,
                key.ExpectedBindingGeneration
            );
            return string.Equals(token, expected, StringComparison.Ordinal);
        }

        internal void Hold(
            Func<ZLinkSessionBindingEntry, Task> submit,
            RoutingId? source = null,
            TaskCompletionSource? completion = null,
            ZLinkServiceWireCodec.SessionRelocationSealRecord? seal = null
        ) => _items.Add(new(submit, source, completion, seal));

        internal bool AbortSeal(ZLinkServiceWireCodec.SessionRelocationRouteRecord abort)
        {
            var removed = false;
            for (var index = _items.Count - 1; index >= 0; index--)
            {
                var item = _items[index];
                if (
                    item.Seal is not { } seal
                    || seal.RelocationId != abort.RelocationId
                    || seal.Actor.Actor != abort.Actor
                    || seal.Session != abort.Session
                )
                    continue;
                _items.RemoveAt(index);
                item.Completion!.TrySetResult();
                removed = true;
            }
            return removed;
        }

        private void Remove()
        {
            var attempts = _table._pending[key.ActorId];
            attempts.Remove(key);
            if (attempts.Count == 0)
                _table._pending.Remove(key.ActorId);
        }

        private Func<ValueTask>? _retireUnpublished;

        internal void OnUnpublished(Func<ValueTask> retire) => _retireUnpublished = retire;

        internal void Publish(ZLinkSessionBindingEntry entry)
        {
            _retireUnpublished = null;
            Remove();
            foreach (var item in _items)
                ZLinkUnawaitedSubmit.Observe(
                    SubmitAsync(item, entry),
                    "Session-Actor binding §5",
                    context.Runtime.ErrorSink
                );
            _items.Clear();
        }

        private async ValueTask SubmitAsync(Held item, ZLinkSessionBindingEntry entry)
        {
            try
            {
                await item.Submit(entry).ConfigureAwait(false);
                item.Completion?.TrySetResult();
            }
            catch (Exception error)
            {
                if (item.Completion is { } completion)
                    completion.TrySetException(error);
                else
                    TraceDrop(item.Source, error);
            }
        }

        private void TraceDrop(RoutingId? source, Exception? failure = null) =>
            context.Runtime._actorBoundSessionCoordinator.TraceRejectedSessionPush(
                key.ActorId,
                source,
                new(
                    ZLinkSessionOutboundAdmissionKind.WrongSession,
                    SessionRid: context.RoutingId,
                    Failure: failure
                )
            );

        internal void Abort()
        {
            if (!ReferenceEquals(_table.FindPending(key), this))
                return;
            Remove();
            foreach (var item in _items)
            {
                if (item.Seal is not null)
                    item.Completion!.TrySetResult();
                else if (item.Completion is { } completion)
                    completion.TrySetException(
                        BindingEgressFailure(ZLinkMessageFlowReason.StaleTarget)
                    );
                else
                    TraceDrop(item.Source);
            }
            _items.Clear();
        }

        internal async ValueTask EndAsync()
        {
            _registration.Unregister();
            await _table._lane.RunAsync(Abort).ConfigureAwait(false);
            if (_retireUnpublished is { } retire)
                ZLinkUnawaitedSubmit.Observe(
                    retire(),
                    "unpublished Session binding",
                    context.Runtime.ErrorSink
                );
        }
    }

    private void AbortPending(Func<PendingBinding, bool> matches)
    {
        foreach (var attempts in _pending.Values)
        {
            foreach (var attempt in attempts.Values)
                if (matches(attempt))
                    attempt.Abort();
        }
    }

    internal ValueTask FailPendingEgressAsync() =>
        _lane.RunAsync(() =>
        {
            AbortPending(static _ => true);
            _retiredAttempts.Clear();
            _retiredByRid.Clear();
            foreach (var entry in Entries)
                FailPendingBindingEgress(entry, ZLinkMessageFlowReason.Shutdown);
        });

    internal void StopSessionEgress(ZLinkSessionContext context)
    {
        // The session lane publishes its terminal state before posting this turn.
        _lane.TryPost(() =>
        {
            AbortPending(attempt => ReferenceEquals(attempt.Context, context));
            RemoveRetiredAttempts(
                context.RoutingId.GetValueOrDefault(),
                item => ReferenceEquals(item.Context, context)
            );
            foreach (var entry in Entries)
                if (ReferenceEquals(entry.Context, context))
                    FailPendingBindingEgress(entry, ZLinkMessageFlowReason.StaleTarget);
        });
    }

    private static ZLinkMessageFlowReason? EgressStopReason(
        ZLinkSessionBindingEntry entry,
        ZLinkMessageFlowReason? reason = null
    ) =>
        reason == ZLinkMessageFlowReason.Shutdown
        || entry.Context.Runtime.IsBoundSessionShutdownRequested
            ? ZLinkMessageFlowReason.Shutdown
            : entry.Context.SessionRuntime?.EgressStopReason ?? reason;

    private static ZLinkFrameworkException BindingEgressFailure(ZLinkMessageFlowReason reason) =>
        reason == ZLinkMessageFlowReason.Shutdown
            ? new(ZLinkFrameworkErrorKind.ShuttingDown, "Bound Session egress is closed.")
            : new(ZLinkFrameworkErrorKind.Unavailable, "The bound Session is no longer current.");

    private void FailPendingBindingEgress(
        ZLinkSessionBindingEntry entry,
        ZLinkMessageFlowReason reason
    ) => entry.EgressLane.FailPending(BindingEgressFailure(EgressStopReason(entry, reason)!.Value));

    private void RemoveEntryForDestroy(ZLinkSessionBindingKey key, ZLinkSessionBindingEntry entry)
    {
        RemoveCanonicalSealResult(entry);
        if (!_entries.TryGetValue(key.ActorId, out var bindings))
            return;
        if (bindings.Current is { } current && SamePhysicalBinding(current, entry))
        {
            current.Context.RetireActorSlot(current);
            bindings.Current = null;
        }
        else
            bindings.Retired.RemoveAll(candidate => SamePhysicalBinding(candidate, entry));
        if (bindings.Current is null && bindings.Retired.Count == 0)
            _entries.Remove(key.ActorId);
    }

    private void RemoveEntry(
        ZLinkSessionBindingKey key,
        ZLinkSessionBindingEntry entry,
        ZLinkMessageFlowReason reason
    )
    {
        RemoveCanonicalSealResult(entry);
        if (!_entries.TryGetValue(key.ActorId, out var bindings))
            return;
        FailPendingBindingEgress(entry, reason);
        if (bindings.Current is { } current && SamePhysicalBinding(current, entry))
        {
            current.Context.RetireActorSlot(current);
            bindings.Current = null;
        }
        else
            bindings.Retired.RemoveAll(candidate => SamePhysicalBinding(candidate, entry));
        if (bindings.Current is null && bindings.Retired.Count == 0)
            _entries.Remove(key.ActorId);
    }

    internal async Task SubmitStreamReplyAsync(
        ZLinkSessionContext context,
        ZlinkStreamHeader header,
        Func<ZlinkStreamHeader, Task> submit
    )
    {
        Task? queuedSubmission = null;
        Func<Task>? unboundSubmission = null;
        await _lane
            .RunAsync(() =>
            {
                var binding = header.ActorSlot is { } slot
                    ? _entries
                        .Values.Select(static bindings => bindings.Current)
                        .FirstOrDefault(entry =>
                            entry is not null
                            && ReferenceEquals(entry.Context, context)
                            && entry.ActorRef.Slot == slot
                        )
                    : null;
                var submittedHeader =
                    header.ActorSlot is null || binding is not null
                        ? header
                        : header with
                        {
                            ActorSlot = null,
                            Flags = header.Flags & ~ZlinkStreamHeaderFlags.HasActorSlot,
                        };
                if (binding is not null)
                    queuedSubmission = QueueBindingEgress(
                        binding,
                        () => new ValueTask(submit(submittedHeader))
                    );
                else
                    unboundSubmission = () => submit(submittedHeader);
            })
            .ConfigureAwait(false);
        await (queuedSubmission ?? unboundSubmission!()).ConfigureAwait(false);
    }

    internal ValueTask<ZLinkSessionOutboundAdmission> AdmitOutboundAsync(
        ZLinkSessionOutboundTenure tenure,
        byte[] frame,
        byte? unreliableChannel = null
    ) =>
        AdmitAsync(tenure, byPhysicalSession: true, frame, unreliableChannel, failureAsData: false);

    // 04-session/02-session-actor-binding §5 and §8.1: a boundSessionSend(36) names the
    // binding only by ActorId, ObjectGeneration and expected binding generation; the
    // Session owner resolves the physical session from its own entry. A failing
    // submission comes back as data (Failure) so the caller records it once.
    internal ValueTask<ZLinkSessionOutboundAdmission> AdmitBoundSessionPushAsync(
        ZLinkSessionPushIdentity push,
        byte[] frame,
        byte? unreliableChannel,
        RoutingId? sourceNodeRid = null
    ) =>
        AdmitAsync(
            new ZLinkSessionOutboundTenure(
                push.ActorId,
                push.ObjectGeneration,
                push.ExpectedBindingGeneration,
                0,
                default
            ),
            byPhysicalSession: false,
            frame,
            unreliableChannel,
            failureAsData: true,
            sourceNodeRid
        );

    // One decision for both entries; the only difference is whether the physical
    // session (owner generation and session rid) is part of what must match.
    private async ValueTask<ZLinkSessionOutboundAdmission> AdmitAsync(
        ZLinkSessionOutboundTenure tenure,
        bool byPhysicalSession,
        byte[] frame,
        byte? unreliableChannel,
        bool failureAsData,
        RoutingId? sourceNodeRid = null
    )
    {
        ArgumentNullException.ThrowIfNull(frame);
        ZLinkSessionOutboundAdmission result = default;
        Task? queuedSubmission = null;
        await _lane
            .RunAsync(() =>
            {
                var actorId = ZLinkActorId.FromBoundary(tenure.ActorId, nameof(tenure.ActorId));
                if (
                    TryGetOpenCurrentEntry(actorId, out var entry)
                    && (
                        byPhysicalSession
                            ? MatchesOutboundTenure(entry, tenure)
                            : entry.ObjectGeneration == tenure.ObjectGeneration
                                && entry.BindingGeneration == tenure.BindingGeneration
                    )
                )
                {
                    queuedSubmission = Submit(entry);
                    return;
                }

                if (
                    !byPhysicalSession
                    && FindPending(
                        new(tenure.ActorId, tenure.ObjectGeneration, tenure.BindingGeneration)
                    )
                        is { } attempt
                )
                {
                    attempt.Hold(Submit, sourceNodeRid);
                    result = new ZLinkSessionOutboundAdmission(
                        ZLinkSessionOutboundAdmissionKind.Immediate,
                        SessionRid: attempt.Context.RoutingId
                    );
                    return;
                }
                result = new ZLinkSessionOutboundAdmission(
                    entry is null
                        ? ZLinkSessionOutboundAdmissionKind.NoBinding
                        : ZLinkSessionOutboundAdmissionKind.WrongSession
                );
            })
            .ConfigureAwait(false);

        if (queuedSubmission is not null)
            try
            {
                await queuedSubmission.ConfigureAwait(false);
            }
            catch (Exception failure) when (failureAsData)
            {
                result = result with { Failure = failure };
            }
        return result;

        Task Submit(ZLinkSessionBindingEntry entry)
        {
            var frameWithActorSlot = ZLinkStreamActorFrames.WithActorSlot(
                frame,
                entry.ActorRef.Slot,
                unreliableChannel is { } channel && entry.Context.ManagedStream is { } managedStream
                    ? (managedStream, channel, entry.WireBindingGeneration)
                    : null
            );
            result = new ZLinkSessionOutboundAdmission(
                ZLinkSessionOutboundAdmissionKind.Immediate,
                SessionRid: entry.Context.RoutingId
            );
            return QueueBindingEgress(
                entry,
                async () =>
                {
                    var delivery = await ZLinkSessionOutboundSubmission
                        .SubmitAsync(
                            entry.Context,
                            frameWithActorSlot,
                            unreliableChannel,
                            entry.WireBindingGeneration
                        )
                        .ConfigureAwait(false);
                    result = result with { Delivery = delivery };
                }
            );
        }
    }

    internal async ValueTask<ZLinkSessionOutboundAdmission> DeliverReplyAsync(
        string actorId,
        ZLinkSessionBindingEntry expected,
        byte[] frame
    )
    {
        ZLinkSessionOutboundAdmission result = default;
        Task? queuedSubmission = null;
        await _lane
            .RunAsync(() =>
            {
                var key = ZLinkSessionBindingKey.FromBoundary(actorId, expected.BindingToken);
                if (!TryGetOpenEntry(key, out var entry))
                {
                    result = new ZLinkSessionOutboundAdmission(
                        TryGetOpenCurrentEntry(key.ActorId, out _)
                            ? ZLinkSessionOutboundAdmissionKind.WrongSession
                            : ZLinkSessionOutboundAdmissionKind.NoBinding
                    );
                    return;
                }
                if (
                    entry.ObjectGeneration != expected.ObjectGeneration
                    || entry.BindingGeneration != expected.BindingGeneration
                    || entry.Context.RoutingId != expected.Context.RoutingId
                )
                {
                    result = new ZLinkSessionOutboundAdmission(
                        ZLinkSessionOutboundAdmissionKind.WrongSession
                    );
                    return;
                }

                var frameWithActorSlot = ZLinkStreamActorFrames.WithActorSlot(
                    frame,
                    entry.ActorRef.Slot
                );
                queuedSubmission = QueueBindingEgress(
                    entry,
                    async () =>
                    {
                        var delivery = await ZLinkSessionOutboundSubmission
                            .SubmitAsync(
                                entry.Context,
                                frameWithActorSlot,
                                unreliableChannel: null,
                                entry.WireBindingGeneration
                            )
                            .ConfigureAwait(false);
                        result = new ZLinkSessionOutboundAdmission(
                            ZLinkSessionOutboundAdmissionKind.Immediate,
                            delivery
                        );
                    }
                );
            })
            .ConfigureAwait(false);
        if (queuedSubmission is not null)
            try
            {
                await queuedSubmission.ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException failure)
                when (failure.Kind
                        is ZLinkFrameworkErrorKind.Unavailable
                            or ZLinkFrameworkErrorKind.ShuttingDown
                )
            {
                // A claimed reply cannot retry against a different binding.
                return new ZLinkSessionOutboundAdmission(
                    ZLinkSessionOutboundAdmissionKind.WrongSession
                );
            }
        return result;
    }

    internal async ValueTask<ReplyEgressReservation?> ReserveReplyAsync(
        string actorId,
        ZLinkSessionBindingEntry expected
    )
    {
        ReplyEgressReservation? reservation = null;
        await _lane
            .RunAsync(() =>
            {
                var key = ZLinkSessionBindingKey.FromBoundary(actorId, expected.BindingToken);
                if (
                    !TryGetOpenEntry(key, out var entry)
                    || entry.ObjectGeneration != expected.ObjectGeneration
                    || entry.BindingGeneration != expected.BindingGeneration
                    || entry.Context.RoutingId != expected.Context.RoutingId
                )
                    return;

                reservation = new ReplyEgressReservation(async bytes =>
                {
                    var delivery = await ZLinkSessionOutboundSubmission
                        .SubmitAsync(
                            entry.Context,
                            ZLinkStreamActorFrames.WithActorSlot(bytes, entry.ActorRef.Slot),
                            unreliableChannel: null,
                            entry.WireBindingGeneration
                        )
                        .ConfigureAwait(false);
                    return new ZLinkSessionOutboundAdmission(
                        ZLinkSessionOutboundAdmissionKind.Immediate,
                        delivery
                    );
                });
                var queued = QueueBindingEgress(entry, reservation.RunAsync);
                _ = queued.ContinueWith(
                    static (task, state) =>
                    {
                        var source = (ReplyEgressReservation)state!;
                        if (task.IsFaulted)
                            source.Fail(task.Exception!.InnerException!);
                        else if (task.IsCanceled)
                            source.Release();
                    },
                    reservation,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            })
            .ConfigureAwait(false);
        return reservation;
    }

    internal sealed class ReplyEgressReservation(
        Func<byte[], ValueTask<ZLinkSessionOutboundAdmission>> submit
    )
    {
        private readonly Channel<Attempt> _attempts = Channel.CreateUnbounded<Attempt>(
            new UnboundedChannelOptions { AllowSynchronousContinuations = false }
        );

        internal async ValueTask<ZLinkSessionOutboundAdmission> DeliverAsync(byte[] bytes)
        {
            var completion = new TaskCompletionSource<ZLinkSessionOutboundAdmission>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            if (!_attempts.Writer.TryWrite(new Attempt(bytes, completion)))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "The reserved Session reply route is closed."
                );
            return await completion.Task.ConfigureAwait(false);
        }

        internal async ValueTask RunAsync()
        {
            try
            {
                await foreach (var attempt in _attempts.Reader.ReadAllAsync().ConfigureAwait(false))
                {
                    try
                    {
                        var result = await submit(attempt.Frame).ConfigureAwait(false);
                        attempt.Completion.TrySetResult(result);
                        if (
                            result.Kind == ZLinkSessionOutboundAdmissionKind.NoBinding
                            || result.Delivery == ZLinkSessionOutboundDelivery.Backpressured
                        )
                            continue;
                        _attempts.Writer.TryComplete();
                        return;
                    }
                    catch (Exception failure)
                    {
                        attempt.Completion.TrySetException(failure);
                        Fail(failure);
                        throw;
                    }
                }
            }
            finally
            {
                CompletePending();
            }
        }

        internal void Release()
        {
            _attempts.Writer.TryComplete();
            CompletePending();
        }

        internal void Fail(Exception failure)
        {
            _attempts.Writer.TryComplete(failure);
            CompletePending(failure);
        }

        private void CompletePending(Exception? failure = null)
        {
            while (_attempts.Reader.TryRead(out var attempt))
                if (failure is null)
                    attempt.Completion.TrySetResult(
                        new(ZLinkSessionOutboundAdmissionKind.WrongSession)
                    );
                else
                    attempt.Completion.TrySetException(failure);
        }

        private sealed record Attempt(
            byte[] Frame,
            TaskCompletionSource<ZLinkSessionOutboundAdmission> Completion
        );
    }

    private Task QueueBindingEgress(ZLinkSessionBindingEntry entry, Func<ValueTask> work) =>
        EgressStopReason(entry) is { } reason
            ? Task.FromException(BindingEgressFailure(reason))
            : entry.EgressLane.RunAsync(work).AsTask();

    private static bool MatchesOutboundTenure(
        ZLinkSessionBindingEntry entry,
        ZLinkSessionOutboundTenure tenure
    ) =>
        entry.ObjectGeneration == tenure.ObjectGeneration
        && entry.BindingGeneration == tenure.BindingGeneration
        && (
            tenure.SessionRid is not { } sessionRid
            || (
                entry.SessionOwnerNodeGeneration == tenure.SessionOwnerNodeGeneration
                && entry.Context.RoutingId == sessionRid
            )
        );

    public ValueTask<ZLinkSessionBindingEntry[]> BindAsync(
        ZLinkActorId actorId,
        ZLinkSessionContext context,
        string bindingToken,
        ZLinkSessionActor actorRef,
        ulong bindingGeneration,
        ZLinkSessionBindingRoute route,
        ulong sessionOwnerNodeGeneration,
        RoutingId sessionOwnerNodeRid = default,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0,
        Action<IReadOnlyList<ZLinkSessionBindingEntry>>? preparePublish = null,
        Action<ZLinkSessionBindingEntry, IReadOnlyList<ZLinkSessionBindingEntry>>? afterPublish =
            null
    )
    {
        if (string.IsNullOrWhiteSpace(sessionOwnerId) || sessionOwnerLeaseGeneration == 0)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session binding requires the descriptor owner identity."
            );
        if (!string.Equals(actorId.Value, route.Ref.ActorId, StringComparison.Ordinal))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' binding route identifies a different Actor."
            );
        return _lane.RunAsync(() =>
        {
            context.RequireOpenForBinding();
            PurgeExpiredTombstones();
            var key = new ZLinkSessionBindingKey(actorId, bindingToken);
            if (_tombstones.TryGetValue(key, out var tombstone))
            {
                var exact =
                    tombstone.SessionRid == actorRef.SessionRid
                    && tombstone.BindingGeneration == bindingGeneration
                    && tombstone.SessionOwnerNodeGeneration == sessionOwnerNodeGeneration
                    && tombstone.ActorRoute == route;
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    exact
                        ? $"Actor '{actorId}' session binding was replaced before local commit."
                        : $"Actor '{actorId}' reused a tombstoned binding token with conflicting identity fields.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            }
            ZLinkSessionBindingEntry[] replaced = TryGetCurrentEntry(actorId, out var previous)
                ? [previous]
                : [];
            preparePublish?.Invoke(replaced);
            foreach (var entry in replaced)
            {
                var replacedKey = new ZLinkSessionBindingKey(actorId, entry.BindingToken);
                RemoveCanonicalSealResult(entry);
                CancelCanonicalSealTimeout(replacedKey);
                if (ReferenceEquals(entry.Context, context))
                    RemoveEntry(replacedKey, entry, ZLinkMessageFlowReason.StaleTarget);
                else
                {
                    FailPendingBindingEgress(entry, ZLinkMessageFlowReason.StaleTarget);
                    entry.Context.RetireActorSlot(entry);
                }
                DropHeldRelays(replacedKey, ZLinkMessageFlowReason.StaleTarget);
                entry.DrainSignal?.TrySetResult();
                entry.RouteAvailableSignal?.TrySetResult();
            }

            var boundEntry = new ZLinkSessionBindingEntry(
                context,
                bindingToken,
                actorRef,
                bindingGeneration,
                route,
                sessionOwnerNodeGeneration,
                AcceptedHighWater: 0,
                SessionOwnerNodeRid: sessionOwnerNodeRid,
                SessionOwnerId: sessionOwnerId,
                SessionOwnerLeaseGeneration: sessionOwnerLeaseGeneration
            )
            {
                WireBindingGeneration = FixedWireBindingGeneration,
            };
            if (!_entries.TryGetValue(actorId, out var bindings))
                _entries.Add(actorId, bindings = new ActorBindings());
            if (bindings.Current is { } retired && !SamePhysicalBinding(retired, boundEntry))
                bindings.Retired.Add(retired);
            bindings.Retired.RemoveAll(entry => SamePhysicalBinding(entry, boundEntry));
            if (_pending.TryGetValue(actorId.Value, out var attempts))
            {
                foreach (var attempt in attempts.Values)
                    if (attempt.Key.ExpectedBindingGeneration < bindingGeneration)
                    {
                        AddRetiredAttempt(attempt);
                        attempt.Abort();
                    }
            }
            RemoveRetiredAttempts(
                actorRef.SessionRid,
                item =>
                    item.Key.ActorId == actorId.Value
                    && item.Context.RoutingId == actorRef.SessionRid
                    && item.Owner.NodeGeneration == sessionOwnerNodeGeneration
            );
            bindings.Current = boundEntry;
            context.PublishActorSlot(boundEntry);
            afterPublish?.Invoke(boundEntry, replaced);
            return replaced;
        });
    }

    public ValueTask TombstoneAsync(
        string actorId,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong sessionOwnerNodeGeneration,
        ZLinkSessionBindingRoute actorRoute
    ) =>
        _lane.RunAsync(() =>
        {
            PurgeExpiredTombstones();
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            var stored = _entries.TryGetValue(key.ActorId, out var bindings)
                ? bindings.Entries.FirstOrDefault(entry =>
                    entry.ActorRef.SessionRid == sessionRid
                    && entry.SessionOwnerNodeGeneration == sessionOwnerNodeGeneration
                )
                : null;
            var current =
                TryGetEntry(key, out var active) ? active
                : stored is not null
                && StringComparer.Ordinal.Equals(stored.BindingToken, bindingToken)
                    ? stored
                : null;
            if (
                current is not null
                && (
                    current.ActorRef.SessionRid != sessionRid
                    || current.BindingGeneration != bindingGeneration
                    || current.SessionOwnerNodeGeneration != sessionOwnerNodeGeneration
                    || current.Route != actorRoute
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{actorId}' session binding tombstone does not match the current route.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            if (_tombstones.TryGetValue(key, out var existingTombstone))
            {
                if (
                    existingTombstone.SessionRid != sessionRid
                    || existingTombstone.BindingGeneration != bindingGeneration
                    || existingTombstone.SessionOwnerNodeGeneration != sessionOwnerNodeGeneration
                    || existingTombstone.ActorRoute != actorRoute
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        $"Actor '{actorId}' session binding tombstone reused one token with conflicting identity fields.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
                return;
            }
            if (!_tombstones.ContainsKey(key) && _tombstones.Count >= _maxTombstones)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Session binding tombstone capacity is exhausted.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            if (
                FindPending(new(actorId, actorRoute.Ref.ObjectGeneration, bindingGeneration))
                    is { } attempt
                && attempt.Context.RoutingId == sessionRid
                && attempt.MatchesToken(bindingToken)
            )
                attempt.Abort();
            _tombstones[key] = new ZLinkSessionBindingTombstone(
                sessionRid,
                bindingGeneration,
                sessionOwnerNodeGeneration,
                actorRoute,
                _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) + _tombstoneRetention
            );
            if (current is not null)
            {
                CancelCanonicalSealTimeout(key);
                RemoveEntry(key, current, ZLinkMessageFlowReason.StaleTarget);
                DropHeldRelays(key, ZLinkMessageFlowReason.StaleTarget);
                current.DrainSignal?.TrySetResult();
                current.RouteAvailableSignal?.TrySetResult();
            }
        });

    private void PurgeExpiredTombstones()
    {
        if (_tombstones.Count == 0)
            return;
        var now = _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp());
        foreach (
            var key in _tombstones
                .Where(entry => entry.Value.ExpiresAt <= now)
                .Select(static entry => entry.Key)
                .ToArray()
        )
            _tombstones.Remove(key);
    }

    internal ValueTask<int> GetTombstoneCountAsync() =>
        _lane.RunAsync(() =>
        {
            PurgeExpiredTombstones();
            return _tombstones.Count;
        });

    public ValueTask<ZLinkSessionFrameAcceptance> AcceptAsync(
        string actorId,
        string bindingToken
    ) =>
        _lane.RunAsync(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            if (!TryGetOpenEntry(key, out var entry))
            {
                //  두 거절 분기가 같은 문구로 나가면 어느 쪽인지 알 수 없다.
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"session_frame_refused reason=no_binding actor={actorId}"
                );
                return new ZLinkSessionFrameAcceptance(false, 0);
            }
            if (entry.RelocationHandoffId is not null || entry.CanonicalRelocationSeal is not null)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"session_frame_refused reason=route_sealed actor={actorId} handoff={entry.RelocationHandoffId} accepted_high_water={entry.AcceptedHighWater}"
                );
                return new ZLinkSessionFrameAcceptance(false, entry.AcceptedHighWater);
            }
            var acceptedHighWater = checked(entry.AcceptedHighWater + 1);
            StoreEntry(
                key,
                entry with
                {
                    AcceptedHighWater = acceptedHighWater,
                    ActiveFrames = checked(entry.ActiveFrames + 1),
                }
            );
            return new ZLinkSessionFrameAcceptance(true, acceptedHighWater);
        });

    internal ValueTask<ZLinkSessionOneWayAcceptance> AcceptOneWayAsync(
        string actorId,
        string bindingToken,
        Func<ulong, ZLinkHeldSessionRelay> createHeld
    ) =>
        _lane.RunAsync(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            if (!TryGetOpenEntry(key, out var entry))
                return new ZLinkSessionOneWayAcceptance(false, false, 0);

            var sequence = checked(entry.AcceptedHighWater + 1);
            if (entry.RelocationHandoffId is not null || entry.CanonicalRelocationSeal is not null)
            {
                if (!_heldRelays.TryGetValue(key, out var queue))
                {
                    queue = new Queue<ZLinkHeldSessionRelay>();
                    _heldRelays.Add(key, queue);
                }
                queue.Enqueue(createHeld(sequence));
                StoreEntry(key, entry with { AcceptedHighWater = sequence });
                return new ZLinkSessionOneWayAcceptance(true, true, sequence);
            }

            StoreEntry(
                key,
                entry with
                {
                    AcceptedHighWater = sequence,
                    ActiveFrames = checked(entry.ActiveFrames + 1),
                }
            );
            return new ZLinkSessionOneWayAcceptance(true, false, sequence);
        });

    private void DropHeldRelays(ZLinkSessionBindingKey key, ZLinkMessageFlowReason reason)
    {
        if (!_heldRelays.Remove(key, out var queue))
            return;
        foreach (var relay in queue)
            relay.Drop(reason);
    }

    private ZLinkFrameworkRuntime? ReleaseSealOnLane(
        ZLinkSessionBindingKey key,
        ZLinkSessionBindingEntry entry,
        ZLinkSessionBindingEntry updatedEntry
    )
    {
        if (_heldRelays.TryGetValue(key, out var held) && held.Count > 0)
        {
            StoreEntry(key, updatedEntry with { DrainSignal = null });
            return entry.Context.Runtime;
        }

        _heldRelays.Remove(key);
        StoreEntry(
            key,
            updatedEntry with
            {
                CanonicalRelocationSeal = null,
                RelocationHandoffId = null,
                DrainSignal = null,
                RouteAvailableSignal = null,
            }
        );
        entry.RouteAvailableSignal?.TrySetResult();
        return null;
    }

    private async Task DrainHeldRelaysAsync(ZLinkSessionBindingKey key)
    {
        while (true)
        {
            var relay = await _lane
                .RunAsync(() =>
                {
                    if (!TryGetEntry(key, out var entry))
                        return null;
                    if (_heldRelays.TryGetValue(key, out var queue) && queue.Count > 0)
                        return queue.Dequeue();
                    ReleaseSealOnLane(key, entry, entry);
                    return null;
                })
                .ConfigureAwait(false);
            if (relay is null)
                return;
            try
            {
                await relay.Deliver(relay.Sequence).ConfigureAwait(false);
            }
            catch (Exception failure)
            {
                var reason = failure switch
                {
                    OperationCanceledException => ZLinkMessageFlowReason.Shutdown,
                    ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown } =>
                        ZLinkMessageFlowReason.Shutdown,
                    ZLinkFrameworkException
                    {
                        Kind: ZLinkFrameworkErrorKind.Unavailable
                            or ZLinkFrameworkErrorKind.NotFound
                    } => ZLinkMessageFlowReason.StaleTarget,
                    ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded } =>
                        ZLinkMessageFlowReason.Backpressure,
                    ZlinkSubmitException
                    {
                        Result: ZlinkSubmitException.ErrorCode.NotConnected
                            or ZlinkSubmitException.ErrorCode.NotFound
                    } => ZLinkMessageFlowReason.StaleTarget,
                    ZlinkSubmitException { Result: ZlinkSubmitException.ErrorCode.Terminated } =>
                        ZLinkMessageFlowReason.Shutdown,
                    ZlinkSubmitException { Result: ZlinkSubmitException.ErrorCode.Backpressured } =>
                        ZLinkMessageFlowReason.Backpressure,
                    ObjectDisposedException => ZLinkMessageFlowReason.StaleTarget,
                    _ => (ZLinkMessageFlowReason?)null,
                };
                if (reason is { } dropped)
                    relay.Drop(dropped);
                else
                    relay.Error(failure);
            }
        }
    }

    private async ValueTask StartHeldDrainAsync(
        ZLinkFrameworkRuntime? runtime,
        ZLinkSessionBindingKey key
    )
    {
        if (runtime is null)
            return;
        if (
            runtime.TryRunDetached(
                "session-held-relay-drain",
                _ => new ValueTask(DrainHeldRelaysAsync(key))
            )
        )
            return;
        await _lane
            .RunAsync(() =>
            {
                DropHeldRelays(key, ZLinkMessageFlowReason.Shutdown);
                if (TryGetEntry(key, out var entry))
                    ReleaseSealOnLane(key, entry, entry);
            })
            .ConfigureAwait(false);
    }

    public async ValueTask<bool> WaitForRouteAvailableAsync(
        string actorId,
        string bindingToken,
        CancellationToken cancellationToken
    )
    {
        var wait = await _lane
            .RunAsync(() =>
            {
                Task? signalTask = null;
                var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
                if (!TryGetOpenEntry(key, out var entry))
                    return ValueTask.FromResult(false);
                if (entry.RelocationHandoffId is null && entry.CanonicalRelocationSeal is null)
                    return ValueTask.FromResult(true);

                var signal =
                    entry.RouteAvailableSignal
                    ?? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                StoreEntry(key, entry with { RouteAvailableSignal = signal });
                signalTask = signal.Task;
                return WaitForRouteAvailableSignalAsync(signalTask, cancellationToken);
            })
            .ConfigureAwait(false);
        return await wait.ConfigureAwait(false);
    }

    private static async ValueTask<bool> WaitForRouteAvailableSignalAsync(
        Task signalTask,
        CancellationToken cancellationToken
    )
    {
        await signalTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    public ValueTask CompleteAcceptedAsync(string actorId, string bindingToken) =>
        _lane.RunAsync(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            if (!TryGetEntry(key, out var entry) || entry.ActiveFrames == 0)
                return;
            var remaining = entry.ActiveFrames - 1;
            StoreEntry(key, entry with { ActiveFrames = remaining });
            if (remaining == 0)
                entry.DrainSignal?.TrySetResult();
        });

    internal async ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealCanonicalRouteAsync(
        ZLinkServiceWireCodec.SessionRelocationSealRecord request,
        CancellationToken cancellationToken,
        Action? onSealInstalled = null
    )
    {
        // §5 places the seal between the records already held by this bind.
        // Install it on the binding lane before publishing any later records.
        CanonicalSealPreparation prepared = default;
        Task? egressTurn = null;

        void PrepareSeal()
        {
            prepared = PrepareCanonicalRouteSeal(request);
            if (
                prepared.Reply is { SealResult: Pb.SessionSealResult.Sealed }
                && TryFindCanonicalBinding(
                    request.Actor.Actor,
                    request.Session,
                    out _,
                    out var entry
                )
            )
                egressTurn = QueueBindingEgress(entry, static () => ValueTask.CompletedTask);
        }

        var published = await _lane
            .RunAsync<Task>(() =>
            {
                var resultKey = SealResultKey(request);
                if (
                    _canonicalSealResults.TryGetValue(resultKey, out var recorded)
                    && recorded.Closed
                    && recorded.Request == request
                )
                {
                    PrepareSeal();
                    return Task.CompletedTask;
                }
                cancellationToken.ThrowIfCancellationRequested();
                if (PendingParticipant(request.Actor.Actor, request.Session) is not { } attempt)
                {
                    PrepareSeal();
                    return Task.CompletedTask;
                }
                var ready = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                attempt.Hold(
                    _ =>
                    {
                        PrepareSeal();
                        return Task.CompletedTask;
                    },
                    completion: ready,
                    seal: request
                );
                return ready.Task;
            })
            .ConfigureAwait(false);
        await published.WaitAsync(cancellationToken).ConfigureAwait(false);
        if (prepared.Reply is { SealResult: Pb.SessionSealResult.Sealed })
            onSealInstalled?.Invoke();
        if (egressTurn is not null)
            try
            {
                await egressTurn.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException failure)
                when (failure.Kind
                        is ZLinkFrameworkErrorKind.Unavailable
                            or ZLinkFrameworkErrorKind.ShuttingDown
                )
            {
                return prepared.Reply;
            }
        if (prepared.Complete || prepared.Reply is null)
            return prepared.Reply;
        if (prepared.Drain is { } drain)
            await drain.WaitAsync(cancellationToken).ConfigureAwait(false);
        return await _lane
            .RunAsync<ZLinkServiceWireCodec.SessionRelocationSealedRecord?>(() =>
            {
                if (
                    !TryFindCanonicalBinding(
                        request.Actor.Actor,
                        request.Session,
                        out _,
                        out var current
                    )
                    || current.CanonicalRelocationSeal != request
                    || current.ActiveFrames != 0
                )
                    throw new InvalidDataException(
                        "The command 42 binding changed while accepted frames drained."
                    );
                return _canonicalSealResults[SealResultKey(request)].Reply;
            })
            .ConfigureAwait(false);
    }

    private PendingBinding? PendingParticipant(
        ZLinkServiceWireCodec.SessionActorIdentityRecord actor,
        ZLinkServiceWireCodec.SessionOwnerFenceRecord session
    )
    {
        var attempt = FindPending(
            new(actor.ActorId, actor.ObjectGeneration, session.BindingGeneration)
        );
        return
            attempt is not null
            && attempt.Matches(
                new(
                    session.SessionOwnerId,
                    session.SessionOwnerLeaseGeneration,
                    session.SessionOwnerNodeRid,
                    session.SessionOwnerNodeGeneration
                ),
                session.SessionRid
            )
            ? attempt
            : null;
    }

    private readonly record struct CanonicalSealPreparation(
        bool Complete,
        ZLinkServiceWireCodec.SessionRelocationSealedRecord? Reply,
        Task? Drain
    );

    private CanonicalSealPreparation PrepareCanonicalRouteSeal(
        ZLinkServiceWireCodec.SessionRelocationSealRecord request
    )
    {
        var resultKey = SealResultKey(request);
        var now = _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp());
        // Only bindingAbsent records have an independent retention period.
        foreach (
            var expired in _canonicalSealResults
                .Where(pair => pair.Value.ExpiresAt <= now)
                .Select(pair => pair.Key)
                .ToArray()
        )
            _canonicalSealResults.Remove(expired);
        if (_canonicalSealResults.TryGetValue(resultKey, out var recorded))
        {
            if (recorded.Request != request)
                throw new InvalidDataException("A command 42 retry changed fields.");
            if (recorded.Closed)
            {
                LogLateSessionControl(
                    LateSessionRelocationSeal,
                    request.Actor.Actor.ActorId,
                    request.RelocationId
                );
                return new(true, null, null);
            }
            if (recorded.Result == Pb.SessionSealResult.BindingAbsent)
                return new(true, recorded.Reply, null);
            if (
                TryGetCurrentEntry(
                    ZLinkActorId.FromBoundary(resultKey.ActorId, nameof(request)),
                    out var active
                )
            )
                return new(active.ActiveFrames == 0, recorded.Reply, active.DrainSignal?.Task);
        }

        var reply = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session
        );
        var actorId = ZLinkActorId.FromBoundary(request.Actor.Actor.ActorId, nameof(request));
        if (!TryGetCurrentEntry(actorId, out var entry))
        {
            reply = reply with { SealResult = Pb.SessionSealResult.BindingAbsent };
            _canonicalSealResults.Add(
                resultKey,
                new(request, reply.SealResult, now + _canonicalRelocationSealTimeout)
            );
            return new(true, reply, null);
        }
        if (
            !TryFindCanonicalBinding(request.Actor.Actor, request.Session, out var key, out _)
            || request.Actor.OwnerLeaseGeneration < entry.OwnerLeaseGeneration
        )
            throw new InvalidDataException(
                "Command 42 does not match the current session binding."
            );
        if (entry.RelocationHandoffId is not null || entry.CanonicalRelocationSeal is not null)
            throw new InvalidDataException(
                "Command 42 conflicts with an active session route seal."
            );

        RemoveCanonicalSealResult(entry);
        _canonicalSealResults.Add(resultKey, new(request, reply.SealResult));
        var signal =
            entry.ActiveFrames == 0
                ? null
                : entry.DrainSignal
                    ?? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        StoreEntry(
            key,
            entry with
            {
                CanonicalRelocationSeal = request,
                AppliedCanonicalRelocationRoute = null,
                DrainSignal = signal,
            }
        );
        ArmCanonicalSealTimeout(key, request);
        return new(signal is null, reply, signal?.Task);
    }

    internal async ValueTask<bool> RouteCanonicalAsync(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord request,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute
    )
    {
        ZLinkSessionBindingKey routedKey = default;
        ZLinkFrameworkRuntime? drainRuntime = null;
        var routed = await _lane
            .RunAsync(() =>
            {
                if (
                    request.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Abort
                    && PendingParticipant(request.Actor, request.Session) is { } attempt
                )
                    return attempt.AbortSeal(request);
                if (
                    _canonicalSealResults.TryGetValue(
                        new(request.RelocationId, request.Actor.ActorId),
                        out var result
                    )
                    && result.Result == Pb.SessionSealResult.BindingAbsent
                )
                {
                    LogLateSessionControl(
                        LateSessionRouteUpdate,
                        request.Actor.ActorId,
                        request.RelocationId
                    );
                    return false;
                }
                if (
                    !TryFindCanonicalBinding(
                        request.Actor,
                        request.Session,
                        out var key,
                        out var entry
                    )
                )
                {
                    LogLateSessionControl(
                        LateSessionRouteUpdate,
                        request.Actor.ActorId,
                        request.RelocationId
                    );
                    return false;
                }

                if (entry.AppliedCanonicalRelocationRoute is { } applied)
                {
                    LogLateSessionControl(
                        LateSessionRouteUpdate,
                        request.Actor.ActorId,
                        request.RelocationId
                    );
                    return CanonicalRelocationKey.From(applied)
                        == CanonicalRelocationKey.From(request);
                }

                if (entry.CanonicalRelocationSeal is not { } seal)
                {
                    LogLateSessionControl(
                        LateSessionRouteUpdate,
                        request.Actor.ActorId,
                        request.RelocationId
                    );
                    return false;
                }
                if (
                    seal.RelocationId != request.RelocationId
                    || seal.Actor.Actor != request.Actor
                    || seal.Session != request.Session
                )
                {
                    LogLateSessionControl(
                        LateSessionRouteUpdate,
                        request.Actor.ActorId,
                        request.RelocationId
                    );
                    return false;
                }
                if (entry.ActiveFrames != 0)
                    throw new InvalidDataException(
                        "Command 44 arrived before the exact command 43 terminal."
                    );

                var resultKey = SealResultKey(seal);
                if (
                    request.Route.Action
                    == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                )
                {
                    var targetActor = new ActorRef(
                        request.Actor.ActorId,
                        request.Actor.ObjectGeneration,
                        authenticatedRoute.MeshName,
                        request.Route.TargetNodeRid
                    );
                    var targetOwnerLeaseGeneration = request.Route.TargetOwnerLeaseGeneration;
                    if (
                        !ZLinkSessionBindingRoute.TryCreateRelocated(
                            targetActor,
                            authenticatedRoute.MeshName,
                            request.Route.TargetNodeGeneration,
                            request.Route.TargetAuthorityOwnerGeneration,
                            targetOwnerLeaseGeneration,
                            out var targetRoute
                        )
                    )
                        throw new InvalidDataException("Command 44 target route is invalid.");
                    CancelCanonicalSealTimeout(key);
                    routedKey = key;
                    drainRuntime = ReleaseSealOnLane(
                        key,
                        entry,
                        entry with
                        {
                            Route = targetRoute,
                            AppliedCanonicalRelocationRoute = request,
                        }
                    );
                }
                else
                {
                    CancelCanonicalSealTimeout(key);
                    routedKey = key;
                    drainRuntime = ReleaseSealOnLane(
                        key,
                        entry,
                        entry with
                        {
                            AppliedCanonicalRelocationRoute = request,
                        }
                    );
                }
                _canonicalSealResults[resultKey] = _canonicalSealResults[resultKey] with
                {
                    Closed = true,
                };
                return true;
            })
            .ConfigureAwait(false);
        if (routed)
            await StartHeldDrainAsync(drainRuntime, routedKey).ConfigureAwait(false);
        return routed;
    }

    private bool TryFindCanonicalBinding(
        ZLinkServiceWireCodec.SessionActorIdentityRecord actor,
        ZLinkServiceWireCodec.SessionOwnerFenceRecord session,
        out ZLinkSessionBindingKey key,
        out ZLinkSessionBindingEntry entry
    )
    {
        var actorId = ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor.ActorId));
        var exact = GetExactRetiredBinding(
            actorId,
            session.SessionOwnerNodeRid,
            session.SessionRid,
            session.SessionOwnerNodeGeneration,
            session.SessionOwnerId,
            session.SessionOwnerLeaseGeneration,
            session.BindingGeneration
        );
        if (
            exact is not null
            && exact.ObjectGeneration == actor.ObjectGeneration
            && TryGetOpenCurrentEntry(actorId, out var current)
            && ReferenceEquals(exact, current)
        )
        {
            key = new ZLinkSessionBindingKey(actorId, exact.BindingToken);
            entry = exact;
            return true;
        }
        key = default;
        entry = null!;
        return false;
    }

    public async ValueTask<ZLinkSessionRouteSealResult> SealRouteAsync(
        ZLinkSessionRouteSeal request,
        CancellationToken cancellationToken
    )
    {
        //  Receiving side of the route seal. Paired with route_control_sent on
        //  the requester so a stalled seal shows which side never moved.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"route_seal_received actor={request.ActorId}"
        );
        Task? drain = null;
        ulong acceptedHighWater = 0;
        var immediate = await _lane
            .RunAsync(() => PrepareRouteSeal(request, out drain, out acceptedHighWater))
            .ConfigureAwait(false);
        if (immediate is { } completed)
            return completed;
        if (drain is not null)
            await drain.WaitAsync(cancellationToken).ConfigureAwait(false);
        return await _lane
            .RunAsync(() =>
            {
                var key = ZLinkSessionBindingKey.FromBoundary(
                    request.ActorId,
                    request.BindingToken
                );
                if (!TryGetEntry(key, out var current))
                {
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"route_seal_refused actor={request.ActorId} entry=false binding=false route=false session_owner=false after_drain=true"
                    );
                    return new ZLinkSessionRouteSealResult(false, acceptedHighWater);
                }
                var handoffMatches = string.Equals(
                    current.RelocationHandoffId,
                    request.HandoffId,
                    StringComparison.Ordinal
                );
                if (!handoffMatches || current.ActiveFrames != 0)
                {
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"route_seal_refused actor={request.ActorId} entry=true binding=true route=true session_owner=true after_drain=true handoff={handoffMatches} active_frames={current.ActiveFrames}"
                    );
                    return new ZLinkSessionRouteSealResult(false, acceptedHighWater);
                }
                return new ZLinkSessionRouteSealResult(true, current.AcceptedHighWater);
            })
            .ConfigureAwait(false);
    }

    private ZLinkSessionRouteSealResult? PrepareRouteSeal(
        ZLinkSessionRouteSeal request,
        out Task? drain,
        out ulong acceptedHighWater
    )
    {
        drain = null;
        acceptedHighWater = 0;
        var key = ZLinkSessionBindingKey.FromBoundary(request.ActorId, request.BindingToken);
        if (!TryGetEntry(key, out var entry))
        {
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"route_seal_refused actor={request.ActorId} entry=false binding=false route=false session_owner=false"
            );
            return new ZLinkSessionRouteSealResult(false, 0);
        }
        var bindingMatches = entry.BindingGeneration == request.BindingGeneration;
        var routeMatches = entry.Route.MatchesFence(
            request.ActorId,
            request.ObjectGeneration,
            request.AuthorityOwnerGeneration,
            ZLinkMeshName.FromBoundary(request.MeshName, nameof(request.MeshName)),
            request.TargetNodeGeneration,
            request.OwnerLeaseGeneration
        );
        var sessionOwnerMatches =
            entry.SessionOwnerNodeGeneration == request.SessionOwnerNodeGeneration;
        if (!bindingMatches || !routeMatches || !sessionOwnerMatches)
        {
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"route_seal_refused actor={request.ActorId} entry=true binding={bindingMatches} route={routeMatches} session_owner={sessionOwnerMatches} current_authority={entry.AuthorityOwnerGeneration} request_authority={request.AuthorityOwnerGeneration} current_node={entry.TargetNodeGeneration} request_node={request.TargetNodeGeneration} current_lease={entry.OwnerLeaseGeneration} request_lease={request.OwnerLeaseGeneration} current_session_owner={entry.SessionOwnerNodeGeneration} request_session_owner={request.SessionOwnerNodeGeneration}"
            );
            return new ZLinkSessionRouteSealResult(false, entry.AcceptedHighWater);
        }

        if (
            entry.RelocationHandoffId is { } current
            && !string.Equals(current, request.HandoffId, StringComparison.Ordinal)
        )
        {
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"route_seal_refused actor={request.ActorId} entry=true binding=true route=true session_owner=true handoff=false current_handoff={current} request_handoff={request.HandoffId}"
            );
            return new ZLinkSessionRouteSealResult(false, entry.AcceptedHighWater);
        }

        var signal =
            entry.ActiveFrames == 0
                ? null
                : entry.DrainSignal
                    ?? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        StoreEntry(
            key,
            entry with
            {
                RelocationHandoffId = request.HandoffId,
                DrainSignal = signal,
            }
        );
        drain = signal?.Task;
        acceptedHighWater = entry.AcceptedHighWater;
        //  A non-zero ActiveFrames makes the seal wait for a drain signal
        //  that only frame completion raises. If a frame is never
        //  completed the seal never answers and the join times out.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"route_seal_drain actor={request.ActorId} active_frames={entry.ActiveFrames} waits={drain is not null}"
        );
        return null;
    }

    public async ValueTask<bool> AbortRouteSealAsync(ZLinkSessionRouteSeal request)
    {
        ZLinkSessionBindingKey routedKey = default;
        ZLinkFrameworkRuntime? drainRuntime = null;
        var aborted = await _lane
            .RunAsync(() =>
            {
                var key = ZLinkSessionBindingKey.FromBoundary(
                    request.ActorId,
                    request.BindingToken
                );
                if (
                    !TryGetEntry(key, out var entry)
                    || entry.BindingGeneration != request.BindingGeneration
                    || !entry.Route.MatchesFence(
                        request.ActorId,
                        request.ObjectGeneration,
                        request.AuthorityOwnerGeneration,
                        ZLinkMeshName.FromBoundary(request.MeshName, nameof(request.MeshName)),
                        request.TargetNodeGeneration,
                        request.OwnerLeaseGeneration
                    )
                    || entry.SessionOwnerNodeGeneration != request.SessionOwnerNodeGeneration
                    || !string.Equals(
                        entry.RelocationHandoffId,
                        request.HandoffId,
                        StringComparison.Ordinal
                    )
                )
                    return false;
                routedKey = key;
                drainRuntime = ReleaseSealOnLane(key, entry, entry);
                return true;
            })
            .ConfigureAwait(false);
        if (aborted)
            await StartHeldDrainAsync(drainRuntime, routedKey).ConfigureAwait(false);
        return aborted;
    }

    public async ValueTask<bool> UnsealCommittedRouteAsync(ZLinkSessionRouteCommit request)
    {
        if (
            !ZLinkSessionBindingRoute.TryCreate(
                request.TargetActor,
                request.TargetMeshName,
                request.TargetNodeGeneration,
                request.TargetAuthorityOwnerGeneration,
                request.TargetOwnerLeaseGeneration,
                out var targetRoute
            )
        )
            return false;
        ZLinkSessionBindingKey routedKey = default;
        ZLinkFrameworkRuntime? drainRuntime = null;
        var unsealed = await _lane
            .RunAsync(() =>
            {
                var key = ZLinkSessionBindingKey.FromBoundary(
                    request.ActorId,
                    request.BindingToken
                );
                if (!TryGetEntry(key, out var entry))
                {
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"route_unseal_refused actor={request.ActorId} entry=false binding=false route=false session_owner=false high_water=false handoff=false"
                    );
                    return false;
                }
                var bindingMatches = entry.BindingGeneration == request.BindingGeneration;
                var routeMatches = entry.Route == targetRoute;
                var sessionOwnerMatches =
                    entry.SessionOwnerNodeGeneration == request.SessionOwnerNodeGeneration;
                var highWaterMatches = entry.AcceptedHighWater >= request.AcceptedHighWater;
                var handoffMatches = string.Equals(
                    entry.RelocationHandoffId,
                    request.HandoffId,
                    StringComparison.Ordinal
                );
                var completedHandoffMatches = string.Equals(
                    entry.CompletedRelocationHandoffId,
                    request.HandoffId,
                    StringComparison.Ordinal
                );
                if (
                    !bindingMatches
                    || !routeMatches
                    || !sessionOwnerMatches
                    || !highWaterMatches
                    || (!handoffMatches && !completedHandoffMatches)
                )
                {
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"route_unseal_refused actor={request.ActorId} entry=true binding={bindingMatches} route={routeMatches} session_owner={sessionOwnerMatches} high_water={highWaterMatches} handoff={handoffMatches} completed={completedHandoffMatches}"
                    );
                    return false;
                }
                //  The first unseal must clear the active handoff even though the
                //  commit has already recorded the same handoff as completed.
                //  Only a later duplicate, after the active handoff is gone, is
                //  the idempotent no-op.
                if (!handoffMatches && completedHandoffMatches)
                    return true;
                routedKey = key;
                drainRuntime = ReleaseSealOnLane(key, entry, entry);
                return true;
            })
            .ConfigureAwait(false);
        if (unsealed)
            await StartHeldDrainAsync(drainRuntime, routedKey).ConfigureAwait(false);
        return unsealed;
    }

    public ValueTask<ZLinkSessionRouteCommitResult> CommitRouteAsync(
        ZLinkSessionRouteCommit request
    ) =>
        _lane.RunAsync(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(request.ActorId, request.BindingToken);
            if (!TryGetEntry(key, out var entry))
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_refused actor={request.ActorId} entry=false binding=false object=false session_owner=false high_water=false route=false handoff=false completed=false"
                );
                return new ZLinkSessionRouteCommitResult(false, 0);
            }

            var bindingMatches = entry.BindingGeneration == request.BindingGeneration;
            var objectMatches = entry.ObjectGeneration == request.ObjectGeneration;
            var sessionOwnerMatches =
                entry.SessionOwnerNodeGeneration == request.SessionOwnerNodeGeneration;
            if (!bindingMatches || !objectMatches || !sessionOwnerMatches)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_refused actor={request.ActorId} entry=true binding={bindingMatches} object={objectMatches} session_owner={sessionOwnerMatches} high_water=false current_high_water={entry.AcceptedHighWater} request_high_water={request.AcceptedHighWater}"
                );
                return new ZLinkSessionRouteCommitResult(false, entry.AcceptedHighWater);
            }

            var targetRouteCreated = ZLinkSessionBindingRoute.TryCreate(
                request.TargetActor,
                request.TargetMeshName,
                request.TargetNodeGeneration,
                request.TargetAuthorityOwnerGeneration,
                request.TargetOwnerLeaseGeneration,
                out var targetRoute
            );
            var targetObjectMatches =
                targetRouteCreated && targetRoute.Ref.ObjectGeneration == request.ObjectGeneration;
            var authorityOrderMatches =
                request.TargetAuthorityOwnerGeneration > request.PreviousAuthorityOwnerGeneration;
            if (!targetRouteCreated || !targetObjectMatches || !authorityOrderMatches)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_refused actor={request.ActorId} entry=true binding=true object=true session_owner=true high_water=true target_route={targetRouteCreated} target_object={targetObjectMatches} authority_order={authorityOrderMatches}"
                );
                return new ZLinkSessionRouteCommitResult(false, entry.AcceptedHighWater);
            }

            var completedHandoffMatches = string.Equals(
                entry.CompletedRelocationHandoffId,
                request.HandoffId,
                StringComparison.Ordinal
            );
            // A completion retry can race with frames accepted after the first
            // commit. The target route and completed handoff are the durable
            // idempotency key; the returned high-water may therefore be newer
            // than the retried request. A different handoff still requires the
            // exact high-water fence below.
            if (
                entry.Route == targetRoute
                && completedHandoffMatches
                && entry.AcceptedHighWater >= request.AcceptedHighWater
            )
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_idempotent actor={request.ActorId} ack=true completed=true handoff={request.HandoffId} current_high_water={entry.AcceptedHighWater} request_high_water={request.AcceptedHighWater}"
                );
                return new ZLinkSessionRouteCommitResult(true, entry.AcceptedHighWater);
            }

            var highWaterMatches = entry.AcceptedHighWater == request.AcceptedHighWater;
            if (!highWaterMatches)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_refused actor={request.ActorId} entry=true binding=true object=true session_owner=true high_water=false current_high_water={entry.AcceptedHighWater} request_high_water={request.AcceptedHighWater}"
                );
                return new ZLinkSessionRouteCommitResult(false, entry.AcceptedHighWater);
            }

            if (entry.Route == targetRoute)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_idempotent actor={request.ActorId} ack={completedHandoffMatches} completed={completedHandoffMatches} handoff={request.HandoffId}"
                );
                return new ZLinkSessionRouteCommitResult(
                    completedHandoffMatches,
                    entry.AcceptedHighWater
                );
            }

            var previousRouteMatches = entry.Route.MatchesFence(
                request.ActorId,
                request.ObjectGeneration,
                request.PreviousAuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary(
                    request.PreviousMeshName,
                    nameof(request.PreviousMeshName)
                ),
                request.PreviousTargetNodeGeneration,
                request.PreviousOwnerLeaseGeneration
            );
            var handoffMatches = string.Equals(
                entry.RelocationHandoffId,
                request.HandoffId,
                StringComparison.Ordinal
            );
            if (!previousRouteMatches || !handoffMatches)
            {
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"route_commit_refused actor={request.ActorId} entry=true binding=true object=true session_owner=true high_water=true previous_route={previousRouteMatches} handoff={handoffMatches} completed={string.Equals(entry.CompletedRelocationHandoffId, request.HandoffId, StringComparison.Ordinal)} current_authority={entry.AuthorityOwnerGeneration} request_previous_authority={request.PreviousAuthorityOwnerGeneration} current_node={entry.TargetNodeGeneration} request_previous_node={request.PreviousTargetNodeGeneration}"
                );
                return new ZLinkSessionRouteCommitResult(false, entry.AcceptedHighWater);
            }

            StoreEntry(
                key,
                entry with
                {
                    Route = targetRoute,
                    CompletedRelocationHandoffId = request.HandoffId,
                }
            );
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"route_commit_accepted actor={request.ActorId} handoff={request.HandoffId} high_water={entry.AcceptedHighWater}"
            );
            return new ZLinkSessionRouteCommitResult(true, entry.AcceptedHighWater);
        });

    public ValueTask<ZLinkSessionBindingEntry?> GetBindingAsync(
        string actorId,
        string bindingToken
    ) =>
        _lane.RunAsync<ZLinkSessionBindingEntry?>(() =>
        {
            return TryGetEntry(
                ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken),
                out var entry
            )
                ? entry
                : null;
        });

    public ValueTask<ZLinkSessionBindingRoute?> GetRouteAsync(ZLinkSessionActor actorRef) =>
        _lane.RunAsync<ZLinkSessionBindingRoute?>(() =>
        {
            if (
                FindEntryForSession(
                    ZLinkActorId.FromBoundary(actorRef.ActorId, nameof(actorRef.ActorId)),
                    actorRef.Context
                )
                    is { } entry
                && ReferenceEquals(entry.ActorRef, actorRef)
            )
            {
                return entry.Route;
            }
            return null;
        });

    public ValueTask<ZLinkSessionBindingEntry?> UnbindAsync(
        string actorId,
        ZLinkSessionContext context,
        string bindingToken
    ) =>
        _lane.RunAsync<ZLinkSessionBindingEntry?>(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            if (_pending.TryGetValue(actorId, out var attempts))
            {
                foreach (var attempt in attempts.Values)
                    if (
                        ReferenceEquals(attempt.Context, context)
                        && attempt.MatchesToken(bindingToken)
                    )
                        attempt.Abort();
            }
            var existing = FindEntryForSession(key.ActorId, context);
            if (
                existing is not null
                && string.Equals(existing.BindingToken, bindingToken, StringComparison.Ordinal)
            )
            {
                CancelCanonicalSealTimeout(key);
                RemoveEntry(key, existing, ZLinkMessageFlowReason.StaleTarget);
                DropHeldRelays(key, ZLinkMessageFlowReason.StaleTarget);
                existing.DrainSignal?.TrySetResult();
                existing.RouteAvailableSignal?.TrySetResult();
                return existing;
            }
            return null;
        });

    public ValueTask<ZLinkSessionContext?> GetContextAsync(string actorId, string bindingToken) =>
        _lane.RunAsync<ZLinkSessionContext?>(() =>
        {
            var key = ZLinkSessionBindingKey.FromBoundary(actorId, bindingToken);
            if (TryGetEntry(key, out var entry))
            {
                return entry.Context;
            }

            return null;
        });

    private ZLinkSessionBindingEntry? FindEntryForSession(
        ZLinkActorId actorId,
        ZLinkSessionContext context
    )
    {
        if (
            TryGetCurrentEntry(actorId, out var current)
            && ReferenceEquals(current.Context, context)
        )
            return current;
        if (_entries.TryGetValue(actorId, out var bindings))
            return bindings.Retired.FirstOrDefault(entry =>
                ReferenceEquals(entry.Context, context)
            );
        return null;
    }

    public ValueTask<ZLinkSessionBindingEntry?> GetEntryForSessionAsync(
        string actorId,
        ZLinkSessionContext context
    ) =>
        _lane.RunAsync(() =>
            FindEntryForSession(ZLinkActorId.FromBoundary(actorId, nameof(actorId)), context)
        );

    public ValueTask<ZLinkSessionContext?> GetContextAsync(ZLinkSessionOutboundTenure tenure) =>
        _lane.RunAsync(() =>
        {
            var actorId = ZLinkActorId.FromBoundary(tenure.ActorId, nameof(tenure.ActorId));
            return
                TryGetCurrentEntry(actorId, out var entry) && MatchesOutboundTenure(entry, tenure)
                ? entry.Context
                : null;
        });

    internal async ValueTask CloseCurrentAsync(
        ZLinkServiceWireCodec.RequestSourceFence? sessionOwner,
        Pb.BoundSessionClose request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Admission and the start of close share the binding aggregate's turn.
        // The returned terminal excludes disconnect callbacks and their cleanup.
        Task? queuedClose = null;
        await _lane
            .RunAsync(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                var session = request.Session;
                var sessionOwnerNodeRid = RoutingId.From(session.SessionOwnerNodeRid.Span);
                if (
                    sessionOwner is not { } owner
                    || !owner.IdentifiesSessionOwner(
                        sessionOwnerNodeRid,
                        session.SessionOwnerNodeGeneration,
                        session.SessionOwnerId,
                        session.SessionOwnerLeaseGeneration
                    )
                )
                    throw BindingEgressFailure(ZLinkMessageFlowReason.StaleTarget);

                var actorId = ZLinkActorId.FromBoundary(request.ActorId, nameof(request));
                var sessionRid = RoutingId.From(session.SessionRid.Span);
                if (
                    TryGetCurrentEntry(actorId, out var entry)
                    && entry.ObjectGeneration == request.ActorObjectGeneration
                    && entry.BindingGeneration == session.RetiredBindingGeneration
                    && entry.SessionOwnerNodeRid == sessionOwnerNodeRid
                    && entry.SessionOwnerNodeGeneration == session.SessionOwnerNodeGeneration
                    && entry.ActorRef.SessionRid == sessionRid
                )
                {
                    queuedClose = Submit(entry);
                    return;
                }
                var key = new ZLinkSessionPushIdentity(
                    request.ActorId,
                    request.ActorObjectGeneration,
                    session.RetiredBindingGeneration
                );
                if (FindPending(key) is not { } attempt || !attempt.Matches(owner, sessionRid))
                    throw BindingEgressFailure(ZLinkMessageFlowReason.StaleTarget);
                var completion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                attempt.Hold(Submit, completion: completion);
                queuedClose = completion.Task;
            })
            .ConfigureAwait(false);
        await queuedClose!.WaitAsync(cancellationToken).ConfigureAwait(false);

        Task Submit(ZLinkSessionBindingEntry entry) =>
            QueueBindingEgress(
                entry,
                async () =>
                {
                    if (!cancellationToken.IsCancellationRequested)
                        await entry.Context.CloseAsync().ConfigureAwait(false);
                }
            );
    }

    internal async ValueTask UnbindCurrentAsync(
        ZLinkServiceWireCodec.RequestSourceFence? sessionOwner,
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        Task? queuedUnbound = null;
        await _lane
            .RunAsync(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                var session = request.Session;
                var sessionOwnerNodeRid = RoutingId.From(session.SessionOwnerNodeRid.Span);
                if (
                    sessionOwner is not { } owner
                    || !owner.IdentifiesSessionOwner(
                        sessionOwnerNodeRid,
                        session.SessionOwnerNodeGeneration,
                        session.SessionOwnerId,
                        session.SessionOwnerLeaseGeneration
                    )
                )
                    return;

                var actorId = ZLinkActorId.FromBoundary(request.ActorId, nameof(request));
                var sessionRid = RoutingId.From(session.SessionRid.Span);
                if (
                    TryGetCurrentEntry(actorId, out var entry)
                    && entry.ObjectGeneration == request.ActorObjectGeneration
                    && entry.BindingGeneration == session.RetiredBindingGeneration
                    && entry.SessionOwnerNodeRid == sessionOwnerNodeRid
                    && entry.SessionOwnerNodeGeneration == session.SessionOwnerNodeGeneration
                    && entry.ActorRef.SessionRid == sessionRid
                )
                {
                    queuedUnbound = Submit(entry);
                    return;
                }
                var key = new ZLinkSessionPushIdentity(
                    request.ActorId,
                    request.ActorObjectGeneration,
                    session.RetiredBindingGeneration
                );
                if (FindPending(key) is not { } attempt || !attempt.Matches(owner, sessionRid))
                    return;
                var completion = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                attempt.Hold(Submit, completion: completion);
                queuedUnbound = completion.Task;
            })
            .ConfigureAwait(false);
        if (queuedUnbound is not null)
        {
            try
            {
                await queuedUnbound.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException)
            {
                // Pending bind failed or binding ended before 57 ran; §5 drops 57 silently.
            }
        }

        Task Submit(ZLinkSessionBindingEntry entry)
        {
            var bindingKey = new ZLinkSessionBindingKey(
                ZLinkActorId.FromBoundary(entry.ActorRef.ActorId, nameof(entry)),
                entry.BindingToken
            );
            var task = QueueBindingEgress(
                entry,
                async () =>
                {
                    try
                    {
                        if (!cancellationToken.IsCancellationRequested)
                            await entry
                                .Context.SendActorUnboundAsync(entry.ActorRef.Slot)
                                .ConfigureAwait(false);
                    }
                    finally
                    {
                        await _lane
                            .RunAsync(() =>
                            {
                                RemoveEntryForDestroy(bindingKey, entry);
                                DropHeldRelays(bindingKey, ZLinkMessageFlowReason.TargetClosed);
                                entry.DrainSignal?.TrySetResult();
                                entry.RouteAvailableSignal?.TrySetResult();
                            })
                            .ConfigureAwait(false);
                    }
                }
            );
            return task;
        }
    }

    public ValueTask<ZLinkSessionBindingEntry?> GetExactRetiredBindingAsync(
        string actorId,
        RoutingId sessionOwnerNodeRid,
        RoutingId sessionRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        ulong bindingGeneration
    ) =>
        _lane.RunAsync(() =>
            GetExactRetiredBinding(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                sessionOwnerNodeRid,
                sessionRid,
                sessionOwnerNodeGeneration,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                bindingGeneration
            )
        );

    internal ValueTask<ZLinkSessionBindingEntry?> GetExactRetiredBindingAsync(
        ZLinkActorId actorId,
        RoutingId sessionOwnerNodeRid,
        RoutingId sessionRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        ulong bindingGeneration
    ) =>
        _lane.RunAsync(() =>
            GetExactRetiredBinding(
                actorId,
                sessionOwnerNodeRid,
                sessionRid,
                sessionOwnerNodeGeneration,
                sessionOwnerId,
                sessionOwnerLeaseGeneration,
                bindingGeneration
            )
        );

    internal ValueTask<(
        ZLinkSessionContext? Context,
        ZLinkSessionPushIdentity? Pending
    )> RetireSessionAsync(ZLinkServiceWireCodec.BoundSessionReplacedRecord record) =>
        _lane.RunAsync(() =>
        {
            var actor = record.ActorAuthority;
            var session = record.RetiredSession;
            var key = new ZLinkSessionPushIdentity(
                actor.ActorId,
                actor.ObjectGeneration,
                session.RetiredBindingGeneration
            );
            var owner = new ZLinkServiceWireCodec.RequestSourceFence(
                session.SessionOwnerId,
                session.SessionOwnerLeaseGeneration,
                session.SessionOwnerNodeRid,
                session.SessionOwnerNodeGeneration
            );
            if (FindPending(key) is { } attempt && attempt.Matches(owner, session.SessionRid))
            {
                attempt.Abort();
                return (attempt.Context, (ZLinkSessionPushIdentity?)key);
            }
            if (
                _retiredAttempts.TryGetValue(key, out var retired)
                && retired.Owner == owner
                && retired.Context.RoutingId == session.SessionRid
            )
            {
                RemoveRetiredAttempt(key);
                return (retired.Context, (ZLinkSessionPushIdentity?)key);
            }
            var entry = GetExactRetiredBinding(
                ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor.ActorId)),
                session.SessionOwnerNodeRid,
                session.SessionRid,
                session.SessionOwnerNodeGeneration,
                session.SessionOwnerId,
                session.SessionOwnerLeaseGeneration,
                session.RetiredBindingGeneration
            );
            return (entry?.Context, (ZLinkSessionPushIdentity?)null);
        });

    internal ValueTask<bool> IsRetiredSessionAsync(
        ZLinkActorId actorId,
        ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession session,
        ZLinkSessionContext context,
        ZLinkSessionPushIdentity? pending
    ) =>
        _lane.RunAsync(() =>
        {
            if (pending is { } key)
            {
                // Only publication on the same physical session supersedes its close.
                return key.ActorId == actorId.Value
                    && key.ExpectedBindingGeneration == session.RetiredBindingGeneration
                    && context.RoutingId == session.SessionRid
                    && !HasPublishedSuccessor(actorId, session.SessionRid);
            }

            var binding = GetExactRetiredBinding(
                actorId,
                session.SessionOwnerNodeRid,
                session.SessionRid,
                session.SessionOwnerNodeGeneration,
                session.SessionOwnerId,
                session.SessionOwnerLeaseGeneration,
                session.RetiredBindingGeneration
            );
            return ReferenceEquals(binding?.Context, context);
        });

    private bool HasPublishedSuccessor(ZLinkActorId actorId, RoutingId sessionRid) =>
        _entries.TryGetValue(actorId, out var bindings)
        && bindings.Entries.Any(entry => entry.ActorRef.SessionRid == sessionRid);

    private ZLinkSessionBindingEntry? GetExactRetiredBinding(
        ZLinkActorId actorId,
        RoutingId sessionOwnerNodeRid,
        RoutingId sessionRid,
        ulong sessionOwnerNodeGeneration,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        ulong bindingGeneration
    )
    {
        if (
            !_entries.TryGetValue(actorId, out var bindings)
            || bindings.Entries.FirstOrDefault(candidate =>
                candidate.ActorRef.SessionRid == sessionRid
                && candidate.SessionOwnerNodeGeneration == sessionOwnerNodeGeneration
            )
                is not { } entry
            || entry.BindingGeneration != bindingGeneration
            || entry.SessionOwnerNodeRid != sessionOwnerNodeRid
            || !string.Equals(entry.SessionOwnerId, sessionOwnerId, StringComparison.Ordinal)
            || entry.SessionOwnerLeaseGeneration != sessionOwnerLeaseGeneration
        )
            return null;
        return entry;
    }

    public ValueTask<IReadOnlyCollection<IZLinkSessionActor>> SnapshotActorsAsync(
        ZLinkSessionContext context
    ) =>
        _lane.RunAsync<IReadOnlyCollection<IZLinkSessionActor>>(() =>
        {
            return Entries
                .Where(entry => ReferenceEquals(entry.Context, context))
                .Select(static entry => (IZLinkSessionActor)entry.ActorRef)
                .ToArray();
        });

    public ValueTask<ZLinkSessionActor?> FindActorAsync(
        ZLinkSessionContext context,
        string actorId
    ) =>
        _lane.RunAsync(() =>
        {
            var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
            return
                TryGetCurrentEntry(actorKey, out var entry)
                && ReferenceEquals(entry.Context, context)
                ? entry.ActorRef
                : null;
        });

    public ValueTask ResetGenerationAsync() =>
        _lane.RunAsync(() =>
        {
            foreach (var timeout in _canonicalSealTimeouts.Values)
                timeout.Cancellation.Cancel();
            _canonicalSealTimeouts.Clear();
            _canonicalSealResults.Clear();
            AbortPending(static _ => true);
            foreach (var entry in Entries)
            {
                FailPendingBindingEgress(entry, ZLinkMessageFlowReason.Shutdown);
                entry.Context.RetireActorSlot(entry);
                entry.DrainSignal?.TrySetResult();
                entry.RouteAvailableSignal?.TrySetResult();
            }
            foreach (var key in _heldRelays.Keys.ToArray())
                DropHeldRelays(key, ZLinkMessageFlowReason.Shutdown);
            _entries.Clear();
            _tombstones.Clear();
        });
}
