using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkSessionActorBindingRegistry(ZLinkFrameworkRuntime runtime)
{
    private ZLinkSessionContext? _context;
    private int _lastActorSlot;

    internal ushort ReserveSlot()
    {
        var slot = Interlocked.Increment(ref _lastActorSlot);
        if (slot <= ushort.MaxValue)
            return checked((ushort)slot);
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            "STREAM session Actor slot capacity is exhausted.",
            ZLinkRetryAdvice.DoNotRetry
        );
    }

    public IReadOnlyCollection<IZLinkSessionActor> BoundActors
    {
        get => _context is { } context ? runtime.SnapshotSessionActors(context) : [];
    }

    public async ValueTask<IZLinkSessionActor> BindAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        string bindingToken,
        ulong bindingGeneration,
        ulong authorityOwnerGeneration,
        string meshName,
        ulong targetNodeGeneration,
        ulong ownerLeaseGeneration,
        ulong sessionOwnerNodeGeneration,
        RoutingId sessionOwnerNodeRid,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration,
        CancellationToken cancellationToken,
        ZLinkSessionActorBindingTable.PendingBinding? attempt = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var actorId = actor.ActorId;
        if (string.IsNullOrWhiteSpace(actorId))
            throw new InvalidOperationException("Actor id must not be empty.");
        if (context.RoutingId is not { } sessionRid)
            throw new InvalidOperationException(
                "Actor session binding requires a stream routing id."
            );

        var binding = new ZLinkSessionActorBinding(actorId, sessionRid, bindingToken);
        var route = ZLinkSessionBindingRoute.Create(
            actor,
            meshName,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        var actorRef = new ZLinkSessionActor(
            context,
            actorId,
            binding.SessionRid,
            binding.BindingToken,
            slot: 0
        );

        _context ??= context;
        if (!ReferenceEquals(_context, context))
            throw new InvalidOperationException(
                "A session Actor registry cannot be shared by different sessions."
            );
        ValueTask announcement = default;
        _ = runtime.BindSessionActor(
            actorId,
            context,
            binding.BindingToken,
            actorRef,
            bindingGeneration,
            route,
            sessionOwnerNodeGeneration,
            sessionOwnerNodeRid,
            sessionOwnerId,
            sessionOwnerLeaseGeneration,
            _ =>
            {
                attempt?.Validate(
                    bindingGeneration,
                    new(
                        sessionOwnerId,
                        sessionOwnerLeaseGeneration,
                        sessionOwnerNodeRid,
                        sessionOwnerNodeGeneration
                    ),
                    sessionRid
                );
                actorRef.AssignSlot(ReserveSlot());
            },
            (bound, replaced) =>
            {
                List<ushort>? sameSessionUnboundSlots = null;
                foreach (var previous in replaced)
                {
                    if (ReferenceEquals(previous.Context, context))
                    {
                        sameSessionUnboundSlots ??= [];
                        sameSessionUnboundSlots.Add(previous.ActorRef.Slot);
                        continue;
                    }
                    ZLinkUnawaitedSubmit.Observe(
                        previous.Context.SendActorUnboundAsync(previous.ActorRef.Slot),
                        "retired actor unbound",
                        runtime.ErrorSink
                    );
                }
                announcement = bound.EgressLane.RunAsync(async () =>
                {
                    if (sameSessionUnboundSlots is not null)
                    {
                        foreach (var slot in sameSessionUnboundSlots)
                            await context.SendActorUnboundAsync(slot).ConfigureAwait(false);
                    }
                    await context.SendActorBoundAsync(bound).ConfigureAwait(false);
                });
                attempt?.Publish(bound);
            }
        );

        try
        {
            await announcement.ConfigureAwait(false);
        }
        catch (Exception announcementError)
        {
            try
            {
                await runtime
                    .UnbindSessionActorAsync(actorId, context, binding.BindingToken)
                    .ConfigureAwait(false);
            }
            catch (Exception cleanupError)
            {
                throw new AggregateException(
                    "STREAM Actor binding announcement and cleanup failed.",
                    announcementError,
                    cleanupError
                );
            }
            throw;
        }
        return actorRef;
    }

    public IZLinkSessionActor? FindActor(string actorId)
    {
        if (string.IsNullOrWhiteSpace(actorId))
            return null;

        return _context is { } context ? runtime.FindSessionActor(context, actorId) : null;
    }

    public ValueTask ReleaseAsync(
        ZLinkSessionContext context,
        ZLinkSessionActor actor,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();

        runtime.UnbindSessionActor(actor.ActorId, context, actor.BindingToken);
        return ValueTask.CompletedTask;
    }

    public async ValueTask CleanupAsync(
        ZLinkSessionContext context,
        CancellationToken cancellationToken,
        TimeSpan? remaining = null
    )
    {
        var snapshot = runtime.SnapshotSessionActors(context);
        if (snapshot.Count == 0)
            return;

        var actors = new ZLinkSessionActor[snapshot.Count];
        var actorIndex = 0;
        foreach (var actor in snapshot)
            actors[actorIndex++] = (ZLinkSessionActor)actor;
        //  A session that ends with no bound actors and one that never reached
        //  cleanup look the same from the outside.

        // The transport disconnect owns one fixed binding snapshot. Notify
        // every exact binding concurrently, but bound each callback by the
        // runtime deadline so one Actor cannot hold session cleanup.
        var exactBindings = new HashSet<(string, RoutingId, ulong, string)>();
        var notifications = new List<Task>(actors.Length);
        foreach (var actor in actors)
        {
            if (
                exactBindings.Add(
                    (
                        actor.ActorId,
                        actor.Ref.NodeRid,
                        actor.Ref.ObjectGeneration,
                        actor.BindingToken
                    )
                )
            )
                notifications.Add(NotifyBestEffortAsync(actor));
        }
        // Each operation observes its own result even after the lifecycle wait ends.
        // The request itself still uses the application's normal request timeout.
        var submitted = Task.WhenAll(notifications);
        var budget = remaining ?? runtime.Registration.DefaultRequestTimeout;
        if (!submitted.IsCompleted && budget > TimeSpan.Zero)
        {
            try
            {
                await submitted.WaitAsync(budget, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Shutdown stops waiting while each notification observes its own result.
            }
            catch (TimeoutException)
            {
                // A pending notification is not a failed submission.
            }
        }
        if (submitted.IsCompleted)
            await submitted.ConfigureAwait(false);

        // Tombstones are always removed, including callback failure, timeout,
        // and a concurrent explicit notification of the same binding.
        foreach (var actor in actors)
        {
            runtime.UnbindSessionActor(actor.ActorId, context, actor.BindingToken);
        }

        return;

        async Task NotifyBestEffortAsync(ZLinkSessionActor actor)
        {
            try
            {
                await actor.NotifyDisconnectedAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (ZLinkFrameworkException failure)
                when (failure.Kind == ZLinkFrameworkErrorKind.ShuttingDown
                    && runtime.DrainAdmission.IsSealedForShutdown
                )
            {
                // The runtime ended the pending disconnect request.
            }
            catch (Exception failure)
            {
                // Cleanup is all-settled. The exact binding token prevents a
                // stale or duplicate notification from affecting a replacement.
                // Settling quietly also hides a notification that never reached
                // the Actor's owner node, which leaves a binding whose session
                // is gone, so the drop is a traced one (spec 26 §2.1).
                if (runtime.Flow.DispatchErrorsEnabled)
                    runtime.Flow.TraceDispatchError(
                        new ZLinkDispatchFailure(
                            ZLinkDispatchErrorSurface.StreamSession,
                            ZLinkDispatchMessageKind.Send,
                            ZLinkDispatchErrorReporter.ReasonFrom(failure),
                            ZLinkDispatchErrorAction.Drop,
                            null,
                            ActorId: actor.ActorId,
                            StreamSessionId: context.SessionId,
                            Exception: failure
                        )
                    );
            }
        }
    }
}

internal readonly record struct ZLinkSessionActorBinding(
    string ActorId,
    RoutingId SessionRid,
    string BindingToken
);
