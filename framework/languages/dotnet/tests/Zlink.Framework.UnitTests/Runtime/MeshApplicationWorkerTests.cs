using System.Collections.Concurrent;
using System.Reflection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class MeshApplicationWorkerTests
{
    [Fact]
    public async Task SourceStoreWaits_DoNotBlockCompletionOrReorderOwnerRecords()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "source-progress");
        var rid = RoutingId.From("source-progress-node");
        node.SetRoutingId(rid);
        node.Start();
        var table = new ZLinkMeshCompletionTable();
        await using var pump = new ZLinkMeshDispatchPump(node, table);
        var store = DispatchProxy.Create<IZLinkLocationRepository, WaitingSourceStore>();
        var waiting = (WaitingSourceStore)(object)store;
        var options = new ZLinkLocationOptions();
        var leases = new ZLinkOwnerLeaseTracker(store, options);
        var workerCount = ZLinkMeshDispatchPump.ApplicationWorkerCount;
        var joinedAcceptance = new JoinedReadAcceptance(
            new ZLinkRequestSourceFenceResolver(
                new ZLinkStoreLocationResolvers(store, leases, options: options),
                leases,
                "source-progress"
            ),
            workerCount
        );
        pump.SetRequestSourceAcceptance(joinedAcceptance);
        var started = new TaskCompletionSource<ZLinkBackendRouteReceived>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                started.TrySetResult(Assert.Single(records));
                return ValueTask.CompletedTask;
            }
        );
        var order = new ConcurrentQueue<byte>();
        var delivered = Signal();
        for (var owner = 0; owner < workerCount; owner++)
        {
            var spotId = $"source-owner-{owner}";
            var target = (ZLinkManagedSpot)node.GetOrCreateSpot(spotId, out _);
            var state = pump.RegisterSpot(spotId, target);
            var firstOwner = owner == 0;
            pump.SetDispatchHandler(
                spotId,
                _ =>
                {
                    while (state.Routes.TryDequeue(out var record))
                        using (record)
                            if (firstOwner)
                            {
                                order.Enqueue(record.Parts[0].ToArray()[0]);
                                if (order.Count == 2)
                                    delivered.TrySetResult();
                            }
                    return (ValueTask.CompletedTask, null);
                }
            );
        }
        pump.EnsureStarted();
        using var payload = Message.From(new byte[] { 0 });
        Assert.Equal(
            SubmitResult.Ok,
            node.RequestToNode(rid, [payload], out var operation, TimeSpan.FromSeconds(5))
        );
        var completed = new TaskCompletionSource<RequestResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            table.Register(
                operation,
                (record, parts) =>
                {
                    foreach (var part in parts)
                        part.Dispose();
                    completed.TrySetResult((RequestResult)record.TerminalResult);
                }
            )
        );
        using var request = await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            for (var owner = 0; owner < workerCount; owner++)
            {
                var spotId = $"source-owner-{owner}";
                var spot = node.GetOrCreateSpot(spotId, out _);
                Assert.Equal(
                    SubmitResult.Ok,
                    spot.SendToSpot(rid, spotId, spot.LifecycleGeneration, [payload])
                );
            }
            await waiting.AllWorkersReading.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await joinedAcceptance.AllJoined.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var firstSpot = node.GetOrCreateSpot("source-owner-0", out _);
            using var next = Message.From(new byte[] { 1 });
            Assert.Equal(
                SubmitResult.Ok,
                firstSpot.SendToSpot(rid, "source-owner-0", firstSpot.LifecycleGeneration, [next])
            );
            Assert.Empty(order);
            Assert.Equal(SubmitResult.Ok, request.Reply(request.Parts));
            // Check progress before the Store's existing five-second read deadline.
            Assert.Equal(RequestResult.Ok, await completed.Task.WaitAsync(TimeSpan.FromSeconds(4)));
            Assert.False(waiting.Release.Task.IsCompleted);
            Assert.Equal(1, Volatile.Read(ref waiting.Reads));
            waiting.Release.TrySetResult();
            await delivered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new byte[] { 0, 1 }, order);
        }
        finally
        {
            waiting.Release.TrySetResult();
        }
    }

    private sealed class JoinedReadAcceptance(
        IZLinkBackendRequestSourceAcceptance inner,
        int expectedWaiters
    ) : IZLinkBackendRequestSourceAcceptance
    {
        private int _joined;
        internal TaskCompletionSource AllJoined { get; } = Signal();

        public bool UsesRememberedPeerOwners => inner.UsesRememberedPeerOwners;

        public ZLinkServiceWireCodec.RequestSourceFence? TryGetRemembered(
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration
        ) => inner.TryGetRemembered(sourceNodeRid, sourceNodeGeneration);

        public ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            var pending = inner.AcceptAsync(
                polled,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
            if (!pending.IsCompleted && Interlocked.Increment(ref _joined) == expectedWaiters)
                AllJoined.TrySetResult();
            return pending;
        }
    }

    public class WaitingSourceStore : DispatchProxy
    {
        internal readonly TaskCompletionSource AllWorkersReading = Signal();
        internal readonly TaskCompletionSource Release = Signal();
        internal int Reads;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name != nameof(IZLinkLocationRepository.ListMeshNodesAsync))
                throw new NotSupportedException(targetMethod?.Name);
            if (Interlocked.Increment(ref Reads) == 1)
                AllWorkersReading.TrySetResult();
            return ReadAsync((CancellationToken)args![^1]!);
        }

        private async ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ReadAsync(
            CancellationToken cancellationToken
        )
        {
            await Release.Task.WaitAsync(cancellationToken);
            return new([], null);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalRequests_PreserveSubmissionOrderAcrossPermitWait(bool actorRequest)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-order",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("local-order-node");
        node.SetRoutingId(rid);
        node.Start();
        using var held = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var spot = node.GetOrCreateSpot("local-spot", out _);
        var actor = node.CreateActor("local-actor");
        using var payload = Message.From(new byte[16]);
        var submitted = new MeshOperationId[64];
        var readable = System.Threading.Channels.Channel.CreateUnbounded<MeshReadyDomains>();
        node.SetReadyHandler(domains =>
        {
            readable.Writer.TryWrite(domains);
            return MeshReadyDomains.None;
        });
        for (var index = 0; index < submitted.Length; index++)
        {
            Assert.Equal(
                SubmitResult.Ok,
                actorRequest
                    ? node.RequestToActor(
                        actor,
                        [payload],
                        out submitted[index],
                        TimeSpan.FromSeconds(5)
                    )
                    : node.RequestToSpot(
                        "",
                        rid,
                        "local-spot",
                        spot.LifecycleGeneration,
                        [payload],
                        out submitted[index],
                        TimeSpan.FromSeconds(5),
                        SendFlags.None,
                        default
                    )
            );
        }
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
        held.Dispose();
        var receivedIds = new List<MeshOperationId>();
        while (receivedIds.Count < submitted.Length)
        {
            await readable.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            using var ready = new MeshReadyBatch();
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                Assert.True(claim.Receive(received, RecvFlags.DontWait));
                for (var record = 0; record < received.Count; record++)
                {
                    if (
                        received[record].Kind
                        == (actorRequest ? MeshRecordKind.ActorRequest : MeshRecordKind.SpotRequest)
                    )
                        receivedIds.Add(received[record].OperationId);
                    received.GetApplicationJobAdmission(record)!.Dispose();
                }
            }
        }
        Assert.Equal(submitted, receivedIds);
        Assert.Equal(0UL, jobs.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalRequests_DoNotPublishWithoutSharedPermit(bool actorRequest)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-admission",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("local-admission-node");
        node.SetRoutingId(rid);
        node.Start();
        using var held = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var spot = node.GetOrCreateSpot("local-spot", out _);
        var actor = node.CreateActor("local-actor");
        var initialMessages = node.Status().PendingApplicationMessages;
        using var payload = Message.From(new byte[16]);
        for (var index = 0; index < 4; index++)
        {
            var submitted = actorRequest
                ? node.RequestToActor(actor, [payload], out _, TimeSpan.FromMilliseconds(100))
                : node.RequestToSpot(
                    "",
                    rid,
                    "local-spot",
                    spot.LifecycleGeneration,
                    [payload],
                    out _,
                    TimeSpan.FromMilliseconds(100),
                    SendFlags.None,
                    default
                );
            Assert.Equal(SubmitResult.Ok, submitted);
        }
        Assert.Equal(initialMessages, node.Status().PendingApplicationMessages);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalRequestTerminal_RemovesPermitWaiterBeforePublication(bool cancel)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-terminal",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("local-terminal-node");
        node.SetRoutingId(rid);
        node.Start();
        var spot = node.GetOrCreateSpot("local-spot", out _);
        using var held = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var payload = Message.From(new byte[16]);
        using var cancellation = new CancellationTokenSource();
        var requests = Enumerable
            .Range(0, 4)
            .Select(_ =>
                node.RequestToSpotDirectAsync(
                        "",
                        rid,
                        "local-spot",
                        spot.LifecycleGeneration,
                        [payload],
                        SendFlags.None,
                        default,
                        cancel ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(100),
                        cancellation.Token
                    )
                    .AsTask()
            )
            .ToArray();
        if (cancel)
            cancellation.Cancel();
        foreach (var request in requests)
        {
            if (cancel)
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
            else
                await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() => request);
        }
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
        Assert.Equal(0UL, jobs.GetStatus().CapacityWaiters);
        Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);
        held.Dispose();
        using var next = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalRequestTerminal_ContinuationObservesReleasedAdmission(bool cancel)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-terminal",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("local-terminal-node");
        node.SetRoutingId(rid);
        node.Start();
        var spot = node.GetOrCreateSpot("local-spot", out _);
        using var held = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var payload = Message.From(new byte[16]);
        using var cancellation = new CancellationTokenSource();
        var request = node.RequestToSpotDirectAsync(
                "",
                rid,
                "local-spot",
                spot.LifecycleGeneration,
                [payload],
                SendFlags.None,
                default,
                cancel ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(100),
                cancellation.Token
            )
            .AsTask();
        var observed = request.ContinueWith(
            _ => jobs.GetStatus(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        Assert.Equal(1UL, jobs.GetStatus().CapacityWaiters);
        if (cancel)
            cancellation.Cancel();
        if (cancel)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        else
            await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() => request);
        var atPublication = await observed;
        Assert.Equal(0UL, atPublication.CapacityWaiters);
        Assert.Equal(1UL, atPublication.PermitsInUse);
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
        Assert.Equal(0UL, jobs.GetStatus().CapacityWaiters);
        Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);
        held.Dispose();
        using var next = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(0UL, node.Status().PendingApplicationMessages);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task QueuedLocalRequestTerminal_ContinuationObservesReleasedAdmission(bool cancel)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var operationLane = new ZLinkStateLane();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-terminal",
            applicationJobQueue: jobs,
            operationLane: operationLane
        );
        var rid = RoutingId.From("local-terminal-node");
        node.SetRoutingId(rid);
        node.Start();
        var spot = node.GetOrCreateSpot("local-spot", out _);
        using var payload = Message.From(new byte[16]);
        using var cancellation = new CancellationTokenSource();
        var request = node.RequestToSpotDirectAsync(
                "",
                rid,
                "local-spot",
                spot.LifecycleGeneration,
                [payload],
                SendFlags.None,
                default,
                cancel ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(100),
                cancellation.Token
            )
            .AsTask();
        var observed = request.ContinueWith(
            _ => jobs.GetStatus(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);
        // The grant posts to the operation lane; observe acceptance before ending the caller.
        await operationLane.RunAsync(() => { });
        Assert.Equal(1UL, node.Status().PendingApplicationMessages);
        if (cancel)
            cancellation.Cancel();
        if (cancel)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        else
            await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() => request);
        var atPublication = await observed;
        Assert.Equal(0UL, atPublication.CapacityWaiters);
        Assert.Equal(0UL, atPublication.PermitsInUse);
        // Caller termination returns admission while the accepted payload keeps its FIFO position (§9).
        Assert.Equal(1UL, node.Status().PendingApplicationMessages);
        Assert.Equal(0UL, jobs.GetStatus().CapacityWaiters);
        Assert.Equal(0UL, jobs.GetStatus().PermitsInUse);
        using var next = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(1UL, node.Status().PendingApplicationMessages);
    }

    [Fact]
    public async Task LocalActorRecord_KeepsItsLocalPermitOriginThroughThePump()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-actor-origin",
            applicationJobQueue: jobs
        );
        node.SetRoutingId(RoutingId.From("local-actor-origin-node"));
        node.Start();
        var entrySpotId = ((ZLinkManagedSpot)node.EntrySpot()).SpotId;
        var actor = node.CreateActor("local-actor");
        await using var pump = new ZLinkMeshDispatchPump(
            node,
            new ZLinkMeshCompletionTable(),
            jobs
        );
        var origin = new TaskCompletionSource<ZLinkApplicationJobOrigin?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        pump.RegisterSpot(entrySpotId);
        pump.SetDispatchHandler(
            entrySpotId,
            info =>
            {
                if (
                    info.Event == ZLinkBackendSpotDispatchEvent.ActorReadable
                    && info.ActorParts is { } parts
                )
                {
                    origin.TrySetResult(info.ApplicationJobOrigin);
                    foreach (var part in parts)
                        part.Message.Dispose();
                    info.ActorPayloadOwner?.Dispose();
                }
                return (ValueTask.CompletedTask, null);
            }
        );
        pump.EnsureStarted();

        using var payload = Message.From(new byte[16]);
        Assert.Equal(SubmitResult.Ok, node.SendToActor(actor, [payload]));

        // The record entered the mailbox with a local publication permit, and
        // the queue accounts local backlog by that origin.
        Assert.Equal(
            ZLinkApplicationJobOrigin.Local,
            await origin.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        await pump.DisposeAsync();
        Assert.Equal(0UL, jobs.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task LocalRequest_UsesPublicationPermitUntilHandlerEntry()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "local-handler",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("local-handler-node");
        node.SetRoutingId(rid);
        node.Start();
        var spot = node.GetOrCreateSpot("local-spot", out _);
        var failures = new Failures();
        var runner = new ZLinkRuntimeTaskRunner(failures, CancellationToken.None);
        await using var pump = new ZLinkMeshDispatchPump(
            node,
            new ZLinkMeshCompletionTable(),
            jobs
        );
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var record in records)
                    record.Dispose();
                return ValueTask.CompletedTask;
            },
            runner
        );
        var handlerRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var state = pump.RegisterSpot("local-spot", (ZLinkManagedSpot)spot);
        pump.SetDispatchHandler("local-spot", info => (DispatchAsync(info), null));
        async ValueTask DispatchAsync(ZLinkBackendSpotDispatchInfo info)
        {
            Assert.True(state.Routes.TryDequeue(out var received));
            using (received)
            {
                Assert.NotNull(received.ApplicationJobAdmission);
                received.ApplicationJobAdmission.Dispose();
                Assert.Equal(0UL, jobs.GetStatus().QueuedApplicationJobs);
                await handlerRelease.Task;
                Assert.Equal(SubmitResult.Ok, received.Reply(received.Parts));
            }
        }
        using var held = await jobs.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var payload = Message.From(new byte[16]);
        pump.EnsureStarted();
        var request = ZLinkRequestAdmission.Run<ZLinkBackendRouteReceived>(admission =>
            node.RequestToSpotDirectAsync(
                "",
                rid,
                "local-spot",
                spot.LifecycleGeneration,
                [payload],
                SendFlags.None,
                default,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                requestAdmission: admission
            )
        );
        Assert.False(request.Admitted.IsCompleted);
        Assert.False(request.Reply.IsCompleted);
        held.Dispose();
        await request.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(request.Reply.IsCompleted);
        handlerRelease.SetResult();
        using var reply = await request.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(16, reply.Parts[0].Size);
        await pump.DisposeAsync();
        await runner.StopAsync();
        Assert.Empty(failures.Errors);
        Assert.Equal(0UL, jobs.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task SerialDrainReservation_UsesWorkerAndRetainsLifecycleOrdering()
    {
        var failures = new Failures();
        var runner = new ZLinkRuntimeTaskRunner(failures, CancellationToken.None);
        await using var serial = new ZLinkSerialExecutionQueue(
            runner,
            failures,
            CancellationToken.None
        );
        var events = new ConcurrentQueue<string>();
        var started = Signal();
        var release = Signal();
        var queued = Signal();
        var worker = runner.Run(
            "application-worker",
            async ct =>
            {
                var completion = serial.RunAsync(
                    async _ =>
                    {
                        events.Enqueue("first:start");
                        started.TrySetResult();
                        await release.Task;
                        events.Enqueue("first:end");
                    },
                    ct,
                    out var reservedDrain
                );
                Assert.NotNull(reservedDrain);
                Assert.False(started.Task.IsCompleted);
                _ = Assert.Single(runner.ActiveOnSupervisorLane);
                var drain = reservedDrain(ct);
                await started.Task;
                var second = serial.RunAsync(
                    _ =>
                    {
                        events.Enqueue("second");
                        return ValueTask.CompletedTask;
                    },
                    ct,
                    out var secondDrain
                );
                Assert.Null(secondDrain);
                var lifecycle = serial.RunLifecycleAsync(
                    _ =>
                    {
                        events.Enqueue("lifecycle");
                        return ValueTask.CompletedTask;
                    },
                    ct
                );
                _ = Assert.Single(runner.ActiveOnSupervisorLane);
                queued.TrySetResult();
                await Task.WhenAll(
                    drain.AsTask(),
                    completion.AsTask(),
                    second.AsTask(),
                    lifecycle.AsTask()
                );
            }
        );
        try
        {
            await queued.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new[] { "first:start" }, events.ToArray());
        }
        finally
        {
            release.TrySetResult();
        }
        await worker.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[] { "first:start", "first:end", "lifecycle", "second" }, events.ToArray());
        await runner.StopAsync();
        Assert.Empty(failures.Errors);
    }

    [Fact]
    public async Task WorkersPersistAcrossBatches_AndDrainSuspendedHandlersOnShutdown()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 128, 2, 128)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "workers",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("worker-node");
        node.SetRoutingId(rid);
        node.Start();
        var failures = new Failures();
        var runner = new ZLinkRuntimeTaskRunner(failures, CancellationToken.None);
        var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable(), jobs);
        var firstStarted = Signal();
        var secondStarted = Signal();
        var release = Signal();
        var returned = Signal();
        ZLinkBackendRouteReceived? first = null;
        var count = 0;
        pump.SetNodeRouteHandler(
            async (records, ct) =>
            {
                Assert.True(runner.IsCurrentExecution);
                foreach (var received in records)
                {
                    using (received)
                    {
                        if (received.ApplicationJobAdmission is { } admission)
                            admission.Dispose();
                        if (Interlocked.Increment(ref count) == 1)
                        {
                            first = received;
                            firstStarted.TrySetResult();
                            await release.Task;
                            returned.TrySetResult();
                        }
                        else
                        {
                            secondStarted.TrySetResult();
                        }
                    }
                }
            },
            runner
        );
        pump.EnsureStarted();
        // Registrations are stable until cancellation: no per-batch runner task.
        var workers = runner.ActiveOnSupervisorLane.ToArray();
        try
        {
            using var payload = Message.From(new byte[4096]);
            Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
            await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(workers.ToHashSet(), runner.ActiveOnSupervisorLane.ToHashSet());
            await AssertNoPermitsInUseAsync(jobs);
            Assert.Equal(4096, first!.Parts[0].Size);

            var stopped = pump.DisposeAsync().AsTask();
            Assert.False(stopped.IsCompleted);
            release.TrySetResult();
            await stopped.WaitAsync(TimeSpan.FromSeconds(5));
            await returned.Task;
            Assert.True(MessageTestAssertions.IsDisposed(first.Parts[0]));
            await runner.StopAsync();
            Assert.Empty(failures.Errors);
        }
        finally
        {
            release.TrySetResult();
            await pump.DisposeAsync();
        }
    }

    [Fact]
    public async Task SpotDispatchResults_RemainOwnedByPersistentWorkersUntilShutdown()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 128, 2, 128)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "workers",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("spot-worker-node");
        node.SetRoutingId(rid);
        node.Start();
        const string spotId = "spot-worker";
        var spot = node.GetOrCreateSpot(spotId, out _);
        var failures = new Failures();
        var runner = new ZLinkRuntimeTaskRunner(failures, CancellationToken.None);
        var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable(), jobs);
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var record in records)
                    record.Dispose();
                return ValueTask.CompletedTask;
            },
            runner
        );
        var state = pump.RegisterSpot(spotId, (ZLinkManagedSpot)spot);
        var firstStarted = Signal();
        var secondStarted = Signal();
        var release = Signal();
        ZLinkBackendRouteReceived? first = null;
        var count = 0;
        pump.SetDispatchHandler(spotId, info => (DispatchAsync(info), null));
        async ValueTask DispatchAsync(ZLinkBackendSpotDispatchInfo info)
        {
            Assert.Equal(ZLinkBackendSpotDispatchEvent.RouteReadable, info.Event);
            Assert.True(runner.IsCurrentExecution);
            Assert.True(state.Routes.TryDequeue(out var received));
            using (received)
            {
                if (received.ApplicationJobAdmission is { } admission)
                    admission.Dispose();
                if (Interlocked.Increment(ref count) == 1)
                {
                    first = received;
                    firstStarted.TrySetResult();
                    await release.Task;
                }
                else
                    secondStarted.TrySetResult();
            }
        }
        pump.EnsureStarted();
        var workers = runner.ActiveOnSupervisorLane.ToHashSet();
        try
        {
            using var payload = Message.From(new byte[4096]);
            Assert.Equal(
                SubmitResult.Ok,
                spot.SendToSpot(rid, spotId, spot.LifecycleGeneration, [payload])
            );
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                SubmitResult.Ok,
                spot.SendToSpot(rid, spotId, spot.LifecycleGeneration, [payload])
            );
            await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(workers, runner.ActiveOnSupervisorLane.ToHashSet());
            await AssertNoPermitsInUseAsync(jobs);
            Assert.Equal(4096, first!.Parts[0].Size);
            var stopped = pump.DisposeAsync().AsTask();
            Assert.False(stopped.IsCompleted);
            release.TrySetResult();
            await stopped.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(MessageTestAssertions.IsDisposed(first.Parts[0]));
            await runner.StopAsync();
            Assert.Empty(failures.Errors);
        }
        finally
        {
            release.TrySetResult();
            await pump.DisposeAsync();
        }
    }

    [Fact]
    public async Task BlockedNodeHandler_DoesNotOccupyAnotherChannelOwner()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "workers");
        await using var target = new ZLinkManagedMeshNode(context, "workers");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From("worker-source");
        var targetRid = RoutingId.From("worker-target");
        source.SetRoutingId(sourceRid);
        target.SetRoutingId(targetRid);
        source.SetBind($"inproc://worker-source-{suffix}");
        target.SetBind($"inproc://worker-target-{suffix}");
        target.AddChannel("independent");
        source.ConnectPeer($"inproc://worker-target-{suffix}", targetRid);
        var firstStarted = Signal();
        var secondStarted = Signal();
        using var release = new ManualResetEventSlim();
        await using var pump = new ZLinkMeshDispatchPump(target, new ZLinkMeshCompletionTable());
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var received in records)
                {
                    using (received)
                    {
                        if (received.ChannelName is null)
                        {
                            firstStarted.TrySetResult();
                            Assert.True(release.Wait(TimeSpan.FromSeconds(5)));
                        }
                        else
                            secondStarted.TrySetResult();
                    }
                }
                return ValueTask.CompletedTask;
            }
        );
        target.Start();
        source.Start();
        pump.EnsureStarted();
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (source.Status().AdmittedPeerCount != 1 || target.Status().AdmittedPeerCount != 1)
            {
                Assert.True(DateTime.UtcNow < deadline);
                await Task.Delay(1);
            }
            using var payload = Message.From(new byte[4096]);
            Assert.Equal(SubmitResult.Ok, source.SendToNode(targetRid, [payload]));
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                SubmitResult.Ok,
                source.SendToChannel("independent", [payload], SendFlags.None, default)
            );
            await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            release.Set();
        }
    }

    [Fact]
    public async Task AdmissionWake_ReleasesTheClaimBeforeAnotherWorkerConsumesIt()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 2, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "workers",
            applicationJobQueue: jobs
        );
        var rid = RoutingId.From("admission-worker");
        node.SetRoutingId(rid);
        node.Start();
        await using var pump = new ZLinkMeshDispatchPump(
            node,
            new ZLinkMeshCompletionTable(),
            jobs
        );
        var first = new TaskCompletionSource<ZLinkBackendRouteReceived>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var second = new TaskCompletionSource<ZLinkBackendRouteReceived>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var record in records)
                    (Interlocked.Increment(ref count) == 1 ? first : second).TrySetResult(record);
                return ValueTask.CompletedTask;
            }
        );
        using var payload = Message.From(new byte[4096]);
        Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
        Assert.Equal(SubmitResult.Ok, node.SendToNode(rid, [payload]));
        pump.EnsureStarted();
        using var firstRecord = await first.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (jobs.GetStatus().CapacityWaiters == 0)
        {
            Assert.True(DateTime.UtcNow < deadline);
            await Task.Delay(1);
        }
        Assert.False(second.Task.IsCompleted);
        firstRecord.ApplicationJobAdmission!.Dispose();
        using var secondRecord = await second.Task.WaitAsync(TimeSpan.FromSeconds(5));
        secondRecord.ApplicationJobAdmission!.Dispose();
        await AssertNoPermitsInUseAsync(jobs);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, true)]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, true)]
    [InlineData(true, false, true)]
    public async Task SameGatelessOwner_StartsNextRecordWhileSynchronousHandlerIsBlocked(
        bool channel,
        bool firstRequest,
        bool secondRequest
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "same-owner");
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 16, 2, 16)
        );
        await using var target = new ZLinkManagedMeshNode(
            context,
            "same-owner",
            applicationJobQueue: jobs
        );
        var endpoint = $"inproc://same-owner-{Guid.NewGuid():N}";
        var targetRid = RoutingId.From("same-owner-target");
        source.SetRoutingId(RoutingId.From("same-owner-source"));
        target.SetRoutingId(targetRid);
        target.SetBind(endpoint);
        target.AddChannel("same-owner-channel");
        source.ConnectPeer(endpoint, targetRid);
        var firstStarted = Signal();
        var secondStarted = Signal();
        using var release = new ManualResetEventSlim();
        var failures = new Failures();
        var runner = new ZLinkRuntimeTaskRunner(failures, CancellationToken.None);
        await using var pump = new ZLinkMeshDispatchPump(
            target,
            new ZLinkMeshCompletionTable(),
            jobs
        );
        pump.SetNodeRouteHandler(
            (records, _) =>
            {
                foreach (var received in records)
                {
                    using (received)
                    {
                        received.ApplicationJobAdmission!.Dispose();
                        var value = received.ApplicationPayloadView is { } view
                            ? view.GetSpan(0)[0]
                            : received.Parts[0].ToArray()[0];
                        if (value == 0)
                        {
                            firstStarted.TrySetResult();
                            Assert.True(release.Wait(TimeSpan.FromSeconds(10)));
                        }
                        else
                            secondStarted.TrySetResult();
                        if (received.CanReply)
                        {
                            using var reply = Message.From(new[] { value });
                            Assert.Equal(SubmitResult.Ok, received.Reply([reply]));
                        }
                    }
                }
                return ValueTask.CompletedTask;
            },
            runner
        );
        target.Start();
        source.Start();
        pump.EnsureStarted();
        var requests = new List<Task<ZLinkBackendRouteReceived>>();
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (source.Status().AdmittedPeerCount != 1 || target.Status().AdmittedPeerCount != 1)
            {
                Assert.True(DateTime.UtcNow < deadline);
                await Task.Delay(1);
            }
            Submit(0, firstRequest);
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Submit(1, secondRequest);
            // The first handler remains inside its synchronous call, without suspending.
            await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.False(release.IsSet);
            if (secondRequest)
            {
                using var reply = await requests[^1].WaitAsync(TimeSpan.FromSeconds(1));
                Assert.True(reply.ApplicationPayloadView.HasValue);
                Assert.Equal(1, reply.ApplicationPayloadView.Value.Count);
                Assert.Equal(
                    new byte[] { 1 },
                    reply.ApplicationPayloadView.Value.GetSpan(0).ToArray()
                );
                requests.RemoveAt(requests.Count - 1);
            }
            if (firstRequest)
                Assert.False(requests[0].IsCompleted);
            await AssertNoPermitsInUseAsync(jobs, () => target.Status().PendingApplicationMessages);
        }
        finally
        {
            release.Set();
        }
        foreach (var request in requests)
            using (var reply = await request.WaitAsync(TimeSpan.FromSeconds(5)))
            {
                Assert.True(reply.ApplicationPayloadView.HasValue);
                Assert.Equal(1, reply.ApplicationPayloadView.Value.Count);
                Assert.Equal(
                    new byte[] { 0 },
                    reply.ApplicationPayloadView.Value.GetSpan(0).ToArray()
                );
            }
        await pump.DisposeAsync();
        await runner.StopAsync();
        Assert.Empty(failures.Errors);

        void Submit(byte value, bool request)
        {
            using var payload = Message.From(new[] { value });
            if (request)
                requests.Add(
                    (
                        channel
                            ? source.RequestToChannelDirectAsync(
                                "",
                                "same-owner-channel",
                                [payload],
                                SendFlags.None,
                                default,
                                TimeSpan.FromSeconds(5),
                                CancellationToken.None
                            )
                            : source.RequestToNodeDirectAsync(
                                targetRid,
                                [payload],
                                SendFlags.None,
                                default,
                                TimeSpan.FromSeconds(5),
                                CancellationToken.None
                            )
                    ).AsTask()
                );
            else
                Assert.Equal(
                    SubmitResult.Ok,
                    channel
                        ? source.SendToChannel(
                            "same-owner-channel",
                            [payload],
                            SendFlags.None,
                            default
                        )
                        : source.SendToNode(targetRid, [payload])
                );
        }
    }

    // While the pump is live, its receive turn may hold a transient supply
    // reservation (reserve, non-blocking receive, release in finally), also for
    // a liveness probe. The check judges the values it waited for and does not
    // read them again. A permit still held once the pump is idle fails the
    // bounded wait, so the check keeps its meaning.
    private static async Task AssertNoPermitsInUseAsync(
        ZLinkApplicationJobQueue jobs,
        Func<ulong>? pendingApplicationMessages = null
    )
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        ulong permits;
        ulong pending;
        do
        {
            permits = jobs.GetStatus().PermitsInUse;
            pending = pendingApplicationMessages?.Invoke() ?? 0UL;
            if (permits == 0UL && pending == 0UL)
                return;
            await Task.Delay(1);
        } while (DateTime.UtcNow < deadline);
        Assert.Equal(0UL, permits);
        Assert.Equal(0UL, pending);
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Failures : IZLinkRuntimeFailureReporter
    {
        internal ConcurrentQueue<Exception> Errors { get; } = new();

        public void ReportHandlerException(Exception exception) => Errors.Enqueue(exception);

        public void ReportUnhandledCallbackException(Exception exception) =>
            Errors.Enqueue(exception);

        public void ReportRuntimeTaskException(string name, Exception exception) =>
            Errors.Enqueue(exception);
    }
}
