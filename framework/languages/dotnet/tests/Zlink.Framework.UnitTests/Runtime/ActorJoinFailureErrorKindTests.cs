using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using FailureCode = Zlink.Framework.Runtime.Protocol.ServiceWireV1.FrameworkErrorCode;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorJoinFailureErrorKindTests
{
    [Theory]
    [InlineData(DescriptorMutation.Missing)]
    [InlineData(DescriptorMutation.LifecycleGenerationMismatch)]
    [InlineData(DescriptorMutation.InactiveLease)]
    [InlineData(DescriptorMutation.EmptyOwner)]
    public async Task Remote_join_returns_unavailable_when_target_descriptor_is_missing_or_stale(
        DescriptorMutation mutation
    )
    {
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"join-desc-{mutation}-{Guid.NewGuid():N}";
        var spotId = $"join-desc-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        var transport = new CanonicalRelocationTransportProbe(trace);
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        var admissionReplied = false;
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        transport.ReleasePrepareCall.SetResult();
        transport.ReleaseCutoverSend.SetResult();
        trace.BeforeTargetAdmissionReply = () =>
        {
            Volatile.Write(ref admissionReplied, true);
            return ValueTask.CompletedTask;
        };

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actor = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = actor.Actor.NodeRid;
        trace.SourceObjectGeneration = actor.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        var proxy = TargetDescriptorRepositoryProxy.Install(
            source.Runtime.Registration.Locations,
            target.LocalNodeRid,
            mutation,
            () => Volatile.Read(ref admissionReplied)
        );

        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted").WaitAsync(timeout);

        Assert.True(proxy.AppliedCount >= 1);
        var completion = Assert.Single(trace.JoinCompletions, entry => entry.Node == "source");
        var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failed.Kind);
        Assert.False(transport.PrepareCallStarted.Task.IsCompleted);
    }

    [Fact]
    public async Task Remote_join_returns_unavailable_when_target_closes_during_admission()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"join-stop-admit-{Guid.NewGuid():N}";
        var spotId = $"join-stop-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        var transport = new CanonicalRelocationTransportProbe(trace);
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        var admissionEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        trace.BeforeTargetAdmissionReply = async () =>
        {
            admissionEntered.TrySetResult();
            await releaseAdmission.Task;
        };

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var actor = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = actor.Actor.NodeRid;
        trace.SourceObjectGeneration = actor.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(source, target);

        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId, timeout))
                .Async<BehaviorAck>();
            await admissionEntered.Task.WaitAsync(timeout);
            var stopTask = target.Runtime.ForceStopAsync(CancellationToken.None).AsTask();
            await WaitUntilAsync(() => target.Runtime.DrainAdmission.IsSealedForShutdown);
            releaseAdmission.TrySetResult();
            await stopTask.WaitAsync(timeout);
            await trace.WaitAsync("publicJoinCompleted").WaitAsync(timeout);

            var completion = Assert.Single(trace.JoinCompletions, entry => entry.Node == "source");
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion.Completion);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failed.Kind);
        }
        finally
        {
            releaseAdmission.TrySetResult();
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
        }
    }

    [Fact]
    public async Task Relocation_prepare_after_drain_seal_maps_to_route_not_connected_and_unavailable()
    {
        var sourceRid = RoutingId.From($"source-{Guid.NewGuid():N}");
        var targetRid = RoutingId.From($"target-{Guid.NewGuid():N}");
        const ulong sourceGeneration = 1;
        const ulong targetGeneration = 2;
        var drainAdmission = new ZLinkDrainAdmissionGate();
        drainAdmission.ClaimShutdown();
        var owner = new ZLinkCanonicalRelocationTargetOwner(
            targetRid,
            targetGeneration,
            drainAdmission,
            new(),
            "mesh"
        );
        var prepare = CreateSamplePrepare(sourceRid, sourceGeneration, targetRid, targetGeneration);
        var envelope = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor"),
                    ZLinkPlacementObjectKind.Actor,
                    1,
                    1,
                    new byte[] { 1 },
                    [],
                    []
                ),
            ]
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            owner
                .PrepareAsync(
                    prepare,
                    envelope,
                    sourceRid,
                    new ZLinkCanonicalRelocationPreparationLease(),
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        var wireCode = ZLinkRequestFailureMapper.TargetFailureCode(error);
        Assert.Equal(FailureCode.RouteNotConnected, wireCode);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkRequestFailureMapper.RelocationFailureKind(wireCode)
        );
    }

    [Fact]
    public async Task Internal_admission_route_cancellation_replies_unavailable_with_framework_origin()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"join-disp-cancel-{Guid.NewGuid():N}";
        var spotId = $"join-disp-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true
        );
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var readEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        AdmissionAuthorityReadProxy.Install(
            target.Runtime.Registration.Locations,
            actorId,
            async ct =>
            {
                readEntered.TrySetResult();
                await Task.Delay(Timeout.Infinite, ct).ConfigureAwait(false);
                throw new UnreachableException();
            }
        );

        var (replyHeader, failure) = await DispatchAdmissionAndCaptureErrorAsync(
            target.Runtime,
            spotId,
            actorId,
            spot.Spot.ObjectGeneration,
            target.LocalNodeRid,
            timeout,
            async cts =>
            {
                await readEntered.Task.WaitAsync(timeout);
                cts.Cancel();
            }
        );

        Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
        Assert.Equal(
            ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.Unavailable),
            replyHeader.ErrorCode
        );
        Assert.Equal(
            ZLinkErrorOrigin.Framework,
            ZLinkErrorOriginWire.RemoteReplyOrigin(replyHeader.Metadata)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(ZLinkErrorOrigin.Framework, failure.Origin);
    }

    [Fact]
    public async Task Internal_admission_route_independent_cancellation_does_not_reply_unavailable()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var actorId = $"join-disp-indep-{Guid.NewGuid():N}";
        var spotId = $"join-disp-indep-spot-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = false };
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true
        );
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();

        AdmissionAuthorityReadProxy.Install(
            target.Runtime.Registration.Locations,
            actorId,
            _ =>
                ValueTask.FromException<ZLinkAuthorityReadResult>(
                    new OperationCanceledException("independent")
                )
        );

        var (replyHeader, failure) = await DispatchAdmissionAndCaptureErrorAsync(
            target.Runtime,
            spotId,
            actorId,
            spot.Spot.ObjectGeneration,
            target.LocalNodeRid,
            timeout,
            _ => Task.CompletedTask
        );

        Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
        Assert.Equal(
            ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.InternalFailure),
            replyHeader.ErrorCode
        );
        Assert.Equal(
            ZLinkErrorOrigin.Framework,
            ZLinkErrorOriginWire.RemoteReplyOrigin(replyHeader.Metadata)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, failure.Kind);
        Assert.Equal(ZLinkErrorOrigin.Framework, failure.Origin);
    }

    [Fact]
    public async Task Relocation_prepare_stop_maps_to_route_not_connected_and_unavailable()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"prepare-stop-source-{suffix}");
        var targetRid = RoutingId.From($"prepare-stop-target-{suffix}");
        var claimReturned = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var replyFinished = new ManualResetEventSlim(false);
        target._beforeSocketDispose = _ => replyFinished.Wait(TimeSpan.FromSeconds(2));
        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        target.SetCanonicalRelocationTarget(
            new WaitingJoinPreparationTarget(
                () => claimReturned.TrySetResult(),
                returnsRelease: true
            )
        );
        target.Start();
        var targetGeneration = target.Status().LifecycleGeneration;

        await using var source = context.CreateDealerSocket();
        using var completionOwner = new TestCompletionPollerDriver(source);
        source.SetRoutingId(sourceRid);
        source.Connect(target.Status().LocalEndpoint);
        var sourceEndpoint = $"inproc://prepare-stop-source-{suffix}";
        await SendHelloAsync(source, sourceEndpoint);
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            source,
            "mesh",
            sourceEndpoint
        );
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
        await ReceiveAdmissionProbeAsync(source);

        var payload = CreateMultiChunkRelocationPayload();
        var prepare = CreateSamplePrepare(
            sourceRid,
            1,
            targetRid,
            targetGeneration,
            payload,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );
        var replyTask = SendPrepareAsync(source, prepare);
        await SendRelocationChunkAsync(source, prepare, payload, ordinal: 0);
        await claimReturned.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await WaitUntilAsync(() =>
            target.TryGetInboundRelocationChunkCount(
                prepare.RelocationId,
                prepare.TargetAttemptGeneration,
                out var count
            )
            && count == 1
        );

        var disposeTask = target.DisposeAsync(() => TimeSpan.FromSeconds(2)).AsTask();

        IReadOnlyList<Message> replyParts;
        try
        {
            replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(3));
        }
        finally
        {
            replyFinished.Set();
        }
        try
        {
            var failed = DecodeRelocationFailed(replyParts);
            Assert.Equal(FailureCode.RouteNotConnected, failed.FailureCode);
            Assert.Equal(
                ZLinkFrameworkErrorKind.Unavailable,
                ZLinkRequestFailureMapper.RelocationFailureKind(failed.FailureCode)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }

        await disposeTask.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task Relocation_prepare_deadline_during_assembly_maps_to_worker_timed_out_and_deadline_exceeded()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var clock = new ControllableTimeProvider(
            DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
        );
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: clock
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"prepare-deadline-source-{suffix}");
        var targetRid = RoutingId.From($"prepare-deadline-target-{suffix}");
        var claimReturned = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        target.SetCanonicalRelocationTarget(
            new WaitingJoinPreparationTarget(
                () => claimReturned.TrySetResult(),
                returnsRelease: true
            )
        );
        target.Start();
        var targetGeneration = target.Status().LifecycleGeneration;

        await using var source = context.CreateDealerSocket();
        using var completionOwner = new TestCompletionPollerDriver(source);
        source.SetRoutingId(sourceRid);
        source.Connect(target.Status().LocalEndpoint);
        var sourceEndpoint = $"inproc://prepare-deadline-source-{suffix}";
        await SendHelloAsync(source, sourceEndpoint);
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            source,
            "mesh",
            sourceEndpoint
        );
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
        await ReceiveAdmissionProbeAsync(source);

        var payload = CreateMultiChunkRelocationPayload();
        var deadlineOffset = TimeSpan.FromSeconds(1);
        var prepare = CreateSamplePrepare(
            sourceRid,
            1,
            targetRid,
            targetGeneration,
            payload,
            clock.GetUtcNow().Add(deadlineOffset)
        );
        var replyTask = SendPrepareAsync(source, prepare);
        await SendRelocationChunkAsync(source, prepare, payload, ordinal: 0);
        await claimReturned.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await WaitUntilAsync(() =>
            target.TryGetInboundRelocationChunkCount(
                prepare.RelocationId,
                prepare.TargetAttemptGeneration,
                out var count
            )
            && count == 1
        );
        await WaitUntilAsync(() => clock.HasTimerDueIn(deadlineOffset));
        clock.Advance(deadlineOffset);

        var replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(3));
        try
        {
            var failed = DecodeRelocationFailed(replyParts);
            Assert.Equal(FailureCode.WorkerTimedOut, failed.FailureCode);
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                ZLinkRequestFailureMapper.RelocationFailureKind(failed.FailureCode)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }
    }

    [Fact]
    public async Task Relocation_spot_assembly_timeout_without_stop_maps_to_request_failed_not_route_not_connected()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var clock = new ControllableTimeProvider(
            DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
        );
        var assemblyTimeout = TimeSpan.FromSeconds(1);
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: clock,
            relocationStateAssemblyTimeout: assemblyTimeout
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"prepare-spot-timeout-source-{suffix}");
        var targetRid = RoutingId.From($"prepare-spot-timeout-target-{suffix}");
        var claimReturned = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        target.SetCanonicalRelocationTarget(
            new WaitingJoinPreparationTarget(
                () => claimReturned.TrySetResult(),
                returnsRelease: false
            )
        );
        target.Start();
        var targetGeneration = target.Status().LifecycleGeneration;

        await using var source = context.CreateDealerSocket();
        using var completionOwner = new TestCompletionPollerDriver(source);
        source.SetRoutingId(sourceRid);
        source.Connect(target.Status().LocalEndpoint);
        var sourceEndpoint = $"inproc://prepare-spot-timeout-source-{suffix}";
        await SendHelloAsync(source, sourceEndpoint);
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            source,
            "mesh",
            sourceEndpoint
        );
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
        await ReceiveAdmissionProbeAsync(source);

        var payload = CreateMultiChunkRelocationPayload();
        var prepare = CreateSamplePrepare(
            sourceRid,
            1,
            targetRid,
            targetGeneration,
            payload,
            clock.GetUtcNow().AddMinutes(1)
        ) with
        {
            Object = new(2, "spot", "spot", 1, 1),
        };
        var replyTask = SendPrepareAsync(source, prepare);
        await SendRelocationChunkAsync(source, prepare, payload, ordinal: 0);
        await claimReturned.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await WaitUntilAsync(() =>
            target.TryGetInboundRelocationChunkCount(
                prepare.RelocationId,
                prepare.TargetAttemptGeneration,
                out var count
            )
            && count == 1
        );
        await WaitUntilAsync(() => clock.HasTimerDueIn(assemblyTimeout));
        clock.Advance(assemblyTimeout);

        var replyParts = await replyTask.WaitAsync(TimeSpan.FromSeconds(3));
        try
        {
            var failed = DecodeRelocationFailed(replyParts);
            Assert.NotEqual(FailureCode.RouteNotConnected, failed.FailureCode);
            Assert.Equal(FailureCode.RequestFailed, failed.FailureCode);
            Assert.Equal(
                ZLinkFrameworkErrorKind.InternalFailure,
                ZLinkRequestFailureMapper.RelocationFailureKind(failed.FailureCode)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }
    }

    [Fact]
    public async Task PrepareRelocationTargetAsync_distinguishes_stop_deadline_spot_timeout_and_independent_cancel()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var clock = new ControllableTimeProvider(
            DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
        );
        var assemblyTimeout = TimeSpan.FromSeconds(1);
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: clock,
            relocationStateAssemblyTimeout: assemblyTimeout
        );
        var sourceRid = RoutingId.From($"direct-source-{Guid.NewGuid():N}");
        var targetRid = RoutingId.From($"direct-target-{Guid.NewGuid():N}");
        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        target.Start();
        var targetGeneration = target.Status().LifecycleGeneration;
        var payload = CreateMultiChunkRelocationPayload();

        // 1. Actor deadline expiry without stop -> DeadlineExceeded
        {
            var deadlineOffset = TimeSpan.FromSeconds(1);
            var prepare = CreateSamplePrepare(
                sourceRid,
                1,
                targetRid,
                targetGeneration,
                payload,
                clock.GetUtcNow().Add(deadlineOffset)
            );
            using var assembler = new ZLinkRelocationChunkAssembler(
                (ulong)payload.TotalLength,
                (uint)payload.ChunkCount,
                payload.ChecksumCrc32c
            );
            assembler.Append(0, payload.Chunk(0));
            var prepareTask = target.PrepareRelocationTargetAsync(
                new WaitingJoinPreparationTarget(() => { }, returnsRelease: true),
                sourceRid,
                prepare,
                assembler,
                new ZLinkCanonicalRelocationPreparationLease()
            );
            await WaitUntilAsync(() => clock.HasTimerDueIn(deadlineOffset));
            clock.Advance(deadlineOffset);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => prepareTask);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        }

        // 2. Spot assembly timeout without stop -> raw OperationCanceledException (not ShuttingDown)
        {
            var prepare = CreateSamplePrepare(
                sourceRid,
                1,
                targetRid,
                targetGeneration,
                payload,
                clock.GetUtcNow().AddMinutes(1)
            ) with
            {
                Object = new(2, "spot", "spot", 1, 1),
            };
            using var assembler = new ZLinkRelocationChunkAssembler(
                (ulong)payload.TotalLength,
                (uint)payload.ChunkCount,
                payload.ChecksumCrc32c
            );
            assembler.Append(0, payload.Chunk(0));
            var prepareTask = target.PrepareRelocationTargetAsync(
                new WaitingJoinPreparationTarget(() => { }, returnsRelease: false),
                sourceRid,
                prepare,
                assembler,
                new ZLinkCanonicalRelocationPreparationLease()
            );
            await WaitUntilAsync(() => clock.HasTimerDueIn(assemblyTimeout));
            clock.Advance(assemblyTimeout);
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => prepareTask);
            Assert.IsNotType<ZLinkFrameworkException>(error);
        }

        // 3. Independent cancellation inside PrepareAsync without stop -> raw OperationCanceledException
        {
            var prepare = CreateSamplePrepare(
                sourceRid,
                1,
                targetRid,
                targetGeneration,
                payload,
                DateTimeOffset.UtcNow.AddMinutes(1)
            );
            using var assembler = new ZLinkRelocationChunkAssembler(
                (ulong)payload.TotalLength,
                (uint)payload.ChunkCount,
                payload.ChecksumCrc32c
            );
            for (var ordinal = 0; ordinal < payload.ChunkCount; ordinal++)
                assembler.Append((uint)ordinal, payload.Chunk(ordinal));
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                target.PrepareRelocationTargetAsync(
                    new WaitingJoinPreparationTarget(
                        () => { },
                        returnsRelease: true,
                        onPrepare: () =>
                            ValueTask.FromException<ZLinkServiceWireCodec.RelocationReadyRecord>(
                                new OperationCanceledException("independent")
                            )
                    ),
                    sourceRid,
                    prepare,
                    assembler,
                    new ZLinkCanonicalRelocationPreparationLease()
                )
            );
            Assert.IsNotType<ZLinkFrameworkException>(error);
        }

        // 4. Target stop during assembly wait -> ShuttingDown
        {
            var claimReturned = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var prepare = CreateSamplePrepare(
                sourceRid,
                1,
                targetRid,
                targetGeneration,
                payload,
                DateTimeOffset.UtcNow.AddMinutes(1)
            );
            using var assembler = new ZLinkRelocationChunkAssembler(
                (ulong)payload.TotalLength,
                (uint)payload.ChunkCount,
                payload.ChecksumCrc32c
            );
            assembler.Append(0, payload.Chunk(0));
            var prepareTask = target.PrepareRelocationTargetAsync(
                new WaitingJoinPreparationTarget(
                    () => claimReturned.TrySetResult(),
                    returnsRelease: true
                ),
                sourceRid,
                prepare,
                assembler,
                new ZLinkCanonicalRelocationPreparationLease()
            );
            await claimReturned.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await target.DisposeAsync(() => TimeSpan.FromSeconds(2));
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => prepareTask);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        }
    }

    [Fact]
    public void Target_failure_mapper_preserves_untyped_cancellation_as_internal_failure()
    {
        Exception[] untypedCancellation =
        [
            new OperationCanceledException("canceled"),
            new TaskCanceledException("task canceled"),
        ];
        foreach (var error in untypedCancellation)
        {
            var (result, code) = ZLinkRequestFailureMapper.TargetFailureReply(error);
            Assert.Equal(RequestResult.InternalError, result);
            Assert.Equal(FailureCode.RequestFailed, code);

            var codeOnly = ZLinkRequestFailureMapper.TargetFailureCode(error);
            Assert.Equal(FailureCode.RequestFailed, codeOnly);
            Assert.Equal(
                ZLinkFrameworkErrorKind.InternalFailure,
                ZLinkRequestFailureMapper.RelocationFailureKind(codeOnly)
            );
        }

        var shuttingDown = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ShuttingDown,
            "shutting down"
        );
        Assert.Equal(
            (RequestResult.Terminated, FailureCode.Unspecified),
            ZLinkRequestFailureMapper.TargetFailureReply(shuttingDown)
        );
        var shuttingDownCode = ZLinkRequestFailureMapper.TargetFailureCode(shuttingDown);
        Assert.Equal(FailureCode.RouteNotConnected, shuttingDownCode);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkRequestFailureMapper.RelocationFailureKind(shuttingDownCode)
        );

        Assert.Equal(
            (RequestResult.InternalError, FailureCode.RequestFailed),
            ZLinkRequestFailureMapper.TargetFailureReply(new TimeoutException("timed out"))
        );
        Assert.Equal(
            FailureCode.RequestFailed,
            ZLinkRequestFailureMapper.TargetFailureCode(new TimeoutException("timed out"))
        );
        Assert.Equal(
            (RequestResult.InternalError, FailureCode.RelocationDataLost),
            ZLinkRequestFailureMapper.TargetFailureReply(
                new ZLinkRelocationDataLostException("lost")
            )
        );
        Assert.Equal(
            FailureCode.RelocationDataLost,
            ZLinkRequestFailureMapper.TargetFailureCode(
                new ZLinkRelocationDataLostException("lost")
            )
        );
        Assert.Equal(
            (RequestResult.InternalError, FailureCode.RequestFailed),
            ZLinkRequestFailureMapper.TargetFailureReply(new Exception("untyped"))
        );
        Assert.Equal(
            FailureCode.RequestFailed,
            ZLinkRequestFailureMapper.TargetFailureCode(new Exception("untyped"))
        );
    }

    public enum DescriptorMutation
    {
        Missing,
        LifecycleGenerationMismatch,
        InactiveLease,
        EmptyOwner,
    }

    private static ZLinkRelocationTransferPayload CreateMultiChunkRelocationPayload()
    {
        var envelope = new ZLinkRelocationEnvelope(
            Guid.ParseExact("00000000000000010000000000000001", "N"),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor"),
                    ZLinkPlacementObjectKind.Actor,
                    1,
                    1,
                    new byte[32],
                    [],
                    []
                ),
            ]
        );
        var stream = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            envelope,
            applicationVersion: 1
        );
        var payload = ZLinkRelocationTransferPayload.Create(stream, effectiveChunkLimit: 32);
        Assert.True(payload.ChunkCount >= 2);
        return payload;
    }

    private static ZLinkServiceWireCodec.RelocationPrepareRecord CreateSamplePrepare(
        RoutingId sourceRid,
        ulong sourceGeneration,
        RoutingId targetRid,
        ulong targetGeneration
    ) =>
        new(
            new(11, 22),
            1,
            new("source-owner", 1, sourceRid, sourceGeneration, "v-source"),
            new(targetRid, targetGeneration, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, "actor", "actor", 1, 1),
            sourceRid,
            sourceGeneration,
            PayloadTotalLength: 16,
            PayloadChunkCount: 1,
            PayloadChecksumCrc32c: 0x12345678,
            ApplicationVersion: 1,
            DeadlineUnixMs: checked(
                (ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds()
            )
        );

    private static ZLinkServiceWireCodec.RelocationPrepareRecord CreateSamplePrepare(
        RoutingId sourceRid,
        ulong sourceGeneration,
        RoutingId targetRid,
        ulong targetGeneration,
        ZLinkRelocationTransferPayload payload,
        DateTimeOffset deadline
    ) =>
        new(
            new(11, 22),
            1,
            new("source-owner", 1, sourceRid, sourceGeneration, "v-source"),
            new(targetRid, targetGeneration, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, "actor", "actor", 1, 1),
            sourceRid,
            sourceGeneration,
            PayloadTotalLength: (ulong)payload.TotalLength,
            PayloadChunkCount: (uint)payload.ChunkCount,
            PayloadChecksumCrc32c: payload.ChecksumCrc32c,
            ApplicationVersion: 1,
            DeadlineUnixMs: checked((ulong)deadline.ToUnixTimeMilliseconds())
        );

    private static Task<IReadOnlyList<Message>> SendPrepareAsync(
        IDealerSocket source,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        using var request = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare)
        );
        return source
            .Request()
            .Message(request)
            .Timeout(TimeSpan.FromSeconds(5))
            .Async(CancellationToken.None)
            .Reply;
    }

    private static async Task SendRelocationChunkAsync(
        IDealerSocket source,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        int ordinal
    )
    {
        using var chunk = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRelocationState(
                new(
                    prepare.RelocationId,
                    prepare.TargetAttemptGeneration,
                    prepare.Coordinator,
                    ZLinkRelocationRole.Source,
                    prepare.Object,
                    (uint)ordinal,
                    payload.Chunk(ordinal)
                )
            )
        );
        await source.Send().Message(chunk).Async(CancellationToken.None).Admitted;
    }

    private static ZLinkServiceWireCodec.RelocationFailedRecord DecodeRelocationFailed(
        IReadOnlyList<Message> replyParts
    )
    {
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeWireRecord(replyParts, out var wire, out _, out _)
        );
        Assert.NotNull(wire.RelocationFailed);
        return ZLinkServiceWireCodec.ProjectRelocationFailed(wire.RelocationFailed);
    }

    private static async Task<(
        ZLinkEnvelopeHeader Header,
        ZLinkFrameworkException Decoded
    )> DispatchAdmissionAndCaptureErrorAsync(
        ZLinkFrameworkRuntime runtime,
        string spotId,
        string actorId,
        ulong spotGeneration,
        RoutingId targetNodeRid,
        TimeSpan timeout,
        Func<CancellationTokenSource, Task> trigger
    )
    {
        var fakeSpot = StubBackendSpotProxy.Create(RoutingId.From(spotId));
        var dispatcher = new ZLinkSpotActivationDispatcher(
            runtime,
            fakeSpot,
            RelocationBehaviorHost.MeshName,
            spotId,
            new ZLinkSpotPacketRegistry(),
            new ZLinkSpotActorJoinRegistry(),
            new ZLinkSpotActorMembership(),
            new ZLinkSpotSubscriptionRegistry(),
            () => null,
            () => throw new NotSupportedException()
        );
        var admissionHeader = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Request,
            RelocationBehaviorHost.MeshName,
            ZLinkRemoteActorJoinPackets.AdmissionPacketName,
            timeout
        );
        var requestParts = ZLinkRemoteActorJoinPackets.EncodeAdmissionRequest(
            admissionHeader,
            actorId,
            RelocationBehaviorHost.ActorType,
            Guid.NewGuid().ToString("N"),
            DateTimeOffset.UtcNow.Add(timeout),
            "source-spot",
            RoutingId.From("source-node"),
            ZLinkMessage.Empty,
            runtime.Registration.Codecs,
            actorGeneration: 1,
            actorAuthorityOwnerGeneration: 1,
            predictedPayloadBytes: 128,
            targetSpotGeneration: spotGeneration,
            targetSpotAuthorityOwnerGeneration: 1
        );

        var capturedReply = new TaskCompletionSource<byte[][]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var received = new ZLinkBackendRouteReceived(
            requestParts,
            RoutingId.From("source-node"),
            spotId,
            requestSeq: 1,
            reply: parts =>
            {
                capturedReply.TrySetResult(parts.Select(part => part.ToArray()).ToArray());
                return SubmitResult.Ok;
            },
            channelName: RelocationBehaviorHost.MeshName
        );

        using var cts = new CancellationTokenSource();
        var dispatchTask = dispatcher.DispatchRouteAsync(received, cts.Token).AsTask();
        await trigger(cts).WaitAsync(timeout);
        await dispatchTask.WaitAsync(timeout);
        var rawReply = await capturedReply.Task.WaitAsync(timeout);
        var replyMessages = ZLinkRawRouterServicePort.CreateMessages(
            rawReply.Select(static bytes => (ReadOnlyMemory<byte>)bytes).ToArray()
        );
        var header = ZLinkEnvelopeCodec.DecodeHeader(replyMessages, validateFlow: false);
        var replyReceived = new ZLinkBackendRouteReceived(
            replyMessages,
            targetNodeRid,
            spotId,
            requestSeq: null,
            reply: null
        );
        var decoded = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkRemoteActorJoinPackets.DecodeAdmissionReplyAndDispose(
                replyReceived,
                actorId,
                spotId
            )
        );
        return (header, decoded);
    }

    private static async Task SendHelloAsync(IDealerSocket source, string sourceEndpoint)
    {
        var deadline = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                var helloBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    "mesh",
                    sourceEndpoint,
                    lifecycleGeneration: 1,
                    descriptorRevision: 1,
                    new Dictionary<string, uint>(StringComparer.Ordinal),
                    objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                );
                using var hello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, helloBytes);
                await source.Send().Message(hello).Async(CancellationToken.None).Admitted;
                return;
            }
            catch (ZlinkSubmitException) when (deadline.Elapsed < TimeSpan.FromSeconds(2))
            {
                await Task.Delay(10);
            }
        }
    }

    private static async Task ReceiveAdmissionProbeAsync(IDealerSocket source)
    {
        var deadline = Stopwatch.StartNew();
        while (deadline.Elapsed < TimeSpan.FromSeconds(2))
        {
            var received = Received.Create();
            if (source.Recv(received, RecvFlags.DontWait))
            {
                using (received)
                {
                    Assert.True(
                        ServiceWireIngressTestDecoders.TryDecodeLiveness(
                            RawMeshPeerAdmission.ServiceHead(received.Parts),
                            out var liveness,
                            out _
                        )
                    );
                    Assert.Equal(WireCommand.LivenessProbe, liveness.Command);
                    using var ack = ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        ZLinkServiceWireCodec.EncodeLiveness(
                            WireCommand.LivenessAck,
                            liveness.ProbeId
                        )
                    );
                    await source.Send().Message(ack).Async(CancellationToken.None).Admitted;
                    return;
                }
            }
            received.Dispose();
            await Task.Delay(10);
        }
        throw new TimeoutException("Liveness probe was not received.");
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = Stopwatch.StartNew();
        while (!condition())
        {
            if (deadline.Elapsed >= TimeSpan.FromSeconds(2))
                throw new TimeoutException("Test setup did not complete.");
            await Task.Delay(10);
        }
    }

    private sealed class WaitingJoinPreparationTarget(
        Action onClaimed,
        bool returnsRelease = true,
        Func<ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord>>? onPrepare = null
    ) : ICanonicalRelocationTarget
    {
        public ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid,
            Func<TimeProvider, TimeSpan> captureArrival
        )
        {
            onClaimed();
            return ValueTask.FromResult<Func<ValueTask>?>(
                returnsRelease ? static () => ValueTask.CompletedTask : null
            );
        }

        public void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) { }

        public bool TrySubmitSourceMembershipLeave(
            RoutingId sender,
            ulong senderGeneration,
            Pb.ActorLeft command
        ) => false;

        public ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            ZLinkRelocationEnvelope envelope,
            RoutingId source,
            ZLinkCanonicalRelocationPreparationLease lease,
            CancellationToken token
        ) => onPrepare?.Invoke() ?? throw new NotSupportedException();

        public void ReadySubmitted(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) { }

        public void ReadySubmissionFailed(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) { }

        public ValueTask AbortPreparedAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) => ValueTask.CompletedTask;

        public ValueTask StageDataAsync(
            ZLinkServiceWireCodec.RelocationDataRecord data,
            RoutingId source,
            CancellationToken token
        ) => throw new NotSupportedException();

        public ValueTask CutoverAsync(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            RoutingId source,
            CancellationToken token
        ) => throw new NotSupportedException();
    }

    public class StubBackendSpotProxy : DispatchProxy
    {
        private RoutingId _routingId;

        internal static IZLinkBackendSpot Create(RoutingId routingId)
        {
            var spot = Create<IZLinkBackendSpot, StubBackendSpotProxy>();
            ((StubBackendSpotProxy)spot)._routingId = routingId;
            return spot;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            method!.Name == $"get_{nameof(IZLinkBackendSpot.RoutingId)}"
                ? _routingId
                : throw new NotSupportedException(method.Name);
    }

    public class AdmissionAuthorityReadProxy : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private ZLinkAuthorityKey _actorKey;
        private Func<CancellationToken, ValueTask<ZLinkAuthorityReadResult>> _onRead = null!;

        internal static void Install(
            ZLinkLocationRegistration registration,
            string actorId,
            Func<CancellationToken, ValueTask<ZLinkAuthorityReadResult>> onRead
        )
        {
            var repository = Create<IZLinkLocationRepository, AdmissionAuthorityReadProxy>();
            var proxy = (AdmissionAuthorityReadProxy)repository;
            proxy._inner = registration.ResolveStore()!;
            proxy._actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            proxy._onRead = onRead;
            registration._repository = repository;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (
                method!.Name == nameof(IZLinkLocationRepository.ReadAuthorityAsync)
                && (ZLinkAuthorityKey)args![0]! == _actorKey
            )
                return _onRead((CancellationToken)args[1]!);
            try
            {
                return method.Invoke(_inner, args);
            }
            catch (TargetInvocationException exception) when (exception.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(exception.InnerException);
                throw;
            }
        }
    }

    public class TargetDescriptorRepositoryProxy : DispatchProxy
    {
        private IZLinkLocationRepository _inner = null!;
        private RoutingId _targetNodeRid;
        private DescriptorMutation _mutation;
        private Func<bool> _shouldMutate = null!;
        internal int AppliedCount;

        internal static TargetDescriptorRepositoryProxy Install(
            ZLinkLocationRegistration registration,
            RoutingId targetNodeRid,
            DescriptorMutation mutation,
            Func<bool> shouldMutate
        )
        {
            var repository = Create<IZLinkLocationRepository, TargetDescriptorRepositoryProxy>();
            var proxy = (TargetDescriptorRepositoryProxy)repository;
            proxy._inner = registration.ResolveStore()!;
            proxy._targetNodeRid = targetNodeRid;
            proxy._mutation = mutation;
            proxy._shouldMutate = shouldMutate;
            registration._repository = repository;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (method!.Name == nameof(IZLinkLocationRepository.ListMeshNodesAsync))
                return ListMeshNodesAsync(
                    (string)args![0]!,
                    (ZLinkPageRequest)args[1]!,
                    (CancellationToken)args[2]!
                );
            try
            {
                return method.Invoke(_inner, args);
            }
            catch (TargetInvocationException exception) when (exception.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(exception.InnerException);
                throw;
            }
        }

        private async ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest pageRequest,
            CancellationToken cancellationToken
        )
        {
            var page = await _inner
                .ListMeshNodesAsync(meshName, pageRequest, cancellationToken)
                .ConfigureAwait(false);
            if (!_shouldMutate())
                return page;

            var items = new List<ZLinkMeshNodeDescriptor>(page.Items.Count);
            var mutated = false;
            foreach (var descriptor in page.Items)
            {
                if (descriptor.Rid != _targetNodeRid)
                {
                    items.Add(descriptor);
                    continue;
                }
                mutated = true;
                switch (_mutation)
                {
                    case DescriptorMutation.Missing:
                        break;
                    case DescriptorMutation.LifecycleGenerationMismatch:
                        items.Add(
                            descriptor with
                            {
                                LifecycleGeneration = checked(descriptor.LifecycleGeneration + 1),
                            }
                        );
                        break;
                    case DescriptorMutation.InactiveLease:
                        items.Add(descriptor with { LeaseGeneration = 0 });
                        break;
                    case DescriptorMutation.EmptyOwner:
                        items.Add(descriptor with { OwnerId = "" });
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(_mutation));
                }
            }
            if (mutated)
                Interlocked.Increment(ref AppliedCount);
            return new ZLinkLocationPage<ZLinkMeshNodeDescriptor>(items, page.ContinuationToken);
        }
    }
}
