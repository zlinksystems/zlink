using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotClosingWorkersTests
{
    private const string Mesh = "e16-closing-workers-mesh";
    private const string UserType = "e16-user-spot";
    private const string InstanceType = "e16-instance-spot";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExplicitClose_waits_for_worker_without_blocking_other_Spot(bool io)
    {
        var probe = new SpotProbe();
        using var host = BuildHost(probe);
        await host.StartAsync();
        var manager = host.Services.GetRequiredService<IZLinkSpotManager>();
        try
        {
            var spotA = await manager
                .GetOrCreate("spot-a", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            var spotB = await manager
                .GetOrCreate("spot-b", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();

            var ctxA = probe.Contexts["spot-a"];
            using var worker = StartHeldWorker(ctxA, io);
            await worker.WaitStartedAsync();

            var closeA = manager.CloseAsync(spotA.Spot).AsTask();
            Assert.True(await manager.CloseAsync(spotB.Spot));

            Assert.Equal(1, probe.ClosingCount("spot-b"));
            Assert.Equal(0, probe.ClosingCount("spot-a"));
            Assert.False(closeA.IsCompleted);

            worker.Release();
            Assert.True(await closeA.WaitAsync(Wait));

            Assert.Equal(1, probe.ClosingCount("spot-a"));
            var record = probe.ClosingRecords["spot-a"];
            Assert.Equal(ZLinkSpotCloseReason.ExplicitClose, record.Reason);
            Assert.False(record.TokenCancelledAtEntry);
            Assert.True(record.Deadline > record.CalledAt + TimeSpan.FromSeconds(1));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ExplicitClose_continues_when_caller_cancels_mid_wait()
    {
        var probe = new SpotProbe();
        using var host = BuildHost(probe);
        await host.StartAsync();
        var manager = host.Services.GetRequiredService<IZLinkSpotManager>();
        try
        {
            var spot = await manager
                .GetOrCreate("abort-spot", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            using var worker = StartHeldWorker(probe.Contexts["abort-spot"], io: true);
            await worker.WaitStartedAsync();

            using var callerCancel = new CancellationTokenSource();
            var closeTask = manager.CloseAsync(spot.Spot, callerCancel.Token).AsTask();

            await Task.Delay(30);
            Assert.Equal(0, probe.ClosingCount("abort-spot"));

            callerCancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                closeTask.WaitAsync(Wait)
            );
            Assert.Equal(0, probe.ClosingCount("abort-spot"));

            worker.Release();
            await probe.WaitClosedAsync("abort-spot");
            Assert.Equal(1, probe.ClosingCount("abort-spot"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ExplicitClose_waits_for_second_worker_submitted_as_first_finishes_and_allows_callback_worker()
    {
        var probe = new SpotProbe { RunWorkerInClosing = true };
        using var host = BuildHost(probe);
        await host.StartAsync();
        var manager = host.Services.GetRequiredService<IZLinkSpotManager>();
        try
        {
            var spot = await manager
                .GetOrCreate("rearm-spot", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            var ctx = probe.Contexts["rearm-spot"];
            var firstStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var firstRelease = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var secondStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var secondRelease = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            try
            {
                using var firstCancel = new CancellationTokenSource();
                var firstCall = ctx.RunIoWorker<int>(async ct =>
                    {
                        firstStarted.TrySetResult();
                        await firstRelease.Task.ConfigureAwait(false);
                        _ = ctx.RunIoWorker<int>(async ct2 =>
                            {
                                secondStarted.TrySetResult();
                                await secondRelease.Task.ConfigureAwait(false);
                                return 2;
                            })
                            .Async()
                            .AsTask();
                        return 1;
                    })
                    .Async(firstCancel.Token)
                    .AsTask();

                await firstStarted.Task.WaitAsync(Wait);
                firstCancel.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    firstCall.WaitAsync(Wait)
                );

                var closeTask = manager.CloseAsync(spot.Spot).AsTask();
                await Task.Delay(30);
                Assert.Equal(0, probe.ClosingCount("rearm-spot"));

                firstRelease.TrySetResult();
                await secondStarted.Task.WaitAsync(Wait);
                await Task.Delay(30);
                Assert.Equal(0, probe.ClosingCount("rearm-spot"));

                secondRelease.TrySetResult();
                Assert.True(await closeTask.WaitAsync(Wait));
                Assert.Equal(1, probe.ClosingCount("rearm-spot"));
                Assert.Equal(99, probe.CallbackWorkerResult);
            }
            finally
            {
                firstRelease.TrySetResult();
                secondRelease.TrySetResult();
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task IdleEvicted_defers_while_worker_runs_and_evicts_after_worker_completes(
        bool io
    )
    {
        var probe = new SpotProbe { IdleWorkerIo = io };
        using var host = BuildHost(probe, instanceIdleTimeout: TimeSpan.FromMilliseconds(80));
        await host.StartAsync();
        var client = host.Services.GetRequiredService<IZLinkSpotClient>();
        try
        {
            await client
                .RequestToSpot("idle-inst", new PingRequest("hi"))
                .InstanceSpot(InstanceType)
                .InMesh(Mesh)
                .Timeout(Wait)
                .Async<PingReply>();

            using var worker = Assert.IsType<HeldWorker>(probe.IdleWorker);
            await worker.WaitStartedAsync();

            // A later idle instance must be evicted while the first worker is still held.
            await client
                .RequestToSpot("idle-control", new PingRequest("hi"))
                .InstanceSpot(InstanceType)
                .InMesh(Mesh)
                .Timeout(Wait)
                .Async<PingReply>();
            await probe.WaitClosedAsync("idle-control");
            Assert.Equal(
                ZLinkSpotCloseReason.IdleEvicted,
                probe.ClosingRecords["idle-control"].Reason
            );
            Assert.Equal(0, probe.ClosingCount("idle-inst"));

            worker.Release();
            await probe.WaitClosedAsync("idle-inst");
            Assert.Equal(1, probe.ClosingCount("idle-inst"));
            Assert.Equal(
                ZLinkSpotCloseReason.IdleEvicted,
                probe.ClosingRecords["idle-inst"].Reason
            );
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostShutdown_supplies_the_closing_signal_at_callback_entry(bool expired)
    {
        var clock = new ManualTimeProvider();
        var probe = new SpotProbe();
        using var host = BuildHost(probe, clock: clock);
        await host.StartAsync().WaitAsync(Wait);
        try
        {
            var manager = host.Services.GetRequiredService<IZLinkSpotManager>();
            await manager
                .GetOrCreate("shutdown-signal", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            using var cleanup = new CancellationTokenSource();
            var budget = TimeSpan.FromSeconds(1);
            var deadline = ZLinkSpotClosingDeadline.After(budget, clock) with
            {
                HostSignal = cleanup.Token,
            };
            if (expired)
                clock.Advance(budget);

            // Enter the real Spot lifecycle turn with a host-controlled signal.
            // A public Shutdown arms its timer as soon as it publishes the deadline.
            var framework = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var activation = Assert.Single(framework.GetSpotNodeRuntime(Mesh).Catalog.Spots);
            await activation
                .CloseAsync(ZLinkSpotCloseReason.HostShutdown, deadline, CancellationToken.None)
                .AsTask()
                .WaitAsync(Wait);
            var record = probe.ClosingRecords["shutdown-signal"];
            Assert.Equal(ZLinkSpotCloseReason.HostShutdown, record.Reason);
            Assert.Equal(deadline.WallTime, record.Deadline);
            Assert.Equal(expired, record.TokenCancelledAtEntry);
            Assert.False(cleanup.IsCancellationRequested);
        }
        finally
        {
            await host.StopAsync().WaitAsync(Wait);
        }
    }

    [Fact]
    public async Task HostShutdown_starting_mid_wait_takes_over_deadline_and_cancellation()
    {
        var probe = new SpotProbe { HoldOnClosing = true };
        using var host = BuildHost(probe);
        await host.StartAsync();
        var manager = host.Services.GetRequiredService<IZLinkSpotManager>();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        try
        {
            var spot = await manager
                .GetOrCreate("mid-wait-spot", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            using var worker = StartHeldWorker(probe.Contexts["mid-wait-spot"], io: true);
            await worker.WaitStartedAsync();

            // Explicit Close must own the operation before Shutdown can join it.
            var framework = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var activation = Assert.Single(framework.GetSpotNodeRuntime(Mesh).Catalog.Spots);
            var closeTask = manager.CloseAsync(spot.Spot).AsTask();
            Assert.True(SpinWait.SpinUntil(() => activation.HasCommittedClose, Wait));
            Assert.Equal(0, probe.ClosingCount("mid-wait-spot"));

            var expired = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var registration =
                framework.Registration.Locations.ShutdownDeadline.Token.Register(() =>
                    expired.TrySetResult()
                );
            var shutdownTask = runtime.ShutdownAsync(TimeSpan.FromMilliseconds(80)).AsTask();
            await expired.Task.WaitAsync(Wait);
            Assert.Equal(0, probe.ClosingCount("mid-wait-spot"));
            Assert.False(shutdownTask.IsCompleted);

            worker.Release();
            await probe.ClosingEntered.Task.WaitAsync(Wait);
            var record = probe.ClosingRecords["mid-wait-spot"];
            Assert.Equal(ZLinkSpotCloseReason.ExplicitClose, record.Reason);
            Assert.True(record.TokenCancelledAtEntry);
            Assert.True(record.Deadline <= record.CalledAt);
            Assert.False(shutdownTask.IsCompleted);

            probe.ReleaseClosing.TrySetResult();
            await shutdownTask.WaitAsync(Wait);
            try
            {
                await closeTask.WaitAsync(Wait);
            }
            catch (OperationCanceledException) { }
            Assert.Equal(1, probe.ClosingCount("mid-wait-spot"));
        }
        finally
        {
            probe.ReleaseClosing.TrySetResult();
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Relocate_completes_without_waiting_for_held_worker_and_Shutdown_waits_for_detached_cleanup(
        bool io,
        bool shutdownWhileHeld
    )
    {
        var locationStore = new ZLinkInMemoryLocationStore();
        var sourceProbe = new SpotProbe();
        var targetProbe = new SpotProbe();
        var mesh = $"e16-reloc-mesh-{Guid.NewGuid():N}";
        using var sourceHost = BuildRelocationHost("src", mesh, sourceProbe, locationStore);
        using var targetHost = BuildRelocationHost("dst", mesh, targetProbe, locationStore);
        await sourceHost.StartAsync();
        await targetHost.StartAsync();
        var sourceSpots = sourceHost.Services.GetRequiredService<IZLinkSpotManager>();
        var sourceRuntime = sourceHost.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        try
        {
            var spot1 = await sourceSpots
                .GetOrCreate("reloc-spot-1", UserType)
                .InMesh(mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            var spot2 = await sourceSpots
                .GetOrCreate("reloc-spot-2", UserType)
                .InMesh(mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();

            using var worker = StartHeldWorker(sourceProbe.Contexts["reloc-spot-1"], io);
            await worker.WaitStartedAsync();

            var relocateResult = await sourceRuntime
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Wait,
                    }
                )
                .AsTask()
                .WaitAsync(Wait);

            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocateResult.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, relocateResult.Reason);
            Assert.True(targetProbe.Contexts.ContainsKey("reloc-spot-2"));
            Assert.True(targetProbe.Contexts.ContainsKey("reloc-spot-1"));
            Assert.Equal(0, sourceProbe.ClosingCount("reloc-spot-1"));

            if (shutdownWhileHeld)
            {
                var shutdownTask = sourceRuntime.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
                await Task.Delay(80);
                Assert.False(shutdownTask.IsCompleted);
                Assert.Equal(0, sourceProbe.ClosingCount("reloc-spot-1"));

                worker.Release();
                await shutdownTask.WaitAsync(Wait);
                Assert.Equal(1, sourceProbe.ClosingCount("reloc-spot-1"));
                Assert.Equal(
                    ZLinkSpotCloseReason.RelocationOut,
                    sourceProbe.ClosingRecords["reloc-spot-1"].Reason
                );
            }
            else
            {
                worker.Release();
                await sourceProbe.WaitClosedAsync("reloc-spot-1");
                Assert.Equal(1, sourceProbe.ClosingCount("reloc-spot-1"));
                Assert.Equal(
                    ZLinkSpotCloseReason.RelocationOut,
                    sourceProbe.ClosingRecords["reloc-spot-1"].Reason
                );
            }
        }
        finally
        {
            await sourceHost.StopAsync();
            await targetHost.StopAsync();
        }
    }

    [Fact]
    public async Task CloseAsync_CanceledBeforeEnteringRunClosing_StillCompletesClosingWaiter()
    {
        var probe = new SpotProbe();
        using var host = BuildHost(probe);
        await host.StartAsync();
        try
        {
            var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
            _ = await spots
                .GetOrCreate("cancel-before-run", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();

            var activation = Assert.IsAssignableFrom<ZLinkSpotActivation>(
                probe.Contexts["cancel-before-run"]
            );

            using var canceled = new CancellationTokenSource();
            canceled.Cancel();

            // First CloseAsync wins TryBeginClosing then cancels before entering RunClosingAsync.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                activation.CloseAsync(canceled.Token).AsTask()
            );

            // A subsequent CloseAsync must not hang waiting on _closingCompleted.
            await activation.CloseAsync(CancellationToken.None).AsTask().WaitAsync(Wait);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ActorSubmittedWorker_IsWaitedBySubmittingSpot_BeforeOnClosing()
    {
        var probe = new SpotProbe { SubmitWorkerOnActorJoin = true };
        using var host = BuildHost(probe);
        await host.StartAsync();
        try
        {
            var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
            var created = await spots
                .GetOrCreate("actor-worker-spot", UserType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            var actors = host.Services.GetRequiredService<IZLinkActorManager>();
            _ = await actors
                .GetOrCreate("actor-w-1", "probe-actor")
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Wait)
                .Async();
            var actorClient = host.Services.GetRequiredService<IZLinkActorClient>();
            _ = await actorClient
                .RequestToActor("actor-w-1", new JoinSpotCommand("actor-worker-spot"))
                .Timeout(Wait)
                .Async<JoinSpotAck>();

            await probe.ActorLeftSignal.Task.WaitAsync(Wait);
            using var worker = probe.ActorHeldWorker;
            Assert.NotNull(worker);
            await worker.WaitStartedAsync();

            var closeTask = spots.CloseAsync(created.Spot).AsTask();
            await Task.Delay(40);
            Assert.False(closeTask.IsCompleted);
            Assert.Equal(0, probe.ClosingCount("actor-worker-spot"));

            worker.Release();
            Assert.True(await closeTask.WaitAsync(Wait));
            Assert.Equal(1, probe.ClosingCount("actor-worker-spot"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private static IHost BuildRelocationHost(
        string nodeName,
        string meshName,
        SpotProbe probe,
        IZLinkLocationStore locationStore
    ) =>
        new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.DisableImplicitHandlerAutoRegistration();
                    options.ApplicationVersion = 1;
                    options.DefaultRequestTimeout = TimeSpan.FromSeconds(10);
                    options.AddLocationStore(locationStore);
                    options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                    var mesh = options
                        .AddRouteMesh(meshName)
                        .Listen("tcp://127.0.0.1:0")
                        .SetRoutingIdPrefix($"e16-{nodeName}")
                        .SetActorLimit(100)
                        .SetSpotLimit(100);
                    mesh.Objects()
                        .Server()
                        .AddEntrySpot<ProbeEntrySpot>()
                        .AddSpotFactory<ProbeUserSpot>(
                            UserType,
                            static f =>
                                f.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                    .RecreateOnRelocation()
                        );
                });
            })
            .Build();

    private static IHost BuildHost(
        SpotProbe probe,
        TimeSpan? instanceIdleTimeout = null,
        TimeProvider? clock = null
    ) =>
        new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    if (clock is not null)
                        options.UseTestTimeProvider(clock);
                    var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
                    if (instanceIdleTimeout is { } idle)
                        mesh.SetInstanceSpotIdleTimeout(idle);
                    var server = mesh.Objects().Server();
                    server
                        .AddEntrySpot<ProbeEntrySpot>()
                        .AddActorFactory<ProbeActor, ProbeActorFactory>(
                            "probe-actor",
                            f => f.DisableRelocation()
                        )
                        .AddSpotFactory<ProbeUserSpot>(UserType, f => f.DisableRelocation())
                        .AddInstanceSpotFactory<ProbeInstanceSpot>(
                            InstanceType,
                            f => f.DisableRelocation()
                        );
                });
            })
            .Build();

    private static HeldWorker StartHeldWorker(IZLinkSpotCommonContext context, bool io)
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ioRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var cpuRelease = new ManualResetEventSlim(false);
        var callerCancel = new CancellationTokenSource();
        var task = io
            ? context
                .RunIoWorker<int>(async _ =>
                {
                    started.TrySetResult();
                    await ioRelease.Task.ConfigureAwait(false);
                    return 1;
                })
                .Async(callerCancel.Token)
                .AsTask()
            : context
                .RunCpuWorker<int>(_ =>
                {
                    started.TrySetResult();
                    cpuRelease.Wait(Wait);
                    return 1;
                })
                .Async(callerCancel.Token)
                .AsTask();
        return new HeldWorker(started, ioRelease, cpuRelease, callerCancel, task);
    }

    private sealed class HeldWorker(
        TaskCompletionSource started,
        TaskCompletionSource ioRelease,
        ManualResetEventSlim cpuRelease,
        CancellationTokenSource callerCancel,
        Task<int> callTask
    ) : IDisposable
    {
        public async Task WaitStartedAsync()
        {
            await started.Task.WaitAsync(Wait);
            callerCancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callTask.WaitAsync(Wait));
        }

        public void Release()
        {
            ioRelease.TrySetResult();
            cpuRelease.Set();
        }

        public void Dispose()
        {
            Release();
            callerCancel.Dispose();
            cpuRelease.Dispose();
        }
    }

    private sealed record ClosingRecord(
        ZLinkSpotCloseReason Reason,
        DateTimeOffset Deadline,
        DateTimeOffset CalledAt,
        bool TokenCancelledAtEntry
    );

    private sealed class SpotProbe
    {
        public ConcurrentDictionary<string, IZLinkSpotCommonContext> Contexts { get; } = new();
        public ConcurrentDictionary<string, int> Counts { get; } = new();
        public ConcurrentDictionary<string, ClosingRecord> ClosingRecords { get; } = new();
        public ConcurrentDictionary<string, TaskCompletionSource> ClosedSignals { get; } = new();
        public bool RunWorkerInClosing { get; init; }
        public bool HoldOnClosing { get; init; }
        public bool? IdleWorkerIo { get; init; }
        public HeldWorker? IdleWorker { get; set; }
        public bool SubmitWorkerOnActorJoin { get; init; }
        public HeldWorker? ActorHeldWorker { get; set; }
        public TaskCompletionSource ActorLeftSignal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int CallbackWorkerResult { get; set; }
        public TaskCompletionSource ClosingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseClosing { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int ClosingCount(string spotId) => Counts.GetValueOrDefault(spotId);

        public Task WaitClosedAsync(string spotId) =>
            ClosedSignals
                .GetOrAdd(
                    spotId,
                    static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)
                )
                .Task.WaitAsync(Wait);

        public async ValueTask RecordClosingAsync(
            IZLinkSpotCommonContext context,
            ZLinkSpotClosingContext closing,
            CancellationToken cancellationToken
        )
        {
            Counts.AddOrUpdate(context.SpotId, 1, static (_, count) => count + 1);
            ClosingRecords[context.SpotId] = new ClosingRecord(
                closing.Reason,
                closing.Deadline,
                DateTimeOffset.UtcNow,
                cancellationToken.IsCancellationRequested
            );
            ClosingEntered.TrySetResult();
            if (RunWorkerInClosing)
            {
                CallbackWorkerResult = await context
                    .RunIoWorker<int>(_ => ValueTask.FromResult(99))
                    .Async()
                    .ConfigureAwait(false);
            }
            if (HoldOnClosing)
                await ReleaseClosing.Task.ConfigureAwait(false);
            ClosedSignals
                .GetOrAdd(
                    context.SpotId,
                    static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)
                )
                .TrySetResult();
        }
    }

    private sealed record PingRequest(string Text);

    private sealed record PingReply(string Text);

    private sealed class PingHandler
        : IZLinkSpotRequestHandler<ProbeInstanceSpot, PingRequest, PingReply>
    {
        public ValueTask<PingReply> HandleAsync(
            ProbeInstanceSpot spot,
            IZLinkMessageContext context,
            PingRequest request,
            CancellationToken cancellationToken
        )
        {
            spot.StartIdleWorker();
            return ValueTask.FromResult(new PingReply(request.Text));
        }
    }

    private sealed record JoinSpotCommand(string SpotId);

    private sealed record JoinSpotAck;

    private sealed class ProbeActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class ProbeActorFactory : IZLinkActorFactory<ProbeActor>
    {
        public ValueTask<ProbeActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ProbeActor(context));
    }

    private sealed class JoinSpotHandler
        : IZLinkEntrySpotActorRequestHandler<
            ProbeEntrySpot,
            ProbeActor,
            JoinSpotCommand,
            JoinSpotAck
        >
    {
        public ValueTask<JoinSpotAck> HandleAsync(
            ProbeEntrySpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            JoinSpotCommand request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot(request.SpotId).Defer();
            return ValueTask.FromResult(new JoinSpotAck());
        }
    }

    private sealed class ProbeEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<JoinSpotHandler, ProbeActor>();
        }

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ProbeActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class ProbeUserSpot(IZLinkSpotContext context, SpotProbe probe)
        : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() => probe.Contexts[Context.SpotId] = Context;

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public async ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            if (probe.SubmitWorkerOnActorJoin)
            {
                probe.ActorHeldWorker = StartHeldWorker(Context, io: true);
                await Context.LeaveActorAsync(actor, cancellationToken).ConfigureAwait(false);
                probe.ActorLeftSignal.TrySetResult();
            }
        }

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken cancellationToken
        ) => probe.RecordClosingAsync(Context, closing, cancellationToken);
    }

    private sealed class ProbeInstanceSpot(IZLinkInstanceSpotContext context, SpotProbe probe)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void StartIdleWorker()
        {
            if (probe.IdleWorkerIo is { } io && Context.SpotId == "idle-inst")
                probe.IdleWorker = StartHeldWorker(Context, io);
        }

        public void Configure()
        {
            probe.Contexts[Context.SpotId] = Context;
        }

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken cancellationToken
        ) => probe.RecordClosingAsync(Context, closing, cancellationToken);
    }
}
