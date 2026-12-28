using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Timers;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed class SpotShutdownExecutionTests
{
    [Fact]
    public async Task Host_relocation_14_shutdown_cleanup_A()
    {
        var probe = new LateSpotProbe { HoldInitialization = true };
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddScoped<LateSpotLifetime>();
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-stop-late-spot")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<FinalizedSpot>(
                            "seed",
                            factory => factory.DisableRelocation()
                        )
                        .AddSpotFactory<LateClosingSpot>(
                            "late",
                            factory => factory.DisableRelocation()
                        )
                        .AddActorFactory<MemberActor, MemberActorFactory>(
                            "member",
                            factory => factory.DisableRelocation()
                        );
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var node = runtime.GetSpotNodeRuntime("forced-stop-late-spot");
        var catalog = node.Catalog;
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("seed", "seed")
            .InMesh("forced-stop-late-spot")
            .Async();
        var lateCreate = host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .Create("late")
            .InMesh("forced-stop-late-spot")
            .Async()
            .AsTask();
        await probe.InitializationEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var shutdownSnapshotReached = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var forceStop = new CancellationTokenSource();
        var hookCount = 0;
        catalog.BeforeShutdownCloseForTest = async _ =>
        {
            if (Interlocked.Increment(ref hookCount) != 1)
            {
                forceStop.Cancel();
                return;
            }
            shutdownSnapshotReached.TrySetResult();
            await releaseClose.Task.ConfigureAwait(false);
        };

        var releaseStop = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var stopping = node.ForceStopAsync(forceStop.Token).AsTask();
        try
        {
            await shutdownSnapshotReached.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await host
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("blocker", "seed")
                .InMesh("forced-stop-late-spot")
                .Async();
            var blocker = Assert.Single(node.Spots, item => item.SpotId == "blocker");
            var stopEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            // RequestStop has taken its own snapshot. Keep publication open until the
            // admitted creation finishes so the late Spot retains a live execution queue.
            using var registration = blocker.StopToken.Register(() =>
            {
                stopEntered.TrySetResult();
                releaseStop.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
            });
            releaseClose.TrySetResult();
            await stopEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            probe.ReleaseInitialization.TrySetResult();
            Assert.Equal(
                ZLinkSpotCreateState.Created,
                (await lateCreate.WaitAsync(TimeSpan.FromSeconds(5))).State
            );
            releaseStop.TrySetResult();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                stopping.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.ClosingCount);
        }
        finally
        {
            forceStop.Cancel();
            releaseStop.TrySetResult();
            probe.ReleaseInitialization.TrySetResult();
            releaseClose.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Forced_close_skips_the_callback_when_the_deadline_expires_before_fallback()
    {
        var probe = new LateSpotProbe();
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddScoped<LateSpotLifetime>();
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-close-deadline")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddEntrySpot<MemberEntry>()
                        .AddSpotFactory<LateClosingSpot>(
                            "late",
                            factory => factory.DisableRelocation()
                        )
                        .AddActorFactory<MemberActor, MemberActorFactory>(
                            "member",
                            factory => factory.DisableRelocation()
                        );
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("late", "late")
            .InMesh("forced-close-deadline")
            .Async();
        var node = runtime.GetSpotNodeRuntime("forced-close-deadline");
        using var forceStop = new CancellationTokenSource();
        // Fail the normal close before it claims the lifecycle turn, forcing catalog fallback.
        node.Catalog.BeforeShutdownCloseForTest = _ =>
        {
            forceStop.Cancel();
            throw new InvalidOperationException("Normal shutdown close failed.");
        };
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                node.ForceStopAsync(forceStop.Token).AsTask().WaitAsync(TimeSpan.FromSeconds(5))
            );
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.HostShutdownClosingCount);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Host_relocation_14_shutdown_cleanup_B()
    {
        var probe = new LateSpotProbe();
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddScoped<LateSpotLifetime>();
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-stop-close-fallback")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddEntrySpot<MemberEntry>()
                        .AddSpotFactory<LateClosingSpot>(
                            "late",
                            factory => factory.DisableRelocation()
                        )
                        .AddActorFactory<MemberActor, MemberActorFactory>(
                            "member",
                            factory => factory.DisableRelocation()
                        );
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("late", "late")
            .InMesh("forced-stop-close-fallback")
            .Async();
        var node = runtime.GetSpotNodeRuntime("forced-stop-close-fallback");
        var activation = Assert.Single(node.Spots);
        var joinedClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var closeQueued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var forceStop = new CancellationTokenSource();
        node.Catalog.CloseTransactionJoined = () => joinedClose.TrySetResult();
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate("member", "member")
                .InMesh("forced-stop-close-fallback")
                .Async()
        );
        var member = Assert.IsType<MemberActor>(await runtime.FindActorAsync("member"));
        Assert.True(
            (
                await activation.JoinActorAsync(member, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );
        var gate = activation._serial.ActorIngressOwner!;
        var gateEntered = 0;
        gate.GateOperation = operation =>
        {
            if (
                operation != ZLinkSerialGateOperation.Acquire
                || Interlocked.Exchange(ref gateEntered, 1) != 0
            )
                return;
            closeQueued.TrySetResult();
            releaseClose.Task.GetAwaiter().GetResult();
        };
        var explicitClose = Task.Run(async () =>
            await node.Catalog.CloseAsync(activation.SpotId, CancellationToken.None)
        );
        Task? stopping = null;
        try
        {
            await closeQueued.Task.WaitAsync(TimeSpan.FromSeconds(5));
            stopping = node.ForceStopAsync(forceStop.Token).AsTask();
            await joinedClose.Task.WaitAsync(TimeSpan.FromSeconds(5));
            forceStop.Cancel();
            releaseClose.TrySetResult();
            var closeFailure = await Record.ExceptionAsync(async () =>
            {
                Assert.False(await explicitClose.WaitAsync(TimeSpan.FromSeconds(5)));
            });
            Assert.True(closeFailure is null or OperationCanceledException);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                stopping!.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.HostShutdownClosingCount);
        }
        finally
        {
            forceStop.Cancel();
            releaseClose.TrySetResult();
            if (stopping is { IsCompleted: false })
            {
                try
                {
                    await stopping.WaitAsync(TimeSpan.FromSeconds(5));
                }
                catch (OperationCanceledException) { }
            }
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Shutdown_close_waits_for_location_discard_finalization()
    {
        using var host = new HostBuilder()
            .ConfigureServices(services =>
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("shutdown-discard-race")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<FinalizedSpot>(
                            "target",
                            factory => factory.DisableRelocation()
                        );
                })
            )
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("shutdown-discard-target", "target")
            .InMesh("shutdown-discard-race")
            .Async();
        var node = runtime.GetSpotNodeRuntime("shutdown-discard-race");
        var activation = Assert.Single(node.Spots);
        var closeOwnerSelected = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var discardCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        node.Catalog.BeforeShutdownCloseForTest = async owner =>
        {
            Assert.Same(activation, owner);
            closeOwnerSelected.TrySetResult();
            await runtime.DiscardLocationExecutionAsync(owner).ConfigureAwait(false);
            discardCompleted.TrySetResult();
        };

        await runtime
            .ForceStopAsync(CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        await closeOwnerSelected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await discardCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(activation.IsDisposed);
        Assert.Empty(node.Spots);
    }

    [Fact]
    public async Task Forced_stop_skips_user_spot_closing_after_active_handler_is_cancelled()
    {
        var probe = new Probe { WaitForCancellation = true };
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-stop-closing")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<Target>("target", factory => factory.DisableRelocation())
                        .AddSpotFactory<Source>("source", factory => factory.DisableRelocation());
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        var closeReached = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var continueClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? stopping = null;
        try
        {
            probe.Target = (await spots.Create("target").InMesh("forced-stop-closing").Async())
                .Spot
                .SpotId;
            await spots.Create("source").InMesh("forced-stop-closing").Async();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            runtime.GetSpotNodeRuntime("forced-stop-closing").Catalog.BeforeShutdownCloseForTest =
                _ =>
                {
                    closeReached.TrySetResult();
                    return new ValueTask(continueClose.Task);
                };
            using var forceStop = new CancellationTokenSource();
            stopping = runtime.ForceStopAsync(forceStop.Token).AsTask();
            await closeReached.Task.WaitAsync(TimeSpan.FromSeconds(5));
            forceStop.Cancel();
            await probe.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            continueClose.TrySetResult();
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.ClosingCount);
        }
        finally
        {
            continueClose.TrySetResult();
            probe.Release.TrySetResult("late reply");
            if (stopping is not null)
                await Assert.ThrowsAsync<OperationCanceledException>(() =>
                    stopping.WaitAsync(TimeSpan.FromSeconds(10))
                );
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Forced_stop_skips_user_spot_closing_when_queued_lifecycle_work_is_cancelled()
    {
        var probe = new Probe();
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-stop-queued-closing")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<Target>("target", factory => factory.DisableRelocation())
                        .AddSpotFactory<Source>("source", factory => factory.DisableRelocation());
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        var firstLifecycleQueued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var finalLifecycleQueued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var acquireCount = 0;
        Task? stopping = null;
        using var forceStop = new CancellationTokenSource();
        try
        {
            probe.Target = (
                await spots.Create("target").InMesh("forced-stop-queued-closing").Async()
            )
                .Spot
                .SpotId;
            await spots.Create("source").InMesh("forced-stop-queued-closing").Async();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var target = runtime
                .GetSpotNodeRuntime("forced-stop-queued-closing")
                .Spots.Single(spot => spot.SpotId == probe.Target);
            var gate = target._serial.ActorIngressOwner!;
            gate.GateOperation = operation =>
            {
                if (operation != ZLinkSerialGateOperation.Acquire)
                    return;
                switch (Interlocked.Increment(ref acquireCount))
                {
                    case 1:
                        firstLifecycleQueued.TrySetResult();
                        break;
                    case 2:
                        finalLifecycleQueued.TrySetResult();
                        forceStop.Cancel();
                        break;
                }
            };

            runtime
                .GetSpotNodeRuntime("forced-stop-queued-closing")
                .Catalog.BeforeShutdownCloseForTest = _ => ValueTask.CompletedTask;
            stopping = runtime.ForceStopAsync(forceStop.Token).AsTask();
            await firstLifecycleQueued.Task.WaitAsync(TimeSpan.FromSeconds(5));
            probe.Release.TrySetResult("reply");
            await probe.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await finalLifecycleQueued.Task.WaitAsync(TimeSpan.FromSeconds(5));
            forceStop.Cancel();
            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                stopping.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.ClosingCount);
        }
        finally
        {
            forceStop.Cancel();
            probe.Release.TrySetResult("late reply");
            if (stopping is not null && !stopping.IsCompleted)
                await Assert.ThrowsAsync<OperationCanceledException>(() =>
                    stopping.WaitAsync(TimeSpan.FromSeconds(10))
                );
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Forced_stop_respects_deadline_and_defers_spot_disposal_until_closing_ends()
    {
        var probe = new Probe { HoldClosing = true };
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddScoped<EntryScope>();
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("forced-close")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddEntrySpot<Entry>()
                        .AddSpotFactory<Target>("target", factory => factory.DisableRelocation())
                        .AddSpotFactory<Source>("source", factory => factory.DisableRelocation());
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ErrorSink.UnhandledCallbackException += error =>
        {
            IReadOnlyList<Exception> failures = error is AggregateException aggregate
                ? aggregate.Flatten().InnerExceptions
                : [error];
            foreach (var failure in failures)
                if (failure.Message == "late closing failure")
                    reported.TrySetResult(failure);
        };
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        var catalog = runtime.GetSpotNodeRuntime("forced-close").Catalog;
        probe.Target = (await spots.Create("target").InMesh("forced-close").Async()).Spot.SpotId;
        probe.Release.TrySetResult("reply");
        await spots.Create("source").InMesh("forced-close").Async();
        await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await probe.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var forceStop = new CancellationTokenSource();
        // Let the source observe cancellation while the target reports its closing failure.
        catalog.BeforeShutdownCloseForTest = activation =>
            activation.SpotId == probe.Target
                ? ValueTask.CompletedTask
                : new ValueTask(probe.ReleaseClosing.Task);
        var stopping = runtime.ForceStopAsync(forceStop.Token).AsTask();
        try
        {
            await probe.ClosingEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            forceStop.Cancel();
            var cancellation = await Assert.ThrowsAsync<OperationCanceledException>(() =>
                stopping.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(
                "Framework force-stop exceeded its cleanup deadline.",
                cancellation.Message
            );
            Assert.False(probe.Disposed.Task.IsCompleted);
            Assert.False(probe.EntryDisposed.Task.IsCompleted);
            await Assert.ThrowsAsync<ObjectDisposedException>(() =>
                catalog
                    .GetOrCreateAsync(
                        typeof(Target),
                        "late",
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                    .AsTask()
            );

            probe.ReleaseClosing.TrySetResult();
            await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failure = await reported.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsType<InvalidOperationException>(failure);
            await probe.EntryDisposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, probe.EntryClosingCount);
            Assert.Equal(1, probe.EntryDisposeCount);
        }
        finally
        {
            probe.ReleaseClosing.TrySetResult();
            if (!stopping.IsCompleted)
                await stopping.WaitAsync(TimeSpan.FromSeconds(5));
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Finalized_activation_accepts_stop_requests_from_stale_catalog_snapshot(
        int operation
    )
    {
        using var host = new HostBuilder()
            .ConfigureServices(services =>
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("finalized-stop")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<FinalizedSpot>(
                            "target",
                            factory => factory.DisableRelocation()
                        );
                })
            )
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("finalized-target", "target")
            .InMesh("finalized-stop")
            .Async();
        var node = runtime.GetSpotNodeRuntime("finalized-stop");
        var activation = Assert.Single(node.Spots);
        var token = activation.StopToken;
        var cancellationRequested = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseMembers = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var callbacks = 0;
        using var registration = token.Register(() =>
        {
            try
            {
                Assert.False(activation._lane.IsOnLane);
                activation.RequestStop();
                Interlocked.Increment(ref callbacks);
            }
            finally
            {
                cancellationRequested.TrySetResult();
            }
        });
        try
        {
            var finalization = activation.DiscardLocationExecutionAsync(() =>
                new ValueTask(releaseMembers.Task)
            );
            await cancellationRequested.Task;
            Assert.False(finalization.IsCompleted);
            activation.RequestStop();
            activation.CancelActiveOperations();
            releaseMembers.TrySetResult();
            // Await CTS disposal while retaining catalog membership to model a
            // previously taken snapshot. No clock controls this ordering.
            await finalization;
            Assert.Throws<ObjectDisposedException>(() =>
            {
                _ = activation.StopToken;
            });
            Assert.Equal(1, callbacks);
            Assert.Same(activation, Assert.Single(node.Spots));
            Assert.True(token.IsCancellationRequested);
            Assert.True(activation.IsDisposed);
            switch (operation)
            {
                case 0:
                    activation.CancelActiveOperations();
                    break;
                case 1:
                    activation.RequestStop();
                    break;
                case 2:
                    node.CancelActiveOperations();
                    break;
                case 3:
                    node.RequestStop();
                    break;
                case 4:
                    await runtime.ForceStopAsync(CancellationToken.None);
                    break;
            }
            Assert.True(token.IsCancellationRequested);
            Assert.Equal(1, callbacks);
        }
        finally
        {
            releaseMembers.TrySetResult();
            await runtime.DiscardLocationExecutionAsync(activation);
            await runtime.ForceStopAsync(CancellationToken.None);
        }
    }

    public sealed class FinalizedSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Shutdown_returns_while_a_spot_waits_for_a_response(bool complete)
    {
        var probe = new Probe();
        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    options
                        .AddRouteMesh("shutdown-execution")
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server()
                        .AddSpotFactory<Target>("target", factory => factory.DisableRelocation())
                        .AddSpotFactory<Source>("source", factory => factory.DisableRelocation());
                });
            })
            .Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var spots = host.Services.GetRequiredService<IZLinkSpotManager>();
        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        var returned = false;
        try
        {
            probe.Target = (await spots.Create("target").InMesh("shutdown-execution").Async())
                .Spot
                .SpotId;
            await spots.Create("source").InMesh("shutdown-execution").Async();
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (complete)
            {
                probe.Release.TrySetResult("reply");
                await probe.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            shutdown = (
                complete
                    ? runtime.ShutdownAsync()
                    : runtime.ShutdownAsync(TimeSpan.FromMilliseconds(50))
            ).AsTask();
            try
            {
                await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
                returned = true;
            }
            catch (TimeoutException) { }
            if (returned)
            {
                if (!complete)
                {
                    Assert.Equal(new[] { "target-started" }, probe.Events.ToArray());
                    probe.Release.TrySetResult("late reply");
                    probe.Release.TrySetResult("duplicate reply");
                }
                await probe.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await probe.TimerCancelled!.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(
                    complete
                        ? new[]
                        {
                            "target-started",
                            "target-ended",
                            "target-closing",
                            "target-disposed",
                        }
                        : new[] { "target-started", "target-ended", "target-disposed" },
                    probe.Events.ToArray()
                );
                Assert.Equal(complete ? 1 : 0, probe.ClosingCount);
                Assert.Equal(1, probe.RequestTerminals);
            }
        }
        finally
        {
            probe.Release.TrySetResult("late reply");
            if (shutdown is not null)
                await shutdown.WaitAsync(TimeSpan.FromSeconds(10));
            await host.StopAsync();
        }
        Assert.True(returned, "Shutdown must return before the application releases its response.");
        var result = await shutdown!;
        Assert.Equal(
            complete
                ? ZLinkFrameworkTerminationOutcome.Stopped
                : ZLinkFrameworkTerminationOutcome.ForceStopped,
            result.Outcome
        );
        Assert.Equal(
            complete
                ? ZLinkFrameworkTerminationReason.None
                : ZLinkFrameworkTerminationReason.DeadlineExceeded,
            result.Reason
        );
    }

    public sealed class Probe
    {
        public string Target = "";
        public int EntryClosingCount;
        public int EntryDisposeCount;
        public TaskCompletionSource EntryDisposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool HoldClosing { get; init; }
        public bool WaitForCancellation { get; init; }
        public TaskCompletionSource ClosingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseClosing { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<string> Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Completed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<string> Events { get; } = new();
        public int RequestTerminals;
        public int ClosingCount;
        public Task? TimerCancelled;
    }

    public sealed class LateSpotProbe
    {
        public bool HoldInitialization { get; init; }
        public int ClosingCount;
        public int HostShutdownClosingCount;
        public TaskCompletionSource InitializationEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseInitialization { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class LateSpotLifetime(LateSpotProbe probe) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            probe.Disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class LateClosingSpot(
        IZLinkSpotContext context,
        LateSpotProbe probe,
        LateSpotLifetime lifetime
    ) : IZLinkSpot<MemberActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        public LateSpotLifetime Lifetime { get; } = lifetime;

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            if (!probe.HoldInitialization)
                return;
            probe.InitializationEntered.TrySetResult();
            await probe.ReleaseInitialization.Task.ConfigureAwait(false);
        }

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref probe.ClosingCount);
            if (context.Reason == ZLinkSpotCloseReason.HostShutdown)
                Interlocked.Increment(ref probe.HostShutdownClosingCount);
            return ValueTask.CompletedTask;
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            MemberActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            MemberActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed record Hold(string Value);

    public sealed class EntryScope(Probe probe) : IAsyncDisposable
    {
        public void Closing() => Interlocked.Increment(ref probe.EntryClosingCount);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref probe.EntryDisposeCount);
            probe.EntryDisposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class Entry(IZLinkEntrySpotContext context, EntryScope scope) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cancellationToken
        )
        {
            scope.Closing();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MemberEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<MemberActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(
            MemberActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            MemberActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class MemberActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class MemberActorFactory : IZLinkActorFactory<MemberActor>
    {
        public ValueTask<MemberActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new MemberActor(context));
    }

    public sealed class Target(IZLinkSpotContext context, Probe probe) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref probe.ClosingCount);
            if (!probe.HoldClosing)
                Assert.Equal("target-ended", probe.Events.Last());
            probe.Events.Enqueue("target-closing");
            return probe.HoldClosing ? HoldClosingAsync() : ValueTask.CompletedTask;
        }

        private async ValueTask HoldClosingAsync()
        {
            probe.ClosingEntered.TrySetResult();
            await probe.ReleaseClosing.Task.ConfigureAwait(false);
            throw new InvalidOperationException("late closing failure");
        }
    }

    public sealed class Source(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
        public IZLinkTimer Timer { get; private set; } = null!;

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Timer = await Context.AddTimer<RequestTimer>(
                "request",
                TimeSpan.FromMilliseconds(10),
                cancellationToken: cancellationToken
            );
        }
    }

    public sealed class HoldHandler(Probe probe)
        : IZLinkSpotRequestHandler<Target, Hold, string>,
            IAsyncDisposable
    {
        public async ValueTask<string> HandleAsync(
            Target spot,
            IZLinkMessageContext context,
            Hold request,
            CancellationToken cancellationToken
        )
        {
            probe.Events.Enqueue("target-started");
            probe.Entered.TrySetResult();
            try
            {
                if (probe.WaitForCancellation)
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                else
                    return await probe.Release.Task;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            finally
            {
                probe.Events.Enqueue("target-ended");
                probe.Completed.TrySetResult();
            }
            return "cancelled";
        }

        public ValueTask DisposeAsync()
        {
            Assert.Equal(
                probe.ClosingCount > 0 ? "target-closing" : "target-ended",
                probe.Events.Last()
            );
            probe.Events.Enqueue("target-disposed");
            probe.Disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RequestTimer(Probe probe) : IZLinkSpotTimerHandler<Source>
    {
        public async ValueTask HandleAsync(
            Source spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        )
        {
            probe.TimerCancelled = spot.Timer.CancelAsync().AsTask();
            try
            {
                await spot
                    .Context.Outbound.RequestToSpot(probe.Target, new Hold("request"))
                    .Async<string>(cancellationToken);
            }
            finally
            {
                Interlocked.Increment(ref probe.RequestTerminals);
                probe.Completed.TrySetResult();
            }
        }
    }
}
