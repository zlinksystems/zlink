using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

// Spot messaging §9: an Instance intent request that a closing owner refuses before its queue
// admits it resolves the authority again and runs exactly once in the next incarnation.
public sealed partial class SpotCloseConformanceTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_after_native_release_runs_once_in_the_next_incarnation(
        bool idle
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: idle ? TimeSpan.FromMilliseconds(20) : null
        );
        var spotId = $"native-released-{Guid.NewGuid():N}";
        var (disposing, release) = (Signal(), Signal());
        host.State.OnScopeDisposing = () =>
        {
            disposing.TrySetResult();
            return release.Task;
        };
        host.State.HandlerMode = idle ? null : "closeAndReturn";
        try
        {
            var first = await host.RequestInstanceAsync(spotId);
            await disposing.Task.WaitAsync(Wait);
            host.State.HandlerMode = null;

            var reply = await RequestAcrossAsync(host, spotId, "after", release);

            AssertRanOnceInNextIncarnation(host, first, reply, "after");
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_during_reincarnation_runs_once_after_the_retained_intent()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"reincarnating-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var closing = await InstanceActivationAsync(host, spotId, first.Generation);
        var retained = host.RequestInstanceAsync(spotId, "retained");
        await ObserveOwnerAcceptanceAsync(closing).WaitAsync(Wait);
        host.Store.HoldNextPutFor = spotId;
        try
        {
            host.State.ReleaseOnClosing.TrySetResult();
            await host.Store.PutHeld.Task.WaitAsync(Wait);

            var reply = await RequestAcrossAsync(host, spotId, "late", host.Store.ReleasePut);

            Assert.Equal((await retained.WaitAsync(Wait)).Generation, reply.Generation);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.Equal(["initial", "retained", "late"], host.State.InstanceHandlerMarkers);
        }
        finally
        {
            host.Store.ReleasePut.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_after_the_release_decision_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"releasing-{Guid.NewGuid():N}";
        host.Store.HoldAuthorityDeleteFor = spotId;
        host.State.HandlerMode = "closeAndReturn";
        try
        {
            var first = await host.RequestInstanceAsync(spotId);
            await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
            host.State.HandlerMode = null;

            var reply = await RequestAcrossAsync(
                host,
                spotId,
                "after",
                host.Store.ReleaseAuthorityDelete
            );

            AssertRanOnceInNextIncarnation(host, first, reply, "after");
        }
        finally
        {
            host.Store.ReleaseAuthorityDelete.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_resolved_before_Close_ends_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"resolved-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var encoding = Signal();
        using var release = new ManualResetEventSlim();
        var pending = Task.Run(() =>
            host.RequestInstanceAsync(
                spotId,
                new SpotCloseProbeRequest("resolved")
                {
                    OnEncoding = () =>
                    {
                        encoding.TrySetResult();
                        Assert.True(release.Wait(Wait));
                    },
                }
            )
        );
        try
        {
            await encoding.Task.WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            release.Set();
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnceInNextIncarnation(host, first, reply, "resolved");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_dispatched_after_Close_ends_runs_once_in_the_next_incarnation(
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"dispatched-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var gate = new GatedRequestSource(
            new ZLinkRequestSourceFenceResolver(
                host.Runtime.Services.GetRequiredService<IZLinkMeshNodeLocationResolver>(),
                host.Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                SpotCloseHost.MeshName
            )
        );
        Assert
            .IsAssignableFrom<IZLinkBackendRequestSourceFenceObserver>(
                host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
            )
            .SetRequestSourceAcceptance(gate);
        var pending = (peer ?? host).RequestInstanceAsync(spotId, "dispatched");
        try
        {
            // The mailbox gave the request to the dispatch pump, which has not found its Spot yet.
            await gate.Entered.Task.WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            gate.Release.TrySetResult();
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnceInNextIncarnation(host, first, reply, "dispatched");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Unregistering_a_Spot_refuses_the_Instance_intent_routes_no_queue_took(
        bool ownerClosed
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "unregister");
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        var state = pump.RegisterSpot("unregistered");
        if (ownerClosed)
            state.DispatchHandler = static _ =>
                (ValueTask.FromException(new ObjectDisposedException("Spot execution")), null);
        var terminals = new ConcurrentQueue<(RequestResult, uint)>();
        state.Routes.Enqueue(
            new ZLinkBackendRouteReceived(
                [],
                null,
                null,
                1,
                static _ => SubmitResult.Ok,
                terminalReply: (result, failureCode) =>
                {
                    terminals.Enqueue((result, failureCode));
                    return SubmitResult.Ok;
                }
            )
        );

        await pump.UnregisterSpotAsync("unregistered", state);

        Assert.Equal(
            (RequestResult.Conflict, (uint)Pb.FrameworkErrorCode.SpotMoving),
            Assert.Single(terminals)
        );
        Assert.Empty(state.Routes);
    }

    [Fact]
    public async Task Instance_intent_during_idle_OnClosing_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromMilliseconds(20)
        );
        var spotId = $"idle-closing-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);

        // A request without the intent keeps its own result.
        var withoutIntent = Assert.IsType<ZLinkFrameworkException>(await host.RequestAsync(spotId));
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, withoutIntent.Kind);

        var reply = await RequestAcrossAsync(host, spotId, "after", host.State.ReleaseOnClosing);

        AssertRanOnceInNextIncarnation(host, first, reply, "after");
    }

    [Fact]
    public async Task Cold_activation_message_joining_an_idle_OnClosing_is_told_to_resolve_again()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromMilliseconds(20)
        );
        var spotId = $"idle-joined-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);

        var joined = await AdmitRetainedIntentAsync(
            host,
            await InstanceActivationAsync(host, spotId, first.Generation),
            await InstanceAuthorityAsync(host, spotId),
            spotId,
            "joined"
        );
        var refusal = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            joined.WaitAsync(Wait)
        );
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, refusal.FrameworkFailureCode);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
    }

    [Fact]
    public async Task Idle_eviction_yields_to_an_accepted_request_that_has_not_started()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"idle-queued-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var activation = await InstanceActivationAsync(host, spotId, first.Generation);
        var (blocked, release) = (Signal(), Signal());
        var blocker = activation.PostLifecycleOperation(
            async (_, _) =>
            {
                blocked.TrySetResult();
                await release.Task;
                return true;
            }
        );
        Assert.NotNull(blocker);
        try
        {
            await blocked.Task.WaitAsync(Wait);
            var pending = host.RequestInstanceAsync(spotId, "queued");
            await ObserveOwnerAcceptanceAsync(activation).WaitAsync(Wait);

            var eviction = EvictIdleAsync(activation);
            await ObserveIdleDecisionAsync(activation, eviction).WaitAsync(Wait);
            release.TrySetResult();

            var reply = await pending.WaitAsync(Wait);
            Assert.False(await eviction.WaitAsync(Wait));
            Assert.Equal(first.Generation, reply.Generation);
            Assert.Equal(["initial", "queued"], host.State.InstanceHandlerMarkers);
            Assert.Equal(0, host.State.OnClosingCalls);
        }
        finally
        {
            release.TrySetResult();
            await blocker.WaitAsync(Wait);
        }
    }

    // A Spot that took longer to create than the idle timeout is an idle candidate before its
    // first message has started.
    [Fact]
    public async Task Idle_eviction_yields_to_the_first_message_of_a_new_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"idle-first-{Guid.NewGuid():N}";
        Task<bool>? eviction = null;
        host.State.OnInstanceInitializing = context =>
        {
            var activation = (ZLinkSpotActivation)context;
            using (ExecutionContext.SuppressFlow())
                eviction = Task.Run(() => EvictIdleAsync(activation));
            Assert.True(ObserveIdleDecisionAsync(activation, eviction).Wait(Wait));
        };

        var reply = await host.RequestInstanceAsync(spotId).WaitAsync(Wait);

        Assert.False(await eviction!.WaitAsync(Wait));
        Assert.Equal("initial", reply.Marker);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
        Assert.Equal(0, host.State.OnClosingCalls);
    }

    [Fact]
    public async Task First_requests_run_once_when_creation_outlasts_the_idle_timeout()
    {
        const int spots = 40;
        var idleTimeout = TimeSpan.FromMilliseconds(1);
        var relocation = new InMemoryRelocationStore();
        await using var host = await SpotCloseHost.StartAsync(
            relocationStore: relocation,
            instanceIdleTimeout: idleTimeout
        );
        host.State.OnInstanceInitializing = _ =>
        {
            var started = Stopwatch.GetTimestamp();
            Assert.True(
                SpinWait.SpinUntil(() => Stopwatch.GetElapsedTime(started) > idleTimeout, Wait)
            );
        };
        var markers = Enumerable.Range(0, spots).Select(static index => $"first-{index}").ToArray();
        var failures = new List<string>();

        foreach (var marker in markers)
            try
            {
                await host.RequestInstanceAsync($"{marker}-{Guid.NewGuid():N}", marker);
            }
            catch (ZLinkFrameworkException failure)
            {
                failures.Add($"{marker}: {failure.Kind} {failure.Message}");
            }

        output.WriteLine($"Stored activation messages left: {relocation.Payloads.Count}");
        Assert.Empty(failures);
        Assert.Equal(markers, host.State.InstanceHandlerMarkers);
    }

    // Sends one Instance intent request into a held Close, waits until the owner has refused it
    // and the caller reads the authority again, then lets the Close finish.
    private static async Task<SpotCloseInstanceReply> RequestAcrossAsync(
        SpotCloseHost host,
        string spotId,
        string marker,
        TaskCompletionSource releaseClose
    )
    {
        // The first read can be the initial resolution.
        var resolvedAgain = Signal();
        var reads = 0;
        host.Store.BeforeRead = key =>
        {
            if (
                key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                && Interlocked.Increment(ref reads) == 2
            )
                resolvedAgain.TrySetResult();
            return Task.CompletedTask;
        };
        var pending = host.RequestInstanceAsync(spotId, marker);
        await Task.WhenAny(pending, resolvedAgain.Task).WaitAsync(Wait);
        host.Store.BeforeRead = null;
        releaseClose.TrySetResult();
        return await pending.WaitAsync(Wait);
    }

    private static void AssertRanOnceInNextIncarnation(
        SpotCloseHost host,
        SpotCloseInstanceReply first,
        SpotCloseInstanceReply reply,
        string marker
    )
    {
        Assert.Equal(marker, reply.Marker);
        Assert.NotEqual(first.Generation, reply.Generation);
        Assert.Equal(["initial", marker], host.State.InstanceHandlerMarkers);
    }

    private static async Task CloseInstanceAsync(
        SpotCloseHost host,
        string spotId,
        ulong generation
    )
    {
        Assert.True(
            await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.CloseAsync(spotId, generation, CancellationToken.None)
                .AsTask()
                .WaitAsync(Wait)
        );
        Assert.Equal("Missing", await host.AuthorityAsync(spotId));
    }

    private static async Task<ZLinkSpotActivation> InstanceActivationAsync(
        SpotCloseHost host,
        string spotId,
        ulong generation
    )
    {
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(spotId, SpotCloseHost.InstanceType, generation);
        Assert.NotNull(activation);
        return activation;
    }

    private static async Task<ZLinkAuthoritySnapshot> InstanceAuthorityAsync(
        SpotCloseHost host,
        string spotId
    ) =>
        Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;

    // The step of the idle sweep that decides and seals.
    private static Task<bool> EvictIdleAsync(ZLinkSpotActivation activation) =>
        activation
            .TryCloseIfNoActorsAsync(
                ZLinkSpotCloseReason.IdleEvicted,
                ZLinkSpotClosingDeadline.After(Wait, TimeProvider.System),
                requireNoActors: true,
                CancellationToken.None
            )
            .AsTask();

    private static async Task ObserveIdleDecisionAsync(
        ZLinkSpotActivation activation,
        Task<bool> eviction
    )
    {
        while (!eviction.IsCompleted && !activation.HasClosingSeal)
            await Task.Yield();
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class GatedRequestSource(IZLinkBackendRequestSourceAcceptance inner)
        : IZLinkBackendRequestSourceAcceptance
    {
        internal TaskCompletionSource Entered { get; } = Signal();
        internal TaskCompletionSource Release { get; } = Signal();

        public async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            Entered.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
            return await inner.AcceptAsync(
                polled,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
        }
    }
}
