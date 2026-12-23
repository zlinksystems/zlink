using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

// Spot messaging §7: an Instance intent message that reaches a closing owner before the step 3
// decision waits in its queue and runs once, in arrival order, in the next incarnation on the
// same node. §9: a request that arrives after the decision resolves the authority again.
public sealed partial class SpotCloseConformanceTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Instance_intents_before_the_decision_run_in_order_on_the_same_node(
        bool idle,
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: idle ? TimeSpan.FromMilliseconds(20) : null
        );
        var spotId = $"undecided-{Guid.NewGuid():N}";
        var (released, decide) = (Signal(), Signal());
        host.State.OnScopeDisposing = () =>
        {
            released.TrySetResult();
            return decide.Task;
        };
        host.State.HandlerMode = idle ? null : "closeAndReturn";
        try
        {
            var first = await host.RequestInstanceAsync(spotId);
            await released.Task.WaitAsync(Wait);
            host.State.HandlerMode = null;
            await using var peer = remote ? await StartPeerAsync(host) : null;
            var caller = peer ?? host;
            var closing = await InstanceActivationAsync(host, spotId, first.Generation);
            host.Store.ObserveMissingPlacementFor = spotId;

            await caller.SendInstanceAsync(spotId, "sent");
            await ObserveQueuedAsync(closing, 1);
            var asked = caller.RequestInstanceAsync(spotId, "asked");
            await ObserveQueuedAsync(closing, 2);
            decide.TrySetResult();

            AssertRanOnSameNode(host, first, await asked.WaitAsync(Wait), "sent", "asked");
        }
        finally
        {
            decide.TrySetResult();
        }
    }

    // Two places the next incarnation can be in when a message arrives: its authority is not
    // written yet, or it has the registration and is still initializing.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Instance_intents_during_reincarnation_run_after_the_retained_intent(
        bool initializing,
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"reincarnating-{Guid.NewGuid():N}";
        var (first, closing) = await HoldClosingAsync(host, spotId);
        await using var peer = remote ? await StartPeerAsync(host) : null;
        var caller = peer ?? host;
        host.Store.ObserveMissingPlacementFor = spotId;
        var retained = caller.RequestInstanceAsync(spotId, "retained");
        await ObserveQueuedAsync(closing, 1);
        var (held, release) = initializing
            ? (Signal(), Signal())
            : (host.Store.PutHeld, host.Store.ReleasePut);
        if (initializing)
            host.State.OnReinitialize = async _ =>
            {
                held.TrySetResult();
                await release.Task;
            };
        else
            host.Store.HoldNextPutFor = spotId;
        try
        {
            host.State.ReleaseOnClosing.TrySetResult();
            await held.Task.WaitAsync(Wait);
            var permits = PermitsInUse(host);

            await caller.SendInstanceAsync(spotId, "sent");
            await ObserveArrivedAsync(1);
            var asked = caller.RequestInstanceAsync(spotId, "asked");
            await ObserveArrivedAsync(2);
            release.TrySetResult();

            var reply = await asked.WaitAsync(Wait);
            Assert.Equal((await retained.WaitAsync(Wait)).Generation, reply.Generation);
            AssertRanOnSameNode(host, first, reply, "retained", "sent", "asked");

            // The registration outlives the incarnation that gave it away.
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            var after = await caller.RequestInstanceAsync(spotId, "after").WaitAsync(Wait);
            Assert.Equal(reply.Generation, after.Generation);

            Task ObserveArrivedAsync(int count) =>
                initializing
                    ? ObserveAsync(() => PermitsInUse(host) >= permits + (ulong)count)
                    : ObserveQueuedAsync(closing, 1 + count);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    // A route the closing incarnation has taken but not queued yet stays ahead of the routes
    // the next incarnation takes.
    [Fact]
    public async Task Next_incarnation_takes_the_registration_after_the_ingress_of_the_closing_one()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"handover-{Guid.NewGuid():N}";
        var (first, closing) = await HoldClosingAsync(host, spotId);
        var retained = host.RequestInstanceAsync(spotId, "retained");
        await ObserveQueuedAsync(closing, 1);
        host.Store.HoldNextPutFor = spotId;
        host.State.ReleaseOnClosing.TrySetResult();
        await host.Store.PutHeld.Task.WaitAsync(Wait);
        var (entered, release) = (Signal(), Signal());
        var ingress = closing
            ._serial.RunIngressAsync(async () =>
            {
                entered.TrySetResult();
                await release.Task;
            })
            .AsTask();
        try
        {
            await entered.Task.WaitAsync(Wait);
            host.Store.ReleasePut.TrySetResult();
            await ObserveReincarnatedAsync(host, spotId, first.Generation);
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            Assert.Equal([first.Generation], host.State.InitializedGenerations);
        }
        finally
        {
            host.Store.ReleasePut.TrySetResult();
            release.TrySetResult();
        }
        await ingress.WaitAsync(Wait);
        AssertRanOnce(host, first, await retained.WaitAsync(Wait), "retained");
    }

    // The pump gives a Spot its routes after a whole batch. The decision takes the ones it
    // has already put down for the Spot.
    [Fact]
    public async Task Send_the_pump_holds_for_the_Spot_is_counted_by_the_decision()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"pump-held-{Guid.NewGuid():N}";
        var (first, _) = await HoldClosingAsync(host, spotId);
        host.Store.ObserveMissingPlacementFor = spotId;
        using var source = GateRequestSource(host, 1, 3);
        // The first record holds the pump while the next two gather into one batch.
        var withoutIntent = host.RequestAsync(spotId);
        await source.Entered(1).WaitAsync(Wait);
        await host.SendInstanceAsync(spotId, "batch-first");
        await host.SendInstanceAsync(spotId, "batch-second");
        source.Release(1);
        await source.Entered(3).WaitAsync(Wait);
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotFound,
            Assert.IsType<ZLinkFrameworkException>(await withoutIntent.WaitAsync(Wait)).Kind
        );

        host.State.ReleaseOnClosing.TrySetResult();
        await ObserveReincarnatedAsync(host, spotId, first.Generation);
        source.Release(3);

        await ObserveAsync(() => host.State.InstanceHandlerMarkers.Count == 3);
        Assert.Equal(["initial", "batch-first", "batch-second"], host.State.InstanceHandlerMarkers);
        Assert.Equal(0, host.Store.MissingPlacementCalls);
    }

    [Fact]
    public async Task Close_ends_subscriptions_with_the_local_resources()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spot = await host.CreateSpotAsync();
        var node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var activation = Assert.Single(await node.Catalog.SnapshotIdleEvictionCandidatesAsync());
        activation.NativeSpot.SetSubscription(SpotCloseHost.MeshName, "room.updated");
        Assert.Single(node.Node.Subjects());
        var (released, decide) = (Signal(), Signal());
        host.State.OnScopeDisposing = () =>
        {
            released.TrySetResult();
            return decide.Task;
        };
        var close = host.CloseAsync(spot);
        try
        {
            await released.Task.WaitAsync(Wait);

            Assert.Empty(node.Node.Subjects());
            Assert.False(
                (
                    (ZLinkManagedSpot)((ZLinkBackendSpotWrapper)activation.NativeSpot).NativeSpot
                ).Matches(SpotCloseHost.MeshName, "room.updated")
            );
            // The registration stays, and its queue answers.
            Assert.Equal(
                ZLinkFrameworkErrorKind.NotFound,
                Assert
                    .IsType<ZLinkFrameworkException>(await host.RequestAsync(spot.SpotId))
                    .Kind
            );
        }
        finally
        {
            decide.TrySetResult();
        }
        Assert.Equal(true, await close.WaitAsync(Wait));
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

            AssertRanOnce(host, first, reply, "after");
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

        AssertRanOnce(host, first, reply, "resolved");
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
        using var source = GateRequestSource(host, 1);
        var pending = (peer ?? host).RequestInstanceAsync(spotId, "dispatched");
        try
        {
            // The mailbox gave the request to the dispatch pump, which has not found its Spot yet.
            await source.Entered(1).WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            source.Release(1);
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnce(host, first, reply, "dispatched");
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
    public async Task Instance_intents_during_idle_OnClosing_wait_for_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromMilliseconds(20)
        );
        var spotId = $"idle-closing-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        var closing = await InstanceActivationAsync(host, spotId, first.Generation);
        host.Store.ObserveMissingPlacementFor = spotId;

        // §9: a message without the intent finds a Closing owner.
        var withoutIntent = Assert.IsType<ZLinkFrameworkException>(await host.RequestAsync(spotId));
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, withoutIntent.Kind);

        await host.SendInstanceAsync(spotId, "sent");
        await ObserveQueuedAsync(closing, 1);
        var asked = host.RequestInstanceAsync(spotId, "asked");
        await ObserveQueuedAsync(closing, 2);

        // A waiting message does not read the authority again while OnClosing runs.
        var reads = 0;
        host.Store.BeforeRead = key =>
        {
            if (IsAuthorityOf(key, spotId))
                Interlocked.Increment(ref reads);
            return Task.CompletedTask;
        };
        await Task.Delay(TimeSpan.FromMilliseconds(100));
        Assert.Equal(0, Volatile.Read(ref reads));
        host.State.ReleaseOnClosing.TrySetResult();

        AssertRanOnSameNode(host, first, await asked.WaitAsync(Wait), "sent", "asked");
    }

    [Fact]
    public async Task Cold_activation_message_joining_an_idle_OnClosing_runs_in_the_next_incarnation()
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
        host.State.ReleaseOnClosing.TrySetResult();

        Assert.Equal(RequestResult.Ok, (await joined.WaitAsync(Wait)).Result);
        Assert.Equal(["initial", "joined"], host.State.InstanceHandlerMarkers);
        Assert.Equal(2, host.State.InitializedGenerations.Distinct().Count());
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

            // The lifecycle lane has the eviction when this call returns, ahead of the request.
            var eviction = EvictIdleAsync(host, activation);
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

    // A Spot that took longer to create than the idle timeout has no work in its queue before
    // its first message arrives. The sweep reads that message as waiting.
    [Fact]
    public async Task First_message_of_a_new_incarnation_counts_as_waiting_work()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var waiting = false;
        host.State.OnInstanceInitializing = context =>
            waiting = ((ZLinkSpotActivation)context).HasPendingApplicationWork;
        var spotId = $"idle-first-{Guid.NewGuid():N}";

        var reply = await host.RequestInstanceAsync(spotId).WaitAsync(Wait);

        Assert.True(waiting);
        var activation = await InstanceActivationAsync(host, spotId, reply.Generation);
        await ObserveAsync(() => !activation.HasPendingApplicationWork);
    }

    [Fact]
    public async Task A_failed_idle_eviction_leaves_the_Spot_Ready_and_the_next_sweep_evicts_it()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromSeconds(1)
        );
        var spotId = $"idle-failed-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        host.Store.ThrowAuthorityMutationFor = spotId;

        await ObserveAsync(() => host.Store.ThrowAuthorityMutationFor is null);
        Assert.Equal(0, host.State.OnClosingCalls);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        await ObserveAsync(async () => await host.AuthorityAsync(spotId) == "Missing");

        Assert.Equal(1, host.State.OnClosingCalls);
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
                IsAuthorityOf(key, spotId)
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

    private static void AssertRanOnce(
        SpotCloseHost host,
        SpotCloseInstanceReply first,
        SpotCloseInstanceReply reply,
        params string[] markers
    )
    {
        Assert.Equal(markers[^1], reply.Marker);
        Assert.NotEqual(first.Generation, reply.Generation);
        Assert.Equal(["initial", .. markers], host.State.InstanceHandlerMarkers);
    }

    // The handlers ran on this host and no cold placement chose a node for the Spot.
    private static void AssertRanOnSameNode(
        SpotCloseHost host,
        SpotCloseInstanceReply first,
        SpotCloseInstanceReply reply,
        params string[] markers
    )
    {
        AssertRanOnce(host, first, reply, markers);
        Assert.Equal(0, host.Store.MissingPlacementCalls);
    }

    // A Close the Spot requested itself, held in OnClosing.
    private static async Task<(
        SpotCloseInstanceReply First,
        ZLinkSpotActivation Closing
    )> HoldClosingAsync(SpotCloseHost host, string spotId)
    {
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        return (first, await InstanceActivationAsync(host, spotId, first.Generation));
    }

    private static bool IsAuthorityOf(ZLinkStoreKey key, string spotId) =>
        key.Value.StartsWith("authority\0", StringComparison.Ordinal)
        && key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal);

    private static ulong PermitsInUse(SpotCloseHost host) =>
        host.Runtime.GetHostCapacityStatus()!.ApplicationJobQueue.PermitsInUse;

    private static Task ObserveQueuedAsync(ZLinkSpotActivation activation, int count) =>
        ObserveAsync(() => activation._serial.PendingApplicationCount == count);

    private static Task ObserveReincarnatedAsync(
        SpotCloseHost host,
        string spotId,
        ulong generation
    ) =>
        ObserveAsync(async () =>
            await host
                .Runtime.Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.ObjectGeneration != generation
        );

    private static Task ObserveAsync(Func<bool> condition) =>
        ObserveAsync(() => Task.FromResult(condition()));

    private static async Task ObserveAsync(Func<Task<bool>> condition)
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (!await condition())
            await Task.Delay(1, deadline.Token);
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

    // What the idle sweep does with a candidate.
    private static Task<bool> EvictIdleAsync(SpotCloseHost host, ZLinkSpotActivation activation) =>
        host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.CloseFromContextAsync(
                activation,
                CancellationToken.None,
                reason: ZLinkSpotCloseReason.IdleEvicted
            )
            .AsTask();

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static GatedRequestSource GateRequestSource(SpotCloseHost host, params int[] calls)
    {
        var gate = new GatedRequestSource(
            new ZLinkRequestSourceFenceResolver(
                host.Runtime.Services.GetRequiredService<IZLinkMeshNodeLocationResolver>(),
                host.Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                SpotCloseHost.MeshName
            ),
            calls
        );
        Assert
            .IsAssignableFrom<IZLinkBackendRequestSourceFenceObserver>(
                host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
            )
            .SetRequestSourceAcceptance(gate);
        return gate;
    }

    // Holds the named acceptances, counted from 1, of the records the pump hands to Spots.
    private sealed class GatedRequestSource(IZLinkBackendRequestSourceAcceptance inner, int[] calls)
        : IZLinkBackendRequestSourceAcceptance,
            IDisposable
    {
        private readonly Dictionary<
            int,
            (TaskCompletionSource Entered, TaskCompletionSource Released)
        > _held = calls.ToDictionary(static call => call, static _ => (Signal(), Signal()));
        private int _calls;

        internal Task Entered(int call) => _held[call].Entered.Task;

        internal void Release(int call) => _held[call].Released.TrySetResult();

        public void Dispose()
        {
            foreach (var call in _held.Keys)
                Release(call);
        }

        public async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            if (_held.TryGetValue(Interlocked.Increment(ref _calls), out var held))
            {
                held.Entered.TrySetResult();
                await held.Released.Task.WaitAsync(cancellationToken);
            }
            return await inner.AcceptAsync(
                polled,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
        }
    }
}
