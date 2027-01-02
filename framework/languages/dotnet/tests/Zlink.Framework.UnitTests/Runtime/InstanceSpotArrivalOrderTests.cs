using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7.1: one source sends to a cold Instance Spot and then, once it sees Ready, on
/// the Ready route. The Spot handles its messages in the order in which they arrived.
/// </summary>
public sealed class InstanceSpotArrivalOrderTests
{
    private const string SpotId = "ordered";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_paused_owner_stops_the_remote_first_request_before_reservation(
        bool duringRead
    )
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var target = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(target, limit.Token);
        var dropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drops = 0;
        using var observer = new TestHostMessageFlowListener(
            Path.Combine(Path.GetTempPath(), $"spot-owner-{Guid.NewGuid():N}.flow"),
            activity =>
            {
                if (
                    activity.OperationName == "zlink.message_flow"
                    && Equals(activity.GetTagItem("phase"), "dropped")
                    && Equals(activity.GetTagItem("spot_id"), SpotId)
                )
                {
                    Interlocked.Increment(ref drops);
                    dropped.TrySetResult();
                }
            }
        );
        var factories = 0;
        target.State.OnInstanceConstructed = _ => Interlocked.Increment(ref factories);
        target.Store.ObserveMissingPlacementFor = SpotId;
        caller.Store.ObserveMissingPlacementFor = SpotId;
        var runtime = target.Runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        var owner = runtime.OwnerToken;
        var reads = 0;
        // Hold recovery descriptor publication while paused so the background lease heartbeat
        // woken by LeaseLost cannot republish descriptors and reopen admission mid-test.
        var recoveryHold = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var originalSubmitRecovery = runtime.SubmitRecoveryDescriptorsAsync;
        runtime.SubmitRecoveryDescriptorsAsync = _ =>
            ValueTask.FromResult<IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>>(
                new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>
                {
                    [new ZLinkMeshNodeDescriptorKey("test", RoutingId.From("paused-recovery"))] =
                        recoveryHold.Task,
                }
            );
        try
        {
            void Pause()
            {
                // Install the live lease before acknowledging its descriptor publication.
                var right = runtime.ExecutionRight;
                var now = runtime.TimeProvider.GetUtcNow();
                right.LeaseLost(owner);
                right.LeaseClaimed(right.StartAttempt(), owner, now.AddMinutes(1), now);
                Assert.False(runtime.IsOwnerAdmissionOpen);
                Assert.True(runtime.ExecutionRight.HoldsOwnerLease(owner));
            }
            target.Store.BeforeRead = key =>
            {
                if (
                    key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                    && Interlocked.Increment(ref reads) == 1
                    && duringRead
                )
                    Pause();
                return Task.CompletedTask;
            };
            if (!duringRead)
                Pause();

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await caller.RequestInstanceAsync(SpotId, "initial", Limit)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
            // A single authority lookup can resolve more than one provider row.
            var afterRequest = reads;
            Assert.Equal(duringRead, afterRequest > 0);
            Assert.False(runtime.IsOwnerAdmissionOpen);
            await caller.SendInstanceAsync(SpotId, "paused");
            await dropped.Task.WaitAsync(limit.Token);
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            Assert.Equal(1, drops);
            Assert.Equal(afterRequest, reads);
            Assert.Equal(0, factories);
            Assert.Empty(target.State.InitializedGenerations);
            Assert.Equal(0, target.Store.MissingPlacementCalls);
            Assert.Equal(0, caller.Store.MissingPlacementCalls);
        }
        finally
        {
            recoveryHold.TrySetResult(false);
            runtime.SubmitRecoveryDescriptorsAsync = originalSubmitRecovery;
        }
    }

    [Fact]
    public async Task The_target_rechecks_capacity_after_the_first_request_was_routed()
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var target = await SpotCloseHost.StartAsync(
            new SpotCloseFaultStore(shared),
            spotLimit: 1
        );
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(target, limit.Token);

        var entered = Signal();
        var release = Signal();
        target.Store.BeforeRead = key =>
        {
            if (!key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal))
                return Task.CompletedTask;
            entered.TrySetResult();
            return release.Task;
        };
        var first = caller.RequestInstanceAsync(SpotId, "initial", Limit);
        try
        {
            await entered.Task.WaitAsync(limit.Token);
            await caller.RequestInstanceAsync("occupied", "other", Limit);
        }
        finally
        {
            release.TrySetResult();
        }

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () => await first);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Single(target.State.InitializedGenerations);
        Assert.Equal("other", Assert.Single(target.State.InstanceHandlerMarkers));
    }

    [Fact]
    public async Task The_source_completes_a_channel_error_without_selecting_another_server()
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var left = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var right = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(left, limit.Token);
        await caller.WaitForPeerAsync(right, limit.Token);

        var reads = 0;
        foreach (var server in new[] { left, right })
        {
            server.Store.BeforeRead = key =>
            {
                if (
                    key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                    && Interlocked.Increment(ref reads) == 1
                )
                    return Task.FromException(
                        new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, "Store unavailable")
                    );
                return Task.CompletedTask;
            };
        }

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
        {
            await caller.RequestInstanceAsync(SpotId, "initial", Limit);
        });
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(1, Volatile.Read(ref reads));
        Assert.Empty(left.State.InstanceHandlerMarkers);
        Assert.Empty(right.State.InstanceHandlerMarkers);
    }

    [Fact]
    public async Task The_first_request_uses_a_serving_candidate_when_admission_closes()
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var left = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var right = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(left, limit.Token);
        await caller.WaitForPeerAsync(right, limit.Token);

        // Discovery has already chosen a run when that target first reads this key.
        SpotCloseHost? refused = null;
        foreach (var server in new[] { left, right })
        {
            server.Store.BeforeRead = key =>
            {
                if (
                    key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                    && Interlocked.CompareExchange(ref refused, server, null) is null
                )
                    server.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
                return Task.CompletedTask;
            };
        }

        var reply = await caller.RequestInstanceAsync(SpotId, "initial", Limit);
        Assert.Equal("initial", reply.Marker);
        Assert.NotNull(refused);
        Assert.Empty(refused.State.InitializedGenerations);
        var serving = ReferenceEquals(refused, left) ? right : left;
        Assert.Single(serving.State.InitializedGenerations);
        Assert.Equal("initial", Assert.Single(serving.State.InstanceHandlerMarkers));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task No_other_run_returns_the_last_confirmed_refusal(bool readFails)
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var target = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(target, limit.Token);
        var reads = 0;
        target.Store.BeforeRead = key =>
        {
            if (
                key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
            )
            {
                Interlocked.Increment(ref reads);
                if (readFails)
                    caller.Store.BeforeRead = next =>
                        next.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                            ? Task.FromException(
                                new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "authority refresh failed"
                                )
                            )
                            : Task.CompletedTask;
                target.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
            }
            return Task.CompletedTask;
        };
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
        {
            await caller.RequestInstanceAsync(SpotId, "initial", Limit);
        });
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        if (readFails)
            Assert.Equal("authority refresh failed", failure.Message);
        Assert.Equal(1, Volatile.Read(ref reads));
        Assert.Empty(target.State.InitializedGenerations);
        Assert.Empty(target.State.InstanceHandlerMarkers);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_first_request_returns_the_application_failure_once(
        bool duringInitialization
    )
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var owner = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var caller = await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        await caller.WaitForPeerAsync(owner, limit.Token);

        var attempts = 0;
        void Refuse()
        {
            Interlocked.Increment(ref attempts);
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, "room closed");
        }

        if (duringInitialization)
            owner.State.OnInstanceInitializing = _ => Refuse();
        else
            owner.State.OnInstanceHandler = _ =>
            {
                Refuse();
                return Task.CompletedTask;
            };

        var requests = duringInitialization ? 1 : 2;
        for (var request = 1; request <= requests; request++)
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            {
                await caller.RequestInstanceAsync(SpotId, "initial", Limit);
            });
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal("room closed", failure.Message);
            Assert.Equal(request, Volatile.Read(ref attempts));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task A_message_that_joined_the_activation_runs_before_the_ready_route(bool sameNode) =>
        SecondMessageRunsBeforeTheReadyRouteAsync(joins: true, sameNode);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task A_message_that_missed_the_activation_runs_before_the_ready_route(bool sameNode) =>
        SecondMessageRunsBeforeTheReadyRouteAsync(joins: false, sameNode);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Messages_sent_during_the_activation_run_in_order(bool sameNode)
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var host = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var remote = sameNode ? null : await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        if (remote is not null)
            await remote.WaitForPeerAsync(host, limit.Token);
        var initializing = Signal();
        var initialize = Signal();
        host.State.StoredMarker = "initial";
        host.State.OnReinitialize = _ =>
        {
            initializing.TrySetResult();
            return initialize.Task;
        };
        var sent = Enumerable.Range(0, 32).Select(static index => $"{index}").ToArray();
        foreach (var marker in sent)
            await (remote ?? host).SendInstanceAsync(SpotId, marker);
        await initializing.Task.WaitAsync(limit.Token);
        initialize.SetResult();

        while (host.State.InstanceHandlerMarkers.Count < sent.Length)
            await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        Assert.Equal(string.Join(' ', sent), string.Join(' ', host.State.InstanceHandlerMarkers));
    }

    private static async Task SecondMessageRunsBeforeTheReadyRouteAsync(bool joins, bool sameNode)
    {
        var shared = new ZLinkInMemoryLocationStore();
        await using var owner = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var remote = sameNode ? null : await StartCallerAsync(shared);
        var caller = remote ?? owner;
        using var limit = new CancellationTokenSource(Limit);
        if (remote is not null)
            await remote.WaitForPeerAsync(owner, limit.Token);
        ZLinkSpotActivation? spot = null;
        var initializing = Signal();
        var initialize = Signal();
        var reading = Signal();
        var read = Signal();
        owner.State.StoredMarker = "initial";
        owner.State.OnInstanceConstructed = context =>
        {
            if (context.SpotId == SpotId)
                spot = Assert.IsType<ZLinkInstanceSpotActivation>(context);
        };

        if (joins)
        {
            owner.State.OnReinitialize = _ =>
                initializing.TrySetResult() ? initialize.Task : Task.CompletedTask;
            var first = caller.RequestInstanceAsync(SpotId, "a", Limit);
            await initializing.Task.WaitAsync(limit.Token);
            await caller.SendInstanceAsync(SpotId, "b");
            await ArrivedAsync();
            // While the first handler runs, only the joined message can read the authority. The
            // handler waits for that read, or for the message in the queue if nothing is read.
            owner.State.OnInstanceHandler = async _ =>
            {
                owner.State.OnInstanceHandler = null;
                await UntilAsync(() => reading.Task.IsCompleted || spot!.HasPendingCreationIntent);
            };
            owner.Store.HoldAfterPut = true;
            owner.Store.HoldNextPutFor = SpotId;
            initialize.SetResult();
            await owner.Store.PutHeld.Task.WaitAsync(limit.Token);
            HoldNextRead();
            owner.Store.ReleasePut.SetResult();
            await first;
            await UntilAsync(() => reading.Task.IsCompleted || Handled().Contains("b"));
        }
        else
        {
            await caller.RequestInstanceAsync(SpotId, "a", Limit);
            await ArrivedAsync();
            HoldNextRead();
            // The source read the authority before Ready.
            var signal = new SpotCloseProbeSignal("b");
            var codecs = caller.Runtime.Registration.Codecs;
            await caller.Runtime.ActivateInstanceSpotAsync(
                new InstanceSpotIntentAddress(
                    SpotCloseHost.MeshName,
                    SpotCloseHost.InstanceType,
                    SpotId
                ),
                ZLinkClientCallCodec.EncodeEnvelopeParts(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        ZLinkMessageKind.Command,
                        SpotCloseHost.MeshName,
                        ZLinkMessageNameResolver.ResolveFromMessage(signal)
                    ),
                    signal,
                    codecs
                ),
                request: false,
                Limit,
                metadata: null,
                limit.Token
            );
            await reading.Task.WaitAsync(limit.Token);
            Assert.Equal("a", string.Join(' ', Handled()));
        }

        // A joined message that read nothing leaves no read to hold for the next one.
        owner.Store.BeforeRead = null;
        // Both Spots are Ready, so these two take the same route.
        await caller.SendInstanceAsync(SpotId, "c");
        await ArrivedAsync();
        await spot!.PendingApplicationCompletion.WaitAsync(limit.Token);
        read.SetResult();
        await UntilAsync(() => Handled().Length == 3);

        Assert.Equal("a b c", string.Join(' ', Handled()));

        // One connection carries every message of the source, so what it sent before has arrived.
        async Task ArrivedAsync() => await caller.RequestInstanceAsync("other", "other", Limit);

        void HoldNextRead() =>
            owner.Store.BeforeRead = key =>
                key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                && reading.TrySetResult()
                    ? read.Task
                    : Task.CompletedTask;

        string[] Handled() =>
            [.. owner.State.InstanceHandlerMarkers.Where(static marker => marker != "other")];

        async Task UntilAsync(Func<bool> condition)
        {
            while (!condition())
                await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        }
    }

    private static Task<SpotCloseHost> StartCallerAsync(ZLinkInMemoryLocationStore shared) =>
        SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared), clientOnly: true);

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
