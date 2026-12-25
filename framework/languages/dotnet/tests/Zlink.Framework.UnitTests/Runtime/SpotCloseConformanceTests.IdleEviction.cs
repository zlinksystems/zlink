using System.Collections.Concurrent;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    private static readonly TimeSpan IdleTimeout = TimeSpan.FromMilliseconds(200);
    private const string NewGeneration = "new generation";

    // Spot messaging §7 and §9: work with an Instance intent that meets a closing Spot runs once in
    // the next generation, and other work ends with NotFound. An idle Close follows the same steps
    // as an explicit one.
    [Theory]
    [InlineData("idle", "on-closing", false, "request", NewGeneration)]
    [InlineData("idle", "on-closing", true, "request", NewGeneration)]
    [InlineData("idle", "on-closing", false, "send", "handled")]
    [InlineData("idle", "on-closing", true, "send", "handled")]
    [InlineData("idle", "on-closing", false, "no-intent", "NotFound")]
    [InlineData("idle", "on-closing", true, "no-intent", "NotFound")]
    [InlineData("idle", "delete-held", false, "request", NewGeneration)]
    [InlineData("idle", "delete-held", true, "request", NewGeneration)]
    [InlineData("idle", "delete-held", false, "send", "handled")]
    [InlineData("idle", "delete-held", true, "send", "handled")]
    [InlineData("idle", "delete-held", false, "no-intent", "NotFound")]
    [InlineData("idle", "delete-held", true, "no-intent", "NotFound")]
    [InlineData("idle", "deleted", false, "request", NewGeneration)]
    [InlineData("idle", "deleted", true, "request", NewGeneration)]
    [InlineData("idle", "deleted", false, "send", "handled")]
    [InlineData("idle", "deleted", true, "send", "handled")]
    [InlineData("idle", "closed", false, "request", NewGeneration)]
    [InlineData("idle", "closed", true, "request", NewGeneration)]
    [InlineData("explicit", "on-closing", false, "request", NewGeneration)]
    [InlineData("explicit", "on-closing", true, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", false, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", true, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", false, "send", "handled")]
    [InlineData("explicit", "delete-held", true, "send", "handled")]
    [InlineData("explicit", "delete-held", false, "no-intent", "NotFound")]
    [InlineData("explicit", "delete-held", true, "no-intent", "NotFound")]
    [InlineData("explicit", "deleted", false, "request", NewGeneration)]
    [InlineData("explicit", "deleted", true, "request", NewGeneration)]
    public async Task Work_that_meets_a_closing_instance_spot(
        string close,
        string stage,
        bool remote,
        string work,
        string expected
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: close == "idle" ? IdleTimeout : null
        );
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var spotId = $"{close}-{stage}-{Guid.NewGuid():N}";
        var (reached, release) = HoldStage(host, stage, spotId);
        try
        {
            await RunClosingStageAsync(
                host,
                peer ?? host,
                spotId,
                close,
                stage,
                work,
                expected,
                reached,
                release
            );
        }
        finally
        {
            release();
        }
    }

    // Spot messaging §7: messages that arrive after the decision to release, but before the
    // release, run once in the next generation in their arrival order. Waiting for the release
    // holds neither the receiver nor another Spot.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Messages_before_the_release_keep_their_order(bool remote)
    {
        await using var host = await SpotCloseHost.StartAsync();
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var spotId = $"order-{Guid.NewGuid():N}";
        var first = await caller.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(caller, spotId);
        var (reached, release) = HoldStage(host, "delete-held", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await caller.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            host.State.InstanceHandlerMarkers.Clear();

            await ArriveAsync(host, () => SendOnRouteAsync(caller, route, "order-0"));
            var request = Task.FromResult(first);
            await ArriveAsync(
                host,
                () =>
                {
                    request = RequestOnRouteAsync(caller, route, "order-1");
                    return Task.CompletedTask;
                }
            );
            await ArriveAsync(host, () => SendOnRouteAsync(caller, route, "order-2"));
            Assert.False(request.IsCompleted);

            var other = await caller.RequestInstanceAsync($"other-{Guid.NewGuid():N}", "other");
            Assert.Equal("other", other.Marker);
            Assert.DoesNotContain(
                host.State.InstanceHandlerMarkers,
                static marker => marker.StartsWith("order-", StringComparison.Ordinal)
            );

            release();
            Assert.NotEqual(first.Generation, (await request.WaitAsync(Wait)).Generation);
            Assert.True(await HandledAsync(host, "order-2"));
            Assert.Equal(
                new[] { "order-0", "order-1", "order-2" },
                host.State.InstanceHandlerMarkers.Where(static marker =>
                    marker.StartsWith("order-", StringComparison.Ordinal)
                )
            );
        }
        finally
        {
            release();
        }
    }

    // Spot messaging §7: the owner decides from its own Close whether a message came before the
    // release. While it waits for the answer to its Delete it does not know of a release, so the
    // message runs in the next incarnation, and the end of that Close leaves it open.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Messages_before_the_release_is_known_run_in_the_next_incarnation(bool remote)
    {
        await using var host = await SpotCloseHost.StartAsync();
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var spotId = $"unknown-release-{Guid.NewGuid():N}";
        var first = await caller.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(caller, spotId);
        var (reached, release) = HoldStage(host, "deleted", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await caller.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            host.State.InstanceHandlerMarkers.Clear();

            await SendOnRouteAsync(caller, route, "unknown-0");
            Assert.True(await HandledAsync(host, "unknown-0"));
            var next = await RequestOnRouteAsync(caller, route, "unknown-1");
            Assert.NotEqual(first.Generation, next.Generation);

            release();
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            Assert.Equal(
                next.Generation,
                (await caller.RequestInstanceAsync(spotId, "unknown-2")).Generation
            );
            Assert.Equal(
                new[] { "unknown-0", "unknown-1", "unknown-2" },
                host.State.InstanceHandlerMarkers
            );
        }
        finally
        {
            release();
        }
    }

    // Spot messaging §5 and §9: another owner can hold the authority before this node knows how its
    // Close ended. The route is stale then: a send is reported once, a request on the route is
    // refused, and one to the address follows the current authority.
    [Fact]
    public async Task Messages_for_a_spot_that_another_owner_holds_end_as_a_stale_route()
    {
        using var listener = StartFlowFile("moved-spot");
        await using var host = await SpotCloseHost.StartAsync();
        await using var peer = await StartPeerAsync(host);
        var spotId = $"moved-{Guid.NewGuid():N}";
        await ActivateAtAsync(host, spotId, "initial");
        var route = await ResolveRouteAsync(host, spotId);
        var (reached, release) = HoldStage(host, "deleted", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            await ActivateAtAsync(peer, spotId, "other-owner");
            host.State.InstanceHandlerMarkers.Clear();

            await SendOnRouteAsync(host, route, "stale-send");
            var diagnostic = await ObserveDropAsync(host, listener, spotId);
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.Equal("stale_target", diagnostic.Reason);
            AssertOneDroppedSend(listener, spotId);

            var refused = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                RequestOnRouteAsync(host, route, "stale-request")
            );
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, refused.FrameworkFailureCode);
            await host.RequestInstanceAsync(spotId, "address-request");
            Assert.Equal(
                new[] { "other-owner", "address-request" },
                peer.State.InstanceHandlerMarkers
            );
            Assert.Empty(host.State.InstanceHandlerMarkers);
        }
        finally
        {
            release();
        }
    }

    // An activation that this node has not finished is not another owner: the message ends with the
    // failure of its own activation, not as a stale route.
    [Fact]
    public async Task Message_before_the_release_meets_an_unfinished_activation()
    {
        using var listener = StartFlowFile("unfinished-activation");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"unfinished-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(host, spotId);
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var ready = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(ready.Payload.Span, out var payload)
        );
        var (reached, release) = HoldStage(host, "deleted", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await store.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.InstanceSpot,
                        key,
                        SpotCloseHost.InstanceType,
                        ReadOnlyMemory<byte>.Empty,
                        ready.Allocation.Descriptor,
                        ready.Allocation.DescriptorLifecycleGeneration,
                        new ZLinkLocationOwnerToken(ready.OwnerId, ready.OwnerLeaseGeneration),
                        ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                            payload with
                            {
                                State = ZLinkInstanceSpotAuthorityState.Creating,
                                ActivationRecovery = null,
                            }
                        ),
                        ready.Allocation.Capacity
                    )
                    {
                        ActivationRecovery = new("unfinished-activation", new byte[32], 1),
                    }
                )
            );

            await SendOnRouteAsync(host, route, "waiting");
            var diagnostic = await ObserveDropAsync(host, listener, spotId);
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.NotEqual("stale_target", diagnostic.Reason);
            AssertOneDroppedSend(listener, spotId);
        }
        finally
        {
            release();
        }
    }

    // A Spot that refuses messages for a Close which nobody runs has no next incarnation to wait
    // for: the message ends instead of asking the Spot again.
    [Fact]
    public async Task Message_refused_without_a_close_ends()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"no-close-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(spotId, SpotCloseHost.InstanceType, null);
        Assert.True(
            await activation!
                ._serial.PostLifecycleOperation(
                    (_, _) => activation._serial.TryBeginCloseBoundaryAsync(null)
                )!
                .WaitAsync(Wait)
        );
        Assert.False(await activation.HasPendingCreationIntentOrSealAdmissionAsync());

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ActivateAtAsync(host, spotId, "refused")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.DoesNotContain("refused", host.State.InstanceHandlerMarkers);
    }

    // Spot messaging §7: a send that arrives after the release has no result for its caller and
    // starts no incarnation. Only its loss is recorded, once, also when the Close has ended.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Send_after_the_release_is_only_reported(bool remote, bool closeEnded)
    {
        using var listener = StartFlowFile("released-send");
        await using var host = await SpotCloseHost.StartAsync();
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var spotId = $"released-send-{Guid.NewGuid():N}";
        await caller.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(caller, spotId);
        var (reached, release) = HoldStage(host, "release-known", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await caller.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            if (closeEnded)
            {
                release();
                Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            }

            await SendOnRouteAsync(caller, route, "dropped");
            var diagnostic = await ObserveDropAsync(host, listener, spotId);
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.Equal("stale_target", diagnostic.Reason);
        }
        finally
        {
            release();
        }
        Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
        AssertOneDroppedSend(listener, spotId);
        Assert.DoesNotContain("dropped", host.State.InstanceHandlerMarkers);
        Assert.Equal("Missing", await host.AuthorityAsync(spotId));
    }

    // Spot messaging §7 step 3: a host that drains, relocates or stops starts no next incarnation.
    [Theory]
    [InlineData("shutdown", "shutdown")]
    [InlineData("relocation", "stale_target")]
    [InlineData("relocated", "shutdown")]
    [InlineData("stop", "shutdown")]
    public async Task Send_that_waits_for_a_close_ends_with_the_host(string mode, string reason)
    {
        using var listener = StartFlowFile($"drain-send-{mode}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"drain-send-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(host, spotId);
        var (reached, release) = HoldStage(host, "delete-held", spotId);
        Task? stop = null;
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            await ArriveAsync(host, () => SendOnRouteAsync(host, route, "waiting"));

            if (mode == "stop")
                stop = host.StopAsync();
            else if (mode == "relocated")
                host.Runtime.DrainAdmission.ClaimRelocated();
            else
                host.Runtime.DrainAdmission.BeginDrain(
                    mode == "shutdown" ? ZLinkDrainOwner.Shutdown : ZLinkDrainOwner.Relocation
                );
            release();
            var diagnostic = await ObserveDropAsync(host, listener, spotId);
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.Equal(reason, diagnostic.Reason);
            if (stop is not null)
                await stop.WaitAsync(Wait);
        }
        finally
        {
            release();
        }
        AssertOneDroppedSend(listener, spotId);
        Assert.DoesNotContain("waiting", host.State.InstanceHandlerMarkers);
    }

    // The node can read the authority of a closing Spot and look for its Spot after the next
    // incarnation is published. The message then runs in that incarnation.
    [Fact]
    public async Task Request_that_read_the_closed_generation_runs_in_the_next_one()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"stale-read-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        host.State.HandlerMode = null;
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);

        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runtime = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        try
        {
            host.Store.AfterRead = key =>
            {
                if (!IsAuthorityOf(key, spotId) || !reached.TrySetResult())
                    return Task.CompletedTask;
                return release.Task;
            };
            var stale = ActivateAtAsync(host, spotId, "stale-read");
            await reached.Task.WaitAsync(Wait);

            var activation = await runtime.Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                null
            );
            var pending = host.RequestInstanceAsync(spotId, "pending");
            using (var deadline = new CancellationTokenSource(Wait))
                while (!activation!._serial.HasPendingAcceptedState(static _ => true))
                    await Task.Delay(10, deadline.Token);
            host.State.ReleaseOnClosing.TrySetResult();
            var next = await pending.WaitAsync(Wait);
            Assert.NotEqual(first.Generation, next.Generation);
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));

            release.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await stale.WaitAsync(Wait)).Result);
            Assert.Equal(
                next.Generation,
                (await host.RequestInstanceAsync(spotId, "after")).Generation
            );
            Assert.Single(
                host.State.InstanceHandlerMarkers,
                static marker => marker == "stale-read"
            );
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
            release.TrySetResult();
        }
    }

    // A request that chose this node as the owner of the Spot.
    private static async Task<InstanceSpotActivationTerminal> ActivateAtAsync(
        SpotCloseHost host,
        string spotId,
        string marker,
        TimeSpan? timeout = null
    )
    {
        var runtime = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var node = runtime.Node;
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                ZLinkMessageKind.Request,
                SpotCloseHost.MeshName,
                nameof(SpotCloseProbeRequest),
                timeout ?? Wait
            ),
            new SpotCloseProbeRequest(marker),
            host.Runtime.Registration.Codecs
        );
        try
        {
            return await runtime.ActivateInstanceSpotLocalAsync(
                new InstanceSpotActivationTarget(
                    SpotCloseHost.MeshName,
                    node.RoutingId,
                    node.MeshStatus().LifecycleGeneration,
                    spotId,
                    SpotCloseHost.InstanceType,
                    "0"
                ),
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration,
                node.AllocateOperationId(),
                string.Empty,
                parts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray(),
                request: true,
                checked((ulong)DateTimeOffset.UtcNow.Add(timeout ?? Wait).ToUnixTimeMilliseconds()),
                metadata: null,
                CancellationToken.None
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    // Each message is judged at its own arrival: one that came before the
    // release still runs when the activation ahead of it failed.
    [Fact]
    public async Task Failed_activation_does_not_drop_the_message_behind_it()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"behind-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(host, spotId);
        var (reached, release) = HoldStage(host, "delete-held", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            await ArriveAsync(host, () => SendOnRouteAsync(host, route, "ahead"));
            await ArriveAsync(host, () => SendOnRouteAsync(host, route, "behind"));
            var initializations = 0;
            host.State.OnInstanceInitializing = _ =>
            {
                if (Interlocked.Increment(ref initializations) == 1)
                    throw new SpotCloseProbeFailure();
            };
            release();

            Assert.True(await HandledAsync(host, "behind"));
            Assert.DoesNotContain("ahead", host.State.InstanceHandlerMarkers);
            Assert.Equal(2, initializations);
        }
        finally
        {
            release();
        }
    }

    // The deadline of a message ends only that message. One that came behind it runs, whether the
    // authority was read, reserved or about to be Ready by then, and after what the first one
    // still has to undo.
    [Theory]
    [InlineData("read")]
    [InlineData("reserve")]
    [InlineData("commit")]
    public async Task Expired_activation_does_not_drop_the_message_behind_it(string stage)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"expired-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var route = await ResolveRouteAsync(host, spotId);
        var (reached, release) = HoldStage(host, "deleted", spotId);
        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            // Only the delete of the Close is held, not the one that undoes a reservation.
            host.Store.HoldAuthorityDeleteFor = null;
            if (stage == "reserve")
            {
                host.Store.HoldAfterPut = true;
                host.Store.HoldNextPutFor = spotId;
            }
            else if (stage == "commit")
                host.State.OnInstanceInitializing = _ =>
                {
                    host.State.OnInstanceInitializing = null;
                    host.Store.HoldNextPutFor = spotId;
                };
            else
                host.Store.AfterRead = key =>
                    IsAuthorityOf(key, spotId) && read.TrySetResult()
                        ? resume.Task
                        : Task.CompletedTask;

            var ahead = ActivateAtAsync(host, spotId, "ahead", TimeSpan.FromSeconds(2));
            await (stage == "read" ? read.Task : host.Store.PutHeld.Task).WaitAsync(Wait);
            await ArriveAsync(host, () => SendOnRouteAsync(host, route, "behind"));
            var expired = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                ahead.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, expired.Kind);
            resume.TrySetResult();

            Assert.True(await HandledAsync(host, "behind"));
            Assert.DoesNotContain("ahead", host.State.InstanceHandlerMarkers);
        }
        finally
        {
            resume.TrySetResult();
            host.Store.ReleasePut.TrySetResult();
            release();
        }
    }

    // A message whose deadline ends before its turn does not wait for the activation that the one
    // ahead of it left running. The messages behind it still do, whether they were in line or came
    // after it ended.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Activation_waits_for_work_left_behind_an_expired_message(bool inLine)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"left-{Guid.NewGuid():N}";
        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterReads = 0;
        // The first read does not end with the deadline of its message.
        host.Store.AfterRead = key =>
        {
            if (!IsAuthorityOf(key, spotId))
                return Task.CompletedTask;
            if (read.TrySetResult())
                return resume.Task;
            Interlocked.Increment(ref laterReads);
            return Task.CompletedTask;
        };
        var initializations = 0;
        host.State.OnInstanceInitializing = _ => Interlocked.Increment(ref initializations);
        try
        {
            var left = ActivateAtAsync(host, spotId, "left", TimeSpan.FromSeconds(2));
            await read.Task.WaitAsync(Wait);
            var expired = ActivateAtAsync(host, spotId, "expired", TimeSpan.FromSeconds(0.5));
            await WaitForActivationsAsync(host, 2);
            if (!inLine)
                await AssertExpiredAsync(left, expired);
            // The end of this one shows that its turn came while the work still ran.
            var waiting = ActivateAtAsync(
                host,
                spotId,
                "waiting",
                TimeSpan.FromSeconds(inLine ? 3 : 1)
            );
            await WaitForActivationsAsync(host, inLine ? 3UL : 1UL);
            var behind = ActivateAtAsync(host, spotId, "behind");
            await WaitForActivationsAsync(host, inLine ? 4UL : 2UL);

            await AssertExpiredAsync(left, expired, waiting);
            Assert.Equal(0, Volatile.Read(ref laterReads));
            Assert.False(behind.IsCompleted);

            resume.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await behind.WaitAsync(Wait)).Result);
            Assert.Equal("behind", Assert.Single(host.State.InstanceHandlerMarkers));
            Assert.Equal(1, initializations);
        }
        finally
        {
            resume.TrySetResult();
        }

        static async Task AssertExpiredAsync(params Task[] messages)
        {
            foreach (var message in messages)
                Assert.Equal(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    (
                        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                            message.WaitAsync(Wait)
                        )
                    ).Kind
                );
        }
    }

    private static async Task WaitForActivationsAsync(SpotCloseHost host, ulong count)
    {
        var node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        using var deadline = new CancellationTokenSource(Wait);
        while (
            node.GetInstanceSpotMonitoringSnapshots()
                .Aggregate(0UL, static (sum, type) => sum + type.PendingMessageCount) != count
        )
            await Task.Delay(10, deadline.Token);
    }

    // Spot messaging §4.2: a message that joined an activation ends with the failure of it.
    [Fact]
    public async Task Failed_activation_ends_the_message_that_joined_it()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"joined-{Guid.NewGuid():N}";
        host.Store.HoldAfterPut = true;
        host.Store.HoldNextPutFor = spotId;
        var initializations = 0;
        host.State.OnInstanceInitializing = _ =>
        {
            Interlocked.Increment(ref initializations);
            throw new SpotCloseProbeFailure();
        };
        try
        {
            var first = ActivateAtAsync(host, spotId, "first");
            await host.Store.PutHeld.Task.WaitAsync(Wait);
            var joined = ActivateAtAsync(host, spotId, "joined");
            await WaitForActivationsAsync(host, 2);
            host.Store.ReleasePut.TrySetResult();

            await Assert.ThrowsAnyAsync<Exception>(() => first.WaitAsync(Wait));
            await Assert.ThrowsAnyAsync<Exception>(() => joined.WaitAsync(Wait));
            Assert.True(first.IsFaulted && joined.IsFaulted);
            Assert.Equal(1, initializations);
        }
        finally
        {
            host.Store.ReleasePut.TrySetResult();
        }
    }

    private static bool IsAuthorityOf(ZLinkStoreKey key, string spotId) =>
        key.Value.StartsWith("authority\0", StringComparison.Ordinal)
        && key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal);

    // Spot messaging §7: the arrival decides once whether the release is known. A release that
    // ends while the owner copies the message leaves that decision as it was.
    [Fact]
    public async Task Release_that_ends_during_the_arrival_keeps_the_message()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"arriving-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var target = (await ResolveRouteAsync(host, spotId)).Snapshot;
        var (reached, release) = HoldStage(host, "delete-held", spotId);
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);

            await Task.Run(() =>
                HandOver(
                    host,
                    target,
                    "arriving",
                    parts => new PartsReadDuring(
                        parts,
                        () =>
                        {
                            release();
                            Assert.True(host.State.ContextCloseTask!.Wait(Wait));
                        }
                    )
                )
            );

            Assert.True(await HandledAsync(host, "arriving"));
        }
        finally
        {
            release();
        }
    }

    // Spot messaging §7: a Close can end between the lookup of an incarnation and the admission to
    // it. That incarnation refuses the message as released, so the message goes to the next one.
    [Fact]
    public async Task Incarnation_that_ended_before_the_admission_refuses_as_released()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"ended-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(activation);
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));

        var refused = await AdmitRetainedIntentAsync(host, activation, authority, spotId, "ended");

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            refused.WaitAsync(Wait)
        );
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, failure.FrameworkFailureCode);
        Assert.DoesNotContain("ended", host.State.InstanceHandlerMarkers);
    }

    private sealed class PartsReadDuring(IReadOnlyList<Message> parts, Action step)
        : IReadOnlyList<Message>
    {
        private Action? _step = step;

        public Message this[int index] => parts[index];
        public int Count => parts.Count;

        public IEnumerator<Message> GetEnumerator()
        {
            Interlocked.Exchange(ref _step, null)?.Invoke();
            return parts.GetEnumerator();
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() =>
            GetEnumerator();
    }

    // A send on a Ready route that leaves the node mailbox when nobody receives for its Spot.
    private static void HandOver(
        SpotCloseHost host,
        ZLinkSpotHandleSnapshot target,
        string marker,
        Func<IReadOnlyList<Message>, IReadOnlyList<Message>>? wrap = null
    )
    {
        var node = Assert.IsType<ZLinkBackendSpotNodeWrapper>(
            host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
        );
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                ZLinkMessageKind.Command,
                SpotCloseHost.MeshName,
                nameof(SpotCloseProbeSignal)
            ),
            new SpotCloseProbeSignal(marker),
            host.Runtime.Registration.Codecs
        );
        ((ZLinkManagedMeshNode)node.NativeNode).EndUnreceivedSpotMessage(
            target.SpotId,
            new ZLinkBackendRouteReceived(
                wrap?.Invoke(parts) ?? parts,
                node.RoutingId,
                string.Empty,
                null,
                null,
                sourceNodeGeneration: node.MeshStatus().LifecycleGeneration,
                readyInstanceRoute: ZLinkServiceWireCodec.CreateInstanceReadyRoute(target, true)
            )
        );
    }

    // A message can leave the node mailbox after its Spot stopped receiving. It is not kept
    // for a Spot that nobody receives for: a request is answered and a send is reported.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Message_that_leaves_the_mailbox_after_the_spot_is_answered(bool request)
    {
        using var listener = StartFlowFile("late-mailbox");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"late-mailbox-{Guid.NewGuid():N}";
        var node = Assert.IsType<ZLinkBackendSpotNodeWrapper>(
            host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
        );
        var answered = new TaskCompletionSource<(RequestResult, uint)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var route = new ZLinkBackendRouteReceived(
            [],
            node.RoutingId,
            string.Empty,
            1,
            request ? static _ => SubmitResult.Ok : null,
            operationId: new MeshOperationId(1, 1),
            sourceNodeGeneration: 1,
            terminalReply: (result, code) =>
            {
                answered.TrySetResult((result, code));
                return SubmitResult.Ok;
            }
        );

        ((ZLinkManagedMeshNode)node.NativeNode).EndUnreceivedSpotMessage(spotId, route);

        if (request)
        {
            Assert.Equal(
                (RequestResult.NotFound, (uint)Pb.FrameworkErrorCode.SpotRouteNotFound),
                await answered.Task.WaitAsync(Wait)
            );
            return;
        }
        Assert.Equal("spot", (await ObserveDropAsync(host, listener, spotId)).Surface);
    }

    // Spot messaging §7: a Close that continues in a next incarnation releases nothing. A message
    // that found no receiving Spot runs there, also when it is handed over after that result.
    [Fact]
    public async Task Message_handed_over_after_the_successor_opened_runs_in_it()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"handed-over-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var target = (await ResolveRouteAsync(host, spotId)).Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(spotId, SpotCloseHost.InstanceType, null);
        var (reached, release) = HoldStage(host, "release-known", spotId);
        host.State.HoldOnClosing = true;
        try
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await host.State.OnClosingEntered.Task.WaitAsync(Wait);
            var pending = host.RequestInstanceAsync(spotId, "pending");
            using (var deadline = new CancellationTokenSource(Wait))
                while (!activation!._serial.HasPendingAcceptedState(static _ => true))
                    await Task.Delay(10, deadline.Token);
            host.State.ReleaseOnClosing.TrySetResult();
            await reached.WaitAsync(Wait);
            await pending.WaitAsync(Wait);

            HandOver(host, target, "handed-over");

            Assert.True(await HandledAsync(host, "handed-over"));
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
            release();
        }
    }

    private static async Task<SendDiagnosticObservation> ObserveDropAsync(
        SpotCloseHost host,
        TestHostMessageFlowListener listener,
        string spotId
    )
    {
        try
        {
            return await ObserveSendDiagnosticAsync(listener).WaitAsync(Wait);
        }
        catch (Exception error) when (error is TimeoutException or OperationCanceledException)
        {
            var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
            throw new Xunit.Sdk.XunitException(
                $"No send diagnostic. closing={catalog.FindUnreleasedClose(spotId) is not null}"
                    + $" authority={await host.AuthorityAsync(spotId)}"
                    + $" markers={string.Join(',', host.State.InstanceHandlerMarkers)}"
                    + $" records:{Environment.NewLine}"
                    + string.Join(Environment.NewLine, listener.ReadLines().TakeLast(12))
            );
        }
    }

    private TestHostMessageFlowListener StartFlowFile(string name)
    {
        var path = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"{name}-{Guid.NewGuid():N}.flow"
        );
        output.WriteLine($"Message flow file: {path}");
        return new TestHostMessageFlowListener(path);
    }

    private static void AssertOneDroppedSend(TestHostMessageFlowListener listener, string spotId)
    {
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var record = Assert.Single(
            listener.ReadLines(),
            line =>
                line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                && line.Contains(spotId, StringComparison.Ordinal)
        );
        Assert.Contains("\"action\":\"drop\"", record);
        Assert.Contains("\"message_kind\":\"send\"", record);
    }

    private static async Task<ZLinkResolvedSpotHandle> ResolveRouteAsync(
        SpotCloseHost caller,
        string spotId
    ) =>
        await caller.Runtime.ResolveSpotHandleAsync(spotId, CancellationToken.None)
        ?? throw new InvalidOperationException($"Spot '{spotId}' has no Ready route.");

    // The caller keeps the Ready route it resolved before the Close.
    private static async Task SendOnRouteAsync(
        SpotCloseHost caller,
        ZLinkResolvedSpotHandle route,
        string marker
    ) =>
        await new ZLinkRouteSpotSendCall<SpotCloseProbeSignal>(
            caller.Runtime,
            route,
            new SpotCloseProbeSignal(marker),
            instanceIntent: true
        ).Async();

    private static async Task<SpotCloseInstanceReply> RequestOnRouteAsync(
        SpotCloseHost caller,
        ZLinkResolvedSpotHandle route,
        string marker
    ) =>
        await new ZLinkRouteSpotRequestCall<SpotCloseProbeRequest>(
            caller.Runtime,
            route,
            new SpotCloseProbeRequest(marker),
            instanceIntent: true
        )
            .Timeout(Wait)
            .Async<SpotCloseInstanceReply>();

    // Ends when the owner has queued the message behind the Close of its Spot.
    private static async Task ArriveAsync(SpotCloseHost host, Func<Task> submit)
    {
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        catalog.CloseFollowed = () => arrived.TrySetResult();
        await submit();
        await arrived.Task.WaitAsync(Wait);
        catalog.CloseFollowed = null;
    }

    private async Task RunClosingStageAsync(
        SpotCloseHost host,
        SpotCloseHost caller,
        string spotId,
        string close,
        string stage,
        string work,
        string expected,
        Task reached,
        Action release
    )
    {
        if (close == "explicit")
            host.State.HandlerMode = "closeAndReturn";
        var first = await caller.RequestInstanceAsync(spotId);
        host.State.HandlerMode = null;
        await reached.WaitAsync(Wait);
        if (stage == "closed")
            await WaitForAuthorityAsync(host, spotId, "Missing");
        var authority = await host.AuthorityAsync(spotId);
        var node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var closing = await node.Catalog.TryGetInstanceActivationAsync(
            spotId,
            SpotCloseHost.InstanceType,
            first.Generation
        );
        var followed = false;
        node.Catalog.CloseFollowed = () => Volatile.Write(ref followed, true);

        var pending = SubmitAsync(caller, spotId, work, "during");
        using (var deadline = new CancellationTokenSource(Wait))
            while (!MetTheStage())
                await Task.Delay(10, deadline.Token);
        release();
        var outcome = await pending.WaitAsync(TimeSpan.FromSeconds(20));
        if (outcome == "submitted")
            outcome = await HandledAsync(host, "during") ? "handled" : "submitted, not handled";
        else if (outcome == $"generation {first.Generation}")
            outcome = "old generation";
        else if (outcome.StartsWith("generation ", StringComparison.Ordinal))
            outcome = NewGeneration;
        var line =
            $"close={close} stage={stage} caller={(caller == host ? "local" : "remote")}"
            + $" work={work} store={authority} -> {outcome}";
        output.WriteLine(line);

        Assert.True(outcome.StartsWith(expected, StringComparison.Ordinal), line);
        Assert.Equal(
            expected is NewGeneration or "handled" ? 1 : 0,
            host.State.InstanceHandlerMarkers.Count(static marker => marker == "during")
        );
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        Assert.True(host.State.InstanceCloseReasons.TryPeek(out var reason));
        Assert.Equal(
            close == "idle" ? ZLinkSpotCloseReason.IdleEvicted : ZLinkSpotCloseReason.ExplicitClose,
            reason
        );

        // The owner holds the work in the queue of the closing Spot, behind the Close or in an
        // activation, or the work has ended. A send ends for its caller before it arrives.
        bool MetTheStage() =>
            Volatile.Read(ref followed)
            || closing?._serial.HasPendingAcceptedState(static _ => true) == true
            || node.GetInstanceSpotMonitoringSnapshots()
                .Any(static type => type.PendingMessageCount != 0)
            || host.State.InstanceHandlerMarkers.Contains("during")
            || work != "send" && pending.IsCompleted;
    }

    private static (Task Reached, Action Release) HoldStage(
        SpotCloseHost host,
        string stage,
        string spotId
    )
    {
        switch (stage)
        {
            case "on-closing":
                host.State.HoldOnClosing = true;
                return (
                    host.State.OnClosingEntered.Task,
                    () => host.State.ReleaseOnClosing.TrySetResult()
                );
            case "closed":
                return (host.State.OnClosingEntered.Task, static () => { });
            case "release-known":
                var known = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var end = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
                catalog.CloseRegistrationReleasedBeforeTerminal = async () =>
                {
                    known.TrySetResult();
                    await end.Task;
                };
                return (known.Task, () => end.TrySetResult());
            default:
                host.Store.HoldAuthorityDeleteFor = spotId;
                host.Store.HoldAfterAuthorityDelete = stage == "deleted";
                return (
                    host.Store.AuthorityDeleteHeld.Task,
                    () => host.Store.ReleaseAuthorityDelete.TrySetResult()
                );
        }
    }

    private static async Task<string> SubmitAsync(
        SpotCloseHost caller,
        string spotId,
        string work,
        string marker
    )
    {
        try
        {
            switch (work)
            {
                case "send":
                    await caller.SendInstanceAsync(spotId, marker);
                    return "submitted";
                case "no-intent":
                    return await caller.RequestAsync(spotId) switch
                    {
                        ZLinkFrameworkException error => $"{error.Kind}: {error.Message}",
                        { } other => other.ToString()!,
                        null => "null",
                    };
                default:
                    var reply = await caller.RequestInstanceAsync(spotId, marker);
                    return $"generation {reply.Generation}";
            }
        }
        catch (ZLinkFrameworkException error)
        {
            return $"{error.Kind}: {error.Message}";
        }
    }

    private static async Task<bool> HandledAsync(SpotCloseHost host, string marker)
    {
        for (var attempt = 0; attempt < 100; attempt++)
        {
            if (host.State.InstanceHandlerMarkers.Contains(marker))
                return true;
            await Task.Delay(20);
        }
        return false;
    }

    private static async Task WaitForAuthorityAsync(
        SpotCloseHost host,
        string spotId,
        string expected
    )
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (await host.AuthorityAsync(spotId) != expected)
            await Task.Delay(10, deadline.Token);
    }

    // Without any hold: requests that arrive around the idle timeout run once each.
    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 20)]
    [InlineData(true, 20)]
    public async Task Requests_around_the_idle_timeout_run_once(bool remote, int closingMs)
    {
        await using var host = await SpotCloseHost.StartAsync(
            spotLimit: 1000,
            instanceSpotIdleTimeout: IdleTimeout
        );
        host.State.ClosingDuration = TimeSpan.FromMilliseconds(closingMs);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var outcomes = new ConcurrentQueue<string>();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, token) =>
            {
                var spotId = $"around-{index}-{Guid.NewGuid():N}";
                await caller.RequestInstanceAsync(spotId);
                await Task.Delay(TimeSpan.FromMilliseconds(150 + index % 26 * 10), token);
                var outcome = await SubmitAsync(caller, spotId, "request", $"during-{index}");
                outcomes.Enqueue(
                    outcome.StartsWith("generation ", StringComparison.Ordinal)
                        ? "reply"
                        : outcome.Replace(spotId, "<spot>", StringComparison.Ordinal)
                );
            }
        );
        var closes = host.State.InstanceCloseReasons.Count(static reason =>
            reason == ZLinkSpotCloseReason.IdleEvicted
        );
        var summary =
            string.Join(
                Environment.NewLine,
                outcomes
                    .GroupBy(static outcome => outcome)
                    .Select(static group => $"{group.Count()}x {group.Key}")
            ) + $"{Environment.NewLine}idle closes: {closes}";
        output.WriteLine(summary);

        Assert.True(outcomes.All(static outcome => outcome == "reply"), summary);
        Assert.NotEqual(0, closes);
        var runs = host
            .State.InstanceHandlerMarkers.Where(static marker =>
                marker.StartsWith("during-", StringComparison.Ordinal)
            )
            .ToArray();
        Assert.Equal(400, runs.Length);
        Assert.Equal(400, runs.Distinct(StringComparer.Ordinal).Count());
    }

    // Many Closes with a waiting successor publish their next generation at the same time as the
    // execution workers read the node status. Neither side stops the other.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Requests_around_concurrent_explicit_closes_run_once(bool remote)
    {
        await using var host = await SpotCloseHost.StartAsync(spotLimit: 1000);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        host.State.HandlerMode = "closeAndReturn";
        var outcomes = new ConcurrentQueue<string>();
        await Parallel
            .ForEachAsync(
                Enumerable.Range(0, 400),
                new ParallelOptions { MaxDegreeOfParallelism = 16 },
                async (index, _) =>
                {
                    var spotId = $"explicit-{index}-{Guid.NewGuid():N}";
                    for (var step = 0; step < 4; step++)
                    {
                        var outcome = await SubmitAsync(
                            caller,
                            spotId,
                            "request",
                            $"during-{index}-{step}"
                        );
                        outcomes.Enqueue(
                            outcome.StartsWith("generation ", StringComparison.Ordinal)
                                ? "reply"
                                : outcome.Replace(spotId, "<spot>", StringComparison.Ordinal)
                        );
                    }
                }
            )
            .WaitAsync(TimeSpan.FromSeconds(60));
        var summary = string.Join(
            Environment.NewLine,
            outcomes
                .GroupBy(static outcome => outcome)
                .Select(static group => $"{group.Count()}x {group.Key}")
        );
        output.WriteLine(summary);

        Assert.True(outcomes.All(static outcome => outcome == "reply"), summary);
        Assert.Equal(1600, host.State.InstanceHandlerMarkers.Count);
        Assert.Equal(
            1600,
            host.State.InstanceHandlerMarkers.Distinct(StringComparer.Ordinal).Count()
        );
    }

    // SpotIdleCloseBoundaryTests checks the decision itself. Here the inspection passes over a Spot
    // whose handler runs longer than the idle timeout, and closes it when it rests.
    [Fact]
    public async Task A_busy_instance_spot_is_not_closed()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.State.OnInstanceHandler = ct =>
        {
            started.TrySetResult();
            return finish.Task.WaitAsync(ct);
        };
        var spotId = $"busy-{Guid.NewGuid():N}";
        var running = host.RequestInstanceAsync(spotId);
        try
        {
            await started.Task.WaitAsync(Wait);
            // Another Spot becomes idle and closes: the inspection ran meanwhile.
            host.State.OnInstanceHandler = null;
            var resting = $"resting-{Guid.NewGuid():N}";
            await host.RequestInstanceAsync(resting);
            await WaitForAuthorityAsync(host, resting, "Missing");
            Assert.Single(host.State.InstanceCloseReasons);
            Assert.Equal("Ready", await host.AuthorityAsync(spotId));
        }
        finally
        {
            finish.TrySetResult();
        }
        await running;

        await WaitForAuthorityAsync(host, spotId, "Missing");
        Assert.Equal(
            new[] { ZLinkSpotCloseReason.IdleEvicted, ZLinkSpotCloseReason.IdleEvicted },
            host.State.InstanceCloseReasons.ToArray()
        );
    }

    [Fact]
    public async Task A_failed_idle_close_does_not_stop_the_others()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        var failures = new ConcurrentQueue<Exception>();
        host.Runtime.ErrorSink.UnhandledCallbackException += failures.Enqueue;
        var failing = $"idle-fails-{Guid.NewGuid():N}";
        host.Store.ThrowAuthorityDelete = true;
        host.Store.ThrowAuthorityMutationFor = failing;
        await host.RequestInstanceAsync(failing);
        using var deadline = new CancellationTokenSource(Wait);
        while (failures.IsEmpty)
            await Task.Delay(10, deadline.Token);
        Assert.Contains("Injected authority mutation failure.", Assert.Single(failures).ToString());

        var next = $"idle-next-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(next);
        await WaitForAuthorityAsync(host, next, "Missing");
        Assert.Single(failures);
    }

    [Fact]
    public async Task Host_stop_joins_an_idle_close_and_closes_the_other_spots_itself()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        host.State.HoldOnClosing = true;
        await host.RequestInstanceAsync($"idle-stop-{Guid.NewGuid():N}");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        await host.RequestInstanceAsync($"stop-{Guid.NewGuid():N}");

        var stop = host.StopAsync();
        await Task.Delay(IdleTimeout);
        Assert.False(stop.IsCompleted);
        host.State.ReleaseOnClosing.TrySetResult();
        await stop.WaitAsync(Wait);

        Assert.Equal(
            new[] { ZLinkSpotCloseReason.IdleEvicted, ZLinkSpotCloseReason.HostShutdown },
            host.State.InstanceCloseReasons.ToArray()
        );
    }
}
