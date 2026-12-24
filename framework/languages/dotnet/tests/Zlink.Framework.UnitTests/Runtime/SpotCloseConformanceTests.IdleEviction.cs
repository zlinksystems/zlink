using System.Collections.Concurrent;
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
        var (reached, release) = HoldStage(host, "deleted", spotId);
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
        var node = runtime.Node;
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                ZLinkMessageKind.Request,
                SpotCloseHost.MeshName,
                nameof(SpotCloseProbeRequest),
                Wait
            ),
            new SpotCloseProbeRequest("stale-read"),
            host.Runtime.Registration.Codecs
        );
        try
        {
            host.Store.AfterRead = key =>
            {
                if (
                    !key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    || !key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                    || !reached.TrySetResult()
                )
                    return Task.CompletedTask;
                return release.Task;
            };
            var stale = runtime
                .ActivateInstanceSpotLocalAsync(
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
                    checked((ulong)DateTimeOffset.UtcNow.Add(Wait).ToUnixTimeMilliseconds()),
                    metadata: null,
                    CancellationToken.None
                )
                .AsTask();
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
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    // Each message is judged by the authority at its own arrival: one that came before the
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
        var record = new MeshReceiveRecord(
            request ? MeshRecordKind.SpotRequest : MeshRecordKind.SpotSend,
            MeshReadyDomains.Application,
            node.RoutingId,
            string.Empty,
            1,
            default,
            new MeshOperationId(1, 1),
            request ? MeshOperationKind.SpotRequest : default,
            null,
            null,
            null,
            0,
            0,
            0,
            0,
            null,
            replyRouteId: 1,
            terminalReply: (result, code) =>
            {
                answered.TrySetResult((result, code));
                return SubmitResult.Ok;
            }
        );
        var route = new ZLinkBackendRouteReceived([], node.RoutingId, string.Empty, 1, null);

        ((ZLinkManagedMeshNode)node.NativeNode).EndUnreceivedSpotMessage(spotId, record, route);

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
                $"No send diagnostic. closing={catalog.IsClosing(spotId)}"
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

    // The owner reads the authority when a message arrives for a Spot it is closing, and a caller
    // with a resolved route reads nothing: that read is the signal of the arrival.
    private static async Task ArriveAsync(SpotCloseHost host, Func<Task> submit)
    {
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.BeforeRead = key =>
        {
            if (key.Value.StartsWith("authority\0", StringComparison.Ordinal))
                arrived.TrySetResult();
            return Task.CompletedTask;
        };
        await submit();
        await arrived.Task.WaitAsync(Wait);
        host.Store.BeforeRead = null;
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

        var pending = SubmitAsync(caller, spotId, work, "during");
        // The work meets the held stage: it ends, or it is still waiting when the Close goes on.
        await Task.WhenAny(pending, Task.Delay(TimeSpan.FromMilliseconds(500)));
        // A send ends at submission; let it reach the owner before the Close goes on.
        if (work == "send")
            await Task.Delay(TimeSpan.FromMilliseconds(500));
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

    [Fact]
    public async Task A_busy_instance_spot_is_not_closed()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        var spotId = $"busy-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);

        // A handler that runs longer than the idle timeout, then work within the idle timeout.
        host.State.OnInstanceHandler = ct => Task.Delay(IdleTimeout * 3, ct);
        Assert.Equal(
            first.Generation,
            (await host.RequestInstanceAsync(spotId, "long")).Generation
        );
        host.State.OnInstanceHandler = null;
        for (var index = 0; index < 20; index++)
        {
            Assert.Equal(
                first.Generation,
                (await host.RequestInstanceAsync(spotId, $"busy-{index}")).Generation
            );
            await Task.Delay(IdleTimeout / 10);
        }
        Assert.Empty(host.State.InstanceCloseReasons);

        await WaitForAuthorityAsync(host, spotId, "Missing");
        Assert.Equal(
            ZLinkSpotCloseReason.IdleEvicted,
            Assert.Single(host.State.InstanceCloseReasons)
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
