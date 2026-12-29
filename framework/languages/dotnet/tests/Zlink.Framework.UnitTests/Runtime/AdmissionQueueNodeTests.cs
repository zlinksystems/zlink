using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;
using static Zlink.Framework.UnitTests.AdmissionQueueMeshTests;

namespace Zlink.Framework.UnitTests;

public sealed class AdmissionQueueNodeTests
{
    [Fact]
    public async Task NodesSubmitEnqueuesInOrderWithIndependentCapacity()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var spot = new ScriptedSpotClient(42, "granted");
        using var first = CreateNodeHost(spot);
        using var second = CreateNodeHost(spot);
        await first.StartAsync(token);
        try
        {
            await second.StartAsync(token);
            try
            {
                var left = await QueueAsync(first, token);
                var right = await QueueAsync(second, token);
                var leftRequests = Submit(left, "left", token);
                await left.ReportAsync(default, token).AsTask().WaitAsync(token);
                var rightRequests = Submit(right, "right", token);
                await right.ReportAsync(default, token).AsTask().WaitAsync(token);
                Assert.Equal(32, spot.Enqueues.Reader.Count);

                var active = new List<PendingReply>();
                for (var i = 0; i < 16; i++)
                    active.Add(await NextAsync(left, $"left-{i}"));
                for (var i = 0; i < 16; i++)
                    active.Add(await NextAsync(right, $"right-{i}"));

                var permit = await left.AdmitAsync("login", RoutingId.From("permit"), 42, token)
                    .AsTask()
                    .WaitAsync(token);
                Assert.True(permit.Granted);
                Assert.Equal(1, spot.AdmitRequests);
                Assert.Equal(2, spot.Reports.Reader.Count);
                Assert.Equal(0, spot.Enqueues.Reader.Count);

                for (var i = 16; i < leftRequests.Length; i++)
                {
                    active[0].Reply.SetResult();
                    await leftRequests[i - 16].WaitAsync(token);
                    active.RemoveAt(0);
                    active.Add(await NextAsync(left, $"left-{i}"));
                    Assert.Equal(0, spot.Enqueues.Reader.Count);
                }
                foreach (var request in active)
                    request.Reply.SetResult();
                for (var i = 16; i < rightRequests.Length; i++)
                {
                    var next = await NextAsync(right, $"right-{i}");
                    next.Reply.SetResult();
                    await rightRequests[i].WaitAsync(token);
                }
                await Task.WhenAll(leftRequests.Concat(rightRequests)).WaitAsync(token);
                Assert.Equal(0, spot.Enqueues.Reader.Count);
            }
            finally
            {
                await second.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await first.StopAsync(CancellationToken.None);
        }

        async Task<PendingReply> NextAsync(ZLinkAdmissionQueueNode node, string id)
        {
            var next = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(node.Connection("login", RoutingId.From(id)), next.Connection);
            return next;
        }
    }

    [Fact]
    public async Task WaitingEnqueuesObserveCancellationAndSessionEnd()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            var requests = Submit(node, "session", token);
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
            using var sessionEnded = CancellationTokenSource.CreateLinkedTokenSource(token);
            var canceled = node.EnqueueAsync("login", RoutingId.From("cancel"), cancel.Token)
                .AsTask();
            var ended = node.EnqueueAsync("login", RoutingId.From("end"), sessionEnded.Token)
                .AsTask();
            var repeat = node.EnqueueAsync("login", RoutingId.From("session-0"), token).AsTask();
            sessionEnded.Cancel();
            await node.EndedAsync("login", RoutingId.From("end"), sessionEnded.Token);
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                canceled.WaitAsync(token)
            );
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ended.WaitAsync(token));
            Assert.False(token.IsCancellationRequested);
            Assert.Equal(16, spot.Enqueues.Reader.Count);

            var initial = await spot.Enqueues.Reader.ReadAsync(token);
            initial.Reply.SetResult();
            var delivery = await requests[0].WaitAsync(token);
            for (var i = 1; i < requests.Length; i++)
            {
                var next = await spot.Enqueues.Reader.ReadAsync(token);
                Assert.Equal(
                    node.Connection("login", RoutingId.From($"session-{i}")),
                    next.Connection
                );
                if (i == 1)
                {
                    next.Reply.SetException(new TimeoutException());
                    await Assert.ThrowsAsync<TimeoutException>(() => requests[i].WaitAsync(token));
                    continue;
                }
                next.Reply.SetResult();
                await requests[i].WaitAsync(token);
            }
            Assert.Equal(delivery, await repeat.WaitAsync(token));
            Assert.Equal(0, spot.Enqueues.Reader.Count);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EndOfPreviousSessionDoesNotCancelReconnectedSessionWaiter()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            using var oldSession = CancellationTokenSource.CreateLinkedTokenSource(token);
            using var newSession = CancellationTokenSource.CreateLinkedTokenSource(token);
            var routingId = RoutingId.From("reconnected");

            var oldWaiter = node.EnqueueAsync("login", routingId, token, oldSession.Token).AsTask();
            var newWaiter = node.EnqueueAsync("login", routingId, token, newSession.Token).AsTask();
            await node.EndedAsync("login", routingId, oldSession.Token);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                oldWaiter.WaitAsync(token)
            );
            Assert.False(newWaiter.IsCompleted);
            newSession.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                newWaiter.WaitAsync(token)
            );
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task FailedEnqueueImmediatelyRestoresAllSubmissionSlots()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            var requests = Enumerable
                .Range(0, 32)
                .Select(i =>
                    node.EnqueueAsync("login", RoutingId.From($"failure-{i}"), token).AsTask()
                )
                .ToArray();
            var active = new List<PendingReply>();
            for (var i = 0; i < 16; i++)
                active.Add(await spot.Enqueues.Reader.ReadAsync(token));

            active[0].Reply.SetException(new InvalidOperationException("request failed"));
            await Assert.ThrowsAsync<InvalidOperationException>(() => requests[0].WaitAsync(token));
            var replacement = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(
                node.Connection("login", RoutingId.From("failure-16")),
                replacement.Connection
            );
            active.RemoveAt(0);
            active.Add(replacement);
            Assert.Equal(0, spot.Enqueues.Reader.Count);

            for (var i = 1; i < 16; i++)
            {
                active[0].Reply.SetResult();
                await requests[i].WaitAsync(token);
                active.RemoveAt(0);
                var next = await spot.Enqueues.Reader.ReadAsync(token);
                Assert.Equal(
                    node.Connection("login", RoutingId.From($"failure-{16 + i}")),
                    next.Connection
                );
                active.Add(next);
            }

            foreach (var pending in active)
                pending.Reply.SetResult();
            await Task.WhenAll(requests.Skip(1)).WaitAsync(token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EnqueueWithPreCanceledSessionStopDoesNotReachSpot()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            using var sessionStop = new CancellationTokenSource();
            sessionStop.Cancel();

            var enqueue = node.EnqueueAsync(
                    "login",
                    RoutingId.From("stopped"),
                    token,
                    sessionStop.Token
                )
                .AsTask();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => enqueue.WaitAsync(token));
            Assert.False(token.IsCancellationRequested);
            Assert.True(enqueue.IsCanceled);
            Assert.Equal(0, spot.Enqueues.Reader.Count);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task QueuedSessionsKeepTheirOrderAndUseTheLatestRemainingTimeout()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var clock = new ControllableTimeProvider();
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot, clock);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            var active = Enumerable.Range(0, 16).Select(i => Join($"active-{i}")).ToArray();
            var first = Join("first");
            var second = Join("second");
            await node.ReportAsync(default, token);
            var slot = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(TimeSpan.FromSeconds(30), slot.Timeout);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(5));
            var repeat = Join("first");
            await node.ReportAsync(default, token);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(7));
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
            var withdrawn = node.EnqueueAsync("login", RoutingId.From("first"), cancel.Token)
                .AsTask();
            await node.ReportAsync(default, token);
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                withdrawn.WaitAsync(token)
            );
            Assert.False(token.IsCancellationRequested);
            slot.Reply.SetResult();
            await active[0].WaitAsync(token);
            for (var i = 1; i < 16; i++)
                await spot.Enqueues.Reader.ReadAsync(token);
            var shared = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(node.Connection("login", RoutingId.From("first")), shared.Connection);
            Assert.Equal(TimeSpan.FromSeconds(23), shared.Timeout);
            shared.Reply.SetResult();
            Assert.Same(await first.WaitAsync(token), await repeat.WaitAsync(token));
            var next = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(TimeSpan.FromSeconds(18), next.Timeout);
            next.Reply.SetResult();
            await second.WaitAsync(token);
            var again = Join("first");
            var fresh = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(shared.Connection, fresh.Connection);
            fresh.Reply.SetResult();
            await again.WaitAsync(token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);

            Task<AdmissionDelivery> Join(string id) =>
                node.EnqueueAsync("login", RoutingId.From(id), token).AsTask();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LaterCallerKeepsItsDeadlineAcrossSpotRequests()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var clock = new ControllableTimeProvider();
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot, clock);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            var id = RoutingId.From("shared");
            var first = node.EnqueueAsync("login", id, token).AsTask();
            var original = await spot.Enqueues.Reader.ReadAsync(token);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(25));
            var later = node.EnqueueAsync("login", id, token).AsTask();
            await node.ReportAsync(default, token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(5));
            original.Reply.SetException(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "Spot request timed out."
                )
            );
            await AssertExpiredAsync(first, token);
            var next = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(original.Connection, next.Connection);
            Assert.Equal(TimeSpan.FromSeconds(25), next.Timeout);
            next.Reply.SetResult();
            await later.WaitAsync(token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TimedOutSharedEnqueueRetainsItsQueuePositionWhenRetried()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var clock = new ControllableTimeProvider();
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot, clock);
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            await node.ReportAsync(default, token);
            var baselineTimers = clock.ActiveTimerCount;
            var first = Join(15);
            var original = await spot.Enqueues.Reader.ReadAsync(token);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(25));
            var survivor = Join(15);
            var active = Enumerable.Range(0, 15).Select(Join).ToArray();
            var activeRequests = new List<PendingReply>();
            for (var i = 0; i < active.Length; i++)
                activeRequests.Add(await spot.Enqueues.Reader.ReadAsync(token));
            var waiting = Join(16);
            await node.ReportAsync(default, token);
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(5));

            original.Reply.SetException(new TimeoutException());
            await AssertExpiredAsync(first, token);
            var retry = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(original.Connection, retry.Connection);
            retry.Reply.SetResult();
            await survivor.WaitAsync(token);

            var next = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(node.Connection("login", RoutingId.From("id-16")), next.Connection);
            next.Reply.SetResult();
            await waiting.WaitAsync(token);

            foreach (var request in activeRequests)
                request.Reply.SetResult();
            await Task.WhenAll(active.Concat(new[] { survivor, waiting })).WaitAsync(token);
            await node.ReportAsync(default, token);
            if (clock.ActiveTimerCount != baselineTimers)
            {
                var timersReturnedToBaseline = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                void OnTimerDisposed()
                {
                    if (clock.ActiveTimerCount == baselineTimers)
                        timersReturnedToBaseline.TrySetResult();
                }

                clock.TimerDisposed += OnTimerDisposed;
                try
                {
                    OnTimerDisposed();
                    await timersReturnedToBaseline.Task.WaitAsync(token);
                }
                finally
                {
                    clock.TimerDisposed -= OnTimerDisposed;
                }
            }
            Assert.Equal(baselineTimers, clock.ActiveTimerCount);
            await host.StopAsync(CancellationToken.None);
            Assert.Equal(0, clock.ActiveTimerCount);

            Task<AdmissionDelivery> Join(int i) =>
                node.EnqueueAsync("login", RoutingId.From($"id-{i}"), token).AsTask();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CallersExpireIndependentlyWhileSessionsRetainTheirPlace()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var clock = new ControllableTimeProvider();
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot, clock);
        var sessionStops = new Dictionary<int, CancellationTokenSource>();
        await host.StartAsync(token);
        try
        {
            var node = await QueueAsync(host, token);
            var budget = TimeSpan.FromSeconds(30);
            var created = clock.WaitForNextTimerAsync(budget);
            var extra = clock.WaitForNextTimerAsync(budget, occurrences: 2);
            var initial = Enumerable.Range(0, 1000).Select(Join).ToArray();
            await node.ReportAsync(default, token);
            await created.WaitAsync(token);
            Assert.False(extra.IsCompleted);
            var active = new List<PendingReply>();
            for (var i = 0; i < 16; i++)
                active.Add(await spot.Enqueues.Reader.ReadAsync(token));

            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(10));
            var survivors = Enumerable.Range(0, 16).Select(Join).ToArray();
            var shared = Join(16);
            var ended = Join(500);
            await node.EndedAsync("login", RoutingId.From("id-500"), SessionStop(500));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ended.WaitAsync(token));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                initial[500].WaitAsync(token)
            );
            var remaining = TimeSpan.FromSeconds(20);
            await clock.AdvanceMonotonicAndFireTimerAsync(remaining, remaining).WaitAsync(token);
            var expired = initial.Where((_, i) => i != 500);
            var checks = expired.Select(task => AssertExpiredAsync(task, token));
            await Task.WhenAll(checks).WaitAsync(token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);
            active[0].Reply.SetResult();
            await survivors[0].WaitAsync(token);
            var next = await spot.Enqueues.Reader.ReadAsync(token);
            Assert.Equal(node.Connection("login", RoutingId.From("id-16")), next.Connection);
            Assert.Equal(TimeSpan.FromSeconds(10), next.Timeout);
            next.Reply.SetResult();
            await shared.WaitAsync(token);
            for (var i = 1; i < 16; i++)
            {
                await node.EndedAsync("login", RoutingId.From($"id-{i}"), SessionStop(i));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    survivors[i].WaitAsync(token)
                );
                Assert.True(active[i].Token.IsCancellationRequested);
            }
            Assert.False(extra.IsCompleted);
            var fresh = Join(0);
            await extra.WaitAsync(token);
            var request = await spot.Enqueues.Reader.ReadAsync(token);
            request.Reply.SetResult();
            await fresh.WaitAsync(token);
            Assert.Equal(0, spot.Enqueues.Reader.Count);

            Task<AdmissionDelivery> Join(int i) =>
                node.EnqueueAsync("login", RoutingId.From($"id-{i}"), token, SessionStop(i))
                    .AsTask();
        }
        finally
        {
            foreach (var sessionStop in sessionStops.Values)
                sessionStop.Dispose();
            await host.StopAsync(CancellationToken.None);
        }

        CancellationToken SessionStop(int i)
        {
            if (!sessionStops.TryGetValue(i, out var stop))
                sessionStops.Add(i, stop = CancellationTokenSource.CreateLinkedTokenSource(token));
            return stop.Token;
        }
    }

    private static async Task AssertExpiredAsync(
        Task<AdmissionDelivery> task,
        CancellationToken token
    )
    {
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => task.WaitAsync(token));
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
    }

    [Fact]
    public async Task HostStopCancelsWaitingEnqueues()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        var clock = new ControllableTimeProvider();
        var spot = new ScriptedSpotClient(42, null);
        using var host = CreateNodeHost(spot, clock);
        await host.StartAsync(token);
        var node = await QueueAsync(host, token);
        var requests = Submit(node, "session", CancellationToken.None);
        await node.ReportAsync(default, token);
        await host.StopAsync(token);
        foreach (var request in requests)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request.WaitAsync(token));
        Assert.False(token.IsCancellationRequested);
        Assert.Equal(16, spot.Enqueues.Reader.Count);
        Assert.Equal(0, clock.ActiveTimerCount);
    }

    private static IHost CreateNodeHost(ScriptedSpotClient spot, TimeProvider? clock = null) =>
        CreateHost(
            new ZLinkInMemoryProviderLocationStore(),
            new InMemoryRelocationStore(),
            new HandlerProbe(),
            isServer: false,
            spotClient: spot,
            timeProvider: clock ?? new ControllableTimeProvider()
        );

    private static async Task<ZLinkAdmissionQueueNode> QueueAsync(
        IHost host,
        CancellationToken token
    )
    {
        var state = await host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetStartedStateForRoutingAsync(token);
        return AdmissionQueue(state.StreamNodes.Values.Single());
    }

    private static Task<AdmissionDelivery>[] Submit(
        ZLinkAdmissionQueueNode node,
        string prefix,
        CancellationToken token
    ) =>
        Enumerable
            .Range(0, 24)
            .Select(i =>
                node.EnqueueAsync("login", RoutingId.From($"{prefix}-{i}"), token).AsTask()
            )
            .ToArray();

    private sealed record PendingReply(
        AdmissionConnection Connection,
        TimeSpan Timeout,
        CancellationToken Token
    )
    {
        internal TaskCompletionSource Reply { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    [Fact]
    public async Task UsedReturnsWhileNodeStateLaneIsBusy()
    {
        using var host = CreateHost(
            new ZLinkInMemoryProviderLocationStore(),
            new InMemoryRelocationStore(),
            new HandlerProbe(),
            isServer: false,
            spotClient: new ScriptedSpotClient(42, null)
        );
        await host.StartAsync();
        try
        {
            var state = await host
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetStartedStateForRoutingAsync(CancellationToken.None);
            var queue = AdmissionQueue(state.StreamNodes.Values.Single());
            var lane = StateLane(queue);
            var release = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var hold = lane.RunAsync(() => new ValueTask(release.Task));
            var submission = Task.Run(() =>
                queue.UsedAsync("login", RoutingId.From("used-session"))
            );
            try
            {
                var completion = await submission.WaitAsync(TimeSpan.FromSeconds(3));
                Assert.False(completion.IsCompleted);
            }
            finally
            {
                release.SetResult();
                await hold;
                var completion = await submission;
                await completion;
            }
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_admissionQueue")]
    private static extern ref ZLinkAdmissionQueueNode AdmissionQueue(ZLinkStreamNodeRuntime stream);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    private static extern ref ZLinkStateLane StateLane(ZLinkAdmissionQueueNode queue);

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task NodeScenario(string name, string json)
    {
        using var document = JsonDocument.Parse(json);
        var scenario = document.RootElement;
        var given = scenario.GetProperty("given");
        var steps = scenario.GetProperty("steps").EnumerateArray().ToArray();
        var expected = steps[0].GetProperty("expect");
        var epochValue = given.GetProperty("reportedEpoch");
        var epoch =
            epochValue.ValueKind == JsonValueKind.Null ? (ulong?)null : epochValue.GetUInt64();
        var globalLimit =
            given.TryGetProperty("globalLimit", out var global)
            && global.ValueKind != JsonValueKind.Null
                ? global.GetInt32()
                : (int?)null;
        var permit = given.TryGetProperty("spotPermit", out var permitValue)
            ? permitValue.GetString()
            : null;
        var probe = new HandlerProbe
        {
            FailHandler = name == "global-limit-admit-permit-before-handler",
        };
        var spot = new ScriptedSpotClient(epoch, permit);
        // This clock keeps the report timer still. The scenario asks for each report itself.
        var time = new ControllableTimeProvider();
        using var host = CreateHost(
            new ZLinkInMemoryProviderLocationStore(),
            new InMemoryRelocationStore(),
            probe,
            isServer: false,
            globalLimit,
            spot,
            time
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var token = deadline.Token;
        ZLinkAdmissionQueueNode queue = null!;
        await host.StartAsync(token);
        try
        {
            using var peer = await Peer.ConnectAsync(host, token);
            var rid = await probe.Connected.Task.WaitAsync(token);
            var state = await host
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetStartedStateForRoutingAsync(token);
            queue = AdmissionQueue(state.StreamNodes.Values.Single());
            var report = await NextReportAsync();
            if (epoch is not null)
                report = await NextReportAsync();
            var streamNode = Assert.IsType<ZLinkStreamNodeRuntime>(
                state.StreamNodes.Values.Single()
            );
            var sessionId = (await streamNode.TryGetSessionAsync(rid))!.AdmissionSessionId;
            var ticket = MakeTicket(
                given.GetProperty("ticketState").GetString()!,
                report,
                rid,
                sessionId,
                epoch ?? 42,
                time.GetUtcNow()
            );
            var metadata = ticket is null
                ? ZlinkStreamMetadata.Empty
                : ZlinkStreamMetadata.Empty.With("$zlink.admission.ticket", ticket);

            Assert.Equal(0, Volatile.Read(ref probe.Entered));
            await peer.SendRequestAsync("Login", metadata, token);
            probe.ReleaseFirst.TrySetResult();
            var (reply, payload) = await peer.ReadAsync(token);
            using (payload)
            {
                if (expected.TryGetProperty("errorCode", out var code))
                {
                    Assert.Equal(ZlinkStreamMessageKind.Error, reply.Kind);
                    Assert.Equal(
                        code.GetString(),
                        payload.RootElement.GetProperty("code").GetString()
                    );
                    if (expected.TryGetProperty("metadata", out var expectedMetadata))
                        foreach (var property in expectedMetadata.EnumerateObject())
                            Assert.Equal(
                                property.Value.GetString(),
                                reply.Metadata.Get(property.Name)
                            );
                    Assert.Equal(0, Volatile.Read(ref probe.Entered));
                }
                else
                {
                    Assert.Equal(
                        probe.FailHandler
                            ? ZlinkStreamMessageKind.Error
                            : ZlinkStreamMessageKind.Response,
                        reply.Kind
                    );
                    Assert.Equal(1, Volatile.Read(ref probe.Entered));
                }
            }

            if (expected.TryGetProperty("stageOneInFlightDelta", out var delta))
            {
                var nextReport = await NextReportAsync();
                Assert.Equal(delta.GetInt32(), nextReport.InFlight);
            }
            if (expected.TryGetProperty("admitPermitRequests", out var requests))
                Assert.Equal(requests.GetInt32(), Volatile.Read(ref spot.AdmitRequests));
            if (expected.TryGetProperty("admitPermitRequestSeq", out var requestSeq))
                Assert.Equal(requestSeq.GetUInt64(), spot.LastRequestSeq);
            if (expected.TryGetProperty("releasePermitSends", out var releases))
                Assert.Equal(releases.GetInt32(), Volatile.Read(ref spot.Releases));
            if (steps.Length > 1)
            {
                var completion = steps[1].GetProperty("expect");
                if (completion.TryGetProperty("releasePermitSends", out releases))
                {
                    await spot.Released.Task.WaitAsync(token);
                    Assert.Equal(releases.GetInt32(), Volatile.Read(ref spot.Releases));
                }
                else
                {
                    var prefix = completion.GetProperty("resolvedRequestSeq").GetUInt64();
                    do
                    {
                        report = await NextReportAsync();
                    } while (report.ResolvedRequestSeq < prefix);
                    Assert.Equal(prefix, report.ResolvedRequestSeq);
                    Assert.Empty(report.HeldPermits);
                }
            }
        }
        finally
        {
            probe.ReleaseFirst.TrySetResult();
            await host.StopAsync(CancellationToken.None);
        }

        async Task<AdmissionReport> NextReportAsync()
        {
            await queue.ReportAsync(default, token);
            return await spot.Reports.Reader.ReadAsync(token);
        }
    }

    public static IEnumerable<object[]> Scenarios() =>
        AdmissionQueueFixture.Read(AdmissionQueueFixture.Queue, "nodeScenarios");

    private static string? MakeTicket(
        string status,
        AdmissionReport report,
        RoutingId session,
        string sessionId,
        ulong epoch,
        DateTimeOffset utcNow
    )
    {
        if (status == "missing")
            return null;
        var now = utcNow.ToUnixTimeMilliseconds();
        var key =
            status == "bad-signature"
                ? ZLinkAdmissionTicket.Encode(new byte[32])
                : AdmissionQueueFixture.Key;
        return new ZLinkAdmissionTicket(key, null).Sign(
            new AdmissionConnection(
                report.NodeRid,
                report.NodeLifecycleGeneration,
                "login",
                ZLinkAdmissionTicket.Encode(session.ToBytes()),
                sessionId
            ),
            status == "wrong-epoch" ? epoch + 1 : epoch,
            now + (status == "expired" ? -10000 : 30000)
        );
    }

    private sealed class ScriptedSpotClient(ulong? epoch, string? permit) : IZLinkSpotClient
    {
        internal readonly Channel<PendingReply> Enqueues = Channel.CreateUnbounded<PendingReply>();
        internal readonly Channel<AdmissionReport> Reports =
            Channel.CreateUnbounded<AdmissionReport>();
        internal readonly TaskCompletionSource Released = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal int AdmitRequests;
        internal int Releases;
        internal ulong LastRequestSeq;

        public IZLinkSpotRequestCall RequestToSpot<TRequest>(string spotId, TRequest request)
        {
            Assert.Equal("$zlink.admission-queue/admission", spotId);
            return new RequestCall(this, request!);
        }

        public IZLinkSpotSendCall SendToSpot<TMessage>(string spotId, TMessage message)
        {
            Assert.Equal("$zlink.admission-queue/admission", spotId);
            return new SendCall(this, Assert.IsType<AdmissionPermitRelease>(message));
        }

        private sealed class RequestCall(ScriptedSpotClient spot, object request)
            : IZLinkSpotRequestCall
        {
            public IZLinkSpotRequestCall InstanceSpot() => throw new InvalidOperationException();

            public IZLinkSpotRequestCall InstanceSpot(string type)
            {
                Assert.Equal("$zlink.AdmissionQueue", type);
                return this;
            }

            public IZLinkSpotRequestCall InMesh(string mesh)
            {
                Assert.Equal("admission", mesh);
                return this;
            }

            private TimeSpan _timeout;

            public IZLinkSpotRequestCall Timeout(TimeSpan timeout)
            {
                _timeout = timeout;
                return this;
            }

            public IZLinkSpotRequestCall Metadata(string key, string value) =>
                throw new InvalidOperationException();

            public IZLinkSpotRequestCall Metadata(ZLinkMessageMetadata metadata) =>
                throw new InvalidOperationException();

            public ZLinkRequest<TReply> Async<TReply>(
                CancellationToken cancellationToken = default
            ) => new(ValueTask.CompletedTask, ReplyAsync<TReply>(cancellationToken));

            public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default) =>
                throw new InvalidOperationException();

            private async ValueTask<TReply> ReplyAsync<TReply>(CancellationToken cancellationToken)
            {
                if (request is AdmissionEnqueue enqueue)
                {
                    var connection = enqueue.Connection;
                    var pending = new PendingReply(connection, _timeout, cancellationToken);
                    Assert.True(spot.Enqueues.Writer.TryWrite(pending));
                    await pending.Reply.Task.WaitAsync(cancellationToken);
                    var delivery = new AdmissionDelivery(
                        connection.StreamName,
                        connection.SessionRid,
                        "position",
                        1,
                        0,
                        SessionId: connection.SessionId
                    );
                    return (TReply)(object)new AdmissionEnqueued(spot.Epoch!.Value, delivery);
                }
                if (request is AdmissionReport report)
                {
                    Assert.True(spot.Reports.Writer.TryWrite(report));
                    return spot.Epoch is { } epoch
                        ? (TReply)(object)new AdmissionReported(epoch, [])
                        : throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Queue Spot unavailable."
                        );
                }
                var admit = Assert.IsType<AdmissionPermitRequest>(request);
                spot.LastRequestSeq = admit.RequestSeq;
                Interlocked.Increment(ref spot.AdmitRequests);
                if (spot.Permit == "noResponseWithinSpotRequestTimeout")
                {
                    await Task.Yield();
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DeadlineExceeded,
                        "Spot request timed out."
                    );
                }
                return (TReply)
                    (object)(
                        spot.Permit == "granted"
                            ? new AdmissionPermitResult(true, 31)
                            : new AdmissionPermitResult(false)
                    );
            }
        }

        private ulong? Epoch => epoch;
        private string? Permit => permit;

        private sealed class SendCall(ScriptedSpotClient spot, AdmissionPermitRelease release)
            : IZLinkSpotSendCall
        {
            public IZLinkSpotSendCall InstanceSpot() => throw new InvalidOperationException();

            public IZLinkSpotSendCall InstanceSpot(string type)
            {
                Assert.Equal("$zlink.AdmissionQueue", type);
                return this;
            }

            public IZLinkSpotSendCall InMesh(string mesh)
            {
                Assert.Equal("admission", mesh);
                return this;
            }

            public IZLinkSpotSendCall Metadata(string key, string value) =>
                throw new InvalidOperationException();

            public IZLinkSpotSendCall Metadata(ZLinkMessageMetadata metadata) =>
                throw new InvalidOperationException();

            public ValueTask Async()
            {
                Assert.Equal(31UL, release.PermitId);
                Interlocked.Increment(ref spot.Releases);
                spot.Released.TrySetResult();
                return ValueTask.CompletedTask;
            }
        }
    }
}
