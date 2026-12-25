using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class ClientServerReplyWaitTests
{
    private const string ChannelNameText = "work";
    private const int ReplyCount = 16;
    private const int ReplyBytes = 1400 * 1024;
    private static readonly ZLinkChannelName ChannelKey = ZLinkChannelName.FromBoundary(
        ChannelNameText,
        nameof(ChannelNameText)
    );
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(60);

    // The requests of the Client that does not read; the Framework numbers its own.
    private const string AskCorrelation = "ask-";

    [Fact]
    public async Task Large_replies_requested_together_by_a_Client_of_the_same_process_all_arrive()
    {
        var probe = new AskProbe(ReplyCount) { ReleasesWhenAllEntered = true };
        await using var server = CreateServer(probe, new ClientServerReplyRecordLog());
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        await using var client = CreateClient(
            state.ClientServerServerBundles[ChannelKey].ClientServerServer!.AdvertisedEndpoint
        );
        await client.GetRequiredService<ZLinkFrameworkRuntime>().StartAsync(CancellationToken.None);

        var replies = await Task.WhenAll(
                Enumerable.Range(0, ReplyCount).Select(id => AskAsync(client, id))
            )
            .WaitAsync(Guard);

        Assert.Equal(
            Enumerable.Range(0, ReplyCount).Select(static id => (id, ReplyBytes)),
            replies.Select(static reply => (reply.Id, reply.Body?.Length ?? 0))
        );
    }

    [Fact]
    public async Task A_Client_that_does_not_read_gets_its_replies_in_order_after_another_Client_was_answered()
    {
        // Another Client was answered while these replies had no room.
        await using var waiting = await WaitingReplies.StartAsync();

        waiting.Reader.Resume();
        await waiting.Reader.Done.WaitAsync(Guard);

        Assert.Equal(waiting.Probe.Order.Select(static id => $"{id}"), waiting.Reader.Replies);
    }

    [Fact]
    public async Task Shutdown_sends_the_waiting_replies_and_does_not_wait_for_its_deadline()
    {
        await using var waiting = await WaitingReplies.StartAsync();
        using var executor = CreateExecutor(waiting.Runtime);
        var started = Stopwatch.GetTimestamp();

        var shutdown = executor
            .ExecuteAsync(ZLinkFrameworkLifecycleIntent.Shutdown, Guard, CancellationToken.None)
            .AsTask();
        waiting.Reader.Resume();
        await waiting.Reader.Done.WaitAsync(Guard);
        var forced = await shutdown.WaitAsync(Guard);

        Assert.Null(forced);
        // Far from the time the shutdown had.
        Assert.True(Stopwatch.GetElapsedTime(started) < Guard / 2);
        Assert.Equal(waiting.Probe.Order.Select(static id => $"{id}"), waiting.Reader.Replies);
        Assert.Empty(waiting.Log.Errors);
        Assert.Equal(waiting.Probe.Order.Order(), waiting.Sent.Order());
    }

    [Fact]
    public async Task Shutdown_drops_the_replies_that_still_wait_at_its_deadline_and_records_each_one()
    {
        await using var waiting = await WaitingReplies.StartAsync();
        var acceptedWorkEnded = false;
        using var executor = CreateExecutor(waiting.Runtime, () => acceptedWorkEnded = true);
        var waited = waiting.Waiting;

        var forced = await executor
            .ExecuteAsync(
                ZLinkFrameworkLifecycleIntent.Shutdown,
                TimeSpan.FromMilliseconds(300),
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Guard);
        // Replies still waited, so the shutdown did not finish in its time. Same steps as the
        // drain coordinator: it is forced.
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, forced);
        Assert.False(acceptedWorkEnded);
        await executor
            .ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, CancellationToken.None)
            .AsTask()
            .WaitAsync(Guard);

        waiting.AssertDropped("shutdown/drop:", waited);
    }

    [Fact]
    public async Task Shutdown_ends_the_receive_loop()
    {
        await using var waiting = await WaitingReplies.StartAsync();
        var waited = waiting.Waiting;
        var empty = waiting.ReplyGate.Replies!.WhenEmpty();
        Assert.False(empty.IsCompleted);

        var clock = TimeProvider.System;
        var left = TimeSpan.FromMilliseconds(300);
        await waiting
            .Runtime.StopAsync(
                clock.GetUtcNow() + left,
                clock.GetElapsedTime(0, clock.GetTimestamp()) + left,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Guard);

        // No reply uses the router once the loop that owns it has returned, and what waited for
        // the replies is released.
        Assert.False(waiting.ReplyGate.TryInvoke(static () => { }));
        Assert.True(empty.IsCompleted);
        waiting.AssertDropped("shutdown/drop:", waited);
    }

    [Fact]
    public async Task A_stop_without_a_drain_sends_the_waiting_replies_before_its_receive_loop_ends()
    {
        await using var waiting = await WaitingReplies.StartAsync();
        var waited = waiting.Waiting;
        var clock = TimeProvider.System;
        var started = clock.GetTimestamp();

        var stop = waiting
            .Runtime.StopAsync(
                clock.GetUtcNow() + Guard,
                clock.GetElapsedTime(0, started) + Guard,
                CancellationToken.None
            )
            .AsTask();
        // The loop has left its handlers behind and turns only for the waiting replies.
        await WaitUntilAsync(() => !waiting.ReplyGate.TryInvoke(static () => { }));
        Assert.Equal(waited, waiting.Waiting);
        waiting.Reader.Resume();
        await waiting.Reader.Done.WaitAsync(Guard);
        await stop.WaitAsync(Guard);

        // Far from the time the stop had.
        Assert.True(clock.GetElapsedTime(started) < Guard / 2);
        Assert.Equal(waiting.Probe.Order.Select(static id => $"{id}"), waiting.Reader.Replies);
        Assert.Empty(waiting.Log.Errors);
        Assert.Equal(waiting.Probe.Order.Order(), waiting.Sent.Order());
    }

    [Fact]
    public async Task Shutdown_ends_the_host()
    {
        var probe = new AskProbe(ReplyCount);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
            options
                .AddClientServerChannel(ChannelNameText)
                .Server()
                .Listen(0)
                .AddRequestHandler<AskHandler, Ask, Answer>()
        );
        var host = builder.Build();
        await using var release = new HostRelease(host);
        await host.StartAsync().WaitAsync(Guard);
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        await using var reader = await PausedReader.StartAsync(
            state.ClientServerServerBundles[ChannelKey].ClientServerServer!.AdvertisedEndpoint,
            ReplyCount,
            null
        );
        await probe.AllEntered.WaitAsync(Guard);
        await reader.PauseAsync();
        probe.Release();

        // The host stops when the replies have left, before the time it has for them.
        var stopped = host.StopAsync();
        reader.Resume();
        await reader.Done.WaitAsync(Guard);
        await stopped.WaitAsync(Guard);

        Assert.Equal(probe.Order.Select(static id => $"{id}"), reader.Replies);
        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync()
            .AsTask()
            .WaitAsync(Guard);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
    }

    [Fact]
    public async Task Waiting_replies_of_a_Client_that_disconnects_are_dropped_and_each_one_is_recorded()
    {
        // The clock stands still, so the 60 seconds rule is not what ends these replies.
        await using var waiting = await WaitingReplies.StartAsync(new ControllableTimeProvider());
        var waited = waiting.Waiting;

        await waiting.Reader.DisconnectAsync();
        // The Server is still running when the replies have gone and their records are made.
        await WaitUntilAsync(() => waiting.Waiting == 0 && waiting.Log.Errors.Count >= waited);

        waiting.AssertDropped("stale_target/drop:", waited);
    }

    [Fact]
    public async Task Replies_that_wait_past_the_request_deadline_arrive_as_DeadlineExceeded()
    {
        var clock = new ControllableTimeProvider();
        await using var waiting = await WaitingReplies.StartAsync(
            clock,
            deadlineIn: TimeSpan.FromSeconds(30)
        );
        var waited = waiting.Waiting;

        clock.AdvanceMonotonic(TimeSpan.FromSeconds(32));
        // Every waiting reply is replaced where it stands, before any of them can leave.
        await WaitUntilAsync(() => waiting.Log.Errors.Count >= waited);
        waiting.Reader.Resume();
        await waiting.Reader.Done.WaitAsync(Guard);

        var order = waiting.Probe.Order;
        var expired = ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.DeadlineExceeded);
        // The replies Core had taken arrive as they were, and every waiting one as the error.
        Assert.Equal(
            order.Select((id, index) => index < ReplyCount - waited ? $"{id}" : $"{id}:{expired}"),
            waiting.Reader.Replies
        );
        Assert.Equal(
            order
                .Skip(ReplyCount - waited)
                .Select(static id => $"backpressure/reply_error:{AskCorrelation}{id}"),
            waiting.Log.Errors
        );
        Assert.Equal(0, waiting.Waiting);
    }

    [Fact]
    public async Task A_connection_that_takes_no_reply_for_60_seconds_is_ended_and_its_Client_connects_again()
    {
        var clock = new ControllableTimeProvider();
        await using var waiting = await WaitingReplies.StartAsync(clock);
        var connections = waiting.Reader.Connections;
        var waited = waiting.Waiting;

        clock.AdvanceMonotonic(TimeSpan.FromSeconds(60));
        await WaitUntilAsync(() => waiting.Log.Stalled.Count != 0);

        var stalled = Assert.Single(waiting.Log.Stalled);
        Assert.Equal(LogLevel.Error, stalled.Level);
        Assert.Contains($"server_channel={ChannelNameText}", stalled.Text);
        Assert.Contains($"waiting_replies={waited}", stalled.Text);
        waiting.AssertDropped("stale_target/drop:", waited);
        // The Server answers another Client as before.
        Assert.Equal(-1, (await waiting.AskAnotherClientAsync().WaitAsync(Guard)).Id);

        waiting.Reader.Resume();
        // The Client learns that its connection ended when it reads again.
        await WaitUntilAsync(() => waiting.Reader.Connections > connections);
        Assert.Equal("1000:small", await waiting.Reader.AskAsync(1000).WaitAsync(Guard));
        Assert.Single(waiting.Log.Stalled);
    }

    [Fact]
    public async Task Waiting_replies_that_fill_job_memory_pause_receiving_and_resume_when_the_client_reads()
    {
        var limit = ZLinkApplicationJobQueueLease.MemoryBytesForPayload(ReplyBytes);
        var probe = new AskProbe(ReplyCount);
        var log = new ClientServerReplyRecordLog();
        await using var server = CreateServer(probe, log, jobMemoryLimitBytes: limit);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var bundle = state.ClientServerServerBundles[ChannelKey];
        var endpoint = bundle.ClientServerServer!.AdvertisedEndpoint;
        var jobs = runtime.ApplicationJobQueue!;
        await using var reader = await PausedReader.StartAsync(endpoint, ReplyCount, null);
        await using var otherClient = CreateClient(endpoint);
        await otherClient
            .GetRequiredService<ZLinkFrameworkRuntime>()
            .StartAsync(CancellationToken.None);

        await probe.AllEntered.WaitAsync(Guard);
        var replyQueue = bundle.ReplyGate.Replies!;
        await reader.PauseAsync();
        probe.Release();

        await WaitUntilAsync(() =>
            CountReplied(log) + replyQueue.WaitingReplies == ReplyCount && !replyQueue.WantsWritable
        );
        Assert.InRange(replyQueue.WaitingReplies, 1, ReplyCount);
        Assert.True(jobs.JobMemoryBytes >= jobs.JobMemoryLimitBytes);

        var localWaiter = jobs.AcquireLocalAsync(0, CancellationToken.None).AsTask();
        var nextRequest = AskAsync(otherClient, -1);
        Assert.False(localWaiter.IsCompleted);
        Assert.False(nextRequest.IsCompleted);

        reader.Resume();
        await reader.Done.WaitAsync(Guard);
        Assert.Equal(-1, (await nextRequest.WaitAsync(Guard)).Id);
        (await localWaiter.WaitAsync(Guard)).Dispose();

        Assert.Equal(probe.Order.Select(static id => $"{id}"), reader.Replies);
        Assert.Equal(0, replyQueue.WaitingReplies);
        Assert.Equal(0UL, jobs.JobMemoryBytes);
        Assert.Empty(log.Errors);
    }

    [Fact]
    public async Task Two_hosts_that_call_each_other_both_resume_after_waiting_replies_fill_job_memory()
    {
        const string channelA = "work-a";
        const string channelB = "work-b";
        var keyA = ZLinkChannelName.FromBoundary(channelA, nameof(channelA));
        var keyB = ZLinkChannelName.FromBoundary(channelB, nameof(channelB));
        var limit = ZLinkApplicationJobQueueLease.MemoryBytesForPayload(ReplyBytes);
        var store = new ZLinkInMemoryProviderLocationStore();
        var probeA = new AskProbe(ReplyCount);
        var probeB = new AskProbe(ReplyCount);
        var logA = new ClientServerReplyRecordLog();
        var logB = new ClientServerReplyRecordLog();

        var hostA = CreatePeerHost(store, probeA, logA, channelA, channelB, limit);
        var hostB = CreatePeerHost(store, probeB, logB, channelB, channelA, limit);
        await using var releaseA = new HostRelease(hostA);
        await using var releaseB = new HostRelease(hostB);
        await hostA.StartAsync().WaitAsync(Guard);
        await hostB.StartAsync().WaitAsync(Guard);

        var runtimeA = hostA.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var runtimeB = hostB.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var bundleA = (
            await runtimeA.EnsureStartedStateAsync(CancellationToken.None)
        ).ClientServerServerBundles[keyA];
        var bundleB = (
            await runtimeB.EnsureStartedStateAsync(CancellationToken.None)
        ).ClientServerServerBundles[keyB];
        var jobsA = runtimeA.ApplicationJobQueue!;
        var jobsB = runtimeB.ApplicationJobQueue!;

        await using var readerA = await PausedReader.StartAsync(
            bundleA.ClientServerServer!.AdvertisedEndpoint,
            ReplyCount,
            null,
            channelA
        );
        await using var readerB = await PausedReader.StartAsync(
            bundleB.ClientServerServer!.AdvertisedEndpoint,
            ReplyCount,
            null,
            channelB
        );

        await Task.WhenAll(probeA.AllEntered, probeB.AllEntered).WaitAsync(Guard);
        var repliesA = bundleA.ReplyGate.Replies!;
        var repliesB = bundleB.ReplyGate.Replies!;
        await Task.WhenAll(readerA.PauseAsync(), readerB.PauseAsync()).WaitAsync(Guard);
        probeA.Release();
        probeB.Release();

        await WaitUntilAsync(() =>
            CountReplied(logA) + repliesA.WaitingReplies == ReplyCount
            && !repliesA.WantsWritable
            && CountReplied(logB) + repliesB.WaitingReplies == ReplyCount
            && !repliesB.WantsWritable
        );
        Assert.InRange(repliesA.WaitingReplies, 1, ReplyCount);
        Assert.InRange(repliesB.WaitingReplies, 1, ReplyCount);
        Assert.True(jobsA.JobMemoryBytes >= jobsA.JobMemoryLimitBytes);
        Assert.True(jobsB.JobMemoryBytes >= jobsB.JobMemoryLimitBytes);

        var localA = jobsA.AcquireLocalAsync(0, CancellationToken.None).AsTask();
        var localB = jobsB.AcquireLocalAsync(0, CancellationToken.None).AsTask();
        var aToB = AskAsync(hostA.Services, -1, channelB);
        var bToA = AskAsync(hostB.Services, -1, channelA);
        Assert.False(localA.IsCompleted);
        Assert.False(localB.IsCompleted);

        readerA.Resume();
        readerB.Resume();
        await Task.WhenAll(readerA.Done, readerB.Done).WaitAsync(Guard);
        Assert.Equal(-1, (await aToB.WaitAsync(Guard)).Id);
        Assert.Equal(-1, (await bToA.WaitAsync(Guard)).Id);
        (await localA.WaitAsync(Guard)).Dispose();
        (await localB.WaitAsync(Guard)).Dispose();

        Assert.Equal(probeA.Order.Select(static id => $"{id}"), readerA.Replies);
        Assert.Equal(probeB.Order.Select(static id => $"{id}"), readerB.Replies);
        Assert.Equal(0, repliesA.WaitingReplies);
        Assert.Equal(0, repliesB.WaitingReplies);
        Assert.Equal(0UL, jobsA.JobMemoryBytes);
        Assert.Equal(0UL, jobsB.JobMemoryBytes);
        Assert.Empty(logA.Errors);
        Assert.Empty(logB.Errors);
    }

    [Fact]
    public async Task Handler_that_finishes_after_job_memory_hits_the_limit_still_delivers_its_reply()
    {
        var limit = ZLinkApplicationJobQueueLease.MemoryBytesForPayload(ReplyBytes);
        var probe = new AskProbe(ReplyCount);
        var log = new ClientServerReplyRecordLog();
        await using var server = CreateServer(probe, log, jobMemoryLimitBytes: limit);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var bundle = state.ClientServerServerBundles[ChannelKey];
        var jobs = runtime.ApplicationJobQueue!;
        await using var reader = await PausedReader.StartAsync(
            bundle.ClientServerServer!.AdvertisedEndpoint,
            ReplyCount,
            null
        );

        await probe.AllEntered.WaitAsync(Guard);
        var replyQueue = bundle.ReplyGate.Replies!;
        await reader.PauseAsync();
        probe.ReleaseExceptLast();

        await WaitUntilAsync(() =>
            CountReplied(log) + replyQueue.WaitingReplies == ReplyCount - 1
            && !replyQueue.WantsWritable
        );
        var waitingBeforeLate = replyQueue.WaitingReplies;
        var memoryBeforeLate = jobs.JobMemoryBytes;
        Assert.InRange(waitingBeforeLate, 1, ReplyCount - 1);
        Assert.True(memoryBeforeLate >= jobs.JobMemoryLimitBytes);

        var localWaiter = jobs.AcquireLocalAsync(0, CancellationToken.None).AsTask();
        Assert.False(localWaiter.IsCompleted);

        probe.ReleaseLast();
        await WaitUntilAsync(() =>
            CountReplied(log) + replyQueue.WaitingReplies == ReplyCount && !replyQueue.WantsWritable
        );
        Assert.Equal(waitingBeforeLate + 1, replyQueue.WaitingReplies);
        Assert.True(jobs.JobMemoryBytes > memoryBeforeLate);
        Assert.False(localWaiter.IsCompleted);
        Assert.Empty(log.Errors);

        reader.Resume();
        await reader.Done.WaitAsync(Guard);
        (await localWaiter.WaitAsync(Guard)).Dispose();

        Assert.Equal(probe.Order.Select(static id => $"{id}"), reader.Replies);
        Assert.Equal(0, replyQueue.WaitingReplies);
        Assert.Equal(0UL, jobs.JobMemoryBytes);
        Assert.Empty(log.Errors);
    }

    private static int CountReplied(ClientServerReplyRecordLog log) =>
        log.Flows.Count(static flow =>
            flow.StartsWith("replied:" + AskCorrelation, StringComparison.Ordinal)
        );

    private sealed record Ask(int Id);

    private sealed record Answer(int Id, string? Body = null);

    /// <summary>Holds the first requests and tells the order in which the Server took them.</summary>
    private sealed class AskProbe(int held)
    {
        private readonly object _gate = new();
        private readonly List<int> _order = [];
        private readonly List<TaskCompletionSource> _answers = [];
        private readonly TaskCompletionSource _allEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private bool _released;

        internal bool ReleasesWhenAllEntered { get; init; }

        internal Task AllEntered => _allEntered.Task;

        internal IReadOnlyList<int> Order
        {
            get
            {
                lock (_gate)
                    return [.. _order];
            }
        }

        /// <summary>
        /// Lets the held requests answer in the order in which the Server took them. A handler
        /// continues on the thread that releases it, so the Server has its reply before the
        /// next one is released.
        /// </summary>
        internal void Release()
        {
            TaskCompletionSource[] answers;
            lock (_gate)
            {
                _released = true;
                answers = [.. _answers];
            }
            foreach (var answer in answers)
                answer.TrySetResult();
        }

        internal void ReleaseExceptLast()
        {
            TaskCompletionSource[] answers;
            lock (_gate)
                answers = _answers.Count > 1 ? [.. _answers.Take(_answers.Count - 1)] : [];
            foreach (var answer in answers)
                answer.TrySetResult();
        }

        internal void ReleaseLast()
        {
            TaskCompletionSource? last;
            lock (_gate)
            {
                _released = true;
                last = _answers.Count > 0 ? _answers[^1] : null;
            }
            last?.TrySetResult();
        }

        internal async ValueTask<Answer> AnswerAsync(Ask request)
        {
            if (request.Id < 0 || request.Id >= held)
                return new Answer(request.Id);
            var answer = new TaskCompletionSource();
            var releases = false;
            lock (_gate)
            {
                _order.Add(request.Id);
                _answers.Add(answer);
                if (_order.Count == held)
                {
                    _allEntered.TrySetResult();
                    releases = ReleasesWhenAllEntered;
                }
                if (_released)
                    answer.TrySetResult();
            }
            if (releases)
                Release();
            await answer.Task.ConfigureAwait(false);
            return new Answer(request.Id, new string('x', ReplyBytes));
        }
    }

    private sealed class AskHandler(AskProbe probe) : IZLinkRequestHandler<Ask, Answer>
    {
        public ValueTask<Answer> HandleAsync(
            Ask request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => probe.AnswerAsync(request);
    }

    /// <summary>
    /// A Server whose handlers have given their large replies to a Client that does not read,
    /// one after another, and that has then answered another Client.
    /// </summary>
    private sealed class WaitingReplies : IAsyncDisposable
    {
        private ServiceProvider? _server;
        private ServiceProvider? _client;
        private ZLinkChannelRuntimeBundle? _bundle;

        internal AskProbe Probe { get; } = new(ReplyCount);

        internal ClientServerReplyRecordLog Log { get; } = new();

        internal PausedReader Reader { get; private set; } = null!;

        internal ZLinkFrameworkRuntime Runtime =>
            _server!.GetRequiredService<ZLinkFrameworkRuntime>();

        internal ZLinkChannelReplyGate ReplyGate => _bundle!.ReplyGate;

        /// <summary>How many replies wait in the Server for room.</summary>
        internal int Waiting => ReplyGate.Replies!.WaitingReplies;

        /// <summary>The held requests whose reply Core has taken, as the Server recorded them.</summary>
        internal IReadOnlyList<int> Sent =>
            [
                .. Log
                    .Flows.Where(static flow =>
                        flow.StartsWith(RepliedAsk, StringComparison.Ordinal)
                    )
                    .Select(static flow => int.Parse(flow[RepliedAsk.Length..])),
            ];

        private const string RepliedAsk = "replied:" + AskCorrelation;

        internal Task<Answer> AskAnotherClientAsync() => AskAsync(_client!, -1);

        /// <summary>
        /// Each of the replies that waited has one record of its drop, and none of them a record
        /// of having been sent.
        /// </summary>
        internal void AssertDropped(string record, int waited)
        {
            var dropped = Log.Errors;
            var sent = Sent;
            Assert.All(dropped, drop => Assert.StartsWith(record, drop));
            Assert.Equal(dropped.Count, dropped.Distinct().Count());
            Assert.Empty(
                dropped
                    .Select(drop => drop[record.Length..])
                    .Intersect(sent.Select(static id => $"{AskCorrelation}{id}"))
            );
            Assert.Equal(ReplyCount, sent.Distinct().Count() + dropped.Count);
            Assert.Equal(waited, dropped.Count);
            Assert.Equal(0, Waiting);
        }

        internal static async Task<WaitingReplies> StartAsync(
            TimeProvider? clock = null,
            TimeSpan? deadlineIn = null
        )
        {
            var waiting = new WaitingReplies();
            try
            {
                await waiting.StartCoreAsync(clock, deadlineIn);
                return waiting;
            }
            catch
            {
                // The failure of the start is the one to report.
                await Record.ExceptionAsync(() => waiting.DisposeAsync().AsTask());
                throw;
            }
        }

        private async Task StartCoreAsync(TimeProvider? clock, TimeSpan? deadlineIn)
        {
            _server = CreateServer(Probe, Log);
            if (clock is not null)
                _server.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider = clock;
            await Runtime.StartAsync(CancellationToken.None);
            var state = await Runtime.EnsureStartedStateAsync(CancellationToken.None);
            _bundle = state.ClientServerServerBundles[ChannelKey];
            var endpoint = _bundle.ClientServerServer!.AdvertisedEndpoint;
            Reader = await PausedReader.StartAsync(
                endpoint,
                ReplyCount,
                deadlineIn is { } left ? (clock ?? TimeProvider.System).GetUtcNow() + left : null
            );
            _client = CreateClient(endpoint);
            await _client
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .StartAsync(CancellationToken.None);
            try
            {
                await Probe.AllEntered.WaitAsync(Guard);
            }
            catch (TimeoutException)
            {
                throw new TimeoutException(
                    $"The Server took {Probe.Order.Count} of {ReplyCount} requests and the Client"
                        + $" received [{string.Join(", ", Reader.Replies)}]."
                );
            }
            await Reader.PauseAsync();

            Probe.Release();
            Assert.Equal(-1, (await AskAnotherClientAsync().WaitAsync(Guard)).Id);
            // Core has taken each held reply or it waits, and the latest round sent none.
            await WaitUntilAsync(() =>
                Sent.Count + Waiting == ReplyCount && !ReplyGate.Replies!.WantsWritable
            );
            Assert.InRange(Waiting, 1, ReplyCount);
        }

        public async ValueTask DisposeAsync()
        {
            Probe.Release();
            try
            {
                if (Reader is not null)
                    await Reader.DisposeAsync();
            }
            finally
            {
                try
                {
                    if (_client is not null)
                        await _client.DisposeAsync();
                }
                finally
                {
                    if (_server is not null)
                        await _server.DisposeAsync();
                }
            }
        }
    }

    /// <summary>
    /// A Client that takes no reply until it is resumed: it has asked the Server to stop sending
    /// before its first request and, once paused, does not read. It keeps its connection.
    /// </summary>
    private sealed class PausedReader : IAsyncDisposable
    {
        private readonly IDisposable _context;
        private readonly IDealerSocket _dealer;
        private readonly ISocketMonitor _monitor;
        private readonly IPoller _poller;
        private readonly List<IReadOnlyList<Message>> _requests = [];
        private readonly List<Task> _first = [];
        private readonly List<string> _replies = [];
        private readonly ConcurrentQueue<Action> _commands = new();

        // Runs one continuation at a time, in the order in which the replies were completed.
        private readonly TaskScheduler _inOrder =
            new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler;
        private readonly ManualResetEventSlim _resumed = new();
        private readonly TaskCompletionSource _paused = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly DateTimeOffset? _deadline;
        private readonly string _endpoint;
        private readonly string _channelName;
        private volatile bool _closing;
        private volatile bool _pausing;
        private bool _expired;
        private int _connections;
        private Task _reading = Task.CompletedTask;

        private PausedReader(string endpoint, DateTimeOffset? deadline, string channelName)
        {
            _deadline = deadline;
            _channelName = channelName;
            var context = Systems.Zlink.Zlink.CreateContext();
            _context = context;
            _dealer = context.CreateDealerSocket();
            _dealer.Options.Linger = TimeSpan.Zero;
            _dealer.SetRoutingId(RoutingId.From("paused-reader"));
            _monitor = _dealer.MonitorOpen();
            _poller = Systems.Zlink.Zlink.CreatePoller();
            _poller.Add(_dealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);
            _endpoint = endpoint;
        }

        internal static async Task<PausedReader> StartAsync(
            string endpoint,
            int count,
            DateTimeOffset? deadline,
            string channelName = ChannelNameText
        )
        {
            var reader = new PausedReader(endpoint, deadline, channelName);
            try
            {
                await reader.WaitForConnectionAsync();
                // The requests follow this state, so the Server has it when it has them.
                reader._dealer.SetReceiveFlowState(ReceiveFlowState.Paused);
                for (var id = 0; id < count; id++)
                    reader._first.Add(reader.Request(id));
                reader._reading = Task.Factory.StartNew(
                    reader.Read,
                    CancellationToken.None,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default
                );
                return reader;
            }
            catch
            {
                reader.Close();
                throw;
            }
        }

        // A request sent before the connection is ready is not sent in its turn.
        private async Task WaitForConnectionAsync()
        {
            _dealer.Connect(_endpoint);
            await WaitUntilAsync(() => _monitor.Status().IsReady);
        }

        /// <summary>How many connections became ready, as far as this Client has read.</summary>
        internal int Connections => Volatile.Read(ref _connections);

        /// <summary>What arrived, in order: the id of a full reply, or the id and what else.</summary>
        internal IReadOnlyList<string> Replies
        {
            get
            {
                lock (_replies)
                    return [.. _replies];
            }
        }

        /// <summary>Every request of the start has its reply.</summary>
        internal Task Done => Task.WhenAll(_first);

        /// <summary>From here the Client reads nothing: its requests have reached the Server.</summary>
        internal Task PauseAsync()
        {
            _pausing = true;
            return _paused.Task.WaitAsync(Guard);
        }

        internal void Resume() => _resumed.Set();

        internal Task DisconnectAsync()
        {
            _closing = true;
            _resumed.Set();
            return _reading.WaitAsync(Guard);
        }

        internal Task<string> AskAsync(int id)
        {
            var asked = new TaskCompletionSource<string>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _commands.Enqueue(() =>
                Request(id)
                    .ContinueWith(
                        kept => asked.TrySetResult(kept.Result),
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default
                    )
            );
            return asked.Task;
        }

        // The reply is kept in the order in which this Client received it.
        private Task<string> Request(int id)
        {
            var parts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    _channelName,
                    nameof(Ask),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    $"{AskCorrelation}{id}",
                    _deadline,
                    null,
                    null,
                    null
                ),
                new Ask(id),
                typeof(Ask),
                null
            );
            _requests.Add(parts);
            return _dealer
                .Request()
                .Message(parts[0])
                .Timeout(Guard)
                .Async()
                .Reply.ContinueWith(
                    reply => Keep(id, reply),
                    CancellationToken.None,
                    TaskContinuationOptions.None,
                    _inOrder
                );
        }

        private string Keep(int id, Task<IReadOnlyList<Message>> reply)
        {
            var kept = $"{id}:failed";
            if (reply.IsCompletedSuccessfully)
            {
                var parts = reply.Result;
                try
                {
                    var view = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
                    var header = ZLinkEnvelopeCodec.DecodeHeader(view, validateFlow: false);
                    var body = view.Count > 1 ? view.GetSpan(1).Length : 0;
                    kept =
                        header.CorrelationId != $"{AskCorrelation}{id}"
                            ? $"{id}:{header.CorrelationId}"
                        : header.Kind == ZLinkMessageKind.Error ? $"{id}:{header.ErrorCode}"
                        : body >= ReplyBytes ? $"{id}"
                        : $"{id}:small";
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }
            }
            else
                _ = reply.Exception;
            lock (_replies)
                _replies.Add(kept);
            return kept;
        }

        private void Read()
        {
            try
            {
                var events = new PollEvent[4];
                using var extra = Received.Create();
                while (!_pausing && !_closing)
                    Turn(events, extra);
                _paused.TrySetResult();
                // Longer than any wait of a test, whose own failure is then the one reported.
                _expired = !_resumed.Wait(2 * Guard);
                if (!_closing)
                    _dealer.SetReceiveFlowState(ReceiveFlowState.Running);
                while (!_closing)
                    Turn(events, extra);
            }
            finally
            {
                Close();
            }
        }

        private void Turn(PollEvent[] events, Received extra)
        {
            while (_monitor.Recv(RecvFlags.DontWait) is { } monitored)
                if (
                    monitored.Event == MonitorEventType.ConnectionReady
                    && (monitored.Flags & MonitorEventFlags.ConnectionReadyEdge) != 0
                )
                    Interlocked.Increment(ref _connections);
            while (_commands.TryDequeue(out var command))
                command();
            var count = _poller.Wait(events, TimeSpan.FromMilliseconds(5));
            for (var index = 0; index < count; index++)
                if ((events[index].Revents & PollEventFlags.PollIn) != 0)
                    while (_dealer.Recv(extra, RecvFlags.DontWait)) { }
        }

        private void Close()
        {
            _poller.Dispose();
            _monitor.Dispose();
            _dealer.Dispose();
            _context.Dispose();
            foreach (var parts in _requests)
                ZLinkMessageParts.DisposeAll(parts);
        }

        public async ValueTask DisposeAsync()
        {
            _closing = true;
            _resumed.Set();
            try
            {
                await _reading.WaitAsync(Guard);
            }
            finally
            {
                _resumed.Dispose();
            }
            // A reader that was never resumed or closed means the test left it behind.
            Assert.False(_expired);
        }
    }

    private sealed class HostRelease(IHost host) : IAsyncDisposable
    {
        // A host that has not stopped can keep its disposal waiting.
        public async ValueTask DisposeAsync() => await Task.Run(host.Dispose).WaitAsync(Guard);
    }

    private static Task<Answer> AskAsync(
        IServiceProvider client,
        int id,
        string channelName = ChannelNameText
    ) =>
        client
            .GetRequiredService<IZLinkRouteClient>()
            .RequestToChannel(channelName, new Ask(id))
            .Timeout(Guard)
            .Async<Answer>()
            .AsTask();

    /// <summary>Tells when the shutdown takes the step that follows its accepted work.</summary>
    private static ZLinkFrameworkDrainExecutor CreateExecutor(
        ZLinkFrameworkRuntime runtime,
        Action? acceptedWorkEnded = null
    )
    {
        var operations = ZLinkDrainExecutionOperations.Create(runtime, null, null);
        var handoffs = operations.WaitForAcceptedActorHandoffs;
        return new(
            new AuditRuntimeFailureReporter(),
            operations with
            {
                WaitForAcceptedActorHandoffs = cancellationToken =>
                {
                    acceptedWorkEnded?.Invoke();
                    return handoffs(cancellationToken);
                },
            },
            new ZLinkLocationOptions(),
            timeProvider: TimeProvider.System
        );
    }

    private static ServiceProvider CreateServer(
        AskProbe probe,
        ClientServerReplyRecordLog log,
        ulong? jobMemoryLimitBytes = null
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddLogging(builder => builder.SetMinimumLevel(LogLevel.Trace).AddProvider(log));
        services.AddZLinkFramework(options =>
        {
            if (jobMemoryLimitBytes is { } limit)
                options.ConfigureInboundDispatch().CoreHwmMemoryLimitBytes = checked(20UL * limit);
            options
                .AddClientServerChannel(ChannelNameText)
                .Server()
                .Listen(0)
                .AddRequestHandler<AskHandler, Ask, Answer>();
        });
        var provider = services.BuildServiceProvider();
        provider
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        return provider;
    }

    private static IHost CreatePeerHost(
        ZLinkInMemoryProviderLocationStore store,
        AskProbe probe,
        ClientServerReplyRecordLog log,
        string serverChannel,
        string clientChannel,
        ulong jobMemoryLimitBytes
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Logging.SetMinimumLevel(LogLevel.Trace);
        builder.Logging.AddProvider(log);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.ConfigureInboundDispatch().CoreHwmMemoryLimitBytes = checked(
                20UL * jobMemoryLimitBytes
            );
            options
                .AddClientServerChannel(serverChannel)
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .AddRequestHandler<AskHandler, Ask, Answer>();
            options.AddClientServerChannel(clientChannel).Client();
        });
        var host = builder.Build();
        host.Services.GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        return host;
    }

    private static ServiceProvider CreateClient(string endpoint)
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddClientServerChannel(ChannelNameText).Client().Connect(endpoint);
        });
        return services.BuildServiceProvider();
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var started = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(started) >= Guard)
                throw new TimeoutException("The condition was not met.");
            await Task.Delay(5);
        }
    }
}
