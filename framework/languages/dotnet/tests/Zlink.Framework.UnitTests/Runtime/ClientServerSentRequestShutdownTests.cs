using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

/// <summary>Shutdown waits for the replies to ClientServer requests its host already sent.</summary>
public sealed class ClientServerSentRequestShutdownTests(ITestOutputHelper output)
{
    private const string ChannelNameText = "work";

    // Neither is reached unless the shutdown waits for something that cannot end.
    private static readonly TimeSpan LongDeadline = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(90);

    private sealed record WorkRequest(string Step, int NestedTimeoutSeconds = 0);

    private sealed record WorkReply(string Value);

    private sealed class WorkProbe
    {
        private readonly TaskCompletionSource _release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Released => _release.Task;

        internal void Release() => _release.TrySetResult();
    }

    private sealed class WorkHandler(WorkProbe probe, IServiceProvider services)
        : IZLinkRequestHandler<WorkRequest, WorkReply>
    {
        public async ValueTask<WorkReply> HandleAsync(
            WorkRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            switch (request.Step)
            {
                case "hold":
                    probe.Entered.TrySetResult();
                    await probe.Released.ConfigureAwait(false);
                    return new WorkReply("done");
                case "ask-own-host":
                    probe.Entered.TrySetResult();
                    await probe.Released.ConfigureAwait(false);
                    var failure = await Record.ExceptionAsync(async () =>
                        await services
                            .GetRequiredService<IZLinkRouteClient>()
                            .RequestToChannel(ChannelNameText, new WorkRequest("echo"))
                            .Timeout(TimeSpan.FromSeconds(request.NestedTimeoutSeconds))
                            .Async<WorkReply>()
                    );
                    return new WorkReply(
                        (failure as ZLinkFrameworkException)?.Kind.ToString() ?? "answered"
                    );
                case "fail":
                    throw new InvalidOperationException("handler failure");
                default:
                    return new WorkReply("done");
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Shutdown_waits_for_the_reply_to_a_request_it_sent(bool sentLate)
    {
        await using var hosts = await Hosts.StartAsync(serverWeight: sentLate ? 0 : 100);
        var request = hosts.RequestAsync("hold", LongDeadline);
        if (sentLate)
        {
            await WaitUntilAsync(() => hosts.Transport.DeadlineRegistrationCount == 1);
            hosts.SetServerWeight(100);
        }
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        // A shutdown that ignores the request ends here and fails it. One that waits stays
        // pending until the reply, however long this takes.
        await Task.WhenAny(shutdown, Task.Delay(TimeSpan.FromSeconds(1)));
        hosts.Probe.Release();

        Assert.Equal("done", (await request.WaitAsync(Guard)).Value);
        Assert.Null(await shutdown.WaitAsync(Guard));
    }

    [Fact]
    public async Task Shutdown_does_not_wait_for_a_request_that_could_not_be_sent()
    {
        await using var hosts = await Hosts.StartAsync(serverWeight: 0);
        var request = hosts.RequestAsync("echo", TimeSpan.FromSeconds(10));
        await WaitUntilAsync(() => hosts.Transport.DeadlineRegistrationCount == 1);

        var started = Stopwatch.GetTimestamp();
        var reason = await ShutDownAsync(hosts.Client, LongDeadline).WaitAsync(Guard);
        Report("unsent request", started, reason);

        // Waiting for it would have ended it at its own deadline instead.
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, await FailureKindAsync(request));
        Assert.Null(reason);
    }

    [Fact]
    public async Task Request_that_expired_after_a_late_send_is_not_waited_for()
    {
        await using var hosts = await Hosts.StartAsync(serverWeight: 0);
        var request = hosts.RequestAsync("hold", TimeSpan.FromSeconds(6));
        await WaitUntilAsync(() => hosts.Transport.DeadlineRegistrationCount == 1);
        // Core restarts the reply timeout when it sends the request, so its own reply ends this
        // much later than the request does.
        await Task.Delay(TimeSpan.FromSeconds(1));
        hosts.SetServerWeight(100);
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, await FailureKindAsync(request));
        Assert.True(hosts.Transport.WaitForSentRequestsAsync().IsCompleted);
    }

    [Theory]
    [InlineData("answered", null)]
    [InlineData("failed", ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData("expired", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData("cancelled", null)]
    [InlineData("disconnected", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("refused", ZLinkFrameworkErrorKind.Rejected)]
    public async Task Every_result_of_a_request_ends_the_wait(
        string result,
        ZLinkFrameworkErrorKind? expected
    )
    {
        await using var hosts = await Hosts.StartAsync(serverMaximumMessageBytes: 4096);
        using var cancellation = new CancellationTokenSource();
        var step = result switch
        {
            "failed" => "fail",
            "refused" => new string('x', 16 * 1024),
            _ => "hold",
        };
        var request = hosts.RequestAsync(
            step,
            result == "expired" ? TimeSpan.FromSeconds(1) : LongDeadline,
            cancellation.Token
        );
        if (step == "hold")
        {
            await hosts.Probe.Entered.Task.WaitAsync(Guard);
            if (result != "expired")
                Assert.False(hosts.Transport.WaitForSentRequestsAsync().IsCompleted);
        }
        if (result == "answered")
            hosts.Probe.Release();
        if (result == "cancelled")
            await cancellation.CancelAsync();
        if (result == "disconnected")
            await hosts.StopServerAsync();

        var failure = await Record.ExceptionAsync(() => request.WaitAsync(Guard));
        output.WriteLine($"{result}: {failure?.GetType().Name} {failure?.Message}");
        Assert.Equal(expected, (failure as ZLinkFrameworkException)?.Kind);
        Assert.Equal(result == "cancelled", failure is OperationCanceledException);
        Assert.True(hosts.Transport.WaitForSentRequestsAsync().IsCompleted);
    }

    [Fact]
    public async Task Request_is_counted_before_it_is_submitted()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ClientServerSentRequestShutdownTests),
                nameof(Request_is_counted_before_it_is_submitted)
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        ZLinkClientServerClientRuntime? transport = null;
        Task? waitAtSubmit = null;
        var pendingAtSubmit = false;
        await using var hosts = await Hosts.StartAsync(onRequest: () =>
        {
            waitAtSubmit = transport!.WaitForSentRequestsAsync();
            pendingAtSubmit = !waitAtSubmit.IsCompleted;
        });
        transport = hosts.Transport;

        Assert.Equal(
            "done",
            (await hosts.RequestAsync("echo", LongDeadline).WaitAsync(Guard)).Value
        );

        Assert.True(pendingAtSubmit);
        Assert.True(waitAtSubmit!.IsCompleted);
    }

    [Theory]
    [InlineData("disconnected", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("silent", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData("silent past the shutdown deadline", ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task Shutdown_ends_when_the_peer_never_answers(
        string peer,
        ZLinkFrameworkErrorKind expected
    )
    {
        await using var hosts = await Hosts.StartAsync();
        var requestExpiresFirst = peer == "silent";
        var shutdownExpiresFirst = expected == ZLinkFrameworkErrorKind.ShuttingDown;
        var request = hosts.RequestAsync(
            "hold",
            requestExpiresFirst ? TimeSpan.FromSeconds(2) : LongDeadline
        );
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        var started = Stopwatch.GetTimestamp();
        var shutdown = ShutDownAsync(
            hosts.Client,
            shutdownExpiresFirst ? TimeSpan.FromSeconds(2) : LongDeadline
        );
        if (peer == "disconnected")
            await hosts.StopServerAsync();
        var reason = await shutdown.WaitAsync(Guard);
        Report($"{peer} peer", started, reason);

        Assert.Equal(expected, await FailureKindAsync(request));
        Assert.Equal(shutdownExpiresFirst ? ZLinkDrainForceReason.DeadlineExceeded : null, reason);
    }

    [Fact]
    public async Task Own_request_the_server_has_not_read_yet_ends_with_a_rejection()
    {
        var loop = new ReceiveLoopHold();
        await using var hosts = await Hosts.StartInOneHostAsync(loop);
        loop.HoldNextRead();
        var request = hosts.RequestAsync("echo", LongDeadline);
        await loop.Held.WaitAsync(Guard);

        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        await WaitUntilAsync(() => hosts.ServerIdentity.IsDraining);
        loop.Release();

        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, await FailureKindAsync(request));
        Assert.Null(await shutdown.WaitAsync(Guard));
    }

    [Theory]
    [InlineData(true, ZLinkFrameworkErrorKind.Rejected)]
    [InlineData(false, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    public async Task Handler_that_asks_its_own_host_does_not_stall_shutdown(
        bool sentBeforeShutdown,
        ZLinkFrameworkErrorKind nestedResult
    )
    {
        var loop = new ReceiveLoopHold();
        await using var hosts = await Hosts.StartInOneHostAsync(loop);
        // The request sent before the shutdown has to end with its refusal, not with its deadline.
        var request = hosts.RequestAsync(
            new WorkRequest("ask-own-host", NestedTimeoutSeconds: sentBeforeShutdown ? 60 : 2),
            LongDeadline
        );
        await hosts.Probe.Entered.Task.WaitAsync(Guard);
        Task<ZLinkDrainForceReason?> shutdown;
        if (sentBeforeShutdown)
        {
            loop.HoldNextRead();
            hosts.Probe.Release();
            await loop.Held.WaitAsync(Guard);
            shutdown = ShutDownAsync(hosts.Client, LongDeadline);
            await WaitUntilAsync(() => hosts.ServerIdentity.IsDraining);
            loop.Release();
        }
        else
        {
            shutdown = ShutDownAsync(hosts.Client, LongDeadline);
            await WaitUntilAsync(() => hosts.Transport.SnapshotConnections().Single().Weight == 0);
            hosts.Probe.Release();
        }

        Assert.Equal(nestedResult.ToString(), (await request.WaitAsync(Guard)).Value);
        Assert.Null(await shutdown.WaitAsync(Guard));
    }

    [Fact]
    public async Task Own_requests_behind_a_full_job_queue_end_when_it_frees_up()
    {
        var loop = new ReceiveLoopHold();
        await using var hosts = await Hosts.StartInOneHostAsync(loop);
        var jobs = hosts.ClientState.ApplicationJobQueue;
        loop.HoldNextRead();
        var requests = Enumerable
            .Range(0, 3)
            .Select(_ => hosts.RequestAsync("echo", LongDeadline))
            .ToArray();
        await loop.Held.WaitAsync(Guard);
        Assert.Equal(0, hosts.Transport.DeadlineRegistrationCount);

        // Fill the queue, and stand in line for every permit the held loop will return.
        var taken = jobs.TryReserveBatch(int.MaxValue);
        var line = Enumerable
            .Range(0, ZLinkReceiveBatchBudget.MaximumRecords)
            .Select(_ =>
                jobs.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote).AsTask()
            )
            .ToArray();
        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        await WaitUntilAsync(() => hosts.ServerIdentity.IsDraining);
        // The hold has to outlast the time budget of one read batch, which is 1 ms.
        await Task.Delay(50);
        loop.Release();

        // The held read is over its time budget after one record.
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, await FailureKindAsync(requests[0]));
        Assert.All(requests[1..], static request => Assert.False(request.IsCompleted));
        Assert.False(shutdown.IsCompleted);

        jobs.ReleaseReserved(taken);
        foreach (var permit in line)
            (await permit.WaitAsync(Guard)).Dispose();
        foreach (var request in requests[1..])
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, await FailureKindAsync(request));
        Assert.Null(await shutdown.WaitAsync(Guard));
    }

    private void Report(string label, long started, ZLinkDrainForceReason? reason) =>
        output.WriteLine(
            $"SHUTDOWN {label}: {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms, "
                + $"reason {reason?.ToString() ?? "none"}"
        );

    private static async Task<ZLinkFrameworkErrorKind?> FailureKindAsync(Task request) =>
        (
            await Record.ExceptionAsync(() => request.WaitAsync(Guard)) as ZLinkFrameworkException
        )?.Kind;

    // Same steps as the drain coordinator: a shutdown that misses its deadline is forced.
    private static async Task<ZLinkDrainForceReason?> ShutDownAsync(
        ServiceProvider host,
        TimeSpan deadline
    )
    {
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            ZLinkDrainExecutionOperations.Create(
                host.GetRequiredService<ZLinkFrameworkRuntime>(),
                null,
                null
            ),
            new ZLinkLocationOptions()
        );
        var reason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Shutdown,
            deadline,
            CancellationToken.None
        );
        if (reason is { } forced)
            await executor.ForceStopAsync(forced, CancellationToken.None);
        return reason;
    }

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var started = Stopwatch.GetTimestamp();
        while (!predicate())
        {
            if (Stopwatch.GetElapsedTime(started) >= Guard)
                throw new TimeoutException("Condition was not met.");
            await Task.Delay(10).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Stops the ClientServer receive loop between its permits and its first read, which is where
    /// it takes the receive time.
    /// </summary>
    private sealed class ReceiveLoopHold : TimeProvider
    {
        private readonly TaskCompletionSource _held = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly ManualResetEventSlim _released = new(false);
        private int _armed;

        internal Task Held => _held.Task;

        internal void HoldNextRead() => Volatile.Write(ref _armed, 1);

        internal void Release()
        {
            Volatile.Write(ref _armed, 0);
            _released.Set();
        }

        public override DateTimeOffset GetUtcNow()
        {
            if (
                Volatile.Read(ref _armed) != 0
                && Environment.StackTrace.Contains(
                    nameof(ZLinkChannelReceiveLoop.RunClientServerLoop),
                    StringComparison.Ordinal
                )
                && Interlocked.Exchange(ref _armed, 0) != 0
            )
            {
                _held.TrySetResult();
                _released.Wait();
            }
            return base.GetUtcNow();
        }
    }

    /// <summary>A ClientServer client and its server, in two hosts or in one.</summary>
    private sealed class Hosts : IAsyncDisposable
    {
        private readonly ServiceProvider _server;
        private readonly ReceiveLoopHold? _loop;

        private Hosts(
            ServiceProvider server,
            ServiceProvider client,
            WorkProbe probe,
            ZLinkFrameworkComponentState serverState,
            ZLinkFrameworkComponentState clientState,
            ReceiveLoopHold? loop
        )
        {
            _server = server;
            _loop = loop;
            Client = client;
            Probe = probe;
            ClientState = clientState;
            ServerIdentity = serverState
                .ClientServerServerBundles[
                    ZLinkChannelName.FromBoundary(ChannelNameText, nameof(ChannelNameText))
                ]
                .ClientServerServer!;
            Transport = client
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetClientServerClientRuntime(ChannelNameText);
        }

        internal ServiceProvider Client { get; }

        internal WorkProbe Probe { get; }

        internal ZLinkFrameworkComponentState ClientState { get; }

        internal ZLinkClientServerServerIdentity ServerIdentity { get; }

        internal ZLinkClientServerClientRuntime Transport { get; }

        internal static async Task<Hosts> StartAsync(
            int serverWeight = 100,
            long? serverMaximumMessageBytes = null,
            Action? onRequest = null
        )
        {
            var probe = new WorkProbe();
            var server = Build(probe, options => AddServer(options).SetWeight(serverWeight));
            if (serverMaximumMessageBytes is { } maximum)
                server
                    .GetRequiredService<ZLinkFrameworkRegistration>()
                    .Channels[ChannelNameText]
                    .Server!.SocketConfig.MaxMessageSize = maximum;
            var serverState = await StartRuntimeAsync(server);
            var endpoint = server
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.ClientServer, ChannelNameText)
                .Endpoint!;
            var client = Build(
                probe,
                options =>
                    options.AddClientServerChannel(ChannelNameText).Client().Connect(endpoint),
                onRequest
            );
            var clientState = await StartRuntimeAsync(client);
            var hosts = new Hosts(server, client, probe, serverState, clientState, null);
            await WaitUntilAsync(() =>
                hosts.Transport.ReadyCount == 1
                && hosts.Transport.SnapshotConnections().Single().Weight == serverWeight
            );
            return hosts;
        }

        internal static async Task<Hosts> StartInOneHostAsync(ReceiveLoopHold loop)
        {
            var probe = new WorkProbe();
            var host = Build(
                probe,
                options =>
                {
                    AddServer(options);
                    options.AddClientServerChannel(ChannelNameText).Client();
                }
            );
            host.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider = loop;
            var state = await StartRuntimeAsync(host);
            var hosts = new Hosts(host, host, probe, state, state, loop);
            await WaitUntilAsync(() => hosts.Transport.ReadyCount == 1);
            return hosts;
        }

        internal Task<WorkReply> RequestAsync(
            string step,
            TimeSpan timeout,
            CancellationToken cancellationToken = default
        ) => RequestAsync(new WorkRequest(step), timeout, cancellationToken);

        internal Task<WorkReply> RequestAsync(
            WorkRequest request,
            TimeSpan timeout,
            CancellationToken cancellationToken = default
        ) =>
            Client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel(ChannelNameText, request)
                .Timeout(timeout)
                .Async<WorkReply>(cancellationToken)
                .AsTask();

        internal void SetServerWeight(int weight) =>
            _server
                .GetRequiredService<IZLinkRouteMeshRuntimeOptions>()
                .Channel(ChannelNameText)
                .Weight = weight;

        internal ValueTask StopServerAsync() =>
            _server
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .ForceStopAsync(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            Probe.Release();
            _loop?.Release();
            await Client.DisposeAsync();
            await _server.DisposeAsync();
        }

        private static IZLinkClientServerChannelServerBuilder AddServer(
            IZLinkFrameworkOptions options
        ) =>
            options
                .AddClientServerChannel(ChannelNameText)
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<WorkHandler, WorkRequest, WorkReply>();

        private static ServiceProvider Build(
            WorkProbe probe,
            Action<IZLinkFrameworkOptions> configure,
            Action? onRequest = null
        )
        {
            var services = new ServiceCollection();
            services.AddSingleton(probe);
            if (onRequest is not null)
                services.AddSingleton<IZLinkBackendAdapterFactory>(
                    new SingleDealerClientTests.InterceptingDealerAdapterFactory(
                        new ZLinkDotNetBackendAdapterFactory(),
                        static dealer => dealer.ConnectionAttemptsSnapshot(),
                        onRequest: onRequest
                    )
                );
            services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                configure(options);
            });
            return services.BuildServiceProvider();
        }

        private static async Task<ZLinkFrameworkComponentState> StartRuntimeAsync(
            ServiceProvider host
        )
        {
            var runtime = host.GetRequiredService<ZLinkFrameworkRuntime>();
            await runtime.StartAsync(CancellationToken.None);
            return await runtime.EnsureStartedStateAsync(CancellationToken.None);
        }
    }
}
