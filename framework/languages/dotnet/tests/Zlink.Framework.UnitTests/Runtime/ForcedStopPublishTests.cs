using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>Host relocation flow §14: a stop at its deadline ends the publishes in progress.</summary>
public sealed class ForcedStopPublishTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan SendTimeout = TimeSpan.FromSeconds(6);

    [Fact]
    public async Task Publisher_host_force_stop_finishes_with_held_work()
    {
        using var host = Build(0);
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = Task.Run(async () =>
        {
            using var operation = runtime.EnterOperation();
            entered.SetResult();
            await release.Task.WaitAsync(Limit);
        });
        try
        {
            await entered.Task.WaitAsync(Limit);
            var clock = Stopwatch.StartNew();
            await runtime
                .ForceStopAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(3));
            output.WriteLine($"held stop {clock.ElapsedMilliseconds} ms");
            Assert.False(handler.IsCompleted);
        }
        finally
        {
            release.SetResult();
            await handler.WaitAsync(Limit);
        }
        await host.StopAsync();
    }

    [Fact]
    public async Task Publisher_close_joins_admitted_submissions()
    {
        var socket = new CountingSocket();
        var bundle = new ZLinkChannelRuntimeBundle(socket);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var publish = Task.Run(() =>
            bundle.SubmitPublish(
                _ =>
                {
                    entered.SetResult();
                    Assert.True(release.Wait(Limit));
                },
                0
            )
        );
        await entered.Task.WaitAsync(Limit);
        var close = bundle.DisposeAsync().AsTask();
        try
        {
            // The close starts on another thread and refuses submissions from then on.
            var clock = Stopwatch.StartNew();
            Exception? refusal;
            while (
                (refusal = Record.Exception(() => bundle.SubmitPublish(static _ => { }, 0))) is null
            )
            {
                Assert.True(clock.Elapsed < Limit, "The closing bundle accepts submissions.");
                await Task.Delay(1);
            }
            Assert.Equal(
                ZLinkFrameworkErrorKind.ShuttingDown,
                Assert.IsType<ZLinkFrameworkException>(refusal).Kind
            );
            await Assert.ThrowsAsync<TimeoutException>(() =>
                close.WaitAsync(TimeSpan.FromMilliseconds(250))
            );
            Assert.Equal(0, socket.Closes);
        }
        finally
        {
            release.Set();
            await Task.WhenAll(publish, close).WaitAsync(Limit);
        }
        await bundle.DisposeAsync();
        Assert.Equal(1, socket.Closes);
    }

    private sealed class CountingSocket : IAsyncDisposable
    {
        internal int Closes;

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref Closes);
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task Forced_stop_releases_the_publisher()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var slow = context.CreateSubSocket();
        slow.Options.ReceiveHighWaterMark = 1;
        using var reservedPort = TestPortReservation.Acquire();
        var port = reservedPort.Port;
        using var host = Build(port);
        await host.StartAsync();
        Assert.Equal(port, GetListenerPort(host, ZLinkListenerKind.Fanout, "events"));
        var fanout = host.Services.GetRequiredService<IZLinkFanoutClient>();
        var payload = new Load(new string('x', 1_000_000));
        var setup = Stopwatch.StartNew();
        var started = 0;
        var published = 0;
        Task<Exception?>[] publishers = [];
        try
        {
            slow.Connect($"tcp://127.0.0.1:{port}");
            slow.SetSubscription(string.Empty);
            // Several publishers wait at once, so buffer room found late does not end every wait.
            publishers = Enumerable
                .Range(0, 8)
                .Select(_ => Task.Factory.StartNew(Publish, TaskCreationOptions.LongRunning))
                .ToArray();
            // The publishers wait in Core once the slow subscriber fills its queues: all of them
            // started, they published, and then none of them moves on.
            var seen = (Started: 0, Published: 0);
            var still = Stopwatch.StartNew();
            while (
                seen.Started < publishers.Length
                || seen.Published == 0
                || still.Elapsed < TimeSpan.FromMilliseconds(700)
            )
            {
                Assert.True(setup.Elapsed < Limit, $"setup: no publish waits after {seen}");
                Assert.DoesNotContain(publishers, static publisher => publisher.IsCompleted);
                await Task.Delay(20);
                var now = (Volatile.Read(ref started), Volatile.Read(ref published));
                if (now == seen)
                    continue;
                seen = now;
                still.Restart();
            }
            var clock = Stopwatch.StartNew();
            var result = await host
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromMilliseconds(500))
                .AsTask()
                .WaitAsync(Limit);
            var returnedAt = clock.ElapsedMilliseconds;
            var addressAtReturn = await RestartAsync(Build(port));
            var failures = await Task.WhenAll(publishers).WaitAsync(Limit);
            output.WriteLine(
                $"{returnedAt} ms {result.Outcome}/{result.Reason}, "
                    + $"published {seen.Published} then {published - seen.Published}"
            );
            Assert.Equal("started", addressAtReturn);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
            Assert.True(returnedAt < 2500, $"Stop took {returnedAt} ms");
            Assert.All(
                failures,
                static failure =>
                    Assert.Equal(
                        ZLinkFrameworkErrorKind.ShuttingDown,
                        Assert.IsType<ZLinkFrameworkException>(failure).Kind
                    )
            );
        }
        finally
        {
            // A stopped host refuses the next publish, and the send timeout ends a waiting one.
            try
            {
                await host.StopAsync();
            }
            finally
            {
                await Task.WhenAll(publishers);
            }
        }

        Exception? Publish()
        {
            Interlocked.Increment(ref started);
            try
            {
                while (setup.Elapsed < Limit)
                {
                    fanout.Publish("events", "load", payload).Submit();
                    Interlocked.Increment(ref published);
                }
                return null;
            }
            catch (Exception failure)
            {
                return failure;
            }
        }
    }

    [Fact]
    public async Task Forced_stop_closes_the_listener_of_a_late_receive_loop()
    {
        using var reservedPort = TestPortReservation.Acquire();
        var port = reservedPort.Port;
        using var host = BuildServer(port);
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        Assert.Equal(port, GetListenerPort(host, ZLinkListenerKind.ClientServer, "work"));
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        var bundle = Assert.Single(state.ClientServerServerBundles).Value;
        var router = (IRouterSocket)bundle.Socket;
        var reported = new ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += reported.Enqueue;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        // The receive loop closes its socket after the reply in progress left.
        var reply = Task.Run(() =>
            bundle.ReplyGate.TryInvoke(() =>
            {
                entered.SetResult();
                Assert.True(release.Wait(Limit));
            })
        );
        var stop = Task.FromResult<Exception?>(null);
        try
        {
            await entered.Task.WaitAsync(Limit);
            // The deadline of this stop has passed, so the runner stop does not wait for the loop.
            stop = Record.ExceptionAsync(() =>
                runtime.ForceStopAsync(new CancellationToken(canceled: true)).AsTask()
            );
            var clock = Stopwatch.StartNew();
            while (bundle.ReplyGate.TryInvoke(static () => { }))
            {
                Assert.True(clock.Elapsed < Limit, "The receive loop does not end.");
                await Task.Delay(1);
            }
            // Core refuses the options of a socket once its context is signaled. The loop returns
            // after that signal when the stop sends it without waiting for the loop.
            clock.Restart();
            var signaled = false;
            while (!signaled && clock.Elapsed < TimeSpan.FromMilliseconds(500))
            {
                await Task.Delay(5);
                signaled = Record.Exception(() => router.Options.Linger) is not null;
            }
            release.Set();
            var stopFailure = await stop.WaitAsync(Limit);
            var addressAtReturn = await RestartAsync(BuildServer(port));
            var failures = reported.Where(static error => error is not OperationCanceledException);
            output.WriteLine(
                $"signaled {signaled}, stop {stopFailure?.GetType().Name ?? "completed"}, "
                    + $"address {addressAtReturn}, reported {string.Join(" | ", reported)}"
            );
            Assert.Empty(failures);
            Assert.Equal("started", addressAtReturn);
        }
        finally
        {
            release.Set();
            await Task.WhenAll(reply, stop).WaitAsync(Limit);
            await host.StopAsync();
        }
    }

    private static async Task<string> RestartAsync(IHost next)
    {
        using (next)
        {
            try
            {
                await next.StartAsync().WaitAsync(Limit);
                await next.StopAsync().WaitAsync(Limit);
                return "started";
            }
            catch (Exception error)
            {
                return $"{error.GetType().Name}: {error.Message}";
            }
        }
    }

    private static int GetListenerPort(IHost host, ZLinkListenerKind kind, string name) =>
        new Uri(
            host.Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetListenerStatus(kind, name)
                .Endpoint
        ).Port;

    private static IHost Build(int port)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
            options
                .AddFanoutChannel("events")
                .EnablePublisher(port)
                .SetNoDrop()
                .SetSendTimeout(SendTimeout)
        );
        return builder.Build();
    }

    private static IHost BuildServer(int port)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .AddRequestHandler<EchoHandler, Load, Load>();
        });
        return builder.Build();
    }

    public sealed record Load(string Value);

    private sealed class EchoHandler : IZLinkRequestHandler<Load, Load>
    {
        public ValueTask<Load> HandleAsync(
            Load request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(request);
    }
}
