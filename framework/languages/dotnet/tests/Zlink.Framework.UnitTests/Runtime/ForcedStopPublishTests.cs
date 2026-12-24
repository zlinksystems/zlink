using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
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
        using var host = Build(FreePort());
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
        var port = FreePort();
        using var host = Build(port);
        await host.StartAsync();
        using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var slow = context.CreateSubSocket();
        slow.Options.ReceiveHighWaterMark = 1;
        slow.Connect($"tcp://127.0.0.1:{port}");
        slow.SetSubscription(string.Empty);

        var fanout = host.Services.GetRequiredService<IZLinkFanoutClient>();
        var payload = new Load(new string('x', 1_000_000));
        var setup = Stopwatch.StartNew();
        var progressedAt = Stopwatch.GetTimestamp();
        var published = 0;
        // Several publishers wait at once, so buffer room found late does not end every wait.
        var publishers = Enumerable
            .Range(0, 8)
            .Select(_ => Task.Factory.StartNew(Publish, TaskCreationOptions.LongRunning))
            .ToArray();
        // The publishers wait in Core once the slow subscriber fills its queues.
        while (
            Stopwatch.GetElapsedTime(Volatile.Read(ref progressedAt))
            < TimeSpan.FromMilliseconds(700)
        )
        {
            Assert.True(setup.Elapsed < Limit, $"setup: no publish waits after {published}");
            Assert.DoesNotContain(publishers, static publisher => publisher.IsCompleted);
            await Task.Delay(20);
        }
        var publishedAtStop = Volatile.Read(ref published);
        var clock = Stopwatch.StartNew();
        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromMilliseconds(500))
            .AsTask()
            .WaitAsync(Limit);
        var returnedAt = clock.ElapsedMilliseconds;
        var addressAtReturn = await RestartAsync(port);
        var failures = await Task.WhenAll(publishers).WaitAsync(Limit);
        await host.StopAsync();
        output.WriteLine(
            $"{returnedAt} ms {result.Outcome}/{result.Reason}, "
                + $"published {publishedAtStop} then {published - publishedAtStop}"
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

        Exception? Publish()
        {
            try
            {
                while (setup.Elapsed < Limit)
                {
                    fanout.Publish("events", "load", payload).Submit();
                    Interlocked.Increment(ref published);
                    Volatile.Write(ref progressedAt, Stopwatch.GetTimestamp());
                }
                return null;
            }
            catch (Exception failure)
            {
                return failure;
            }
        }
    }

    private static async Task<string> RestartAsync(int port)
    {
        using var next = Build(port);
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

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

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

    public sealed record Load(string Value);
}
