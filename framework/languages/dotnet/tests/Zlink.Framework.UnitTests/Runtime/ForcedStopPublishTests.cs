using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>Host relocation flow §14: a publish that waits in Core when the forced stop closes.</summary>
public sealed class ForcedStopPublishTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Forced_stop_releases_the_publisher(bool blocked)
    {
        var sendTimeout = TimeSpan.FromSeconds(6);
        var failures = new Failures();
        var port = FreePort();
        using var host = Build(port, sendTimeout, failures);
        await host.StartAsync();
        using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var slow = context.CreateSubSocket();
        slow.Options.ReceiveHighWaterMark = 1;
        slow.Connect($"tcp://127.0.0.1:{port}");
        slow.SetSubscription(string.Empty);
        await Task.Delay(500);

        var fanout = host.Services.GetRequiredService<IZLinkFanoutClient>();
        var payload = new Load(new string('x', 1_000_000));
        long startedAt = Stopwatch.GetTimestamp();
        var published = 0;
        Exception? publishFailure = null;
        var stopPublishing = false;
        var publishing = Task.Factory.StartNew(
            () =>
            {
                try
                {
                    while (!Volatile.Read(ref stopPublishing))
                    {
                        Volatile.Write(ref startedAt, Stopwatch.GetTimestamp());
                        fanout.Publish("events", "load", payload).Submit();
                        Interlocked.Increment(ref published);
                    }
                }
                catch (Exception error)
                {
                    publishFailure = error;
                }
            },
            TaskCreationOptions.LongRunning
        );
        // The publish waits in Core once the slow subscriber fills its queues.
        var setup = Stopwatch.StartNew();
        while (Stopwatch.GetElapsedTime(Volatile.Read(ref startedAt)) < TimeSpan.FromMilliseconds(700))
        {
            Assert.True(setup.Elapsed < Limit, $"setup: no publish waits after {published}");
            Assert.False(publishing.IsCompleted, $"setup: {publishFailure}");
            await Task.Delay(20);
        }
        if (!blocked)
        {
            Volatile.Write(ref stopPublishing, true);
            await publishing.WaitAsync(Limit);
        }

        var clock = Stopwatch.StartNew();
        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromMilliseconds(500))
            .AsTask()
            .WaitAsync(Limit);
        var returnedAt = clock.ElapsedMilliseconds;
        var waiting = !publishing.IsCompleted;
        var addressAtReturn = await RestartAsync(port, sendTimeout);
        Volatile.Write(ref stopPublishing, true);
        await publishing.WaitAsync(Limit);
        await Task.Delay(300);
        var addressAfterPublish = await RestartAsync(port, sendTimeout);
        var facts =
            $"blocked={blocked} returned at {returnedAt} ms {result.Outcome}/{result.Reason}, publish still waiting={waiting}, "
            + $"address at return: {addressAtReturn}, address after the publish: {addressAfterPublish}, "
            + $"publish ended with: {publishFailure?.GetType().Name} {(publishFailure as ZLinkFrameworkException)?.Kind} {publishFailure?.Message}, "
            + $"reported: {string.Join(" | ", failures.Seen)}";
        output.WriteLine($"@@FACT {facts}");
        await host.StopAsync();
        Assert.True(addressAfterPublish == "started", facts);
    }

    private static async Task<string> RestartAsync(int port, TimeSpan sendTimeout)
    {
        using var next = Build(port, sendTimeout, new Failures());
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

    private static IHost Build(int port, TimeSpan sendTimeout, Failures failures)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(failures);
        builder.Services.AddZLinkFramework(options =>
            options
                .AddFanoutChannel("events")
                .EnablePublisher(port)
                .SetNoDrop()
                .SetSendTimeout(sendTimeout)
        );
        return builder.Build();
    }

    public sealed record Load(string Value);

    private sealed class Failures : ILoggerProvider, ILogger
    {
        internal ConcurrentQueue<string> Seen { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            if (logLevel >= LogLevel.Warning)
                Seen.Enqueue($"{formatter(state, exception)} {exception?.GetType().Name}: {exception?.Message}");
        }

        public void Dispose() { }
    }
}
