using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.UnitTests;

public sealed class FrameworkDiagnosticLogTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Host_shutdown_diagnostics_reach_the_provider_after_stop(bool force)
    {
        const string hold = "hold-delivery-during-host-stop";
        var logger = new BlockingDiagnosticLogger<ZLinkFrameworkRuntime>(
            hold,
            static category =>
                category
                    is "Zlink.Framework.Runtime.Host.ZLinkDrainCoordinator"
                        or "Zlink.Framework.Runtime.Host.ZLinkFrameworkMaintenanceRuntime"
        );
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(logger);
        builder.Services.AddZLinkFramework(options =>
            options.DisableImplicitHandlerAutoRegistration()
        );
        using var host = builder.Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        await logger.AssertDeliveredWhileCompletingAsync(
            Task.Run(async () =>
            {
                runtime.LogActorHandoff(hold);
                await logger.WaitUntilBlockedAsync();
                if (force)
                {
                    await host
                        .Services.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                        .ShutdownAfterStartupFailureAsync(ZLinkDrainForceReason.DeadlineExceeded);
                }
                await host.StopAsync();
            })
        );

        Assert.True(runtime.TelemetrySubmission.Current.Retired);
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            logger.Entries,
            entry =>
                entry.Message.Contains(
                    force ? "runtime drain deadline exceeded" : "state=Drained",
                    StringComparison.Ordinal
                )
        );
        if (force)
            Assert.Contains(
                logger.Entries,
                entry => entry.Message.Contains("state=ForceStopping", StringComparison.Ordinal)
            );
        Assert.Contains(
            logger.Entries,
            entry => entry.Message.Contains("termination_changed", StringComparison.Ordinal)
        );
        Assert.All(
            logger.Entries,
            entry => Assert.Equal("ZLink message-flow delivery", entry.Thread)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Runtime_diagnostic_does_not_block_the_reporting_path(bool timer)
    {
        var logger = new BlockingDiagnosticLogger<ZLinkFrameworkRuntime>(
            timer ? "Spot timer handler failed." : "handoff-test"
        );
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.DisableImplicitHandlerAutoRegistration());
        services.AddLogging(builder => builder.AddProvider(logger));
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var failure = new InvalidOperationException("timer failure");
        using var parent = new Activity("diagnostic-test")
            .SetIdFormat(ActivityIdFormat.W3C)
            .Start();
        var operation = Task.Run(() =>
        {
            if (timer)
                runtime.ReportTimerFailure(
                    "source",
                    "spot",
                    false,
                    "timer",
                    GetType(),
                    default,
                    failure,
                    true
                );
            else
                runtime.LogActorHandoff("handoff-test");
        });

        var log = await logger.AssertDeliveredWhileCompletingAsync(operation);
        Assert.Equal(timer ? LogLevel.Error : LogLevel.Information, log.Level);
        Assert.Equal(
            timer ? "Zlink.Framework.SpotTimer" : "Zlink.Framework.ActorHandoff",
            log.Category
        );
        Assert.Same(timer ? failure : null, log.Error);
        Assert.Equal(parent.TraceId, log.TraceId);
        Assert.Equal(parent.SpanId, log.ParentSpanId);
        Assert.Contains(
            timer ? "timer=timer" : "handoff-test",
            log.Message,
            StringComparison.Ordinal
        );
    }

    [Theory]
    [InlineData(LogLevel.Information, 0)]
    [InlineData(LogLevel.Debug, 5)]
    public async Task Ordinary_actor_requests_log_only_at_debug(LogLevel minimum, int logged)
    {
        const string mesh = "actor-request-log";
        var logger = new BlockingDiagnosticLogger<ZLinkFrameworkRuntime>(
            "never blocks",
            static _ => true
        );
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(minimum);
        builder.Logging.AddProvider(logger);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseTestLocationStore();
            options
                .AddRouteMesh(mesh)
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddEntrySpot<LoggedLobby>()
                .AddActorFactory<LoggedActor, LoggedActorFactory>(
                    "logged",
                    static factory => factory.DisableRelocation()
                );
        });
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            await host
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate("actor", "logged")
                .InMesh(mesh)
                .Async();
            var actors = host.Services.GetRequiredService<IZLinkActorClient>();
            await AskAsync();
            MessageFlowDeliveryTests.WaitForDelivery();
            var before = logger.Entries.Count;

            for (var request = 0; request < 5; request++)
                await AskAsync();

            MessageFlowDeliveryTests.WaitForDelivery();
            var entries = logger.Entries.Skip(before).ToArray();
            Assert.DoesNotContain(entries, static entry => entry.Level >= LogLevel.Information);
            // The same requests do reach the log at Debug, so the check above sees their path.
            Assert.Equal(
                logged,
                entries.Count(static entry =>
                    entry.Message.StartsWith("request_reply_direct ", StringComparison.Ordinal)
                )
            );

            async Task AskAsync() =>
                Assert.Equal(
                    "answer",
                    (
                        await actors.RequestToActor("actor", new LoggedAsk()).Async<LoggedAnswer>()
                    ).Text
                );
        }
        finally
        {
            await host.StopAsync();
        }
    }

    public sealed record LoggedAsk;

    public sealed record LoggedAnswer(string Text);

    public sealed class LoggedLobby(IZLinkEntrySpotContext context) : IZLinkEntrySpot<LoggedActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddActorPacket<LoggedHandler, LoggedActor>();

        public ValueTask OnJoinedActorAsync(
            LoggedActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            LoggedActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class LoggedHandler
        : IZLinkEntrySpotActorRequestHandler<LoggedLobby, LoggedActor, LoggedAsk, LoggedAnswer>
    {
        public ValueTask<LoggedAnswer> HandleAsync(
            LoggedLobby spot,
            LoggedActor actor,
            IZLinkMessageContext context,
            LoggedAsk request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new LoggedAnswer("answer"));
    }

    public sealed class LoggedActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class LoggedActorFactory : IZLinkActorFactory<LoggedActor>
    {
        public ValueTask<LoggedActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new LoggedActor(context));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }
}

internal sealed class BlockingDiagnosticLogger<T>(
    string prefix,
    Func<string?, bool>? capture = null
) : ILogger<T>, ILoggerProvider
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly TaskCompletionSource<LogRecord> _entered = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource _release = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal ConcurrentQueue<LogRecord> Entries { get; } = new();

    internal Task WaitUntilBlockedAsync() => _entered.Task.WaitAsync(Timeout);

    internal sealed record LogRecord(
        LogLevel Level,
        EventId EventId,
        string? Category,
        string Message,
        Exception? Error,
        string? Thread,
        ActivityTraceId TraceId,
        ActivitySpanId ParentSpanId
    );

    internal async Task<LogRecord> AssertDeliveredWhileCompletingAsync(Task operation)
    {
        try
        {
            var record = await _entered.Task.WaitAsync(Timeout);
            Assert.Equal("ZLink message-flow delivery", record.Thread);
            await operation.WaitAsync(Timeout);
            return record;
        }
        finally
        {
            _release.TrySetResult();
            await operation.WaitAsync(Timeout);
        }
    }

    public ILogger CreateLogger(string categoryName) => new CategoryLogger(this, categoryName);

    public void Dispose() => _release.TrySetResult();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    ) => Record(logLevel, eventId, null, formatter(state, exception), exception);

    private void Record(
        LogLevel level,
        EventId eventId,
        string? category,
        string message,
        Exception? error
    )
    {
        var blocks = message.StartsWith(prefix, StringComparison.Ordinal);
        if (!blocks && capture?.Invoke(category) != true)
            return;
        var record = new LogRecord(
            level,
            eventId,
            category,
            message,
            error,
            Thread.CurrentThread.Name,
            Activity.Current?.TraceId ?? default,
            Activity.Current?.ParentSpanId ?? default
        );
        Entries.Enqueue(record);
        if (blocks)
        {
            _entered.TrySetResult(record);
            _release.Task.GetAwaiter().GetResult();
        }
    }

    private sealed class CategoryLogger(BlockingDiagnosticLogger<T> owner, string category)
        : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => owner.IsEnabled(logLevel);

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => owner.Record(logLevel, eventId, category, formatter(state, exception), exception);
    }
}
