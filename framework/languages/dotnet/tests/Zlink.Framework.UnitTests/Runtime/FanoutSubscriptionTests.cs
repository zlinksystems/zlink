using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class FanoutSubscriptionTests
{
    [Fact]
    public async Task AutomaticSubscribers_StartNextHandlerBeforePriorTerminal()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var probe = new FanoutConcurrencyProbe();
        using var first = CreateConcurrencyHost(store, probe, time, publisher: true);
        using var second = CreateConcurrencyHost(store, probe, time, publisher: true);
        using var subscriber = CreateConcurrencyHost(store, probe, time, publisher: false);
        await first.StartAsync();
        await second.StartAsync();
        await subscriber.StartAsync();
        Task? stop = null;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await WaitUntilReadyAsync(subscriber, time, publisherCount: 2);

            await first
                .Services.GetRequiredService<IZLinkFanoutClient>()
                .Publish("events", new FanoutSubscriptionEvent("first"))
                .Async();
            await probe.FirstStarted.Task.WaitAsync(timeout.Token);
            await second
                .Services.GetRequiredService<IZLinkFanoutClient>()
                .Publish("events", new FanoutSubscriptionEvent("second"))
                .Async();
            await probe.SecondCompleted.Task.WaitAsync(timeout.Token);
            Assert.Equal(new[] { "first", "second" }, probe.Starts.ToArray());
            Assert.Equal(new[] { "second" }, probe.Completions.ToArray());
            Assert.DoesNotContain("first", probe.DisposedScopes);
            stop = subscriber.StopAsync();
            Assert.False(stop.IsCompleted);
            probe.ReleaseFirst.TrySetResult();
            await stop.WaitAsync(timeout.Token);
            Assert.Equal(new[] { "second", "first" }, probe.Completions.ToArray());
            Assert.Equal(new[] { "first", "second" }, probe.DisposedScopes.Order().ToArray());
        }
        finally
        {
            probe.ReleaseFirst.TrySetResult();
            await (stop ?? subscriber.StopAsync());
            await second.StopAsync();
            await first.StopAsync();
        }
    }

    private static IHost CreateConcurrencyHost(
        ZLinkInMemoryLocationStore store,
        FanoutConcurrencyProbe probe,
        TimeProvider time,
        bool publisher
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddScoped<FanoutTurnScope>();
        builder.Services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            options.AddLocationStore(store);
            var channel = options.AddFanoutChannel("events");
            if (publisher)
                channel.EnablePublisher();
            else
                channel
                    .EnableSubscriber()
                    .AddHandler<FanoutConcurrencyHandler, FanoutSubscriptionEvent>();
        });
        return builder.Build();
    }

    private sealed class FanoutConcurrencyProbe
    {
        internal ConcurrentQueue<string> Starts { get; } = new();
        internal ConcurrentQueue<string> Completions { get; } = new();
        internal ConcurrentQueue<string> DisposedScopes { get; } = new();
        internal TaskCompletionSource SecondCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource FirstStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class FanoutTurnScope(FanoutConcurrencyProbe probe) : IDisposable
    {
        internal string Value { get; set; } = "unset";
        internal bool Disposed { get; private set; }

        public void Dispose()
        {
            Assert.False(Disposed);
            Disposed = true;
            probe.DisposedScopes.Enqueue(Value);
        }
    }

    private sealed class FanoutConcurrencyHandler(
        FanoutConcurrencyProbe probe,
        FanoutTurnScope scope
    ) : IZLinkFanoutHandler<FanoutSubscriptionEvent>
    {
        public async ValueTask HandleAsync(
            FanoutSubscriptionEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            scope.Value = message.Value;
            probe.Starts.Enqueue(message.Value);
            Assert.False(scope.Disposed);
            if (message.Value == "first")
            {
                probe.FirstStarted.TrySetResult();
                await probe.ReleaseFirst.Task;
            }
            else
                probe.SecondStarted.TrySetResult();
            Assert.False(scope.Disposed);
            probe.Completions.Enqueue(message.Value);
            if (message.Value == "second")
                probe.SecondCompleted.TrySetResult();
        }
    }

    [Fact]
    public async Task HandlerContext_PreservesChannelTopicAndPacketName_WithoutUsingTopicForSelection()
    {
        var probe = new FanoutSubscriptionProbe("implicit");
        var time = new ControllableTimeProvider();
        using var host = CreateHost(probe, time, static _ => { });

        await host.StartAsync();
        try
        {
            await WaitUntilReadyAsync(host, time);
            var client = host.Services.GetRequiredService<IZLinkFanoutClient>();

            await client
                .Publish("events", "custom.topic", new FanoutSubscriptionEvent("explicit"))
                .Async();
            await client.Publish("events", new FanoutSubscriptionEvent("implicit")).Async();
            await probe.TerminalReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Collection(
                probe.Deliveries,
                explicitDelivery =>
                {
                    Assert.Equal("explicit", explicitDelivery.Value);
                    Assert.Equal("events", explicitDelivery.ChannelName);
                    Assert.Equal("custom.topic", explicitDelivery.Topic);
                    Assert.Equal(nameof(FanoutSubscriptionEvent), explicitDelivery.PacketName);
                    Assert.Empty(explicitDelivery.Metadata);
                },
                implicitDelivery =>
                {
                    Assert.Equal("implicit", implicitDelivery.Value);
                    Assert.Equal("events", implicitDelivery.ChannelName);
                    Assert.Equal(nameof(FanoutSubscriptionEvent), implicitDelivery.Topic);
                    Assert.Equal(nameof(FanoutSubscriptionEvent), implicitDelivery.PacketName);
                    Assert.Empty(implicitDelivery.Metadata);
                }
            );
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Subscriber_WithoutTopics_ReceivesEveryApplicationTopic()
    {
        var probe = new FanoutSubscriptionProbe("inventory.changed");
        var time = new ControllableTimeProvider();
        using var host = CreateHost(probe, time, static _ => { });

        await host.StartAsync();
        try
        {
            await WaitUntilReadyAsync(host, time);
            var client = host.Services.GetRequiredService<IZLinkFanoutClient>();

            await client
                .Publish("events", "order.created", new FanoutSubscriptionEvent("order.created"))
                .Async();
            await client
                .Publish(
                    "events",
                    "inventory.changed",
                    new FanoutSubscriptionEvent("inventory.changed")
                )
                .Async();
            await probe.TerminalReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(["order.created", "inventory.changed"], probe.Values);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Subscriber_WithOrderTopic_ReceivesPrefixAndExcludesPayment()
    {
        var probe = new FanoutSubscriptionProbe("order.created");
        var time = new ControllableTimeProvider();
        using var host = CreateHost(probe, time, static fanout => fanout.Subscribe("order"));

        await host.StartAsync();
        try
        {
            await WaitUntilReadyAsync(host, time);
            var client = host.Services.GetRequiredService<IZLinkFanoutClient>();

            await client
                .Publish("events", "payment", new FanoutSubscriptionEvent("payment"))
                .Async();
            await client
                .Publish("events", "order.created", new FanoutSubscriptionEvent("order.created"))
                .Async();
            await probe.TerminalReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(["order.created"], probe.Values);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Subscriber_ReceivesEventOverReceiveHwm_AndLaterEvents_ExactlyOnce()
    {
        // Only the subscriber host gets a small HWM budget. The large event exceeds the receive
        // HWM of its connection but stays below the default send HWM of the publisher.
        const int subscriberHwmBudget = 128 * 1024;
        string[] events =
        [
            "first",
            "before-1",
            "before-2",
            "before-3",
            new string('x', 2 * subscriberHwmBudget),
            "after-1",
            "after-2",
            "after-3",
        ];
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var gate = new FanoutFilterGate();
        var probe = new FanoutSubscriptionProbe(expectedCount: events.Length);
        using var publisher = CreateStoreHost(
            store,
            time,
            static options => options.AddFanoutChannel("events").EnablePublisher().SetNoDrop()
        );
        using var subscriber = CreateStoreHost(
            store,
            time,
            static options =>
            {
                var inbound = options.ConfigureInboundDispatch();
                inbound.CoreHwmBudgetBytes = subscriberHwmBudget;
                // The held event keeps the only permit, so later events stay in the socket.
                inbound.MaxQueuedApplicationJobs = 1;
                options.UseFilter<FanoutGateFilter>();
                options
                    .AddFanoutChannel("events")
                    .EnableSubscriber()
                    .AddHandler<FanoutSubscriptionHandler, FanoutSubscriptionEvent>();
            },
            services => services.AddSingleton(gate).AddSingleton(probe)
        );
        await publisher.StartAsync();
        await subscriber.StartAsync();
        try
        {
            await WaitUntilReadyAsync(subscriber, time);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var client = publisher.Services.GetRequiredService<IZLinkFanoutClient>();
            await client.Publish("events", new FanoutSubscriptionEvent(events[0])).Async();
            await gate.Held.Task.WaitAsync(timeout.Token);
            foreach (var value in events[1..])
                await client.Publish("events", new FanoutSubscriptionEvent(value)).Async();

            // Bytes of an unfinished message show that the large event reached the full queue.
            var runtime = subscriber.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            while (runtime.Status.Capacity.CoreHwm.ProvisionalAccountedBytes == 0)
                await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);

            gate.Release.TrySetResult();
            await probe.TerminalReceived.Task.WaitAsync(timeout.Token);
        }
        finally
        {
            gate.Release.TrySetResult();
            await subscriber.StopAsync();
            await publisher.StopAsync();
        }

        // Interaction Model §6 (Classic Fanout) does not guarantee handler recording order.
        Assert.Equal(
            events.Order(StringComparer.Ordinal),
            probe.Values.Order(StringComparer.Ordinal)
        );
    }

    [Fact]
    public async Task RestrictedSubscriber_BecomesReadyWithoutApplicationEvents()
    {
        var probe = new FanoutSubscriptionProbe("unused");
        var time = new ControllableTimeProvider();
        using var host = CreateHost(probe, time, static fanout => fanout.Subscribe("order"));

        await host.StartAsync();
        try
        {
            await WaitUntilReadyAsync(host, time);

            var status = host
                .Services.GetRequiredService<IZLinkFanoutRuntime>()
                .GetStatus("events");
            Assert.True(status.IsReady);
            Assert.Equal(1, status.ReadyPublisherCount);
            Assert.Empty(probe.Values);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public void PublicTopicApis_RejectBeaconPrefixAndAllowNeighbors()
    {
        var registration = new ZLinkChannelRegistration
        {
            ChannelName = "events",
            AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
        };
        IZLinkFanoutChannelBuilder builder = new ZLinkFanoutChannelBuilder(registration);
        IZLinkFanoutClient client = new ZLinkFanoutClient(null!, new ZLinkFrameworkRegistration());
        var reserved = new[]
        {
            ZLinkFanoutLivenessProtocol.Topic,
            ZLinkFanoutLivenessProtocol.Topic + "\0",
        };
        var allowed = new[]
        {
            ZLinkFanoutLivenessProtocol.Topic[..^1],
            ZLinkFanoutLivenessProtocol.Topic[..^1] + "2",
        };

        foreach (var topic in reserved)
        {
            Assert.Throws<ArgumentException>(() => builder.Subscribe(topic));
            Assert.Throws<ArgumentException>(() =>
                client.Publish("events", topic, new FanoutSubscriptionEvent("reserved"))
            );
        }

        foreach (var topic in allowed)
        {
            Assert.Same(builder, builder.Subscribe(topic));
            Assert.NotNull(client.Publish("events", topic, new FanoutSubscriptionEvent("allowed")));
        }
    }

    [Fact]
    public async Task DuplicateTopicRegistration_HasSingleSubscriptionSemantics()
    {
        var probe = new FanoutSubscriptionProbe("order.completed");
        var time = new ControllableTimeProvider();
        using var host = CreateHost(
            probe,
            time,
            static fanout => fanout.Subscribe("order").Subscribe("order")
        );
        var subscriber = host
            .Services.GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["events"]
            .Subscriber!;
        Assert.Equal("order", Assert.Single(subscriber.Topics));

        await host.StartAsync();
        try
        {
            await WaitUntilReadyAsync(host, time);
            var client = host.Services.GetRequiredService<IZLinkFanoutClient>();

            await client
                .Publish("events", "payment", new FanoutSubscriptionEvent("payment"))
                .Async();
            await client
                .Publish(
                    "events",
                    "order.completed",
                    new FanoutSubscriptionEvent("order.completed")
                )
                .Async();
            await probe.TerminalReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(["order.completed"], probe.Values);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ManualSubscriber_AppliesApplicationAndBeaconTopics()
    {
        var registration = new ZLinkFrameworkRegistration();
        var channel = new ZLinkChannelRegistration
        {
            ChannelName = "events",
            AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
            Subscriber = new ZLinkChannelSubscriberCapabilityRegistration(),
        };
        channel.Subscriber.Topics.Add("order");
        registration.Channels.Add(channel.ChannelName, channel);
        await using var services = new ServiceCollection().BuildServiceProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        var state = new ZLinkFrameworkComponentState(
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext(),
            registration,
            services,
            errors,
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords()
        );
        await using (state)
        await using (
            var bundle = await new ZLinkChannelBundleFactory(
                registration
            ).CreateSubscriberBundleAsync(state, "events", channel)
        )
        {
            var subscriber = Assert.IsAssignableFrom<ISubSocket>(bundle.Socket);
            var filters = Enumerable
                .Range(0, 3)
                .Select(subscriber.SubscriptionAt)
                .TakeWhile(static entry => entry is not null)
                .Select(static entry => entry!.Filter)
                .ToHashSet(StringComparer.Ordinal);

            Assert.True(
                filters.SetEquals(
                    new HashSet<string>(StringComparer.Ordinal)
                    {
                        "order",
                        ZLinkFanoutLivenessProtocol.Topic,
                    }
                )
            );
        }
    }

    private static IHost CreateHost(
        FanoutSubscriptionProbe probe,
        TimeProvider time,
        Action<IZLinkFanoutChannelBuilder> configureSubscriber
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            options.UseTestLocationStore();
            var fanout = options.AddFanoutChannel("events").EnablePublisher().EnableSubscriber();
            configureSubscriber(fanout);
            fanout.AddHandler<FanoutSubscriptionHandler, FanoutSubscriptionEvent>();
        });
        return builder.Build();
    }

    private static IHost CreateStoreHost(
        ZLinkInMemoryLocationStore store,
        TimeProvider time,
        Action<IZLinkFrameworkOptions> configure,
        Action<IServiceCollection>? configureServices = null
    )
    {
        var builder = Host.CreateApplicationBuilder();
        configureServices?.Invoke(builder.Services);
        builder.Services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            options.AddLocationStore(store);
            configure(options);
        });
        return builder.Build();
    }

    private sealed class FanoutFilterGate
    {
        public TaskCompletionSource Held { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class FanoutGateFilter(FanoutFilterGate gate) : IZLinkHandlerFilter
    {
        public async ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        )
        {
            gate.Held.TrySetResult();
            await gate.Release.Task;
            await next();
        }
    }

    // The first beacon that a publisher sends after the subscription reached it makes the
    // connection ready. A beacon that left earlier is lost, so the next interval sends another.
    private static async Task WaitUntilReadyAsync(
        IHost host,
        ControllableTimeProvider time,
        int publisherCount = 1
    )
    {
        var runtime = host.Services.GetRequiredService<IZLinkFanoutRuntime>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        for (var poll = 0; !IsReady(); poll++)
        {
            if (poll % 25 == 0)
                time.Advance(ZLinkFanoutLivenessProtocol.BeaconInterval);
            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
        }

        bool IsReady() =>
            runtime.GetStatus("events") is { IsReady: true } status
            && status.ReadyPublisherCount == publisherCount;
    }

    private sealed record FanoutSubscriptionEvent(string Value);

    private sealed class FanoutSubscriptionHandler(FanoutSubscriptionProbe probe)
        : IZLinkFanoutHandler<FanoutSubscriptionEvent>
    {
        public ValueTask HandleAsync(
            FanoutSubscriptionEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.Record(message.Value, context);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FanoutSubscriptionProbe(
        string? terminalValue = null,
        int? expectedCount = null
    )
    {
        private readonly ConcurrentQueue<string> _values = new();

        public TaskCompletionSource TerminalReceived { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<string> Values => _values.ToArray();

        public IReadOnlyList<FanoutDelivery> Deliveries => _deliveries.ToArray();

        private readonly ConcurrentQueue<FanoutDelivery> _deliveries = new();

        public void Record(string value, ZLinkPublishMessageContext context)
        {
            _values.Enqueue(value);
            _deliveries.Enqueue(
                new FanoutDelivery(
                    value,
                    context.ChannelName,
                    context.Topic,
                    context.PacketName,
                    context.Metadata.Values
                )
            );
            if (
                string.Equals(value, terminalValue, StringComparison.Ordinal)
                || (expectedCount.HasValue && _values.Count >= expectedCount.Value)
            )
                TerminalReceived.TrySetResult();
        }
    }

    private sealed record FanoutDelivery(
        string Value,
        string? ChannelName,
        string Topic,
        string PacketName,
        IReadOnlyDictionary<string, string> Metadata
    );
}
