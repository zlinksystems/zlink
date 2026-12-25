using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class FanoutAutomaticDiscoveryTests : RegistrationValidationSupport
{
    [Fact]
    public void Builder_SeparatesAutomaticAndManualSubscriberModes()
    {
        var withoutStore = new ServiceCollection();
        var missingStore = Assert.Throws<ZLinkConfigurationException>(() =>
            withoutStore.AddZLinkFramework(options =>
            {
                options
                    .AddFanoutChannel("events")
                    .EnableSubscriber()
                    .AddHandler<TestPublishHandler, TestPublishedEvent>();
            })
        );
        Assert.Contains("requires a location store", missingStore.Message);

        var mixed = new ServiceCollection();
        var mixedMode = Assert.Throws<ZLinkConfigurationException>(() =>
            mixed.AddZLinkFramework(options =>
            {
                options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
                options
                    .AddFanoutChannel("events")
                    .EnableSubscriber()
                    .Connect("tcp://127.0.0.1:7001")
                    .AddHandler<TestPublishHandler, TestPublishedEvent>();
            })
        );
        Assert.Contains("cannot combine automatic and manual", mixedMode.Message);
    }

    [Fact]
    public void SubscriberConnections_OwnsOnlyManualEndpointSet()
    {
        var services = new ServiceCollection();
        IZLinkEndpointConnections? connections = null;

        services.AddZLinkFramework(options =>
        {
            var fanout = options.AddFanoutChannel("events");
            fanout
                .Connect("tcp://127.0.0.1:7001")
                .AddHandler<TestPublishHandler, TestPublishedEvent>();
            connections = fanout.SubscriberConnections;
        });

        Assert.NotNull(connections);
        Assert.Equal(["tcp://127.0.0.1:7001"], connections.ListConnections());
        connections.Connect("tcp://127.0.0.1:7002");
        Assert.Equal(2, connections.ListConnections().Count);
        connections.Disconnect("tcp://127.0.0.1:7001");
        Assert.Equal(["tcp://127.0.0.1:7002"], connections.ListConnections());
    }

    [Fact]
    public async Task InMemoryStore_FencesAndListsDedicatedPublisherRows()
    {
        var store = new ZLinkInMemoryLocationStore();
        var claim = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("owner-a", TimeSpan.FromMinutes(1))
        );
        var owner = claim.Token;
        var descriptor = new ZLinkFanoutPublisherDescriptor(
            "events",
            RoutingId.From("publisher-a"),
            7,
            1,
            "tcp://127.0.0.1:7001",
            ZLinkFrameworkRuntimeState.Serving,
            "plaintext",
            owner.OwnerId,
            owner.LeaseGeneration,
            default
        );

        var stored = await store.UpdateFanoutPublisherAsync(
            descriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, stored.Status);
        var page = await store.ListFanoutPublishersAsync("events", new ZLinkPageRequest(10));
        var row = Assert.Single(page.Items);
        Assert.Equal(descriptor.PublisherRid, row.PublisherRid);
        Assert.Equal(descriptor.LifecycleGeneration, row.LifecycleGeneration);

        var staleRenew = await store.UpdateFanoutPublisherAsync(
            descriptor with
            {
                DescriptorRevision = 1,
            },
            ZLinkLocationWriteIntent.Renew
        );
        Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, staleRenew.Status);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await store.RemoveFanoutPublisherAsync(
                new ZLinkFanoutPublisherDescriptorKey(
                    descriptor.ChannelName,
                    descriptor.PublisherRid
                ),
                owner
            )
        );
    }

    [Fact]
    public void RuntimeSnapshot_RejectsManualChannelAndPreservesIdentity()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "automatic",
            new ZLinkChannelRegistration
            {
                ChannelName = "automatic",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        registration.Channels.Add(
            "manual",
            new ZLinkChannelRegistration
            {
                ChannelName = "manual",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration(),
            }
        );
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        var runtime = new ZLinkFanoutRuntimeService(registration, hostLifecycle);
        var entry = new ZLinkFanoutPublisherConnectionSnapshot(
            RoutingId.From("publisher-a"),
            9,
            3,
            "tcp://127.0.0.1:7001",
            true,
            false,
            ZLinkFanoutPublisherConnectionState.Connecting,
            null
        );

        runtime.RecordSnapshot(
            "automatic",
            [entry],
            new ZLinkLocationRuntimeSnapshot("healthy", DateTimeOffset.UtcNow, null)
        );

        var snapshot = runtime.GetStatus("automatic");
        Assert.Equal(0, snapshot.ReadyPublisherCount);
        Assert.Equal(ZLinkPeerState.Connecting, Assert.Single(snapshot.Publishers).State);
        Assert.Throws<ZLinkConfigurationException>(() => runtime.GetStatus("manual"));

        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Relocating);
        var relocating = runtime.GetStatus("automatic");
        Assert.False(relocating.IsReady);
        Assert.Equal(ZLinkTopologyState.Stopping, relocating.State);
    }

    [Fact]
    public void PublisherUnavailableReasonFollowsPeerState()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "automatic",
            new ZLinkChannelRegistration
            {
                ChannelName = "automatic",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        using var runtime = new ZLinkFanoutRuntimeService(registration);
        foreach (
            var (state, expectedState, expectedReason) in new[]
            {
                (
                    ZLinkFanoutPublisherConnectionState.Disconnected,
                    ZLinkPeerState.NotConnected,
                    ZLinkTopologyReason.NoReadyPeer
                ),
                (
                    ZLinkFanoutPublisherConnectionState.ExcludedDraining,
                    ZLinkPeerState.Draining,
                    ZLinkTopologyReason.Draining
                ),
            }
        )
        {
            runtime.RecordSnapshot(
                "automatic",
                [
                    new ZLinkFanoutPublisherConnectionSnapshot(
                        RoutingId.From("publisher-a"),
                        1,
                        1,
                        "inproc://publisher-a",
                        false,
                        false,
                        state,
                        null
                    ),
                ],
                new ZLinkLocationRuntimeSnapshot(
                    ZLinkLocationRuntimeSnapshot.ReadyState,
                    null,
                    null
                )
            );

            var publisher = Assert.Single(runtime.GetStatus("automatic").Publishers);
            Assert.Equal(expectedState, publisher.State);
            Assert.Equal(expectedReason, publisher.UnavailableReason);
        }
    }

    [Fact]
    public void MultiplePublisherChangesAdvanceSequenceOncePerStatus()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "automatic",
            new ZLinkChannelRegistration
            {
                ChannelName = "automatic",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        using var runtime = new ZLinkFanoutRuntimeService(registration);
        var before = runtime.GetStatus("automatic");
        var first = new ZLinkFanoutPublisherConnectionSnapshot(
            RoutingId.From("publisher-a"),
            1,
            1,
            "inproc://publisher-a",
            true,
            true,
            ZLinkFanoutPublisherConnectionState.Ready,
            null
        );
        var second = first with { PublisherRid = RoutingId.From("publisher-b") };
        var location = new ZLinkLocationRuntimeSnapshot(
            ZLinkLocationRuntimeSnapshot.ReadyState,
            null,
            null
        );

        runtime.RecordSnapshot("automatic", [first, second], location);
        var added = runtime.GetStatus("automatic");
        Assert.Equal(before.Sequence + 1, added.Sequence);
        runtime.RecordSnapshot("automatic", [second, first], location);
        Assert.Equal(added.Sequence, runtime.GetStatus("automatic").Sequence);
        runtime.RecordSnapshot("automatic", [], location);
        Assert.Equal(added.Sequence + 1, runtime.GetStatus("automatic").Sequence);
    }

    [Fact]
    public async Task RuntimeObserverStartsWithCurrentStatusWithoutFurtherChanges()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "automatic",
            new ZLinkChannelRegistration
            {
                ChannelName = "automatic",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        using var runtime = new ZLinkFanoutRuntimeService(registration, hostLifecycle);
        runtime.RecordSnapshot(
            "automatic",
            [],
            new ZLinkLocationRuntimeSnapshot("ready", null, null)
        );
        var current = runtime.GetStatus("automatic");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = runtime
            .ObserveAsync("automatic", timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(current.Sequence, observer.Current.Status.Sequence);
        Assert.Equal(current.State, observer.Current.Status.State);
        Assert.Equal(current.Publishers, observer.Current.Status.Publishers);
        Assert.Equal(new ZLinkObservationLoss(0, 0), observer.Current.Loss);
    }

    [Fact]
    public async Task RuntimeObserverCoalescesPeerRemovalAndReplacementWithinChannelSource()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "automatic",
            new ZLinkChannelRegistration
            {
                ChannelName = "automatic",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        using var runtime = new ZLinkFanoutRuntimeService(registration, hostLifecycle);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = runtime
            .ObserveAsync("automatic", timeout.Token)
            .GetAsyncEnumerator(timeout.Token);
        Assert.True(await observer.MoveNextAsync());
        Assert.Empty(observer.Current.Status.Publishers);
        var pendingInitial = observer.MoveNextAsync().AsTask();
        var location = new ZLinkLocationRuntimeSnapshot("unknown", null, null);
        var source = new ZLinkFanoutPublisherConnectionSnapshot(
            RoutingId.From("publisher-a"),
            9,
            1,
            "tcp://127.0.0.1:7001",
            ConnectionIntent: true,
            Ready: false,
            ZLinkFanoutPublisherConnectionState.Connecting,
            LastFailure: null
        );

        runtime.RecordSnapshot("automatic", [source], location);
        Assert.True(await pendingInitial.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(
            ZLinkPeerState.Connecting,
            Assert.Single(observer.Current.Status.Publishers).State
        );

        runtime.RecordSnapshot("automatic", [], location);
        runtime.RecordSnapshot(
            "automatic",
            [
                source with
                {
                    DescriptorRevision = 2,
                    Ready = true,
                    State = ZLinkFanoutPublisherConnectionState.Ready,
                },
            ],
            location
        );

        Assert.True(await observer.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(ZLinkPeerState.Ready, Assert.Single(observer.Current.Status.Publishers).State);
        Assert.Equal(1UL, observer.Current.Loss.CoalescedCount);

        var pendingRestart = observer.MoveNextAsync().AsTask();
        runtime.RecordSnapshot(
            "automatic",
            [
                source with
                {
                    DescriptorRevision = 3,
                    State = ZLinkFanoutPublisherConnectionState.Reconnecting,
                },
            ],
            location
        );
        Assert.True(await pendingRestart.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(
            ZLinkPeerState.Connecting,
            Assert.Single(observer.Current.Status.Publishers).State
        );
    }

    [Fact]
    public void LivenessProtocol_RecognizesOnlyExactTopicAndPayload()
    {
        using var valid = Message.From(ZLinkFanoutLivenessProtocol.Payload);
        using var invalid = Message.From([0x5A, 0x46, 0x01, 0x02]);

        Assert.True(
            ZLinkFanoutLivenessProtocol.IsValidBeacon(ZLinkFanoutLivenessProtocol.Topic, [valid])
        );
        Assert.False(
            ZLinkFanoutLivenessProtocol.IsValidBeacon(ZLinkFanoutLivenessProtocol.Topic, [invalid])
        );
        Assert.False(
            ZLinkFanoutLivenessProtocol.IsValidBeacon(
                ZLinkFanoutLivenessProtocol.Topic,
                [valid, invalid]
            )
        );

        Assert.False(ZLinkFanoutLivenessProtocol.IsInboundTimedOut(TimeSpan.FromSeconds(14.999)));
        Assert.True(ZLinkFanoutLivenessProtocol.IsInboundTimedOut(TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public void LivenessProtocol_ReservesTopicPrefixForApplicationUse()
    {
        Assert.True(
            ZLinkFanoutLivenessProtocol.IsReservedApplicationTopic(
                ZLinkFanoutLivenessProtocol.Topic
            )
        );
        Assert.True(
            ZLinkFanoutLivenessProtocol.IsReservedApplicationTopic(
                ZLinkFanoutLivenessProtocol.Topic + "\0"
            )
        );
        Assert.False(
            ZLinkFanoutLivenessProtocol.IsReservedApplicationTopic(
                ZLinkFanoutLivenessProtocol.Topic[..^1]
            )
        );
        Assert.False(
            ZLinkFanoutLivenessProtocol.IsReservedApplicationTopic(
                ZLinkFanoutLivenessProtocol.Topic[..^1] + "2"
            )
        );
    }

    [Fact]
    public async Task AutomaticRuntime_OwnsOneSocketPerPublisherIdentity()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Channels.Add(
            "events",
            new ZLinkChannelRegistration
            {
                ChannelName = "events",
                AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                {
                    AutomaticDiscoveryEnabled = true,
                },
            }
        );
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        hostLifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
        var monitoring = new ZLinkFanoutRuntimeService(registration, hostLifecycle);
        var factory = new ZLinkDotNetBackendAdapterFactory();
        using var failureSink = new ZLinkRuntimeErrorSink();
        await using var context = factory.CreateRuntimeContext();
        await using var runtime = new ZLinkAutomaticFanoutSubscriberRuntime(
            "events",
            context,
            new ZLinkSocketConfig(),
            new HashSet<string>(StringComparer.Ordinal),
            new ZLinkChannelReceiveLoop(null!, null!),
            monitoring,
            failureSink,
            new ZLinkRuntimeTaskRunner(failureSink, CancellationToken.None),
            CancellationToken.None
        );
        var first = Descriptor("publisher-a", 1, "tcp://127.0.0.1:7001");
        var second = Descriptor("publisher-b", 2, "tcp://127.0.0.1:7002");
        var location = new ZLinkLocationRuntimeSnapshot("healthy", DateTimeOffset.UtcNow, null);

        await runtime.ReplaceAsync(
            [
                new ZLinkFanoutConnectionPlan(
                    first,
                    true,
                    ZLinkFanoutPublisherConnectionState.Connecting
                ),
                new ZLinkFanoutConnectionPlan(
                    second,
                    true,
                    ZLinkFanoutPublisherConnectionState.Connecting
                ),
            ],
            location
        );
        Assert.True(
            SpinWait.SpinUntil(() => runtime.SocketCreationCount >= 2, TimeSpan.FromSeconds(1))
        );
        var count = runtime.SocketCreationCount;
        await runtime.ReplaceAsync(
            [
                new ZLinkFanoutConnectionPlan(
                    first with
                    {
                        DescriptorRevision = 2,
                    },
                    true,
                    ZLinkFanoutPublisherConnectionState.Connecting
                ),
                new ZLinkFanoutConnectionPlan(
                    second with
                    {
                        DescriptorRevision = 2,
                    },
                    true,
                    ZLinkFanoutPublisherConnectionState.Connecting
                ),
            ],
            location
        );
        await Task.Delay(50);
        Assert.Equal(count, runtime.SocketCreationCount);
    }

    // While the count is full the subscriber cannot see what the publisher sent, so the
    // publisher's 15 s stand still and the connection stays (transport liveness).
    [Fact]
    public async Task Publisher_deadline_stands_still_while_its_messages_cannot_be_read()
    {
        await using var fanout = await PausedFanout.StartAsync();
        Assert.True(await fanout.PassAsync(TimeSpan.FromSeconds(10)));

        var held = fanout.Jobs.CountHeld(ZLinkApplicationJobOrigin.RemoteWithoutPause, 0);
        for (var value = 1; value <= 3; value++)
            fanout.Publish(value);
        await fanout.UntilAsync(() => fanout.Jobs.GetStatus().CapacityWaiters == 1);
        Assert.True(await fanout.PassAsync(TimeSpan.FromSeconds(20)));
        Assert.Equal([0], fanout.Received);

        held.Dispose();
        await fanout.UntilAsync(() => fanout.Received.Count == 4);
        Assert.Equal([0, 1, 2, 3], fanout.Received);
        // The receive started the 15 s again.
        Assert.True(await fanout.PassAsync(TimeSpan.FromSeconds(14.75)));
        Assert.Equal(1, fanout.Runtime.SocketCreationCount);
        Assert.False(await fanout.PassAsync(TimeSpan.FromSeconds(0.25)));
    }

    // A full count stops only a socket that has something to read. The silence of an empty
    // socket still means that the publisher is gone.
    [Fact]
    public async Task Full_job_count_does_not_hide_a_silent_publisher()
    {
        await using var fanout = await PausedFanout.StartAsync();
        using var held = fanout.Jobs.CountHeld(ZLinkApplicationJobOrigin.RemoteWithoutPause, 0);
        Assert.True(await fanout.PassAsync(TimeSpan.FromSeconds(14.75)));
        Assert.Equal(0UL, fanout.Jobs.GetStatus().CapacityWaiters);
        Assert.False(await fanout.PassAsync(TimeSpan.FromSeconds(0.25)));
    }

    /// <summary>One automatic subscriber connection to a publisher that sends when told.</summary>
    private sealed class PausedFanout : IAsyncDisposable
    {
        private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(250);
        private readonly ControllableTimeProvider _time = new();
        private readonly ZLinkRuntimeErrorSink _errors = new();
        private readonly FanoutProbe _probe = new();
        private readonly ServiceProvider _services;
        private readonly IZLinkBackendRuntimeContext _context;
        private readonly IPubSocket _publisher;
        private readonly Task _reconnecting;

        private PausedFanout()
        {
            _services = new ServiceCollection().AddSingleton(_probe).BuildServiceProvider();
            _reconnecting = _time.WaitForNextTimerAsync(TimeSpan.FromSeconds(1));
            var registration = new ZLinkFrameworkRegistration();
            registration.Channels.Add(
                "events",
                new ZLinkChannelRegistration
                {
                    ChannelName = "events",
                    AutoConnectType = ZLinkLocationAutoConnectType.Fanout,
                    Subscriber = new ZLinkChannelSubscriberCapabilityRegistration
                    {
                        AutomaticDiscoveryEnabled = true,
                    },
                }
            );
            var lifecycle = new ZLinkFrameworkHostLifecycleState();
            lifecycle.TransitionTo(ZLinkFrameworkRuntimeState.Serving);
            var dispatcher = new ZLinkFanoutPacketDispatcher(
                new ZLinkHandlerRegistry([
                    new ZLinkHandlerEndpointDescriptor(
                        ZLinkMessageKind.Publish,
                        "event",
                        typeof(FanoutProbeHandler),
                        static (target, message, _, _, _, _) =>
                        {
                            ((FanoutProbeHandler)target).Probe.Values.Enqueue(
                                ((FanoutProbeEvent)message!).Value
                            );
                            return default;
                        },
                        [ZLinkHandlerArgumentKind.Message],
                        typeof(FanoutProbeEvent),
                        null,
                        null,
                        false,
                        new HashSet<string>(StringComparer.Ordinal),
                        "events"
                    ),
                ]),
                new ZLinkHandlerDispatcher(
                    _services.GetRequiredService<IServiceScopeFactory>(),
                    registration
                ),
                registration,
                null,
                null
            );
            _context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            _publisher = _context.CreatePublisherSocket();
            _publisher.Bind("tcp://127.0.0.1:0");
            Runtime = new ZLinkAutomaticFanoutSubscriberRuntime(
                "events",
                _context,
                new ZLinkSocketConfig(),
                new HashSet<string>(["events"], StringComparer.Ordinal),
                new ZLinkChannelReceiveLoop(dispatcher, null!),
                new ZLinkFanoutRuntimeService(registration, lifecycle),
                _errors,
                new ZLinkRuntimeTaskRunner(_errors, CancellationToken.None),
                CancellationToken.None,
                timeProvider: _time,
                applicationJobQueue: Jobs
            );
        }

        internal ZLinkApplicationJobQueue Jobs { get; } =
            new(new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1));

        internal ZLinkAutomaticFanoutSubscriberRuntime Runtime { get; }

        internal IReadOnlyCollection<int> Received => _probe.Values;

        internal static async Task<PausedFanout> StartAsync()
        {
            var fanout = new PausedFanout();
            await fanout.Runtime.ReplaceAsync(
                [
                    new ZLinkFanoutConnectionPlan(
                        Descriptor("publisher", 1, fanout._publisher.Options.LastEndpoint),
                        true,
                        ZLinkFanoutPublisherConnectionState.Connecting
                    ),
                ],
                new ZLinkLocationRuntimeSnapshot("healthy", DateTimeOffset.UtcNow, null)
            );
            // A publish before the subscription arrives reaches nobody.
            await fanout.UntilAsync(() =>
            {
                if (fanout.Received.Count == 0)
                    fanout.Publish(0);
                return fanout.Received.Count != 0;
            });
            // One connection keeps its order, so every 0 has arrived before this value.
            fanout.Publish(-1);
            await fanout.UntilAsync(() => fanout.Received.Contains(-1));
            await fanout.UntilAsync(() => fanout.Jobs.GetStatus().PermitsInUse == 0);
            fanout._probe.Values.Clear();
            fanout._probe.Values.Enqueue(0);
            await fanout.UntilAsync(() => fanout._time.HasTimerDueIn(PollInterval));
            return fanout;
        }

        internal void Publish(int value)
        {
            using var header = ZLinkEnvelopeCodec.EncodeHeader(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Publish,
                    "events",
                    "event",
                    "application/json",
                    null,
                    null,
                    "events",
                    null,
                    null
                )
            );
            using var body = Message.From($"{{\"value\":{value}}}");
            _publisher.Publish("events").Messages([header, body]).Submit();
        }

        /// <summary>Lets the time pass. False when the connection was given up.</summary>
        internal async Task<bool> PassAsync(TimeSpan duration)
        {
            for (var passed = TimeSpan.Zero; passed < duration; passed += PollInterval)
            {
                var polling = _time.WaitForNextTimerAsync(PollInterval);
                _time.Advance(PollInterval);
                var next = await Task.WhenAny(polling, _reconnecting)
                    .WaitAsync(TimeSpan.FromSeconds(10));
                if (ReferenceEquals(next, _reconnecting))
                    return false;
            }
            return true;
        }

        internal async Task UntilAsync(Func<bool> condition)
        {
            using var bound = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!condition())
                await Task.Delay(5, bound.Token);
        }

        public async ValueTask DisposeAsync()
        {
            await Runtime.DisposeAsync();
            await _publisher.DisposeAsync();
            await _context.DisposeAsync();
            Jobs.Dispose();
            _errors.Dispose();
            await _services.DisposeAsync();
        }
    }

    private sealed record FanoutProbeEvent(int Value);

    private sealed class FanoutProbe
    {
        internal System.Collections.Concurrent.ConcurrentQueue<int> Values { get; } = new();
    }

    private sealed class FanoutProbeHandler(FanoutProbe probe)
    {
        internal FanoutProbe Probe { get; } = probe;
    }

    [Fact]
    public async Task DiscoveryStop_AfterSubscriberRuntimeDisposal_CompletesCleanly()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            options
                .AddFanoutChannel("events")
                .EnableSubscriber()
                .AddHandler<TestPublishHandler, TestPublishedEvent>();
        });
        await using var provider = services.BuildServiceProvider();
        var location = provider.GetRequiredService<ZLinkLocationRuntime>();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var discovery = provider.GetRequiredService<ZLinkLocationAutoConnectHost>();

        await location.StartAsync(RoutingId.From("fanout-teardown-owner"));
        await runtime.StartAsync(CancellationToken.None);
        await discovery.StartAsync(await runtime.EnsureStartedStateAsync(CancellationToken.None));

        await runtime.ForceStopAsync(CancellationToken.None);
        await discovery.StopAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        await location.StopAsync();
    }

    private static ZLinkFanoutPublisherDescriptor Descriptor(
        string rid,
        ulong generation,
        string endpoint
    ) =>
        new(
            "events",
            RoutingId.From(rid),
            generation,
            1,
            endpoint,
            ZLinkFrameworkRuntimeState.Serving,
            "plaintext",
            "owner",
            1,
            default
        );
}
