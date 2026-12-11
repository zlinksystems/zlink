using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Codecs.Protobuf;
using Zlink.Framework.Runtime.Backend.Contracts;

namespace Zlink.Framework.UnitTests;

public sealed class MonitoringTests : RegistrationValidationSupport
{
    [Fact]
    public void SessionRelocationSealTimeout_LocationOwner_DefaultsToThreeSeconds()
    {
        const string propertyName = "SessionRelocationSealTimeout";
        var property = typeof(ZLinkLocationOptions).GetProperty(propertyName);

        Assert.NotNull(property);
        Assert.Equal(TimeSpan.FromSeconds(3), property.GetValue(new ZLinkLocationOptions()));
        Assert.Null(typeof(IZLinkFrameworkOptions).GetProperty(propertyName));
    }

    [Fact]
    public void SessionRelocationSealTimeout_RejectsNonPositiveOrNonExactMilliseconds()
    {
        var invalidValues = new[]
        {
            TimeSpan.Zero,
            TimeSpan.FromMilliseconds(-2),
            Timeout.InfiniteTimeSpan,
            TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond + 1),
        };

        foreach (var invalid in invalidValues)
        {
            var exception = Assert.Throws<ZLinkConfigurationException>(() =>
                new ServiceCollection().AddZLinkFramework(options =>
                    SetSessionRelocationSealTimeout(options.ConfigureLocations(), invalid)
                )
            );
            Assert.Contains(
                "SessionRelocationSealTimeout",
                exception.Message,
                StringComparison.Ordinal
            );
        }
    }

    [Fact]
    public async Task SessionRelocationSealTimeout_IsSnapshottedAtStartup_AndReachesSessionOwner()
    {
        var services = new ServiceCollection();
        ZLinkLocationOptions? locations = null;
        services.AddZLinkFramework(options =>
        {
            locations = options.ConfigureLocations();
            SetSessionRelocationSealTimeout(locations, TimeSpan.FromMilliseconds(17));
        });

        Assert.NotNull(locations);
        SetSessionRelocationSealTimeout(locations, TimeSpan.FromMilliseconds(29));
        using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        var time = new ControllableTimeProvider();
        registration.TimeProvider = time;
        var coordinator = new ZLinkActorBoundSessionCoordinator(
            static _ => throw new NotSupportedException(),
            static () => null,
            static _ => null,
            registration,
            static () => CancellationToken.None
        );
        try
        {
            var seal = new ZLinkServiceWireCodec.SessionRelocationSealRecord(
                new ZLinkServiceWireCodec.RelocationWireId(7, 9),
                new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                    "coordinator",
                    3,
                    RoutingId.From("source"),
                    2,
                    "store-v17"
                ),
                1,
                new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                    new ZLinkServiceWireCodec.SessionActorIdentityRecord("snapshot-seal", 5),
                    RoutingId.From("source"),
                    2,
                    11,
                    13
                ),
                new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                    RoutingId.From("source"),
                    2,
                    "session-owner",
                    8,
                    RoutingId.From("session"),
                    6
                ),
                RoutingId.From("target"),
                3
            );
            var absent = await coordinator.SealCanonicalSessionRouteAsync(
                seal,
                CancellationToken.None
            );
            Assert.NotNull(absent);
            Assert.Equal(
                Pb.SessionSealResult.BindingAbsent,
                absent.Value.SealResult
            );
            var changed = seal with { Coordinator = seal.Coordinator with { OwnerId = "changed" } };
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await coordinator.SealCanonicalSessionRouteAsync(changed, CancellationToken.None)
            );
            Assert.Equal(
                absent,
                await coordinator.SealCanonicalSessionRouteAsync(seal, CancellationToken.None)
            );

            time.AdvanceMonotonic(TimeSpan.FromMilliseconds(17) - TimeSpan.FromTicks(1));
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await coordinator.SealCanonicalSessionRouteAsync(changed, CancellationToken.None)
            );
            time.AdvanceMonotonic(TimeSpan.FromTicks(1));
            var expired = await coordinator.SealCanonicalSessionRouteAsync(
                changed,
                CancellationToken.None
            );
            Assert.NotNull(expired);
            Assert.Equal(
                Pb.SessionSealResult.BindingAbsent,
                expired.Value.SealResult
            );
            Assert.Equal(changed.Coordinator, expired.Value.Coordinator);
        }
        finally
        {
            coordinator.ResetGeneration();
        }
    }

    private static void SetSessionRelocationSealTimeout(
        ZLinkLocationOptions options,
        TimeSpan value
    )
    {
        var property = typeof(ZLinkLocationOptions).GetProperty("SessionRelocationSealTimeout");
        Assert.NotNull(property);
        property.SetValue(options, value);
    }

    [Fact]
    public void RemovedSpotEgressClient_DI_IsNotExposed_AsPublicCapability()
    {
        var withoutEgress = new ServiceCollection();
        withoutEgress.AddZLinkFramework(options =>
        {
            var mesh = options
                .AddRouteMesh("gateway")
                .Listen("tcp://127.0.0.1:7101")
                .SetRoutingId(RoutingId.From("gateway"));
            mesh.Channel("gateway").Server().SetWeight(0);
        });

        using (var provider = withoutEgress.BuildServiceProvider())
        {
            _ = provider;
            Assert.DoesNotContain(
                typeof(IZLinkSpotOutbound).Assembly.GetTypes(),
                IsRemovedSpotEgressClient
            );
        }

        var routeMeshEgress = new ServiceCollection();
        routeMeshEgress.AddZLinkFramework(options =>
        {
            var mesh = options
                .AddRouteMesh("gateway.route")
                .Listen("tcp://127.0.0.1:7301")
                .SetRoutingId(RoutingId.From("gateway-route"));
            mesh.Channel("gateway.route").Server();
            mesh.PeerConnections.Connect("tcp://127.0.0.1:7201");
        });

        using (var provider = routeMeshEgress.BuildServiceProvider())
        {
            _ = provider;
            Assert.DoesNotContain(
                typeof(IZLinkSpotOutbound).Assembly.GetTypes(),
                IsRemovedSpotEgressClient
            );
        }
    }

    private static bool IsRemovedSpotEgressClient(Type type)
    {
        return type.Namespace == "Zlink.Framework.Contracts.Spots"
            && type.Name.Contains("Routed", StringComparison.Ordinal)
            && type.Name.Contains("Spot", StringComparison.Ordinal)
            && type.Name.Contains("Client", StringComparison.Ordinal);
    }

    [Fact]
    public void AddZLinkFramework_Throws_WhenPublisherHasNoBindEndpoint()
    {
        var services = new ServiceCollection();

        var exception = Assert.Throws<ZLinkConfigurationException>(() =>
            services.AddZLinkFramework(options =>
            {
                options.AddFanoutChannel("profile").EnablePublisher("");
            })
        );

        Assert.Contains(
            "Channel publisher bind endpoint must not be empty",
            exception.Message,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public void AddZLinkFramework_RegistersValidatedConfigurationAndFilterTypes()
    {
        var services = new ServiceCollection();

        services.AddZLinkFramework(options =>
        {
            options.DefaultRequestTimeout = TimeSpan.FromSeconds(5);
            options.Codecs.Use(ZLinkProtobufCodec.Default);
            options.UseFilter<TestFilter>();
            options.UseTestLocationStore();

            var profile = options
                .AddRouteMesh("profile")
                .Listen("tcp://127.0.0.1:7101")
                .SetRoutingIdPrefix("profile");
            profile
                .Channel("profile")
                .Server()
                .AddRequestHandler<
                    TestChannelRequestHandler,
                    TestChannelRequest,
                    TestChannelReply
                >();

            {
                var events = options.AddFanoutChannel("profile.events");
                events.Connect("inproc://profile-events");
                events.AddHandler<TestPublishHandler, TestPublishedEvent>();
            }

            {
                var stream = options.AddStreamNode("stream.node");
                stream.Bind("tcp://127.0.0.1:9100");
                stream.AddSession<TestHeaderSession>();
            }

            {
                var mesh = options.AddRouteMesh("game.stage");
                mesh.Channel("game.stage").Server();
                {
                    var spot = mesh;
                    {
                        var router = spot.Listen("tcp://127.0.0.1:9000");
                    }
                    spot.Objects()
                        .Server()
                        .AddSpotFactory<TestSpot>("test", factory => factory.DisableRelocation());
                }
            }
        });

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        var filter = provider.GetRequiredService<TestFilter>();

        Assert.NotNull(filter);
        Assert.Equal(TimeSpan.FromSeconds(5), registration.DefaultRequestTimeout);
        Assert.Contains("application/x-protobuf", registration.Codecs.Serializers.Keys);
        Assert.True(registration.Locations.Enabled);
        Assert.Contains("profile", registration.SpotNodes.Keys);
        Assert.Contains("stream.node", registration.StreamNodes.Keys);
        Assert.Contains("game.stage", registration.SpotNodes.Keys);
    }

    [Fact]
    public void MeshDefaultRequestTimeoutOverridesGlobalDefault()
    {
        var services = new ServiceCollection();

        services.AddZLinkFramework(options =>
        {
            options.DefaultRequestTimeout = TimeSpan.FromSeconds(30);
            var mesh = options
                .AddRouteMesh("route")
                .Listen("tcp://127.0.0.1:7201")
                .SetRoutingId(RoutingId.From("route"))
                .SetDefaultRequestTimeout(TimeSpan.FromSeconds(3));
            mesh.Channel("api").Server();
        });

        using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();

        Assert.Equal(
            TimeSpan.FromSeconds(3),
            registration.SpotNodes["route"].DefaultRequestTimeout
        );
        Assert.Equal(
            TimeSpan.FromSeconds(30),
            registration.ResolveChannelRequestTimeout("missing")
        );
        Assert.Equal(TimeSpan.FromSeconds(3), registration.ResolveMeshRequestTimeout("route"));
        Assert.Equal(TimeSpan.FromSeconds(30), registration.ResolveMeshRequestTimeout("missing"));
    }

    private sealed class FailIfRuntimeStartsBackendAdapterFactory : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            throw new InvalidOperationException(
                "Static monitoring validation must run before native startup."
            );

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            new UnusedMonitoringBackendAdapter();
    }

    private sealed class UnusedMonitoringBackendAdapter : IZLinkMonitoringBackendAdapter
    {
        public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket) =>
            throw new InvalidOperationException(
                "Static monitoring validation must not open a monitor."
            );
    }
}
