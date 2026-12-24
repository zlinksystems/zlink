using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;

internal static class TestHostScenarioConfigurator
{
    public static void Configure(
        IServiceCollection services,
        TestHostOptions options,
        TestHostEventSink events
    )
    {
        switch (options.Mode)
        {
            case "idle":
                return;
            case "registry":
                throw new InvalidOperationException("The core registry runtime has been removed.");
            case "channel-server":
                ConfigureChannelServer(services, options);
                return;
            case "channel-client":
                ConfigureChannelClient(services, options);
                return;
            case "channel-subscriber":
                ConfigureChannelSubscriber(services, options);
                return;
            case "channel-publisher":
                ConfigureChannelPublisher(services, options);
                return;
            case "route-server":
                ConfigureRouteServer(services, options);
                return;
            case "route-client":
                ConfigureRouteClient(services, options);
                return;
            case "spot-route-client":
                ConfigureSpotRouteClient(services, options);
                return;
            case "actor-destroy-owner":
            case "actor-destroy-caller":
                ActorDestroyHost.Configure(services, options, events);
                return;
            case "entry-spot-source":
                ConfigureEntryRelocation(services, options, isSource: true);
                return;
            case "actor-reply-owner":
                if (
                    Environment.GetEnvironmentVariable("ZLINK_CROSS_FORCE_ACTOR_REPLY_COMPRESSION")
                    == "1"
                )
                    ForcedActorReplyCompression.Apply();
                ConfigureEntryRelocation(services, options, isSource: true);
                return;
            case "entry-spot-target":
                ConfigureEntryRelocation(services, options, isSource: false);
                return;
            case "user-spot-target":
                ConfigureUserSpotTarget(services, options);
                return;
            case "user-spot-source":
                ConfigureUserSpotSource(services, options);
                return;
            case "login-admission-queue-server":
                LoginAdmissionQueue.Configure(services, options);
                return;
            case "login-admission-server":
            case "stream-raw":
                ConfigureStreamRawNode(services, options);
                return;
            case "stream-client":
                ConfigureStreamClient(services, options);
                return;
            default:
                throw new InvalidOperationException(
                    $"Unsupported test host mode '{options.Mode}'."
                );
        }
    }

    private static void ConfigureChannelServer(IServiceCollection services, TestHostOptions options)
    {
        services.AddZLinkFramework(framework =>
        {
            var meshName =
                options.ChannelName
                ?? throw new InvalidOperationException(
                    "Channel server mode requires --channel-name."
                );
            var serverEndpoint =
                options.ServerEndpoint
                ?? throw new InvalidOperationException(
                    "Channel server mode requires --server-endpoint."
                );
            var channel = framework
                .AddClientServerChannel(meshName)
                .Server()
                .Listen(new Uri(serverEndpoint).Port);
            channel.AddRequestHandler<
                TestHostProfileRequestHandler,
                TestHostProfileRequest,
                TestHostProfileReply
            >();
            channel.AddSendHandler<TestHostProfileSendHandler, TestHostProfileSend>();
        });
    }

    private static void ConfigureChannelClient(IServiceCollection services, TestHostOptions options)
    {
        services.AddZLinkFramework(framework =>
        {
            var meshName =
                options.ChannelName
                ?? throw new InvalidOperationException(
                    "Channel client mode requires --channel-name."
                );
            framework
                .AddClientServerChannel(meshName)
                .Client()
                .Connect(
                    options.ServerEndpoint
                        ?? throw new InvalidOperationException(
                            "Channel client mode requires --server-endpoint."
                        )
                );
        });
        services.AddHostedService(provider => new ChannelClientStartupRequestHostedService(
            provider.GetRequiredService<IZLinkRouteClient>(),
            provider.GetRequiredService<TestHostEventSink>(),
            options.ChannelName!,
            options.PublishValue ?? "dotnet-to-node",
            options.MetadataValue
        ));
    }

    private static void ConfigureChannelSubscriber(
        IServiceCollection services,
        TestHostOptions options
    )
    {
        services.AddZLinkFramework(framework =>
        {
            var channel = framework.AddFanoutChannel(
                options.ChannelName
                    ?? throw new InvalidOperationException(
                        "Channel subscriber mode requires --channel-name."
                    )
            );
            channel.Connect(
                options.PublisherEndpoint
                    ?? throw new InvalidOperationException(
                        "Channel subscriber mode requires --publisher-endpoint."
                    )
            );
            channel.AddHandler<ChannelSubscriptionEventHandler, TestHostPublishedEvent>();
        });
    }

    private static void ConfigureChannelPublisher(
        IServiceCollection services,
        TestHostOptions options
    )
    {
        services.AddZLinkFramework(framework =>
        {
            framework
                .AddFanoutChannel(
                    options.ChannelName
                        ?? throw new InvalidOperationException(
                            "Channel publisher mode requires --channel-name."
                        )
                )
                .EnablePublisher(
                    options.PublisherEndpoint
                        ?? throw new InvalidOperationException(
                            "Channel publisher mode requires --publisher-endpoint."
                        )
                );
        });

        if (!string.IsNullOrWhiteSpace(options.PublishTopic))
            services.AddHostedService(provider => new ChannelStartupPublishHostedService(
                provider.GetRequiredService<IZLinkFanoutClient>(),
                options.ChannelName!,
                options.PublishTopic!,
                options.PublishValue ?? "startup"
            ));
    }

    private static void ConfigureRouteServer(IServiceCollection services, TestHostOptions options)
    {
        services.AddZLinkFramework(framework =>
        {
            var meshName =
                options.ChannelName
                ?? throw new InvalidOperationException(
                    "Route server mode requires --channel-name."
                );
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(
                    options.ServerEndpoint
                        ?? throw new InvalidOperationException(
                            "Route server mode requires --server-endpoint."
                        )
                )
                .SetRoutingId(RoutingId.From("dotnet-route"));
            mesh.Channel(meshName).Client();
            mesh.AddRouteRequestHandler<
                TestHostRouteRequestHandler,
                TestHostRouteRequest,
                TestHostRouteReply
            >();
            // Cross-language spot route wire scenarios (a)/(c): echo handler and
            // an application handler that fails with a typed framework kind.
            mesh.AddRouteRequestHandler<
                TestHostSpotRouteRequestHandler,
                TestHostSpotRouteRequest,
                TestHostSpotRouteReply
            >();
            mesh.AddRouteRequestHandler<
                TestHostSpotRouteFailRequestHandler,
                TestHostSpotRouteFailRequest,
                TestHostSpotRouteReply
            >();
        });
    }

    private static void ConfigureSpotRouteClient(
        IServiceCollection services,
        TestHostOptions options
    )
    {
        services.AddZLinkFramework(framework =>
        {
            var meshName =
                options.ChannelName
                ?? throw new InvalidOperationException(
                    "Spot route client mode requires --channel-name."
                );
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(0)
                .SetRoutingId(RoutingId.From("dotnet-spot-route-client"));
            mesh.Channel(meshName).Client();
            mesh.PeerConnections.Connect(
                RoutingId.From(
                    options.PeerRid
                        ?? throw new InvalidOperationException(
                            "Spot route client mode requires --peer-rid."
                        )
                ),
                options.ServerEndpoint
                    ?? throw new InvalidOperationException(
                        "Spot route client mode requires --server-endpoint."
                    )
            );
        });
        services.AddHostedService(provider => new SpotRouteClientScenarioHostedService(
            provider.GetRequiredService<IZLinkRouteClient>(),
            provider.GetRequiredService<TestHostEventSink>(),
            options.ChannelName!,
            options.PeerRid!,
            options.PublishValue ?? "dotnet-spot-route"
        ));
    }

    private static void ConfigureRouteClient(IServiceCollection services, TestHostOptions options)
    {
        services.AddZLinkFramework(framework =>
        {
            var meshName =
                options.ChannelName
                ?? throw new InvalidOperationException(
                    "Route client mode requires --channel-name."
                );
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(0)
                .SetRoutingId(RoutingId.From("dotnet-route-client"));
            mesh.Channel(meshName).Client();
            mesh.PeerConnections.Connect(
                RoutingId.From("node-route"),
                options.ServerEndpoint
                    ?? throw new InvalidOperationException(
                        "Route client mode requires --server-endpoint."
                    )
            );
        });
        services.AddHostedService(provider => new RouteClientStartupRequestHostedService(
            provider.GetRequiredService<IZLinkRouteClient>(),
            provider.GetRequiredService<TestHostEventSink>(),
            options.ChannelName!,
            options.PublishValue ?? "dotnet-route-to-node"
        ));
    }

    private static void ConfigureEntryRelocation(
        IServiceCollection services,
        TestHostOptions options,
        bool isSource
    )
    {
        if (!string.IsNullOrWhiteSpace(options.EventFilePath))
        {
            services.AddSingleton(provider => new TestHostMessageFlowListener(
                options.EventFilePath + ".flow",
                provider.GetRequiredService<TestHostEventSink>()
            ));
        }
        services.AddZLinkFramework(framework =>
        {
            if (!string.IsNullOrWhiteSpace(options.EventFilePath))
                framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var redisEndpoint =
                options.RedisEndpoint
                ?? throw new InvalidOperationException(
                    "entry-spot-source/target mode requires --redis-endpoint."
                );
            var keyPrefix = options.RedisKeyPrefix ?? "zlink-cross-relocation";
            framework.AddLocationStore(
                new ZLinkRedisLocationStore(o =>
                {
                    o.ConnectionString = redisEndpoint;
                    o.KeyPrefix = $"{keyPrefix}:location";
                })
            );
            framework.AddRelocationStore(
                new ZLinkRedisRelocationStore(o =>
                {
                    o.ConnectionString = redisEndpoint;
                    o.KeyPrefix = $"{keyPrefix}:relocation";
                })
            );
            if (options.Mode == "actor-reply-owner")
                framework.ConfigureStreamCompression().UseLz4();

            var meshName =
                options.MeshName
                ?? throw new InvalidOperationException(
                    "entry-spot-source/target mode requires --mesh-name."
                );
            // ZLinkFrameworkRegistrationValidator.ValidateSpotNode: an
            // Object-role MeshNode cannot use a fixed own routing ID (the
            // framework assigns one). Separately, confirmed by direct repro:
            // relocate() explicitly rejects a manually-connected topology
            // with ZLinkFrameworkRelocationReason.ManualTopologyUnsupported
            // -- it only works under pure automatic discovery, so this mode
            // must NOT call PeerConnections.Connect at all; both nodes rely
            // solely on the shared Location Store to find each other.
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(
                    options.BindEndpoint
                        ?? throw new InvalidOperationException(
                            "entry-spot-source/target mode requires --bind-endpoint."
                        )
                )
                // Force deterministic placement: the source always wins
                // actor creation, so the pre-relocation owner assertion is
                // meaningful rather than an accident of the placement
                // algorithm.
                .SetPlacementWeight(isSource ? 100 : 0);
            mesh.Channel(meshName).Server();
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<RelocationEntrySpot>();
            objects.AddActorFactory<RelocationActor, RelocationActorFactory>(
                RelocationEntrySpot.ActorType,
                factory => factory.PreserveStateWith<RelocationActorAdapter>()
            );
        });

        if (isSource)
        {
            services.AddHostedService(provider => new EntryRelocationSourceHostedService(
                provider.GetRequiredService<IZLinkActorManager>(),
                provider.GetRequiredService<IZLinkFrameworkRuntime>(),
                provider.GetRequiredService<TestHostEventSink>(),
                options.ActorId ?? "cross-lang-relocation-actor",
                options.PayloadBytes ?? 100000,
                relocate: options.Mode != "actor-reply-owner"
            ));
        }
        else
        {
            services.AddHostedService(provider => new EntryRelocationTargetHostedService(
                provider.GetRequiredService<IZLinkActorClient>(),
                provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>(),
                provider.GetRequiredService<TestHostEventSink>(),
                options.ActorId ?? "cross-lang-relocation-actor",
                options.MeshName ?? "cross.relocation",
                // The source's routing id is fixed and known by the
                // caller (this node's own id is framework-assigned, see
                // the comment above); a probe reply is only proof of an
                // owner transition once it stops coming from the source.
                options.PeerRid
                    ?? throw new InvalidOperationException(
                        "entry-spot-target mode requires --peer-rid (the source's node rid)."
                    )
            ));
        }
    }

    private static void ConfigureUserSpotTarget(
        IServiceCollection services,
        TestHostOptions options
    )
    {
        services.AddSingleton<UserSpotJoinObserver>();
        var actorId = options.ActorId ?? "cross-lang-user-spot-actor";
        if (Environment.GetEnvironmentVariable("ZLINK_CROSS_FAIL_JOIN_COMPLETION") == "1")
        {
            var senderRid =
                Environment.GetEnvironmentVariable("ZLINK_CROSS_LATE_SENDER_RID")
                ?? throw new InvalidOperationException("Missing ZLINK_CROSS_LATE_SENDER_RID.");
            services.AddSingleton(provider => new SealedJoinObservation(
                provider.GetRequiredService<TestHostEventSink>(),
                actorId,
                senderRid
            ));
        }
        if (!string.IsNullOrWhiteSpace(options.EventFilePath))
        {
            services.AddSingleton(provider => new TestHostMessageFlowListener(
                options.EventFilePath + ".flow",
                provider.GetRequiredService<TestHostEventSink>(),
                provider.GetService<SealedJoinObservation>() is { } sealedJoin
                    ? sealedJoin.ObserveIngress
                    : null
            ));
        }
        services.AddZLinkFramework(framework =>
        {
            if (!string.IsNullOrWhiteSpace(options.EventFilePath))
                framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var redisEndpoint =
                options.RedisEndpoint
                ?? throw new InvalidOperationException(
                    "user-spot-target mode requires --redis-endpoint."
                );
            var keyPrefix = options.RedisKeyPrefix ?? "zlink-cross-user-spot-join";
            OutageLocationStore.ConfigureProfile(framework.ConfigureLocations(), options);
            framework.AddLocationStore(
                OutageLocationStore.Wrap(
                    services,
                    new ZLinkRedisLocationStore(o =>
                    {
                        o.ConnectionString = redisEndpoint;
                        o.KeyPrefix = $"{keyPrefix}:location";
                    }),
                    options,
                    false
                )
            );
            framework.AddRelocationStore(
                new ZLinkRedisRelocationStore(o =>
                {
                    o.ConnectionString = redisEndpoint;
                    o.KeyPrefix = $"{keyPrefix}:relocation";
                })
            );

            var meshName =
                options.MeshName
                ?? throw new InvalidOperationException(
                    "user-spot-target mode requires --mesh-name."
                );
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(
                    options.BindEndpoint
                        ?? throw new InvalidOperationException(
                            "user-spot-target mode requires --bind-endpoint."
                        )
                )
                .SetPlacementWeight(100);
            if (options.NodeRid is not null)
                mesh.SetRoutingId(RoutingId.From(options.NodeRid));
            mesh.Channel(meshName).Server();
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<RelocationEntrySpot>();
            objects.AddSpotFactory<RelocationUserSpot>(
                RelocationUserSpot.SpotType,
                factory => factory.DisableRelocation()
            );
            objects.AddActorFactory<RelocationActor, RelocationActorFactory>(
                RelocationEntrySpot.ActorType,
                factory => factory.PreserveStateWith<RelocationActorAdapter>()
            );
        });

        services.AddHostedService(provider => new UserSpotTargetHostedService(
            provider.GetRequiredService<IZLinkFrameworkRuntime>(),
            provider.GetRequiredService<IZLinkSpotManager>(),
            provider.GetRequiredService<IZLinkActorClient>(),
            provider.GetRequiredService<IZLinkRouteClient>(),
            provider.GetRequiredService<IZLinkRouteMeshRuntime>(),
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>(),
            provider.GetRequiredService<UserSpotJoinObserver>(),
            provider.GetRequiredService<TestHostEventSink>(),
            options.SpotId
                ?? throw new InvalidOperationException("user-spot-target mode requires --spot-id."),
            actorId,
            options.MeshName ?? "cross.user-spot-join",
            options.PeerRid,
            options.PlacementWeight ?? 0,
            provider.GetService<SealedJoinObservation>(),
            options.EntrySpotJoin?.RequireRestartFile()
        ));
    }

    private static void ConfigureUserSpotSource(
        IServiceCollection services,
        TestHostOptions options
    )
    {
        if (!string.IsNullOrWhiteSpace(options.EventFilePath))
        {
            services.AddSingleton(provider => new TestHostMessageFlowListener(
                options.EventFilePath + ".flow",
                provider.GetRequiredService<TestHostEventSink>()
            ));
        }
        services.AddZLinkFramework(framework =>
        {
            if (!string.IsNullOrWhiteSpace(options.EventFilePath))
                framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var redisEndpoint =
                options.RedisEndpoint
                ?? throw new InvalidOperationException(
                    "user-spot-source mode requires --redis-endpoint."
                );
            var keyPrefix = options.RedisKeyPrefix ?? "zlink-cross-user-spot-join";
            OutageLocationStore.ConfigureProfile(framework.ConfigureLocations(), options);
            framework.AddLocationStore(
                OutageLocationStore.Wrap(
                    services,
                    new ZLinkRedisLocationStore(o =>
                    {
                        o.ConnectionString = redisEndpoint;
                        o.KeyPrefix = $"{keyPrefix}:location";
                    }),
                    options,
                    true
                )
            );
            framework.AddRelocationStore(
                new ZLinkRedisRelocationStore(o =>
                {
                    o.ConnectionString = redisEndpoint;
                    o.KeyPrefix = $"{keyPrefix}:relocation";
                })
            );

            var meshName =
                options.MeshName
                ?? throw new InvalidOperationException(
                    "user-spot-source mode requires --mesh-name."
                );
            var mesh = framework
                .AddRouteMesh(meshName)
                .Listen(
                    options.BindEndpoint
                        ?? throw new InvalidOperationException(
                            "user-spot-source mode requires --bind-endpoint."
                        )
                )
                .SetPlacementWeight(100);
            if (options.NodeRid is not null)
                mesh.SetRoutingId(RoutingId.From(options.NodeRid));
            mesh.Channel(meshName).Server();
            if (
                Environment.GetEnvironmentVariable("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS")
                is not null
            )
            {
                mesh.Objects().Client();
                return;
            }
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<RelocationEntrySpot>();
            objects.AddActorFactory<RelocationActor, RelocationActorFactory>(
                RelocationEntrySpot.ActorType,
                factory => factory.PreserveStateWith<RelocationActorAdapter>()
            );
        });

        var actorId = options.ActorId ?? "cross-lang-user-spot-actor";
        services.AddHostedService(provider => new UserSpotSourceHostedService(
            provider.GetRequiredService<IZLinkActorManager>(),
            provider.GetRequiredService<IZLinkActorClient>(),
            provider.GetRequiredService<IZLinkRouteMeshRuntime>(),
            provider.GetRequiredService<TestHostEventSink>(),
            actorId,
            options.SpotId
                ?? throw new InvalidOperationException("user-spot-source mode requires --spot-id."),
            options.MeshName ?? "cross.user-spot-join",
            provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>(),
            options.PlacementWeight ?? 100,
            provider.GetService<OutageLocationStore>(),
            options.StartFilePath,
            options.EntrySpotJoin is null ? null : EntrySpotJoinOptions.RestartActorId(actorId)
        ));
    }

    private static void ConfigureStreamRawNode(IServiceCollection services, TestHostOptions options)
    {
        services.AddSingleton<TestHostRawStreamRecorder>();
        if (!string.IsNullOrWhiteSpace(options.EventFilePath))
        {
            services.AddSingleton(provider => new TestHostMessageFlowListener(
                options.EventFilePath + ".flow",
                provider.GetRequiredService<TestHostEventSink>()
            ));
        }
        services.AddZLinkFramework(framework =>
        {
            if (!string.IsNullOrWhiteSpace(options.EventFilePath))
                framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            {
                var stream = framework.AddStreamNode("stream.raw");
                stream.Bind(
                    options.StreamEndpoint
                        ?? throw new InvalidOperationException(
                            "STREAM raw mode requires --stream-endpoint."
                        )
                );
                if (options.Mode == "login-admission-server")
                {
                    stream.AddSession<LoginAdmissionSession>();
                    stream.AuthenticationPacketName = LoginAdmission.Setting("ZLINK_LOGIN_PACKET");
                    stream.MaxConcurrentAuthentications = LoginAdmission.Number(
                        "ZLINK_LOGIN_LIMIT"
                    );
                    stream.AuthenticationRetryDelay = TimeSpan.FromMilliseconds(
                        LoginAdmission.Number("ZLINK_LOGIN_RETRY_MS")
                    );
                }
                else
                {
                    stream.AddSession<TestHostRawStreamSession>();
                }
            }
        });
    }

    private static void ConfigureStreamClient(IServiceCollection services, TestHostOptions options)
    {
        services.AddHostedService(provider => new StreamClientStartupRequestHostedService(
            provider.GetRequiredService<TestHostEventSink>(),
            options.StreamEndpoint
                ?? throw new InvalidOperationException(
                    "STREAM client mode requires --stream-endpoint."
                ),
            options.PublishValue ?? "dotnet-to-node"
        ));
    }
}
