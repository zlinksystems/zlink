using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ObjectCreationConfigurationErrorTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task MissingLocationStore_FailsUserSpotAndActorCreationWithNotConfigured()
    {
        await using var host = await CreateHostWithoutStoreAsync(("route-only", "route-only"));
        await AssertAllCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.NotConfigured
        );
        await AssertAllCreateVariantsAsync(
            host,
            meshName: "missing",
            ZLinkFrameworkErrorKind.NotConfigured
        );
    }

    [Fact]
    public async Task MissingLocationStore_TakesPriorityOverSingleAndMultipleObjectMeshes()
    {
        await using (var single = await CreateHostWithoutStoreAsync(("mesh-a", "mesh-a")))
        {
            // Simulate runtime guard reachability with an object role and no Location Store.
            single.Runtime.Registration.SpotNodes["mesh-a"].ObjectRoleSelected = true;
            single.Runtime.Registration.SpotNodes["mesh-a"].ObjectRole =
                ZLinkMeshNodeObjectRole.Client;
            await AssertAllCreateVariantsAsync(
                single,
                meshName: null,
                ZLinkFrameworkErrorKind.NotConfigured
            );
            await AssertAllCreateVariantsAsync(
                single,
                meshName: "mesh-a",
                ZLinkFrameworkErrorKind.NotConfigured
            );
        }

        await using (
            var multiple = await CreateHostWithoutStoreAsync(
                ("mesh-a", "mesh-a"),
                ("mesh-b", "mesh-b")
            )
        )
        {
            foreach (var name in new[] { "mesh-a", "mesh-b" })
            {
                multiple.Runtime.Registration.SpotNodes[name].ObjectRoleSelected = true;
                multiple.Runtime.Registration.SpotNodes[name].ObjectRole =
                    ZLinkMeshNodeObjectRole.Client;
            }
            await AssertAllCreateVariantsAsync(
                multiple,
                meshName: null,
                ZLinkFrameworkErrorKind.NotConfigured
            );
            await AssertAllCreateVariantsAsync(
                multiple,
                meshName: "missing",
                ZLinkFrameworkErrorKind.NotConfigured
            );
        }
    }

    [Fact]
    public async Task OmittedInMeshWithoutObjectRoleMesh_FailsUserSpotAndActorCreationWithNotConfigured()
    {
        await using var host = await CreateHostWithStoreAsync(("route-only", false));
        await AssertAllCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.NotConfigured
        );
    }

    [Fact]
    public async Task OmittedInMeshWithMultipleObjectRoleMeshes_FailsUserSpotAndActorCreationWithInvalidOperation()
    {
        await using var host = await CreateHostWithStoreAsync(("mesh-a", true), ("mesh-b", true));
        await AssertAllCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.InvalidOperation
        );
    }

    [Fact]
    public async Task UnknownOrNonObjectInMesh_FailsUserSpotAndActorCreationWithNotFound()
    {
        await using var host = await CreateHostWithStoreAsync(
            ("mesh-a", true),
            ("route-only", false)
        );
        await AssertAllCreateVariantsAsync(
            host,
            meshName: "missing",
            ZLinkFrameworkErrorKind.NotFound
        );
        await AssertAllCreateVariantsAsync(
            host,
            meshName: "route-only",
            ZLinkFrameworkErrorKind.NotFound
        );
    }

    [Fact]
    public async Task InMeshMatchingSpotMeshChannelName_UsesChannelNameForPlacementLookup()
    {
        const string nodeName = "node-1";
        const string meshName = "world-mesh";
        var spyStore = new MeshScanSpyLocationStore(new ZLinkInMemoryProviderLocationStore());
        var state = new SpotCloseProbeState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddScoped<SpotCloseScopedResource>();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(spyStore);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddRouteMesh(nodeName)
                .Listen("tcp://127.0.0.1:0")
                .SetSpotLimit(10)
                .Objects()
                .Server()
                .AddSpotFactory<SpotCloseProbeSpot>("room", static f => f.DisableRelocation());
        });
        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.SpotNodes[nodeName].SpotMeshChannelName = meshName;
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            Assert.Equal(nodeName, runtime.ResolveActorCreationSource(meshName).Name);
            var spots = provider.GetRequiredService<IZLinkSpotManager>();
            var created = await spots
                .Create("room")
                .InMesh(meshName)
                .Timeout(Wait)
                .Async()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
            Assert.Equal(meshName, created.Spot.MeshName);
            Assert.Contains(
                ZLinkProviderLocationRepository.MeshPrefix(meshName),
                spyStore.ScannedPrefixes
            );
            var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await runtime
                    .Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(created.Spot.SpotId)
                    )
                    .ConfigureAwait(false)
            );
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    authority.Snapshot.Payload.Span,
                    out var decoded
                )
            );
            Assert.Equal(meshName, decoded!.MeshName);
            Assert.True(
                await spots.CloseAsync(created.Spot).AsTask().WaitAsync(Wait).ConfigureAwait(false)
            );
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await runtime
                    .Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(created.Spot.SpotId)
                    )
                    .ConfigureAwait(false)
            );
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    [Fact]
    public async Task HostWithoutSpotNodes_FailsUserSpotAndActorCreationWithNotConfigured()
    {
        await using var host = await CreateHostWithoutStoreAsync();
        await AssertAllCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.NotConfigured
        );
    }

    [Fact]
    public async Task DrainingHost_RejectsCreationBeforeStoreAndMeshConfigurationErrors()
    {
        await using var host = await CreateHostWithoutStoreAsync(
            ("mesh-a", "mesh-a"),
            ("mesh-b", "mesh-b")
        );
        foreach (var name in new[] { "mesh-a", "mesh-b" })
        {
            host.Runtime.Registration.SpotNodes[name].ObjectRoleSelected = true;
            host.Runtime.Registration.SpotNodes[name].ObjectRole = ZLinkMeshNodeObjectRole.Client;
        }
        Assert.True(host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown));
        await AssertAllCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.ShuttingDown
        );
    }

    [Fact]
    public async Task RelocatingHost_RejectsUserSpotAndActorBeforeStoreAndMeshConfigurationErrors()
    {
        await using var host = await CreateHostWithoutStoreAsync(
            ("mesh-a", "mesh-a"),
            ("mesh-b", "mesh-b")
        );
        foreach (var name in new[] { "mesh-a", "mesh-b" })
        {
            host.Runtime.Registration.SpotNodes[name].ObjectRoleSelected = true;
            host.Runtime.Registration.SpotNodes[name].ObjectRole = ZLinkMeshNodeObjectRole.Client;
        }
        Assert.True(host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Relocation));
        await AssertUserSpotAndActorCreateVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.Unavailable
        );
        // Host relocation §5: messages that create an Instance Spot are exempt from
        // the relocating host's creation admission rejection.
        await AssertInstanceSpotVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.NotConfigured
        );
    }

    [Fact]
    public async Task DrainingHostWithStore_RejectsMissingInstanceSpotBeforeMeshConfigurationErrors()
    {
        await using var host = await CreateHostWithStoreAsync(("mesh-a", true), ("mesh-b", true));
        Assert.True(host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown));
        await AssertInstanceSpotVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.ShuttingDown
        );
    }

    [Fact]
    public async Task RelocatingHostWithStore_InstanceSpotFollowsMeshConfigurationErrors()
    {
        await using var host = await CreateHostWithStoreAsync(("mesh-a", true), ("mesh-b", true));
        Assert.True(host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Relocation));
        await AssertInstanceSpotVariantsAsync(
            host,
            meshName: null,
            ZLinkFrameworkErrorKind.InvalidOperation
        );
    }

    [Fact]
    public async Task InstanceSpotRequestFromRelocatingHost_RunsOnServingPeer()
    {
        await using var source = await SpotCloseHost.StartAsync();
        await using var target = await SpotCloseHost.StartAsync(source.Store);
        using var ready = new CancellationTokenSource(Wait);
        await Task.WhenAll(
            source.WaitForPeerAsync(target, ready.Token),
            target.WaitForPeerAsync(source, ready.Token)
        );
        Assert.True(await source.Runtime.PublishRetiringAsync(CancellationToken.None));

        var reply = await source
            .RequestInstanceAsync("inst-from-relocating", "from-relocating", Wait)
            .WaitAsync(Wait)
            .ConfigureAwait(false);
        Assert.Equal("from-relocating", reply.Marker);
        Assert.Contains("from-relocating", target.State.InstanceHandlerMarkers);
        Assert.DoesNotContain("from-relocating", source.State.InstanceHandlerMarkers);
    }

    [Fact]
    public async Task InstanceSpotRequestSealedForRelocationDuringLookup_RunsOnServingPeer()
    {
        const string spotId = "inst-sealed-during-lookup";
        var targetKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var lookupHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLookup = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var heldOnce = 0;

        await using var source = await SpotCloseHost.StartAsync();
        await using var target = await SpotCloseHost.StartAsync(source.Store);
        using var ready = new CancellationTokenSource(Wait);
        await Task.WhenAll(
            source.WaitForPeerAsync(target, ready.Token),
            target.WaitForPeerAsync(source, ready.Token)
        );
        Assert.True(await source.Runtime.PublishRetiringAsync(CancellationToken.None));

        source.Store.BeforeRead = async key =>
        {
            if (
                string.Equals(key.Value, targetKey.Value, StringComparison.Ordinal)
                && Interlocked.Exchange(ref heldOnce, 1) == 0
            )
            {
                lookupHeld.TrySetResult();
                await releaseLookup.Task.WaitAsync(Wait).ConfigureAwait(false);
            }
        };
        try
        {
            var request = source.RequestInstanceAsync(spotId, "after-seal", Wait);
            await lookupHeld.Task.WaitAsync(Wait).ConfigureAwait(false);
            Assert.True(source.Runtime.DrainAdmission.TrySealRelocationFence());
            Assert.True(source.Runtime.DrainAdmission.IsSealed);
            Assert.Equal(ZLinkDrainOwner.Relocation, source.Runtime.DrainAdmission.DrainOwner);
            releaseLookup.TrySetResult();

            var reply = await request.WaitAsync(Wait).ConfigureAwait(false);
            Assert.Equal("after-seal", reply.Marker);
            Assert.Contains("after-seal", target.State.InstanceHandlerMarkers);
            Assert.DoesNotContain("after-seal", source.State.InstanceHandlerMarkers);
        }
        finally
        {
            releaseLookup.TrySetResult();
            source.Store.BeforeRead = null;
        }
    }

    [Theory]
    [InlineData("shutdown-draining")]
    [InlineData("shutdown-sealed")]
    [InlineData("relocated-sealed")]
    public async Task AlreadyAdmittedInstanceSpotRequest_RejectsWithShuttingDownWhenTerminalDuringLookup(
        string mode
    )
    {
        var spotId = $"inst-terminal-{mode}";
        var targetKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var lookupHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLookup = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var heldOnce = 0;

        await using var source = await SpotCloseHost.StartAsync();
        await using var target = await SpotCloseHost.StartAsync(source.Store);
        using var ready = new CancellationTokenSource(Wait);
        await Task.WhenAll(
            source.WaitForPeerAsync(target, ready.Token),
            target.WaitForPeerAsync(source, ready.Token)
        );
        Assert.True(await source.Runtime.PublishRetiringAsync(CancellationToken.None));

        source.Store.BeforeRead = async key =>
        {
            if (
                string.Equals(key.Value, targetKey.Value, StringComparison.Ordinal)
                && Interlocked.Exchange(ref heldOnce, 1) == 0
            )
            {
                lookupHeld.TrySetResult();
                await releaseLookup.Task.WaitAsync(Wait).ConfigureAwait(false);
            }
        };
        try
        {
            var request = source.RequestInstanceAsync(spotId, mode, Wait);
            await lookupHeld.Task.WaitAsync(Wait).ConfigureAwait(false);
            switch (mode)
            {
                case "shutdown-draining":
                    Assert.True(source.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown));
                    break;
                case "shutdown-sealed":
                    source.Runtime.DrainAdmission.ClaimShutdown();
                    break;
                case "relocated-sealed":
                    source.Runtime.DrainAdmission.ClaimRelocated();
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(mode));
            }
            releaseLookup.TrySetResult();

            var error = await Assert
                .ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await request.WaitAsync(Wait).ConfigureAwait(false)
                )
                .ConfigureAwait(false);
            AssertKind(mode, ZLinkFrameworkErrorKind.ShuttingDown, error);
            Assert.DoesNotContain(mode, target.State.InstanceHandlerMarkers);
            Assert.DoesNotContain(mode, source.State.InstanceHandlerMarkers);
        }
        finally
        {
            releaseLookup.TrySetResult();
            source.Store.BeforeRead = null;
        }
    }

    [Fact]
    public async Task ReadyInstanceAndUserSpot_ExplicitTypeOrKindMismatch_FailsWithTypeMismatchBeforeMeshSelection()
    {
        const string instanceSpotId = "ready-instance-type-mismatch";
        const string otherType = "other-instance-type";
        var state = new SpotCloseProbeState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddScoped<SpotCloseScopedResource>();
        services.AddTransient<SpotCloseInstanceHandler>();
        services.AddTransient<SpotCloseInstanceSignalHandler>();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            options.AddRelocationStore(new InMemoryRelocationStore());
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddRouteMesh(SpotCloseHost.MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetSpotLimit(10)
                .Objects()
                .Server()
                .AddSpotFactory<SpotCloseProbeSpot>("room", static f => f.DisableRelocation())
                .AddInstanceSpotFactory<SpotCloseInstance>(
                    SpotCloseHost.InstanceType,
                    static factory => factory.DisableRelocation()
                );
            options.AddRouteMesh("extra-mesh").Listen("tcp://127.0.0.1:0").Objects().Client();
        });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var spotClient = provider.GetRequiredService<IZLinkSpotClient>();
            var spotManager = provider.GetRequiredService<IZLinkSpotManager>();

            var initial = await spotClient
                .RequestToSpot(instanceSpotId, new SpotCloseProbeRequest("init"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(Wait)
                .Async<SpotCloseInstanceReply>()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal("init", initial.Marker);

            var userSpot = await spotManager
                .Create("room")
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(Wait)
                .Async()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal(ZLinkSpotCreateState.Created, userSpot.State);

            foreach (var meshName in new string?[] { "unknown", null })
            {
                var label = meshName ?? "omitted";
                await AssertFaultedAsync(
                    $"ready-instance.Send.TypeMismatch({label})",
                    () =>
                        WithMesh(
                                spotClient
                                    .SendToSpot(instanceSpotId, new SpotCloseProbeSignal("bad"))
                                    .InstanceSpot(otherType),
                                meshName
                            )
                            .Async(),
                    ZLinkFrameworkErrorKind.TypeMismatch
                );
                await AssertFaultedAsync(
                    $"ready-instance.Request.TypeMismatch({label})",
                    () =>
                        WithMesh(
                                spotClient
                                    .RequestToSpot(instanceSpotId, new SpotCloseProbeRequest("bad"))
                                    .InstanceSpot(otherType),
                                meshName
                            )
                            .Timeout(Wait)
                            .Async<SpotCloseInstanceReply>()
                            .Reply,
                    ZLinkFrameworkErrorKind.TypeMismatch
                );
                await AssertFaultedAsync(
                    $"ready-user.Send.KindMismatch({label})",
                    () =>
                        WithMesh(
                                spotClient
                                    .SendToSpot(
                                        userSpot.Spot.SpotId,
                                        new SpotCloseProbeSignal("bad")
                                    )
                                    .InstanceSpot(SpotCloseHost.InstanceType),
                                meshName
                            )
                            .Async(),
                    ZLinkFrameworkErrorKind.TypeMismatch
                );
                await AssertFaultedAsync(
                    $"ready-user.Request.KindMismatch({label})",
                    () =>
                        WithMesh(
                                spotClient
                                    .RequestToSpot(
                                        userSpot.Spot.SpotId,
                                        new SpotCloseProbeRequest("bad")
                                    )
                                    .InstanceSpot(SpotCloseHost.InstanceType),
                                meshName
                            )
                            .Timeout(Wait)
                            .Async<SpotCloseInstanceReply>()
                            .Reply,
                    ZLinkFrameworkErrorKind.TypeMismatch
                );
            }
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    [Fact]
    public async Task ReadyInstanceSpot_SkipsMeshSelectionAndCreationAdmission_WhileMissingChecksBoth()
    {
        const string spotId = "ready-instance-probe";
        var state = new SpotCloseProbeState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddTransient<SpotCloseInstanceHandler>();
        services.AddTransient<SpotCloseInstanceSignalHandler>();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            options.AddRelocationStore(new InMemoryRelocationStore());
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddRouteMesh(SpotCloseHost.MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetSpotLimit(10)
                .Objects()
                .Server()
                .AddInstanceSpotFactory<SpotCloseInstance>(
                    SpotCloseHost.InstanceType,
                    static factory => factory.DisableRelocation()
                );
            options.AddRouteMesh("extra-mesh").Listen("tcp://127.0.0.1:0").Objects().Client();
        });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
            var spotClient = provider.GetRequiredService<IZLinkSpotClient>();

            // Create the existing Ready Instance Spot on the serving Mesh.
            var initial = await spotClient
                .RequestToSpot(spotId, new SpotCloseProbeRequest("init"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(Wait)
                .Async<SpotCloseInstanceReply>()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal("init", initial.Marker);

            // With 2 object Meshes and omitted InMesh, Ready succeeds while Missing fails with InvalidOperation.
            var readyReply = await spotClient
                .RequestToSpot(spotId, new SpotCloseProbeRequest("existing-no-mesh"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .Timeout(Wait)
                .Async<SpotCloseInstanceReply>()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal("existing-no-mesh", readyReply.Marker);
            await spotClient
                .SendToSpot(spotId, new SpotCloseProbeSignal("existing-send"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .Async()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);

            await AssertFaultedAsync(
                "missing.instance.Request.Async(omitted)",
                () =>
                    spotClient
                        .RequestToSpot("missing-no-mesh", new SpotCloseProbeRequest("miss"))
                        .InstanceSpot(SpotCloseHost.InstanceType)
                        .Timeout(Wait)
                        .Async<SpotCloseInstanceReply>()
                        .Reply,
                ZLinkFrameworkErrorKind.InvalidOperation
            );
            await AssertFaultedAsync(
                "missing.instance.Send.Async(omitted)",
                () =>
                    spotClient
                        .SendToSpot("missing-no-mesh-send", new SpotCloseProbeSignal("miss"))
                        .InstanceSpot(SpotCloseHost.InstanceType)
                        .Async(),
                ZLinkFrameworkErrorKind.InvalidOperation
            );

            // During Relocation, Ready still succeeds even with an unknown InMesh,
            // while Missing is exempt from Relocation creation rejection and reports NotFound.
            Assert.True(runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Relocation));

            var relocatingReadyReply = await spotClient
                .RequestToSpot(spotId, new SpotCloseProbeRequest("relocating-existing"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .InMesh("missing-mesh")
                .Timeout(Wait)
                .Async<SpotCloseInstanceReply>()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);
            Assert.Equal("relocating-existing", relocatingReadyReply.Marker);
            await spotClient
                .SendToSpot(spotId, new SpotCloseProbeSignal("relocating-existing-send"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .InMesh("missing-mesh")
                .Async()
                .AsTask()
                .WaitAsync(Wait)
                .ConfigureAwait(false);

            await AssertFaultedAsync(
                "missing.instance.Request.Async(relocating)",
                () =>
                    spotClient
                        .RequestToSpot("missing-relocating", new SpotCloseProbeRequest("miss"))
                        .InstanceSpot(SpotCloseHost.InstanceType)
                        .InMesh("missing-mesh")
                        .Timeout(Wait)
                        .Async<SpotCloseInstanceReply>()
                        .Reply,
                ZLinkFrameworkErrorKind.NotFound
            );
            await AssertFaultedAsync(
                "missing.instance.Send.Async(relocating)",
                () =>
                    spotClient
                        .SendToSpot("missing-relocating-send", new SpotCloseProbeSignal("miss"))
                        .InstanceSpot(SpotCloseHost.InstanceType)
                        .InMesh("missing-mesh")
                        .Async(),
                ZLinkFrameworkErrorKind.NotFound
            );
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static async Task AssertAllCreateVariantsAsync(
        TestHost host,
        string? meshName,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        await AssertUserSpotAndActorCreateVariantsAsync(host, meshName, expectedKind);
        await AssertInstanceSpotVariantsAsync(host, meshName, expectedKind);
    }

    private static async Task AssertUserSpotAndActorCreateVariantsAsync(
        TestHost host,
        string? meshName,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        await AssertFaultedAsync(
            "spot.Create.Async",
            () => WithMesh(host.Spots.Create("room"), meshName).Async(),
            expectedKind
        );
        await AssertFaultedAsync(
            "spot.GetOrCreate.Async",
            () => WithMesh(host.Spots.GetOrCreate("room-1", "room"), meshName).Async(),
            expectedKind
        );
        await AssertSyncFailureAsync(
            "spot.Create.Submit",
            () => WithMesh(host.Spots.Create("room"), meshName).Submit(),
            expectedKind
        );
        await AssertSyncFailureAsync(
            "spot.GetOrCreate.Submit",
            () => WithMesh(host.Spots.GetOrCreate("room-2", "room"), meshName).Submit(),
            expectedKind
        );

        await AssertFaultedAsync(
            "actor.Create.Async",
            () => WithMesh(host.Actors.Create("actor-1", "player"), meshName).Async(),
            expectedKind
        );
        await AssertFaultedAsync(
            "actor.GetOrCreate.Async",
            () => WithMesh(host.Actors.GetOrCreate("actor-1", "player"), meshName).Async(),
            expectedKind
        );
        await AssertSyncFailureAsync(
            "actor.Create.Submit",
            () => WithMesh(host.Actors.Create("actor-2", "player"), meshName).Submit(),
            expectedKind
        );
        await AssertSyncFailureAsync(
            "actor.GetOrCreate.Submit",
            () => WithMesh(host.Actors.GetOrCreate("actor-2", "player"), meshName).Submit(),
            expectedKind
        );
    }

    private static async Task AssertInstanceSpotVariantsAsync(
        TestHost host,
        string? meshName,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        await AssertFaultedAsync(
            "instance.Send.Async",
            () =>
                WithMesh(
                        host.SpotClient.SendToSpot("cart-send-1", new SpotCloseProbeSignal("s"))
                            .InstanceSpot("cart"),
                        meshName
                    )
                    .Async(),
            expectedKind
        );
        await AssertFaultedAsync(
            "instance.Request.Async",
            () =>
                WithMesh(
                        host.SpotClient.RequestToSpot("cart-req-1", new SpotCloseProbeRequest("r"))
                            .InstanceSpot("cart"),
                        meshName
                    )
                    .Timeout(Wait)
                    .Async<SpotCloseInstanceReply>()
                    .Reply,
            expectedKind
        );
    }

    private static IZLinkSpotCreateCall WithMesh(IZLinkSpotCreateCall call, string? meshName) =>
        meshName is null ? call : call.InMesh(meshName);

    private static IZLinkSpotGetOrCreateCall WithMesh(
        IZLinkSpotGetOrCreateCall call,
        string? meshName
    ) => meshName is null ? call : call.InMesh(meshName);

    private static IZLinkActorCreateCall WithMesh(IZLinkActorCreateCall call, string? meshName) =>
        meshName is null ? call : call.InMesh(meshName);

    private static IZLinkActorGetOrCreateCall WithMesh(
        IZLinkActorGetOrCreateCall call,
        string? meshName
    ) => meshName is null ? call : call.InMesh(meshName);

    private static IZLinkSpotSendCall WithMesh(IZLinkSpotSendCall call, string? meshName) =>
        meshName is null ? call : call.InMesh(meshName);

    private static IZLinkSpotRequestCall WithMesh(IZLinkSpotRequestCall call, string? meshName) =>
        meshName is null ? call : call.InMesh(meshName);

    private static async Task AssertFaultedAsync(
        string operation,
        Func<ValueTask> call,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var pending = call();
        var error = await Assert
            .ThrowsAsync<ZLinkFrameworkException>(async () =>
                await pending.AsTask().WaitAsync(Wait).ConfigureAwait(false)
            )
            .ConfigureAwait(false);
        AssertKind(operation, expectedKind, error);
    }

    private static async Task AssertFaultedAsync<TResult>(
        string operation,
        Func<ValueTask<TResult>> call,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var pending = call();
        var error = await Assert
            .ThrowsAsync<ZLinkFrameworkException>(async () =>
                await pending.AsTask().WaitAsync(Wait).ConfigureAwait(false)
            )
            .ConfigureAwait(false);
        AssertKind(operation, expectedKind, error);
    }

    private static Task AssertSyncFailureAsync(
        string operation,
        Action call,
        ZLinkFrameworkErrorKind expectedKind
    ) =>
        Task.Run(() =>
        {
            var error = Assert.Throws<ZLinkFrameworkException>(call);
            AssertKind(operation, expectedKind, error);
        });

    private static void AssertKind(
        string operation,
        ZLinkFrameworkErrorKind expectedKind,
        ZLinkFrameworkException actual
    ) =>
        Assert.True(
            expectedKind == actual.Kind,
            $"{operation}: Expected {expectedKind}, got {actual.Kind}: {actual.Message}"
        );

    private static async Task<TestHost> CreateHostWithStoreAsync(
        params (string MeshName, bool ObjectRole)[] nodes
    )
    {
        var host = new HostBuilder()
            .ConfigureServices(services =>
                services.AddZLinkFramework(options =>
                {
                    options.UseTestLocationStore();
                    foreach (var (meshName, objectRole) in nodes)
                    {
                        var mesh = options
                            .AddRouteMesh(meshName)
                            .Listen($"inproc://obj-mesh-err-{Guid.NewGuid():N}");
                        if (objectRole)
                            mesh.Objects().Client();
                        else
                            mesh.Channel("outbound").Client();
                    }
                })
            )
            .Build();
        await host.StartAsync().ConfigureAwait(false);
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        return new TestHost(
            host,
            services: null,
            runtime,
            host.Services.GetService<IZLinkSpotManager>() ?? runtime,
            host.Services.GetService<IZLinkActorManager>() ?? new ZLinkActorManagerService(runtime),
            host.Services.GetRequiredService<IZLinkSpotClient>()
        );
    }

    private static async Task<TestHost> CreateHostWithoutStoreAsync(
        params (string NodeName, string MeshName)[] nodes
    )
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        foreach (var (nodeName, meshName) in nodes)
        {
            registration.SpotNodes[nodeName] = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = nodeName,
                SpotMeshChannelName = meshName,
                RoutingId = RoutingId.From($"{nodeName}-{Guid.NewGuid():N}"),
                Router = new ZLinkSpotRouterCapabilityRegistration
                {
                    BindEndpoint = $"inproc://obj-mesh-err-{Guid.NewGuid():N}",
                },
            };
        }
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ZLinkDotNetBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        await runtime.StartAsync(CancellationToken.None).ConfigureAwait(false);
        return new TestHost(
            host: null,
            services,
            runtime,
            runtime,
            new ZLinkActorManagerService(runtime),
            new ZLinkSpotClient(runtime)
        );
    }

    private sealed class MeshScanSpyLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        public ConcurrentBag<string> ScannedPrefixes { get; } = [];

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ScannedPrefixes.Add(request.Prefix);
            return inner.ScanAsync(request, cancellationToken);
        }
    }

    private sealed class TestHost(
        IHost? host,
        ServiceProvider? services,
        ZLinkFrameworkRuntime runtime,
        IZLinkSpotManager spots,
        IZLinkActorManager actors,
        IZLinkSpotClient spotClient
    ) : IAsyncDisposable
    {
        public ZLinkFrameworkRuntime Runtime => runtime;
        public IZLinkSpotManager Spots => spots;
        public IZLinkActorManager Actors => actors;
        public IZLinkSpotClient SpotClient => spotClient;

        public async ValueTask DisposeAsync()
        {
            if (host is not null)
            {
                await host.StopAsync().ConfigureAwait(false);
                host.Dispose();
                return;
            }
            await runtime.StopAsync(CancellationToken.None).ConfigureAwait(false);
            if (services is not null)
                await services.DisposeAsync().ConfigureAwait(false);
        }
    }
}
