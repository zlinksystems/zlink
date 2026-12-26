using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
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
            var instanceFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await single
                    .Runtime.ActivateInstanceSpotAsync(
                        new InstanceSpotIntentAddress("mesh-a", "cart", "cart-1"),
                        [],
                        request: true,
                        Wait,
                        metadata: null,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(Wait)
            );
            AssertKind(ZLinkFrameworkErrorKind.NotConfigured, instanceFailure);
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
    public async Task InMeshMatchingSpotMeshChannelName_FindsObjectRoleNode()
    {
        await using var host = await CreateHostWithoutStoreAsync(("node-1", "world-mesh"));
        host.Runtime.Registration.SpotNodes["node-1"].ObjectRoleSelected = true;
        host.Runtime.Registration.SpotNodes["node-1"].ObjectRole = ZLinkMeshNodeObjectRole.Client;
        var resolved = host.Runtime.ResolveActorCreationSource("world-mesh");
        Assert.Equal("node-1", resolved.Name);
        await AssertAllCreateVariantsAsync(
            host,
            meshName: "world-mesh",
            ZLinkFrameworkErrorKind.NotConfigured
        );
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

    private static async Task AssertAllCreateVariantsAsync(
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

    private static async Task AssertFaultedAsync(
        string operation,
        Func<ValueTask<ZLinkSpotCreateResult>> call,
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

    private static async Task AssertFaultedAsync(
        string operation,
        Func<ValueTask<ZLinkActorCreateResult>> call,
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
        ZLinkFrameworkErrorKind expectedKind,
        ZLinkFrameworkException actual
    ) => AssertKind("operation", expectedKind, actual);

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
            host.Services.GetService<IZLinkActorManager>() ?? new ZLinkActorManagerService(runtime)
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
            new ZLinkActorManagerService(runtime)
        );
    }

    private sealed class TestHost(
        IHost? host,
        ServiceProvider? services,
        ZLinkFrameworkRuntime runtime,
        IZLinkSpotManager spots,
        IZLinkActorManager actors
    ) : IAsyncDisposable
    {
        public ZLinkFrameworkRuntime Runtime => runtime;
        public IZLinkSpotManager Spots => spots;
        public IZLinkActorManager Actors => actors;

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
