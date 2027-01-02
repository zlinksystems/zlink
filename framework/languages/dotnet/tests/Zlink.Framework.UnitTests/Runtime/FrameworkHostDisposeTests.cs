using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class FrameworkHostDisposeTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Dispose_shuts_down_host_and_releases_runtime_resources(
        bool useHost,
        bool asynchronous
    )
    {
        var store = new ZLinkInMemoryLocationStore();
        using var reservedPort = TestPortReservation.Acquire();
        var port = reservedPort.Port;
        IHost? host = null;
        IServiceProvider? provider = null;
        if (useHost)
        {
            var builder = Host.CreateApplicationBuilder();
            Configure(builder.Services, store, port);
            host = builder.Build();
            provider = host.Services;
        }
        else
        {
            var services = new ServiceCollection();
            Configure(services, store, port);
            provider = services.BuildServiceProvider();
        }

        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locationRuntime = provider.GetRequiredService<ZLinkLocationRuntime>();
        var repository = provider.GetRequiredService<IZLinkLocationRepository>();
        IHostedService? hosted = null;
        IZLinkBackendRuntimeContext context;

        if (useHost)
        {
            await host!.StartAsync();
        }
        else
        {
            hosted = provider
                .GetServices<IHostedService>()
                .OfType<ZLinkFrameworkHostedService>()
                .Single();
            await hosted.StartAsync(CancellationToken.None);
        }

        _ = provider.GetRequiredService<IZLinkFrameworkRuntime>();
        _ = provider.GetRequiredService<IZLinkClientServerRuntime>();
        var ownerToken = await locationRuntime.GetOwnerTokenAsync();
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        var endpoint = state
            .ClientServerServerBundles.Values.Single()
            .ClientServerServer!.ReadAsync();
        Assert.Equal(port, new Uri((await endpoint).AdvertisedEndpoint).Port);
        context = Assert.IsAssignableFrom<IZLinkBackendRuntimeContext>(runtime.Context);
        _ = context.GetCoreHwmBudgetSnapshot();
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await repository.ReadOwnerLeaseAsync(ownerToken.OwnerId)
        );

        if (useHost)
        {
            if (asynchronous)
                await Task.Run(() => ((IAsyncDisposable)host!).DisposeAsync().AsTask())
                    .WaitAsync(Limit);
            else
                await Task.Run(() => host!.Dispose()).WaitAsync(Limit);
        }
        else if (asynchronous)
        {
            await Task.Run(() => ((IAsyncDisposable)provider!).DisposeAsync().AsTask())
                .WaitAsync(Limit);
        }
        else
        {
            await Task.Run(() => ((IDisposable)provider!).Dispose()).WaitAsync(Limit);
        }

        Assert.Throws<ObjectDisposedException>(() => context.GetCoreHwmBudgetSnapshot());
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await new ZLinkProviderLocationRepository(store)
                .ReadOwnerLeaseAsync(ownerToken.OwnerId)
                .AsTask()
                .WaitAsync(Limit)
        );
        using var rebound = new TcpListener(IPAddress.Loopback, port);
        rebound.Server.ExclusiveAddressUse = true;
        rebound.Start();
    }

    [Fact]
    public async Task Dispose_before_start_and_after_stop_is_safe()
    {
        var services = new ServiceCollection();
        Configure(services, new ZLinkInMemoryLocationStore());
        await using (var provider = services.BuildServiceProvider())
        {
            _ = provider
                .GetServices<IHostedService>()
                .OfType<ZLinkFrameworkHostedService>()
                .Single();
        }

        var stoppedServices = new ServiceCollection();
        Configure(stoppedServices, new ZLinkInMemoryLocationStore());
        var stoppedProvider = stoppedServices.BuildServiceProvider();
        var stoppedHosted = stoppedProvider
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        var disposable = Assert.IsAssignableFrom<IAsyncDisposable>(stoppedHosted);
        var syncDisposable = Assert.IsAssignableFrom<IDisposable>(stoppedHosted);
        await stoppedHosted.StartAsync(CancellationToken.None);
        await stoppedHosted.StopAsync(CancellationToken.None);
        await disposable.DisposeAsync();
        await disposable.DisposeAsync();
        syncDisposable.Dispose();
        syncDisposable.Dispose();
        await stoppedProvider.DisposeAsync();
    }

    [Fact]
    public async Task Dispose_after_startup_failure_is_safe()
    {
        var services = new ServiceCollection();
        Configure(services, new ZLinkInMemoryLocationStore());
        var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            hosted.StartAsync(cancellation.Token)
        );
        await provider.DisposeAsync().AsTask().WaitAsync(Limit);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dispose_after_listener_bind_failure_is_safe(bool asynchronous)
    {
        using var reservedPort = TestPortReservation.Acquire();
        var port = reservedPort.Port;
        using var blocker = new TcpListener(IPAddress.Loopback, port)
        {
            ExclusiveAddressUse = true,
        };
        blocker.Start();
        var store = new ZLinkInMemoryLocationStore();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            // Fail after the first listener has bound so startup cleanup owns partial state.
            options
                .AddClientServerChannel("started")
                .Server()
                .Listen(0)
                .AddSendHandler<WorkHandler, WorkMessage>();
            options
                .AddClientServerChannel("occupied")
                .Server()
                .Listen(port)
                .AddSendHandler<WorkHandler, WorkMessage>();
        });
        var host = builder.Build();
        var locationRuntime = host.Services.GetRequiredService<ZLinkLocationRuntime>();

        var startFailure = await Record.ExceptionAsync(() => host.StartAsync());
        Assert.NotNull(startFailure);
        IEnumerable<Exception> startFailures = startFailure is AggregateException aggregate
            ? aggregate.Flatten().InnerExceptions
            : [startFailure];
        Assert.True(
            startFailures.All(static failure => failure is not ObjectDisposedException),
            startFailure.ToString()
        );
        var ownerId = locationRuntime.OwnerId;

        if (asynchronous)
            await Task.Run(() => ((IAsyncDisposable)host).DisposeAsync().AsTask()).WaitAsync(Limit);
        else
            await Task.Run(host.Dispose).WaitAsync(Limit);

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await new ZLinkProviderLocationRepository(store)
                .ReadOwnerLeaseAsync(ownerId)
                .AsTask()
                .WaitAsync(Limit)
        );
        blocker.Stop();
        using var rebound = new TcpListener(IPAddress.Loopback, port);
        rebound.Server.ExclusiveAddressUse = true;
        rebound.Start();
    }

    [Fact]
    public async Task Stop_and_dispose_share_one_shutdown_operation()
    {
        var store = new BlockingOwnerLeaseReleaseStore(new ZLinkInMemoryLocationStore());
        var services = new ServiceCollection();
        Configure(services, store);
        var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await hosted.StartAsync(CancellationToken.None);
        var runtime = provider.GetRequiredService<IZLinkFrameworkRuntime>();
        var locationRuntime = provider.GetRequiredService<ZLinkLocationRuntime>();
        var ownerToken = await locationRuntime.GetOwnerTokenAsync();
        store.BlockOwnerLeaseRelease(ownerToken.OwnerId);
        var context = Assert.IsAssignableFrom<IZLinkBackendRuntimeContext>(
            provider.GetRequiredService<ZLinkFrameworkRuntime>().Context
        );

        var stopping = hosted.StopAsync(CancellationToken.None);
        await store.OwnerLeaseReleaseStarted.Task.WaitAsync(Limit);
        var disposing = ((IAsyncDisposable)hosted).DisposeAsync().AsTask();
        Assert.False(disposing.IsCompleted);
        store.ReleaseOwnerLeaseRelease();
        await Task.WhenAll(stopping, disposing).WaitAsync(Limit);

        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.Throws<ObjectDisposedException>(() => context.GetCoreHwmBudgetSnapshot());
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await new ZLinkProviderLocationRepository(store)
                .ReadOwnerLeaseAsync(ownerToken.OwnerId)
                .AsTask()
                .WaitAsync(Limit)
        );
        await provider.DisposeAsync().AsTask().WaitAsync(Limit);
    }

    [Fact]
    public async Task Registered_shared_disposable_aliases_are_preregistered()
    {
        var services = new ServiceCollection();
        Configure(services, new ZLinkInMemoryLocationStore());
        var provider = services.BuildServiceProvider();
        await using (provider)
        {
            var aliases = provider
                .GetRequiredService<ZLinkFrameworkServiceAliasRegistry>()
                .Aliases.ToHashSet();
            Assert.Contains(
                aliases,
                alias =>
                    alias.ServiceType == typeof(IHostedService)
                    && alias.ImplementationType == typeof(ZLinkLocationStoreInstanceOwner)
            );
            Assert.Contains(
                aliases,
                alias =>
                    alias.ServiceType == typeof(IHostedService)
                    && alias.ImplementationType == typeof(ZLinkSpotHandleWatchHost)
            );
            Assert.Contains(
                aliases,
                alias =>
                    alias.ServiceType == typeof(IZLinkClientServerRuntime)
                    && alias.ImplementationType == typeof(ZLinkClientServerRuntimeService)
            );
            Assert.Equal(
                new[] { typeof(ZLinkLocationStoreInstanceOwner), typeof(ZLinkSpotHandleWatchHost) },
                aliases
                    .Where(alias => alias.ServiceType == typeof(IHostedService))
                    .Select(alias => alias.ImplementationType)
            );
            var serviceTypes = services
                .Where(descriptor =>
                    descriptor.Lifetime == ServiceLifetime.Singleton
                    && !descriptor.ServiceType.ContainsGenericParameters
                )
                .Select(descriptor => descriptor.ServiceType)
                .Distinct()
                .ToArray();
            var instances = serviceTypes.SelectMany(serviceType =>
                provider.GetServices(serviceType).Select(instance => (serviceType, instance))
            );
            var missingAliases = instances
                .Where(static item => item.instance is IDisposable or IAsyncDisposable)
                .GroupBy(static item => item.instance, ReferenceEqualityComparer.Instance)
                .Where(static group => group.Count() > 1)
                .SelectMany(group =>
                    group
                        .Where(item => item.serviceType != item.instance.GetType())
                        .Where(item =>
                            !aliases.Any(alias =>
                                alias.ServiceType == item.serviceType
                                && alias.ImplementationType == item.instance.GetType()
                            )
                        )
                )
                .ToArray();

            Assert.Empty(missingAliases);
        }
    }

    [Fact]
    public async Task Late_alias_resolution_is_disposed_after_host_shutdown()
    {
        var services = new ServiceCollection();
        Configure(services, new ZLinkInMemoryLocationStore());
        services.AddSingleton<ShutdownOrderProbe>();
        var aliasDescriptor = ServiceDescriptor.Singleton<IShutdownOrderProbe>(static provider =>
            provider.GetRequiredService<ShutdownOrderProbe>()
        );
        services.Add(aliasDescriptor);
        var aliasRegistry = Assert.IsType<ZLinkFrameworkServiceAliasRegistry>(
            services
                .Single(descriptor =>
                    descriptor.ServiceType == typeof(ZLinkFrameworkServiceAliasRegistry)
                )
                .ImplementationInstance
        );
        aliasRegistry.Register(
            typeof(IShutdownOrderProbe),
            typeof(ShutdownOrderProbe),
            aliasDescriptor
        );

        var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await hosted.StartAsync(CancellationToken.None);
        var probe = Assert.IsType<ShutdownOrderProbe>(
            provider.GetRequiredService<IShutdownOrderProbe>()
        );

        await provider.DisposeAsync().AsTask().WaitAsync(Limit);

        Assert.True(probe.HostWasStoppedWhenDisposed);
    }

    [Fact]
    public async Task Host_start_skips_a_user_scoped_alias_override()
    {
        var factoryCalls = 0;
        var builder = new HostBuilder()
            .ConfigureServices(services =>
            {
                Configure(services, new ZLinkInMemoryLocationStore());
                services.AddScoped<IZLinkClientServerRuntime>(_ =>
                {
                    Interlocked.Increment(ref factoryCalls);
                    throw new InvalidOperationException(
                        "The scoped override must not be resolved."
                    );
                });
            })
            .UseDefaultServiceProvider(options => options.ValidateScopes = true);
        var host = builder.Build();

        await host.StartAsync();
        Assert.Equal(0, factoryCalls);
        await host.StopAsync();
        await ((IAsyncDisposable)host).DisposeAsync();

        Assert.Equal(0, factoryCalls);
    }

    [Fact]
    public async Task Host_start_skips_a_user_singleton_alias_override()
    {
        var factoryCalls = 0;
        var builder = new HostBuilder().ConfigureServices(services =>
        {
            Configure(services, new ZLinkInMemoryLocationStore());
            services.AddSingleton<IZLinkClientServerRuntime>(_ =>
            {
                Interlocked.Increment(ref factoryCalls);
                throw new InvalidOperationException("The singleton override must not be resolved.");
            });
        });
        var host = builder.Build();

        await host.StartAsync();
        Assert.Equal(0, factoryCalls);
        await host.StopAsync();
        await ((IAsyncDisposable)host).DisposeAsync();

        Assert.Equal(0, factoryCalls);
    }

    [Fact]
    public async Task Registered_singletons_support_synchronous_disposal()
    {
        var services = new ServiceCollection();
        Configure(services, new ZLinkInMemoryLocationStore());
        var provider = services.BuildServiceProvider();
        await using (provider)
        {
            var instances = services
                .Where(descriptor => descriptor.Lifetime == ServiceLifetime.Singleton)
                .Select(descriptor => descriptor.ServiceType)
                .Distinct()
                .SelectMany(serviceType => provider.GetServices(serviceType));
            var asyncOnlySingletons = instances
                .Where(static instance =>
                    instance is IAsyncDisposable && instance is not IDisposable
                )
                .Select(static instance => instance.GetType())
                .Distinct()
                .ToArray();

            Assert.Empty(asyncOnlySingletons);
        }
    }

    [Fact]
    public async Task Hosted_service_start_and_stop_order_is_preserved()
    {
        var builder = Host.CreateApplicationBuilder();
        Configure(builder.Services, new ZLinkInMemoryLocationStore());
        var host = builder.Build();
        var hostedServices = host.Services.GetServices<IHostedService>().ToArray();

        Assert.Collection(
            hostedServices,
            service => Assert.IsType<ZLinkFrameworkHostedService>(service),
            service =>
                Assert.IsType<ZLinkHostedServiceAdapter<ZLinkLocationStoreInstanceOwner>>(service),
            service => Assert.IsType<ZLinkHostedServiceAdapter<ZLinkSpotHandleWatchHost>>(service)
        );

        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        await host.StopAsync();
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        await ((IAsyncDisposable)host).DisposeAsync();
    }

    private static void Configure(
        IServiceCollection services,
        IZLinkLocationStore store,
        int port = 0
    ) =>
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .AddSendHandler<WorkHandler, WorkMessage>();
        });

    private sealed record WorkMessage(string Value);

    private interface IShutdownOrderProbe { }

    private sealed class ShutdownOrderProbe(IZLinkFrameworkRuntime runtime)
        : IShutdownOrderProbe,
            IDisposable
    {
        internal bool HostWasStoppedWhenDisposed { get; private set; }

        public void Dispose() =>
            HostWasStoppedWhenDisposed = runtime.Status.State == ZLinkFrameworkRuntimeState.Stopped;
    }

    private sealed class BlockingOwnerLeaseReleaseStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private readonly TaskCompletionSource _allowRelease = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private ZLinkStoreKey _ownerLeaseKey;
        private int _blockOwnerLeaseRelease;

        internal TaskCompletionSource OwnerLeaseReleaseStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void BlockOwnerLeaseRelease(string ownerId)
        {
            _ownerLeaseKey = ZLinkProviderLocationRepository.OwnerKey(ownerId);
            Volatile.Write(ref _blockOwnerLeaseRelease, 1);
        }

        internal void ReleaseOwnerLeaseRelease() => _allowRelease.TrySetResult();

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Delete>()
                    .Any(mutation => mutation.Key == _ownerLeaseKey)
                && Interlocked.Exchange(ref _blockOwnerLeaseRelease, 0) == 1
            )
            {
                OwnerLeaseReleaseStarted.TrySetResult();
                await _allowRelease.Task.ConfigureAwait(false);
            }

            return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class WorkHandler : IZLinkSendHandler<WorkMessage>
    {
        public ValueTask HandleAsync(
            WorkMessage message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
