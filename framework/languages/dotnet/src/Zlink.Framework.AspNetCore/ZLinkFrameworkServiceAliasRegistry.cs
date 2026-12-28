using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Zlink.Framework.AspNetCore;

internal readonly record struct ZLinkFrameworkServiceAlias(
    Type ServiceType,
    Type ImplementationType,
    ServiceDescriptor Descriptor
);

internal sealed class ZLinkFrameworkServiceAliasRegistry(IServiceCollection services)
{
    private readonly List<ZLinkFrameworkServiceAlias> _aliases = [];
    private readonly IServiceCollection _services = services;

    internal IReadOnlyList<ZLinkFrameworkServiceAlias> Aliases => _aliases;

    internal void Register(Type serviceType, Type implementationType, ServiceDescriptor descriptor)
    {
        if (
            !typeof(IDisposable).IsAssignableFrom(implementationType)
            && !typeof(IAsyncDisposable).IsAssignableFrom(implementationType)
        )
            return;
        _aliases.Add(new ZLinkFrameworkServiceAlias(serviceType, implementationType, descriptor));
    }

    internal bool IsCurrent(ZLinkFrameworkServiceAlias alias) =>
        ReferenceEquals(
            _services.LastOrDefault(descriptor =>
                descriptor.ServiceType == alias.ServiceType && !descriptor.IsKeyedService
            ),
            alias.Descriptor
        );
}

internal sealed class ZLinkHostedServiceAdapter<TService>(TService service) : IHostedService
    where TService : class, IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) =>
        service.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) =>
        service.StopAsync(cancellationToken);
}
