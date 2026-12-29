using Microsoft.Extensions.Hosting;

namespace Zlink.Framework.AspNetCore;

internal sealed class ZLinkFrameworkHostedService(ZLinkFrameworkHostRuntimeCoordinator runtime)
    : IHostedService,
        IAsyncDisposable,
        IDisposable
{
    public Task StartAsync(CancellationToken cancellationToken) =>
        runtime.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) =>
        runtime.StopAsync(cancellationToken);

    public async ValueTask DisposeAsync() =>
        await runtime.StopAsync(CancellationToken.None).ConfigureAwait(false);

    public void Dispose() =>
        Task.Run(() => runtime.StopAsync(CancellationToken.None)).GetAwaiter().GetResult();
}
