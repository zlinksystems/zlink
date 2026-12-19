using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class SingleDealerServerTests
{
    public sealed record PingRequest(string Value);

    public sealed record PingReply(string Value);

    public sealed record OneWayNotice(string Value);

    public sealed class PingHandler : IZLinkRequestHandler<PingRequest, PingReply>
    {
        public ValueTask<PingReply> HandleAsync(
            PingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new PingReply(request.Value));
    }

    [Fact]
    public async Task ServerSocket_AppliesClientServerTcpLivenessAndInitialAndDynamicWeight()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(250)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = await state.RunStateAsync(() => state.ClientServerServerBundles["work"]);
            var router = Assert.IsAssignableFrom<IRouterSocket>(bundle.Socket);
            var identity = bundle.ClientServerServer!;

            Assert.Equal(1, router.Options.TcpKeepAlive);
            Assert.Equal(5, router.Options.TcpKeepAliveIdleSeconds);
            Assert.Equal(5, router.Options.TcpKeepAliveIntervalSeconds);
            Assert.Equal(2, router.Options.TcpKeepAliveCount);
            Assert.Equal(15_000, router.Options.TcpMaxRetransmitTimeout);
            Assert.Equal(250, router.Options.PeerWeight);

            await identity.SetWeightAsync(10_000);
            Assert.Equal(10_000, router.Options.PeerWeight);

            await identity.SetWeightAsync(0);
            Assert.Equal(0, router.Options.PeerWeight);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
