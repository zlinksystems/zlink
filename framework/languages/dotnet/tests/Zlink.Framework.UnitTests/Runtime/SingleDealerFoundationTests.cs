using System.Reflection;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed class SingleDealerFoundationTests
{
    [Fact]
    public async Task SubmitFailureMapper_MapsEMsgSizeToRejected()
    {
        await using var context = Zlink.CreateContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();

        router.SetRoutingId(RoutingId.From("router-emsgsize"));
        router.Options.MaxMessageSize = 64;
        router.Bind("tcp://127.0.0.1:*");
        var endpoint = router.Options.LastEndpoint;

        dealer.SetRoutingId(RoutingId.From("dealer-emsgsize"));
        dealer.Options.Immediate = true;
        dealer.Options.Linger = TimeSpan.Zero;
        using var monitor = dealer.OpenMonitor(SocketEvent.ConnectionReady);
        dealer.Connect(endpoint);

        // Wait until the peer handshake advertises router's MaxMessageSize=64 to dealer.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        var ready = false;
        while (DateTime.UtcNow < deadline)
        {
            if (monitor.TryRecv(out var evt) && evt.Event == MonitorEventType.ConnectionReady)
            {
                ready = true;
                break;
            }
            await Task.Delay(10);
        }
        Assert.True(ready, "DEALER did not reach ConnectionReady.");

        ZlinkSubmitException? caught = null;
        var payload = new byte[512];
        try
        {
            using var message = Message.From(payload);
            await dealer.Send().Message(message).Async().EnsureAcceptedAsync();
        }
        catch (ZlinkSubmitException ex)
        {
            caught = ex;
        }

        Assert.NotNull(caught);
        Assert.True(caught!.IsMessageTooLarge);

        var mapped = ZLinkSubmitFailureMapper.CreateException(caught, "ClientServer send");
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, mapped.Kind);
        Assert.Equal(ZLinkRetryAdvice.DoNotRetry, mapped.RetryAdvice);
    }

    [Fact]
    public async Task MonitorEventMapping_PreservesConnectionId()
    {
        await using var context = Zlink.CreateContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();

        router.SetRoutingId(RoutingId.From("router-connid"));
        using var routerMonitor = router.OpenMonitor(SocketEvent.ConnectionReady);
        router.Bind("tcp://127.0.0.1:*");
        var endpoint = router.Options.LastEndpoint;

        dealer.SetRoutingId(RoutingId.From("dealer-connid"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(endpoint);

        MonitorEvent? observed = null;
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (routerMonitor.TryRecv(out var evt) && evt.Event == MonitorEventType.ConnectionReady)
            {
                observed = evt;
                break;
            }
            await Task.Delay(10);
        }

        Assert.NotNull(observed);
        Assert.True(observed!.Value.ConnectionId > 0);

        var mapped = observed.Value.ToFramework();
        Assert.Equal(observed.Value.ConnectionId, mapped.ConnectionId);
        Assert.Equal(observed.Value.Flags, mapped.Flags);
        Assert.Equal(observed.Value.RemoteAddr, mapped.RemoteAddr);
    }
}
