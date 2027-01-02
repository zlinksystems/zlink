using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;
using Zlink.Framework.Tests;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RouteChangeProxyTests
{
    [Fact]
    public async Task Connection_before_ForwardTo_does_not_fail_proxy_and_later_connections_forward()
    {
        var proxy = new RouteChangeProxy();
        var proxyEndpoint = new Uri(proxy.Endpoint);

        using (var earlyClient = new TcpClient())
        {
            await earlyClient.ConnectAsync(proxyEndpoint.Host, proxyEndpoint.Port);
            await WaitForDisconnectAsync(earlyClient);
        }

        using var upstreamReservation = TestPortReservation.Acquire(IPAddress.Loopback);
        var upstreamListener = new TcpListener(IPAddress.Loopback, upstreamReservation.Port);
        upstreamListener.Start();
        using var stopEcho = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var echoTask = EchoOnceAsync(upstreamListener, stopEcho.Token);

        try
        {
            proxy.ForwardTo(upstreamReservation.TcpLoopbackEndpoint);

            using var client = new TcpClient();
            await client.ConnectAsync(proxyEndpoint.Host, proxyEndpoint.Port);
            var stream = client.GetStream();
            var payload = Encoding.UTF8.GetBytes("ping");
            await stream.WriteAsync(payload, stopEcho.Token);

            var reply = new byte[payload.Length];
            await stream.ReadExactlyAsync(reply, stopEcho.Token);
            Assert.Equal("ping", Encoding.UTF8.GetString(reply));
            client.Close();

            await echoTask;
        }
        finally
        {
            upstreamListener.Stop();
            await proxy.DisposeAsync();
        }
    }

    [Fact]
    public async Task Endpoint_uses_reserved_port_range()
    {
        await using var proxy = new RouteChangeProxy();
        var port = new Uri(proxy.Endpoint).Port;

        Assert.InRange(
            port,
            TestPortReservation.RangeStart,
            TestPortReservation.RangeEndExclusive - 1
        );
    }

    [Fact]
    public async Task Relay_failure_after_ForwardTo_still_surfaces_on_dispose()
    {
        using var closedPort = TestPortReservation.Acquire(IPAddress.Loopback);
        var proxy = new RouteChangeProxy();
        var proxyEndpoint = new Uri(proxy.Endpoint);
        proxy.ForwardTo(closedPort.TcpLoopbackEndpoint);

        using (var client = new TcpClient())
        {
            await client.ConnectAsync(proxyEndpoint.Host, proxyEndpoint.Port);
            await WaitForDisconnectAsync(client);
        }

        await Assert.ThrowsAsync<SocketException>(() => proxy.DisposeAsync().AsTask());
    }

    private static async Task WaitForDisconnectAsync(TcpClient client)
    {
        var buffer = new byte[1];
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            var read = await client.GetStream().ReadAsync(buffer, timeout.Token);
            Assert.Equal(0, read);
        }
        catch (IOException) when (!timeout.IsCancellationRequested) { }
    }

    private static async Task EchoOnceAsync(
        TcpListener listener,
        CancellationToken cancellationToken
    )
    {
        using var server = await listener.AcceptTcpClientAsync(cancellationToken);
        var stream = server.GetStream();
        var buffer = new byte[64];
        var read = await stream.ReadAsync(buffer, cancellationToken);
        if (read > 0)
            await stream.WriteAsync(buffer.AsMemory(0, read), cancellationToken);
    }
}
