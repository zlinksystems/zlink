using System.Net;
using System.Net.Sockets;
using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_stream_socket
{
    [Fact]
    public void receive_mode_rejects_unspecified_and_is_fixed_after_bind()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            stream.Options.ReceiveMode = StreamReceiveMode.Unspecified);
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        stream.Bind(CoreTestSupport.NewEndpoint("tcp", "stream-mode"));
        Assert.Throws<ZlinkConfigException>(() =>
            stream.Options.ReceiveMode = StreamReceiveMode.Raw);
    }

    [Fact]
    public void packet_receive_decodes_header_body_and_source_route()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        string endpoint = CoreTestSupport.NewEndpoint("tcp", "stream-packet");
        int port = CoreTestSupport.ExtractPort(endpoint);
        stream.Bind(endpoint);
        using var client = new TcpClient();
        client.Connect(IPAddress.Loopback, port);
        CoreTestSupport.SendStreamPacket(client.GetStream(), "packet"u8);

        using var packet = StreamPacket.Create();
        Assert.True(stream.RecvPacket(packet));
        Assert.NotNull(packet.RoutingId);
        Assert.NotNull(packet.Header);
        Assert.Equal("packet", packet.Body!.GetString());
    }

    [Fact]
    public async Task packet_source_route_can_be_used_by_unified_send()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        string endpoint = CoreTestSupport.NewEndpoint("tcp", "stream-reply");
        int port = CoreTestSupport.ExtractPort(endpoint);
        stream.Bind(endpoint);
        using var client = new TcpClient();
        client.ReceiveTimeout = 5000;
        client.Connect(IPAddress.Loopback, port);
        CoreTestSupport.SendStreamPacket(client.GetStream(), "request"u8);

        using var packet = StreamPacket.Create();
        Assert.True(stream.RecvPacket(packet));
        using Message reply = Message.From("reply");
        await stream.Send(packet.RoutingId!.Value).Message(reply).Async().Admitted;

        byte[] echoed = new byte[5];
        int read = client.GetStream().Read(echoed);
        Assert.Equal(5, read);
        Assert.Equal("reply", System.Text.Encoding.UTF8.GetString(echoed));
    }

    [Fact]
    public void disconnect_rid_closes_accepted_client_and_returns_connect_not_found()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        string endpoint = CoreTestSupport.NewEndpoint("tcp", "stream-disconnect-rid");
        int port = CoreTestSupport.ExtractPort(endpoint);
        stream.Bind(endpoint);

        using var client = new TcpClient();
        client.ReceiveTimeout = 5000;
        client.Connect(IPAddress.Loopback, port);
        CoreTestSupport.SendStreamPacket(client.GetStream(), "disconnect-peer"u8);

        using var packet = StreamPacket.Create();
        Assert.True(stream.RecvPacket(packet));
        RoutingId peerRid = packet.RoutingId!.Value;
        stream.DisconnectRid(peerRid);

        Assert.Equal(0, client.GetStream().Read(new byte[1], 0, 1));
        ZlinkConnectException error = Assert.Throws<ZlinkConnectException>(
            () => stream.DisconnectRid(peerRid));
        Assert.Equal(ZlinkConnectException.ErrorCode.NotFound, error.Result);
        Assert.Equal(605, (int)error.Result);
    }

    [Theory]
    [InlineData(8)]
    [InlineData(64)]
    public void packet_parts_stay_held_until_the_packet_releases_them(int bodySize)
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        stream.Options.ReceiveTimeout = TimeSpan.FromSeconds(2);
        string endpoint = CoreTestSupport.NewEndpoint("tcp", "stream-held-parts");
        stream.Bind(endpoint);
        using var client = new TcpClient();
        client.Connect(IPAddress.Loopback, CoreTestSupport.ExtractPort(endpoint));
        using var first = StreamPacket.Create();
        using var second = StreamPacket.Create();

        byte[] firstBody = Enumerable.Repeat((byte)1, bodySize).ToArray();
        byte[] secondBody = Enumerable.Repeat((byte)2, bodySize).ToArray();
        CoreTestSupport.SendStreamPacket(client.GetStream(), firstBody, "first"u8);
        Assert.True(stream.RecvPacket(first));
        first.Header!.Dispose();
        first.Body!.Dispose();

        CoreTestSupport.SendStreamPacket(client.GetStream(), secondBody, "second"u8);
        Assert.True(stream.RecvPacket(second));
        Assert.False(stream.RecvPacket(first, RecvFlags.DontWait));
        Assert.True(first.IsEmpty);
        Assert.Equal("second", second.Header!.GetString());
        Assert.Equal(secondBody, second.Body!.ToArray());
    }

    [Fact]
    public void packet_dontwait_leaves_empty_output_empty()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var ctx = Zlink.CreateContext();
        using var stream = ctx.CreateStreamSocket();
        stream.Options.ReceiveMode = StreamReceiveMode.Packet;
        stream.Bind(CoreTestSupport.NewEndpoint("tcp", "stream-empty"));
        using var packet = StreamPacket.Create();
        Assert.False(stream.RecvPacket(packet, RecvFlags.DontWait));
        Assert.True(packet.IsEmpty);
    }
}
