using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
using Xunit;

public sealed partial class StreamConnectorTests
{
    [Fact]
    public void UdpEndpointRequiresTokenAndFallbackConfiguration()
    {
        var failure = Assert.Throws<ZlinkStreamException>(() =>
            ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions { Endpoint = new Uri("udp://127.0.0.1:12345") }
            )
        );

        Assert.Equal(ZlinkStreamErrorCode.ConfigurationError, failure.Error.Code);
        Assert.Contains("UDP connect options", failure.Error.Message);
    }

    [Theory]
    [InlineData("tls")]
    [InlineData("wss")]
    public async Task StrictCertificateFailureReportsTlsValidationFailed(string scheme)
    {
        using var certificate = CreateSelfSignedCertificate();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var server = Task.Run(async () =>
        {
            using var accepted = await listener.AcceptTcpClientAsync();
            await using var ssl = new SslStream(accepted.GetStream(), false);
            var failure = await Record.ExceptionAsync(() =>
                ssl.AuthenticateAsServerAsync(certificate)
            );
            Assert.True(
                failure
                    is null
                        or System.Security.Authentication.AuthenticationException
                        or IOException
            );
        });
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"{scheme}://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            }
        );
        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Connect.Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.TlsValidationFailed, failure.Error.Code);
        Assert.NotNull(failure.Error.Exception);
        await server;
    }

    [Fact]
    public async Task TlsProtocolFailureReportsDisconnected()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var server = Task.Run(async () =>
        {
            using var accepted = await listener.AcceptTcpClientAsync();
            var buffer = new byte[1024];
            await accepted.GetStream().ReadAsync(buffer);
            await accepted
                .GetStream()
                .WriteAsync(Encoding.ASCII.GetBytes("HTTP/1.1 400 Bad Request\r\n\r\n"));
            while (await accepted.GetStream().ReadAsync(buffer) > 0) { }
        });
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tls://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            }
        );
        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Connect.Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.Disconnected, failure.Error.Code);
        Assert.IsType<System.Security.Authentication.AuthenticationException>(
            failure.Error.Exception
        );
        await server;
    }

    [Theory]
    [InlineData("tcp")]
    [InlineData("tls")]
    public async Task CanceledStreamConnectReportsCancellation(string scheme)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await ZlinkStreamTransportFactory.ConnectAsync(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri($"{scheme}://127.0.0.1:{endpoint.Port}"),
                },
                cancellation.Token
            )
        );
    }

    [Fact]
    public async Task CanceledWebSocketCloseStillDisposesTransport()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var app = builder.Build();
        app.UseWebSockets();
        var server = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        app.Map(
            "/canceled-close",
            async (HttpContext context) =>
            {
                try
                {
                    using var socket = await context.WebSockets.AcceptWebSocketAsync();
                    var buffer = new byte[1];
                    try
                    {
                        await socket.ReceiveAsync(buffer, CancellationToken.None);
                    }
                    catch (WebSocketException) { }
                    server.TrySetResult();
                }
                catch (Exception exception)
                {
                    server.TrySetException(exception);
                }
            }
        );
        await app.StartAsync();
        var address = new Uri(app.Urls.Single());
        using var client = new ClientWebSocket();
        await client.ConnectAsync(
            new Uri($"ws://127.0.0.1:{address.Port}/canceled-close/"),
            CancellationToken.None
        );
        var connection = new WebSocketConnection(client);
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();

        // Close aborts the socket without a close handshake, so there is nothing for the
        // canceled token to stop (stream-connector spec §7).
        await connection.CloseAsync(canceled.Token);

        Assert.Equal(WebSocketState.Closed, client.State);
        await server.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task StreamCloseFailureStillDisposesTcpClient()
    {
        using var tcp = new TcpClient();
        var failure = new InvalidOperationException("expected stream dispose failure");
        var connection = new StreamConnection(tcp, new FaultingDisposeStream(failure));

        var observed = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await connection.CloseAsync(CancellationToken.None)
        );

        Assert.Same(failure, observed);
        Assert.Null(tcp.Client);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TcpRoundTripsLargePayload(bool compress)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var headerCodec = new ZlinkStreamHeaderCodec();
        var payload = new byte[256 * 1024];
        payload[0] = 0x12;
        payload[^1] = 0x34;

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tcp://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
            }
        );
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.On(
            "large",
            (message, _) =>
            {
                received.SetResult(message.Payload.Payload.ToArray());
                return ValueTask.CompletedTask;
            }
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await connector.Connect.Async(deadline.Token);
        using var tcp = await listener.AcceptTcpClientAsync(deadline.Token);
        await using var stream = tcp.GetStream();

        var send = connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
            .PacketName("large");
        if (compress)
            send.Compress();
        var sent = send.Async(deadline.Token).AsTask();
        var packet = await ReadPacketAsync(stream).WaitAsync(deadline.Token);
        await sent;
        var header = headerCodec.Decode(packet.Header);
        Assert.Equal("large", header.Name);
        Assert.Equal(ZlinkStreamCodec.Raw, header.Codec);
        Assert.Equal(compress, header.Flags.HasFlag(ZlinkStreamHeaderFlags.PayloadCompressed));
        if (compress)
            Assert.True(packet.Payload.Length < 64 * 1024);
        else
            Assert.Equal(payload, packet.Payload);

        await WritePacketAsync(stream, packet.Header, packet.Payload).WaitAsync(deadline.Token);
        Assert.Equal(payload, await received.Task.WaitAsync(deadline.Token));
    }

    [Fact]
    public async Task TcpReceiveDispatchesMultipleHeaderPacketsInOrder()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var headerCodec = new ZlinkStreamHeaderCodec();
        var receivedAll = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync();
            await using var stream = tcp.GetStream();
            await WritePacketAsync(
                stream,
                headerCodec
                    .Encode(
                        new ZlinkStreamHeader(
                            ZlinkStreamMessageKind.Send,
                            ZlinkStreamCodec.Raw,
                            ZlinkStreamHeaderFlags.None,
                            null,
                            "h1",
                            ZlinkStreamMetadata.Empty
                        )
                    )
                    .ToArray(),
                "b1"u8.ToArray()
            );
            await WritePacketAsync(
                stream,
                headerCodec
                    .Encode(
                        new ZlinkStreamHeader(
                            ZlinkStreamMessageKind.Send,
                            ZlinkStreamCodec.Raw,
                            ZlinkStreamHeaderFlags.None,
                            null,
                            "h2",
                            ZlinkStreamMetadata.Empty
                        )
                    )
                    .ToArray(),
                "b2"u8.ToArray()
            );
            await receivedAll.Task.WaitAsync(TimeSpan.FromSeconds(5));
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tcp://127.0.0.1:{endpoint.Port}"),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
            }
        );
        var received = new List<string>();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connector.On(
            "h1",
            (message, _) =>
            {
                received.Add(
                    $"{message.Name}:{Encoding.UTF8.GetString(message.Payload.Payload.Span)}"
                );
                first.SetResult();
                return ValueTask.CompletedTask;
            }
        );
        connector.On(
            "h2",
            (message, _) =>
            {
                received.Add(
                    $"{message.Name}:{Encoding.UTF8.GetString(message.Payload.Payload.Span)}"
                );
                second.SetResult();
                receivedAll.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        await first.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await second.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(["h1:b1", "h2:b2"], received);
        await server;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WebSocketRoundTripsLargeBinaryFrame(bool compress)
    {
        using var deadline = new CancellationTokenSource();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var app = builder.Build();
        app.UseWebSockets();
        var headerCodec = new ZlinkStreamHeaderCodec();
        var serverFrame = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        app.Map(
            "/ws",
            async (HttpContext context) =>
            {
                try
                {
                    using var webSocket = await context.WebSockets.AcceptWebSocketAsync();
                    var frame = await ReceiveWebSocketMessageAsync(webSocket)
                        .WaitAsync(deadline.Token);
                    serverFrame.SetResult(frame);
                    await webSocket.SendAsync(
                        frame.AsMemory(0, frame.Length / 2),
                        WebSocketMessageType.Binary,
                        false,
                        deadline.Token
                    );
                    await webSocket.SendAsync(
                        frame.AsMemory(frame.Length / 2),
                        WebSocketMessageType.Binary,
                        true,
                        deadline.Token
                    );
                }
                catch (Exception exception)
                {
                    serverFrame.TrySetException(exception);
                    throw;
                }
            }
        );
        await app.StartAsync();
        var address = new Uri(app.Urls.Single());
        deadline.CancelAfter(TimeSpan.FromSeconds(5));

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"ws://127.0.0.1:{address.Port}/ws/"),
                Heartbeat = DisabledHeartbeat(),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
            }
        );
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.On(
            "wh",
            (message, _) =>
            {
                received.SetResult(message.Payload.Payload.ToArray());
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async(deadline.Token);

        var payload = new byte[256 * 1024];
        payload[^1] = 0x34;

        var send = connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
            .PacketName("wh");
        if (compress)
            send.Compress();
        await send.Async(deadline.Token);

        var packet = DecodePacket(await serverFrame.Task.WaitAsync(deadline.Token));
        var header = headerCodec.Decode(packet.Header);
        Assert.Equal("wh", header.Name);
        Assert.Equal(ZlinkStreamCodec.Raw, header.Codec);
        Assert.Equal(compress, header.Flags.HasFlag(ZlinkStreamHeaderFlags.PayloadCompressed));
        if (compress)
            Assert.True(packet.Payload.Length < 64 * 1024);
        else
            Assert.Equal(payload, packet.Payload);
        Assert.Equal(payload, await received.Task.WaitAsync(deadline.Token));
    }

    [Fact]
    public async Task TlsSendWorksWithSkippedCertificateValidation()
    {
        using var certificate = CreateSelfSignedCertificate();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var headerCodec = new ZlinkStreamHeaderCodec();
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync();
            await using var ssl = new SslStream(tcp.GetStream(), false);
            await ssl.AuthenticateAsServerAsync(certificate);
            var packet = await ReadPacketAsync(ssl);
            var header = headerCodec.Decode(packet.Header);
            Assert.Equal("th", header.Name);
            Assert.Equal(ZlinkStreamCodec.Raw, header.Codec);
            Assert.Equal("tb", Encoding.UTF8.GetString(packet.Payload));
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tls://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                SkipServerCertificateValidation = true,
            }
        );
        await connector.Connect.Async();

        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "tb"u8.ToArray()))
            .PacketName("th")
            .Async();

        await server;
    }

    [Fact]
    public async Task TlsRoundTripsLargePayload()
    {
        using var certificate = CreateSelfSignedCertificate();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var headerCodec = new ZlinkStreamHeaderCodec();
        var payload = new byte[256 * 1024];
        payload[0] = 0x12;
        payload[^1] = 0x34;
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync(deadline.Token);
            await using var ssl = new SslStream(tcp.GetStream(), false);
            await ssl.AuthenticateAsServerAsync(certificate);
            var packet = await ReadPacketAsync(ssl).WaitAsync(deadline.Token);
            Assert.Equal("tl", headerCodec.Decode(packet.Header).Name);
            Assert.Equal(payload, packet.Payload);
            await WritePacketAsync(ssl, packet.Header, packet.Payload).WaitAsync(deadline.Token);
            await received.Task.WaitAsync(deadline.Token);
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tls://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                SkipServerCertificateValidation = true,
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
            }
        );
        using var subscription = connector.On(
            "tl",
            (message, _) =>
            {
                received.SetResult(message.Payload.Payload.ToArray());
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async(deadline.Token);

        await connector
            .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload))
            .PacketName("tl")
            .Async(deadline.Token);

        Assert.Equal(payload, await received.Task.WaitAsync(deadline.Token));
        await server;
    }

    [Fact]
    public async Task TlsConnectTimeoutDisposesAcceptedSocket()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var observedClientClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync();
            await using var stream = tcp.GetStream();
            var buffer = new byte[1024];
            while (await stream.ReadAsync(buffer).AsTask().WaitAsync(TimeSpan.FromSeconds(5)) > 0)
            { }

            observedClientClose.SetResult();
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tls://127.0.0.1:{endpoint.Port}"),
                Heartbeat = DisabledHeartbeat(),
                ConnectTimeout = TimeSpan.FromMilliseconds(100),
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                SkipServerCertificateValidation = true,
            }
        );

        var exception = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Connect.Async()
        );

        Assert.Equal(ZlinkStreamErrorCode.ConnectTimeout, exception.Error.Code);
        await observedClientClose.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await server;
    }

    private sealed class FaultingDisposeStream(Exception failure) : MemoryStream
    {
        public override ValueTask DisposeAsync() => ValueTask.FromException(failure);
    }
}
