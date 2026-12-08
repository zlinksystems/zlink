using System.Net;
using System.Net.Sockets;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Xunit;

public sealed partial class StreamConnectorTests
{
    [Fact]
    public void ExhaustedRequestSequenceFailsWithoutReusingAnEarlierValue()
    {
        var requests = new ZlinkStreamPendingRequests(lastRequestSeq: ulong.MaxValue - 1);

        Assert.Equal(ulong.MaxValue, requests.Create("last.request").RequestSeq.Value);
        var exception = Assert.Throws<ZlinkStreamException>(() => requests.Create("next.request"));
        Assert.Equal(ZlinkStreamErrorCode.SendFailed, exception.Error.Code);
        var subsequent = Assert.Throws<ZlinkStreamException>(() =>
            requests.Create("later.request")
        );
        Assert.Equal(ZlinkStreamErrorCode.SendFailed, subsequent.Error.Code);
    }

    [Fact]
    public async Task PendingResponseIgnoresLegacyReplyPacketName()
    {
        var requests = new ZlinkStreamPendingRequests();
        using var session = new CancellationTokenSource();
        var pending = requests.Create("expected.response");
        requests.Register(pending, session);
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            pending.RequestSeq,
            "legacy.response.name",
            ZlinkStreamMetadata.Empty
        );

        var selected = requests.TakeReply(header);
        Assert.Same(pending, selected);
        selected!.Complete(
            new ZlinkStreamPendingCompletion(
                header,
                new ZlinkStreamFrame(ReadOnlyMemory<byte>.Empty, ReadOnlyMemory<byte>.Empty),
                null
            )
        );

        var completion = await requests.WaitAsync(pending, CancellationToken.None);
        Assert.Equal(pending.RequestSeq, completion.Header.RequestSeq);
        Assert.Equal("legacy.response.name", completion.Header.Name);
        Assert.Null(completion.Error);
    }

    [Theory]
    [InlineData(ZlinkStreamMessageKind.Response)]
    [InlineData(ZlinkStreamMessageKind.Error)]
    public void ReplyHeaderCodecRequiresAnEmptyPacketName(ZlinkStreamMessageKind kind)
    {
        var codec = new ZlinkStreamHeaderCodec();
        var header = new ZlinkStreamHeader(
            kind,
            kind == ZlinkStreamMessageKind.Error ? ZlinkStreamCodec.Json : ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(7),
            string.Empty,
            ZlinkStreamMetadata.Empty
        );

        var decoded = codec.Decode(codec.Encode(header));

        Assert.Equal(string.Empty, decoded.Name);
        Assert.Throws<ZlinkStreamException>(() =>
            codec.Encode(header with { Name = "forbidden.reply.name" })
        );

        var encoded = codec.Encode(header).ToArray();
        var legacy = new byte[encoded.Length + 6];
        encoded.AsSpan(0, encoded.Length - 1).CopyTo(legacy);
        legacy[encoded.Length - 1] = 6;
        "legacy"u8.CopyTo(legacy.AsSpan(encoded.Length));

        var decodeError = Assert.Throws<ZlinkStreamException>(() => codec.Decode(legacy));
        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, decodeError.Error.Code);
    }

    [Fact]
    public async Task RequestTimeoutRemovesPendingRequest()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync();
            await using var stream = tcp.GetStream();
            _ = await ReadPacketAsync(stream);
            await Task.Delay(TimeSpan.FromMilliseconds(200));
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tcp://127.0.0.1:{endpoint.Port}"),
                RequestTimeout = TimeSpan.FromMilliseconds(50),
            }
        );
        await connector.Connect.Async();

        var exception = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Request(new Ping("hello")).PacketName("ping").Async<Pong>()
        );

        Assert.Equal(ZlinkStreamErrorCode.RequestTimeout, exception.Error.Code);
        await server;
    }

    [Fact]
    public async Task DisconnectedSendFailsBeforeTransportWrite()
    {
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions { Endpoint = new Uri("tcp://127.0.0.1:1") }
        );

        var exception = Assert.Throws<ZlinkStreamException>(() =>
            connector
                .Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, "b"u8.ToArray()))
                .PacketName("h")
                .Async()
        );

        Assert.Equal(ZlinkStreamErrorCode.Disconnected, exception.Error.Code);
    }

    [Fact]
    public async Task InvalidHeaderFramePublishesDecodeError()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        var server = Task.Run(async () =>
        {
            using var tcp = await listener.AcceptTcpClientAsync();
            await using var stream = tcp.GetStream();
            await WritePacketAsync(stream, "invalid-header"u8.ToArray(), "payload"u8.ToArray());
        });

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri($"tcp://127.0.0.1:{endpoint.Port}"),
            }
        );
        var errorReceived = new TaskCompletionSource<ZlinkStreamError>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _ = connector.OnErrorReceived(
            (error, _) =>
            {
                if (error.Code == ZlinkStreamErrorCode.FrameDecodeFailed)
                    errorReceived.TrySetResult(error);

                return ValueTask.CompletedTask;
            }
        );

        await connector.Connect.Async();
        await DispatchUntilAsync(
            connector,
            () => errorReceived.Task.IsCompleted,
            TimeSpan.FromSeconds(5)
        );
        var error = await errorReceived.Task;

        Assert.Equal(ZlinkStreamErrorCode.FrameDecodeFailed, error.Code);
        await server;
    }
}
