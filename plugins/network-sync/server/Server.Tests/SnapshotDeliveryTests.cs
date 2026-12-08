using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Errors;
using Xunit;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class SnapshotDeliveryTests
{
    [Fact]
    public void FirstFullAndRebindAreReliableWhilePeriodicFullUsesSnapshotChannel()
    {
        var session = new RecordingSession();
        var time = new ManualTime();
        var recipient = new SnapshotRecipient<string>("actor", session, NullLogger.Instance,
            new("match", time.TimestampFrequency, 60, TimeSpan.FromSeconds(1)), 50_000, null, 60);

        void Flush(long tick)
        {
            recipient.Replace(new(1, tick, time.GetTimestamp()), "state", null);
            recipient.Flush("match", 16_667, time);
        }

        Flush(1);
        Flush(2);
        recipient.Rebind(session);
        Flush(3);
        Flush(4);

        Assert.Equal(new byte?[] { null, 1, null, 1 }, session.Channels);
    }

    [Fact]
    public void NewerAckWinsAndOnlyNewerNullTriggersReliableFull()
    {
        var session = new RecordingSession();
        var time = new ManualTime();
        var recipient = new SnapshotRecipient<string>("actor", session, NullLogger.Instance,
            new("match", time.TimestampFrequency, 60, TimeSpan.FromSeconds(1)), 50_000,
            new SnapshotDelta<string, int>(new SmallerDelta()), 60);

        void Flush(long tick, long epoch = 1)
        {
            recipient.Replace(new(epoch, tick, time.GetTimestamp()), "state", null);
            recipient.Flush("match", 16_667, time);
        }

        Flush(1);
        recipient.Acknowledge(1, 12, 1);
        recipient.Acknowledge(1, 11, null);
        recipient.Acknowledge(1, 12, null);
        Flush(2);
        Assert.IsType<NetworkSyncDeltaSnapshotV1<int>>(session.Messages[^1]);
        Assert.Equal((byte?)1, session.Channels[^1]);

        recipient.Acknowledge(1, 13, null);
        Flush(3);
        Assert.IsType<NetworkSyncSnapshotV1<string>>(session.Messages[^1]);
        Assert.Null(session.Channels[^1]);

        recipient.Acknowledge(1, 14, null);
        Flush(4);
        Assert.Equal((byte?)1, session.Channels[^1]);

        Flush(0, epoch: 2);
        Assert.IsType<NetworkSyncSnapshotV1<string>>(session.Messages[^1]);
        Assert.Null(session.Channels[^1]);
    }

    [Theory]
    [InlineData(890, false)]
    [InlineData(891, true)]
    public async Task CoreBodyBoundaryControlsSnapshotFallbackAndMetric(int bodyLength, bool fallback)
    {
        using var context = global::Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateStreamSocket();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        const ulong protocolId = 42;
        const ulong clientId = 7;
        var key = new byte[32];
        string address;
        using (var reservation = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0)))
            address = reservation.Client.LocalEndPoint!.ToString()!;
        var endpoint = new Uri($"udp://{address}");
        socket.Options.ReceiveMode = StreamReceiveMode.Packet;
        socket.Options.ConfigureUdp(key, [], protocolId, address);
        using var monitor = socket.MonitorOpen();
        socket.Bind($"udp://{address}");

        var token = IssueConnectToken(protocolId, clientId, address, key);
        await using var client = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
        {
            Endpoint = endpoint,
            Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            Udp = new ZlinkStreamUdpOptions
            {
                ProtocolId = protocolId,
                ClientId = clientId,
                FallbackEndpoint = new Uri("tls://127.0.0.1:1"),
                ConnectTokenProvider = _ => ValueTask.FromResult<ReadOnlyMemory<byte>>(token),
            },
        });
        await client.Connect.Async(deadline.Token);

        RoutingId destination;
        while (true)
        {
            if (monitor.Recv(RecvFlags.DontWait) is { Event: MonitorEventType.ConnectionReady, RoutingId: { } ready })
            {
                destination = ready;
                break;
            }
            await Task.Delay(5, deadline.Token);
        }

        var session = new RecordingSession
        {
            SubmitUnreliable = channel =>
            {
                try
                {
                    Assert.True(socket.TrySendUnreliable(destination, channel, 0, 1, new byte[bodyLength]));
                }
                catch (ZlinkSubmitException error)
                {
                    Assert.Equal(ZlinkSubmitException.ErrorCode.InvalidArgument, error.Result);
                    var failure = MapSessionSendFailure(error);
                    Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
                    Assert.Same(error, failure.InnerException);
                    throw failure;
                }
            },
        };
        using var metric = new OversizeSnapshotMetric();

        await SnapshotRecipient<string>.SubmitSnapshot(session, "state");

        Assert.Equal(fallback ? new byte?[] { 1, null } : [1], session.Channels);
        Assert.All(session.Messages, message => Assert.Equal("state", message));
        Assert.Equal(fallback ? 1L : 0L, metric.Count);
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.InvalidArgument)]
    [InlineData(ZlinkSubmitException.ErrorCode.InvalidState)]
    public async Task OtherInvalidOperationsDoNotFallBack(ZlinkSubmitException.ErrorCode result)
    {
        var error = MapSessionSendFailure(new ZlinkSubmitException(result));
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
        var session = new RecordingSession { SubmitUnreliable = _ => throw error };
        using var metric = new OversizeSnapshotMetric();

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await SnapshotRecipient<string>.SubmitSnapshot(session, "state"));

        Assert.Same(error, thrown);
        Assert.Equal((byte?)1, Assert.Single(session.Channels));
        Assert.Equal(0, metric.Count);
    }

    [Fact]
    public async Task ArgumentOutOfRangeFromSnapshotPreparationDoesNotFallBack()
    {
        var error = new ArgumentOutOfRangeException("body", 891, "Snapshot preparation failed.");
        var session = new RecordingSession { SubmitUnreliable = _ => throw error };

        var thrown = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await SnapshotRecipient<string>.SubmitSnapshot(session, "state"));

        Assert.Same(error, thrown);
        Assert.Equal((byte?)1, Assert.Single(session.Channels));
    }

    [Fact]
    public void FailedReliableFullIsFollowedByPeriodicSnapshot()
    {
        var session = new RecordingSession
        {
            FailNextSend = new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected),
        };
        var time = new ManualTime();
        var recipient = new SnapshotRecipient<string>("actor", session, NullLogger.Instance,
            new("match", time.TimestampFrequency, 60, TimeSpan.FromSeconds(1)), 50_000, null, 60);

        recipient.Replace(new(1, 1, time.GetTimestamp()), "first", null);
        recipient.Flush("match", 16_667, time);
        recipient.Replace(new(1, 2, time.GetTimestamp()), "periodic", null);
        recipient.Flush("match", 16_667, time);

        Assert.Equal(new byte?[] { null, 1 }, session.Channels);
        Assert.Equal("periodic", Assert.IsType<NetworkSyncSnapshotV1<string>>(session.Messages[^1]).State);
    }

    private sealed class SmallerDelta : INetworkSyncDeltaEncoder<string, int>
    {
        public int Diff(string baseline, string current) => 1;
    }

    private static byte[] IssueConnectToken(ulong protocolId, ulong clientId, string address, byte[] key)
    {
        // The native listener requires an issuance timestamp and a two-byte application length.
        var userData = new byte[10];
        BinaryPrimitives.WriteInt64LittleEndian(userData, DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        var token = new byte[2048];
        var nativeAddress = Marshal.StringToCoTaskMemUTF8(address);
        try
        {
            var result = NativeIssueConnectToken(protocolId, clientId, in nativeAddress, 1,
                userData, (nuint)userData.Length, 30, key, (nuint)key.Length,
                token, (nuint)token.Length, out var tokenLength);
            Assert.Equal(0, result);
            Assert.Equal((nuint)token.Length, tokenLength);
            return token;
        }
        finally
        {
            Marshal.FreeCoTaskMem(nativeAddress);
        }
    }

    [DllImport("zlink_udp_issuer", EntryPoint = "zlink_udp_issue_connect_token",
        CallingConvention = CallingConvention.Cdecl)]
    private static extern int NativeIssueConnectToken(ulong protocolId, ulong clientId, in IntPtr addresses,
        nuint addressCount, byte[] userData, nuint userDataLength, uint lifetimeSeconds, byte[] key, nuint keyLength,
        [Out] byte[] token, nuint tokenCapacity, out nuint tokenLength);

    private static ZLinkFrameworkException MapSessionSendFailure(ZlinkSubmitException error)
    {
        var mapper = typeof(IZLinkSession).Assembly.GetType(
            "Zlink.Framework.Runtime.Messaging.ZLinkSubmitFailureMapper", throwOnError: true)!;
        var createException = mapper.GetMethod("CreateException", BindingFlags.Public | BindingFlags.Static,
            [typeof(ZlinkSubmitException), typeof(string), typeof(bool)])!;
        return (ZLinkFrameworkException)createException.Invoke(null, [error, "Session send", false])!;
    }

    private sealed class OversizeSnapshotMetric : IDisposable
    {
        private readonly MeterListener _listener = new()
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == NetworkSyncMetrics.OversizeReliableInstrumentName)
                    listener.EnableMeasurementEvents(instrument);
            },
        };

        public OversizeSnapshotMetric()
        {
            _listener.SetMeasurementEventCallback<long>((_, value, _, _) => Count += value);
            _listener.Start();
        }

        public long Count { get; private set; }

        public void Dispose() => _listener.Dispose();
    }

    private sealed class RecordingSession : IZLinkBoundSession
    {
        public List<byte?> Channels { get; } = [];
        public List<object?> Messages { get; } = [];
        public Action<byte>? SubmitUnreliable { get; init; }
        public Exception? FailNextSend { get; set; }

        public ValueTask DisconnectAsync(CancellationToken cancellationToken = default) => default;

        public IZLinkBoundSessionSendCall Send<T>(T message) => new Call(this, message);

        private sealed class Call(RecordingSession session, object? message) : IZLinkBoundSessionSendCall
        {
            private byte? _channel;

            public IZLinkBoundSessionSendCall Unreliable(byte channel)
            {
                _channel = channel;
                return this;
            }

            public IZLinkBoundSessionSendCall Metadata(string key, string value) => throw new NotSupportedException();
            public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata) => throw new NotSupportedException();

            public ValueTask Async()
            {
                session.Channels.Add(_channel);
                session.Messages.Add(message);
                if (session.FailNextSend is { } error)
                {
                    session.FailNextSend = null;
                    return ValueTask.FromException(error);
                }
                if (_channel is { } channel)
                    session.SubmitUnreliable?.Invoke(channel);
                return default;
            }
        }
    }
}
